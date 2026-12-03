// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const workerSilenceLimit = 10 * time.Minute
const workerSilenceRetryDelay = time.Second

type workerSilenceState struct {
	mu     sync.Mutex
	spells map[string]*workerSpell
}
type workerSpell struct {
	ch          *child.Child
	relay       darajapbconnect.DarajaServiceClient
	until       time.Time
	active      bool
	sent        bool
	ticket      uint64
	revision    uint64
	ctx         context.Context
	cancel      context.CancelFunc
	noticeID    string // stable for the turn, including ambiguous commit acknowledgements
	observation *silenceObservation
}

type silenceObservation struct {
	at           time.Time
	errorRetried bool
	lagRetried   bool
	ctx          context.Context
	cancel       context.CancelFunc
}

// One retry for each failure class, at most three total attempts for one
// observation. A later attempt in the other class cannot restore a spent slot.
func (o *silenceObservation) takeRetry(err error) bool {
	spent := &o.errorRetried
	if errors.Is(err, inbox.ErrWorkerSilenceStatusLag) {
		spent = &o.lagRetried
	}
	if *spent {
		return false
	}
	*spent = true
	return true
}

func (s *workerSpell) cancelObservation() bool {
	if s.observation == nil {
		return false
	}
	s.observation.cancel()
	s.observation = nil
	return true
}

func workerSilenceKey(id string) string { return "worker-silence:" + id }

func (c *Controller) syncWorkerSilence(id string, ch *child.Child, status protocol.Status) {
	snap, ok := c.st.Get(id)
	eligible := ok && snap.NotifyPolicy == protocol.NotifyResult && (snap.Kind == protocol.KindClaude || snap.Kind == protocol.KindFundi) && !snap.Native && c.ownsChildRow(snap)
	parent, hasParent := c.lifecycleParent(snap)
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	spells := c.workerSilence.spells
	spell := spells[id]
	if !eligible || !hasParent || !isWorkingStatus(status) || c.stopping.Load() {
		if spell != nil && spell.ch == ch {
			spell.cancel()
			delete(spells, id)
			c.cancelTimer(workerSilenceKey(id))
		}
		return
	}
	if spell == nil || spell.ch != ch {
		if current, live := c.cm.Get(id); !live || current != ch {
			return
		}
		if spells == nil {
			spells = make(map[string]*workerSpell)
			c.workerSilence.spells = spells
		}
		if spell != nil {
			spell.cancel()
			c.cancelTimer(workerSilenceKey(id))
		}
		ctx, cancel := context.WithCancel(c.controlContext())
		spell = &workerSpell{ch: ch, ctx: ctx, cancel: cancel}
		spells[id] = spell
	}
	active := child.WorkerProgressActive(status)
	if active == spell.active {
		return
	}
	spell.active = active
	if !active {
		// A known wait is part of this turn; invalidate the measurement,
		// not the one-advisory cap. A resume gets a fresh full interval.
		spell.cancelObservation()
		spell.ticket++
		c.cancelTimer(workerSilenceKey(id))
		return
	}
	if !spell.sent {
		spell.until = c.now().Add(workerSilenceLimit)
		spell.relay, _ = c.workerRelay(snap)
		_, spell.revision = ch.WorkerObservationState()
		c.armWorkerSilence(id, parent, spell)
	}
}

func (c *Controller) workerRelay(snap childstore.Snapshot) (darajapbconnect.DarajaServiceClient, bool) {
	if !childstore.IsDaraja(snap.Labels) {
		return nil, true
	}
	if c.darajaPool == nil {
		return nil, false
	}
	relay, err := c.darajaPool.ClientFor(snap.ChildID)
	return relay, err == nil
}

// Check eligibility before a potentially large stdout JSON record is decoded.
func (c *Controller) observesWorkerProgress(ch *child.Child) bool {
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	s := c.workerSilence.spells[ch.ID]
	return s != nil && s.ch == ch && s.active && !s.sent && !c.stopping.Load()
}

// Ingress extends the current window and invalidates any pending retry, but
// cannot re-arm a turn that has already notified. Re-check after decoding.
func (c *Controller) workerProgress(ch *child.Child) {
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	id := ch.ID
	if s := c.workerSilence.spells[id]; s != nil && s.ch == ch && s.active && !s.sent {
		s.until = c.now().Add(workerSilenceLimit)
		if s.cancelObservation() {
			if snap, ok := c.st.Get(id); ok {
				if parent, ok := c.lifecycleParent(snap); ok {
					c.armWorkerSilence(id, parent, s)
				}
			}
		}
	}
}

func (c *Controller) armWorkerSilence(id, parent string, s *workerSpell) {
	s.ticket++
	ticket := s.ticket
	c.at(workerSilenceKey(id), s.until, func() { c.checkWorkerSilence(id, parent, s, ticket) })
}

func (c *Controller) checkWorkerSilence(id, parent string, s *workerSpell, ticket uint64) {
	c.workerSilence.mu.Lock()
	if c.workerSilence.spells[id] != s || s.ticket != ticket || !s.active || s.sent || c.stopping.Load() {
		c.workerSilence.mu.Unlock()
		return
	}
	snap, ok := c.st.Get(id)
	recipient, scoped := c.lifecycleParent(snap)
	live, managed := c.cm.Get(id)
	if !ok || !scoped || parent != recipient || !managed || live != s.ch || !c.ownsChildRow(snap) {
		s.cancel()
		delete(c.workerSilence.spells, id)
		c.workerSilence.mu.Unlock()
		return
	}
	state, revision := s.ch.WorkerObservationState()
	if !child.WorkerProgressActive(state) {
		// The raw state machine reached a wait/end before the monitor drained
		// it. The monitor will pause or retire this turn without consuming it.
		c.workerSilence.mu.Unlock()
		return
	}
	relay, connected := c.workerRelay(snap)
	_, held := c.budgetHalted(id)
	now := c.now()
	if !connected || relay != s.relay || held || revision != s.revision {
		s.cancelObservation()
		s.revision = revision
		s.relay = relay
		s.until = now.Add(workerSilenceLimit)
	}
	if now.Before(s.until) {
		c.armWorkerSilence(id, parent, s)
		c.workerSilence.mu.Unlock()
		return
	}
	db, ok := c.children.(interface {
		QueueWorkerSilence(context.Context, string, string, string, string, string) (bool, error)
	})
	if !ok {
		s.sent = true
		c.workerSilence.mu.Unlock()
		return
	}
	if s.noticeID == "" {
		noticeID, err := inbox.NewID()
		if err != nil {
			s.sent = true
			c.workerSilence.mu.Unlock()
			slog.Warn("mint worker silence notice id", "childId", id, "error", err)
			return
		}
		s.noticeID = noticeID
	}
	obs := s.observation
	if obs == nil {
		ctx, cancel := context.WithCancel(s.ctx)
		obs = &silenceObservation{at: now, ctx: ctx, cancel: cancel}
		s.observation = obs
	}
	noticeID := s.noticeID
	c.workerSilence.mu.Unlock()

	ctx, cancel := context.WithTimeout(obs.ctx, 2*time.Second)
	queued, err := db.QueueWorkerSilence(ctx, id, c.daemonID, snap.Labels[darajaNoticeLaunchLabel], noticeID, fmt.Sprintf("As of %s, no model output or tool milestone was observed for working child %s for at least %s. It may still be doing silent work; inspect its current status and tasks before acting.", obs.at.UTC().Format(time.RFC3339), id, workerSilenceLimit))
	cancel()
	if queued {
		c.wakeDarajaNotices()
	}
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	if c.workerSilence.spells[id] != s || s.observation != obs || s.ticket != ticket {
		return
	}
	if err != nil && obs.ctx.Err() == nil && !c.stopping.Load() && obs.takeRetry(err) {
		// The next check revalidates the actual worker, pause/reconnect, budget,
		// and generation. Genuine progress cancels the context and this timer.
		c.at(workerSilenceKey(id), c.now().Add(workerSilenceRetryDelay), func() { c.checkWorkerSilence(id, parent, s, ticket) })
		return
	}
	if err != nil {
		slog.Warn("queue worker silence observation", "childId", id, "error", err)
	}
	s.cancelObservation()
	s.sent = true
}

// Ending a budget hold starts a new measurement without rearming a turn
// that already notified. Short observed holds must not count as work time.
func (c *Controller) resetWorkerSilenceAfterHold(id string) {
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	s := c.workerSilence.spells[id]
	if s != nil && s.active && !s.sent {
		s.cancelObservation()
		s.until = c.now().Add(workerSilenceLimit)
	}
}
