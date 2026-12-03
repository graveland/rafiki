// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const workerSilenceLimit = 10 * time.Minute

type workerSilenceState struct {
	mu     sync.Mutex
	spells map[string]*workerSpell
}
type workerSpell struct {
	ch       *child.Child
	relay    darajapbconnect.DarajaServiceClient
	until    time.Time
	active   bool
	sent     bool
	ticket   uint64
	revision uint64
	ctx      context.Context
	cancel   context.CancelFunc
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

// Ingress extends the current window, but does not re-arm a turn after its
// one observation was accepted/attempted. Stale wrapper traffic is ignored.
func (c *Controller) workerProgress(ch *child.Child) {
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	if s := c.workerSilence.spells[ch.ID]; s != nil && s.ch == ch && s.active && !s.sent {
		s.until = c.now().Add(workerSilenceLimit)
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
		s.revision = revision
		s.relay = relay
		s.until = now.Add(workerSilenceLimit)
	}
	if now.Before(s.until) {
		c.armWorkerSilence(id, parent, s)
		c.workerSilence.mu.Unlock()
		return
	}
	s.sent = true
	c.workerSilence.mu.Unlock()
	db, ok := c.children.(interface {
		QueueWorkerSilence(context.Context, string, string, string, string) (bool, error)
	})
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel()
	queued, err := db.QueueWorkerSilence(ctx, id, c.daemonID, snap.Labels[darajaNoticeLaunchLabel], fmt.Sprintf("As of %s, no model output or tool milestone was observed for working child %s for at least %s. It may still be doing silent work; inspect its current status and tasks before acting.", now.UTC().Format(time.RFC3339), id, workerSilenceLimit))
	if err != nil {
		slog.Warn("queue worker silence observation", "childId", id, "error", err)
		return
	}
	if queued {
		c.wakeDarajaNotices()
	}
}

// Ending a budget hold starts a new measurement without rearming a turn
// that already notified. Short observed holds must not count as work time.
func (c *Controller) resetWorkerSilenceAfterHold(id string) {
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	s := c.workerSilence.spells[id]
	if s != nil && s.active && !s.sent {
		s.until = c.now().Add(workerSilenceLimit)
	}
}
