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
	ch    *child.Child
	relay darajapbconnect.DarajaServiceClient
	until time.Time
	sent  bool
}

func progressStatus(st protocol.Status) bool {
	return st == protocol.StatusRunning || st == protocol.StatusStreaming || st == protocol.StatusToolRunning
}

func (c *Controller) syncWorkerSilence(id string, ch *child.Child, status protocol.Status) {
	snap, ok := c.st.Get(id)
	eligible := ok && snap.NotifyPolicy == protocol.NotifyResult && (snap.Kind == protocol.KindClaude || snap.Kind == protocol.KindFundi) && !snap.Native && c.ownsChildRow(snap)
	parent, hasParent := c.lifecycleParent(snap)
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	spells := c.workerSilence.spells
	if !eligible || !hasParent || !progressStatus(status) || c.stopping.Load() {
		if spell := spells[id]; spell != nil && spell.ch == ch {
			delete(spells, id)
			c.cancelTimer("worker-silence:" + id)
		}
		return
	}
	if spell := spells[id]; spell != nil && spell.ch == ch {
		return
	}
	if spells == nil {
		spells = make(map[string]*workerSpell)
		c.workerSilence.spells = spells
	}
	spell := &workerSpell{ch: ch, until: c.now().Add(workerSilenceLimit)}
	spell.relay, _ = c.workerRelay(snap)
	spells[id] = spell
	c.armWorkerSilence(id, parent, spell)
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

// Ingress updates a timestamp; only a new observation interval or the timer
// itself changes scheduler state. Delete/replace fences old callbacks.
func (c *Controller) workerProgress(ch *child.Child) {
	id := ch.ID
	c.workerSilence.mu.Lock()
	defer c.workerSilence.mu.Unlock()
	s := c.workerSilence.spells[id]
	if s == nil || s.ch != ch {
		return
	}
	s.until = c.now().Add(workerSilenceLimit)
	if s.sent {
		snap, ok := c.st.Get(id)
		if !ok {
			return
		}
		if parent, ok := c.lifecycleParent(snap); ok {
			s.sent = false
			c.armWorkerSilence(id, parent, s)
		}
	}
}

func (c *Controller) armWorkerSilence(id, parent string, s *workerSpell) {
	c.at("worker-silence:"+id, s.until, func() { c.checkWorkerSilence(id, parent, s) })
}

func (c *Controller) checkWorkerSilence(id, parent string, s *workerSpell) {
	c.workerSilence.mu.Lock()
	if c.workerSilence.spells[id] != s || s.sent || c.stopping.Load() {
		c.workerSilence.mu.Unlock()
		return
	}
	snap, ok := c.st.Get(id)
	recipient, scoped := c.lifecycleParent(snap)
	live, managed := c.cm.Get(id)
	if !ok || !scoped || parent != recipient || !managed || live != s.ch || !progressStatus(s.ch.Status()) || !c.ownsChildRow(snap) {
		delete(c.workerSilence.spells, id)
		c.workerSilence.mu.Unlock()
		return
	}
	relay, connected := c.workerRelay(snap)
	_, held := c.budgetHalted(id)
	now := c.now()
	if !connected || relay != s.relay || held {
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
	ctx, cancel := context.WithTimeout(c.baseCtx, 2*time.Second)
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
