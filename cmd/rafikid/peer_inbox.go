// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const (
	peerQuiet   = 2 * time.Second
	peerCeiling = 10 * time.Second
	peerRefill  = time.Minute
	peerRetry   = 2 * time.Second
	peerBurst   = 3
)

// Only IDs waiting for quiet and spent credits live here. The ordered bodies,
// sender IDs and images are always read from pending rows. A new daemon has no
// windows and no debits, so it can process pending rows immediately.
type peerInboxState struct {
	first, due time.Time
	retry      time.Duration
	waiting    map[string]bool
	credits    map[string]peerCredit
}

type peerCredit struct {
	tokens int
	next   time.Time
}

func (p *peerInboxState) credit(sender string, now time.Time) peerCredit {
	b, ok := p.credits[sender]
	if !ok {
		return peerCredit{tokens: peerBurst}
	}
	if !now.Before(b.next) {
		n := 1 + int(now.Sub(b.next)/peerRefill)
		b.tokens = min(peerBurst, b.tokens+n)
		b.next = b.next.Add(time.Duration(n) * peerRefill)
	}
	if b.tokens == peerBurst {
		delete(p.credits, sender)
	}
	return b
}

func (p *peerInboxState) debit(sender string, now time.Time) {
	b := p.credit(sender, now)
	if b.tokens == peerBurst {
		b.next = now.Add(peerRefill)
	}
	b.tokens--
	p.credits[sender] = b
}

func (p *peerInboxState) mature(now time.Time) {
	if !p.due.IsZero() && !now.Before(p.due) {
		p.first, p.due = time.Time{}, time.Time{}
		clear(p.waiting)
	}
}

func (p *peerInboxState) admit(id string, now time.Time) {
	p.mature(now)
	if p.first.IsZero() {
		p.first = now
	}
	p.waiting[id] = true
	p.due = earlierPeerTime(now.Add(peerQuiet), p.first.Add(peerCeiling))
}

func earlierPeerTime(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func peerMidTurn(st protocol.Status) bool {
	// A standalone compaction can be idle maintenance; do not treat it as a
	// witness of a running turn. The ordinary running/streaming transitions
	// will kick delivery if a turn actually starts.
	return isWorkingStatus(st) && st != protocol.StatusCompacting
}

func (c *Controller) peerState(id string) *peerInboxState {
	if v, ok := c.peerStates.Load(id); ok {
		return v.(*peerInboxState)
	}
	p := &peerInboxState{waiting: make(map[string]bool), credits: make(map[string]peerCredit)}
	c.peerStates.Store(id, p)
	return p
}

func (c *Controller) routeAgentMessage(sender string, in *inbox.Inbound) {
	// Script Receive is a program interface, not an LLM wake. Keep each
	// attributed message on its own direct inbox row.
	if snap, ok := c.st.Get(in.ChildID); ok && snap.Kind == protocol.KindScript {
		return
	}
	if !c.st.IsDescendant(sender, in.ChildID) {
		in.Source, in.Key = inbox.PeerSource, sender
	}
}

func (c *Controller) acceptPeer(ctx context.Context, in inbox.Inbound) (string, error) {
	unlock, ok := c.peerLocks.lock(ctx, in.ChildID)
	if !ok {
		return "", ctx.Err()
	}
	defer unlock()
	if err := c.validateSendTarget(in.ChildID); err != nil {
		return "", err
	}
	target, _ := c.st.Get(in.ChildID)
	if !c.ownsChildRow(target) {
		return "", &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: "peer messages must be sent through the target's daemon"}
	}
	// The standalone memory inbox cannot make a durable-acceptance promise.
	if _, volatile := c.inboxStore.(*inbox.Memory); volatile {
		return "", &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: "peer messages require a durable inbox"}
	}
	var id string
	var err error
	if db, ok := c.inboxStore.(*inboxdb.Store); ok {
		var row inbox.Inbound
		row, err = db.AcceptPeer(ctx, in, c.daemonID)
		id = row.ID
		if errors.Is(err, inboxdb.ErrPeerTargetChanged) {
			return "", &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: "peer target is no longer available here"}
		}
	} else {
		id, err = c.inbox.Accept(ctx, in)
	}
	if err != nil {
		return "", err
	}
	p := c.peerState(in.ChildID)
	now := c.now()
	p.admit(id, now)
	// Script targets normally take the direct path. A stray peer-source script
	// row (for example, from before that routing rule) belongs to Receive.
	if target.Kind != protocol.KindScript {
		// Leave the refill timer alone. A separate kick recalculates the
		// earliest live deadline, including an older window that just matured.
		c.kickPeerInbox(in.ChildID)
	}
	return id, nil
}

func peerTimerKey(id string) string { return "peer-inbox:" + id }
func peerKickKey(id string) string  { return "peer-kick:" + id }

// Use a separate scheduler key so a status transition never overwrites a
// deadline behind the per-target lock, nor blocks the status observer on I/O.
func (c *Controller) kickPeerInbox(id string) {
	if c.inbox == nil || c.stopping.Load() {
		return
	}
	q := c.inbox
	c.at(peerKickKey(id), c.now(), func() { c.flushPeers(q, id) })
}

func (c *Controller) kickTrackedPeerInbox(id string) {
	if _, ok := c.peerStates.Load(id); ok {
		c.kickPeerInbox(id)
	}
}

func (c *Controller) recoverPeerInbox(id string) {
	if _, ok := c.inboxStore.(*inboxdb.Store); ok {
		c.kickPeerInbox(id)
		return
	}
	c.kickTrackedPeerInbox(id)
}

func (c *Controller) forgetPeerInbox(id string) {
	unlock := c.lockPeerInbox(id)
	defer unlock()
	c.cancelTimer(peerTimerKey(id))
	c.cancelTimer(peerKickKey(id))
	c.peerStates.Delete(id)
}

// flushPeers and acceptPeer serialize acceptance, window rollover and each
// decision for this target. Ordinary queue delivery/acks/reset serialize with
// each handoff in Queue. A notification can only wake the scheduler, not
// confer permission to bypass a bucket: status is sampled inside the attempt.
func (c *Controller) flushPeers(q *inbox.Queue, id string) {
	unlock := c.lockPeerInbox(id)
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if c.stopping.Load() {
		return
	}
	c.schedGate.mu.Lock()
	ready := c.schedGate.open
	c.schedGate.mu.Unlock()
	if !ready {
		return
	}
	target, ok := c.st.Get(id)
	// Do not dispatch stray pre-routing-rule script peer rows here; Receive
	// will pull them directly like any other script inbox row.
	if !ok || target.Kind == protocol.KindScript || !c.ownsRefreshRecipient(id) {
		return
	}
	p := c.peerState(id)
	var next time.Time
	var pending bool
	// The loop only repeats after handing off distinct durable rows. Bound the
	// work in one callback even when recovery has a very large backlog.
	for range 32 {
		next = time.Time{}
		pending = false
		more, err := q.DeliverPeer(ctx, id, func(rows []inbox.Inbound) ([]string, bool, error) {
			pending = true
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			snap, ok := c.st.Get(id)
			if !ok || !c.ownsRefreshRecipient(id) {
				return nil, false, nil
			}
			now := c.now()
			p.mature(now)
			next = p.due
			busy := peerMidTurn(snap.Status)
			if !busy {
				// No new turn while booting or halted. Activation or budget release
				// schedules another attempt; an elapsed quiet window is not a poll.
				if snap.Status != protocol.StatusIdle {
					return nil, false, nil
				}
				if _, halted := c.budgetHalted(id); halted {
					return nil, false, nil
				}
			}
			b, senders, refill, err := peerBatch(id, rows, p, now, busy)
			next = earlierPeerTime(next, refill)
			if err != nil || len(b.IDs) == 0 {
				return nil, false, err
			}
			ack, err := c.deliverInbox(ctx, b)
			if err != nil {
				return nil, false, err
			}
			if !busy {
				for sender := range senders {
					p.debit(sender, now)
				}
			}
			return b.IDs, ack, nil
		})
		if err != nil {
			slog.Warn("peer inbox: delivery deferred after error", "childId", id, "errorType", fmt.Sprintf("%T", err))
			// Retry a failed handoff or a failed bookkeeping write, not a held
			// sender. Neither path spends another token on the same enqueue.
			p.retry = min(time.Minute, max(peerRetry, 2*p.retry))
			next = earlierPeerTime(c.now().Add(p.retry), next)
			break
		}
		p.retry = 0
		if !more {
			break
		}
		next = c.now()
	}
	for sender := range p.credits {
		p.credit(sender, c.now())
	}
	if next.IsZero() {
		// Idle, empty buckets don't own timers. Expired credit entries are swept
		// when the next message arrives (or the target is forgotten).
		c.cancelTimer(peerTimerKey(id))
		if !pending && len(p.credits) == 0 && len(p.waiting) == 0 {
			c.peerStates.Delete(id)
		}
	} else {
		c.at(peerTimerKey(id), next, func() { c.flushPeers(q, id) })
	}
}

// Each selected frame preserves the order of the rows it contains. Idle
// partitioning may skip an exhausted sender, but never an earlier row from
// the same sender. No generic Coalesce path (even with caps turned off).
func peerBatch(id string, rows []inbox.Inbound, p *peerInboxState, now time.Time, busy bool) (inbox.Batch, map[string]bool, time.Time, error) {
	b := inbox.Batch{ChildID: id, Mode: inbox.ModeSteer, Peer: true}
	contributors := make(map[string]bool)
	var next time.Time
	size := peerSingleOverhead
	for _, r := range rows {
		if p.waiting[r.ID] {
			continue
		}
		if !busy && !contributors[r.Key] {
			credit := p.credit(r.Key, now)
			if credit.tokens == 0 {
				next = earlierPeerTime(next, credit.next)
				continue
			}
		}
		n, err := promptFrameBytes(r)
		if err != nil {
			return b, nil, next, err
		}
		n -= peerSingleOverhead
		if len(b.IDs) > 0 {
			n += 2
		} // escaped joining LF
		if size+n > protocol.MaxFrameBytes {
			if len(b.IDs) == 0 {
				return b, nil, next, errors.New("admitted peer message exceeds frame cap")
			}
			break
		}
		size += n
		b.IDs = append(b.IDs, r.ID)
		b.Frags = append(b.Frags, r.Text)
		b.Attachments = append(b.Attachments, r.Attachments...)
		contributors[r.Key] = true
	}
	return b, contributors, next, nil
}

// The size of a frame with no payload. Attachment field/comma differences
// only overestimate when adding the independently marshaled row sizes.
var peerSingleOverhead = func() int {
	n, _ := promptFrameBytes(inbox.Inbound{Mode: inbox.ModeSteer, Source: inbox.PeerSource})
	return n
}()

// renderPeerMessage receives intact rows from the trusted PeerSource path,
// never an arbitrary conversation block or an already-joined stream. Only
// strip the outer wrapper of each row. Delimiters in its body are literal.
func renderPeerMessage(rows []string) (string, error) {
	var body strings.Builder
	for i, row := range rows {
		if i != 0 {
			body.WriteByte('\n')
		}
		kind, fragment, ok := inject.Classify(row)
		if !ok || kind != inject.KindMessage {
			fragment = row
		} // retain unexpected stored bytes
		body.WriteString(fragment)
	}
	return inject.Render(inject.KindMessage, body.String())
}

// Lifecycle and scheduler work must serialize, not skip a reset or a wake on
// contention. Their database operations have their own deadlines.
func (c *Controller) lockPeerInbox(id string) func() {
	unlock, _ := c.peerLocks.lock(context.Background(), id)
	return unlock
}
