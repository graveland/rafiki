// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/turntrace"
)

// A peer message is an agent message (from a fundi or claude child) to a fundi
// or claude target the sender is not a live ancestor of. It is a durable
// pending row from the moment it is accepted; what is limited is when it
// reaches the target. Messages to one target are debounced into one batch
// (peerQuiet after the last arrival, at most peerCeiling after the first), and
// a batch that would wake an idle target spends one token per contributing
// sender from a per (sender, target) bucket of peerBurst tokens refilling one
// per peerRefill. A batch for a target that is mid-turn spends nothing.
const (
	peerQuiet   = 2 * time.Second
	peerCeiling = 10 * time.Second
	peerRefill  = time.Minute
	peerRetry   = 2 * time.Second
	peerBurst   = 3
)

// peerInboxState is one target's in-memory scheduling state. It holds IDs,
// counters and trace causes only: the ordered bodies, senders and attachments
// always come from the pending rows, so a daemon that starts with no state
// delivers what it finds at once (with no trace links).
type peerInboxState struct {
	first, due time.Time
	retry      time.Duration
	waiting    map[string]bool
	credits    map[string]peerCredit
	// causes holds, per accepted row, the cause its delivery links the
	// target's next turn to; at most turntrace.MaxPendingLinks entries.
	causes map[string]sendCause
}

// peerCredit is a sender's bucket. An absent entry is a full bucket. next is
// when the next token arrives.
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
		return peerCredit{tokens: peerBurst}
	}
	p.credits[sender] = b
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

// mature ends the debounce window once it is due: every row it held becomes
// eligible.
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

// peerMidTurn reports a recorded status that says a turn is in progress.
// Compaction is excluded: a standalone compaction runs with no turn, and a
// batch delivered then would start one without spending a token.
func peerMidTurn(st protocol.Status) bool {
	return isWorkingStatus(st) && st != protocol.StatusCompacting
}

// peerLocks serializes acceptance, window rollover and each delivery decision
// for one target. Accept holds it across a database round trip, so it is
// keyed per target rather than striped, and a waiter can give up with its
// context.
type peerLocks struct {
	mu      sync.Mutex
	entries map[string]*peerLockEntry
}

type peerLockEntry struct {
	ch    chan struct{}
	users int
}

func (l *peerLocks) lock(ctx context.Context, key string) (func(), bool) {
	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[string]*peerLockEntry)
	}
	e := l.entries[key]
	if e == nil {
		e = &peerLockEntry{ch: make(chan struct{}, 1)}
		l.entries[key] = e
	}
	e.users++
	l.mu.Unlock()
	leave := func() {
		l.mu.Lock()
		if e.users--; e.users == 0 {
			delete(l.entries, key)
		}
		l.mu.Unlock()
	}
	select {
	case e.ch <- struct{}{}:
		return func() { <-e.ch; leave() }, true
	case <-ctx.Done():
		leave()
		return func() {}, false
	}
}

func (c *Controller) peerState(id string) *peerInboxState {
	if v, ok := c.peerStates.Load(id); ok {
		return v.(*peerInboxState)
	}
	p := &peerInboxState{waiting: make(map[string]bool), credits: make(map[string]peerCredit), causes: make(map[string]sendCause)}
	c.peerStates.Store(id, p)
	return p
}

// lockPeerInbox is for lifecycle and scheduler work, which must wait rather
// than skip a reset or a wake on contention.
func (c *Controller) lockPeerInbox(id string) func() {
	unlock, _ := c.peerLocks.lock(context.Background(), id)
	return unlock
}

// routeAgentMessage marks in as a peer row when sender is not a live ancestor
// of the target. A script target keeps one direct row per message: Receive is
// a program interface that parses each message on its own, and a script runs
// no LLM turn to wake.
func (c *Controller) routeAgentMessage(sender string, in *inbox.Inbound) {
	if snap, ok := c.st.Get(in.ChildID); ok && snap.Kind == protocol.KindScript {
		return
	}
	if !c.st.IsDescendant(sender, in.ChildID) {
		in.Source, in.Key = inbox.PeerSource, sender
	}
}

// RouteAgentMessage applies routeAgentMessage for the authenticated child on
// the Connect face; no request field names a sender or a source.
func (s childScope) RouteAgentMessage(in *inbox.Inbound) {
	s.c.routeAgentMessage(s.childID, in)
}

var _ connectapi.AgentMessageRouter = childScope{}

// acceptPeer persists a peer row and starts or extends its target's debounce
// window. The row is the acceptance: nothing is delivered here.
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
	// Only the owning daemon runs the target's debounce and bucket; a row
	// written here would wait on a daemon that never schedules it.
	if !c.ownsChildRow(target) {
		return "", &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: "peer messages must be sent through the target's daemon"}
	}
	var id string
	var err error
	if db, ok := c.inboxStore.(*inboxdb.Store); ok {
		var row inbox.Inbound
		row, err = db.AcceptPeer(ctx, in, c.daemonID)
		if errors.Is(err, inboxdb.ErrPeerTargetChanged) {
			return "", &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: "peer target is no longer available here"}
		}
		id = row.ID
	} else {
		id, err = c.inbox.Accept(ctx, in)
	}
	// A store error does not prove nothing was written: a cancelled caller
	// can lose the reply to a committed insert. The store still names the
	// row it offered, so a row that did commit waits out the same window as
	// any other and never overtakes an earlier row from its sender.
	if id != "" {
		c.peerState(in.ChildID).admit(id, c.now())
		c.kickPeerInbox(in.ChildID)
	}
	if err != nil {
		return "", err
	}
	// A held target (not idle, budget-halted, or its senders out of tokens)
	// can accept rows indefinitely, so the causes kept for them are bounded
	// like the observer's pending links. The oldest are kept: the observer
	// declines links past its bound anyway, and the first link sets the
	// turn's trigger. A row accepted past the bound is still delivered, with
	// no send link.
	if cause, ok := c.sendLinkCause(ctx, in); ok {
		if p := c.peerState(in.ChildID); len(p.causes) < turntrace.MaxPendingLinks {
			p.causes[id] = cause
		}
	}
	return id, nil
}

func peerTimerKey(id string) string { return "peer-inbox:" + id }
func peerKickKey(id string) string  { return "peer-kick:" + id }

// kickPeerInbox schedules a delivery attempt now. A separate key from the
// deadline timer, so a kick never replaces a later deadline and a status
// observer never runs delivery I/O on its own goroutine.
func (c *Controller) kickPeerInbox(id string) {
	if c.inbox == nil || c.stopping.Load() {
		return
	}
	q := c.inbox
	c.at(peerKickKey(id), c.now(), func() { c.flushPeers(q, id) })
}

// kickTrackedPeerInbox kicks only a target this daemon holds peer state for:
// one with pending peer rows, a debounce window or a spent bucket. A status
// change of any other child costs nothing.
func (c *Controller) kickTrackedPeerInbox(id string) {
	if _, ok := c.peerStates.Load(id); ok {
		c.kickPeerInbox(id)
	}
}

// forgetPeerInbox drops a target's scheduling state and timers. Its rows are
// the caller's business.
func (c *Controller) forgetPeerInbox(id string) {
	unlock := c.lockPeerInbox(id)
	defer unlock()
	c.cancelTimer(peerTimerKey(id))
	c.cancelTimer(peerKickKey(id))
	c.peerStates.Delete(id)
}

// peerSelection decides, from row metadata in acceptance order, which rows
// one batch carries.
type peerSelection struct {
	p        *peerInboxState
	now      time.Time
	busy     bool
	size     int
	taken    int
	held     map[string]bool
	contrib  map[string]bool
	refillAt time.Time
}

func (s *peerSelection) pick(m inbox.PeerMeta) inbox.PeerVerdict {
	if s.p.waiting[m.ID] || s.held[m.Key] {
		return inbox.PeerSkip
	}
	// An exhausted sender is held, every later row of it too, so a sender's
	// rows are never delivered out of order. Other senders proceed.
	if !s.busy && !s.contrib[m.Key] {
		if cr := s.p.credit(m.Key, s.now); cr.tokens <= 0 {
			s.held[m.Key] = true
			s.refillAt = earlierPeerTime(s.refillAt, cr.next)
			return inbox.PeerSkip
		}
	}
	// Size is a lower bound of the row's frame share: stop reading bodies once
	// a frame could not carry them. peerBatch trims to the exact size.
	if s.taken > 0 && s.size+m.Size > protocol.MaxFrameBytes {
		return inbox.PeerStop
	}
	s.size += m.Size
	s.taken++
	s.contrib[m.Key] = true
	return inbox.PeerTake
}

// flushPeers delivers what the target's pending peer rows allow now, and
// arms the next deadline: the debounce window, a held sender's refill, or a
// retry after a failed hand-off. A status change, an activation or a budget
// release kicks it; nothing polls a held target.
func (c *Controller) flushPeers(q *inbox.Queue, id string) {
	unlock := c.lockPeerInbox(id)
	defer unlock()
	if c.stopping.Load() {
		return
	}
	c.schedGate.mu.Lock()
	ready := c.schedGate.open
	c.schedGate.mu.Unlock()
	if !ready {
		// Budget breaches are seeded at the end of the boot walk; a wake
		// before then could start a turn for a halted target.
		c.at(peerTimerKey(id), c.now().Add(peerRetry), func() { c.flushPeers(q, id) })
		return
	}
	if _, held := c.compactionHeld(id); held {
		return
	}
	target, ok := c.st.Get(id)
	if !ok || target.Kind == protocol.KindScript || !c.ownsRefreshRecipient(id) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := c.peerState(id)
	var next time.Time
	more := false
	// keep is false only once a scan has found no pending peer row left.
	keep := true
	// Bound one callback's work under a large backlog; a full run of batches
	// re-arms at once.
	for range 32 {
		more = false
		now := c.now()
		p.mature(now)
		next = p.due
		snap, ok := c.st.Get(id)
		if !ok {
			break
		}
		busy := peerMidTurn(snap.Status)
		if !busy {
			// A wake goes only to an idle target with budget; booting,
			// maintenance, compaction and a halted budget hold the rows.
			if snap.Status != protocol.StatusIdle {
				break
			}
			if _, halted := c.budgetHalted(id); halted {
				break
			}
		}
		sel := &peerSelection{p: p, now: now, busy: busy, held: map[string]bool{}, contrib: map[string]bool{}}
		delivered, remaining, err := q.DeliverPeer(ctx, id, sel.pick, func(rows []inbox.Inbound) ([]string, bool, error) {
			b, err := peerBatch(id, target.Kind, rows)
			if err != nil {
				return nil, false, err
			}
			// Each accepted send in the batch links the turn the batch
			// enters, armed before the write so it precedes that turn.
			var links []turntrace.Link
			for _, rowID := range b.IDs {
				if cause, ok := p.causes[rowID]; ok {
					links = append(links, c.trace.LinkNext(id, cause.sc, cause.reason))
				}
			}
			ack, err := c.deliverInbox(ctx, b)
			if err != nil {
				for _, l := range links {
					l.Withdraw()
				}
				return nil, false, err
			}
			for _, rowID := range b.IDs {
				delete(p.causes, rowID)
			}
			if !busy {
				debited := map[string]bool{}
				for _, r := range rows[:len(b.IDs)] {
					if !debited[r.Key] {
						debited[r.Key] = true
						p.debit(r.Key, now)
					}
				}
			}
			return b.IDs, ack, nil
		})
		next = earlierPeerTime(next, sel.refillAt)
		keep = remaining
		if err != nil {
			if !quietDeferral(err) {
				slog.Warn("peer inbox: delivery deferred after error", "childId", id, "error", err)
			}
			p.retry = min(time.Minute, max(peerRetry, 2*p.retry))
			next = earlierPeerTime(c.now().Add(p.retry), next)
			break
		}
		p.retry = 0
		if !delivered {
			break
		}
		more = true
	}
	if more {
		next = c.now()
	}
	for sender := range p.credits {
		p.credit(sender, c.now())
	}
	if next.IsZero() {
		c.cancelTimer(peerTimerKey(id))
		if !keep && len(p.credits) == 0 && len(p.waiting) == 0 {
			c.peerStates.Delete(id)
		}
		return
	}
	c.at(peerTimerKey(id), next, func() { c.flushPeers(q, id) })
}

// peerBatch assembles rows, in acceptance order, into one steer whose frame
// for a recipient of kind fits protocol.MaxFrameBytes including its trailing
// newline. Rows that do not fit stay pending for the next batch.
func peerBatch(id, kind string, rows []inbox.Inbound) (inbox.Batch, error) {
	b := inbox.Batch{ChildID: id, Mode: inbox.ModeSteer, Peer: true}
	size, err := peerFrameOverhead(kind)
	if err != nil {
		return b, err
	}
	for _, r := range rows {
		n, err := peerShare(r)
		if err != nil {
			return b, err
		}
		if len(b.IDs) > 0 {
			n += 2 // the joining newline, escaped
		}
		if size+n+1 > protocol.MaxFrameBytes {
			if len(b.IDs) == 0 {
				return b, fmt.Errorf("peer row %s exceeds the frame limit", r.ID)
			}
			break
		}
		size += n
		b.IDs = append(b.IDs, r.ID)
		b.Frags = append(b.Frags, r.Text)
		b.Attachments = append(b.Attachments, r.Attachments...)
	}
	return b, nil
}

// peerShare is what row r adds to a peer frame: its own one-row frame less
// the empty frame. Rendering wraps the joined bodies once and JSON escapes
// byte by byte, so the shares and the joins add up to the frame exactly. The
// header is the same in both frames, so the share does not depend on the
// recipient's kind.
func peerShare(r inbox.Inbound) (int, error) {
	n, err := promptFrameBytes(inbox.Inbound{ChildID: r.ChildID, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Text: r.Text, Attachments: r.Attachments}, protocol.KindFundi)
	if err != nil {
		return 0, err
	}
	empty, err := peerFrameOverhead(protocol.KindFundi)
	return n - empty, err
}

// peerFrameOverhead is the size of an empty peer frame for a recipient of
// kind: the envelope and that kind's header.
func peerFrameOverhead(kind string) (int, error) {
	return promptFrameBytes(inbox.Inbound{Mode: inbox.ModeSteer, Source: inbox.PeerSource}, kind)
}

// renderPeerMessage joins peer rows into one message envelope. Each row is
// one the daemon wrapped itself at accept, so only its outer wrapper is
// removed; envelope delimiters inside a body are literal text.
func renderPeerMessage(rows []string) (string, error) {
	var body strings.Builder
	for i, row := range rows {
		if i != 0 {
			body.WriteByte('\n')
		}
		kind, fragment, ok := inject.Classify(row)
		if !ok || kind != inject.KindMessage {
			fragment = row
		}
		body.WriteString(fragment)
	}
	return inject.Render(inject.KindMessage, body.String())
}
