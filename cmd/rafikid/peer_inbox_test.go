// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.opentelemetry.io/otel/trace"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/telemetry"
	"go.graveland.dev/rafiki/pkg/turntrace"
	"go.graveland.dev/rafiki/pkg/users"
)

// peerPending reads every pending peer row of childID, oldest first.
func peerPending(ctx context.Context, st inbox.PeerStore, childID string) ([]inbox.Inbound, error) {
	meta, err := st.PendingPeerMeta(ctx, childID, time.Time{}, "", 1<<20)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(meta))
	for _, m := range meta {
		ids = append(ids, m.ID)
	}
	return st.PeerRows(ctx, childID, ids)
}

// peerTestStore counts body reads and can fail one sent transition.
type peerTestStore struct {
	*inbox.Memory
	failMark  bool
	bodyReads atomic.Int64
	maxBodies atomic.Int64
	maxBytes  atomic.Int64
}

func (s *peerTestStore) MarkSent(ctx context.Context, ids []string) error {
	if s.failMark {
		s.failMark = false
		return errors.New("forced failed sent transition")
	}
	return s.Memory.MarkSent(ctx, ids)
}

func (s *peerTestStore) PeerRows(ctx context.Context, childID string, ids []string) ([]inbox.Inbound, error) {
	s.bodyReads.Add(1)
	if n := int64(len(ids)); n > s.maxBodies.Load() {
		s.maxBodies.Store(n)
	}
	rows, err := s.Memory.PeerRows(ctx, childID, ids)
	var n int64
	for _, r := range rows {
		n += int64(len(r.Text))
	}
	if n > s.maxBytes.Load() {
		s.maxBytes.Store(n)
	}
	return rows, err
}

type peerFrame struct {
	Clock       string
	Message     string
	Attachments []inbox.Attachment
}

type peerHarness struct {
	*Controller
	f      *clock.FakeClock
	rows   *peerTestStore
	frames []peerFrame
	raw    [][]byte
	failed bool
}

// peerFixture has a fundi "recipient" under "ancestor", a scheduler on a fake
// clock and an open schedule gate. Senders with no row are peers.
func peerFixture(t *testing.T, status protocol.Status) *peerHarness {
	t.Helper()
	c := newTestController(t)
	c.daemonID = ""
	c.st.Insert(&childstore.Session{ChildID: "ancestor", OwnerUserID: "u1", Kind: protocol.KindFundi, Status: protocol.StatusIdle, Labels: map[string]string{childstore.LabelRoot: "ancestor"}})
	c.st.Insert(&childstore.Session{ChildID: "recipient", OwnerUserID: "u1", Kind: protocol.KindFundi, Status: status, Labels: map[string]string{childstore.LabelParent: "ancestor", childstore.LabelRoot: "ancestor"}})
	f := clock.NewFakeClock(time.Unix(1000, 0))
	c.clk = f
	c.sched = sched.New(f, time.Second)
	t.Cleanup(c.sched.Stop)
	c.schedGate.open = true
	s := &peerTestStore{Memory: inbox.NewMemory()}
	c.inbox = c.newInboxQueue(s)
	h := &peerHarness{Controller: c, f: f, rows: s}
	c.sendFrameFn = func(_ string, raw json.RawMessage) error {
		if h.failed {
			h.failed = false
			return errors.New("forced enqueue failure")
		}
		var fr peerFrame
		assert.NewAborting(t).NoError(json.Unmarshal(raw, &fr), "read injection")
		if clock, rest, ok := inject.SplitClock(fr.Message); ok {
			fr.Clock = clock
			fr.Message = rest
		}
		if kind, body, ok := inject.Classify(fr.Message); ok && kind == inject.KindMessage {
			fr.Message = body
		}
		h.frames = append(h.frames, fr)
		h.raw = append(h.raw, append([]byte(nil), raw...))
		return nil
	}
	return h
}

func (h *peerHarness) send(t *testing.T, sender, body string, imgs ...inbox.Attachment) string {
	t.Helper()
	id, err := h.trySend(sender, body, imgs...)
	assert.NewAborting(t).NoError(err, "accept message")
	return id
}

func (h *peerHarness) trySend(sender, body string, imgs ...inbox.Attachment) (string, error) {
	in := inbox.Inbound{ChildID: "recipient", Mode: inbox.ModeSteer, Text: body, Attachments: imgs}
	if sender != "" {
		h.routeAgentMessage(sender, &in)
	}
	return h.acceptAndDeliver(context.Background(), in)
}

func (h *peerHarness) pending(t *testing.T) []inbox.Inbound {
	t.Helper()
	rows, err := peerPending(t.Context(), h.rows, "recipient")
	assert.NewAborting(t).NoError(err, "read pending rows")
	return rows
}

func (h *peerHarness) messages() []string {
	var out []string
	for _, f := range h.frames {
		out = append(out, f.Message)
	}
	return out
}

func TestPeerQuietWindowAndCeiling(t *testing.T) {
	h := peerFixture(t, protocol.StatusRunning)
	c := assert.NewAborting(t)
	// The quiet window: delivered peerQuiet after the last arrival.
	h.send(t, "A", "one")
	h.f.Advance(peerQuiet - time.Millisecond)
	h.send(t, "A", "two")
	h.f.Advance(peerQuiet - time.Millisecond)
	c.Empty(h.frames, "each arrival restarts the quiet window")
	h.f.Advance(time.Millisecond)
	c.EqDeep([]string{"one\ntwo"}, h.messages())

	// The ceiling: a steady stream is delivered peerCeiling after its first.
	for range 10 {
		h.send(t, "A", "tick")
		c.Len(h.frames, 1, "no send before quiet or ceiling")
		h.f.Advance(time.Second)
	}
	c.Len(h.frames, 2)
	c.Eq(strings.TrimSuffix(strings.Repeat("tick\n", 10), "\n"), h.frames[1].Message)
	c.Empty(h.pending(t))
}

func TestPeerSameSenderArrivalOrderAndNoReplacement(t *testing.T) {
	h := peerFixture(t, protocol.StatusRunning)
	c := assert.NewAborting(t)
	img := inbox.Attachment{MediaType: "image/png", Data: []byte{1, 2}}
	first := h.send(t, "A", "first", img)
	second := h.send(t, "A", "second")
	rows := h.pending(t)
	c.EqDeep([]string{first, second}, []string{rows[0].ID, rows[1].ID}, "two rows, one per message")
	c.Eq(inbox.PeerSource, rows[0].Source)
	c.Eq("A", rows[0].Key)
	h.f.Advance(peerQuiet)
	c.EqDeep([]string{"first\nsecond"}, h.messages())
	c.EqDiff([]inbox.Attachment{img}, h.frames[0].Attachments)
}

// A batch for a target that is mid-turn spends no token, however many arrive.
func TestPeerMidTurnBatchSpendsNothing(t *testing.T) {
	h := peerFixture(t, protocol.StatusRunning)
	c := assert.NewAborting(t)
	for range 5 {
		h.send(t, "A", "while busy")
		h.f.Advance(peerQuiet)
	}
	c.Len(h.frames, 5)
	h.st.SetStatus("recipient", protocol.StatusIdle)
	for i := range peerBurst {
		h.send(t, "A", "wake")
		h.f.Advance(peerQuiet)
		c.Len(h.frames, 6+i, "the full burst is still available")
	}
}

func TestPeerBurstThenHoldRefillReleases(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	start := h.f.Now()
	for i := range peerBurst {
		h.send(t, "A", "wake")
		h.f.Advance(peerQuiet)
		c.Len(h.frames, i+1)
	}
	held := h.send(t, "A", "held")
	h.f.Advance(peerQuiet)
	c.Len(h.frames, peerBurst, "fourth idle wake is held")
	rows := h.pending(t)
	c.Len(rows, 1)
	c.Eq(held, rows[0].ID, "held, never dropped")
	// The first debit was at start+peerQuiet; its refill releases the row.
	h.f.Advance(start.Add(peerQuiet+peerRefill).Sub(h.f.Now()) - time.Nanosecond)
	c.Len(h.frames, peerBurst)
	h.f.Advance(time.Nanosecond)
	c.Len(h.frames, peerBurst+1)
	c.Eq("held", h.frames[peerBurst].Message)
	c.Empty(h.pending(t))
}

func TestPeerHeldSenderReleasedWhenTargetStartsATurn(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	for range peerBurst {
		h.send(t, "A", "wake")
		h.f.Advance(peerQuiet)
	}
	h.send(t, "A", "held")
	h.f.Advance(peerQuiet)
	c.Len(h.frames, peerBurst)
	// A user message bypasses the peer path and starts a turn.
	h.send(t, "", "user")
	c.Len(h.frames, peerBurst+1)
	h.handleStatusChange("recipient", protocol.StatusRunning, protocol.StatusIdle)
	h.f.Advance(0)
	c.Len(h.frames, peerBurst+2)
	c.Eq("held", h.frames[peerBurst+1].Message)
	c.Empty(h.pending(t))
}

// One idle batch with senders A and B debits each once; an exhausted sender
// is held while another proceeds.
func TestPeerMixedBatchDebitsEachSenderAndHoldsOnlyTheExhausted(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	for range peerBurst {
		h.send(t, "A", "A1")
		h.send(t, "B", "B")
		h.send(t, "A", "A2")
		h.f.Advance(peerQuiet)
	}
	c.EqDeep([]string{"A1\nB\nA2", "A1\nB\nA2", "A1\nB\nA2"}, h.messages())
	heldA := h.send(t, "A", "held A")
	heldB := h.send(t, "B", "held B")
	h.send(t, "C", "fresh C")
	h.f.Advance(peerQuiet)
	c.Len(h.frames, peerBurst+1)
	c.Eq("fresh C", h.frames[peerBurst].Message, "exhausted A and B cannot ride along")
	rows := h.pending(t)
	c.Len(rows, 2)
	c.EqDeep([]string{heldA, heldB}, []string{rows[0].ID, rows[1].ID}, "every contributing sender was debited")
}

func TestPeerHoldsForInactiveStatusesAndBudgetHalt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status protocol.Status
		halted bool
	}{
		{"budget", protocol.StatusIdle, true},
		{"spawning", protocol.StatusSpawning, false},
		{"maintenance", protocol.StatusMaintenance, false},
		{"compacting", protocol.StatusCompacting, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := peerFixture(t, protocol.StatusIdle)
			c := assert.NewAborting(t)
			// Accepted first: a halt after acceptance holds, it never refuses.
			id := h.send(t, "peer", "pending until eligible")
			if tc.halted {
				h.breaches.mark("ancestor")
			}
			h.st.SetStatus("recipient", tc.status)
			h.f.Advance(peerQuiet)
			c.Empty(h.frames)
			rows := h.pending(t)
			c.Len(rows, 1)
			c.Eq(id, rows[0].ID)
			v, ok := h.peerStates.Load("recipient")
			c.True(ok, "a held row keeps its state for the next kick")
			c.Empty(v.(*peerInboxState).credits, "a hold spends nothing")
			if tc.halted {
				h.breaches.clear("ancestor")
				h.releaseHeldInbox("ancestor")
			} else {
				h.handleStatusChange("recipient", protocol.StatusIdle, tc.status)
			}
			h.f.Advance(0)
			c.Len(h.frames, 1)
			c.Empty(h.pending(t))
		})
	}
}

func TestPeerExemptionIsALiveAncestor(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	for range 5 {
		h.send(t, "ancestor", "direct")
	}
	c.Len(h.frames, 5, "an ancestor's messages are delivered at once, unlimited")
	c.Empty(h.pending(t))
	h.st.Insert(&childstore.Session{ChildID: "middle", Kind: protocol.KindFundi, Status: protocol.StatusExited, Labels: map[string]string{childstore.LabelParent: "ancestor"}})
	c.NoError(h.st.Update("recipient", func(s *childstore.Session) { s.Labels[childstore.LabelParent] = "middle" }))
	h.send(t, "ancestor", "through an exited child")
	c.Len(h.frames, 6)
	h.st.Delete("middle")
	id := h.send(t, "ancestor", "after close")
	c.Len(h.frames, 6, "a closed intermediate child ends the exemption")
	rows := h.pending(t)
	c.Len(rows, 1)
	c.Eq(id, rows[0].ID)
}

// A user send and a script sender's send never take the peer path: neither is
// routed. A script TARGET keeps one direct row per message.
func TestPeerExemptUserScriptSenderAndScriptTarget(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.send(t, "", "user one")
	h.send(t, "", "user two")
	c.Len(h.frames, 2)

	h.st.Insert(&childstore.Session{ChildID: "script", Kind: protocol.KindScript, Status: protocol.StatusIdle})
	sp := newControllerSpawner(h.Controller, "script")
	_, err := sp.Send(t.Context(), tools.SendSpec{ChildID: "recipient", Message: "from a script"})
	c.Error(err, "a script may only send to its descendants")
	c.NoError(h.st.Update("recipient", func(s *childstore.Session) { s.Labels[childstore.LabelParent] = "script" }))
	_, err = sp.Send(t.Context(), tools.SendSpec{ChildID: "recipient", Message: "from a script"})
	c.NoError(err)
	c.Len(h.frames, 3, "a script sender's message is delivered at once")
	c.Empty(h.pending(t))

	c.NoError(h.st.Update("recipient", func(s *childstore.Session) { s.Kind = protocol.KindScript }))
	first := h.send(t, "peer", "one")
	second := h.send(t, "peer", "two")
	c.Empty(h.pending(t), "no peer rows for a script target")
	stream := scriptStream{c: h.Controller, childID: "recipient"}
	for i, id := range []string{first, second} {
		ev, stop, err := stream.pollOnce(t.Context())
		c.NoError(err)
		c.False(stop)
		c.EqDiff([]string{id}, ev.GetText().GetMessageIds())
		c.Eq([]string{"one", "two"}[i], ev.GetText().GetText())
	}
	_, tracked := h.peerStates.Load("recipient")
	c.False(tracked, "a script target has no window or bucket")
}

func TestPeerMemoryRecoveryByFreshController(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	for range peerBurst {
		h.send(t, "A", "wake")
		h.f.Advance(peerQuiet)
	}
	id := h.send(t, "A", "held across a restart")
	h.f.Advance(peerQuiet)
	c.Len(h.frames, peerBurst)
	fresh := peerFixture(t, protocol.StatusIdle)
	fresh.rows = h.rows
	fresh.inbox = fresh.newInboxQueue(fresh.rows)
	c.Eq(id, fresh.pending(t)[0].ID)
	fresh.kickPeerInbox("recipient")
	fresh.f.Advance(0)
	c.EqDeep([]string{"held across a restart"}, fresh.messages(), "a new daemon starts with full buckets")
	c.Empty(fresh.pending(t))
}

func TestPeerFailedHandOffRetriesWithoutResend(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.failed = true
	h.rows.failMark = true
	h.send(t, "A", "first")
	h.f.Advance(peerQuiet)
	c.Empty(h.frames, "write failed")
	c.Len(h.pending(t), 1)
	h.f.Advance(peerRetry)
	c.Len(h.frames, 1)
	c.Len(h.pending(t), 1, "the sent mark failed")
	h.f.Advance(2 * peerRetry)
	c.Len(h.frames, 1, "the retry marks the rows without another frame")
	c.Empty(h.pending(t))
}

// peerRecipientKinds runs body once per recipient kind with the recipient set
// to that kind. A claude recipient has a live launch, so its frames carry a
// delivery uuid as in production.
func peerRecipientKinds(t *testing.T, body func(t *testing.T, h *peerHarness, kind string)) {
	for _, kind := range []string{protocol.KindFundi, protocol.KindClaude} {
		t.Run(kind, func(t *testing.T) {
			h := peerFixture(t, protocol.StatusRunning)
			if kind == protocol.KindClaude {
				assert.NewAborting(t).NoError(h.st.Update("recipient", func(s *childstore.Session) { s.Kind = protocol.KindClaude }))
				spec := child.SpawnSpec{ChildID: "recipient"}
				h.claudeDeliveries.attach(&child.Child{}, h.installChildHooks(&spec, protocol.KindClaude))
			}
			body(t, h, kind)
		})
	}
}

// A frame of exactly MaxFrameBytes including its newline is the largest
// accepted, and it is delivered whole; one more byte is refused at accept.
func TestPeerExactFrameBoundaryCountsTheNewline(t *testing.T) {
	peerRecipientKinds(t, func(t *testing.T, h *peerHarness, kind string) {
		c := assert.NewAborting(t)
		text := func(n int) string {
			in := inbox.Inbound{ChildID: "recipient", Mode: inbox.ModeSteer, Source: inbox.PeerSource, Text: strings.Repeat("x", n)}
			size, err := promptFrameBytes(in, kind)
			c.NoError(err)
			return strings.Repeat("x", n+protocol.MaxFrameBytes-1-size)
		}
		fits := text(1024)
		_, err := h.trySend("A", fits+"y")
		var ce *connectapi.ControllerError
		c.True(errors.As(err, &ce), "expected a refusal, got %v", err)
		c.Eq(protocol.ErrPayloadTooLarge, ce.Code)
		c.StrContains(ce.Message, "message would be 16777217 bytes")
		c.Empty(h.pending(t), "nothing persisted")

		h.send(t, "A", fits)
		h.f.Advance(peerQuiet)
		c.Len(h.raw, 1)
		// promptFrameBytes reserves the longest clock line the daemon can
		// render; the first frame's line is shorter, so the frame lands that
		// many bytes under the limit while still fitting whole.
		slack := len(maxWakeClockLine()) - len(inject.ClockLine(time.Unix(1000, 0), time.UTC, 0))
		c.Eq(protocol.MaxFrameBytes-slack, len(h.raw[0])+1, "frame plus newline")
		c.Eq(fits, h.frames[0].Message)
		if kind == protocol.KindClaude {
			c.Len(frameDeliveryUUID(h.raw[0]), 36, "the claude frame carries its delivery uuid")
		}

		// The reader keeps exactly that frame.
		fr := protocol.NewFrameReader(strings.NewReader(string(h.raw[0])+"\n"), protocol.MaxFrameBytes)
		got, err := fr.ReadFrame()
		c.NoError(err)
		c.Eq(len(h.raw[0]), len(got))
	})
}

// Two rows that only fit one frame at a time are split at the row boundary,
// each frame within the limit including its newline.
func TestPeerBatchSplitsAtRowBoundaryWithNewline(t *testing.T) {
	peerRecipientKinds(t, func(t *testing.T, h *peerHarness, kind string) {
		c := assert.NewAborting(t)
		body := strings.Repeat("<", protocol.MaxFrameBytes/12)
		h.send(t, "A", body)
		h.send(t, "B", body+" tail")
		h.f.Advance(peerQuiet)
		c.EqDeep([]string{body, body + " tail"}, h.messages(), "no truncation or replacement")
		for _, raw := range h.raw {
			c.True(len(raw)+1 <= protocol.MaxFrameBytes)
		}

		// Two rows whose joined frame is exactly at the limit share one frame.
		share := func(text string) int {
			n, err := peerShare(inbox.Inbound{Text: text})
			c.NoError(err)
			return n
		}
		overhead, err := peerFrameOverhead(kind)
		c.NoError(err)
		a := strings.Repeat("a", 1024)
		room := protocol.MaxFrameBytes - 1 - overhead - share(a) - 2
		b := strings.Repeat("b", room-share(""))
		c.Eq(room, share(b))
		h.send(t, "A", a)
		h.send(t, "B", b)
		h.f.Advance(peerQuiet)
		c.Len(h.raw, 3)
		// The frame at raw[2] lands within wakeStampMinGap of the first stamped
		// frame, so it carries no clock line at all: the estimate reserved the
		// longest clock line and its escaped newline.
		c.Eq(protocol.MaxFrameBytes-len(maxWakeClockLine())-2, len(h.raw[2])+1)
		c.Eq(a+"\n"+b, h.frames[2].Message)

		// One byte more and the joined frame would fill the reader's limit
		// without its newline: the rows go in two frames.
		h.send(t, "A", a)
		h.send(t, "B", b+"b")
		h.f.Advance(peerQuiet)
		c.EqDeep([]string{a, b + "b"}, h.messages()[3:])
		for _, raw := range h.raw[3:] {
			c.True(len(raw)+1 <= protocol.MaxFrameBytes)
		}
	})
}

// A large held backlog is scanned by metadata; bodies are read only for the
// rows a batch can carry.
func TestPeerPendingBodyReadsAreBounded(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	for range peerBurst {
		h.send(t, "A", "wake")
		h.f.Advance(peerQuiet)
	}
	const backlog = 3 * inbox.PeerMetaPage
	for range backlog {
		h.send(t, "A", "held")
	}
	h.f.Advance(peerQuiet)
	c.Len(h.pending(t), backlog)
	h.rows.maxBodies.Store(0)
	h.send(t, "B", "fresh")
	h.f.Advance(peerQuiet)
	c.Eq("fresh", h.frames[len(h.frames)-1].Message)
	c.Eq(int64(1), h.rows.maxBodies.Load(), "only the deliverable row's body was read")

	// A mid-turn backlog drains in frames bounded by the body budget.
	h.st.SetStatus("recipient", protocol.StatusRunning)
	big := strings.Repeat("z", protocol.MaxFrameBytes/4)
	for range 8 {
		h.send(t, "C", big)
	}
	h.rows.maxBytes.Store(0)
	h.handleStatusChange("recipient", protocol.StatusRunning, protocol.StatusIdle)
	h.f.Advance(peerQuiet)
	c.True(h.rows.maxBytes.Load() <= protocol.MaxFrameBytes+int64(len(big)),
		"at most one frame's worth of bodies per read, got %d bytes", h.rows.maxBytes.Load())
	c.Len(h.frames, 4+peerBurst-1+1, "the backlog drains in frame-sized batches")
	c.Empty(h.pending(t))
}

// An agent's send to its own descendant accepts and delivers on a detached
// context: a caller that is cancelled after the row commits still has it
// delivered at once.
func TestAgentSendToDescendantDeliversAfterCallerCancel(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.inbox = h.newInboxQueue(&cancelAfterAccept{Store: h.rows, cancel: cancel})
	_, err := newControllerSpawner(h.Controller, "ancestor").Send(ctx, tools.SendSpec{ChildID: "recipient", Message: "to my child"})
	c.NoError(err)
	c.Len(h.frames, 1, "delivered immediately despite the cancelled caller")
}

type cancelAfterAccept struct {
	inbox.Store
	cancel context.CancelFunc
}

func (s *cancelAfterAccept) Accept(ctx context.Context, in inbox.Inbound) (inbox.Inbound, error) {
	row, err := s.Store.Accept(ctx, in)
	s.cancel()
	return row, err
}

func TestPeerToolSendReturnsRowID(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.st.Insert(&childstore.Session{ChildID: "sibling", OwnerUserID: "u1", Kind: protocol.KindFundi, Status: protocol.StatusIdle, Labels: map[string]string{childstore.LabelParent: "ancestor", childstore.LabelRoot: "ancestor"}})
	res, err := newControllerSpawner(h.Controller, "sibling").Send(t.Context(), tools.SendSpec{ChildID: "recipient", Message: "hi"})
	c.NoError(err)
	rows := h.pending(t)
	c.Len(rows, 1)
	c.Eq(rows[0].ID, res.MessageID)
	res, err = newControllerSpawner(h.Controller, "ancestor").Send(t.Context(), tools.SendSpec{ChildID: "recipient", Message: "hi"})
	c.NoError(err)
	c.Eq("", res.MessageID, "a delivered message names no queued row")
}

func TestPeerConnectSendRoutesByAuthenticatedChild(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.st.Insert(&childstore.Session{ChildID: "sibling", OwnerUserID: "u1", Kind: protocol.KindFundi, Status: protocol.StatusIdle, Labels: map[string]string{childstore.LabelParent: "ancestor", childstore.LabelRoot: "ancestor"}})
	api := &connectapi.Server{}
	api.SetChildScopeSource(h.childScopeFor)
	api.SetInbox(connectAccepter{c: h.Controller})
	cctx := server.WithIdentity(t.Context(), &server.Identity{Via: server.ProvenanceChildToken, ChildID: "sibling"})
	resp, err := api.Send(cctx, connect.NewRequest(&rafikiv1.SendRequest{ChildId: "recipient", Mode: rafikiv1.SendMode_SEND_MODE_PROMPT,
		Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "keep"}}}}}))
	c.NoError(err)
	rows := h.pending(t)
	c.Len(rows, 1)
	c.Eq(resp.Msg.GetMessageId(), rows[0].ID)
	c.Eq("sibling", rows[0].Key)
	c.Empty(h.frames)
	h.f.Advance(peerQuiet)
	c.Len(h.frames, 1)
}

func TestPeerRefusedForForeignAndVanishedTargets(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	pool := scratchPool(t)
	h := peerFixture(t, protocol.StatusIdle)
	h.daemonID = "mine"
	db := inboxdb.New(pool)
	h.inbox = h.newInboxQueue(db)
	add := func(id, daemon string) {
		h.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusRunning, Labels: map[string]string{"rafiki/daemon": daemon}})
		_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id,kind,status,spawned_at,daemon_id,labels)
     VALUES($1,'claude','running',now(),$2,jsonb_build_object('rafiki/daemon',$2::text))`, id, daemon)
		ck.NoError(err)
	}
	add("foreign", "theirs")
	add("vanishing", "mine")
	send := func(id string) error {
		_, err := h.acceptAndDeliver(ctx, inbox.Inbound{ChildID: id, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "A", Text: "keep"})
		return err
	}
	requireAgentSendError(t, send("foreign"), protocol.ErrUnavailable, "peer messages must be sent through the target's daemon")
	_, err := pool.Exec(ctx, `UPDATE conversations.child SET closed_at = now() WHERE child_id = 'vanishing'`)
	ck.NoError(err)
	requireAgentSendError(t, send("vanishing"), protocol.ErrUnavailable, "peer target is no longer available here")
	for _, id := range []string{"foreign", "vanishing"} {
		rows, err := peerPending(ctx, db, id)
		ck.NoError(err)
		ck.Empty(rows)
	}
}

func TestPeerDurableAcceptRecoveredByFreshController(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,status,spawned_at) VALUES('recipient','fundi','idle',now())`)
	ck.NoError(err)
	old := peerFixture(t, protocol.StatusIdle)
	old.inbox = old.newInboxQueue(inboxdb.New(pool))
	first := old.send(t, "A", "committed before the crash", inbox.Attachment{MediaType: "image/png", Data: []byte{1, 2, 3}})
	second := old.send(t, "B", "second")
	old.f.Advance(peerQuiet - time.Nanosecond)
	ck.Empty(old.frames)
	old.sched.Stop()

	fresh := peerFixture(t, protocol.StatusIdle)
	db := inboxdb.New(pool)
	fresh.inbox = fresh.newInboxQueue(db)
	rows, err := peerPending(ctx, db, "recipient")
	ck.NoError(err)
	ck.EqDeep([]string{first, second}, []string{rows[0].ID, rows[1].ID})
	plain, err := db.Pending(ctx, "recipient")
	ck.NoError(err)
	ck.Empty(plain, "peer rows are not in the ordinary read")
	fresh.kickPeerInbox("recipient")
	fresh.f.Advance(0)
	ck.EqDeep([]string{"committed before the crash\nsecond"}, fresh.messages())
	ck.EqDiff([]byte{1, 2, 3}, fresh.frames[0].Attachments[0].Data)
	rows, err = peerPending(ctx, db, "recipient")
	ck.NoError(err)
	ck.Empty(rows)
}

// One claude echo receipts every row of a peer batch, and an abort carries
// the whole batch into the resend.
func TestClaudeDeliveryPeerBatchReceiptsEveryRow(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newClaudeDeliveryHarness(t, "c_peer")
	hook, inst := h.launch(t, "c_peer")
	var written []string
	h.writeEcho(hook, &written, nil)
	accept := func(sender, text string) inbox.Inbound {
		wrapped, err := renderAgentMessage(sender, "", text)
		ck.NoError(err)
		row, err := h.store.Accept(context.Background(), inbox.Inbound{ChildID: "c_peer", Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: sender, Text: wrapped})
		ck.NoError(err)
		return row
	}
	deliver := func(rows ...inbox.Inbound) {
		b, err := peerBatch("c_peer", protocol.KindClaude, rows)
		ck.NoError(err)
		_, err = h.c.deliverInbox(context.Background(), b)
		ck.NoError(err)
	}
	r1, r2 := accept("c_a", "one"), accept("c_b", "two")
	deliver(r1, r2)
	ck.Len(written, 1, "one frame, one delivery uuid")
	ck.EqDiff([]string{r1.ID, r2.ID}, receipts(h.drain()))

	h.writeEcho(nil, &written, nil)
	r3, r4 := accept("c_a", "three"), accept("c_b", "four")
	deliver(r3, r4)
	h.drain()
	h.c.claudeDeliveries.beginAbort("c_peer")
	h.c.claudeDeliveries.endLaunch("c_peer", inst)
	lost := h.c.claudeDeliveries.takeCarried("c_peer")
	// The echoed batch had no response yet, so it is carried too, already
	// receipted; the unechoed one is carried with every row it covers.
	ck.Len(lost, 2)
	ck.True(lost[0].receipted)
	ck.Eq(r1.ID, lost[0].rowID)
	ck.EqDiff([]string{r2.ID}, lost[0].otherIDs)
	ck.False(lost[1].receipted)
	ck.Eq(r3.ID, lost[1].rowID)
	ck.EqDiff([]string{r4.ID}, lost[1].otherIDs)
	h.c.parkUndelivered("c_peer", lost)
	ck.EqDiff([]string{r3.ID, r4.ID}, receipts(h.drain()), "the resend receipts every row it replaces")
	parked := h.pending(t, "c_peer")
	ck.Len(parked, 1)
	_, _, firstStamped := inject.SplitClock(lost[0].text)
	ck.True(firstStamped, "the first peer frame carries the wake clock line")
	_, _, secondStamped := inject.SplitClock(lost[1].text)
	ck.False(secondStamped, "the second frame within the min gap carries none")
	_, body, ok := inject.Classify(parked[0].Text)
	ck.True(ok)
	ck.Eq("These 2 messages were not confirmed in a request before your previous turn was interrupted. "+
		"These are separate messages, oldest first.\n\n[message 1 of 2]\n"+lost[0].text+"\n\n[message 2 of 2]\n"+lost[1].text+"\n", body)
}

// committedThenErr commits an Accept and then reports the caller's context
// error, as inboxdb does when the reply to a committed insert is lost: the
// row it returns names only the ID it offered.
type committedThenErr struct{ *peerTestStore }

func (s committedThenErr) Accept(ctx context.Context, in inbox.Inbound) (inbox.Inbound, error) {
	row, err := s.peerTestStore.Accept(ctx, in)
	if err != nil {
		return inbox.Inbound{}, err
	}
	return inbox.Inbound{ID: row.ID}, context.Canceled
}

// A committed row whose reply was lost waits out the quiet window like any
// other, and never overtakes an earlier row from the same sender.
func TestPeerCommittedButErroredAcceptIsStillDelivered(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.inbox = h.newInboxQueue(committedThenErr{h.rows})
	_, err := h.trySend("A", "committed, reply lost")
	c.ErrorIs(err, context.Canceled)
	c.Len(h.pending(t), 1, "the row committed")
	h.f.Advance(0)
	c.Empty(h.frames, "nothing is delivered at time zero")
	h.f.Advance(peerQuiet)
	c.EqDeep([]string{"committed, reply lost"}, h.messages(), "the window armed at accept delivers it")
	c.Empty(h.pending(t))

	h.inbox = h.newInboxQueue(h.rows)
	h.send(t, "A", "earlier")
	h.f.Advance(time.Second)
	h.inbox = h.newInboxQueue(committedThenErr{h.rows})
	_, err = h.trySend("A", "later, reply lost")
	c.ErrorIs(err, context.Canceled)
	h.f.Advance(0)
	c.Len(h.frames, 1, "neither row is delivered inside the window")
	h.f.Advance(peerQuiet)
	c.EqDeep([]string{"earlier\nlater, reply lost"}, h.messages()[1:], "same-sender order is kept")
	c.Empty(h.pending(t))
}

// At boot the schedule gate is closed until budget breaches are seeded; a
// flush then re-arms itself and delivers once the gate opens.
func TestPeerClosedScheduleGateRetries(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.schedGate.mu.Lock()
	h.schedGate.open = false
	h.schedGate.mu.Unlock()
	h.send(t, "A", "after boot")
	h.f.Advance(peerQuiet)
	c.Empty(h.frames)
	h.schedGate.mu.Lock()
	h.schedGate.open = true
	h.schedGate.mu.Unlock()
	h.f.Advance(peerRetry)
	c.EqDeep([]string{"after boot"}, h.messages())
}

// A target whose row now belongs to another daemon is not delivered to.
func TestPeerFlushSkipsATargetThisDaemonDoesNotOwn(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	h.send(t, "A", "accepted while owned")
	h.daemonID = "mine"
	c.NoError(h.st.Update("recipient", func(s *childstore.Session) {
		s.Kind = protocol.KindClaude
		s.Labels["rafiki/daemon"] = "theirs"
	}))
	h.f.Advance(peerCeiling)
	c.Empty(h.frames)
	c.Len(h.pending(t), 1)
}

// After a restart no peer state survives. Resume must hand the pending row
// to the activated child and then record the hand-off in the inbox store.
func TestPeerPendingRowDeliveredByResumeAfterRestart(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		checkPeerResumeHandOff(t, inbox.NewMemory())
	})
	t.Run("postgres", func(t *testing.T) {
		pool := scratchPool(t)
		id := checkPeerResumeHandOff(t, inboxdb.New(pool))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var state string
		ck := assert.NewAborting(t)
		ck.NoError(pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id = $1`, id).Scan(&state))
		ck.Eq("consumed", state, "the row was consumed, not just removed from the pending read")
	})
}

type peerResumeStore interface {
	inbox.Store
	inbox.PeerStore
}

func checkPeerResumeHandOff(t *testing.T, store peerResumeStore) string {
	t.Helper()
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.schedGate.open = true
	ctrl.inbox = ctrl.newInboxQueue(store)
	ctx := t.Context()
	res, err := ctrl.Spawn(ctx, protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t), NoSession: true}, users.Identity{})
	ck.Require().NoError(err, "spawn")
	id := res.ChildID
	killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = ctrl.Kill(killCtx, id, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "kill")
	waitForExited(t, ctrl.st, id, 5*time.Second)

	// What the previous daemon left: a committed peer row and no state.
	const body = "left before the restart"
	wrapped, err := renderAgentMessage("c_peer", "", body)
	ck.NoError(err)
	row, err := store.Accept(ctx, inbox.Inbound{ChildID: id, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "c_peer", Text: wrapped})
	ck.NoError(err)
	ctrl.peerStates.Delete(id)

	observed := make(chan string, 1)
	finishWrite := make(chan struct{})
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, 5*time.Second)
	defer cancelDelivery()
	ctrl.sendFrameFn = func(childID string, raw json.RawMessage) error {
		var fr peerFrame
		if childID != id || json.Unmarshal(raw, &fr) != nil || !strings.Contains(fr.Message, body) {
			return nil
		}
		select {
		case observed <- fr.Message:
		case <-deliveryCtx.Done():
			return deliveryCtx.Err()
		}
		select {
		case <-finishWrite:
			return nil
		case <-deliveryCtx.Done():
			return deliveryCtx.Err()
		}
	}
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	_, err = ctrl.Resume(deliveryCtx, id, "")
	ck.Require().NoError(err, "resume")
	select {
	case msg := <-observed:
		ck.StrContains(msg, wrapped)
	case <-deliveryCtx.Done():
		t.Fatal("the resumed target was never handed its pending peer row")
	}

	// Seeing the frame in the callback is not a receipt. While the write is
	// held here the very same row must still be pending. Let the write finish,
	// then wait for DeliverPeer's separate store transition to commit.
	pending, err := store.PendingPeerMeta(deliveryCtx, id, time.Time{}, "", 2)
	ck.NoError(err)
	ck.Len(pending, 1)
	ck.Eq(row.ID, pending[0].ID)
	close(finishWrite)

	commitCtx, cancelCommit := context.WithTimeout(ctx, 5*time.Second)
	defer cancelCommit()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		pending, err := store.PendingPeerMeta(commitCtx, id, time.Time{}, "", 2)
		if commitCtx.Err() != nil {
			t.Fatalf("peer row %s did not leave pending after the frame write", row.ID)
		}
		ck.NoError(err)
		if len(pending) == 0 {
			return row.ID
		}
		select {
		case <-ticker.C:
		case <-commitCtx.Done():
			t.Fatalf("peer row %s still pending after the frame write", row.ID)
		}
	}
}

// A peer message links the turn its batch enters, not a turn that opens and
// ends while it waits out the debounce window. Each accepted send in the batch
// contributes its own link, and a failed hand-off withdraws them so the retry
// arms them once.
func TestPeerSendLinkArmedWhenTheBatchIsDelivered(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	tp, rec := newTraceObserver(t)
	h.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
	h.publishEvent("A", traceTurnStart())
	h.publishEvent("B", traceTurnStart())
	causeA := sendCause{sc: h.trace.TurnSpanContext("A"), reason: "send"}
	causeB := sendCause{sc: h.trace.TurnSpanContext("B"), reason: "send"}
	send := func(sender string, cause sendCause, body string) {
		in := inbox.Inbound{ChildID: "recipient", Mode: inbox.ModeSteer, Text: body}
		h.routeAgentMessage(sender, &in)
		_, err := h.acceptAndDeliver(withSendCause(context.Background(), cause), in)
		c.NoError(err)
	}
	send("A", causeA, "one")
	send("B", causeB, "two")

	// Another cause starts and ends a turn inside the window.
	links, trigger := traceTurnLinks(t, h.Controller, rec, "recipient")
	c.Empty(h.frames)
	c.Len(links, 0, "a turn inside the window takes no peer link")
	c.Eq("unknown", trigger)

	h.failed = true
	h.f.Advance(peerQuiet)
	c.Empty(h.frames, "the first hand-off failed")
	h.f.Advance(peerRetry)
	c.EqDeep([]string{"one\ntwo"}, h.messages())
	links, trigger = traceTurnLinks(t, h.Controller, rec, "recipient")
	var got []trace.SpanID
	for _, l := range links {
		got = append(got, l.SpanContext.SpanID())
	}
	c.EqDeep([]trace.SpanID{causeA.sc.SpanID(), causeB.sc.SpanID()}, got, "one link per accepted send, armed once")
	c.Eq("send", trigger)
}

// A held target retains at most turntrace.MaxPendingLinks peer trace causes:
// rows accepted past the bound keep no cause, so a long hold cannot grow the
// map, and every message is still delivered, in order, with the oldest rows'
// links.
func TestPeerHeldBacklogRetainsBoundedTraceCauses(t *testing.T) {
	h := peerFixture(t, protocol.StatusIdle)
	c := assert.NewAborting(t)
	tp, rec := newTraceObserver(t)
	h.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
	h.st.SetStatus("recipient", protocol.StatusMaintenance)
	const n = turntrace.MaxPendingLinks + 4
	var want []string
	var causes []trace.SpanID
	for i := range n {
		var tid trace.TraceID
		var sid trace.SpanID
		tid[0], sid[0] = 1, byte(i+1)
		cause := sendCause{sc: trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled}), reason: "send"}
		body := fmt.Sprintf("m%d", i)
		in := inbox.Inbound{ChildID: "recipient", Mode: inbox.ModeSteer, Text: body}
		h.routeAgentMessage("A", &in)
		_, err := h.acceptAndDeliver(withSendCause(context.Background(), cause), in)
		c.NoError(err)
		want = append(want, body)
		causes = append(causes, sid)
		h.f.Advance(peerQuiet)
	}
	c.Empty(h.frames, "delivery is held")
	v, ok := h.peerStates.Load("recipient")
	c.True(ok)
	c.Len(v.(*peerInboxState).causes, turntrace.MaxPendingLinks, "causes are bounded while held")

	h.handleStatusChange("recipient", protocol.StatusIdle, protocol.StatusMaintenance)
	h.f.Advance(0)
	c.EqDeep([]string{strings.Join(want, "\n")}, h.messages(), "every message delivered in order")
	c.Empty(h.pending(t))
	c.Empty(v.(*peerInboxState).causes, "delivered rows release their causes")
	links, _ := traceTurnLinks(t, h.Controller, rec, "recipient")
	var got []trace.SpanID
	for _, l := range links {
		got = append(got, l.SpanContext.SpanID())
	}
	c.EqDeep(causes[:turntrace.MaxPendingLinks], got, "the oldest rows carry the links")
}
