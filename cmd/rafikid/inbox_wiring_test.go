// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

func TestBuildInjectionFrameShapes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		batch        inbox.Batch
		id           string
		deliveryUUID string
		want         string
	}{
		{
			name:  "direct prompt",
			batch: inbox.Batch{ChildID: "c_1", Mode: inbox.ModePrompt, Frags: []string{"hello"}},
			id:    "F1",
			want:  `{"type":"prompt","id":"F1","message":"hello"}`,
		},
		{
			name:  "direct steer",
			batch: inbox.Batch{ChildID: "c_1", Mode: inbox.ModeSteer, Frags: []string{"stop"}},
			id:    "F1",
			want:  `{"type":"steer","id":"F1","message":"stop"}`,
		},
		{
			name:         "a direct message names itself for the acceptance echo",
			batch:        inbox.Batch{ChildID: "c_1", Mode: inbox.ModePrompt, Frags: []string{"hello"}},
			id:           "F1",
			deliveryUUID: "0198e5f2-9c3a-7def-8a1b-4c2d9e0f1a2b",
			want:         `{"type":"prompt","id":"F1","delivery_uuid":"0198e5f2-9c3a-7def-8a1b-4c2d9e0f1a2b","message":"hello"}`,
		},
		{
			name:  "abort carries no id: nothing acks it",
			batch: inbox.Batch{ChildID: "c_1", Mode: inbox.ModeAbort},
			id:    "F1",
			want:  `{"type":"abort"}`,
		},
		{
			name: "fragments are wrapped once, with the source named",
			batch: inbox.Batch{
				ChildID: "c_1", Mode: inbox.ModePrompt, Source: "subagents",
				Frags: []string{"a settled", "b settled"},
			},
			id: "F1",
			// json.Marshal escapes <, > and & — as the frame builder this
			// replaced always did. The child's decoder undoes it; the bytes on
			// the wire are what is pinned here.
			want: `{"type":"prompt","id":"F1","message":"\u003crafiki-event source=\"subagents\"\u003e\na settled\nb settled\n\u003c/rafiki-event\u003e"}`,
		},
		{
			name: "a daemon nudge is wrapped and typed like any other injection",
			batch: inbox.Batch{
				ChildID: "c_1", Mode: inbox.ModePrompt,
				Source: "daemon-restart", Frags: []string{"continue where you stopped"},
			},
			id:   "F1",
			want: `{"type":"prompt","id":"F1","message":"\u003crafiki-event source=\"daemon-restart\"\u003e\ncontinue where you stopped\n\u003c/rafiki-event\u003e"}`,
		},
		{
			name:  "no frame id: nothing to ack, so no id is written",
			batch: inbox.Batch{ChildID: "c_1", Mode: inbox.ModeSteer, Frags: []string{"LOST"}},
			id:    "",
			want:  `{"type":"steer","message":"LOST"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			got, err := buildInjectionFrame(tc.batch, tc.id, tc.deliveryUUID, "")
			c.Require().NoError(err, "buildInjectionFrame")
			c.Eq(tc.want, string(got), "frame =\n  %s\nwant\n", got)
		})
	}
}

func TestInboundFromFrameClassifies(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, tc := range []struct {
		frame    string
		wantOK   bool
		wantMode inbox.Mode
		wantText string
	}{
		{`{"type":"prompt","message":"hi"}`, true, inbox.ModePrompt, "hi"},
		{`{"type":"steer","message":"stop"}`, true, inbox.ModeSteer, "stop"},
		{`{"type":"abort"}`, true, inbox.ModeAbort, ""},
		{`{"type":"get_state","id":"1"}`, false, 0, ""},
		{`{"type":"extension_ui_response","id":"1"}`, false, 0, ""},
		{`{"type":"new_session","id":"1"}`, false, 0, ""},
		{`not json`, false, 0, ""},
	} {
		in, ok := inboundFromFrame("c_1", json.RawMessage(tc.frame))
		c.Require().Eq(tc.wantOK, ok, "inboundFromFrame(%s) ok = %v, want", tc.frame, ok)
		if !ok {
			continue
		}
		c.False(in.Mode != tc.wantMode || in.Text != tc.wantText, "inboundFromFrame(%s) = %+v, want mode %v text %q", tc.frame, in, tc.wantMode, tc.wantText)
	}
}

func TestConsumeFramesMapsFrameIdsToRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	rec, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"})
	ck.Require().NoError(err, "Accept")
	ck.Require().NoError(st.MarkSent(ctx, []string{rec.ID}), "MarkSent")

	c := &Controller{
		inbox:      inbox.NewQueue(inbox.QueueConfig{Store: st}),
		sentFrames: map[string]sentFrame{"F1": {childID: "c_1", rowIDs: []string{rec.ID}}},
	}
	c.consumeFrames([]string{"F1"})

	rows, _ := st.Pending(ctx, "c_1")
	ck.Empty(rows, "the acked row should be terminal, still pending")
	_, still := c.sentFrames["F1"]
	ck.False(still, "an acked frame must be forgotten")
}

// TestDeliverInboxDefersForScriptChildren pins the delivery contract wave 3
// introduced: a script child's batch is neither written to stdin nor
// consumed — it stays PENDING for the child's Receive stream (the deferred
// sentinel) — while every other kind keeps today's shape (claude: consumed
// on the write; fundi: sent for an ack). The nil-error-but-consumed shape
// would be the wave-2 review's F1 bug class all over again, so the test
// asserts on the ROW STATE, not just the return.
func TestDeliverInboxDefersForScriptChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()

	accept := func(childID string) (string, inbox.Store, inbox.Batch) {
		st := inbox.NewMemory()
		in := inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: "hello " + childID}
		rec, err := st.Accept(ctx, in)
		ck.NoError(err, "Accept")
		rows, err := st.Pending(ctx, childID)
		ck.NoError(err, "Pending")
		batches := inbox.Coalesce(rows, inbox.BatchConfig{MaxFragments: 30, MaxBytesPerFlush: 65536})
		ck.Len(batches, 1, "Coalesce = %d batches, want 1", len(batches))
		return rec.ID, st, batches[0]
	}

	// A script child: deferred, row pending, nothing written.
	rowID, st, batch := accept("c_script")
	c := &Controller{st: childstore.New(), cm: newChildManager(), inbox: inbox.NewQueue(inbox.QueueConfig{Store: st})}
	c.st.Insert(&childstore.Session{ChildID: "c_script", Kind: protocol.KindScript, Status: protocol.StatusStreaming})
	awaitAck, err := c.deliverInbox(ctx, batch)
	ck.False(err == nil || !errors.Is(err, errInboxDeferred), "script child delivery = (%v, %v), want the deferred sentinel", awaitAck, err)
	if rows, _ := st.Pending(ctx, "c_script"); len(rows) != 1 || rows[0].ID != rowID {
		t.Fatalf("the script child's row must stay pending for its Receive stream; pending = %+v", rows)
	}

	// The sentinel is a distinct value, so an opportunistic caller can tell
	// "queued, nothing to see here" from a real failure without string
	// matching.
	if _, err := c.deliverInbox(ctx, batch); !errors.Is(err, errInboxDeferred) {
		t.Fatalf("a second delivery must defer the same way, got %v", err)
	}
}

// consumeRecorder records each MarkConsumed call as a separate set.
//
// The separation is the whole point: Queue.Consume takes the per-child lock on
// the childID it is handed but passes the id slice straight to the store,
// which checks nothing. One call carrying both children's rows means a
// childID was borrowed from the first frame and used to lock child A while
// mutating child B.
type consumeRecorder struct {
	inbox.Store
	mu    sync.Mutex
	calls [][]string
}

func (r *consumeRecorder) MarkConsumed(ctx context.Context, ids []string) error {
	r.mu.Lock()
	r.calls = append(r.calls, append([]string(nil), ids...))
	r.mu.Unlock()
	return r.Store.MarkConsumed(ctx, ids)
}

func TestConsumeFramesGroupsByChild(t *testing.T) {
	ck := assert.NewCollecting(t)
	base := inbox.NewMemory()
	rec := &consumeRecorder{Store: base}
	ctx := context.Background()

	rowFor := func(childID string) string {
		t.Helper()
		r, err := base.Accept(ctx, inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: "hi"})
		ck.Require().NoError(err, "Accept")
		ck.Require().NoError(base.MarkSent(ctx, []string{r.ID}), "MarkSent")
		return r.ID
	}
	rowA, rowB := rowFor("c_a"), rowFor("c_b")

	c := &Controller{
		inbox: inbox.NewQueue(inbox.QueueConfig{Store: rec}),
		sentFrames: map[string]sentFrame{
			"FA": {childID: "c_a", rowIDs: []string{rowA}},
			"FB": {childID: "c_b", rowIDs: []string{rowB}},
		},
	}
	c.consumeFrames([]string{"FA", "FB"})

	rec.mu.Lock()
	calls := rec.calls
	rec.mu.Unlock()

	ck.Require().Len(calls, 2, "MarkConsumed calls = %d (%v); want one per child — a single call means "+
		"one child's lock was held while another child's rows were mutated", len(calls), calls)
	want := map[string]string{rowA: "c_a", rowB: "c_b"}
	for _, ids := range calls {
		ck.Require().Len(ids, 1, "a per-child call carried %d ids (%v); want 1", len(ids), ids)
		if _, ok := want[ids[0]]; !ok {
			t.Fatalf("unexpected row id %q in call %v", ids[0], ids)
		}
		delete(want, ids[0])
	}
	ck.Require().Empty(want, "rows never consumed")
	for _, child := range []string{"c_a", "c_b"} {
		rows, _ := base.Pending(ctx, child)
		ck.Empty(rows, "%s still has pending rows", child)
	}
}

// TestForgetFramesIsScopedToOneChild: the bookkeeping for a dead child goes,
// and nobody else's does. It leaves the ROWS alone — whether they are reset
// (the child may be resumed) or dropped is the caller's decision.
func TestForgetFramesIsScopedToOneChild(t *testing.T) {
	c := &Controller{sentFrames: map[string]sentFrame{
		"FA":  {childID: "c_a", rowIDs: []string{"r1"}},
		"FA2": {childID: "c_a", rowIDs: []string{"r2"}},
		"FB":  {childID: "c_b", rowIDs: []string{"r3"}},
	}}
	c.forgetFrames("c_a")

	assert.NewAborting(t).Len(c.sentFrames, 1, "sentFrames")
	if _, ok := c.sentFrames["FB"]; !ok {
		t.Errorf("another child's unconfirmed frame was forgotten: %+v", c.sentFrames)
	}
}

// acceptRecorder counts what Send submitted to the durable store.
type acceptRecorder struct {
	inbox.Store
	mu   sync.Mutex
	rows []inbox.Inbound
}

func (r *acceptRecorder) Accept(ctx context.Context, in inbox.Inbound) (inbox.Inbound, error) {
	out, err := r.Store.Accept(ctx, in)
	if err == nil {
		r.mu.Lock()
		r.rows = append(r.rows, out)
		r.mu.Unlock()
	}
	return out, err
}

func (r *acceptRecorder) accepted() []inbox.Inbound {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]inbox.Inbound(nil), r.rows...)
}

// TestSendPersistsTurnBoundFramesAndPassesControlFramesThrough is the
// classifier's contract: work for a turn becomes a row, a control frame never
// does. Persisting a control frame would replay a get_state — or worse, a
// cancellation — into an unrelated later turn.
func TestSendPersistsTurnBoundFramesAndPassesControlFramesThrough(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	rec := &acceptRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)

	childID := spawnTestChild(t, ctrl, nil)

	c.NoError(ctrl.Send(childID, json.RawMessage(`{"type":"prompt","message":"hi"}`)), "Send(prompt)")
	rows := rec.accepted()
	c.False(len(rows) != 1 || rows[0].Mode != inbox.ModePrompt || rows[0].Text != "hi", "a prompt must be durably accepted before it is written; got %+v", rows)

	c.NoError(ctrl.Send(childID, json.RawMessage(`{"type":"get_state","id":"g1"}`)), "Send(get_state)")
	c.Len(rec.accepted(), 1, "a control frame must not be persisted; store now holds")
}

// TestSendRefusesADeadChildBeforePersisting: "durably accepted" is a promise.
// Making it for a child that has exited turns a clean error into a row nobody
// will ever consume.
func TestSendRefusesADeadChildBeforePersisting(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	rec := &acceptRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)

	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_gone", Status: protocol.StatusExited, StartedAt: time.Now(),
	})
	err := ctrl.Send("c_gone", json.RawMessage(`{"type":"prompt","message":"hi"}`))
	var ce *connectapi.ControllerError
	c.False(!errors.As(err, &ce) || ce.Code != protocol.ErrChildExited, "Send to an exited child = %v; want a coded child_exited error", err)
	c.Empty(rec.accepted(), "validation must run before persist; store holds")
}

// TestOrphanSteerArrivesAsASteer is the degraded path end to end: a PushSteer
// whose durable write failed is delivered without durability, and must still
// be a STEER. A prompt would wait for the next turn — which is the one thing
// an "executor lost" notice cannot do.
//
// Mutation check: hardcode inbox.ModePrompt in deliverOrphans' frame building
// and this test fails on the frame type.
func TestOrphanSteerArrivesAsASteer(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl := newTestController(t)
	childID := spawnTestChild(t, ctrl, nil)

	ctrl.flushInboxSource(childID, "executor", []inbox.Inbound{{
		ChildID: childID, Mode: inbox.ModeSteer, Source: "executor", Text: "executor lost",
	}})

	got := waitForChildFrame(t, ctrl, childID, "steer")
	c.StrContains(got.Message, "executor lost", "the steer lost its text: %+v", got)
	c.StrContains(got.Message, `<rafiki-event source="executor">`, "the orphan lost its source wrapper: %+v", got)
	c.Eq("", got.ID, "an orphan has no rows and must not ask for an ack: %+v", got)
}

type blockedJobInboxRead struct {
	inbox.Store
	started, release chan struct{}
}

func (s blockedJobInboxRead) Pending(ctx context.Context, _ string) ([]inbox.Inbound, error) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
		return nil, errors.New("inbox unavailable")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestJobEventOrphanInjectedBeforeBlockedInboxRead(t *testing.T) {
	for _, mode := range []string{"prompt", "steer"} {
		t.Run(mode, func(t *testing.T) {
			const id = "c_job_owner"
			frames := make(chan json.RawMessage, 1)
			ctrl := &Controller{st: childstore.New(), sendFrameFn: func(_ string, frame json.RawMessage) error {
				frames <- frame
				return nil
			}}
			store := blockedJobInboxRead{inbox.NewMemory(), make(chan struct{}, 1), make(chan struct{})}
			ctrl.inbox = ctrl.newInboxQueue(store)
			done := make(chan struct{})
			defer func() {
				close(store.release)
				<-done
			}()
			go func() {
				defer close(done)
				flush := ctrl.flushInboxSource
				if mode == "steer" {
					flush = ctrl.flushInboxSourceSteer
				}
				flush(id, jobEventSource, []inbox.Inbound{{
					ChildID: id, Mode: inbox.ModePrompt, Source: jobEventSource, Text: "job finished",
				}})
			}()
			<-store.started
			select {
			case raw := <-frames:
				ck := assert.NewAborting(t)
				var got childFrame
				ck.NoError(json.Unmarshal(raw, &got))
				ck.Eq(mode, got.Type)
				ck.StrContains(got.Message, "job finished")
				ck.Eq("", got.ID, "an orphan has no durable rows to acknowledge")
			default:
				t.Fatal("job orphan was not injected before the inbox read blocked")
			}
		})
	}
}

// TestOrphansCoalesceLikeRows proves the degraded path shares the durable
// path's rules rather than reimplementing them: last-write-wins on the key,
// and any steer in the group makes the whole batch a steer.
func TestOrphansCoalesceLikeRows(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl := newTestController(t)
	childID := spawnTestChild(t, ctrl, nil)

	ctrl.flushInboxSource(childID, "subagents", []inbox.Inbound{
		{ChildID: childID, Mode: inbox.ModePrompt, Source: "subagents", Key: "c_w1", Text: "w1 first"},
		{ChildID: childID, Mode: inbox.ModePrompt, Source: "subagents", Key: "c_w1", Text: "w1 second"},
		{ChildID: childID, Mode: inbox.ModeSteer, Source: "subagents", Text: "budget exhausted"},
	})

	got := waitForChildFrame(t, ctrl, childID, "steer")
	c.NotStrContains(got.Message, "w1 first", "a superseded fragment survived")
	for _, want := range []string{"w1 second", "budget exhausted"} {
		c.StrContains(got.Message, want, "fragment")
	}
}

// --- helpers ---

// childFrame is the child-facing injection frame, decoded.
type childFrame struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Message string `json:"message"`
}

// waitForChildFrame polls the child's captured stdin frames for one of the
// given type and returns it decoded.
//
// Child.InSnapshot records the ORIGINAL normalized frame, before the
// provider's EncodeOutbound, which is what makes the frame's type observable
// here at all: a claude child re-encodes prompt and steer to the same user
// envelope on its way to stdin.
func waitForChildFrame(t *testing.T, ctrl *Controller, childID, frameType string) childFrame {
	t.Helper()
	ch, ok := ctrl.cm.Get(childID)
	assert.NewAborting(t).True(ok, "child %s is not live", childID)
	deadline := time.Now().Add(5 * time.Second)
	var seen []string
	for time.Now().Before(deadline) {
		seen = nil
		for _, raw := range ch.InSnapshot() {
			seen = append(seen, string(raw))
			var f childFrame
			if json.Unmarshal(raw, &f) == nil && f.Type == frameType {
				return f
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no %s frame reached the child; it saw %v", frameType, seen)
	return childFrame{}
}

// fakeClaudeScript writes a claude stand-in that announces a session and then
// blocks on stdin. It does NOT trap SIGINT, so the interrupt actually kills it,
// and it reports the supplied id on --resume.
func fakeClaudeScript(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(dir, "fakeclaude.sh")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"SID=fresh\n" +
		"for a in \"$@\"; do if [ \"$prev\" = \"--resume\" ]; then SID=$a; fi; prev=\"$a\"; done\n" +
		"printf '%s\\n' \"{\\\"type\\\":\\\"system\\\",\\\"subtype\\\":\\\"init\\\",\\\"session_id\\\":\\\"$SID\\\",\\\"model\\\":\\\"claude-opus-4-8\\\"}\"\n" +
		"while IFS= read -r line; do :; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake claude")
	return script
}

// TestConnectAbortToAClaudeChildIsNeverPersisted closes the hole the durable
// inbox opened in the Connect face: Server.Send goes straight to the Accepter,
// so an accepter that is the bare queue skips Controller.Send's classifier
// entirely and a claude abort becomes a ROW. A crash or a failed delivery
// between Accept and delivery would leave that row pending, and the idle drain
// would later deliver a stored cancellation as SIGINT+resume into an unrelated
// turn — the exact hazard "classify before persisting" exists to prevent.
//
// Mutation check: swap ctrl.connectInbox() for ctrl.inbox below and this test
// fails on the row count.
func TestConnectAbortToAClaudeChildIsNeverPersisted(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl, childID := newClaudeTestChild(t, fakeClaudeScript(t))
	rec := &acceptRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)

	before, ok := ctrl.cm.Get(childID)
	c.Require().True(ok, "child %s is not live", childID)
	pidBefore := before.PID()

	srv := connectapi.NewServer(nil)
	srv.SetInbox(ctrl.connectInbox())

	resp, err := srv.Send(context.Background(), connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: childID,
		Mode:    rafikiv1.SendMode_SEND_MODE_ABORT,
	}))
	c.Require().NoError(err, "Send(ABORT)")
	c.Require().Empty(rec.accepted(), "a claude abort must never become a row; store holds")
	// No row means no id to quote back. An invented one would resolve to
	// nothing in every store.
	c.Eq("", resp.Msg.GetMessageId(), "message_id")

	// And it must still abort: the interrupt path replaces the process under
	// the same child id.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if ch, ok := ctrl.cm.Get(childID); ok && ch.PID() != pidBefore && ch.Status() == protocol.StatusIdle {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the abort did not reach the interrupt path: no resumed process under the same child id")
}

// TestConnectAbortToAFundiChildStillQueues pins the other half: the diversion
// is scoped to the claude kind. A fundi child speaks abort natively, so its
// abort is an ordinary durable message and must be persisted and delivered.
//
// The child's KIND is what the classifier reads, so the fixture sets it
// directly on the store snapshot rather than paying for a real fundi spawn
// (which re-execs rafikid and needs a model); the live process underneath only
// has to accept a frame.
func TestConnectAbortToAFundiChildStillQueues(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl := newTestController(t)
	childID := spawnTestChild(t, ctrl, nil)
	c.Require().NoError(ctrl.st.Update(childID, func(s *childstore.Session) { s.Kind = protocol.KindFundi }), "relabel kind")
	rec := &acceptRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)

	srv := connectapi.NewServer(nil)
	srv.SetInbox(ctrl.connectInbox())

	resp, err := srv.Send(context.Background(), connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: childID,
		Mode:    rafikiv1.SendMode_SEND_MODE_ABORT,
	}))
	c.Require().NoError(err, "Send(ABORT)")
	rows := rec.accepted()
	c.Require().False(len(rows) != 1 || rows[0].Mode != inbox.ModeAbort, "a fundi abort must be durably accepted; store holds %+v", rows)
	c.Eq(rows[0].ID, resp.Msg.GetMessageId(), "message_id")
	// And it was DELIVERED, not merely stored: an abort awaits no ack, so a
	// successful write retires the row on the spot. A row still pending would
	// mean Accept persisted and nothing ever wrote it to the child.
	if pending, err := rec.Pending(context.Background(), childID); err != nil || len(pending) != 0 {
		t.Fatalf("row still pending after Send (err=%v): %+v — it was queued but never delivered", err, pending)
	}
}

// --- lifecycle: drain on idle, reset on exit, drop on forget, sweep on the scheduler job ---

// TestExitResetsSentRowsRatherThanDroppingThem pins the asymmetry the whole
// lifecycle rests on. An exit is NOT the moment a row becomes unrunnable: the
// child can be resumed, and its queue is exactly what a resume should run.
//
// Mutation check: swap Reset for Drop in releaseInboxOnExit and this fails.
func TestExitResetsSentRowsRatherThanDroppingThem(t *testing.T) {
	ck := assert.NewCollecting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	rec, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "work"})
	ck.Require().NoError(err, "Accept")
	ck.Require().NoError(st.MarkSent(ctx, []string{rec.ID}), "MarkSent")

	c := newTestController(t)
	c.inbox = inbox.NewQueue(inbox.QueueConfig{Store: st})
	c.sentFrames = map[string]sentFrame{"F1": {childID: "c_1", rowIDs: []string{rec.ID}}}
	c.releaseInboxOnExit("c_1")

	rows, err := st.Pending(ctx, "c_1")
	ck.Require().NoError(err, "Pending")
	ck.Require().Len(rows, 1, "an exited child's unconfirmed row must return to pending so a resume can run it; got %d", len(rows))
	ck.Empty(c.sentFrames, "the dead child's frame bookkeeping must go with it")
}

// TestForgetDropsTheQueue is the other half: forget is the one moment there
// will never be a turn again, so the rows terminate.
func TestForgetDropsTheQueue(t *testing.T) {
	ck := assert.NewAborting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	if _, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "work"}); err != nil {
		t.Fatalf("Accept: %v", err)
	}

	c := newTestController(t)
	c.inbox = inbox.NewQueue(inbox.QueueConfig{Store: st})
	c.dropInboxForForgotten("c_1", "child forgotten")

	rows, err := st.Pending(ctx, "c_1")
	ck.NoError(err, "Pending")
	ck.Empty(rows, "a forgotten child's queue must be dropped; %d rows survived", len(rows))
	// Dropped, not merely un-pending: a terminal row is what the retention
	// sweep can reach. A row left in any other state leaks forever.
	if n, err := st.Sweep(ctx, time.Now().Add(time.Hour)); err != nil || n != 1 {
		t.Fatalf("swept %d rows (err=%v); want 1 — the dropped row must be terminal", n, err)
	}
}

// TestForgetDoesNotDropInboxForAChildAnotherDaemonOwns is the multi-daemon
// trap in Forget's own inbox drop: loadChildren inserts every daemon's
// children into this daemon's local store as exited, including a child that
// is genuinely alive on ANOTHER daemon right now, and recoverOne writes
// exactly that placeholder status BEFORE its async resume goroutine even
// runs. A Forget landing in that window must not act on the local snapshot
// alone -- ownsChildRow, the same authority the row-delete a few lines below
// already uses, is what recognises the row is not this daemon's to destroy.
//
// Mutation check: drop the ownsChildRow gate in Forget and this fails --
// the row is a Drop (terminal), which is worse than the reset-to-pending the
// lease-ownership bug caused, and there is no future resume that can ever
// revive a dropped row.
func TestForgetDoesNotDropInboxForAChildAnotherDaemonOwns(t *testing.T) {
	ck := assert.NewAborting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	if _, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "work"}); err != nil {
		t.Fatalf("Accept: %v", err)
	}

	c := newTestController(t)
	c.inbox = inbox.NewQueue(inbox.QueueConfig{Store: st})
	c.st.Insert(&childstore.Session{
		ChildID: "c_1",
		Status:  protocol.StatusExited,
		Labels:  map[string]string{"rafiki/daemon": "some-other-daemon"},
	})

	ck.NoError(c.Close("c_1"), "Forget")

	rows, err := st.Pending(ctx, "c_1")
	ck.NoError(err, "Pending")
	ck.Len(rows, 1, "a child owned by another daemon must keep its queue intact; %d rows survived, want 1", len(rows))
}

// TestForgetDropsInboxForAnOwnedChild is the other half: an ordinary forget
// of a child this daemon actually owns must still drop its queue. A gate
// here that is too aggressive leaks rows silently forever rather than
// failing loudly, which is why this is asserted as its own test rather than
// inferred from the cross-daemon case above.
func TestForgetDropsInboxForAnOwnedChild(t *testing.T) {
	ck := assert.NewAborting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	if _, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "work"}); err != nil {
		t.Fatalf("Accept: %v", err)
	}

	c := newTestController(t)
	c.inbox = inbox.NewQueue(inbox.QueueConfig{Store: st})
	c.st.Insert(&childstore.Session{
		ChildID: "c_1",
		Status:  protocol.StatusExited,
		// No rafiki/daemon label: ownsChildRow treats an unlabelled row as
		// ours (it predates the label), same as one this daemon labelled
		// itself.
	})

	ck.NoError(c.Close("c_1"), "Forget")

	rows, err := st.Pending(ctx, "c_1")
	ck.NoError(err, "Pending")
	ck.Empty(rows, "an owned, forgotten child's queue must be dropped; %d rows survived", len(rows))
}

// TestForgetAllExitedSkipsInboxForAnUnownedChildButDropsForAnOwnedOne mirrors
// the Forget-level pair above for the sweep entry point: a recovered record
// -- including one belonging to a still-live OTHER daemon's child -- is loaded
// as exited with its old ExitedAt, so CloseAllExited's age filter passes it
// and this path reaches the identical trap.
func TestForgetAllExitedSkipsInboxForAnUnownedChildButDropsForAnOwnedOne(t *testing.T) {
	ck := assert.NewAborting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	for _, id := range []string{"c_mine", "c_theirs"} {
		if _, err := st.Accept(ctx, inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "work"}); err != nil {
			t.Fatalf("Accept %s: %v", id, err)
		}
	}

	c := newTestController(t)
	c.inbox = inbox.NewQueue(inbox.QueueConfig{Store: st})
	c.st.Insert(&childstore.Session{ChildID: "c_mine", Status: protocol.StatusExited})
	c.st.Insert(&childstore.Session{
		ChildID: "c_theirs",
		Status:  protocol.StatusExited,
		Labels:  map[string]string{"rafiki/daemon": "some-other-daemon"},
	})

	closed, _, err := c.CloseAllExited(0, nil)
	ck.NoError(err, "ForgetAllExited")
	ck.Len(closed, 2, "ForgetAllExited count = %d, want 2 (both are still forgotten locally)", len(closed))

	mineRows, err := st.Pending(ctx, "c_mine")
	ck.NoError(err, "Pending c_mine")
	ck.Empty(mineRows, "an owned child's queue must be dropped; %d rows survived", len(mineRows))

	theirsRows, err := st.Pending(ctx, "c_theirs")
	ck.NoError(err, "Pending c_theirs")
	ck.Len(theirsRows, 1, "a child owned by another daemon must keep its queue intact; %d rows survived, want 1", len(theirsRows))
}

// TestHandleChildExitResetsTheInbox proves the hook is wired at the exit site,
// not merely that the helper works.
func TestHandleChildExitResetsTheInbox(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	childID := spawnTestChild(t, ctrl, nil)
	st := inbox.NewMemory()
	ctrl.inbox = ctrl.newInboxQueue(st)

	ctx := context.Background()
	row, err := st.Accept(ctx, inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: "work"})
	c.NoError(err, "Accept")
	c.NoError(st.MarkSent(ctx, []string{row.ID}), "MarkSent")

	if _, err := ctrl.Kill(context.Background(), childID, 1*time.Second, 500*time.Millisecond); err != nil {
		t.Fatalf("Kill: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rows, _ := st.Pending(ctx, childID); len(rows) == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	rows, _ := st.Pending(ctx, childID)
	t.Fatalf("the exit path never returned the unconfirmed row to pending; pending=%+v", rows)
}

// TestHandleChildExitResetsInboxWithNoDatabase pins I3 from the final
// review: the exit gate's ownership check must not apply when there is no
// lease system at all. c.leases is nil exactly when there is no database
// pool (set only in NewController's pool != nil block, the same block that
// sets c.children) -- the DEFAULT dev configuration, which this repo's own
// newTestController builds (a nil pool). Without a c.leases == nil
// disjunct in the gate, OnConversationResolved's own short-circuit means no
// fundi child under such a daemon ever calls trackLease, so holdsLease is
// PERMANENTLY false and this reset was skipped on EVERY fundi exit --
// silently stranding rows at 'sent' (invisible to the pending-only idle
// drain) and logging a false "never held the lease" WARN every time.
//
// Uses a real, in-process fundi child (not spawnTestChild's claude/fake-pi
// subprocess) because Kind must genuinely be KindFundi for this test to
// exercise the disjunct under test rather than the (already-covered)
// claude/pi exemption.
func TestHandleChildExitResetsInboxWithNoDatabase(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	c.Nil(ctrl.leases, "test assumes no database pool; ctrl.leases must be nil")
	// Seed a catalog entry so the child can resolve sonnet-latest and stay
	// running until Kill. The default test catalog has no models.
	ctrl.SetCatalog(seedPricedCatalog(t, "anthropic/claude-sonnet-4.6"))
	// Installed before Spawn: the child's exit handler reads ctrl.inbox.
	st := inbox.NewMemory()
	ctrl.inbox = ctrl.newInboxQueue(st)

	got, err := ctrl.Spawn(context.Background(), protocol.SpawnRequest{
		Kind:      protocol.KindFundi,
		Model:     "anthropic/sonnet-latest",
		Cwd:       t.TempDir(),
		NoSession: true,
	}, users.Identity{})
	c.NoError(err, "Spawn")
	childID := got.ChildID

	ctx := context.Background()
	row, err := st.Accept(ctx, inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: "work"})
	c.NoError(err, "Accept")
	c.NoError(st.MarkSent(ctx, []string{row.ID}), "MarkSent")

	if _, err := ctrl.Kill(context.Background(), childID, 1*time.Second, 500*time.Millisecond); err != nil {
		t.Fatalf("Kill: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rows, _ := st.Pending(ctx, childID); len(rows) == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	rows, _ := st.Pending(ctx, childID)
	t.Fatalf("a fundi child's exit under a no-database daemon must still reset its inbox; pending=%+v", rows)
}

// TestDrainInboxDeliversDirectMessagesOnly pins I4 from the final review:
// the idle-transition drain (drainInbox) must retry only DIRECT messages
// (source ""), never fragment-sourced rows -- those are eventbuf's to
// schedule, and handleStatusChange already calls evbuf.DrainIdle, which
// releases only deferred-and-dirty keys, right before this runs. DeliverAll's
// Pending() read has no concept of "still inside its debounce window": it
// returns every pending row regardless of source, so calling it here executed
// exactly the delivery DrainIdle had just refused, one line later, defeating
// the coalescing eventbuf exists for.
func TestDrainInboxDeliversDirectMessagesOnly(t *testing.T) {
	ck := assert.NewAborting(t)
	st := inbox.NewMemory()
	ctx := context.Background()
	if _, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Source: "", Text: "direct message"}); err != nil {
		t.Fatalf("Accept direct: %v", err)
	}
	if _, err := st.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Source: "subagents", Key: "c_2", Text: "fragment, still debouncing"}); err != nil {
		t.Fatalf("Accept fragment: %v", err)
	}

	var delivered []inbox.Batch
	q := inbox.NewQueue(inbox.QueueConfig{
		Store: st,
		Deliver: func(_ context.Context, b inbox.Batch) (bool, error) {
			delivered = append(delivered, b)
			return false, nil
		},
	})

	c := newTestController(t)
	c.drainInbox(q, "c_1")

	ck.Len(delivered, 1, "delivered %d batches, want 1 (direct only)", len(delivered))
	if delivered[0].Source != "" || delivered[0].Frags[0] != "direct message" {
		t.Fatalf("delivered batch = %+v; want the direct message, not the still-debouncing fragment", delivered[0])
	}

	// The fragment must still be pending -- untouched, ready for eventbuf's
	// own debounce/DrainIdle to release it in its own time.
	rows, err := st.Pending(ctx, "c_1")
	ck.NoError(err, "Pending")
	ck.False(len(rows) != 1 || rows[0].Source != "subagents", "pending after drainInbox = %+v; want the fragment still pending, untouched", rows)
}

// TestForgetPathsDropTheQueue covers BOTH deletion paths. ForgetAllExited is a
// separate loop from Forget, and a row for a child forgotten through it is
// never pending-for-a-live-child again and never terminal — so the retention
// sweep can never reach it and it leaks permanently.
//
// Mutation check: remove either hook and its subtest fails.
func TestForgetPathsDropTheQueue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		forget func(t *testing.T, ctrl *Controller, childID string)
	}{
		{
			name: "Forget",
			forget: func(t *testing.T, ctrl *Controller, childID string) {
				assert.NewAborting(t).NoError(ctrl.Close(childID), "Forget")
			},
		},
		{
			name: "ForgetAllExited",
			forget: func(t *testing.T, ctrl *Controller, childID string) {
				closed, _, err := ctrl.CloseAllExited(0, nil)
				if err != nil || len(closed) != 1 {
					t.Fatalf("ForgetAllExited = %d, %v; want 1, nil", len(closed), err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := newTestController(t)
			childID := spawnTestChild(t, ctrl, nil)
			st := inbox.NewMemory()
			ctrl.inbox = ctrl.newInboxQueue(st)

			if _, err := ctrl.Kill(context.Background(), childID, 1*time.Second, 500*time.Millisecond); err != nil {
				t.Fatalf("Kill: %v", err)
			}

			// Queued AFTER the exit: the store is shared across daemons, so a
			// row can arrive for a child this daemon has already buried.
			ctx := context.Background()
			if _, err := st.Accept(ctx, inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: "work"}); err != nil {
				t.Fatalf("Accept: %v", err)
			}

			tc.forget(t, ctrl, childID)

			rows, _ := st.Pending(ctx, childID)
			assert.NewAborting(t).Empty(rows, "a forgotten child's queue must be dropped; %d rows survived", len(rows))
			if n, err := st.Sweep(ctx, time.Now().Add(time.Hour)); err != nil || n != 1 {
				t.Fatalf("swept %d rows (err=%v); want 1 — a row left non-terminal is one "+
					"the retention sweep can never reach", n, err)
			}
		})
	}
}

// drainRecorder captures what the queue was asked to deliver.
//
// The drain tests build the child by hand rather than spawning one: a real
// spawn drives its own idle transition, so its drain goroutine is still in
// flight when the test inserts a row, and either test could then pass or fail
// on that rather than on the transition it means to exercise.
type drainRecorder struct {
	mu      sync.Mutex
	batches []inbox.Batch
}

func (r *drainRecorder) deliver(_ context.Context, b inbox.Batch) (bool, error) {
	r.mu.Lock()
	r.batches = append(r.batches, b)
	r.mu.Unlock()
	return false, nil
}

func (r *drainRecorder) seen() []inbox.Batch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]inbox.Batch(nil), r.batches...)
}

// idleDrainFixture wires a controller to an idle child that no process backs,
// with one pending row waiting for it.
func idleDrainFixture(t *testing.T, text string) (*Controller, *drainRecorder, *inbox.Memory, string) {
	t.Helper()
	ctrl := newTestController(t)
	const childID = "c_drain"
	ctrl.st.Insert(&childstore.Session{
		ChildID: childID,
		Kind:    protocol.KindClaude,
		Status:  protocol.StatusIdle,
		Cwd:     t.TempDir(),
	})
	st := inbox.NewMemory()
	rec := &drainRecorder{}
	ctrl.inbox = inbox.NewQueue(inbox.QueueConfig{
		Store:    st,
		Validate: ctrl.validateSendTarget,
		Deliver:  rec.deliver,
		Batch:    ctrl.inboxBatch,
	})
	_, err := st.Accept(context.Background(), inbox.Inbound{
		ChildID: childID, Mode: inbox.ModePrompt, Text: text,
	})
	assert.NewAborting(t).NoError(err, "Accept")
	return ctrl, rec, st, childID
}

// TestIdleTransitionDrainsTheInbox is the retry path: an immediate delivery
// that failed leaves the row pending, and the child's next idle transition is
// what picks it up.
func TestIdleTransitionDrainsTheInbox(t *testing.T) {
	ctrl, rec, _, childID := idleDrainFixture(t, "left behind")
	_, ok := ctrl.st.SetStatus(childID, protocol.StatusStreaming)
	assert.NewAborting(t).True(ok, "SetStatus: child %s not in store", childID)

	ctrl.handleStatusChange(childID, protocol.StatusIdle, protocol.StatusStreaming)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := rec.seen(); len(got) == 1 {
			if len(got[0].Frags) != 1 || got[0].Frags[0] != "left behind" {
				t.Fatalf("the drained batch is not the pending row: %+v", got[0])
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the idle transition never drained the pending row")
}

// TestNonIdleTransitionDoesNotDrainTheInbox is the other half, and it is not
// paranoia: eventbuf's fragments are inbox rows, persisted on Push and held
// pending while the buffer debounces and while the child is mid-turn. A drain
// on every status change would deliver them the instant the child started
// working -- defeating the debounce and the busy gate at once.
//
// Mutation check: drop the `newStatus == StatusIdle` condition and this fails.
func TestNonIdleTransitionDoesNotDrainTheInbox(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl, rec, st, childID := idleDrainFixture(t, "not yet")

	ctrl.handleStatusChange(childID, protocol.StatusStreaming, protocol.StatusIdle)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		got := rec.seen()
		c.Empty(got, "a pending row was delivered on a transition INTO a working status; "+
			"the buffer's debounce and busy gate are both bypassed: %+v", got)
		time.Sleep(10 * time.Millisecond)
	}
	rows, _ := st.Pending(context.Background(), childID)
	c.Len(rows, 1, "the row should still be pending; got %d", len(rows))
}

// sweepRecorder captures the cutoff the retention sweep asks for.
type sweepRecorder struct {
	inbox.Store
	mu      sync.Mutex
	cutoffs []time.Time
}

func (r *sweepRecorder) Sweep(ctx context.Context, before time.Time) (int, error) {
	r.mu.Lock()
	r.cutoffs = append(r.cutoffs, before)
	r.mu.Unlock()
	return r.Store.Sweep(ctx, before)
}

func (r *sweepRecorder) seen() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Time(nil), r.cutoffs...)
}

// TestPeriodicSweepSweepsTheInboxWithTheRetentionWindow pins the inbox
// retention reconciliation as a self-re-arming scheduler job, and pins the
// cutoff it asks for. A sweep with a "now" cutoff would delete a row the
// operator is still asking about.
func TestPeriodicSweepSweepsTheInboxWithTheRetentionWindow(t *testing.T) {
	ctrl := newTestController(t)
	clk := clock.NewFakeClock(time.Now())
	ctrl.clk = clk
	ctrl.sched = sched.New(clk, time.Second)
	rec := &sweepRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)

	before := time.Now()
	ctrl.startPeriodicSweeps(t.Context())

	// First fire: exactly one sweep, one interval after start.
	clk.Advance(inboxSweepInterval)
	got := rec.seen()
	assert.NewAborting(t).Len(got, 1, "Sweep calls = %d; want exactly 1 after one interval", len(got))
	want := before.Add(-inboxRetention)
	if d := got[0].Sub(want); d < 0 || d > 5*time.Second {
		t.Errorf("sweep cutoff = %v; want ~%v (now - inboxRetention)", got[0], want)
	}

	// Re-arm: a second interval fires a second sweep.
	clk.Advance(inboxSweepInterval)
	assert.NewAborting(t).Len(rec.seen(), 2, "Sweep calls = %d; want 2 — the job must re-arm itself", len(rec.seen()))
}

// TestStaleClaudeAbortRowIsRetiredNotReplayed closes the last path by which a
// lock-holding delivery could wait on monitorChild.
//
// Queue.deliver holds the per-child lock across deliverInbox -> sendFrame, and
// sendFrame routes an abort aimed at a claude child into handleClaudeAbort:
// SIGINT, poll for the exit, respawn. handleChildExit takes that same lock to
// reset the child's unconfirmed rows, so the abort would spin out its full
// wait for a cm.Remove that cannot happen until it lets go — and then resume a
// child the blocked exit path is about to remove from the manager.
//
// Nothing creates such a row today (Controller.Send and connectAccepter both
// classify before persisting), which is exactly why the guard belongs at the
// one point every delivery funnels through rather than at a third call site.
func TestStaleClaudeAbortRowIsRetiredNotReplayed(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl, childID := newClaudeTestChild(t, fakeClaudeScript(t))
	st := inbox.NewMemory()
	ctrl.inbox = ctrl.newInboxQueue(st)

	before, ok := ctrl.cm.Get(childID)
	c.True(ok, "child %s is not live", childID)
	pidBefore := before.PID()

	ctx := context.Background()
	if _, err := st.Accept(ctx, inbox.Inbound{ChildID: childID, Mode: inbox.ModeAbort}); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	c.NoError(ctrl.inbox.DeliverAll(ctx, childID), "DeliverAll")

	rows, _ := st.Pending(ctx, childID)
	c.Empty(rows, "the stale abort must be retired, not left to be retried forever")
	if n, err := st.Sweep(ctx, time.Now().Add(time.Hour)); err != nil || n != 1 {
		t.Fatalf("swept %d rows (err=%v); want 1 — the retired row must be terminal", n, err)
	}
	if ch, ok := ctrl.cm.Get(childID); !ok || ch.PID() != pidBefore {
		t.Fatal("the stored abort reached the interrupt path: the process was replaced")
	}
}

// A prompt whose frame is past the child's limit is refused BEFORE it is
// persisted, exactly like an over-budget send: the sender gets a real error
// instead of silence, and no row is left for a resume to replay into the same
// wall. Before this, the frame was written, the child's reader died on it
// ("bufio.Scanner: token too long"), the row came back to pending, and every
// resume killed the next child the same way.
func TestAcceptAndDeliverRefusesAnOversizedPrompt(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	st := inbox.NewMemory()
	c := &Controller{st: childstore.New(), cm: newChildManager(),
		inbox: inbox.NewQueue(inbox.QueueConfig{Store: st})}
	c.st.Insert(&childstore.Session{ChildID: "c_big", Kind: protocol.KindFundi, Status: protocol.StatusIdle})

	_, err := c.acceptAndDeliver(ctx, inbox.Inbound{
		ChildID: "c_big", Mode: inbox.ModePrompt,
		Text: strings.Repeat("a", protocol.MaxFrameBytes+1),
	})
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "want a ControllerError naming the limit, got %v", err)
	ck.Eq(protocol.ErrPayloadTooLarge, ce.Code, "error code")
	ck.True(strings.Contains(ce.Message, "Nothing was queued"), "the refusal must say nothing was queued: %q", ce.Message)

	rows, err := st.Pending(ctx, "c_big")
	ck.Require().NoError(err, "Pending")
	ck.Empty(rows, "a refused prompt must not be persisted")
}

// The same limit, enforced at DELIVERY, for a row that got past accept: a
// coalesced batch, a row from a daemon that predates the check, or one already
// in the queue at upgrade time. It must be refused rather than written —
// writing it is what killed the child — and it must go TERMINAL, because a
// pending row replays on the next resume and takes the next child with it.
func TestDeliverInboxRefusesAFramePastTheLimit(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	st := inbox.NewMemory()

	rec, err := st.Accept(ctx, inbox.Inbound{
		ChildID: "c_big", Mode: inbox.ModePrompt, Text: "look at this",
		Attachments: []inbox.Attachment{{
			MediaType: "image/png",
			Data:      make([]byte, protocol.MaxFrameBytes),
		}},
	})
	ck.Require().NoError(err, "Accept")
	rows, err := st.Pending(ctx, "c_big")
	ck.Require().NoError(err, "Pending")
	batches := inbox.Coalesce(rows, inbox.BatchConfig{MaxFragments: 30, MaxBytesPerFlush: 65536})
	ck.Require().Len(batches, 1, "batches")

	c := &Controller{st: childstore.New(), cm: newChildManager(),
		inbox: inbox.NewQueue(inbox.QueueConfig{Store: st})}
	c.st.Insert(&childstore.Session{ChildID: "c_big", Kind: protocol.KindFundi, Status: protocol.StatusIdle})

	awaitAck, err := c.deliverInbox(ctx, batches[0])
	ck.NoError(err, "a refused batch is handled, not an error the queue must keep retrying")
	ck.False(awaitAck, "nothing was written, so nothing will ack it")

	rows, err = st.Pending(ctx, "c_big")
	ck.Require().NoError(err, "Pending")
	ck.Empty(rows, "the refused row must be terminal, not pending")

	// The queue marks a non-acking batch consumed on the spot. That must not
	// restate a dropped row as consumed — the child never saw it.
	ck.NoError(st.MarkConsumed(ctx, []string{rec.ID}), "MarkConsumed after reject")
	rows, _ = st.Pending(ctx, "c_big")
	ck.Empty(rows, "a rejected row came back as pending")
}

// A batch that fits is untouched by the guard, including for a runtime with no
// limit of its own: the check is a floor on what reaches the child, not a new
// cap on everyone.
func TestChildFrameLimitIsPerRuntime(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{st: childstore.New()}
	c.st.Insert(&childstore.Session{ChildID: "c_fundi", Kind: protocol.KindFundi})
	c.st.Insert(&childstore.Session{ChildID: "c_claude", Kind: protocol.KindClaude})
	c.st.Insert(&childstore.Session{ChildID: "c_script", Kind: protocol.KindScript})

	ck.Eq(protocol.MaxFrameBytes, c.childFrameLimit("c_fundi"), "fundi child limit")
	ck.Eq(0, c.childFrameLimit("c_claude"), "claude child limit (no reader of its own to protect)")
	ck.Eq(0, c.childFrameLimit("c_script"), "script child limit (never written to)")
	ck.Eq(0, c.childFrameLimit("c_unknown"), "unknown child limit")
}

// A source the envelope's charset refuses must never fail the frame. A render
// error here would be a poison message: deliverInbox returns it, Queue.deliver
// stops at the first error and leaves the batch pending, so it retries forever
// and blocks every later message to that child. A renamed kind is strictly
// better than a permanently stalled inbox.
func TestBuildInjectionFrameCoercesAnUnrepresentableSource(t *testing.T) {
	c := assert.NewCollecting(t)

	got, err := buildInjectionFrame(inbox.Batch{
		ChildID: "c_1", Mode: inbox.ModePrompt,
		Source: `Bad Source"><x`, Frags: []string{"news"},
	}, "F1", "", "")
	c.Require().NoError(err, "an unrepresentable source failed the frame")

	var frame struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}
	c.Require().NoError(json.Unmarshal(got, &frame), "frame is JSON")
	// The message is still wrapped — as a kind we could represent — so the
	// child can still tell it was not the user who said it.
	c.StrContains(frame.Message, "<rafiki-event source=", "the frame lost its envelope: %s", frame.Message)
	c.StrContains(frame.Message, "news", "the frame lost its body: %s", frame.Message)
	c.StrContains(frame.Message, "</rafiki-event>", "the envelope is not closed: %s", frame.Message)
}

// A question frame reaches the asker inside exactly one envelope: the rendered
// text is bare and the row's Source supplies the wrapper, so a renderer that
// wrapped its own text would nest two envelopes in what the model reads.
func TestBuildInjectionFrameWrapsAQuestionFrameOnce(t *testing.T) {
	c := assert.NewCollecting(t)

	text := questions.RenderFrame(questions.Question{ID: "q_1", Title: "t", Rev: 1}, []questions.Event{
		{Seq: 1, AuthorKind: questions.AuthorOperator, Kind: questions.EventReply, Author: "u_1", Text: "which case?"},
	})
	got, err := buildInjectionFrame(inbox.Batch{
		ChildID: "c_1", Mode: inbox.ModeSteer,
		Source: string(inject.KindQuestion), Frags: []string{text},
	}, "F1", "", "")
	c.Require().NoError(err, "the question frame failed")

	var frame struct {
		Message string `json:"message"`
	}
	c.Require().NoError(json.Unmarshal(got, &frame), "frame is JSON")
	c.Eq(1, strings.Count(frame.Message, "<rafiki-event"), "envelope opened more than once: %s", frame.Message)
	c.Eq(1, strings.Count(frame.Message, "</rafiki-event>"), "envelope closed more than once: %s", frame.Message)
	kind, body, ok := inject.Classify(frame.Message)
	c.True(ok, "the delivered message is not an injected frame")
	c.Eq(inject.KindQuestion, kind, "frame kind")
	c.StrContains(body, `reply from u_1: "which case?"`, "the reply is missing")
}
