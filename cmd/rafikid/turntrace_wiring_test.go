// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/telemetry"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// newTraceObserver returns a tracetest-backed provider and its recorder, so a
// test can assert on the spans the observer actually built.
func newTraceObserver(t *testing.T) (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	t.Helper()
	tp := sdktrace.NewTracerProvider()
	rec := tracetest.NewSpanRecorder()
	tp.RegisterSpanProcessor(rec)
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp, rec
}

func traceTurnStart() *rafikiv1.Event {
	return &rafikiv1.Event{Ts: timestamppb.Now(), Payload: &rafikiv1.Event_TurnStart{
		TurnStart: &rafikiv1.TurnStart{},
	}}
}

func traceTurnEnd() *rafikiv1.Event {
	return &rafikiv1.Event{Ts: timestamppb.Now(), Payload: &rafikiv1.Event_TurnEnd{
		TurnEnd: &rafikiv1.TurnEnd{StopReason: rafikiv1.StopReason_STOP_REASON_END_TURN},
	}}
}

func traceSpanNamed(spans []sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
	for _, s := range spans {
		if s.Name() == name {
			return s
		}
	}
	return nil
}

func traceAttr(s sdktrace.ReadOnlySpan, key string) (attribute.Value, bool) {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// publishEvent is the ONE path a native event reaches anybody by, so the
// observer is fed there and nowhere else: publishing a turn's start and end
// through it must produce exactly the one root span, with no runtime building
// a span of its own.
func TestTurnTracePublishEventFeedsObserver(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	ctrl.st.Insert(&childstore.Session{
		ChildID:   "c_turn",
		Name:      "worker",
		Kind:      protocol.KindFundi,
		Model:     "openrouter/deepseek/deepseek-chat",
		Status:    protocol.StatusStreaming,
		StartedAt: time.Now(),
		Labels:    map[string]string{"owner": "alice", childstore.LabelRoot: "c_turn"},
	})

	ctrl.publishEvent("c_turn", traceTurnStart())
	ctrl.publishEvent("c_turn", traceTurnEnd())

	// The turn, plus the log append of each of its two durable events.
	spans := rec.Ended()
	c.Require().Eq(3, len(spans), "ended spans")
	var turn sdktrace.ReadOnlySpan
	appends := 0
	for _, sp := range spans {
		if sp.Name() == "event_log.append" {
			appends++
			continue
		}
		turn = sp
	}
	c.Require().True(turn != nil, "the turn span ended")
	c.Eq(2, appends, "turn_start and turn_end each appended under the turn")
	spans = []sdktrace.ReadOnlySpan{turn}
	c.Eq("invoke_agent worker", spans[0].Name(), "span name")
	c.False(spans[0].Parent().IsValid(), "a turn is a root span")
	model, ok := traceAttr(spans[0], "gen_ai.request.model")
	c.True(ok, "missing gen_ai.request.model")
	c.Eq("openrouter/deepseek/deepseek-chat", model.AsString(), "gen_ai.request.model")
}

// Even a launch from an open parent turn does not identify the first turn.
// Cover actual peer admission and the separate plain initial-prompt send used
// by spawn tools. Both work, but neither supplies a turn-membership witness.
func TestTurnTraceSpawnDoesNotGuessFirstTurnCause(t *testing.T) {
	for _, initialPrompt := range []bool{false, true} {
		name := "first-peer-turn"
		if initialPrompt {
			name = "causal-initial-prompt"
		}
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := newTestController(t)
			tp, rec := newTraceObserver(t)
			ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
			owner := users.Identity{UserID: "u_trace_owner", Username: "trace-owner"}
			parent := spawnOwnedChild(t, ctrl, owner)
			peer := spawnOwnedChild(t, ctrl, owner)
			ctrl.publishEvent(parent, traceTurnStart())
			ctrl.publishEvent(peer, traceTurnStart())
			ck.True(ctrl.trace.TurnSpanContext(parent).IsValid())
			store := sendTestQueue(ctrl)
			ctrl.inboxStore = &peerTestStore{Store: store} // model the store seam without requiring PostgreSQL for tracing
			spawned, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
				ParentChildID: parent, Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t), NoSession: true,
			}, owner)
			ck.NoError(err)
			id := spawned.ChildID
			if initialPrompt {
				ck.NoError(ctrl.Send(id, []byte(`{"type":"prompt","message":"initial prompt"}`)))
			} else {
				_, err := newControllerSpawner(ctrl, peer).Send(t.Context(), tools.SendSpec{ChildID: id, Message: "peer starts work"})
				ck.NoError(err)
			}
			rows, err := store.Pending(t.Context(), id)
			ck.NoError(err)
			ck.Len(rows, 1)
			if initialPrompt {
				ck.Eq(inbox.ModePrompt, rows[0].Mode)
				ck.Eq("initial prompt", rows[0].Text)
			} else {
				ck.Eq(inbox.ModeSteer, rows[0].Mode)
				ck.StrContains(rows[0].Text, "from "+peer)
			}
			ctrl.publishEvent(id, traceTurnStart())
			ctrl.publishEvent(id, traceTurnEnd())
			turn := traceSpanNamed(rec.Ended(), "invoke_agent "+id)
			ck.NotNil(turn)
			ck.Empty(turn.Links(), "launch alone must not link a turn")
			trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
			ck.True(ok)
			ck.Eq("unknown", trigger.AsString())
		})
	}
}

// Exercise the real queue admission and delivery callback. The later start
// is explicitly unrelated: the steer was refused or delivered and consumed
// before the active turn ended.
func TestTurnTraceSendDoesNotLinkUnrelatedTurn(t *testing.T) {
	for _, route := range []string{"tool-budget", "tool-mid-turn", "connect-mid-turn", "operator-mid-turn"} {
		t.Run(route, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := ownerReadBase(t)
			tp, rec := newTraceObserver(t)
			ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
			const from, to = "c_a", "c_b"
			ctrl.publishEvent(from, traceTurnStart())
			ck.True(ctrl.trace.TurnSpanContext(from).IsValid())
			var frameIDs []string
			clk := clock.NewFakeClock(time.Unix(1000, 0))
			ctrl.clk = clk
			ctrl.sched = sched.New(clk, time.Second)
			t.Cleanup(ctrl.sched.Stop)
			ctrl.schedGate.open = true
			st := &peerTestStore{Store: inbox.NewMemory()}
			ctrl.inbox = ctrl.newInboxQueue(st)
			ctrl.sendFrameFn = func(id string, frame json.RawMessage) error {
				ck.Eq(to, id)
				ck.True(ctrl.trace.TurnSpanContext(to).IsValid(), "the recipient is mid-turn")
				var msg struct{ Type, ID string }
				ck.NoError(json.Unmarshal(frame, &msg))
				ck.Eq("steer", msg.Type)
				ck.NotEq("", msg.ID)
				frameIDs = append(frameIDs, msg.ID)
				return nil
			}
			if route == "tool-budget" {
				ctrl.breaches.mark(to)
				_, err := newControllerSpawner(ctrl, from).Send(t.Context(), tools.SendSpec{ChildID: to, Message: "refused"})
				ck.Error(err)
				ck.StrContains(err.Error(), "over budget")
				ck.Empty(frameIDs)
			} else {
				ctrl.st.SetStatus(to, protocol.StatusRunning)
				ctrl.publishEvent(to, traceTurnStart())
				if route == "tool-mid-turn" {
					_, err := newControllerSpawner(ctrl, from).Send(t.Context(), tools.SendSpec{ChildID: to, Message: "mid-turn"})
					ck.NoError(err)
				} else {
					ctx := t.Context()
					if route == "connect-mid-turn" {
						ctx = server.WithIdentity(ctx, &server.Identity{UserID: "u1", Via: server.ProvenanceChildToken, ChildID: from})
					} else {
						opCtx, op := tp.Tracer("test").Start(ctx, "operator send")
						defer op.End()
						ck.True(op.SpanContext().IsValid())
						ck.Nil(server.IdentityFromContext(opCtx))
						ctx = opCtx
					}
					api := &connectapi.Server{}
					api.SetChildScopeSource(ctrl.childScopeFor)
					api.SetInbox(connectAccepter{c: ctrl})
					_, err := api.Send(ctx, connect.NewRequest(&rafikiv1.SendRequest{
						ChildId: to, Mode: rafikiv1.SendMode_SEND_MODE_STEER,
						Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "mid-turn"}}}},
					}))
					ck.NoError(err)
				}
				if route != "operator-mid-turn" {
					ck.Empty(frameIDs, "peer acceptance is not delivery")
					clk.Advance(peerQuiet)
				}
				ck.Len(frameIDs, 1)
				ctrl.consumeFrames(frameIDs)
				ctrl.publishEvent(to, traceTurnEnd())
			}
			rows, err := st.Pending(t.Context(), to)
			ck.NoError(err)
			ck.Empty(rows)
			ctrl.publishEvent(to, traceTurnStart())
			ctrl.publishEvent(to, traceTurnEnd())
			ended := rec.Ended()
			turn := ended[len(ended)-1]
			ck.Eq("invoke_agent "+to, turn.Name())
			ck.Empty(turn.Links(), "must not attribute the unrelated turn to the prior send")
			trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
			ck.True(ok)
			ck.Eq("unknown", trigger.AsString())
		})
	}
}

// A daemon with tracing off (no EnableTracing) still publishes events and
// spawns children: every observer method is nil-safe, so the wiring must not
// gate the data path on tracing being enabled.
func TestTurnTraceNilObserverSafe(t *testing.T) {
	ctrl := newTestController(t)

	ctrl.publishEvent("c_ghost", traceTurnStart())
	ctrl.publishEvent("c_ghost", traceTurnEnd())

	id := spawnTestChild(t, ctrl, nil)
	ctrl.publishEvent(id, traceTurnStart())
	ctrl.publishEvent(id, traceTurnEnd())

	if ctrl.trace != nil || ctrl.tracerProvider != nil {
		t.Fatalf("an untraced controller must keep both fields nil (trace=%v)", ctrl.trace)
	}
}

// The provider a span carries is the provider the child's model routes
// through: fundi's model id is provider-qualified, claude's always Anthropic.
func TestTurnTraceChildMetaProvider(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, _ := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_fundi", Kind: protocol.KindFundi, Model: "openrouter/deepseek/deepseek-chat",
		Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_claude", Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest",
		Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_bare", Kind: protocol.KindFundi, Model: "unqualified-model",
		Status: protocol.StatusIdle, StartedAt: time.Now(),
	})

	meta, ok := ctrl.childMeta("c_fundi")
	c.True(ok, "fundi child meta")
	c.Eq("openrouter", meta.Provider, "fundi provider")
	c.Eq("openrouter/deepseek/deepseek-chat", meta.Model, "fundi model")

	meta, ok = ctrl.childMeta("c_claude")
	c.True(ok, "claude child meta")
	c.Eq("anthropic", meta.Provider, "claude provider")

	meta, ok = ctrl.childMeta("c_bare")
	c.True(ok, "unqualified child meta")
	c.Eq("", meta.Provider, "a model with no provider segment names none")

	_, ok = ctrl.childMeta("c_missing")
	c.False(ok, "an unknown child reports false")
}

// A script child is the easiest target that exists without a running agent:
// its delivery is deferred, so Accept succeeds without touching a process.
func insertScriptChild(ctrl *Controller, id string) {
	ctrl.st.Insert(&childstore.Session{
		ChildID: id, Kind: protocol.KindScript, Status: protocol.StatusIdle,
		StartedAt: time.Now(),
	})
}

// An abort is a lifecycle signal, not a message: it must record no link even
// when the caller's context carries a valid span and the target exists.
func TestTurnTraceAbortRecordsNoLink(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	const targetID = "c_script_abort"
	insertScriptChild(ctrl, targetID)

	// A valid operator span in the context: without the ModeAbort guard this is
	// what a naive admission-time span link would use.
	ctx, op := tp.Tracer("test").Start(t.Context(), "operator")
	defer op.End()

	id, err := connectAccepter{c: ctrl}.Accept(ctx, inbox.Inbound{
		ChildID: targetID,
		Mode:    inbox.ModeAbort,
	})
	c.Require().NoError(err, "accept an abort")
	c.False(id == "", "accepted abort id")

	ctrl.publishEvent(targetID, traceTurnStart())
	ctrl.publishEvent(targetID, traceTurnEnd())

	turn := traceSpanNamed(rec.Ended(), "invoke_agent "+targetID)
	c.Require().NotNil(turn, "no turn span for the abort target")
	c.Eq(0, len(turn.Links()), "an abort must record no link")
	trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
	c.True(ok, "missing rafiki.turn.trigger")
	c.Eq("unknown", trigger.AsString(), "rafiki.turn.trigger")
}

// A queued operator send without a turn-membership witness links nothing.
func TestTurnTraceOperatorAcceptRecordsNoLink(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	const targetID = "c_script_operator"
	insertScriptChild(ctrl, targetID)

	ctx, op := tp.Tracer("test").Start(t.Context(), "operator")
	defer op.End()

	id, err := connectAccepter{c: ctrl}.Accept(ctx, inbox.Inbound{
		ChildID: targetID,
		Mode:    inbox.ModePrompt,
		Text:    "operator prompt",
	})
	c.Require().NoError(err, "accept an operator prompt")
	c.False(id == "", "accepted prompt id")

	ctrl.publishEvent(targetID, traceTurnStart())
	ctrl.publishEvent(targetID, traceTurnEnd())

	turn := traceSpanNamed(rec.Ended(), "invoke_agent "+targetID)
	c.Require().NotNil(turn, "no turn span for the target")
	c.Empty(turn.Links())
	trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
	c.True(ok, "missing rafiki.turn.trigger")
	c.Eq("unknown", trigger.AsString(), "rafiki.turn.trigger")
}

// A spawn that fails after its causality link was queued must leave the
// abandoned id with no observer state: a later turn for that id starts clean.
func TestTurnTraceSpawnFailureLeavesNoObserverState(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	// A store whose initial insert fails refuses the spawn AFTER child.Spawn
	// succeeded. fs.failed names the candidate id that must never get a link.
	fs := &failingChildStore{}
	ctrl.children = fs

	ctx, op := tp.Tracer("test").Start(t.Context(), "operator")
	defer op.End()

	_, err := ctrl.Spawn(ctx, protocol.SpawnRequest{
		Kind:      protocol.KindClaude,
		Cwd:       t.TempDir(),
		PiBinary:  fakePiBin(t),
		NoSession: true,
	}, users.Identity{})
	c.Require().Error(err, "a spawn whose initial row cannot be written must be refused")
	c.Require().Eq(1, len(fs.failed), "exactly the initial insert is attempted")
	failedID := fs.failed[0]

	if _, ok := ctrl.st.Get(failedID); ok {
		t.Fatalf("the refused spawn left %s in the in-memory store", failedID)
	}

	ctrl.publishEvent(failedID, traceTurnStart())
	ctrl.publishEvent(failedID, traceTurnEnd())

	turn := traceSpanNamed(rec.Ended(), "invoke_agent "+failedID)
	c.Require().NotNil(turn, "no turn span for the failed id")
	c.Eq(0, len(turn.Links()), "the failed spawn's link must not survive")
	trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
	c.True(ok, "missing rafiki.turn.trigger")
	c.Eq("unknown", trigger.AsString(), "rafiki.turn.trigger")
}
