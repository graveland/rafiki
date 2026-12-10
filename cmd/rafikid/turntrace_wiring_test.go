// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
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

// A child a coordinator spawned inherits its cause: the parent's OPEN turn is
// linked onto the child's first turn with reason "spawn", which is also that
// turn's trigger.
func TestTurnTraceSpawnLinksParentTurn(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	parentID := spawnTestChild(t, ctrl, nil)
	ctrl.publishEvent(parentID, traceTurnStart())
	parentTurn := ctrl.trace.TurnSpanContext(parentID)
	c.Require().True(parentTurn.IsValid(), "parent turn span context")

	childID := spawnTestChildWithParent(t, ctrl, parentID)
	ctrl.publishEvent(childID, traceTurnStart())
	ctrl.publishEvent(childID, traceTurnEnd())

	// A fake-pi child has no name, so the observer falls back to the child id.
	turn := traceSpanNamed(rec.Ended(), "invoke_agent "+childID)
	c.Require().NotNil(turn, "no turn span for the spawned child")

	links := turn.Links()
	c.Require().Eq(1, len(links), "links on the child's first turn")
	c.Eq(parentTurn.SpanID(), links[0].SpanContext.SpanID(), "link target span")

	var reason string
	for _, kv := range links[0].Attributes {
		if string(kv.Key) == "rafiki.link.reason" {
			reason = kv.Value.AsString()
		}
	}
	c.Eq("spawn", reason, "rafiki.link.reason")
	trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
	c.True(ok, "missing rafiki.turn.trigger")
	c.Eq("spawn", trigger.AsString(), "rafiki.turn.trigger")
}

// A message a CHILD sends through the Connect face is caused by that child's
// own open turn, so the recipient's next turn links to it with reason "send".
func TestTurnTraceAcceptLinksChildCaller(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	targetID := spawnTestChild(t, ctrl, nil)

	const callerID = "c_caller"
	ctrl.publishEvent(callerID, traceTurnStart())
	callerTurn := ctrl.trace.TurnSpanContext(callerID)
	c.Require().True(callerTurn.IsValid(), "caller turn span context")

	ctx := server.WithIdentity(t.Context(), &server.Identity{
		UserID:  "u_owner",
		Via:     server.ProvenanceChildToken,
		ChildID: callerID,
	})
	id, err := connectAccepter{c: ctrl}.Accept(ctx, inbox.Inbound{
		ChildID: targetID,
		Mode:    inbox.ModePrompt,
		Text:    "hello from the parent",
	})
	c.Require().NoError(err, "accept")
	c.False(id == "", "accepted message id")

	ctrl.publishEvent(targetID, traceTurnStart())
	ctrl.publishEvent(targetID, traceTurnEnd())

	turn := traceSpanNamed(rec.Ended(), "invoke_agent "+targetID)
	c.Require().NotNil(turn, "no turn span for the target")

	links := turn.Links()
	c.Require().Eq(1, len(links), "links on the target's next turn")
	c.Eq(callerTurn.SpanID(), links[0].SpanContext.SpanID(), "link target span")
	var reason string
	for _, kv := range links[0].Attributes {
		if string(kv.Key) == "rafiki.link.reason" {
			reason = kv.Value.AsString()
		}
	}
	c.Eq("send", reason, "rafiki.link.reason")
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
	// exactly what would be linked.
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

// An operator send (nil identity) with a valid span in the request context
// links that span to the target's next turn with reason "operator".
func TestTurnTraceOperatorAcceptLinksOperatorSpan(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	const targetID = "c_script_operator"
	insertScriptChild(ctrl, targetID)

	ctx, op := tp.Tracer("test").Start(t.Context(), "operator")
	defer op.End()
	operatorSpan := op.SpanContext()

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
	links := turn.Links()
	c.Require().Eq(1, len(links), "links on the target's next turn")
	c.Eq(operatorSpan.SpanID(), links[0].SpanContext.SpanID(), "link target span")
	var reason string
	for _, kv := range links[0].Attributes {
		if string(kv.Key) == "rafiki.link.reason" {
			reason = kv.Value.AsString()
		}
	}
	c.Eq("operator", reason, "rafiki.link.reason")
	trigger, ok := traceAttr(turn, "rafiki.turn.trigger")
	c.True(ok, "missing rafiki.turn.trigger")
	c.Eq("operator", trigger.AsString(), "rafiki.turn.trigger")
}

// A spawn that fails after its causality link was queued must leave the
// abandoned id with no observer state: a later turn for that id starts clean.
func TestTurnTraceSpawnFailureLeavesNoObserverState(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)

	// A store whose initial insert fails refuses the spawn AFTER child.Spawn
	// succeeded, so the operator link was already queued. fs.failed names the
	// child id the refused spawn used.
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

// traceTurnLinks opens and closes one turn for childID and returns that turn's
// links and trigger.
func traceTurnLinks(t *testing.T, ctrl *Controller, rec *tracetest.SpanRecorder, childID string) ([]sdktrace.Link, string) {
	t.Helper()
	ctrl.publishEvent(childID, traceTurnStart())
	ctrl.publishEvent(childID, traceTurnEnd())
	var turn sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == "invoke_agent "+childID {
			turn = s
		}
	}
	if turn == nil {
		t.Fatalf("no turn span for %s", childID)
	}
	trigger, _ := traceAttr(turn, "rafiki.turn.trigger")
	return turn.Links(), trigger.AsString()
}

// childLinkedTurn returns the links and trigger of the one ended turn of
// childID that carries links, or the given fallback when none does. A spawned
// child running a real process can open its own first turn before the test's
// synthetic turn, so the spawn link lands on whichever turn opened first; the
// links of every ended turn are summed so a link counted twice still fails.
func childLinkedTurn(rec *tracetest.SpanRecorder, childID string, links []sdktrace.Link, trigger string) ([]sdktrace.Link, string) {
	// The real turn may still be open; give it a bounded time to end.
	deadline := time.Now().Add(2 * time.Second)
	for {
		var all []sdktrace.Link
		linkedTrigger := ""
		for _, s := range rec.Ended() {
			if s.Name() != "invoke_agent "+childID || len(s.Links()) == 0 {
				continue
			}
			all = append(all, s.Links()...)
			v, _ := traceAttr(s, "rafiki.turn.trigger")
			linkedTrigger = v.AsString()
		}
		if len(all) > 0 {
			return all, linkedTrigger
		}
		if len(links) > 0 || time.Now().After(deadline) {
			return links, trigger
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// An agent's message links the target's next turn only once the target's
// inbox accepted it. A send refused for any reason (an unreadable target, a
// target over budget, a frame past the size limit) arms nothing, so the
// target's next turn, which that send did not cause, carries no link. The
// accepted send in the same fixture still links with reason "send".
func TestTurnTraceRefusedAgentSendLeavesNoLink(t *testing.T) {
	for _, tc := range []struct {
		name, target string
		message      string
		breach       string
		code         string
	}{
		{name: "unreadable target", target: "c_c", message: "m", code: protocol.ErrPermissionDenied},
		{name: "budget refusal", target: "c_b", message: "m", breach: "c_b", code: protocol.ErrBudgetExhausted},
		{name: "frame too large", target: "c_b", message: strings.Repeat("x", protocol.MaxFrameBytes), code: protocol.ErrPayloadTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := ownerReadBase(t)
			sendTestQueue(ctrl)
			tp, rec := newTraceObserver(t)
			ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
			ctrl.publishEvent("c_a", traceTurnStart())
			ck.True(ctrl.trace.TurnSpanContext("c_a").IsValid(), "sender turn open")
			if tc.breach != "" {
				ctrl.breaches.mark(tc.breach)
			}
			_, err := newControllerSpawner(ctrl, "c_a").Send(t.Context(), tools.SendSpec{ChildID: tc.target, Message: tc.message})
			var ce *connectapi.ControllerError
			ck.True(errors.As(err, &ce), "want a refusal, got %v", err)
			ck.Eq(tc.code, ce.Code)
			if tc.breach != "" {
				ctrl.breaches.clear(tc.breach)
			}
			links, trigger := traceTurnLinks(t, ctrl, rec, tc.target)
			ck.Len(links, 0, "a refused send must arm no link")
			ck.Eq("unknown", trigger)
		})
	}
	// A send to the sender's own descendant is a direct row and links the
	// target's next turn at acceptance; a peer message links at delivery
	// (TestPeerSendLinkArmedWhenTheBatchIsDelivered).
	t.Run("accepted", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl := ownerReadBase(t)
		sendTestQueue(ctrl)
		tp, rec := newTraceObserver(t)
		ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
		ctrl.publishEvent("c_a", traceTurnStart())
		cause := ctrl.trace.TurnSpanContext("c_a")
		_, err := newControllerSpawner(ctrl, "c_a").Send(t.Context(), tools.SendSpec{ChildID: "c_a1", Message: "m"})
		ck.NoError(err)
		links, trigger := traceTurnLinks(t, ctrl, rec, "c_a1")
		ck.Len(links, 1)
		ck.Eq(cause.SpanID(), links[0].SpanContext.SpanID())
		ck.Eq("send", trigger)
	})
}

// The Connect face's child-credential send arms its link from the caller's
// identity, also only after acceptance: a budget refusal there arms nothing.
func TestTurnTraceRefusedConnectSendLeavesNoLink(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := ownerReadBase(t)
	sendTestQueue(ctrl)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
	ctrl.publishEvent("c_a", traceTurnStart())
	ctrl.breaches.mark("c_b")
	ctx := server.WithIdentity(t.Context(), &server.Identity{UserID: "u1", Via: server.ProvenanceChildToken, ChildID: "c_a"})
	_, err := connectAccepter{c: ctrl}.Accept(ctx, inbox.Inbound{ChildID: "c_b", Mode: inbox.ModeSteer, Text: "m"})
	var ce *connectapi.ControllerError
	ck.True(errors.As(err, &ce), "want a refusal, got %v", err)
	ck.Eq(protocol.ErrBudgetExhausted, ce.Code)
	ctrl.breaches.clear("c_b")
	links, _ := traceTurnLinks(t, ctrl, rec, "c_b")
	ck.Len(links, 0)
}

// With no inbox the write is the acceptance and can open a turn at once, so
// sendCaused arms the link before writing and withdraws exactly that link when
// the write fails: here the target has a row but no live process, so sendFrame
// refuses. Links other sends armed from the same span stay, in their place, and
// a send whose link was declined because the list was full removes none.
func TestTurnTraceFailedQueuelessSendWithdrawsItsLink(t *testing.T) {
	for _, tc := range []struct {
		name  string
		prior func(ctrl *Controller, cause, other trace.SpanContext)
	}{
		{name: "no other link", prior: func(*Controller, trace.SpanContext, trace.SpanContext) {}},
		{name: "earlier link from the same span", prior: func(ctrl *Controller, cause, other trace.SpanContext) {
			ctrl.trace.LinkNext("c_b", cause, "send")
			ctrl.trace.LinkNext("c_b", other, "operator")
		}},
		{name: "full list", prior: func(ctrl *Controller, cause, _ trace.SpanContext) {
			for range 8 {
				ctrl.trace.LinkNext("c_b", cause, "send")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := ownerReadBase(t)
			ck.True(ctrl.inbox == nil, "fixture has no inbox")
			tp, rec := newTraceObserver(t)
			ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
			ctrl.publishEvent("c_a", traceTurnStart())
			ctrl.publishEvent("c_c", traceTurnStart())
			cause := sendCause{sc: ctrl.trace.TurnSpanContext("c_a"), reason: "send"}
			other := ctrl.trace.TurnSpanContext("c_c")
			ck.True(cause.sc.IsValid(), "sender turn open")
			tc.prior(ctrl, cause.sc, other)
			var want []trace.SpanID
			err := ctrl.sendCaused("c_b", []byte(`{"type":"prompt","message":"m"}`), cause)
			var ce *connectapi.ControllerError
			ck.True(errors.As(err, &ce), "want a refusal, got %v", err)
			ck.Eq(protocol.ErrChildNotFound, ce.Code)
			links, trigger := traceTurnLinks(t, ctrl, rec, "c_b")
			switch tc.name {
			case "no other link":
				ck.Eq("unknown", trigger)
			case "earlier link from the same span":
				want = []trace.SpanID{cause.sc.SpanID(), other.SpanID()}
				ck.Eq("send", trigger, "the earlier send stays first")
			case "full list":
				for range 8 {
					want = append(want, cause.sc.SpanID())
				}
				ck.Eq("send", trigger)
			}
			var got []trace.SpanID
			for _, l := range links {
				got = append(got, l.SpanContext.SpanID())
			}
			ck.EqDeep(want, got, "a failed write withdraws only its own link")
		})
	}
}

// The spawn link withdrawn after a refused initial prompt is the one Spawn
// armed, even when the parent's open turn changed while the child launched:
// here the parent opens a turn after the spawner was called and before Spawn
// arms the link.
func TestTurnTraceSpawnWithdrawsTheLinkItArmedAfterParentTurnChanges(t *testing.T) {
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	tp, rec := newTraceObserver(t)
	ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
	parentID := spawnTestChild(t, ctrl, nil)
	ck.False(ctrl.trace.TurnSpanContext(parentID).IsValid(), "parent idle when the spawner is called")
	ctrl.children = &turnOpeningChildStore{open: func(rec childstore.ChildRecord) bool {
		if rec.ChildID == parentID {
			return false
		}
		ctrl.publishEvent(parentID, traceTurnStart())
		return true
	}}
	ctrl.breaches.mark(parentID)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	_, err := newControllerSpawner(ctrl, parentID).Spawn(ctx, tools.SpawnSpec{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), Prompt: "start",
	})
	cancel()
	ck.Error(err, "the initial prompt must be refused")
	ck.True(ctrl.trace.TurnSpanContext(parentID).IsValid(), "the parent turn opened during the spawn")
	ctrl.breaches.clear(parentID)
	var childID string
	for _, snap := range ctrl.st.List() {
		if p, _ := ctrl.st.ParentOf(snap.ChildID); p == parentID {
			childID = snap.ChildID
		}
	}
	ck.True(childID != "", "spawned child id")
	links, trigger := traceTurnLinks(t, ctrl, rec, childID)
	ck.Len(links, 0, "the link Spawn armed is withdrawn")
	ck.Eq("unknown", trigger)
}

// turnOpeningChildStore calls open on each upsert until open reports it acted.
// A fresh spawn upserts its child's row before it arms the spawn link.
type turnOpeningChildStore struct {
	stubChildStore
	mu   sync.Mutex
	done bool
	open func(childstore.ChildRecord) bool
}

func (s *turnOpeningChildStore) Upsert(_ context.Context, rec childstore.ChildRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.done {
		s.done = s.open(rec)
	}
	return nil
}

// An accepted spawn whose own initial prompt is refused (here: the parent is
// over budget, so the new child is too) withdraws the spawn link it armed: the
// child's next turn was not caused by that spawn's prompt, so it carries no
// link. An accepted prompt keeps the link.
func TestTurnTraceSpawnWithRefusedPromptWithdrawsItsLink(t *testing.T) {
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	for _, refused := range []bool{true, false} {
		ck := assert.NewAborting(t)
		ctrl := newTestController(t)
		tp, rec := newTraceObserver(t)
		ctrl.EnableTracing(tp, telemetry.Config{}.Policy(), nil)
		parentID := spawnTestChild(t, ctrl, nil)
		ctrl.publishEvent(parentID, traceTurnStart())
		parentTurn := ctrl.trace.TurnSpanContext(parentID)
		ck.True(parentTurn.IsValid(), "parent turn open")
		if refused {
			ctrl.breaches.mark(parentID)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		info, err := newControllerSpawner(ctrl, parentID).Spawn(ctx, tools.SpawnSpec{
			Kind: protocol.KindClaude, Cwd: t.TempDir(), Prompt: "start",
		})
		cancel()
		childID := info.ChildID
		if refused {
			ck.Error(err, "the initial prompt must be refused")
			ck.StrContains(err.Error(), "started but its prompt could not be delivered")
			for _, snap := range ctrl.st.List() {
				if p, _ := ctrl.st.ParentOf(snap.ChildID); p == parentID {
					childID = snap.ChildID
				}
			}
			ctrl.breaches.clear(parentID)
		} else {
			ck.NoError(err)
		}
		ck.True(childID != "", "spawned child id")
		links, trigger := traceTurnLinks(t, ctrl, rec, childID)
		if refused {
			ck.Len(links, 0, "a refused initial prompt must withdraw the spawn link")
			ck.Eq("unknown", trigger)
		} else {
			// The accepted prompt reaches the real child process, whose own first
			// turn may open before the synthetic one above and consume the link.
			// Count the link across every turn the child has ended.
			links, trigger = childLinkedTurn(rec, childID, links, trigger)
			ck.Len(links, 1, "an accepted initial prompt keeps the spawn link")
			ck.Eq(parentTurn.SpanID(), links[0].SpanContext.SpanID())
			ck.Eq("spawn", trigger)
		}
	}
}
