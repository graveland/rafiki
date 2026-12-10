// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel/trace"

	"go.graveland.dev/rafiki/pkg/childstore"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/telemetry"
	"go.graveland.dev/rafiki/pkg/turntrace"
)

// EnableTracing builds the span observer over this controller's child
// store. Called once by main before any child spawns or recovers.
//
// That once-before-any-spawn contract is what makes the unsynchronized field
// writes below safe: no goroutine can be reading c.trace while it is being set,
// and nothing assigns it again afterwards.
func (c *Controller) EnableTracing(tp trace.TracerProvider, policy telemetry.Policy, rec turntrace.Recorder) *turntrace.Observer {
	if tp == nil {
		c.tracerProvider = nil
		c.trace = nil
		return nil
	}
	c.tracerProvider = tp
	c.trace = turntrace.New(tp, policy, c.childMeta, rec)
	return c.trace
}

// observeEvent feeds one event to the span observer, containing any panic.
//
// publishEvent is the daemon's single delivery path, so a panic in the observer
// would take the daemon down AND skip the event-log append and fan-out that
// follow it. Telemetry is strictly best-effort, and the recover belongs here,
// on the daemon side, rather than in pkg/turntrace: this is the layer that owns
// "observability must never break the thing it observes".
func (c *Controller) observeEvent(childID string, ev *rafikiv1.Event) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("span observer panicked; the event is still published",
				"childId", childID, "panic", r)
		}
	}()
	c.trace.Observe(childID, ev)
}

// childMeta describes one child to the span observer: the identity a turn span
// is stamped with. It is a MetaFunc, so the observer calls it BEFORE taking its
// own lock — see turntrace.MetaFunc's contract.
//
// It reads the live child store only (c.st), never the durable one: a child's
// name, kind, model, owner and lineage labels are all in memory for as long as
// the child can have an open turn, and a database read per turn would put a
// query on the publish path for nothing. A child the store does not know
// reports false, and the observer falls back to ChildMeta{ChildID: childID}.
func (c *Controller) childMeta(childID string) (turntrace.ChildMeta, bool) {
	if c.st == nil {
		return turntrace.ChildMeta{}, false
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return turntrace.ChildMeta{}, false
	}
	meta := turntrace.ChildMeta{
		ChildID:  childID,
		Name:     snap.Name,
		Kind:     snap.Kind,
		Model:    snap.Model,
		Owner:    snap.Labels["owner"],
		ParentID: snap.Labels[childstore.LabelParent],
		RootID:   snap.Labels[childstore.LabelRoot],
	}
	// The provider a span is stamped with is the provider this child's model
	// routes through, derived the same way pkg/llm splits a model id: the first
	// path segment. A model with no segment names no provider, and claiming the
	// whole id as one would make a content rule match a provider that does not
	// exist. claude's model ids are OpenRouter-free and always Anthropic's.
	switch snap.Kind {
	case protocol.KindFundi:
		if provider, _, found := strings.Cut(meta.Model, "/"); found {
			meta.Provider = provider
		}
	case protocol.KindClaude:
		meta.Provider = "anthropic"
	}
	// Snapshot carries no conversation id (the conversation is resolved by the
	// engine, after spawn), so gen_ai.conversation.id is omitted rather than
	// guessed from the external ref.
	return meta, true
}

// sendCause is the span a send names as the cause of its target's next turn,
// with the link reason. A caller that has no identity on its context (the
// fundi agent_send tool and the child MCP face reach Controller.Send with none)
// carries its own open turn here instead.
type sendCause struct {
	sc     trace.SpanContext
	reason string
}

type sendCauseKey struct{}

func withSendCause(ctx context.Context, cause sendCause) context.Context {
	if !cause.sc.IsValid() {
		return ctx
	}
	return context.WithValue(ctx, sendCauseKey{}, cause)
}

// armSendLink records causality for the target's next turn. It runs only once
// the message is accepted into the target's inbox and before it is delivered:
// a refused send (budget, frame size, validation, persistence) never arms a
// link, and a link armed before delivery precedes any turn the delivery opens.
// A peer message, whose delivery waits out a debounce window, keeps its cause
// with the target's peer state and arms it when its batch is delivered
// (flushPeers), so a turn that opens and ends inside the window does not take
// it.
func (c *Controller) armSendLink(ctx context.Context, in inbox.Inbound) {
	if cause, ok := c.sendLinkCause(ctx, in); ok {
		c.trace.LinkNext(in.ChildID, cause.sc, cause.reason)
	}
}

// sendLinkCause is the cause an accepted message links the target's next turn
// to, if any. An abort is a lifecycle signal and links nothing. The cause is,
// in order, an explicit sendCause on ctx, a child caller's own open turn, or
// the span the operator's request carried.
func (c *Controller) sendLinkCause(ctx context.Context, in inbox.Inbound) (sendCause, bool) {
	if c.trace == nil || in.Mode == inbox.ModeAbort {
		return sendCause{}, false
	}
	if _, ok := c.st.Get(in.ChildID); !ok {
		return sendCause{}, false
	}
	var cause sendCause
	if explicit, ok := ctx.Value(sendCauseKey{}).(sendCause); ok {
		cause = explicit
	} else if id := server.IdentityFromContext(ctx); id != nil && id.Via == server.ProvenanceChildToken && id.ChildID != "" {
		cause = sendCause{sc: c.trace.TurnSpanContext(id.ChildID), reason: "send"}
	} else {
		cause = sendCause{sc: trace.SpanContextFromContext(ctx), reason: "operator"}
	}
	return cause, cause.sc.IsValid()
}

// spawnCause is the cause a spawn links its child's first turn to: the
// parent's open turn for a parented spawn, otherwise the span the operator's
// request carried. Controller.Spawn arms it and hands spawnLinked's caller the
// link, which a refused initial prompt withdraws.
func (c *Controller) spawnCause(ctx context.Context, parentID string) sendCause {
	if parentID != "" {
		return sendCause{sc: c.trace.TurnSpanContext(parentID), reason: "spawn"}
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		return sendCause{sc: sc, reason: "operator"}
	}
	return sendCause{}
}
