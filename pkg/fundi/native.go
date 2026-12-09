// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/store"
)

// NativeSink receives fundi's rafiki-native events. It is optional: an Emitter
// with no sink behaves exactly as before, which is what lets this land without
// touching any existing caller.
//
// Publish must not block — it is called on the turn's goroutine.
type NativeSink interface {
	Publish(ev *rafikiv1.Event)
}

// SetNativeSink attaches a sink. Safe to leave unset.
func (e *Emitter) SetNativeSink(s NativeSink) { e.native = s }

// publishAssistant publishes the turn's assistant message as a durable native
// event, and is called from BOTH the streamed and non-streamed paths.
//
// It matters most on the streamed one: content_block_delta is ephemeral and
// never written to the log, so a streamed turn that published nothing durable
// would replay as a user prompt with no answer — which is exactly how the
// event log came to hold child_spawned, user_message, the tool events and
// nothing the model ever said.
//
// It is called only once the assistant row is committed, and the event's ts is
// that row's created_at (row), the value GetHistory reports for the message.
func (e *Emitter) publishAssistant(resp *msg.Response, turnCostUSD float64, row store.Appended) {
	if e.native == nil {
		return
	}
	blocks := make([]*rafikiv1.ContentBlock, 0, len(resp.Content))
	for _, b := range resp.Content {
		cb := &rafikiv1.ContentBlock{Index: int32(len(blocks))}
		switch blk := b.(type) {
		case msg.Text:
			if blk.Text == "" {
				continue
			}
			cb.Block = &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: blk.Text}}
		case msg.Thinking:
			if blk.Text == "" {
				continue
			}
			cb.Block = &rafikiv1.ContentBlock_Thinking{
				Thinking: &rafikiv1.ThinkingBlock{Thinking: blk.Text, Signature: blk.Sig.Value},
			}
		case msg.ToolUse:
			cb.Block = &rafikiv1.ContentBlock_ToolUse{ToolUse: &rafikiv1.ToolUseBlock{
				Id: blk.ID, Name: blk.Name, InputJson: string(blk.Input),
			}}
		default:
			continue
		}
		blocks = append(blocks, cb)
	}
	// StopReasonWire, not StopReason.String: a wire value this package does not
	// model must reach RawStopReason verbatim rather than being erased to "".
	e.lastStop = resp.StopReasonWire()
	e.publishNativeAt(&rafikiv1.AssistantMessage{
		Content:       blocks,
		StopReason:    eventconv.StopReasonFromString(e.lastStop),
		RawStopReason: e.lastStop,
		CostUsd:       proto.Float64(turnCostUSD),
	}, row.CreatedAt)
}

// publishTurnEnd closes the turn for durable consumers. The TUI does not need
// it -- an assistant message already finalizes its block -- but a turn
// boundary is one of the things the event plane exists to give a non-TUI
// consumer, and the usage rides along so the rail's context readout needs no
// second source.
//
// Usage is the FINAL call's usage -- input + cache_read + cache_write of the
// last assistant message is the prompt size the NEXT call carries, which is
// what the readout plots against the model's context window. It is
// deliberately NOT the turn total: an agentic turn makes one LLM call per tool
// round and each call re-reads the cached prefix, so summed cache_read counts
// the context once per call and reads as many times the real size. The turn's
// summed throughput still rides cost_usd, which keeps turn-total semantics
// (matching agent_end's agent_stats), and per-call usage remains in
// conversation_turn for analytics. Every field of Usage is optional in the
// proto because a reported zero and an unreported count are different facts;
// these are all reported.
func (e *Emitter) publishTurnEnd() {
	u := e.lastUsage
	e.publishNative(&rafikiv1.TurnEnd{
		StopReason:    eventconv.StopReasonFromString(e.lastStop),
		RawStopReason: e.lastStop,
		Usage: &rafikiv1.Usage{
			InputTokens:      proto.Int64(int64(u.Input)),
			OutputTokens:     proto.Int64(int64(u.Output)),
			CacheReadTokens:  proto.Int64(int64(u.CacheRead)),
			CacheWriteTokens: proto.Int64(int64(u.CacheWrite)),
		},
		CostUsd: proto.Float64(e.usage.Cost.Total),
	})
}

// publishTurnStart opens the turn for durable consumers. It pairs with
// publishTurnEnd: a consumer that needs to bracket an agent turn (the span
// observer in pkg/turntrace is the first) has no other boundary, and until
// this existed nothing in production published a TurnStart at all.
//
// model is deliberately empty: a fundi turn opens BEFORE its first request is
// made (AgentStart runs at the top of runTurn), and the model that will serve
// it is decided by routing at send time, not by the Emitter. Left unset rather
// than guessed, a consumer falls back to the child's own model metadata; a
// wrong id is worse than none. turn_id stays empty too — no producer mints one
// and TurnEnd carries none either, so a fabricated id would only fail to match
// its own turn's end.
func (e *Emitter) publishTurnStart() {
	e.publishNative(&rafikiv1.TurnStart{})
}

// publishError publishes a failed turn or manual compaction as a durable native error event. It is
// the native-plane counterpart of the framed agent_error, which reaches only
// whatever is attached to the child's stdout — a Connect StreamEvents
// subscriber saw nothing at all for a failed fundi turn until this existed.
// Callers report non-abort errors only: an abort is not a loop
// failure and publishes nothing, matching the framed plane (which also stays
// silent on abort), and the fatal paths (startupResume, prefill) end the
// child, whose child_exited lifecycle event is the record a subscriber gets.
//
// Errors deliberately do not touch lastStop, so the turn_end AgentEnd
// publishes afterwards still carries the last assistant reply's stop reason —
// possibly stale (publishAssistant sets it; nothing resets it between turns).
// A consumer that needs to know whether a turn failed must read THIS event,
// not infer it from turn_end's stop reason.
func (e *Emitter) publishError(err error) {
	if e.native == nil {
		return
	}
	e.publishNative(&rafikiv1.ErrorEvent{
		Code:    "agent_error",
		Message: err.Error(),
	})
}

// messageRefSink is the optional in-process seam for carrying the identity of
// a committed message alongside its complete live event.
type messageRefSink interface {
	PublishMessageRef(*rafikiv1.Event, eventlog.MessageRef)
}

// publishUserRow publishes a persisted user row — a prompt, a drained steer,
// or one tool's result — as a durable UserMessage whose ts is the row's
// created_at. The content is rendered through eventconv.UserMessageFrom, the
// same bridge the history read uses, so the live copy and a replayed one agree
// on every block the proto vocabulary can name — including which blocks the
// daemon injected rather than the user, and what kind each one is.
//
// A tool_result rides a UserMessage because that is the shape history has:
// Anthropic puts tool_result in the user turn. ToolExecutionEnd carries a
// duration and an error flag and no text, so this event is the only live
// source of a tool's output.
func (e *Emitter) publishUserRow(conversationID string, content []msg.Block, row store.Appended) {
	if e.native == nil {
		return
	}
	ev := &rafikiv1.Event{
		Ts: timestamppb.New(row.CreatedAt),
		Payload: &rafikiv1.Event_UserMessage{UserMessage: eventconv.UserMessageFrom(conv.OriginFundi,
			msg.Message{Role: msg.User, Content: content})},
	}
	if sink, ok := e.native.(messageRefSink); ok && row.ID != "" && conversationID != "" {
		sink.PublishMessageRef(ev, eventlog.MessageRef{ConversationID: conversationID, NodeID: row.ID})
		return
	}
	e.native.Publish(ev)
}

// publishNative publishes payload stamped with the emit time. Message events
// that are persisted as rows go through publishNativeAt instead.
func (e *Emitter) publishNative(payload any) {
	e.publishNativeAt(payload, time.Now())
}

func (e *Emitter) publishNativeAt(payload any, ts time.Time) {
	if e.native == nil {
		return
	}
	ev := &rafikiv1.Event{Ts: timestamppb.New(ts)}
	switch p := payload.(type) {
	case *rafikiv1.UserMessage:
		ev.Payload = &rafikiv1.Event_UserMessage{UserMessage: p}
	case *rafikiv1.AssistantMessage:
		ev.Payload = &rafikiv1.Event_AssistantMessage{AssistantMessage: p}
	case *rafikiv1.TurnStart:
		ev.Payload = &rafikiv1.Event_TurnStart{TurnStart: p}
	case *rafikiv1.TurnEnd:
		ev.Payload = &rafikiv1.Event_TurnEnd{TurnEnd: p}
	case *rafikiv1.ContentBlockDelta:
		ev.Payload = &rafikiv1.Event_ContentBlockDelta{ContentBlockDelta: p}
	case *rafikiv1.ErrorEvent:
		ev.Payload = &rafikiv1.Event_Error{Error: p}
	case *rafikiv1.ToolExecutionStart:
		ev.Payload = &rafikiv1.Event_ToolExecutionStart{ToolExecutionStart: p}
	case *rafikiv1.ToolExecutionEnd:
		ev.Payload = &rafikiv1.Event_ToolExecutionEnd{ToolExecutionEnd: p}
	case *rafikiv1.CompactionBoundary:
		ev.Payload = &rafikiv1.Event_CompactionBoundary{CompactionBoundary: p}
	default:
		return
	}
	e.native.Publish(ev)
}
