package fundi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// Emitter converts native model responses and tool-execution events into pi
// AgentSessionEvent frames and writes them through a Frontend, so the daemon
// (identity provider) and pi's TUI render fundi's native agent turns
// indistinguishably from a real pi child.
//
// A pi child echoes user messages itself (identityProvider.OutboundEcho returns
// nil), so Emitter.UserMessage must be called for every accepted
// prompt/steer or the TUI never renders the user bubble.
//
// Emitter also accumulates the turn's messages (user echo, assistant turns,
// tool results) and summed token usage so AgentEnd can emit the full
// messages[] the daemon/TUI expect. Not safe for concurrent use; the Engine
// (Task 7) is expected to drive it from a single goroutine per turn.
type Emitter struct {
	fe       *Frontend
	provider string
	pricer   Pricer

	messages []json.RawMessage
	usage    child.PiUsage
	// lastUsage is the FINAL assistant message's usage of the turn — the
	// prompt size the NEXT call will carry — published on the turn_end event
	// for the rail's context readout. usage above stays the turn's summed
	// throughput (agent_end's agent_stats and turn_end's cost_usd keep sum
	// semantics): a 45-call agentic turn re-reads its whole cached prefix
	// once per call, so summing cache_read across calls yields ~45x the real
	// context size and would read as "3888k of a 1M window" for a
	// conversation that never sent more than ~104k in one request.
	lastUsage child.PiUsage
	native    NativeSink

	// toolStarts records when each tool call began, keyed by tool_use id, so
	// ToolEnd can report a duration. Entries are deleted on ToolEnd. No mutex:
	// Emitter is documented as not safe for concurrent use and the Engine
	// drives it from one goroutine per turn.
	toolStarts map[string]time.Time

	// lastStop is the most recent assistant turn's raw stop reason, kept so
	// AgentEnd can put it on the turn_end event it publishes. AgentEnd has no
	// response of its own to read it from.
	lastStop string

	// streamed is what has already gone out as native content_block_delta
	// for the assistant message in flight, keyed by the block's index in
	// msg.Response.Content. See publishStreamDelta.
	streamed map[int32]streamedBlock

	// started guards StreamStart so it is idempotent within a turn. The
	// caller invokes StreamStart on the first CONTENT event of a streamed
	// response, not on the API's own message_start, so that a retry (e.g.
	// rafiki's sendWithTrim, which resends up to 3 times on a
	// prompt-too-large error) that fails before any content arrives cannot
	// leave an orphaned message_start — and hence abandoned text — in an
	// attached TUI. Reset by StreamEnd so the next turn starts again.
	started bool
}

// streamedBlock is how much of one content block has reached the native
// plane, and as which kind. A text block and a thinking block never share an
// index within one message, but a retry can renumber them, so the kind is
// recorded rather than inferred.
type streamedBlock struct {
	thinking bool
	text     string
}

// Pricer resolves a model id to its per-token list price, mirroring rafiki's
// insights.Pricer. routing.ModelCatalog.Pricing has this exact signature and is
// assignable directly, so the catalog's resolution rules (including its
// fallback from a dated Anthropic snapshot id to the base model, which
// OpenRouter doesn't list) apply for free. A nil Pricer, or one returning
// ok=false, leaves cost zero.
type Pricer func(model string) (routing.ModelPricing, bool)

// NewEmitter constructs an Emitter that writes pi frames through fe, tagging
// assistant messages with provider and pricing each turn's usage via pricer
// (nil = report tokens with zero cost).
func NewEmitter(fe *Frontend, provider string, pricer Pricer) *Emitter {
	return &Emitter{fe: fe, provider: provider, pricer: pricer, toolStarts: make(map[string]time.Time)}
}

// AgentStart emits {"type":"agent_start"} and then publishes the durable
// native TurnStart. This is the one point a fundi turn opens: the Engine calls
// it at the top of every turn (runTurn, startupResume) and nowhere else. The
// pi frame goes first so an attached TUI sees the activity indicator before
// anything that belongs to the turn.
func (e *Emitter) AgentStart() {
	e.fe.Emit(child.PiAgentStart())
	e.publishTurnStart()
}

// BatchWaitStart emits {"type":"batch_wait_start"}: the child's first LLM
// call of a ":batch" model has been parked in the provider Batch API and the
// turn is waiting for the result (can last hours). Fired by llm.parkSend's
// OnBatchWait bracket — the engine wires it in events() — just before Park
// and on every return path (success, error, ctx cancel, panic unwind).
func (e *Emitter) BatchWaitStart() {
	e.fe.Emit(map[string]any{"type": "batch_wait_start"})
}

// BatchWaitEnd emits {"type":"batch_wait_end"}: the parked batch call has a
// result and the turn resumes.
func (e *Emitter) BatchWaitEnd() {
	e.fe.Emit(map[string]any{"type": "batch_wait_end"})
}

// CompactionStart emits {"type":"compaction_start"}: the child's older context
// is being summarised. pkg/child's state machine pushes the `compacting` status
// on this frame and pops it on compaction_end, so the pair must stay balanced —
// llm guarantees an End for every Start, even when the summary fails.
func (e *Emitter) CompactionStart() {
	e.fe.Emit(map[string]any{"type": "compaction_start"})
}

// CompactionEnd emits {"type":"compaction_end"} and, when the attempt actually
// wrote a boundary, publishes the native CompactionBoundary — the durable
// record a reattached viewer would otherwise only get synthesized from the
// stored compaction_summary row. A failed attempt emits the frame alone: it
// wrote nothing, so there is no boundary to record. The gate is Succeeded, not
// PreTokens: a sender may report a zero usage figure ("not reported"), which
// must not suppress a boundary that really was written.
func (e *Emitter) CompactionEnd(ev llm.CompactionEvent) {
	e.fe.Emit(map[string]any{"type": "compaction_end"})
	if ev.Succeeded {
		e.publishNative(&rafikiv1.CompactionBoundary{
			Trigger:    ev.Trigger,
			PreTokens:  proto.Int32(int32(ev.PreTokens)),
			PostTokens: proto.Int32(int32(ev.PostTokens)),
			Summary:    eventconv.CompactionSummaryText(conv.OriginFundi, ev.Summary),
		})
	}
}

// CompactBoundary publishes a committed agent-written compaction boundary.
func (e *Emitter) CompactBoundary(opID string, bytes int32, source string) {
	e.publishNative(&rafikiv1.CompactionBoundary{
		Trigger: "compact", OperationId: opID, HandoverBytes: &bytes, HandoverSource: source,
	})
}

// ClearBoundary publishes the native CompactionBoundary, trigger "clear", for a
// /clear. The worker emits maintenance status separately; no summary is attempted.
func (e *Emitter) ClearBoundary() {
	e.publishNative(&rafikiv1.CompactionBoundary{Trigger: "clear"})
}

// UserMessage emits the message_start/message_end pair for an accepted
// prompt or steer, and accumulates the echoed user message for the eventual
// agent_end frame. Pi frames only: the durable native UserMessage is published
// by publishUserRow once the row it describes has been inserted.
func (e *Emitter) UserMessage(text string) {
	ts := time.Now().UnixMilli()
	msg := child.PiUserMessage{Role: "user", ID: fmt.Sprintf("user-%d", ts), Content: text, Timestamp: ts}
	e.fe.Emit(child.PiUserMessageStart(msg))
	e.fe.Emit(child.PiUserMessageEnd(msg))
	e.accumulate(msg)
}

// AssistantTurn maps resp into a PiAssistantMessage and emits
// message_start/message_update/message_end, accumulating the mapped message
// and folding its usage into the turn total.
func (e *Emitter) AssistantTurn(resp *msg.Response) {
	msg := MapAssistantMessage(resp, e.provider, e.pricer)
	e.fe.Emit(child.PiMessageStart(msg, ""))
	e.fe.Emit(child.PiMessageUpdate(msg, ""))
	e.fe.Emit(child.PiMessageEnd(msg, ""))
	e.accumulate(msg)
	e.addUsage(msg.Usage)
}

// StreamStart emits message_start for a streaming assistant turn. It is
// idempotent within the turn: a second call before StreamEnd is a no-op, so
// the caller can invoke it unconditionally on the first content event of a
// streamed response (rather than on the API's own message_start) without
// risking a duplicate frame. See the started field doc for why that timing
// matters.
func (e *Emitter) StreamStart(msg child.PiAssistantMessage) {
	if e.started {
		return
	}
	e.started = true
	e.streamed = nil
	e.fe.Emit(child.PiMessageStart(msg, ""))
}

// StreamDelta emits one message_update carrying the message accumulated so
// far. Unlike StreamEnd, it does not accumulate or fold usage — only the
// final message represents the turn.
func (e *Emitter) StreamDelta(msg child.PiAssistantMessage) {
	e.fe.Emit(child.PiMessageUpdate(msg, ""))
}

// publishStreamDelta publishes the part of a partial response that has NOT
// reached the native plane yet, one ContentBlockDelta per content block that
// grew since the previous flush.
//
// This is the ONLY live source of an assistant's text for a viewer: the pi
// frames StreamDelta writes go to whatever is attached to the child's stdout
// stream, and the cockpit is not (it subscribes to the Connect event plane).
// Without this a streamed turn is silent until publishAssistant fires on the
// committed row, so a viewer sees nothing for the whole reply and then the
// finished paragraph at once — streaming that looks like a batch job.
//
// It is called from the SAME coalesced flush as StreamDelta, for the same
// reason: one event per provider fragment is O(response²) bytes, and the
// per-subscriber bus drops rather than blocks. Each delta carries only the
// suffix that is new, so a consumer appends and never has to diff.
//
// A block whose content did not simply EXTEND what is already published (a
// retry re-streaming the same index) is re-baselined and emits nothing:
// repeating the text would duplicate it in the consumer, which has no way to
// unsay what it already appended.
//
// Tool arguments are not streamed: the native vocabulary's input_json delta
// has no consumer today (pkg/tui/session only appends it to a tool call it
// already knows), and the complete arguments ride the assistant message.
func (e *Emitter) publishStreamDelta(resp *msg.Response) {
	if e.native == nil || !e.started {
		return
	}
	if e.streamed == nil {
		e.streamed = make(map[int32]streamedBlock, len(resp.Content))
	}
	for i, b := range resp.Content {
		idx := int32(i)
		var text string
		var thinking bool
		switch blk := b.(type) {
		case msg.Text:
			text = blk.Text
		case msg.Thinking:
			text, thinking = blk.Text, true
		default:
			continue
		}
		prev, seen := e.streamed[idx]
		if seen && (prev.thinking != thinking || !strings.HasPrefix(text, prev.text)) {
			// Rewritten rather than extended: re-baseline so the rest of the
			// block streams from here. The consumer keeps what it already drew.
			e.streamed[idx] = streamedBlock{thinking: thinking, text: text}
			continue
		}
		if len(text) <= len(prev.text) {
			continue
		}
		suffix := text[len(prev.text):]
		e.streamed[idx] = streamedBlock{thinking: thinking, text: text}
		d := &rafikiv1.ContentBlockDelta{Index: idx}
		if thinking {
			d.Delta = &rafikiv1.ContentBlockDelta_Thinking{Thinking: suffix}
		} else {
			d.Delta = &rafikiv1.ContentBlockDelta_Text{Text: suffix}
		}
		e.publishNative(d)
	}
}

// StreamEnd emits a final message_update carrying the complete message,
// followed by message_end, accumulates it for the eventual agent_end frame,
// and folds its usage into the turn total — the same bookkeeping
// AssistantTurn does, so per-turn cost cannot silently diverge depending on
// whether the turn was streamed. It also resets the started guard so the
// next turn's StreamStart fires again.
//
// The final message_update is not redundant even though message_end carries
// the same content: pi's TUI treats message_update as the ONLY source of
// truth for an in-progress tool call's arguments (interactive-mode.ts builds
// its ToolExecutionComponent from message_update's content[].arguments and
// never re-reads args from message_end or the later, fully-correct
// tool_execution_start event). The streaming handler's coalescing
// (streamFlushInterval) can — and for any tool call whose whole turn
// completes inside one flush window, WILL — mean the only message_update
// sent shows a tool_use block's input mid-accumulation, e.g. {} for a bash
// call before its "command" field has arrived. Without this final flush that
// empty state is never corrected, and pi's TUI renders the tool call with a
// permanently blank command ("$ ..." with no text) even though every other
// frame (tool_execution_start/end, the persisted transcript) is correct.
// AssistantTurn's message_start/message_update/message_end trio already
// avoids this by construction; this mirrors it for the streamed path.
func (e *Emitter) StreamEnd(msg child.PiAssistantMessage) {
	e.fe.Emit(child.PiMessageUpdate(msg, ""))
	e.fe.Emit(child.PiMessageEnd(msg, ""))
	e.accumulate(msg)
	e.addUsage(msg.Usage)
	e.started = false
	// The committed assistant message carries this content, so nothing more may
	// be diffed against it: a later turn reusing index 0 must start empty.
	e.streamed = nil
}

// mapMessage maps resp through this emitter's own provider/pricer. It exists
// so the engine's streaming handler (package fundi, but a different type) can
// build the child.PiAssistantMessage that StreamStart/StreamDelta/StreamEnd
// take without reaching into Emitter's provider/pricer fields directly.
func (e *Emitter) mapMessage(resp *msg.Response) child.PiAssistantMessage {
	return MapAssistantMessage(resp, e.provider, e.pricer)
}

// ToolStart emits tool_execution_start for a tool call about to run.
func (e *Emitter) ToolStart(id, name string, input json.RawMessage) {
	var args map[string]any
	if err := json.Unmarshal(input, &args); err != nil {
		slog.Warn("emit: tool_execution_start input unmarshal failed", "tool", name, "id", id, "error", err)
		args = map[string]any{"_raw": string(input)}
	}
	e.fe.Emit(child.PiToolExecutionStart(id, name, args, ""))

	e.toolStarts[id] = time.Now()
	e.publishNative(&rafikiv1.ToolExecutionStart{ToolUseId: id, Name: name})
}

// ToolEnd emits tool_execution_end for a completed tool call and accumulates
// the corresponding toolResult message for the eventual agent_end frame.
//
// Images (a `read` of a PNG) ride the durable tool_result row only: the pi
// frames keep the text label read returns beside the image.
func (e *Emitter) ToolEnd(id, name string, result toolmeta.Result, isErr bool) {
	e.fe.Emit(child.PiToolExecutionEnd(id, name, result.Text, isErr, ""))
	msg := child.PiToolResultMessage{
		Role:       "toolResult",
		ToolCallID: id,
		ToolName:   name,
		Content:    []child.PiContentBlock{child.PiTextBlock(result.Text)},
		IsError:    isErr,
		Timestamp:  time.Now().UnixMilli(),
	}
	e.accumulate(msg)

	// A missing start means this Emitter never saw ToolStart for this id — a
	// turn resumed mid-tool, for instance. Report the end with a zero duration
	// rather than dropping it: the client needs to stop rendering a spinner.
	var durationMs int64
	if started, ok := e.toolStarts[id]; ok {
		durationMs = time.Since(started).Milliseconds()
		delete(e.toolStarts, id)
	}
	e.publishNative(&rafikiv1.ToolExecutionEnd{
		ToolUseId: id,
		Duration:  durationpb.New(time.Duration(durationMs) * time.Millisecond),
		IsError:   isErr,
	})
}

// AgentEnd emits the terminal agent_end frame (carrying every accumulated
// message in order plus the turn's summed usage) followed by agent_settled.
//
// Messages are retained across turns so each agent_end reflects the full
// conversation history — matching ClaudeProvider's snapshotMessages()
// behaviour. This is necessary for the attach TUI to reconstruct the
// complete transcript from the ring (seedSessionManagerFromFrames picks the
// last agent_end's messages array). Per-turn usage is still reset.
func (e *Emitter) AgentEnd() {
	usage := e.usage
	e.fe.Emit(child.PiAgentEnd(e.messages, &usage))
	e.fe.Emit(child.PiAgentSettled())
	e.publishTurnEnd()
	e.usage = child.PiUsage{}
	e.lastUsage = child.PiUsage{}
	// Also reset the streaming guard: a stream that failed or was aborted
	// after content arrived never reaches StreamEnd, and a surviving
	// `started` would suppress the NEXT turn's message_start entirely.
	e.started = false
	e.streamed = nil
}

// accumulate marshals msg and appends it to the turn's message log. A
// marshal failure here means Emit's own marshal will fail identically (msg
// is always one of the well-formed child.Pi*Message types), so it is logged
// and the message is dropped from agent_end rather than corrupting the
// accumulated slice.
func (e *Emitter) accumulate(msg any) {
	b, err := json.Marshal(msg)
	if err != nil {
		slog.Warn("emit: failed to accumulate message for agent_end", "error", err)
		return
	}
	e.messages = append(e.messages, b)
}

// addUsage folds an assistant turn's usage — tokens and cost — into the turn
// total reported on agent_end. Cost is summed per component rather than
// recomputed, so the total stays consistent with the per-message costs even
// across a turn whose messages were served by different models.
func (e *Emitter) addUsage(u child.PiUsage) {
	e.usage.Input += u.Input
	e.usage.Output += u.Output
	e.usage.CacheRead += u.CacheRead
	e.usage.CacheWrite += u.CacheWrite
	e.usage.TotalTokens += u.TotalTokens
	e.usage.Cost.Input += u.Cost.Input
	e.usage.Cost.Output += u.Cost.Output
	e.usage.Cost.CacheRead += u.Cost.CacheRead
	e.usage.Cost.CacheWrite += u.Cost.CacheWrite
	e.usage.Cost.Total += u.Cost.Total
	// The final call's reading, for turn_end. Overwritten per call; see the
	// lastUsage field doc for why this is not the sum.
	e.lastUsage = u
}

// costOf prices usage for the model that actually served the response, using
// rafiki's shared per-component formula (routing.ModelPricing.Cost) so this
// runtime and rafiki's analyze pipeline can never drift on the arithmetic.
//
// Zero is returned when there is no pricer or the model is unpriced — both are
// normal (a fake sender in tests, a catalog that hasn't loaded, a model
// OpenRouter doesn't list), which is why an unpriced turn reports cost 0 rather
// than failing the turn.
func costOf(pricer Pricer, model string, usage msg.Usage) child.PiCost {
	if pricer == nil {
		return child.PiCost{}
	}
	price, ok := pricer(model)
	if !ok {
		return child.PiCost{}
	}
	c := price.Cost(usage)
	return child.PiCost{
		Input:      c.Input,
		Output:     c.Output,
		CacheRead:  c.CacheRead,
		CacheWrite: c.CacheWrite,
		Total:      c.Total,
	}
}

// streamingToolArgs decodes a tool_use block's Input for MapAssistantMessage,
// distinguishing "still streaming" from "genuinely malformed" so only the
// latter warns.
//
// While a block is still open its Input is a JSON *prefix* of the eventual
// object — e.g. `{"file_path": "/Users/b` — not a malformed document; only the
// block's close guarantees it is complete.
//
// A byte-slice json.Unmarshal can't tell a truncated prefix from a syntax
// error — both just fail. Decoding through a json.Decoder over a
// bytes.Reader does: reading a token stream that runs out of input before
// the value closes surfaces io.ErrUnexpectedEOF (or, for a zero-length
// Input, plain io.EOF) specifically, while a value that is syntactically
// broken but *complete* (e.g. `{a:1}`, unquoted key) surfaces a
// *json.SyntaxError distinguishable from either. That is exactly the
// truncated-vs-broken distinction this function needs, and it costs nothing
// extra: it's a bounded decode of an already-in-memory byte slice, not a
// stream read.
//
// A still-streaming block reports empty arguments ({}) with no warning,
// deliberately mirroring the API's own initial wire state for a fresh
// tool_use block (content_block_start's Input is always "{}") rather than
// omitting the block. Omitting it would make the block appear, vanish (once
// the first delta lands and Input stops being "{}"), then reappear (once the
// block closes) in successive message_update frames — worse for an attached
// TUI than staying present throughout with a placeholder that fills in once
// complete. A genuinely malformed *complete* input still warns and falls back
// to {"_raw": ...}.
func streamingToolArgs(id, name string, input json.RawMessage) map[string]any {
	var args map[string]any
	dec := json.NewDecoder(bytes.NewReader(input))
	err := dec.Decode(&args)
	switch {
	case err == nil:
		return args
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		// Input ran out before the value closed: still streaming, not an
		// error. Do not warn.
		return map[string]any{}
	default:
		slog.Warn("emit: tool_use input unmarshal failed", "tool", name, "id", id, "error", err)
		return map[string]any{"_raw": string(input)}
	}
}

// MapAssistantMessage maps a native model response onto the pi AssistantMessage
// wire shape, tagging it with provider and this layer's fixed API identifier
// ("anthropic-messages"). Timestamp is captured at map time
// (time.Now().UnixMilli()).
func MapAssistantMessage(resp *msg.Response, provider string, pricer Pricer) child.PiAssistantMessage {
	// Non-nil (rather than a nil slice growing via append) so a response with
	// no mappable blocks still marshals content as [] and not JSON null — the
	// pi TUI expects an array here, matching the nil-coercion precedent
	// elsewhere in child.Pi* (PiToolExecutionStart args, PiAgentEnd messages).
	blocks := make([]child.PiContentBlock, 0, len(resp.Content))
	for _, b := range resp.Content {
		switch blk := b.(type) {
		case msg.Text:
			// Skip empty text. PiContentBlock.Text is `omitempty`, so an empty
			// string serializes to {type:"text"} with no `text` field, and pi's
			// TUI does c.text.trim() → crashes on the undefined field. Mirrors
			// the same guard in provider_claude_state.go's emitAssistant.
			if blk.Text != "" {
				blocks = append(blocks, child.PiTextBlock(blk.Text))
			}
		case msg.Thinking:
			// Same hazard for thinking: an empty string would serialize to
			// {type:"thinking"} (no `thinking` field) and crash pi's TUI at
			// c.thinking.trim(). Skip empty thinking blocks entirely.
			if blk.Text != "" {
				blocks = append(blocks, child.PiThinkingBlock(blk.Text))
			}
		case msg.ToolUse:
			// The framed message reports the tool the call names, because a tool
			// added after spawn is called through call_tool and the agent's live
			// view should name the tool that runs. Unwrap hands back anything it
			// does not unwrap unchanged, so a still-streaming call_tool input
			// keeps its own name until the arguments are complete.
			name, input, _ := calltool.Unwrap(blk.Name, blk.Input)
			blocks = append(blocks, child.PiToolCallBlock(blk.ID, name, streamingToolArgs(blk.ID, name, input)))
		}
	}

	stop := "stop"
	switch resp.StopReason {
	case msg.StopToolUse:
		stop = "toolUse"
	case msg.StopMaxTokens:
		stop = "length"
	}

	u := resp.Usage
	usage := child.PiUsage{
		Input:      int(msg.Val(u.Input)),
		Output:     int(msg.Val(u.Output)),
		CacheRead:  int(msg.Val(u.CacheRead)),
		CacheWrite: int(msg.Val(u.CacheWrite)),
	}
	usage.TotalTokens = usage.Input + usage.Output + usage.CacheRead + usage.CacheWrite
	usage.Cost = costOf(pricer, resp.Model, u)

	return child.PiAssistantMessage{
		Role:       "assistant",
		Content:    blocks,
		API:        "anthropic-messages",
		Provider:   provider,
		Model:      resp.Model,
		Usage:      usage,
		StopReason: stop,
		Timestamp:  time.Now().UnixMilli(),
	}
}
