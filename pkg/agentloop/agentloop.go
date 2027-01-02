// SPDX-License-Identifier: Apache-2.0

// Package agentloop layers tool-use loop primitives on llm.Conversation, so
// every consumer gets capture + failover + cache hygiene + durability without
// thinking about it. Ported from sc's diagnose loop: deterministic tool
// ordering, 50KB tool-result truncation, an optional per-run iteration cap
// (off by default — see Events.ShouldStop), tool results in request order,
// prompt-too-large trim-retry (via the conversation's TrimPolicy).
//
// Recovery semantics (design, resolved 2026-07-10): Resume NEVER re-executes
// a tool whose tool_use has no persisted result — it injects a synthetic
// is_error tool_result (see InterruptedToolResult) and lets the model decide
// whether to re-run. A per-conversation attempt cap guards against crash
// loops where a tool itself kills the process.
package agentloop

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"go.graveland.dev/rafiki/pkg/calltool"
	convpkg "go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

const (
	maxConcurrentTools = 6

	// DefaultResumeCap bounds Resume attempts per conversation.
	DefaultResumeCap = 3
)

// ErrResumeCapExceeded is returned by Resume when the per-conversation
// attempt cap is exhausted; the conversation is marked failed.
var ErrResumeCapExceeded = errors.New("agentloop: resume attempt cap exceeded; conversation marked failed")

// ToolSet is host code: the tools the loop may execute. Definitions must
// return a deterministic order across calls (any stable order) — a reordered
// tools array silently busts the Anthropic prompt-cache prefix; prefix_hash
// on captured turns is the drift detector.
//
// Definitions is read before every model call rather than once per run: a
// compaction inside Continue can rebuild the tool list, and the next call must
// send the new one.
type ToolSet interface {
	Definitions() []msg.ToolDef
	Execute(ctx context.Context, name string, input json.RawMessage) (toolmeta.Result, error)
}

// CallResolver is an optional ToolSet extension: it maps the call the model
// wrote to the call to run. An error is the call's failed result.
//
// It is applied to a tool_use response before the loop looks at the batch, so
// the exclusivity rule, the events and the executed tool all see the real
// name. The persisted assistant message is never rewritten: the conversation
// keeps what the model wrote.
type CallResolver interface {
	ResolveCall(name string, input json.RawMessage) (string, json.RawMessage, error)
}

// Events are optional, nil-safe observation callbacks plus a couple of
// per-run tuning knobs (MaxIterations, ShouldStop) — those live here rather
// than as their own parameter because, like PendingUser, they're host state
// threaded through every drive() call for one run.
type Events struct {
	OnText       func(text string)
	OnToolCall   func(name string, input json.RawMessage)
	OnToolResult func(name string, result toolmeta.Result, err error)
	// OnTurn fires after each LLM call (including the graceful wrap-up call,
	// if one happens — see drive) with its 1-based iteration number, usage,
	// duration and error — the host metrics hook (sc's
	// ObserveClaudeRequest/RecordClaudeTokens).
	OnTurn func(iteration int, resp *msg.Response, dur time.Duration, err error)
	// OnToolStart/OnToolEnd mirror OnToolCall/OnToolResult but carry the
	// tool_use id, so hosts can correlate execution events with the assistant
	// message's tool_use blocks.
	OnToolStart func(id, name string, input json.RawMessage)
	OnToolEnd   func(id, name string, result toolmeta.Result, err error)
	// PendingUser, when non-nil, is polled after each tool batch's results are
	// persisted and before the next Continue. Non-empty returned content is
	// appended as an additional user message — the mid-turn steer seam.
	PendingUser func() []msg.Block
	// OnUserRow fires once per user row the loop persists from caller-visible
	// content — the run's prompt, a PendingUser steer, and each tool result —
	// after the insert has committed, with the content that was stored, the
	// committed row, and the tool call's execution times (nil unless the row
	// answers a tool result). Tool results fire in tool_use order, each after
	// its own insert, from the loop's goroutine. Rows the loop fabricates
	// (wrap-up notices, truncated-call errors) do not fire it.
	OnUserRow func(content []msg.Block, row store.Appended, toolTimes map[string]convpkg.ToolTime)
	// OnAssistantRow fires after each successful LLM call, once OnTurn has run
	// and the assistant row is committed.
	OnAssistantRow func(resp *msg.Response, row store.Appended)

	// MaxIterations, when positive, caps this run's tool-calling iterations.
	// Zero (the default) means unlimited — see maxIterations.
	MaxIterations int
	// ShouldStop, when non-nil, is polled once per iteration — after a
	// tool_use response, before its tools would run — and lets the host end
	// the turn on its own terms (a cost budget, a wall-clock budget, whatever
	// it tracks) without agentloop knowing anything about pricing. A true
	// return ends the turn the same way hitting MaxIterations does: pending
	// tool calls are NOT executed; see drive's wrapUp.
	ShouldStop func() (stop bool, reason string)
	// ExclusiveTools names tools that must be the only call in a response.
	ExclusiveTools map[string]bool
}

func (e *Events) text(t string) {
	if e != nil && e.OnText != nil {
		e.OnText(t)
	}
}

func (e *Events) toolCall(name string, input json.RawMessage) {
	if e != nil && e.OnToolCall != nil {
		e.OnToolCall(name, input)
	}
}

func (e *Events) toolResult(name string, result toolmeta.Result, err error) {
	if e != nil && e.OnToolResult != nil {
		e.OnToolResult(name, result, err)
	}
}

func (e *Events) toolStart(id, name string, input json.RawMessage) {
	if e != nil && e.OnToolStart != nil {
		e.OnToolStart(id, name, input)
	}
}

func (e *Events) toolEnd(id, name string, result toolmeta.Result, err error) {
	if e != nil && e.OnToolEnd != nil {
		e.OnToolEnd(id, name, result, err)
	}
}

func (e *Events) userRow(content []msg.Block, row store.Appended, toolTimes map[string]convpkg.ToolTime) {
	if e != nil && e.OnUserRow != nil {
		e.OnUserRow(content, row, toolTimes)
	}
}

func (e *Events) assistantRow(resp *msg.Response, row store.Appended) {
	if e != nil && e.OnAssistantRow != nil {
		e.OnAssistantRow(resp, row)
	}
}

// appendUser persists content as a user row and reports it through OnUserRow.
func appendUser(ctx context.Context, conv *llm.Conversation, ev *Events, content []msg.Block) (store.Appended, error) {
	row, err := conv.AppendUser(ctx, content)
	if err != nil {
		return store.Appended{}, err
	}
	ev.userRow(content, row, nil)
	return row, nil
}

// persistedInto returns opts plus an option that records the committed
// assistant row into row.
func persistedInto(opts []llm.SendOption, row *store.Appended) []llm.SendOption {
	return append(append([]llm.SendOption{}, opts...), llm.WithPersisted(func(a store.Appended) { *row = a }))
}

func (e *Events) turn(iteration int, resp *msg.Response, dur time.Duration, err error) {
	if e != nil && e.OnTurn != nil {
		e.OnTurn(iteration, resp, dur, err)
	}
}

// maxIterations resolves the effective iteration backstop for this run. Zero
// means unlimited: there is no default cap. A caller that wants a hard
// ceiling sets Events.MaxIterations explicitly (tests do this to keep a
// scripted loop bounded); production callers are expected to bound a turn
// via ShouldStop (a cost budget or similar) instead, per the reasoning
// recorded in docs/plans/2026-09-02-agent-cost-guardrails-design.md.
func (e *Events) maxIterations() int {
	if e != nil && e.MaxIterations > 0 {
		return e.MaxIterations
	}
	return 0
}

// shouldStop polls the host's own guardrail, if any. A nil Events or a nil
// ShouldStop never stops the loop.
func (e *Events) shouldStop() (bool, string) {
	if e == nil || e.ShouldStop == nil {
		return false, ""
	}
	return e.ShouldStop()
}

// Stats mirrors the diagnose loop's run statistics.
type Stats struct {
	ToolCalls    int
	Iterations   int
	InputTokens  int64
	OutputTokens int64
}

// Result is a run outcome. On error, Run/Resume still return a non-nil
// Result carrying the partial Stats accumulated before the failure (hosts
// report token spend on failed runs too).
//
// LimitReached/LimitReason distinguish a turn that ended because it hit its
// iteration cap or ShouldStop guardrail (nil error, Text is the model's own
// forced wrap-up) from a normal end_turn completion (LimitReached false).
// This is the signal a future coordinator would read to decide whether a
// subagent's turn ended cleanly or ran out of budget — see Events.ShouldStop.
type Result struct {
	Text         string
	Stats        Stats
	LimitReached bool
	LimitReason  string
	EndedByTool  bool
}

// Run drives a fresh tool-use loop: append userContent, then iterate
// Continue → execute tools → persist results until end_turn or the
// iteration cap. opts are additional llm.SendOptions (e.g.
// llm.WithStreamHandler) forwarded to every conv.Continue call in the loop,
// after the tool source toolOpts registers (llm.WithToolsFunc) — so a
// caller-supplied option can override tools if it ever needs to, but never
// displaces them by omission.
//
// opts are forwarded to EVERY Continue call in the loop, not just the first.
// A tool-calling run therefore delivers several assistant turns through one
// llm.WithStreamHandler with no boundary event between them; a consumer
// that concatenates handler output will glue one turn's prose onto the
// next. Use Events.OnTurn, which fires once per LLM call (see drive), as
// the turn boundary.
func Run(ctx context.Context, conv *llm.Conversation, tools ToolSet, ev *Events, userContent []msg.Block, opts ...llm.SendOption) (*Result, error) {
	before, err := conv.History(ctx)
	if err != nil {
		return nil, err
	}
	userRow, err := appendUser(ctx, conv, ev, userContent)
	if err != nil {
		return nil, err
	}
	result, err := drive(ctx, conv, tools, ev, opts...)
	if err != nil && llm.IsPromptTooLarge(err) {
		// The very first call overflowed even after the library's own trim
		// retries (a too-large FIRST message is structurally untrimmable).
		// Retract the write-ahead user row — a head move, the row itself
		// survives — so the host can rebuild a smaller prompt and retry on the
		// SAME conversation instead of minting a new one per attempt. Only when
		// nothing was persisted after it.
		if after, hErr := conv.History(ctx); hErr == nil && len(after) == len(before)+1 {
			if rErr := conv.RetractTailUser(ctx, userRow.ID); rErr != nil {
				return result, fmt.Errorf("%w (retracting oversized prompt also failed: %v)", err, rErr)
			}
		}
	}
	return result, err
}

// Resume recovers an interrupted loop from persisted state:
//
//   - orphaned tool_use blocks (no persisted tool_result) get synthetic
//     is_error results — NEVER re-execution — appended after any persisted
//     partial results (per-tool persistence is in tool_use order, so the
//     merged wire message stays in that order);
//   - a pending turn (call never completed) is simply re-issued via Continue;
//   - a conversation whose last message is a clean end_turn assistant text is
//     already complete and returns immediately (a max_tokens-truncated tail
//     is NOT complete — it re-issues via Continue);
//   - a successful resume resets the attempt counter: the cap bounds
//     CONSECUTIVE failed recoveries, not lifetime interruptions.
//
// Each Resume bumps the conversation's attempt counter; past DefaultResumeCap
// the conversation is marked failed and ErrResumeCapExceeded returned. opts
// are forwarded to drive exactly as in Run.
func Resume(ctx context.Context, conv *llm.Conversation, tools ToolSet, ev *Events, opts ...llm.SendOption) (*Result, error) {
	attempts, err := conv.IncrementResumeAttempts(ctx)
	if err != nil {
		return nil, err
	}
	if attempts > DefaultResumeCap {
		if mErr := conv.MarkFailed(ctx); mErr != nil {
			return nil, fmt.Errorf("%w (and marking failed also failed: %v)", ErrResumeCapExceeded, mErr)
		}
		return nil, ErrResumeCapExceeded
	}

	history, err := conv.History(ctx)
	if err != nil {
		return nil, err
	}
	if len(history) == 0 {
		return nil, errors.New("agentloop: nothing to resume (no persisted messages)")
	}

	// Fabricate synthetic results for orphaned tool_use blocks of the LAST
	// assistant tool_use message. This read (History above) plus the
	// AppendUser writes below are NOT concurrency-safe: two Resume calls
	// racing on the same conversation can each observe the same orphan
	// before either has persisted its synthetic result, fabricating it
	// twice (see TestConcurrentResume, which documents this as a known,
	// currently unfixed race — it is NOT an emergent "once per id"
	// property of persistence alone). That is acceptable today only
	// because Resume has no production caller in either rafiki or fundi;
	// fundi's live orphan-fabrication path is a separate implementation
	// (internal/fundi/orphans.go's RepairOrphans) with its own reachability
	// analysis. If Resume ever gains a caller that can run concurrently for
	// the same conversation, this needs external serialization before that
	// lands — do not assume this loop is safe without it.
	orphans, lastAssistantClean := analyzeOrphans(history)
	for _, o := range orphans {
		synthetic := []msg.Block{
			msg.ToolResult{
				ToolUseID: o.id,
				Content:   []msg.Block{msg.Text{Text: InterruptedToolResult(o.name, o.input)}},
				IsError:   true,
			},
		}
		if _, err := conv.AppendUser(ctx, synthetic); err != nil {
			return nil, fmt.Errorf("agentloop: persist synthetic result: %w", err)
		}
	}

	if len(orphans) == 0 && lastAssistantClean != nil {
		// Already complete: surface the final text without another call.
		resetAttempts(ctx, conv)
		return &Result{Text: *lastAssistantClean}, nil
	}
	result, err := drive(ctx, conv, tools, ev, opts...)
	if err == nil {
		resetAttempts(ctx, conv)
	}
	return result, err
}

// resetAttempts is best-effort: a failed reset must not fail a successful
// resume; it only means the counter stays conservative.
func resetAttempts(ctx context.Context, conv *llm.Conversation) {
	_ = conv.ResetResumeAttempts(ctx)
}

type orphan struct {
	id    string
	name  string
	input json.RawMessage
}

// Complete reports whether history ends in a finished turn: the last
// assistant message is the last row, calls no tool and stopped with end_turn.
// It reads the same way Resume decides a conversation is already complete.
func Complete(history []*convpkg.Node) bool {
	_, clean := analyzeOrphans(history)
	return clean != nil
}

// analyzeOrphans finds tool_use blocks of the last assistant message that
// have no tool_result row anywhere after it (in block order). When the last
// assistant message is a clean end-of-conversation text (no tool_use, final
// row, stop reason end_turn), its text is returned instead — a truncated or
// unknown stop reason is never treated as completion.
func analyzeOrphans(history []*convpkg.Node) ([]orphan, *string) {
	lastAssistant := -1
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].Msg.Role == msg.Assistant {
			lastAssistant = i
			break
		}
	}
	if lastAssistant == -1 {
		return nil, nil
	}

	resolved := map[string]bool{}
	for _, m := range history[lastAssistant+1:] {
		if m.Msg.Role != msg.User {
			continue
		}
		for _, id := range m.ToolUseIDs {
			resolved[id] = true
		}
	}

	var orphans []orphan
	hasToolUse := false
	var text string
	for _, block := range history[lastAssistant].Msg.Content {
		switch b := block.(type) {
		case msg.ToolUse:
			hasToolUse = true
			if !resolved[b.ID] {
				orphans = append(orphans, orphan{id: b.ID, name: b.Name, input: b.Input})
			}
		case msg.Text:
			if text == "" {
				text = b.Text
			}
		}
	}
	if !hasToolUse && lastAssistant == len(history)-1 &&
		history[lastAssistant].StopReason == "end_turn" {
		return nil, &text
	}
	return orphans, nil
}

// drive is the shared loop body: Continue with tools, execute any requested
// batch, persist results per tool in tool_use order, repeat until end_turn.
// opts are extra llm.SendOptions forwarded to every Continue call, after the
// tool source toolOpts registers (llm.WithToolsFunc, read at request assembly)
// so a caller-supplied option can override tools if it ever needs to.
//
// A turn that would otherwise run past its guardrail (the iteration cap, or
// ev.ShouldStop) never gets hard-killed: see wrapUp.
func drive(ctx context.Context, conv *llm.Conversation, tools ToolSet, ev *Events, opts ...llm.SendOption) (*Result, error) {
	limit := ev.maxIterations()
	var stats Stats
	baseCap := conv.OutputCap()
	bumped := int64(0) // per-iteration bump; 0 = use conversation default

	for iteration := 1; limit <= 0 || iteration <= limit; iteration++ {
		stats.Iterations = iteration
		start := time.Now()
		turnOpts := toolOpts(tools, opts)
		if bumped > 0 {
			// Append last so it overrides any turnOpts max_tokens (WithMaxTokens
			// is a SendOption, and later options win for same-field config).
			turnOpts = append(turnOpts, llm.WithMaxTokens(bumped))
		}
		var assistantRow store.Appended
		resp, err := continueWithRetry(ctx, conv, persistedInto(turnOpts, &assistantRow)...)
		ev.turn(iteration, resp, time.Since(start), err)
		if err != nil {
			return &Result{Stats: stats}, fmt.Errorf("agentloop: iteration %d: %w", iteration, err)
		}
		ev.assistantRow(resp, assistantRow)
		stats.InputTokens += msg.Val(resp.Usage.Input)
		stats.OutputTokens += msg.Val(resp.Usage.Output)

		switch resp.StopReason {
		case msg.StopEndTurn:
			// A steer buffered while THIS call was in flight has had no
			// tool-call boundary to land on yet — the tool_use/max_tokens
			// branches below both poll PendingUser, but a turn that ends
			// cleanly on its very first (or only remaining) iteration never
			// reaches either. Without this poll, such a steer sits unread
			// until runTurn's own post-loop cleanup requeues it as an
			// entirely separate, later-bracketed turn: from the outside,
			// steering a plain conversational reply looks like it does
			// nothing until the reply is completely finished. Draining here
			// closes that gap the same way the other two branches already do.
			if ev != nil && ev.PendingUser != nil {
				if extra := ev.PendingUser(); len(extra) > 0 {
					if _, err := appendUser(ctx, conv, ev, extra); err != nil {
						return &Result{Stats: stats}, fmt.Errorf("agentloop: appending steer content after end_turn: %w", err)
					}
					continue
				}
			}
			text, _ := firstText(resp.Content)
			ev.text(text)
			return &Result{Text: text, Stats: stats}, nil

		case msg.StopToolUse:
			bumped = 0 // model had room to produce a tool call — reset bump
			toolUses := extractToolUses(resp.Content)
			if len(toolUses) == 0 {
				return &Result{Stats: stats}, errors.New("agentloop: tool_use stop with no tool_use blocks")
			}
			resolveCalls(tools, toolUses)

			stop, reason := ev.shouldStop()
			if !stop && iteration == limit {
				stop, reason = true, fmt.Sprintf("maximum tool iterations (%d) reached", limit)
			}
			if stop {
				return wrapUp(ctx, conv, ev, toolOpts(tools, opts), toolUses, reason, iteration, &stats)
			}

			stats.ToolCalls += len(toolUses)
			if exclusiveBatch(ev, toolUses) {
				for _, tu := range toolUses {
					result := msg.ToolResult{
						ToolUseID: tu.id,
						Content:   []msg.Block{msg.Text{Text: "compact must be the only tool call in its response; nothing in this response was run. Call it again on its own."}},
						IsError:   true,
					}
					if _, err := appendUser(ctx, conv, ev, []msg.Block{result}); err != nil {
						return &Result{Stats: stats}, fmt.Errorf("agentloop: persist exclusive tool refusal: %w", err)
					}
				}
				continue
			}
			endTurn, err := executeBatch(ctx, conv, tools, ev, toolUses)
			if err != nil {
				return &Result{Stats: stats}, fmt.Errorf("agentloop: persist tool result: %w", err)
			}
			if endTurn {
				return &Result{Text: "", Stats: stats, EndedByTool: true}, nil
			}
			if ev != nil && ev.PendingUser != nil {
				if extra := ev.PendingUser(); len(extra) > 0 {
					if _, err := appendUser(ctx, conv, ev, extra); err != nil {
						return &Result{Stats: stats}, fmt.Errorf("agentloop: appending steer content: %w", err)
					}
				}
			}

		case msg.StopMaxTokens:
			// The model hit the output cap. Raise it for the next iteration so
			// the continuation isn't immediately truncated again, but never past
			// the model's own per-call limit: the upstream refuses a max_tokens
			// above it.
			bumped = nextOutputCap(baseCap, bumped, conv.OutputCeiling())
			// Tool calls from a truncated message have incomplete arguments and
			// do not run. Fail each one, then tell the model what happened in
			// the same user message, so the history never ends on the cut
			// assistant message.
			toolUses := extractToolUses(resp.Content)
			stats.ToolCalls += len(toolUses)
			if _, err := appendUser(ctx, conv, ev, truncatedTurnContent(resp.Content, toolUses)); err != nil {
				return &Result{Stats: stats}, fmt.Errorf("agentloop: persist truncated-response notice: %w", err)
			}
			if ev != nil && ev.PendingUser != nil {
				if extra := ev.PendingUser(); len(extra) > 0 {
					if _, err := appendUser(ctx, conv, ev, extra); err != nil {
						return &Result{Stats: stats}, fmt.Errorf("agentloop: appending steer content: %w", err)
					}
				}
			}

		default:
			return &Result{Stats: stats}, fmt.Errorf("agentloop: unexpected stop reason %q", resp.StopReasonWire())
		}
	}
	// Unreachable, for one of two reasons depending on limit's sign. When
	// limit > 0, iteration == limit always forces stop above, which returns
	// via wrapUp before the loop variable can advance past limit. When
	// limit <= 0 (unlimited — see Events.ShouldStop's doc), the for-condition
	// itself (`limit <= 0 || ...`) is always true regardless of iteration, so
	// the loop can only ever exit through one of the return statements above
	// it — falling off the bottom is impossible for a completely different
	// reason than the limit > 0 case. Kept as a defensive fallback because Go
	// requires a return after the for-loop.
	if limit <= 0 {
		return &Result{Stats: stats}, errors.New("agentloop: loop exited without a result despite unlimited iterations")
	}
	return &Result{Stats: stats}, fmt.Errorf("agentloop: exceeded maximum tool iterations (%d)", limit)
}

// toolOpts builds one model call's options. The definitions are read when each
// REQUEST of the send is built, not once when the call starts: a compaction
// inside Continue rebuilds the tool list, and the first real request after the
// summary call must carry the rebuilt one. The summary call itself is built
// before that rebuild, so it keeps the previous list.
func toolOpts(tools ToolSet, opts []llm.SendOption) []llm.SendOption {
	return append([]llm.SendOption{llm.WithToolsFunc(tools.Definitions)}, opts...)
}

// wrapUp ends a turn that hit its iteration cap or ShouldStop guardrail while
// the model still had pending tool_use blocks. Rather than executing those
// tools and looping again, or returning a bare Go error the model never sees,
// it tells the model why through the same tool_result channel it already
// reads every turn, then forces one final call with no tools offered — so the
// model is guaranteed to answer in text instead of requesting a tool the loop
// can't honor. The result is a normal, non-error Result with LimitReached set,
// carrying whatever the model said on its way out.
func wrapUp(ctx context.Context, conv *llm.Conversation, ev *Events, sendOpts []llm.SendOption, toolUses []toolUse, reason string, iteration int, stats *Stats) (*Result, error) {
	notice := fmt.Sprintf("Turn ended: %s. No further tool calls will run this turn — "+
		"summarize what you've done and what remains, then stop.", reason)
	results := make([]msg.Block, len(toolUses))
	for i, tu := range toolUses {
		results[i] = msg.ToolResult{
			ToolUseID: tu.id,
			Content:   []msg.Block{msg.Text{Text: notice}},
			IsError:   true,
		}
	}
	if _, err := conv.AppendUser(ctx, results); err != nil {
		return &Result{Stats: *stats}, fmt.Errorf("agentloop: persist wrap-up tool results: %w", err)
	}

	// llm.WithTools(nil) last always wins over sendOpts' own tool source
	// (options apply in order; a later option on the same field overrides an
	// earlier one, and WithTools clears the func WithToolsFunc registered) — no
	// tools reach the request, so the model cannot respond with another
	// tool_use regardless of what it was asked to do.
	finalOpts := append(append([]llm.SendOption{}, sendOpts...), llm.WithTools(nil))
	finalIteration := iteration + 1
	start := time.Now()
	var assistantRow store.Appended
	resp, err := conv.Continue(ctx, persistedInto(finalOpts, &assistantRow)...)
	ev.turn(finalIteration, resp, time.Since(start), err)
	if err != nil {
		return &Result{Stats: *stats}, fmt.Errorf("agentloop: wrap-up call: %w", err)
	}
	ev.assistantRow(resp, assistantRow)
	stats.Iterations = finalIteration
	stats.InputTokens += msg.Val(resp.Usage.Input)
	stats.OutputTokens += msg.Val(resp.Usage.Output)

	// Text may legitimately be absent (a sender that ignores the empty tools
	// list and answers with something else anyway) — that is still not an
	// error: the guardrail was honored, and an empty wrap-up text is better
	// than failing a turn whose budget was already respected.
	text, _ := firstText(resp.Content)
	ev.text(text)
	return &Result{Text: text, Stats: *stats, LimitReached: true, LimitReason: reason}, nil
}

type toolUse struct {
	id    string
	name  string
	input json.RawMessage
	// requested is the name the model wrote, kept for exclusivity: a refused
	// call may wear the name of the tool it asked for, and it is still not a
	// conflict.
	requested string
	// err is a resolution failure: the call never reaches a tool, and its
	// result is this error.
	err error
}

// exclusiveName is the name exclusivity is judged on: the name a call that
// resolves will run as, and the name the model wrote for a call that does not.
// A refused call is therefore never an exclusive conflict, exactly as it was
// when a refusal left the name as the wrapper.
func (u toolUse) exclusiveName() string {
	if u.err != nil && u.requested != "" {
		return u.requested
	}
	return u.name
}

// resolveCalls applies the ToolSet's CallResolver, when it has one, to every
// use of a batch, in the order the model wrote them. A refused resolution is
// recorded on the use rather than ending the turn: the other calls in the
// batch still run, and the model reads the reason as that call's error. A
// refusal still names the tool it asked for, so the live events and spans say
// what history says; err is what keeps that call from executing.
func resolveCalls(tools ToolSet, uses []toolUse) {
	resolver, ok := tools.(CallResolver)
	if !ok {
		return
	}
	for i := range uses {
		name, input, err := resolver.ResolveCall(uses[i].name, uses[i].input)
		if err != nil {
			uses[i].err = err
			if target, args, unwrapped := calltool.Unwrap(uses[i].name, uses[i].input); unwrapped {
				uses[i].name, uses[i].input = target, args
			}
			continue
		}
		uses[i].name, uses[i].input = name, input
	}
}

// Notices for a response cut off by the output token limit. They follow Claude
// Code's recovery wording: the cut tool calls did not run, the model should not
// produce the same content again, and it should split the work up.
const (
	truncatedToolResult = "This tool call was cut off by the output token limit before its arguments were complete, so it did not run."
	truncatedNotice     = "Your previous response was cut off because it exceeded the output token limit. Any tool call in it that had not finished did not run. Do not produce the same content again in one piece, even reworded: break the remaining work into smaller pieces (for a large file, write a first part and then append the rest in further calls). If you were cut off mid-thought, pick up where you left off."
	truncatedThinking   = "Your previous response hit the output token limit while you were still reasoning, before it produced any text or tool call, so there is nothing to resume. Continue from the conversation above: reason much more briefly and produce your answer or next tool call well within the output limit."
)

// truncatedTurnContent is the user message that answers a response cut off by
// the output token limit: an error result for each tool call it contained,
// then a notice telling the model what happened. A response that produced no
// text and no tool call was cut off while thinking, which gets its own notice.
func truncatedTurnContent(content []msg.Block, toolUses []toolUse) []msg.Block {
	blocks := make([]msg.Block, 0, len(toolUses)+1)
	for _, tu := range toolUses {
		blocks = append(blocks, msg.ToolResult{
			ToolUseID: tu.id,
			Content:   []msg.Block{msg.Text{Text: truncatedToolResult}},
			IsError:   true,
		})
	}
	notice := truncatedNotice
	if !hasVisibleText(content) && len(toolUses) == 0 {
		notice = truncatedThinking
	}
	text, err := inject.Render(inject.KindContext, notice)
	if err != nil {
		text = notice
	}
	return append(blocks, msg.Text{Text: text})
}

// nextOutputCap returns the output cap for the call after a truncated one:
// double the current cap (the conversation default the first time), clamped
// to ceiling when ceiling is known.
func nextOutputCap(base, current, ceiling int64) int64 {
	next := current * 2
	if current == 0 {
		next = base * 2
	}
	if ceiling > 0 && next > ceiling {
		next = ceiling
	}
	return next
}

func extractToolUses(content []msg.Block) []toolUse {
	var out []toolUse
	for _, block := range content {
		if tu, ok := block.(msg.ToolUse); ok {
			out = append(out, toolUse{id: tu.ID, name: tu.Name, input: tu.Input, requested: tu.Name})
		}
	}
	return out
}

// hasVisibleText reports whether content carries any non-blank text block.
func hasVisibleText(content []msg.Block) bool {
	for _, block := range content {
		if text, ok := block.(msg.Text); ok && strings.TrimSpace(text.Text) != "" {
			return true
		}
	}
	return false
}

func firstText(content []msg.Block) (string, bool) {
	for _, block := range content {
		if text, ok := block.(msg.Text); ok {
			return text.Text, true
		}
	}
	return "", false
}

func exclusiveBatch(ev *Events, uses []toolUse) bool {
	if ev == nil || len(uses) < 2 {
		return false
	}
	for _, use := range uses {
		if ev.ExclusiveTools[use.exclusiveName()] {
			return true
		}
	}
	return false
}

// executeBatch runs the requested tools (bounded concurrency) and persists one
// tool_result row per request IN REQUEST ORDER — order matters for
// prompt-cache stability of the next turn. Each row is inserted, then reported
// through OnUserRow, as soon as it and every earlier sibling has finished: a
// result never waits on a LATER tool, so a slow tail cannot hold back the
// results ahead of it. Failures are IsError results, not loop errors, so the
// model can distinguish a failed tool from missing data; the error returned
// is a failed insert, after which no later row is written.
//
// Tool calls with empty names are NEVER executed (no tool is registered with
// an empty name, and forwarding them to the API would cause a 400 rejection).
// Instead, an is_error result is fabricated so the model sees the error and can
// self-correct.
func executeBatch(ctx context.Context, conv userRowAppender, tools ToolSet, ev *Events, uses []toolUse) (bool, error) {
	results := make([]msg.ToolResult, len(uses))
	terminal := make([]bool, len(uses))
	toolTimes := make([]map[string]convpkg.ToolTime, len(uses))
	done := make([]chan struct{}, len(uses))
	for i := range done {
		done[i] = make(chan struct{})
	}
	var emitMu sync.Mutex // serializes host callbacks across goroutines
	bctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, gctx := errgroup.WithContext(bctx)
	g.SetLimit(maxConcurrentTools)
	// g.Go blocks at the concurrency limit, so tools launch from their own
	// goroutine and this one stays free to persist results as they complete.
	launched := make(chan struct{})
	go func() {
		defer close(launched)
		for i, use := range uses {
			g.Go(func() error {
				defer close(done[i])
				emitMu.Lock()
				ev.toolCall(use.name, use.input)
				start := time.Now()
				ev.toolStart(use.id, use.name, use.input)
				emitMu.Unlock()

				var result toolmeta.Result
				var err error
				switch {
				case use.err != nil:
					// A call the resolver refused never reaches a tool. Its
					// failure is the result, exactly as a tool's own error is.
					err = use.err
					result.Text = fmt.Sprintf("Error executing tool: %v", err)
				case use.name == "":
					result.Text = "tool call had an empty name — this was a model hallucination; re-issue the call with a valid tool name"
					err = errors.New("empty tool name")
				default:
					tctx := toolmeta.WithToolCallID(gctx, use.id)
					result, err = tools.Execute(tctx, use.name, use.input)
					if err != nil && result.Text == "" {
						result.Text = fmt.Sprintf("Error executing tool: %v", err)
					}
				}
				// Only the TEXT is size-capped: an image is already bounded by the
				// tool that produced it, and clipping an image is not meaningful.
				// Keep the original for delivery so scrubbing precedes clipping.
				delivery := result
				result.Text = toolmeta.ClipText(result.Text)
				terminal[i] = result.EndTurn

				emitMu.Lock()
				ev.toolResult(use.name, result, err)
				ev.toolEnd(use.id, use.name, result, err)
				end := time.Now()
				emitMu.Unlock()

				// The call's own window, taken where the live progress events
				// are emitted: each goroutine writes its own slot and close(done)
				// publishes it to the writer loop.
				toolTimes[i] = map[string]convpkg.ToolTime{use.id: {StartedAt: start, EndedAt: end}}
				results[i] = toolResultBlock(use.id, delivery, err != nil)
				return nil // a failed tool is a marked result, never a group error
			})
		}
	}()

	var endTurn bool
	var persistErr error
	for i := range uses {
		<-done[i]
		endTurn = endTurn || terminal[i]
		content, row, err := persistToolResult(ctx, conv, tools, results[i], !terminal[i], toolTimes[i])
		if err != nil {
			persistErr = err
			cancel()
			break
		}
		emitMu.Lock()
		ev.userRow(content, row, toolTimes[i])
		emitMu.Unlock()
	}
	<-launched
	_ = g.Wait() // tools never return a group error; this only joins them
	return endTurn, persistErr
}

type userRowAppender interface {
	AppendUser(context.Context, []msg.Block) (store.Appended, error)
	// AppendUserWithToolTimes is AppendUser with the execution times of the
	// tool calls the row answers, so the stored node carries them.
	AppendUserWithToolTimes(context.Context, []msg.Block, map[string]convpkg.ToolTime) (store.Appended, error)
}

// Reserve at the ordered write boundary: no later batch member can hold a
// claim when an earlier write fails. The observer gets the committed text.
func persistToolResult(ctx context.Context, conv userRowAppender, tools ToolSet, result msg.ToolResult, nonterminal bool, toolTimes map[string]convpkg.ToolTime) ([]msg.Block, store.Appended, error) {
	last := len(result.Content) - 1 // toolResultBlock always adds a final text block
	text := result.Content[last].(msg.Text)
	var finish func(bool)
	if source, ok := tools.(toolmeta.NoticePreparer); ok && nonterminal && !result.IsError {
		text.Text, finish = source.PrepareToolNotice(ctx, text.Text)
	}
	delivered := false
	if finish == nil {
		text.Text = toolmeta.ClipText(text.Text)
	} else {
		defer func() { finish(delivered) }()
	}
	result.Content[last] = text
	content := []msg.Block{result}
	var row store.Appended
	var err error
	if len(toolTimes) > 0 {
		row, err = conv.AppendUserWithToolTimes(ctx, content, toolTimes)
	} else {
		row, err = conv.AppendUser(ctx, content)
	}
	delivered = err == nil
	return content, row, err
}

// toolResultBlock builds the tool_result content block sent back to the model.
// Images come first, mirroring llm.UserContent's block order; the text block
// is always present (even when empty) so a text-free image-only result still
// has the shape every consumer expects. This is the only place a tool's images
// are turned into message content, so a change here is what the live request,
// the persisted message row, and the event log all inherit.
func toolResultBlock(id string, r toolmeta.Result, isErr bool) msg.ToolResult {
	content := make([]msg.Block, 0, len(r.Images)+1)
	for _, img := range r.Images {
		if len(img.Data) == 0 {
			continue
		}
		content = append(content, msg.Image{MediaType: img.MediaType, Data: img.Data})
	}
	content = append(content, msg.Text{Text: r.Text})
	return msg.ToolResult{ToolUseID: id, Content: content, IsError: isErr}
}
