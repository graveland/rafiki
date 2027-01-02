// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	convpkg "go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/convtree"
	"go.graveland.dev/rafiki/pkg/msg"
	msganthropic "go.graveland.dev/rafiki/pkg/msg/anthropic"
	"go.graveland.dev/rafiki/pkg/store"
)

// compact summarises history and makes the summary a new ROOT of the
// conversation's tree, keeping a verbatim tail hung under it. It returns
// ok=false when nothing was written — too few rows, a summary call that failed,
// a truncated summary, or no extractable summary — and the caller then
// continues on the unchanged history.
//
// Nothing is ever deleted or renumbered: the summary and the tail copies are
// appended under a fresh root and only the head moves. A failed attempt leaves
// no partial state; an End event is still emitted so observers stay balanced
// with the Start event (with zero tokens on failure).
func (conv *Conversation) compact(ctx context.Context, span trace.Span, history []*convpkg.Node, scfg sendConfig, trigger, instructions string) (_ bool, attemptErr error) {
	// The summary request carries the pre-compaction history, so it routes as
	// that history does; the request after it is built from the fresh root.
	conv.routeFor(history)
	p := *conv.cfg.compaction
	if conv.onCompact != nil {
		conv.onCompact(CompactionEvent{Phase: CompactionStart, Trigger: trigger})
	}
	pre, post, succeeded := 0, 0, false
	var stored msg.Message
	defer func() {
		if conv.onCompact != nil {
			conv.onCompact(CompactionEvent{Phase: CompactionEnd, Trigger: trigger, PreTokens: pre, PostTokens: post, Succeeded: succeeded, Summary: stored, Err: attemptErr, Aborted: ctx.Err() == context.Canceled})
		}
	}()

	// Build the summary request from the SAME message list a real turn would
	// send, then append the prompt to the trailing user message. Clone before
	// appending: the trailing row's Content shares its backing array with the
	// stored history.
	prompt := compactionPrompt
	if instructions != "" {
		prompt += "\n\nAdditional instructions for the summary:\n" + instructions
	}
	reqMsgs, err := mergeForRequest(history, newReplayContext(conv.ID, scfg.toolDefs()))
	if err != nil {
		return false, err
	}
	if len(reqMsgs) == 0 {
		// Every row was harness-injected history, which no request can carry.
		// There is nothing to summarise.
		return false, nil
	}
	last := &reqMsgs[len(reqMsgs)-1]
	if last.Role == msg.User {
		last.Content = append(slices.Clone(last.Content), msg.Text{Text: prompt})
	} else {
		reqMsgs = append(reqMsgs, msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: prompt}}})
	}

	// The summary call keeps the previous turn's tools, system prompt and
	// thinking config byte-identical so the cached prefix hits. Only the output
	// cap, source, tool choice and the streaming/batch hooks change.
	sc := scfg
	sc.streamHandler = streamSink{}
	sc.batchWait = nil
	sc.source = "compaction"
	sc.toolChoice = ""
	base := p.SummaryMaxTokens
	if m := conv.cfg.maxTokens; m > 0 && m < base {
		base = m
	}
	sc.maxTokens = base + conv.cfg.thinkingBudget

	// The summary request covers the same rows a real turn would send, so it
	// names the same head. It never carries a trim range: nothing was dropped.
	meta := conv.sendMeta(nextOrdinal(history), sc)
	meta.RequestHeadID = conv.requestHeadID(history)
	req := conv.assemble(reqMsgs, sc)
	resp, _, err := conv.sendAttempt(ctx, meta, req, streamSink{})
	if err != nil {
		return false, err
	}

	// A summary cut off by max_tokens is never stored: an unclosed <summary>
	// tag would otherwise be accepted downstream as a complete handover.
	if resp.StopReason == msg.StopMaxTokens {
		conv.client.logger.Warn("compaction summary truncated", "conversation", conv.ID, "trigger", trigger)
		return false, nil
	}

	// Text blocks only: the summary call may emit tool_use blocks despite the
	// prompt, and those carry no summary.
	var text string
	for _, b := range resp.Content {
		if tb, ok := b.(msg.Text); ok {
			text += tb.Text
		}
	}
	summary, ok := extractSummary(text)
	if !ok {
		conv.client.logger.Warn("compaction produced no summary", "conversation", conv.ID, "trigger", trigger)
		return false, nil
	}

	replaced := int(msg.Val(resp.Usage.Input) + msg.Val(resp.Usage.CacheRead) + msg.Val(resp.Usage.CacheWrite))
	start := cutTail(history, p.tailBudget())
	tail := history[start:]

	// The summary row records BOTH sizes: what it replaced (input_tokens) and
	// the working set it leaves behind (output_tokens). The second one is what a
	// fork continuing from this boundary needs — it is what the fork will
	// borrow — and the row is the only place a later history read can find it.
	//
	// The size is computed ONCE, here, before the append, from the bytes the
	// append will store (they are passed explicitly so the estimate is of the
	// stored content, not a re-encoding of it). The same value feeds the live
	// CompactionEnd event below, so a durable reader and a live observer cannot
	// disagree about it.
	summaryMsg := summaryMessage(summary)
	content, err := msganthropic.EncodeContent(summaryMsg)
	if err != nil {
		return false, err
	}
	content = convpkg.StorableJSON(content)
	postTokens := int64(estimateTokens(&convpkg.Node{Msg: summaryMsg, Content: content}) + estimateHistoryTokens(tail))

	// The summary and the boundary rows are built natively: they are content
	// this package writes, not a provider message it received.
	replacedTokens := int64(replaced)
	nodes := make([]convpkg.NewNode, 0, len(tail)+1)
	nodes = append(nodes, convpkg.NewNode{
		Msg:          summaryMsg,
		Content:      content,
		InputTokens:  &replacedTokens,
		OutputTokens: &postTokens,
		Origin:       convpkg.OriginFundi,
	})
	for _, t := range tail {
		// The stored bytes are carried verbatim: a tail copy is the same row,
		// re-hung under the summary, and re-encoding it could drift from what
		// the conversation already holds.
		nodes = append(nodes, convpkg.NewNode{
			Msg:        t.Msg,
			Content:    t.Content,
			StopReason: t.StopReason,
			Kind:       convpkg.KindCompactionTail,
			Origin:     t.Origin,
			ToolTimes:  t.ToolTimes,
		})
	}
	if _, err := conv.handle().Append(ctx, convpkg.Append{
		Root:            convtree.RootKindCompaction,
		DerivedFromHead: true,
		Nodes:           nodes,
	}); err != nil {
		return false, err
	}

	span.AddEvent("compaction", trace.WithAttributes(
		attribute.String("rafiki.compaction.trigger", trigger),
		attribute.Int("rafiki.compaction.replaced_tokens", replaced),
		attribute.Int("rafiki.compaction.tail_rows", len(tail)),
	))
	conv.usedTokens = 0
	// A successful compaction clears any proactive-retry suppression: the
	// working set is fresh and small, so a stale suppression threshold from an
	// earlier failure must not block the next legitimate compaction.
	conv.compactSuppressBelow = 0
	pre = replaced
	post = int(postTokens)
	succeeded = true
	stored = summaryMsg
	if conv.systemRefresh != nil {
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		prompt, err := conv.systemRefresh(rctx)
		if err == nil {
			err = rctx.Err()
		}
		if err != nil {
			conv.client.logger.Error("compaction could not refresh system prompt; keeping previous prompt",
				"conversation", conv.ID, "error", err)
		} else {
			conv.InstallSystemPrompt(prompt)
		}
	}
	return true, nil
}

// ErrCompactionDisabled is returned by Compact on a Conversation built without
// WithCompaction.
var ErrCompactionDisabled = errors.New("llm: compaction is not configured for this conversation")

// Compact summarises the working set now, whatever the thresholds say, with
// trigger "manual". It returns (false, nil) if there are fewer than four
// working rows, none can be sent, or the summary is truncated or absent.
// Send and store failures return an error. See [Conversation.CompactDetailed]
// for send options and attempt reporting.
func (conv *Conversation) Compact(ctx context.Context, instructions string, opts ...SendOption) (bool, error) {
	written, _, err := conv.CompactDetailed(ctx, instructions, opts...)
	return written, err
}

// CompactDetailed summarises the working set just like Compact. Pass the
// same send options a turn uses for the cached prefix (tools, system prompt,
// thinking). Non-empty instructions are appended to the summary prompt.
//
// written reports whether a summary was stored. False with a nil error means
// fewer than four working rows, no requestable rows, or a truncated or absent
// summary. Send and store failures return an error.
//
// attempted reports whether compaction entered the summary attempt (and
// hence emitted Start/End to any observer), even if the attempt failed or
// wrote nothing. A manual command does not arm proactive-retry suppression.
func (conv *Conversation) CompactDetailed(ctx context.Context, instructions string, opts ...SendOption) (written, attempted bool, err error) {
	if conv.cfg.compaction == nil {
		return false, false, ErrCompactionDisabled
	}
	scfg := sendConfig{maxTokens: conv.cfg.maxTokens}
	for _, opt := range opts {
		opt(&scfg)
	}
	ctx, span := conv.client.tracer.Start(conv.client.spanCtx(ctx), "llm.conversation.compact",
		trace.WithAttributes(
			attribute.String("rafiki.conversation", conv.ID),
			attribute.String("gen_ai.conversation.id", conv.ID),
		))
	defer span.End()

	history, err := conv.loadHistory(ctx)
	if err != nil {
		return false, false, fmt.Errorf("llm: %w", err)
	}
	if len(history) < minCompactableRows {
		return false, false, nil
	}
	written, err = conv.compact(ctx, span, history, scfg, "manual", instructions)
	return written, true, err
}

// Clear restarts the working set at a fresh boundary row: nothing is deleted or
// renumbered, only the head moves onto a new clear root. It is a no-op on a
// conversation with no working rows.
func (conv *Conversation) Clear(ctx context.Context) error {
	history, err := conv.loadHistory(ctx)
	if err != nil {
		return fmt.Errorf("llm: %w", err)
	}
	if len(history) == 0 {
		return nil
	}
	_, err = conv.appendClear(ctx, []convpkg.NewNode{clearUserNode(store.ClearBoundaryText)}, nil)
	return err
}

// ClearWithHandover appends a clear root and its verbatim hand-over in one
// commit, including when the working set is empty. finalize runs inside the
// commit, receives the actual boundary ID, and must be safe to replay. The
// caller's transactional phase CAS is what prevents duplicate delivery. The
// returned node is the committed hand-over, including its identity and timestamp.
func (conv *Conversation) ClearWithHandover(ctx context.Context, handover string, finalize func(context.Context, convpkg.TxExec, string) error) (*convpkg.Node, error) {
	res, err := conv.appendClear(ctx, []convpkg.NewNode{clearUserNode(store.ClearBoundaryText), clearUserNode(handover)}, finalize)
	if err != nil {
		return nil, err
	}
	return res.Nodes[1], nil
}

func clearUserNode(text string) convpkg.NewNode {
	return convpkg.NewNode{Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: text}}}, Origin: convpkg.OriginFundi}
}

func (conv *Conversation) appendClear(ctx context.Context, nodes []convpkg.NewNode, finalize func(context.Context, convpkg.TxExec, string) error) (convpkg.Result, error) {
	a := convpkg.Append{Root: convtree.RootKindClear, DerivedFromHead: true, Nodes: nodes}
	if finalize != nil {
		a.Finalize = func(ctx context.Context, x convpkg.TxExec, res convpkg.Result) error {
			return finalize(ctx, x, res.Nodes[0].ID)
		}
	}
	res, err := conv.handle().Append(ctx, a)
	if err != nil {
		return convpkg.Result{}, fmt.Errorf("llm: clear: %w", err)
	}
	conv.usedTokens = 0
	conv.compactSuppressBelow = 0
	return res, nil
}
