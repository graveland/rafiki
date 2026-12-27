// SPDX-License-Identifier: Apache-2.0

package eventconv

import (
	"cmp"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/conv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/harness"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
)

// EventsFromNodes converts a conversation's transcript nodes into durable-tier
// events, one per node, carrying the stored ordinal. The ordinal is the
// resumption cursor: it already exists as the (conversation_id, ordinal)
// append-idempotency key, so nothing new is invented here. Each event also
// carries the node's created_at as its ts, so a client can page by time; a node
// with no recorded created_at leaves ts unset rather than stamping the zero
// time.
//
// A node is already decoded, so content comes from BlocksFromMsg, which renders
// an opaque-by-type block a raw-row reader could not name.
func EventsFromNodes(childID string, nodes []*conv.Node) []*rafikiv1.Event {
	out := make([]*rafikiv1.Event, 0, len(nodes))
	for i, n := range nodes {
		if ev := EventFromNode(childID, n); ev != nil {
			if conv.IsClearBoundary(n) && i+1 < len(nodes) {
				if boundary := compactHandoverBoundary(nodes[i+1]); boundary != nil {
					ev.Payload = &rafikiv1.Event_CompactionBoundary{CompactionBoundary: boundary}
				}
			}
			out = append(out, ev)
		}
	}
	return out
}

// EventFromNode renders one node, or returns nil for a compaction tail.
func EventFromNode(childID string, n *conv.Node) *rafikiv1.Event {
	if n.Kind == conv.KindCompactionTail {
		return nil
	}
	ev := &rafikiv1.Event{
		ChildId: childID,
		Ordinal: proto.Int32(int32(n.Ordinal)),
	}
	if !n.CreatedAt.IsZero() {
		ev.Ts = timestamppb.New(n.CreatedAt)
	}
	if n.Kind == conv.KindCompactionSummary {
		cb := &rafikiv1.CompactionBoundary{Summary: CompactionSummaryText(n.Origin, n.Msg)}
		if n.InputTokens != nil {
			pre := int32(*n.InputTokens)
			cb.PreTokens = &pre
		}
		// output_tokens on a summary row is the size of the working set the
		// compaction left behind, the same number the live CompactionEnd
		// event reports. A continuation from this boundary borrows it. It is absent on a conversation compacted before it was
		// stored, and post_tokens is optional so absent stays distinguishable
		// from a zero.
		if n.OutputTokens != nil {
			post := int32(*n.OutputTokens)
			cb.PostTokens = &post
		}
		ev.Payload = &rafikiv1.Event_CompactionBoundary{CompactionBoundary: cb}
		return ev
	}
	if conv.IsClearBoundary(n) {
		// A fundi /clear's synthetic boundary row renders as the same
		// divider the live stream published; a claude clear row is a real
		// message and falls through.
		ev.Payload = &rafikiv1.Event_CompactionBoundary{CompactionBoundary: &rafikiv1.CompactionBoundary{Trigger: "clear"}}
		return ev
	}
	blocks := BlocksFromMsg(n.Msg)
	switch n.Msg.Role {
	case msg.Assistant:
		ev.Payload = &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{
				Content:       blocks,
				StopReason:    StopReasonFromString(n.StopReason),
				RawStopReason: n.StopReason,
			},
		}
	case msg.System:
		ev.Payload = &rafikiv1.Event_SystemMessage{
			SystemMessage: &rafikiv1.SystemMessage{Content: blocks},
		}
	default:
		ev.Payload = &rafikiv1.Event_UserMessage{
			UserMessage: UserMessageFrom(n.Origin, n.Msg, n.ToolTimes),
		}
	}
	return ev
}

func compactHandoverBoundary(n *conv.Node) *rafikiv1.CompactionBoundary {
	if n == nil || n.Msg.Role != msg.User || len(n.Msg.Content) == 0 {
		return nil
	}
	last := len(n.Msg.Content) - 1
	for _, block := range n.Msg.Content[:last] {
		if text, ok := block.(msg.Text); ok {
			if kind, _, _ := inject.Classify(text.Text); kind == inject.KindHandover {
				return nil
			}
		}
	}
	text, ok := n.Msg.Content[last].(msg.Text)
	if !ok {
		return nil
	}
	kind, body, ok := inject.Classify(text.Text)
	if !ok || kind != inject.KindHandover {
		return nil
	}
	header, handover, ok := strings.Cut(body, "\n\n")
	if !ok || handover == "" {
		return nil
	}
	parts := strings.Split(header, " ")
	if len(parts) != 4 || parts[0] != "compaction" || parts[1] == "" || parts[2] != "from" {
		return nil
	}
	switch parts[3] {
	case "text", "memory", "file":
	default:
		return nil
	}
	return &rafikiv1.CompactionBoundary{Trigger: "compact", OperationId: parts[1], HandoverBytes: proto.Int32(int32(len(handover))), HandoverSource: parts[3]}
}

// CompactionSummaryText is the summary a compaction_summary message carries, as
// a CompactionBoundary's summary: the message's text blocks joined by blank
// lines, without the blocks its harness injected around the summary (Claude
// Code's reminders). A block the harness marks as the summary itself is kept,
// wrapper removed. fundi's live publication calls it on the message it stores,
// so the live and the history boundary carry the same text.
func CompactionSummaryText(origin conv.Origin, m msg.Message) string {
	h := harness.For(origin)
	marked := h.Mark(m)
	var parts []string
	for _, b := range marked.Content {
		t, ok := b.(msg.Text)
		if !ok {
			continue
		}
		if t.Injected && t.InjectedKind != string(inject.KindCompactionSummary) {
			continue
		}
		if s := h.Unwrap(t); s != "" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, "\n\n")
}

// UserMessageFrom builds the wire message for one user-role row: the user's own
// blocks in content, the harness-injected ones in injected, wrapper removed and
// kind recorded. toolTimes, when non-nil, are the tool-call times of the node
// the message came from; a tool_result block whose tool_use id has times
// carries them.
//
// It is the ONE split. A live turn (the fundi emitter) and a history read
// (EventsFromNodes) both call it, because they used to disagree: the live path
// published a daemon-injected nudge as ordinary user text and the same row
// replayed from history as injected, so the cockpit's transcript changed
// underneath the reader.
//
// The harness that wrote the message is the only code that knows which of its
// blocks the user did not type. Marking returns a copy (a node's Msg is shared
// by the cache), and BlocksFromMsg keeps each block's index in the stored
// message, so the split is recoverable without renumbering or compacting
// anything.
//
// A message the user sent mid-turn, which Claude Code relayed inside a tool
// result, is split out carrying the tool result's index. Operator text stays
// in content; a rafiki agent-message envelope goes in injected. This is a
// display heuristic, not authenticated attribution: capture cannot distinguish
// a reminder appended by Claude Code from identical text in tool output.
func UserMessageFrom(origin conv.Origin, m msg.Message, toolTimes map[string]conv.ToolTime) *rafikiv1.UserMessage {
	h := harness.For(origin)
	m, relays := h.SplitRelays(m)
	marked := h.Mark(m)
	var content, injected []*rafikiv1.ContentBlock
	for _, cb := range blocksFromMsg(marked, toolTimes) {
		t, isText := marked.Content[int(cb.Index)].(msg.Text)
		if isText && t.Injected {
			// A clock line sits outside the envelope in the stored text; it
			// becomes its own injected block with the stored block's index, so
			// the transcript keeps the stored stamp verbatim without
			// recomputing it and a client can put the two back in order.
			if clock, rest, ok := inject.SplitClock(t.Text); ok {
				if _, _, ok := inject.Classify(rest); ok {
					injected = append(injected, &rafikiv1.ContentBlock{
						Index:        cb.Index,
						InjectedKind: string(inject.KindClock),
						Block: &rafikiv1.ContentBlock_Text{
							Text: &rafikiv1.TextBlock{Text: clock},
						},
					})
					cb.GetText().Text = h.Unwrap(msg.Text{Text: rest, Injected: t.Injected, InjectedKind: t.InjectedKind})
					cb.InjectedKind = t.InjectedKind
					injected = append(injected, cb)
					continue
				}
			}
			cb.GetText().Text = h.Unwrap(t)
			cb.InjectedKind = t.InjectedKind
			injected = append(injected, cb)
			continue
		}
		content = append(content, cb)
	}
	for _, r := range relays {
		cb := &rafikiv1.ContentBlock{
			Index: int32(r.Index),
			Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: r.Text}},
		}
		if kind, body, ok := inject.Classify(r.Text); ok && kind == inject.KindMessage {
			cb.GetText().Text = body
			cb.InjectedKind = string(kind)
			injected = append(injected, cb)
			continue
		}
		at := len(content)
		for i, c := range content {
			if c.Index == cb.Index {
				at = i + 1
				break
			}
		}
		content = slices.Insert(content, at, cb)
	}
	if len(relays) > 0 {
		// The nested relays are added after the top-level blocks. Restore
		// stored block order in the injected projection as well as content.
		slices.SortStableFunc(injected, func(a, b *rafikiv1.ContentBlock) int { return cmp.Compare(a.Index, b.Index) })
	}
	return &rafikiv1.UserMessage{Content: content, Injected: injected}
}
