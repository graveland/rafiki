package eventconv_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/slashcmd"

	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// node is one transcript node carrying a single text block.
func node(ordinal int, role msg.Role, text string) *conv.Node {
	return &conv.Node{
		Ref: conv.Ref{Ordinal: ordinal},
		Msg: msg.Message{Role: role, Content: []msg.Block{msg.Text{Text: text}}},
	}
}

// textNode is one user node carrying several text blocks, written by origin.
func textNode(ordinal int, origin conv.Origin, texts ...string) *conv.Node {
	blocks := make([]msg.Block, 0, len(texts))
	for _, text := range texts {
		blocks = append(blocks, msg.Text{Text: text})
	}
	return &conv.Node{
		Ref:    conv.Ref{Ordinal: ordinal},
		Msg:    msg.Message{Role: msg.User, Content: blocks},
		Origin: origin,
	}
}

func TestEventsFromNodesCarriesOrdinal(t *testing.T) {
	c := assert.NewAborting(t)
	nodes := []*conv.Node{
		node(0, msg.User, "hello"),
		{Ref: conv.Ref{Ordinal: 1}, Msg: msg.Message{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "hi"}}}, StopReason: "end_turn"},
	}

	evs := eventconv.EventsFromNodes("c_test", nodes)

	c.Len(evs, 2, "got %d events, want 2", len(evs))
	c.Eq(0, evs[0].GetOrdinal(), "event 0 ordinal")
	c.Eq(1, evs[1].GetOrdinal(), "event 1 ordinal")
	c.Eq("c_test", evs[0].ChildId, "child id")
	c.NotNil(evs[0].GetUserMessage(), "event 0 is not a user message")
	c.NotNil(evs[1].GetAssistantMessage(), "event 1 is not an assistant message")
	c.Eq(rafikiv1.StopReason_STOP_REASON_END_TURN, evs[1].GetAssistantMessage().StopReason, "stop reason")
	c.Eq("end_turn", evs[1].GetAssistantMessage().RawStopReason, "raw stop reason")
}

// A stored system row is a message the harness injected, not something the user
// typed, so it gets its own event rather than a user turn's. A user row still
// lands on UserMessage.
func TestEventsFromNodesRendersSystemRole(t *testing.T) {
	c := assert.NewAborting(t)
	nodes := []*conv.Node{
		node(0, msg.System, "Environment update: /tmp is now writable"),
		node(1, msg.User, "carry on"),
	}

	evs := eventconv.EventsFromNodes("c_test", nodes)

	c.Len(evs, 2, "got %d events, want 2", len(evs))
	sys := evs[0].GetSystemMessage()
	c.NotNil(sys, "event 0 is %T, want Event_SystemMessage", evs[0].Payload)
	c.Nil(evs[0].GetUserMessage(), "event 0 must not be a user message")
	c.Eq(0, evs[0].GetOrdinal(), "event 0 ordinal")
	c.Len(sys.GetContent(), 1, "system content blocks")
	c.Eq("Environment update: /tmp is now writable", sys.GetContent()[0].GetText().GetText(), "system text")
	user := evs[1].GetUserMessage()
	c.NotNil(user, "event 1 is %T, want Event_UserMessage", evs[1].Payload)
	c.Nil(evs[1].GetSystemMessage(), "event 1 must not be a system message")
	c.Eq(1, evs[1].GetOrdinal(), "event 1 ordinal")
}

// Each event carries its node's created_at as ts. A node with no recorded
// created_at leaves ts unset rather than stamping the zero time, which would
// read as "year 1" and sort before every real event.
func TestEventsFromNodesCarriesTimestamp(t *testing.T) {
	c := assert.NewAborting(t)
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	t1 := t0.Add(90 * time.Second)
	first := node(0, msg.User, "first")
	first.CreatedAt = t0
	second := node(1, msg.Assistant, "second")
	second.CreatedAt = t1
	nodes := []*conv.Node{first, second, node(2, msg.User, "undated")}

	evs := eventconv.EventsFromNodes("c_test", nodes)

	c.Len(evs, 3, "got %d events, want 3", len(evs))
	c.NotNil(evs[0].GetTs(), "event 0 ts is nil")
	c.NotNil(evs[1].GetTs(), "event 1 ts is nil")
	c.Eq(t0, evs[0].GetTs().AsTime().UTC(), "event 0 ts")
	c.Eq(t1, evs[1].GetTs().AsTime().UTC(), "event 1 ts")
	c.Nil(evs[2].GetTs(), "event 2 has a zero CreatedAt, want ts nil")
}

func TestStopReasonNormalizes(t *testing.T) {
	cases := map[string]rafikiv1.StopReason{
		"end_turn":   rafikiv1.StopReason_STOP_REASON_END_TURN,
		"max_tokens": rafikiv1.StopReason_STOP_REASON_MAX_TOKENS,
		"tool_use":   rafikiv1.StopReason_STOP_REASON_TOOL_USE,
		"stop":       rafikiv1.StopReason_STOP_REASON_END_TURN,
		"length":     rafikiv1.StopReason_STOP_REASON_MAX_TOKENS,
		"tool_calls": rafikiv1.StopReason_STOP_REASON_TOOL_USE,
		"":           rafikiv1.StopReason_STOP_REASON_UNSPECIFIED,
		"who_knows":  rafikiv1.StopReason_STOP_REASON_UNSPECIFIED,
	}
	for in, want := range cases {
		got := eventconv.StopReasonFromString(in)
		assert.NewCollecting(t).Eq(want, got, "StopReasonFromString(%q) = %v, want", in, got)
	}
}

func ptr[T any](v T) *T { return &v }

// A kind='compaction_summary' node maps to a CompactionBoundary event, not to
// the ordinary UserMessage branch its role would otherwise land in. A boundary
// with no recorded output size leaves post_tokens unset — a conversation
// compacted before that size was stored — which is what makes the renderer pick
// the one-sided format.
func TestEventsFromNodesMapsCompactionSummaryNode(t *testing.T) {
	c := assert.NewAborting(t)
	boundary := node(1, msg.User, "summary")
	boundary.Kind = conv.KindCompactionSummary
	boundary.InputTokens = ptr(int64(182000))
	nodes := []*conv.Node{node(0, msg.User, "old context"), boundary}

	evs := eventconv.EventsFromNodes("c_test", nodes)

	c.Len(evs, 2, "got %d events, want 2", len(evs))
	c.NotNil(evs[0].GetUserMessage(), "event 0 is %T, want an ordinary user message", evs[0].Payload)
	ev := evs[1]
	c.Eq(1, ev.GetOrdinal(), "event 1 ordinal")
	cb := ev.GetCompactionBoundary()
	c.NotNil(cb, "event 1 is %T, want Event_CompactionBoundary", ev.Payload)
	if cb.GetPreTokens() != 182000 || cb.PreTokens == nil {
		t.Fatalf("pre_tokens = %v, want 182000", cb.PreTokens)
	}
	c.Nil(cb.PostTokens, "post_tokens")
	c.Eq("", cb.Trigger, "trigger")
}

// The boundary carries the summary text. A Claude Code summary row drops the
// reminders Claude Code wrote ahead of the summary in the same message; a fundi
// row's whole text is the summary.
func TestEventsFromNodesCompactionBoundaryCarriesTheSummary(t *testing.T) {
	c := assert.NewAborting(t)
	claudeText := "This session is being continued from a previous conversation that ran out of context. Summary: x"
	claude := &conv.Node{
		Ref:    conv.Ref{Ordinal: 5, Kind: conv.KindCompactionSummary},
		Origin: conv.OriginClaudeCode,
		Msg: msg.Message{Role: msg.User, Content: []msg.Block{
			msg.Text{Text: "<system-reminder>\nctx\n</system-reminder>"},
			msg.Text{Text: claudeText},
		}},
	}
	fundi := node(6, msg.User, "This session is being continued from an earlier conversation.\n\nthe summary")
	fundi.Kind = conv.KindCompactionSummary
	fundi.Origin = conv.OriginFundi

	evs := eventconv.EventsFromNodes("c_test", []*conv.Node{claude, fundi})

	c.Require().Len(evs, 2, "two boundaries")
	c.Eq(claudeText, evs[0].GetCompactionBoundary().GetSummary(), "claude summary without its reminders")
	c.Eq("This session is being continued from an earlier conversation.\n\nthe summary",
		evs[1].GetCompactionBoundary().GetSummary(), "fundi summary")
}

// A summary node with no recorded input_tokens still becomes a boundary, with
// pre_tokens unset rather than a zero that would read as "compaction dropped
// everything".
func TestEventsFromNodesCompactionSummaryWithoutTokens(t *testing.T) {
	boundary := node(4, msg.User, "summary")
	boundary.Kind = conv.KindCompactionSummary

	ev := eventconv.EventsFromNodes("c_test", []*conv.Node{boundary})[0]

	cb := ev.GetCompactionBoundary()
	assert.NewAborting(t).NotNil(cb, "event is %T, want Event_CompactionBoundary", ev.Payload)
	if cb.PreTokens != nil || cb.PostTokens != nil {
		t.Fatalf("pre_tokens=%v post_tokens=%v, want both unset", cb.PreTokens, cb.PostTokens)
	}
}

// A summary node that records the working set it left behind carries it as
// post_tokens: that number is what a continuation from the boundary will
// borrow, and it is the only durable source for it (nothing text-bearing
// follows a /compact boundary).
func TestEventsFromNodesCompactionSummaryCarriesPostTokens(t *testing.T) {
	c := assert.NewAborting(t)
	boundary := node(3, msg.User, "summary")
	boundary.Kind = conv.KindCompactionSummary
	boundary.InputTokens = ptr(int64(182000))
	boundary.OutputTokens = ptr(int64(12000))

	ev := eventconv.EventsFromNodes("c_test", []*conv.Node{boundary})[0]

	cb := ev.GetCompactionBoundary()
	c.NotNil(cb, "event is %T, want Event_CompactionBoundary", ev.Payload)
	c.Require().NotNil(cb.PostTokens, "post_tokens")
	c.Eq(int32(12000), cb.GetPostTokens(), "post_tokens")
	c.Require().NotNil(cb.PreTokens, "pre_tokens")
	c.Eq(int32(182000), cb.GetPreTokens(), "pre_tokens")
}

// kind='compaction_tail' nodes are copies of nodes that already sit before the
// compaction horizon, so the full-history reader must drop them entirely — no
// event, no ordinal — leaving the summary's boundary and the pre-horizon
// messages behind. conv.Store.Page already drops them; this pins the renderer's
// own rule so a caller handing it a raw walk cannot leak the copies.
func TestCompactionEventsFromNodesSkipsTail(t *testing.T) {
	c := assert.NewAborting(t)
	summary := node(2, msg.User, "summary")
	summary.Kind = conv.KindCompactionSummary
	summary.InputTokens = ptr(int64(900))
	tailOne := node(3, msg.User, "hello")
	tailOne.Kind = conv.KindCompactionTail
	tailTwo := node(4, msg.Assistant, "hi")
	tailTwo.Kind = conv.KindCompactionTail
	nodes := []*conv.Node{
		node(0, msg.User, "hello"),
		{Ref: conv.Ref{Ordinal: 1}, Msg: msg.Message{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "hi"}}}, StopReason: "end_turn"},
		summary,
		tailOne,
		tailTwo,
	}

	evs := eventconv.EventsFromNodes("c_test", nodes)

	c.Len(evs, 3, "got %d events, want 3", len(evs))
	c.Eq(0, evs[0].GetOrdinal(), "event 0 ordinal")
	c.Eq(1, evs[1].GetOrdinal(), "event 1 ordinal")
	c.Eq(2, evs[2].GetOrdinal(), "event 2 ordinal")
	c.NotNil(evs[0].GetUserMessage(), "event 0 is %T, want an ordinary user message", evs[0].Payload)
	c.NotNil(evs[1].GetAssistantMessage(), "event 1 is %T, want an ordinary assistant message", evs[1].Payload)
	cb := evs[2].GetCompactionBoundary()
	c.NotNil(cb, "event 2 is %T, want Event_CompactionBoundary", evs[2].Payload)
	if cb.PreTokens == nil || cb.GetPreTokens() != 900 {
		t.Fatalf("pre_tokens = %v, want 900", cb.PreTokens)
	}
}

func TestEventsFromNodesRendersFundiClearAsBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	clearBoundary := node(1, msg.User, store.ClearBoundaryText)
	clearBoundary.Kind = conv.KindClear
	// A claude clear row is the real first message of the new head.
	claudeClear := node(2, msg.User, "real head")
	claudeClear.Kind = conv.KindClear
	nodes := []*conv.Node{node(0, msg.User, "before"), clearBoundary, claudeClear}

	evs := eventconv.EventsFromNodes("c_test", nodes)

	c.Require().Len(evs, 3, "events")
	c.NotNil(evs[0].GetUserMessage(), "ordinary row")
	c.Eq("clear", evs[1].GetCompactionBoundary().GetTrigger(), "synthetic clear row renders as a divider")
	c.NotNil(evs[2].GetUserMessage(), "a claude clear row stays a message")
}

// A claude-code user row carries the harness's reminders in the same block
// list as the user's own text. The split keeps every block's index in the
// stored message, so the original interleaving stays recoverable, and the
// injected half has its wrapper removed.
func TestInjectedSplitForClaudeCodeNode(t *testing.T) {
	c := assert.NewAborting(t)
	const (
		r1       = "<system-reminder>\nreminder one\n</system-reminder>"
		userText = "the user's own words"
		r2       = "<system-reminder>\nreminder two\n</system-reminder>"
	)

	n := textNode(0, conv.OriginClaudeCode, r1, userText, r2)

	evs := eventconv.EventsFromNodes("c_test", []*conv.Node{n})

	c.Len(evs, 1, "got %d events, want 1", len(evs))
	um := evs[0].GetUserMessage()
	c.NotNil(um, "event 0 is %T, want Event_UserMessage", evs[0].Payload)

	content := um.GetContent()
	c.Len(content, 1, "content blocks")
	c.Eq(int32(1), content[0].GetIndex(), "the user's text keeps index 1")
	c.Eq(userText, content[0].GetText().GetText(), "content text")

	injected := um.GetInjected()
	c.Len(injected, 2, "injected blocks")
	c.Eq(int32(0), injected[0].GetIndex(), "first reminder keeps index 0")
	c.Eq("reminder one", injected[0].GetText().GetText(), "first reminder body, wrapper removed")
	c.Eq(int32(2), injected[1].GetIndex(), "second reminder keeps index 2")
	c.Eq("reminder two", injected[1].GetText().GetText(), "second reminder body, wrapper removed")
}

// A fundi node is split too — of rafiki's own envelope, which is the one
// wrapper the daemon wrote rather than the harness. Its kind travels with the
// block, which is what lets a client decorate a job exit differently from a
// restart.
func TestInjectedSplitForFundiNodeCarriesTheKind(t *testing.T) {
	c := assert.NewAborting(t)
	const (
		envelope = `<rafiki-event source="daemon-restart">` + "\n" +
			"the daemon restarted" + "\n" + "</rafiki-event>"
		userText = "the user's own words"
	)

	n := textNode(0, conv.OriginFundi, envelope, userText)

	evs := eventconv.EventsFromNodes("c_test", []*conv.Node{n})
	c.Len(evs, 1, "got %d events, want 1", len(evs))
	um := evs[0].GetUserMessage()
	c.NotNil(um, "event 0 is %T, want Event_UserMessage", evs[0].Payload)

	content := um.GetContent()
	c.Len(content, 1, "content blocks")
	c.Eq(userText, content[0].GetText().GetText(), "the user's text is content")
	c.Eq("", content[0].GetInjectedKind(), "user content names no kind")

	injected := um.GetInjected()
	c.Len(injected, 1, "injected blocks")
	c.Eq("the daemon restarted", injected[0].GetText().GetText(), "the body, wrapper removed")
	c.Eq("daemon-restart", injected[0].GetInjectedKind(), "the kind rides the block")
}

// A fundi node does not know Claude Code's reminder: only rafiki's own envelope
// is recognised there.
func TestInjectedNotSplitForFundiNode(t *testing.T) {
	c := assert.NewAborting(t)
	const (
		r1       = "<system-reminder>\nreminder one\n</system-reminder>"
		userText = "the user's own words"
		r2       = "<system-reminder>\nreminder two\n</system-reminder>"
	)

	n := textNode(0, conv.OriginFundi, r1, userText, r2)

	evs := eventconv.EventsFromNodes("c_test", []*conv.Node{n})

	c.Len(evs, 1, "got %d events, want 1", len(evs))
	um := evs[0].GetUserMessage()
	c.NotNil(um, "event 0 is %T, want Event_UserMessage", evs[0].Payload)

	content := um.GetContent()
	c.Len(content, 3, "content blocks")
	for i, want := range []string{r1, userText, r2} {
		c.Eq(int32(i), content[i].GetIndex(), "block %d index", i)
		c.Eq(want, content[i].GetText().GetText(), "block %d text is unchanged", i)
	}
	c.Len(um.GetInjected(), 0, "a fundi node splits nothing out")
}

// The recorded capture is the real reminder shape: four reminders around the
// user's one line of text, each shown without its wrapper.
func TestInjectedSplitUsesFixture(t *testing.T) {
	c := assert.NewAborting(t)

	raw, err := os.ReadFile(filepath.Join("..", "capture", "testdata", "interim-capture-rows.json"))
	c.NoError(err, "read the capture fixture")

	var doc struct {
		Messages []struct {
			Ordinal int             `json:"ordinal"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	c.NoError(json.Unmarshal(raw, &doc), "decode the capture fixture")

	var in *conv.Node
	for _, m := range doc.Messages {
		if m.Ordinal != 0 {
			continue
		}
		c.Eq("user", m.Role, "message ordinal 0 is a user message")
		var blocks []struct {
			Text string `json:"text"`
			Type string `json:"type"`
		}
		c.NoError(json.Unmarshal(m.Content, &blocks), "decode ordinal 0's content")
		texts := make([]string, 0, len(blocks))
		for _, b := range blocks {
			c.Eq("text", b.Type, "ordinal 0 is all text blocks")
			texts = append(texts, b.Text)
		}
		in = textNode(0, conv.OriginClaudeCode, texts...)
	}
	c.NotNil(in, "the capture fixture has message ordinal 0")

	evs := eventconv.EventsFromNodes("c_test", []*conv.Node{in})

	c.Len(evs, 1, "got %d events, want 1", len(evs))
	um := evs[0].GetUserMessage()
	c.NotNil(um, "event 0 is %T, want Event_UserMessage", evs[0].Payload)
	c.Len(um.GetInjected(), 4, "the fixture's four reminders are injected")
	c.Len(um.GetContent(), 1, "the user's one line is the content")

	for _, cb := range um.GetInjected() {
		text := cb.GetText().GetText()
		c.False(strings.HasPrefix(text, "<system-reminder>"), "injected text %q still carries its wrapper", text)
	}
	c.Eq("Reply with exactly one word: ready", um.GetContent()[0].GetText().GetText(), "the user's own text")
}

// relayRecorded is the exact text Claude Code 2.1.290 appended to a tool result
// when the user sent a message mid-turn (testdata/claude-capture-delivery,
// 000002-request.http).
const relayRecorded = "(Bash completed with no output)\n\n<system-reminder>\nThe user sent a new message while you were working:\nReply with exactly one word: also\n\nThis is how Claude Code surfaces messages the user sends mid-turn — within the running turn, often alongside the next tool result, rather than as a separate conversation turn. Address the message above as you continue this turn.\n</system-reminder>"

// relayOnly is the same relay with no tool output before it.
const relayOnly = "<system-reminder>\nThe user sent a new message while you were working:\nReply with exactly one word: also\n\nThis is how Claude Code surfaces messages the user sends mid-turn — within the running turn, often alongside the next tool result, rather than as a separate conversation turn. Address the message above as you continue this turn.\n</system-reminder>"

// A mid-turn message Claude Code relayed inside a tool result is the user's own
// text, not tool output: it is drawn beside the truncated tool result, carrying
// that block's index, and is not in the injected half.
func TestUserMessageFromSplitsARelayedMidTurnMessage(t *testing.T) {
	c := assert.NewAborting(t)

	in := msg.Message{Role: msg.User, Content: []msg.Block{
		msg.ToolResult{ToolUseID: "toolu_1", Content: []msg.Block{msg.Text{Text: relayRecorded}}},
	}}

	um := eventconv.UserMessageFrom(conv.OriginClaudeCode, in, nil)

	content := um.GetContent()
	c.Require().Len(content, 2, "the tool result and the user's message")
	c.Eq(int32(0), content[0].GetIndex(), "the tool result keeps index 0")
	c.Eq("(Bash completed with no output)", content[0].GetToolResult().GetContent()[0].GetText().GetText(), "the tool output is what is left")
	c.Eq(int32(0), content[1].GetIndex(), "the user's message carries the tool result's index")
	c.Eq("Reply with exactly one word: also", content[1].GetText().GetText(), "the user's own words")
	c.Eq("", content[1].GetInjectedKind(), "the user's own message names no kind")
	c.Len(um.GetInjected(), 0, "nothing is injected")

	// The relayed text sits immediately after the block it was found in, so a
	// block that follows that tool result stays after the user's message.
	um = eventconv.UserMessageFrom(conv.OriginClaudeCode, msg.Message{Role: msg.User, Content: []msg.Block{
		msg.ToolResult{ToolUseID: "toolu_1", Content: []msg.Block{msg.Text{Text: relayRecorded}}},
		msg.Text{Text: "the user's next line"},
	}}, nil)
	content = um.GetContent()
	c.Require().Len(content, 3, "tool result, the relayed message, the user's next line")
	c.Eq(int32(0), content[0].GetIndex(), "the tool result keeps index 0")
	c.Eq("(Bash completed with no output)", content[0].GetToolResult().GetContent()[0].GetText().GetText(), "the tool output is what is left")
	c.Eq("Reply with exactly one word: also", content[1].GetText().GetText(), "the relayed message follows its block")
	c.Eq("the user's next line", content[2].GetText().GetText(), "the following block stays after it")
	c.Eq(int32(1), content[2].GetIndex(), "the following block keeps its index")
}

// A Claude Code compaction summary stored as an ordinary user row is not the
// user's speech: it rides the injected half with its own kind, so a client draws
// it collapsed rather than as a user message.
func TestUserMessageFromPutsAClaudeCompactionSummaryInInjected(t *testing.T) {
	c := assert.NewAborting(t)
	summary := "This session is being continued from a previous conversation that ran out of context. Summary: x"

	um := eventconv.UserMessageFrom(conv.OriginClaudeCode, msg.Message{Role: msg.User, Content: []msg.Block{
		msg.Text{Text: "<system-reminder>\nctx\n</system-reminder>"},
		msg.Text{Text: summary},
	}}, nil)

	c.Len(um.GetContent(), 0, "nothing is the user's own text")
	c.Require().Len(um.GetInjected(), 2, "the reminder and the summary")
	c.Eq("compaction-summary", um.GetInjected()[1].GetInjectedKind(), "summary kind")
	c.Eq(summary, um.GetInjected()[1].GetText().GetText(), "summary text")
	c.Eq(int32(1), um.GetInjected()[1].GetIndex(), "the summary keeps its stored index")
}

// A relay that arrives as a top-level block is the user's text too, not a
// harness reminder.
func TestUserMessageFromTopLevelRelayIsUserText(t *testing.T) {
	c := assert.NewAborting(t)

	um := eventconv.UserMessageFrom(conv.OriginClaudeCode,
		msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: relayOnly}}}, nil)

	content := um.GetContent()
	c.Require().Len(content, 1, "the block keeps its place")
	c.Eq("Reply with exactly one word: also", content[0].GetText().GetText(), "the user's own words")
	c.Eq("", content[0].GetInjectedKind(), "not a reminder")
	c.Len(um.GetInjected(), 0, "nothing is injected")
}

// A relay with no reminder around it is the user's text, and one that carries an
// agent's message is still injected.
func TestUserMessageFromBareRelay(t *testing.T) {
	c := assert.NewAborting(t)
	bare := func(body string) msg.Block {
		only := strings.TrimSuffix(strings.TrimPrefix(relayOnly, "<system-reminder>\n"), "\n</system-reminder>")
		return msg.Text{Text: strings.Replace(only, "Reply with exactly one word: also", body, 1)}
	}
	note, err := inject.Render(inject.KindMessage, "from c_1: hello")
	c.NoError(err)

	um := eventconv.UserMessageFrom(conv.OriginClaudeCode,
		msg.Message{Role: msg.User, Content: []msg.Block{bare("stop there"), bare(note)}}, nil)

	c.Require().Len(um.GetContent(), 1, "the user's message")
	c.Eq("stop there", um.GetContent()[0].GetText().GetText(), "the user's own words")
	c.Require().Len(um.GetInjected(), 1, "the agent's message")
	c.Eq("from c_1: hello", um.GetInjected()[0].GetText().GetText(), "its body")
	c.Eq(string(inject.KindMessage), um.GetInjected()[0].GetInjectedKind(), "its kind")
}

// TestUserMessageFromOrdinaryReminderStillInjected is the regression guard for
// the order of the split and the mark: an ordinary reminder is still a reminder.
func TestUserMessageFromOrdinaryReminderStillInjected(t *testing.T) {
	c := assert.NewAborting(t)

	const ordinary = "<system-reminder>\nfoo\n</system-reminder>"
	um := eventconv.UserMessageFrom(conv.OriginClaudeCode,
		msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: ordinary}}}, nil)

	c.Len(um.GetContent(), 0, "a reminder is not the user's content")
	injected := um.GetInjected()
	c.Require().Len(injected, 1, "the reminder is injected")
	c.Eq("foo", injected[0].GetText().GetText(), "the body, wrapper removed")
	c.Eq("claude-reminder", injected[0].GetInjectedKind(), "its kind rides the block")
}

func TestWorkerSilenceInjectedKindSurvivesHistorySplit(t *testing.T) {
	ck := assert.NewAborting(t)
	wrapped, err := inject.Render(inject.KindWorkerSilence, "No model output observed")
	ck.NoError(err)
	ev := eventconv.EventsFromNodes("parent", []*conv.Node{textNode(0, conv.OriginFundi, wrapped)})[0]
	user := ev.GetUserMessage()
	ck.Empty(user.GetContent())
	ck.Len(user.GetInjected(), 1)
	ck.Eq("worker-silence", user.GetInjected()[0].GetInjectedKind())
	ck.Eq("No model output observed", user.GetInjected()[0].GetText().GetText())
	ck.Eq("worker silence", inject.Label(inject.KindWorkerSilence))
}

// A clock line ahead of an envelope is split into its own injected block
// with the clock kind, and the envelope keeps its own block. Both carry the
// stored block's index and the stored stamp text is never recomputed.
func TestClockLineSplitsOutOfTheDisplayedTranscript(t *testing.T) {
	ck := assert.NewAborting(t)
	const line = "[now 2026-12-17T21:44:07-06:00]"
	envelope, err := inject.Render(inject.KindJob, "job 7 exited 0")
	ck.NoError(err)
	n := textNode(0, conv.OriginFundi, line+"\n"+envelope)
	um := eventconv.EventsFromNodes("c_test", []*conv.Node{n})[0].GetUserMessage()
	ck.Require().NotNil(um)
	ck.Empty(um.GetContent(), "the clock-stamped frame is not user content")
	injected := um.GetInjected()
	ck.Require().Len(injected, 2, "clock block and envelope block")
	ck.Eq(int32(0), injected[0].GetIndex(), "clock block keeps the stored index")
	ck.Eq(string(inject.KindClock), injected[0].GetInjectedKind(), "clock kind")
	ck.Eq(line, injected[0].GetText().GetText(), "the stored clock line, verbatim")
	ck.Eq(int32(0), injected[1].GetIndex(), "envelope block keeps the stored index")
	ck.Eq("jobs", injected[1].GetInjectedKind(), "envelope kind")
	ck.Eq("job 7 exited 0", injected[1].GetText().GetText(), "envelope body")
	ck.Eq(line+"\n"+envelope, n.Msg.Content[0].(msg.Text).Text, "the stored node is untouched")
}

// A rafiki message can appear in a Claude reminder appended to a text block
// or to a tool result. Its attribution survives either relay shape, but the
// ordinary operator relay is still content.
func TestUserMessageFromClassifiesRelayedAgentMessage(t *testing.T) {
	const operator = "Reply with exactly one word: also"
	const lead = "(Bash completed with no output)"
	const body = "from Sender (c_sender): body\n  continuation"
	wrap, err := inject.Render(inject.KindMessage, body)
	assert.NewAborting(t).NoError(err)
	for _, shape := range []string{"tool-result", "appended-text", "standalone-text"} {
		for _, isAgent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/agent=%t", shape, isAgent), func(t *testing.T) {
				ck := assert.NewAborting(t)
				text := relayRecorded
				if shape == "standalone-text" {
					text = relayOnly
				}
				if isAgent {
					text = strings.Replace(text, operator, wrap, 1)
				}
				var block msg.Block = msg.Text{Text: text}
				if shape == "tool-result" {
					block = msg.ToolResult{ToolUseID: "toolu_fixture", Content: []msg.Block{msg.Text{Text: text}}}
				}
				um := eventconv.UserMessageFrom(conv.OriginClaudeCode, msg.Message{Role: msg.User, Content: []msg.Block{block}}, nil)
				content := um.GetContent()
				if shape != "standalone-text" {
					ck.True(len(content) > 0, "leading content survives")
					if shape == "tool-result" {
						ck.Eq(lead, content[0].GetToolResult().GetContent()[0].GetText().GetText())
					} else {
						ck.Eq(lead, content[0].GetText().GetText())
					}
					content = content[1:]
				}
				if !isAgent {
					ck.Empty(um.GetInjected())
					ck.Len(content, 1)
					ck.Eq(operator, content[0].GetText().GetText())
					ck.Eq(int32(0), content[0].GetIndex())
					return
				}
				ck.Empty(content)
				injected := um.GetInjected()
				ck.Len(injected, 1)
				ck.Eq(int32(0), injected[0].GetIndex())
				ck.Eq("message", injected[0].GetInjectedKind())
				ck.Eq(body, injected[0].GetText().GetText())
			})
		}
	}
}

// Constructed from the recognized single-reminder fixtures, not a capture of
// Claude receiving multiple sends. A boundary between blocks is unambiguous.
func TestUserMessageFromMultipleClaudeRelayBlocks(t *testing.T) {
	ck := assert.NewAborting(t)
	relay := func(body string) string {
		return strings.Replace(relayOnly, "Reply with exactly one word: also", body, 1)
	}
	const a = "from A (c_a): one"
	const b = "from B (c_b): two"
	first, err := inject.Render(inject.KindMessage, a)
	ck.NoError(err)
	second, err := inject.Render(inject.KindMessage, b)
	ck.NoError(err)
	blocks := []msg.Block{
		msg.ToolResult{ToolUseID: "toolu_fixture", Content: []msg.Block{msg.Text{Text: "output\n\n" + relay(first)}}},
		msg.Text{Text: relay("operator text")},
		msg.Text{Text: relay(second)},
	}
	got := eventconv.UserMessageFrom(conv.OriginClaudeCode, msg.Message{Role: msg.User, Content: blocks}, nil)
	ck.Len(got.GetContent(), 2)
	ck.Eq("output", got.GetContent()[0].GetToolResult().GetContent()[0].GetText().GetText())
	ck.Eq(int32(1), got.GetContent()[1].GetIndex())
	ck.Eq("operator text", got.GetContent()[1].GetText().GetText())
	ck.Len(got.GetInjected(), 2)
	for i, body := range []string{a, b} {
		cb := got.GetInjected()[i]
		ck.Eq("message", cb.GetInjectedKind())
		ck.Eq(int32(i*2), cb.GetIndex())
		ck.Eq(body, cb.GetText().GetText())
	}
	ck.Eq("output\n\n"+relay(first), blocks[0].(msg.ToolResult).Content[0].(msg.Text).Text, "stored content is untouched")
}

func TestEventsFromNodesAnnotatesCompactBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	root := node(1, msg.User, slashcmd.ClearBoundaryText)
	root.Kind = conv.KindClear
	const handover = "resume from π"
	rendered, err := inject.Render(inject.KindHandover, "compaction cop_test from memory\n\n"+handover)
	c.NoError(err)
	events := eventconv.EventsFromNodes("child", []*conv.Node{root, node(2, msg.User, rendered)})
	b := events[0].GetCompactionBoundary()
	c.Eq("compact", b.GetTrigger())
	c.Eq("cop_test", b.GetOperationId())
	c.Eq("memory", b.GetHandoverSource())
	c.Eq(int32(len(handover)), b.GetHandoverBytes())
	c.Eq("clear", eventconv.EventFromNode("child", root).GetCompactionBoundary().GetTrigger())
	events = eventconv.EventsFromNodes("child", []*conv.Node{root, node(2, msg.User, "ordinary message")})
	c.Eq("clear", events[0].GetCompactionBoundary().GetTrigger())
}

// A clock-stamped compaction hand-over still yields its boundary metadata; the
// stamp sits outside the envelope.
func TestEventsFromNodesAnnotatesCompactBoundaryWithClockLine(t *testing.T) {
	c := assert.NewAborting(t)
	root := node(1, msg.User, slashcmd.ClearBoundaryText)
	root.Kind = conv.KindClear
	const handover = "resume from pi"
	rendered, err := inject.Render(inject.KindHandover, "compaction cop_test from text\n\n"+handover)
	c.NoError(err)
	stamped := "[now 2026-12-17T21:44:07-06:00, America/Edmonton]\n" + rendered
	events := eventconv.EventsFromNodes("child", []*conv.Node{root, node(2, msg.User, stamped)})
	b := events[0].GetCompactionBoundary()
	c.Eq("compact", b.GetTrigger())
	c.Eq("cop_test", b.GetOperationId())
	c.Eq("text", b.GetHandoverSource())
	c.Eq(int32(len(handover)), b.GetHandoverBytes())
}
