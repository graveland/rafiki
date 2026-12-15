// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/compactops"

	convpkg "go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/convtree"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// memClient builds a store-less client whose conversations live in memory.
func memClient(t *testing.T, sender Sender) *Client {
	t.Helper()
	c, err := NewClient(
		WithProviderSender("anthropic", sender),
		WithCatalog(seededCatalog(t)),
		WithDefaultModel("anthropic/haiku-latest"),
		WithLogger(testLogger(t)),
	)
	assert.NewAborting(t).NoError(err)
	return c
}

// respondMsg builds a canned response with an explicit content JSON array,
// stop reason and usage.
func respondMsg(stop string, in, out, cacheRead, cacheCreate int64, contentJSON string) func(*msg.Request) (*msg.Response, error) {
	return func(*msg.Request) (*msg.Response, error) {
		return cannedMessage(fmt.Sprintf(`{"id":"msg_c","type":"message","role":"assistant","model":"claude-haiku-4-5",
			"content":%s,"stop_reason":%q,
			"usage":{"input_tokens":%d,"output_tokens":%d,"cache_read_input_tokens":%d,"cache_creation_input_tokens":%d}}`,
			contentJSON, stop, in, out, cacheRead, cacheCreate)), nil
	}
}

// respondUsage builds a plain text response reporting the given usage.
func respondUsage(in, out, cacheRead, cacheCreate int64, text string) func(*msg.Request) (*msg.Response, error) {
	return respondMsg("end_turn", in, out, cacheRead, cacheCreate,
		fmt.Sprintf(`[{"type":"text","text":%q}]`, text))
}

// isSummaryReq reports whether p is a compaction summary call: its last user
// content block carries the compaction prompt.
func isSummaryReq(p *msg.Request) bool {
	if len(p.Messages) == 0 {
		return false
	}
	last := p.Messages[len(p.Messages)-1]
	if len(last.Content) == 0 {
		return false
	}
	tx, ok := last.Content[len(last.Content)-1].(msg.Text)
	return ok && tx.Text == compactionPrompt
}

func countSummaryReqs(sender *scriptedSender) int {
	n := 0
	for _, p := range sender.lastReq {
		if isSummaryReq(p) {
			n++
		}
	}
	return n
}

// textRow builds one fixture node. Its ordinal is a hint: an append assigns
// the real one, and every fixture here is seeded in order.
func textRow(ordinal int, role msg.Role, text string) *convpkg.Node {
	return &convpkg.Node{
		Ref: convpkg.Ref{Ordinal: ordinal},
		Msg: msg.Message{Role: role, Content: []msg.Block{msg.Text{Text: text}}},
	}
}

// seedRows appends fixture rows as the conversation's initial history. It goes
// to the node core directly because a fixture carries kinds and blocks that
// SeedHistory (whose input is provider message params) cannot express.
func seedRows(t *testing.T, conv *Conversation, rows ...*convpkg.Node) {
	t.Helper()
	nodes := make([]convpkg.NewNode, len(rows))
	for i, r := range rows {
		nodes[i] = convpkg.NewNode{
			Msg: r.Msg, Content: r.Content, Kind: r.Kind, StopReason: r.StopReason,
			InputTokens: r.InputTokens, OutputTokens: r.OutputTokens,
		}
	}
	_, err := conv.handle().Append(context.Background(), convpkg.Append{Root: convtree.RootKindRoot, Nodes: nodes})
	assert.NewAborting(t).NoError(err, "seed fixture rows")
}

// workingRows returns the conversation's working set.
func workingRows(t *testing.T, conv *Conversation) []*convpkg.Node {
	t.Helper()
	rows, err := conv.History(context.Background())
	assert.NewAborting(t).NoError(err, "read the working set")
	return rows
}

// allRows returns every node of the conversation's tree, compaction tails and
// pre-compaction rows included.
func allRows(t *testing.T, conv *Conversation) []*convpkg.Node {
	t.Helper()
	sn, err := conv.client.convs.Open(conv.ID).Snapshot(context.Background())
	assert.NewAborting(t).NoError(err, "read the tree")
	var rows []*convpkg.Node
	for n := range sn.History() {
		rows = append(rows, n)
	}
	return rows
}

// stripCC renders msgs as canonical JSON with every cache_control marker
// removed, so two requests can be compared without the moving-breakpoint noise
// the codec adds at encode time.
func stripCC(t *testing.T, msgs []msg.Message) string {
	t.Helper()
	raw, err := json.Marshal(msgs)
	assert.NewAborting(t).NoError(err, "marshal messages")
	var v any
	assert.NewAborting(t).NoError(json.Unmarshal(raw, &v), "decode messages")
	dropCacheControl(v)
	out, err := json.Marshal(v)
	assert.NewAborting(t).NoError(err, "re-marshal messages")
	return string(out)
}

// dropCacheControl removes every cache_control key, at any depth.
func dropCacheControl(v any) {
	switch t := v.(type) {
	case map[string]any:
		delete(t, "cache_control")
		for _, c := range t {
			dropCacheControl(c)
		}
	case []any:
		for _, c := range t {
			dropCacheControl(c)
		}
	}
}

// countingTrim is a TrimPolicy that records how many times it ran and never
// shrinks — the signal that compaction happened (or did not) before trim.
type countingTrim struct{ calls *int }

func (c countingTrim) Trim(msgs []msg.Message, _ int) ([]msg.Message, bool) {
	*c.calls++
	return msgs, false
}

func hasKind(rows []*convpkg.Node, kind string) int {
	n := 0
	for _, r := range rows {
		if r.Kind == kind {
			n++
		}
	}
	return n
}

func TestCompactionProactiveFiresWhenHeadroomLow(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(80_000, 0, 0, 0, "first reply"),
		respondUsage(100, 50, 0, 0, "<summary>handover</summary>"),
		respondUsage(200, 20, 0, 0, "second reply"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 100_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	if _, err := conv.Send(ctx, UserText("first")); err != nil {
		t.Fatalf("first send: %v", err)
	}
	ck.Eq(80_000, conv.usedTokens, "usedTokens after first response")

	if _, err := conv.Send(ctx, UserText("second")); err != nil {
		t.Fatalf("second send: %v", err)
	}
	ck.Require().Len(sender.lastReq, 3, "requests")
	ck.True(isSummaryReq(sender.lastReq[1]), "request 1 is not the summary call")
	ck.False(isSummaryReq(sender.lastReq[2]), "request 2 should be the real call")
}

func TestCompactionProactiveSilentWithPlentyOfHeadroom(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10_000, 0, 0, 0, "r1"),
		respondUsage(10_000, 0, 0, 0, "r2"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 100_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	if _, err := conv.Send(ctx, UserText("one")); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	if _, err := conv.Send(ctx, UserText("two")); err != nil {
		t.Fatalf("send 2: %v", err)
	}
	ck.Require().Len(sender.lastReq, 2, "requests")
	ck.Eq(0, countSummaryReqs(sender), "summary calls")
}

func TestCompactionProactiveSilentWhenWindowUnknown(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "r"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{})) // nil ContextWindowFn
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Eq(0, countSummaryReqs(sender), "summary calls with an unknown window")
}

func TestCompactionProactiveSilentBelowMinRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "r"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"))
	conv.usedTokens = 990_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Eq(0, countSummaryReqs(sender), "summary calls below min rows")
}

func TestCompactionUsedTokensCountsCacheTokens(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(1, 100, 80_000, 5_000, "r"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"))
	ck.Require().NoError(err)

	if _, err := conv.Send(ctx, UserText("hi")); err != nil {
		t.Fatalf("send: %v", err)
	}
	ck.Eq(85_101, conv.usedTokens, "usedTokens must count cache read/creation and output")
}

func TestCompactionProactiveCountsPendingRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(900_000, 0, 0, 0, "r1"),
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondUsage(10, 5, 0, 0, "r2"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	if _, err := conv.Send(ctx, UserText("first")); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	ck.Eq(900_000, conv.usedTokens, "usedTokens after first response")

	// Two tool-result rows appended since the last response, ~70k tokens
	// between them: without the pending term the remaining 100k headroom is
	// above the 40k buffer and nothing would fire.
	big := strings.Repeat("z", 140_000)
	for i := 0; i < 2; i++ {
		content := []msg.Block{msg.ToolResult{ToolUseID: "toolu_1", Content: []msg.Block{msg.Text{Text: big}}}}
		if _, err := conv.AppendUser(ctx, content); err != nil {
			t.Fatalf("append tool result %d: %v", i, err)
		}
	}

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Require().Len(sender.lastReq, 3, "requests")
	ck.True(isSummaryReq(sender.lastReq[1]), "compaction did not count the pending tool-result rows")
}

func TestCompactionSummaryMaxTokensClampedToConversationCap(t *testing.T) {
	ck := assert.NewCollecting(t)
	ctx := context.Background()

	run := func(t *testing.T, opts ...ConvOption) int64 {
		sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
			respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
			respondUsage(10, 5, 0, 0, "r"),
		}}
		c := memClient(t, sender)
		base := []ConvOption{
			NewConversation("", "test"),
			MaxTokens(8_000),
			WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }, SummaryMaxTokens: 16_000}),
		}
		conv, err := c.Conversation(ctx, append(base, opts...)...)
		ck.Require().NoError(err)
		seedRows(t, conv,
			textRow(0, msg.User, "a"),
			textRow(1, msg.Assistant, "b"),
			textRow(2, msg.User, "c"),
			textRow(3, msg.Assistant, "d"))
		conv.usedTokens = 999_000
		if _, err := conv.Continue(ctx); err != nil {
			t.Fatalf("continue: %v", err)
		}
		ck.Require().True(isSummaryReq(sender.lastReq[0]), "first request is not the summary call")
		return sender.lastReq[0].MaxTokens
	}

	ck.Eq(int64(8_000), run(t), "summary max_tokens clamped to the conversation cap")
	ck.Eq(int64(10_000), run(t, ThinkingBudget(2_000)), "summary max_tokens must add the thinking budget")
}

func TestCompactionUsedTokensEstimatedWhenUnset(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondUsage(10, 5, 0, 0, "r"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 50_000 }}))
	ck.Require().NoError(err)

	// A large history with no reported usage: the byte estimate alone must
	// exceed the window's headroom.
	pad := strings.Repeat("q", 12_000)
	seedRows(t, conv,
		textRow(0, msg.User, pad),
		textRow(1, msg.Assistant, pad),
		textRow(2, msg.User, pad),
		textRow(3, msg.Assistant, pad))

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.True(isSummaryReq(sender.lastReq[0]), "compaction did not fire from the byte estimate")
}

func TestCompactionSummaryRequestPrefixIsByteIdentical(t *testing.T) {
	ck := assert.NewCollecting(t)
	// The overflow path: the rejected real request and the summary request are
	// built from the SAME working set, so they must share the cached prefix
	// byte for byte.
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondErr(promptTooLargeErr()),
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		ThinkingBudget(1_000),
		SystemText("you are a test"),
		WithCompaction(CompactionPolicy{})) // nil window: overflow only
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"),
		textRow(4, msg.User, "e"))

	tools := []msg.ToolDef{{Name: "report_findings", InputSchema: json.RawMessage(`{"type":"object"}`)}}
	if _, err := conv.Continue(ctx, WithTools(tools)); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Require().Len(sender.lastReq, 3, "requests")
	prev, sum := sender.lastReq[0], sender.lastReq[1]
	ck.Require().True(isSummaryReq(sum), "request 1 is not the summary call")

	ck.Eq(mustJSON(prev.Tools), mustJSON(sum.Tools), "tools bytes differ")
	ck.Eq(mustJSON(prev.System), mustJSON(sum.System), "system bytes differ")
	ck.Eq(prev.ThinkingBudget, sum.ThinkingBudget, "thinking budget differs")

	want := append([]msg.Message{}, prev.Messages...)
	last := want[len(want)-1]
	last.Content = append(slices.Clone(last.Content), msg.Text{Text: compactionPrompt})
	want[len(want)-1] = last
	ck.Eq(stripCC(t, want), stripCC(t, sum.Messages), "summary messages must be the previous messages plus one prompt block")
}

func TestCompactionSummaryRequestHasNoToolChoice(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(999_000, 0, 0, 0, "r1"),
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondUsage(10, 5, 0, 0, "r2"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	tools := []msg.ToolDef{{Name: "report_findings", InputSchema: json.RawMessage(`{"type":"object"}`)}}
	if _, err := conv.Send(ctx, UserText("one"), WithTools(tools), WithToolChoice("report_findings")); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	if _, err := conv.Continue(ctx, WithTools(tools), WithToolChoice("report_findings")); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Require().Len(sender.lastReq, 3, "requests")
	ck.Require().True(isSummaryReq(sender.lastReq[1]), "request 1 is not the summary call")
	ck.Eq("", sender.lastReq[1].ForceTool, "summary request must carry no tool_choice, got %q", sender.lastReq[1].ForceTool)
}

func TestCompactionDiscardsToolUseBlocksInSummaryResponse(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondMsg("end_turn", 10, 5, 0, 0,
			`[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}},{"type":"text","text":"<summary>X</summary>"}]`),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	rows := workingRows(t, conv)
	ck.Require().NotEmpty(rows, "no summary row was written")
	row := rows[0]
	ck.Eq(convpkg.KindCompactionSummary, row.Kind, "working set row 0 kind")
	ck.Require().Len(row.Msg.Content, 1, "summary row content blocks")
	text, ok := row.Msg.Content[0].(msg.Text)
	ck.Require().True(ok, "summary row is not a text block")
	ck.StrContains(text.Text, "X", "summary text")
}

func TestCompactionTruncatedSummaryWritesNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondMsg("max_tokens", 10, 5, 0, 0, `[{"type":"text","text":"<summary>partial"}]`),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	resp, err := conv.Continue(ctx)
	ck.Require().NoError(err, "the turn must still proceed")
	ck.Eq("real", firstText(t, resp), "response")
	ck.Eq(0, hasKind(allRows(t, conv), convpkg.KindCompactionSummary), "a truncated summary was stored")
}

func TestCompactionEmptySummaryWritesNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<analysis>just thinking</analysis>"),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Eq(0, hasKind(allRows(t, conv), convpkg.KindCompactionSummary), "an empty summary was stored")
}

func TestCompactionSummaryCallErrorLetsTurnProceed(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondErr(errors.New("summary backend down")),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	resp, err := conv.Continue(ctx)
	ck.Require().NoError(err, "the turn must proceed on the unchanged history")
	ck.Eq("real", firstText(t, resp), "response")
	ck.Eq(0, hasKind(allRows(t, conv), convpkg.KindCompactionSummary), "a summary was written after a failed call")
}

func TestCompactionContextCancelledPropagates(t *testing.T) {
	ck := assert.NewCollecting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		func(*msg.Request) (*msg.Response, error) { cancel(); return nil, ctx.Err() },
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	_, err = conv.Continue(ctx)
	ck.ErrorIs(err, context.Canceled, "Continue must surface the cancellation")
}

func TestCompactionWorkingSetAfterCompaction(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>handover</summary>"),
		respondUsage(10, 5, 0, 0, "reply"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }, TailCap: 50}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, strings.Repeat("x", 400)),
		textRow(3, msg.Assistant, "c"),
		textRow(4, msg.User, "d"))
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Require().Len(sender.lastReq, 2, "requests")
	ck.Require().True(isSummaryReq(sender.lastReq[0]), "request 0 is not the summary call")

	real := sender.lastReq[1]
	ck.Require().Len(real.Messages, 3, "real request messages = [summary, tail…]")
	first, ok := real.Messages[0].Content[0].(msg.Text)
	ck.Require().True(ok, "first request message is not text")
	ck.StrContains(first.Text, "handover", "working set does not start at the summary")
	lastTail, ok := real.Messages[2].Content[0].(msg.Text)
	ck.Require().True(ok, "the tail's last row is not text")
	ck.Eq("d", lastTail.Text, "the tail's last row is missing from the request")

	ck.Len(allRows(t, conv), 9, "the summary, its two tail copies, the five pre-compaction rows and the reply")

	hist, err := conv.History(ctx)
	ck.Require().NoError(err)
	ck.Require().Len(hist, 4, "History() must return the working set")
	ck.Eq(convpkg.KindCompactionSummary, hist[0].Kind, "working set row 0 kind")
	ck.Eq(5, hist[0].Ordinal, "summary ordinal")
	ck.Eq(8, hist[3].Ordinal, "assistant ordinal")
}

func TestCompactionSecondCompactionComposes(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>first</summary>"),
		respondUsage(10, 5, 0, 0, "r1"),
		respondUsage(10, 5, 0, 0, "<summary>second</summary>"),
		respondUsage(10, 5, 0, 0, "r2"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	conv.usedTokens = 999_000
	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue 1: %v", err)
	}
	conv.usedTokens = 999_000
	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue 2: %v", err)
	}

	ck.Require().Len(sender.lastReq, 4, "requests")
	ck.Require().True(isSummaryReq(sender.lastReq[2]), "request 2 is not the second summary call")
	ck.StrContains(mustJSON(sender.lastReq[2].Messages), "first", "the second summary request must contain the first summary")

	row := workingRows(t, conv)[0]
	ck.Eq(convpkg.KindCompactionSummary, row.Kind, "working set row kind")
	text, ok := row.Msg.Content[0].(msg.Text)
	ck.Require().True(ok, "the second summary is not text")
	ck.StrContains(text.Text, "second", "working set does not hold the second summary")
}

func TestCompactionNoTailIsSummaryOnly(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>only</summary>"),
		respondUsage(10, 5, 0, 0, "reply"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }, NoTail: true}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000

	var workingAtEnd int
	conv.OnCompaction(func(ev CompactionEvent) {
		if ev.Phase == CompactionEnd && ev.PreTokens > 0 {
			h, _ := conv.History(ctx)
			workingAtEnd = len(h)
		}
	})
	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}
	ck.Eq(1, workingAtEnd, "NoTail working set must be the summary alone")
}

func TestCompactionOverflowNetCompactsOnceBeforeTrim(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondErr(promptTooLargeErr()),
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	trimCalls := 0
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithTrimPolicy(countingTrim{calls: &trimCalls}),
		WithCompaction(CompactionPolicy{})) // nil window: overflow only
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	resp, err := conv.Continue(ctx)
	ck.Require().NoError(err, "the retried call must succeed")
	ck.Eq("real", firstText(t, resp), "response")
	ck.Require().Len(sender.lastReq, 3, "requests")
	ck.True(isSummaryReq(sender.lastReq[1]), "no summary call happened on overflow")
	ck.Eq(0, trimCalls, "trim must not run before compaction")
}

func TestCompactionOverflowCompactsAtMostOnce(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondErr(promptTooLargeErr()),
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondErr(promptTooLargeErr()),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	trimCalls := 0
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithTrimPolicy(countingTrim{calls: &trimCalls}),
		WithCompaction(CompactionPolicy{}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	_, err = conv.Continue(ctx)
	ck.Error(err, "the still-too-large retry must surface an error")
	ck.Eq(1, countSummaryReqs(sender), "compaction must run at most once")
	ck.Eq(1, trimCalls, "trim must run after the single compaction")
}

func TestCompactionOverflowSkippedWhenTooFewRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondErr(promptTooLargeErr()),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"))

	_, err = conv.Continue(ctx)
	ck.Require().Error(err, "the original error must reach the caller")
	ck.True(IsPromptTooLarge(err), "the error is not the prompt-too-large rejection")
	ck.Eq(0, countSummaryReqs(sender), "compaction must not run below min rows")
}

func TestCompactionOverflowSummaryTooLargeFallsToTrim(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondErr(promptTooLargeErr()),
		respondErr(promptTooLargeErr()),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	trimCalls := 0
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithTrimPolicy(countingTrim{calls: &trimCalls}),
		WithCompaction(CompactionPolicy{}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	_, err = conv.Continue(ctx)
	ck.Error(err, "the too-large error must surface")
	ck.Eq(0, hasKind(allRows(t, conv), convpkg.KindCompactionSummary), "nothing must be written when the summary itself overflows")
	ck.Eq(1, trimCalls, "trim must run after the failed summary")
}

func TestCompactionStartEndEventsBalanced(t *testing.T) {
	ctx := context.Background()

	run := func(t *testing.T, summary func(*msg.Request) (*msg.Response, error)) []CompactionEvent {
		ck := assert.NewCollecting(t)
		sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
			summary,
			respondUsage(10, 5, 0, 0, "real"),
		}}
		c := memClient(t, sender)
		conv, err := c.Conversation(ctx, NewConversation("", "test"),
			WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
		ck.Require().NoError(err)
		seedRows(t, conv,
			textRow(0, msg.User, "a"),
			textRow(1, msg.Assistant, "b"),
			textRow(2, msg.User, "c"),
			textRow(3, msg.Assistant, "d"))
		conv.usedTokens = 999_000
		var events []CompactionEvent
		conv.OnCompaction(func(ev CompactionEvent) { events = append(events, ev) })
		if _, err := conv.Continue(ctx); err != nil {
			t.Fatalf("continue: %v", err)
		}
		return events
	}

	ok := run(t, respondUsage(10, 5, 0, 0, "<summary>s</summary>"))
	ck := assert.NewCollecting(t)
	ck.Require().Len(ok, 2, "events on success")
	ck.Eq(CompactionStart, ok[0].Phase, "event 0 phase")
	ck.Eq("threshold", ok[0].Trigger, "event 0 trigger")
	ck.Eq(CompactionEnd, ok[1].Phase, "event 1 phase")
	ck.Greater(0, ok[1].PreTokens, "PreTokens on success")
	ck.True(ok[1].Succeeded, "a successful compaction's End event must report Succeeded")

	failed := run(t, respondErr(errors.New("boom")))
	ck.Require().Len(failed, 2, "events on failure")
	ck.Eq(CompactionStart, failed[0].Phase, "failed event 0 phase")
	ck.Eq(CompactionEnd, failed[1].Phase, "failed event 1 phase")
	ck.Eq(0, failed[1].PreTokens, "failed PreTokens")
	ck.Eq(0, failed[1].PostTokens, "failed PostTokens")
	ck.False(failed[1].Succeeded, "a failed compaction's End event must report Succeeded=false")
}

// TestCompactionSummaryRowCarriesThePostSize pins the durable half of the
// compaction boundary: the summary row stores, as output_tokens, the size of the
// working set the compaction leaves behind — the same number the live
// CompactionEnd event reports. A fork continuing from the boundary reads that row
// (served as post_tokens) instead of guessing, so the two must never become two
// estimators.
func TestCompactionSummaryRowCarriesThePostSize(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>s</summary>"),
		respondUsage(10, 5, 0, 0, "real"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 999_000
	var events []CompactionEvent
	conv.OnCompaction(func(ev CompactionEvent) { events = append(events, ev) })
	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}

	ck.Require().Len(events, 2, "events")
	end := events[1]
	ck.True(end.Succeeded, "the compaction succeeded")
	ck.Greater(0, end.PostTokens, "the End event reports a post size")

	var row *convpkg.Node
	for _, n := range allRows(t, conv) {
		if n.Kind == convpkg.KindCompactionSummary {
			row = n
		}
	}
	ck.Require().NotNil(row, "a summary row was written")
	ck.Require().NotNil(row.OutputTokens, "the summary row stores the post size")
	ck.Eq(int64(end.PostTokens), *row.OutputTokens, "the stored post size is the number the live event reported")
	ck.Require().NotNil(row.InputTokens, "the summary row stores the pre size")
	ck.Eq(int64(end.PreTokens), *row.InputTokens, "input_tokens stays the replaced size")
	ck.EqDeep(row.Msg, end.Summary, "the End event carries the stored summary message")
	ck.Eq(0, len(events[0].Summary.Content), "the Start event carries no summary")
}

// TestCompactionFailedSummaryNotRetriedEveryIteration pins the cooldown: a
// summary that keeps failing must NOT be re-attempted on every tool iteration.
// After the first failure proactive compaction is suppressed until the working
// set has grown by half the headroom buffer, so a run of iterations that keeps
// the reported usage roughly constant triggers exactly ONE summary call.
func TestCompactionFailedSummaryNotRetriedEveryIteration(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		func(p *msg.Request) (*msg.Response, error) {
			if isSummaryReq(p) {
				return nil, errors.New("summary backend down")
			}
			return respondUsage(90_000, 5, 0, 0, "reply")(p)
		},
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 100_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	// The proactive trigger sits on the window's edge: 100k window, 40k buffer,
	// 90k reported usage leaves 10k headroom. The buffer's half is 20k, so the
	// suppression threshold (90k + 20k = 110k) is never reached while the reply
	// keeps reporting ~90k.
	conv.usedTokens = 90_000
	for i := 0; i < 5; i++ {
		if _, err := conv.Continue(ctx); err != nil {
			t.Fatalf("continue %d: %v", i, err)
		}
	}

	ck.Eq(1, countSummaryReqs(sender), "a persistently-failing summary must be attempted once, not every iteration")
}

func TestCompactionStoreLoadStaysFull(t *testing.T) {
	ck := assert.NewCollecting(t)
	pool := convTestPool(t)
	ctx := context.Background()
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>handover</summary>"),
		respondUsage(10, 5, 0, 0, "reply"),
	}}
	c := testClient(t, pool, sender)
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }, NoTail: true}))
	ck.Require().NoError(err)

	for i, txt := range []string{"seed0", "seed1", "seed2", "seed3"} {
		role := msg.User
		if i%2 == 1 {
			role = msg.Assistant
		}
		appendNode(t, pool, conv.ID,
			msg.Message{Role: role, Content: []msg.Block{msg.Text{Text: txt}}})
	}
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}

	convs := convpkg.NewStore(store.NewConvBackend(pool), convpkg.Options{})
	handle := convs.Open(conv.ID)
	full, err := convs.Transcript(ctx, conv.ID)
	ck.Require().NoError(err)
	ck.Require().Len(full, 6, "Transcript must return every row: 4 seeds + summary + assistant")
	for i, want := range []string{"seed0", "seed1", "seed2", "seed3"} {
		text, ok := full[i].Msg.Content[0].(msg.Text)
		ck.Require().True(ok, "pre-compaction row %d is not text", i)
		ck.Eq(want, text.Text, "pre-compaction row %d", i)
	}
	working, err := handle.Working(ctx)
	ck.Require().NoError(err)
	ck.Require().Len(working, 2, "working set = summary + assistant")
	ck.Eq(convpkg.KindCompactionSummary, working[0].Kind, "working set row 0 kind")
}

func TestCompactionSummaryTurnRecordedAndNextTurnRecorded(t *testing.T) {
	ck := assert.NewCollecting(t)
	pool := convTestPool(t)
	ctx := context.Background()
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>handover</summary>"),
		respondUsage(10, 5, 0, 0, "reply"),
	}}
	c := testClient(t, pool, sender)
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }, NoTail: true}))
	ck.Require().NoError(err)

	for i := 0; i < 4; i++ {
		role := msg.User
		if i%2 == 1 {
			role = msg.Assistant
		}
		appendNode(t, pool, conv.ID,
			msg.Message{Role: role, Content: []msg.Block{msg.Text{Text: "x"}}})
	}
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}

	var total, compaction int
	ck.Require().NoError(pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE source = 'compaction')
		FROM conversations.conversation_turn WHERE conversation_id = $1::uuid`, conv.ID).Scan(&total, &compaction),
		"read turn rows")
	ck.Eq(2, total, "turn rows: the summary call and the following real call")
	ck.Eq(1, compaction, "summary turns")
}

// Compact summarises on demand: no threshold, no headroom, trigger "manual", and
// the instructions ride the summary prompt.
func TestCompactManualSummarisesBelowThreshold(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>handover</summary>"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	var trigger string
	conv.OnCompaction(func(ev CompactionEvent) { trigger = ev.Trigger })

	ok, attempted, err := conv.CompactDetailed(ctx, "keep the schema")
	ck.True(attempted, "summary attempt entered")
	ck.Require().NoError(err)
	ck.True(ok, "Compact reported nothing written")
	ck.Eq("manual", trigger, "trigger")
	ck.Require().Len(sender.lastReq, 1, "requests")
	last := sender.lastReq[0].Messages
	lastBlock, ok := last[len(last)-1].Content[len(last[len(last)-1].Content)-1].(msg.Text)
	ck.Require().True(ok, "the summary prompt must be a text block")
	got := lastBlock.Text
	ck.StrContains(got, "keep the schema", "instructions must ride the summary prompt")
	ck.Eq(4, len(workingRows(t, conv)), "the working set is the summary plus the three-row tail")
}

func TestCompactManualNeedsPolicyAndRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := memClient(t, &scriptedSender{})
	ctx := context.Background()

	bare, err := c.Conversation(ctx, NewConversation("", "test"))
	ck.Require().NoError(err)
	var phases []CompactionPhase
	observe := func(ev CompactionEvent) { phases = append(phases, ev.Phase) }
	bare.OnCompaction(observe)
	_, attempted, err := bare.CompactDetailed(ctx, "")
	ck.False(attempted, "disabled compaction must not enter the summary attempt")
	ck.ErrorIs(err, ErrCompactionDisabled, "Compact without a policy")
	ck.Empty(phases, "disabled compaction must not emit compaction frames")
	written, err := bare.Compact(ctx, "")
	ck.ErrorIs(err, ErrCompactionDisabled, "legacy method preserves the error")
	ck.False(written, "disabled compaction writes nothing")

	short, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, short, textRow(0, msg.User, "a"))
	short.OnCompaction(observe)
	ok, attempted, err := short.CompactDetailed(ctx, "")
	ck.False(attempted, "too few rows must not enter the summary attempt")
	ck.NoError(err, "too few rows is not an error")
	ck.False(ok, "too few rows must write nothing")
	written, err = short.Compact(ctx, "")
	ck.NoError(err, "legacy method preserves the no-op")
	ck.False(written, "too few rows must write nothing")
	ck.Empty(phases, "too few rows must not emit compaction frames")
}

// Clear restarts the working set at the boundary row and keeps every earlier row.
func TestClearRestartsWorkingSet(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "reply"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"))
	conv.usedTokens = 999

	ck.Require().NoError(conv.Clear(ctx))
	ck.Eq(0, conv.usedTokens, "usedTokens must reset")
	ck.Len(allRows(t, conv), 3, "no row is deleted")
	hist, err := conv.History(ctx)
	ck.Require().NoError(err)
	ck.Require().Len(hist, 1, "working set is the boundary alone")
	ck.True(convpkg.IsClearBoundary(hist[0]), "working set row 0 is the clear boundary")
	ck.Eq(2, hist[0].Ordinal, "boundary ordinal")

	_, err = conv.Send(ctx, UserText("fresh"))
	ck.Require().NoError(err)
	ck.Require().Len(sender.lastReq, 1)
	req := sender.lastReq[0].Messages
	ck.Require().Len(req, 1, "user rows merge into one request message")
	ck.Len(req[0].Content, 2, "boundary text + the new prompt")

	empty, err := c.Conversation(ctx, NewConversation("", "test"))
	ck.Require().NoError(err)
	ck.NoError(empty.Clear(ctx), "Clear on an empty conversation is a no-op")
	ck.Empty(allRows(t, empty), "nothing written")
}

// TestCompactionTailCopyIsRetractable: a compaction copies the verbatim tail
// under the summary as nodes of their own, and the copy of the write-ahead user
// row is what the working set now ends on. Retracting it by its own id must
// work: a mid-send compaction sits between that append and the retraction of it,
// so a copy that could not be retracted would leave an oversized prompt in the
// working set.
func TestCompactionTailCopyIsRetractable(t *testing.T) {
	ck := assert.NewCollecting(t)
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>handover</summary>"),
	}}
	c := memClient(t, sender)
	ctx := context.Background()
	conv, err := c.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	ck.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))

	row, err := conv.AppendUser(ctx, UserText("the oversized prompt"))
	ck.Require().NoError(err)
	ck.Require().NotEmpty(row.ID, "an in-memory append reports an id")

	ok, err := conv.Compact(ctx, "")
	ck.Require().NoError(err)
	ck.True(ok, "Compact reported nothing written")

	// The summary replaces the oldest row; the tail (everything after it) is
	// copied, so the working set's last row is a copy of the user row.
	hist, err := conv.History(ctx)
	ck.Require().NoError(err)
	ck.Require().Len(hist, 5, "the summary plus the four-row tail")
	last := hist[len(hist)-1]
	ck.Eq(msg.User, last.Msg.Role, "the working set ends on the copied user row")
	ck.NotEq(row.ID, last.ID, "the copy is a node of its own")

	ck.Require().NoError(conv.RetractTailUser(ctx, last.ID),
		"the copied tail user row must be retractable by its own id")
	after, err := conv.History(ctx)
	ck.Require().NoError(err)
	ck.Require().Len(after, 4, "the retract drops the copied user row")
	ck.Eq(msg.Assistant, after[len(after)-1].Msg.Role, "the retract leaves the reply above it")
}

// TestCompactionTailCopiesStoredBytes pins that a tail copy carries the stored
// content verbatim. Re-encoding the message would be a second, lossy rendering
// of bytes the conversation already holds — the exact drift the content-
// addressed tree exists to prevent.
func TestCompactionTailCopiesStoredBytes(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){
		respondUsage(10, 5, 0, 0, "<summary>handover</summary>"),
		respondUsage(10, 5, 0, 0, "reply"),
	}}
	cl := memClient(t, sender)
	conv, err := cl.Conversation(ctx, NewConversation("", "test"),
		WithCompaction(CompactionPolicy{ContextWindowFn: func() int { return 1_000_000 }}))
	c.Require().NoError(err)
	seedRows(t, conv,
		textRow(0, msg.User, "a"),
		textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"),
		textRow(3, msg.Assistant, "d"))
	before := workingRows(t, conv)
	conv.usedTokens = 999_000

	if _, err := conv.Continue(ctx); err != nil {
		t.Fatalf("continue: %v", err)
	}

	tails := 0
	for _, n := range allRows(t, conv) {
		if n.Kind != convpkg.KindCompactionTail {
			continue
		}
		tails++
		var source *convpkg.Node
		for _, b := range before {
			if reflect.DeepEqual(b.Msg, n.Msg) {
				source = b
				break
			}
		}
		c.Require().NotNil(source, "a tail copy has no source row")
		c.EqDeep(source.Content, n.Content, "a tail copy must carry the stored bytes verbatim")
	}
	c.Greater(0, tails, "no tail copies were written")
}

func TestSystemRefreshRunsAfterThresholdCompaction(t *testing.T) {
	testSystemRefresh(t, "threshold", nil, false)
}
func TestSystemRefreshRunsAfterOverflowCompaction(t *testing.T) {
	testSystemRefresh(t, "overflow", nil, false)
}
func TestSystemRefreshRunsAfterManualCompaction(t *testing.T) {
	testSystemRefresh(t, "manual", nil, false)
}
func TestSystemRefreshErrorKeepsOldSystem(t *testing.T) {
	testSystemRefresh(t, "threshold", errors.New("refresh failed"), false)
}

func TestSystemRefreshCanceledResultIsNotInstalled(t *testing.T) {
	testSystemRefresh(t, "manual", nil, true)
}

func testSystemRefresh(t *testing.T, trigger string, refreshErr error, canceled bool) {
	t.Helper()
	ck := assert.NewAborting(t)
	ctx := context.Background()
	sender := &scriptedSender{}
	policy := CompactionPolicy{}
	switch trigger {
	case "overflow":
		sender.scripts = append(sender.scripts, respondErr(promptTooLargeErr()))
	case "threshold":
		policy.ContextWindowFn = func() int { return 100_000 }
	}
	sender.scripts = append(sender.scripts,
		respondUsage(80_000, 50, 0, 0, "<summary>fresh root</summary>"),
		respondUsage(50, 20, 0, 0, "next reply"))
	conv, err := memClient(t, sender).Conversation(ctx, NewConversation("", "test"), SystemText("old"), WithCompaction(policy))
	ck.NoError(err)
	seedRows(t, conv, textRow(0, msg.User, "a"), textRow(1, msg.Assistant, "b"),
		textRow(2, msg.User, "c"), textRow(3, msg.Assistant, "d"))
	conv.usedTokens = 90_000
	refreshes, installs := 0, 0
	compactCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	conv.SetSystemRefresh(func(ctx context.Context) (PreparedSystemPrompt, error) {
		refreshes++
		deadline, ok := ctx.Deadline()
		ck.True(ok && time.Until(deadline) <= 10*time.Second, "refresh has a bounded deadline")
		history, err := conv.History(ctx)
		ck.NoError(err)
		ck.Eq(convpkg.KindCompactionSummary, history[0].Kind, "refresh must run after the summary is committed")
		if canceled {
			cancel() // a completed preparation whose context died before it could install
		}
		return PreparedSystemPrompt{Text: "new", OnInstalled: func() {
			installs++
			ck.Eq("new", conv.cfg.system[0].Text, "witness runs after the actual setter")
		}}, refreshErr
	})
	if trigger == "manual" {
		written, err := conv.Compact(compactCtx, "")
		ck.NoError(err)
		ck.True(written)
	}
	_, err = conv.Continue(ctx)
	ck.NoError(err, "refresh failure must not fail compaction or the next request")
	ck.Eq(1, refreshes)
	ck.Eq(1, countSummaryReqs(sender))
	last := len(sender.lastReq) - 1
	ck.True(isSummaryReq(sender.lastReq[last-1]))
	ck.Eq("old", sender.lastReq[last-1].System[0].Text)
	want := "new"
	if refreshErr != nil || canceled {
		want = "old"
		ck.Eq(0, installs)
	} else {
		ck.Eq(1, installs)
	}
	ck.Eq(want, sender.lastReq[last].System[0].Text)
}

func TestClearWithHandoverIsOneCommit(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	pool := convTestPool(t)
	conv, err := testClient(t, pool, &scriptedSender{}).Conversation(ctx, NewConversation("", "test"))
	ck.NoError(err)
	seedRows(t, conv, textRow(0, msg.User, "old history"))
	before := allRows(t, conv)
	commits := 0
	stop := store.ObserveMessageCommits(func(id string) {
		if id == conv.ID {
			commits++
		}
	})
	defer stop()
	// A transactional write of our own proves that Finalize shares the append's
	// transaction, rather than merely being invoked before or after it.
	const mark = `UPDATE conversations.conversation SET resume_attempts = 42 WHERE id = $1`
	var finalized string
	fail := errors.New("reject boundary")
	hook := func(failure error) func(context.Context, convpkg.TxExec, string) error {
		return func(ctx context.Context, x convpkg.TxExec, id string) error {
			finalized = id // test observation only; production hooks must be replay-safe
			if _, err := x.Exec(ctx, mark, conv.ID); err != nil {
				return err
			}
			return failure
		}
	}
	conv.usedTokens, conv.compactSuppressBelow = 10, 20
	handover, err := conv.ClearWithHandover(ctx, "not committed", hook(fail))
	ck.ErrorIs(err, fail)
	ck.Nil(handover)
	ck.True(finalized != "")
	ck.Eq(0, commits)
	ck.Eq(10, conv.usedTokens)
	ck.Eq(20, conv.compactSuppressBelow)
	ck.EqDeep(before, allRows(t, conv))
	var attempts int
	ck.NoError(pool.QueryRow(ctx, `SELECT COALESCE(resume_attempts, 0) FROM conversations.conversation WHERE id = $1`, conv.ID).Scan(&attempts))
	ck.Eq(0, attempts)

	const text = "\n  hand-over verbatim µ\n"
	handover, err = conv.ClearWithHandover(ctx, text, hook(nil))
	ck.NoError(err)
	ck.Eq(1, commits)
	ck.Eq(0, conv.usedTokens)
	ck.Eq(0, conv.compactSuppressBelow)
	rows := workingRows(t, conv)
	ck.Len(rows, 2)
	ck.True(convpkg.IsClearBoundary(rows[0]))
	ck.Eq(finalized, rows[0].ID)
	ck.Eq(finalized, handover.ParentID)
	ck.EqDeep(rows[1], handover)
	ck.Eq(msg.User, rows[1].Msg.Role)
	ck.Eq(convpkg.OriginFundi, rows[1].Origin)
	ck.EqDeep([]msg.Block{msg.Text{Text: text}}, rows[1].Msg.Content)
	ck.Len(allRows(t, conv), 3)
	ck.NoError(pool.QueryRow(ctx, `SELECT resume_attempts FROM conversations.conversation WHERE id = $1`, conv.ID).Scan(&attempts))
	ck.Eq(42, attempts)
}

func TestClearWithHandoverOnEmptyWorkingSet(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	conv, err := memClient(t, &scriptedSender{}).Conversation(ctx, NewConversation("", "test"))
	ck.NoError(err)
	ck.Len(workingRows(t, conv), 0)
	handover, err := conv.ClearWithHandover(ctx, "handover", nil)
	ck.NoError(err)
	rows := workingRows(t, conv)
	ck.Len(rows, 2)
	ck.True(convpkg.IsClearBoundary(rows[0]))
	ck.Eq(rows[0].ID, handover.ParentID)
}

func TestClearWithHandoverRetryIsIdempotent(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	pool := convTestPool(t)
	conv, err := testClient(t, pool, &scriptedSender{}).Conversation(ctx, NewConversation("", "test"))
	ck.NoError(err)
	// Model the operation CAS with a single transactional update; no state is
	// kept in the hook outside the transaction. The second append must roll back.
	hook := func(ctx context.Context, x convpkg.TxExec, _ string) error {
		n, err := x.Exec(ctx, `UPDATE conversations.conversation SET resume_attempts = 1 WHERE id = $1 AND COALESCE(resume_attempts, 0) = 0`, conv.ID)
		if err == nil && n == 0 {
			return fmt.Errorf("already finalized: %w", compactops.ErrPhase)
		}
		return err
	}
	handover, err := conv.ClearWithHandover(ctx, "handover", hook)
	ck.NoError(err)
	_, err = conv.ClearWithHandover(ctx, "handover", hook)
	ck.ErrorIs(err, compactops.ErrPhase)
	rows := allRows(t, conv)
	ck.Len(rows, 2)
	ck.Eq(rows[0].ID, handover.ParentID)
	ck.EqDeep(rows, workingRows(t, conv))
}
