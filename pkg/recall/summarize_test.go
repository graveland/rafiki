package recall

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/providerkeys"

	"github.com/multigres/testkit/assert"
)

type summarizerCompleteCall struct {
	owner, system, user string
	maxTokens           int
}

// summarizerFakeCompleter records Complete calls and returns scripted
// responses; ContextWindow is configurable.
type summarizerFakeCompleter struct {
	model    string
	window   int
	windowOK bool
	texts    []string // response per call; the last one repeats
	failAt   int      // call index that errors; -1 = none
	failErr  error    // returned in place of a completion when set

	calls     []summarizerCompleteCall
	ctxOwners []string
	ctxSels   []map[string]string
	ctxSelOK  []bool
}

// summarizerCompleter builds a completer that never fails.
func summarizerCompleter(model string, texts ...string) *summarizerFakeCompleter {
	return &summarizerFakeCompleter{model: model, texts: texts, failAt: -1}
}

func (f *summarizerFakeCompleter) Model() string { return f.model }

func (f *summarizerFakeCompleter) ContextWindow() (int, bool) { return f.window, f.windowOK }

func (f *summarizerFakeCompleter) Complete(ctx context.Context, owner, system, user string, maxTokens int) (Completion, error) {
	i := len(f.calls)
	f.calls = append(f.calls, summarizerCompleteCall{owner: owner, system: system, user: user, maxTokens: maxTokens})
	ctxOwner, sel, ok := providerkeys.SelectionFrom(ctx)
	f.ctxOwners = append(f.ctxOwners, ctxOwner)
	f.ctxSels = append(f.ctxSels, map[string]string(sel))
	f.ctxSelOK = append(f.ctxSelOK, ok)
	if f.failErr != nil {
		return Completion{}, f.failErr
	}
	if f.failAt == i {
		return Completion{}, errors.New("completer exploded")
	}
	text := f.texts[len(f.texts)-1]
	if i < len(f.texts) {
		text = f.texts[i]
	}
	return Completion{Text: text, Model: f.model, InputTokens: 100, OutputTokens: 50, CostUSD: 0.05}, nil
}

type summarizerDeleteCall struct {
	conversationID string
	fromSeq        int
}

type summarizerMsgsFromCall struct {
	conversationID string
	from           int
}

type summarizerFailureCall struct {
	conversationID string
	promptVersion  int
	model, errText string
}

// summarizerFakeStore records the summary-related Store calls; interface
// methods the Pass never touches panic.
type summarizerFakeStore struct {
	Store
	state     map[string]string
	eligible  []ConversationMeta
	summaries map[string][]Summary
	msgs      map[string][]Message

	upserts  []Summary
	deleted  []summarizerDeleteCall
	failures []summarizerFailureCall
	msgsFrom []summarizerMsgsFromCall

	// MarkDerivedSkip: markErrConv errors for that conversation; marks records
	// every probe. skipConv is reported derived_skip.
	markErrConv string
	skipConv    string
	marks       []string

	lastEligibleOpts EligibleOpts
	blocks           []summarizerBlockCall
	blockErr         error
}

type summarizerBlockCall struct {
	owner, provider, name, reason string
	until                         time.Time
}

func (f *summarizerFakeStore) BlockProviderKey(_ context.Context, owner, provider, name, reason string, until time.Time) error {
	f.blocks = append(f.blocks, summarizerBlockCall{owner: owner, provider: provider, name: name, reason: reason, until: until})
	return f.blockErr
}

func (f *summarizerFakeStore) GetState(_ context.Context, key string) (string, bool, error) {
	v, ok := f.state[key]
	return v, ok, nil
}

func (f *summarizerFakeStore) SetState(_ context.Context, key, value string) error {
	if f.state == nil {
		f.state = map[string]string{}
	}
	f.state[key] = value
	return nil
}

func (f *summarizerFakeStore) AddState(_ context.Context, key string, delta float64) error {
	if f.state == nil {
		f.state = map[string]string{}
	}
	n, _ := strconv.ParseFloat(f.state[key], 64)
	f.state[key] = strconv.FormatFloat(n+delta, 'f', -1, 64)
	return nil
}

func (f *summarizerFakeStore) EligibleForSummary(_ context.Context, _ []string, o EligibleOpts) ([]ConversationMeta, error) {
	f.lastEligibleOpts = o
	return f.eligible, nil
}

func (f *summarizerFakeStore) Summaries(_ context.Context, conversationID string) ([]Summary, error) {
	return f.summaries[conversationID], nil
}

func (f *summarizerFakeStore) MessagesFrom(_ context.Context, conversationID string, from int) ([]Message, error) {
	f.msgsFrom = append(f.msgsFrom, summarizerMsgsFromCall{conversationID: conversationID, from: from})
	return f.msgs[conversationID], nil
}

func (f *summarizerFakeStore) UpsertSummary(_ context.Context, s Summary) error {
	f.upserts = append(f.upserts, s)
	return nil
}

func (f *summarizerFakeStore) DeleteSegmentsFrom(_ context.Context, conversationID string, fromSeq int) error {
	f.deleted = append(f.deleted, summarizerDeleteCall{conversationID: conversationID, fromSeq: fromSeq})
	return nil
}

func (f *summarizerFakeStore) RecordSummaryFailure(_ context.Context, conversationID string, promptVersion int, model, errText string) error {
	f.failures = append(f.failures, summarizerFailureCall{
		conversationID: conversationID, promptVersion: promptVersion, model: model, errText: errText,
	})
	return nil
}

func (f *summarizerFakeStore) TryLock(context.Context) (func(), bool, error) {
	return func() {}, true, nil
}

func (f *summarizerFakeStore) unused(method string) {
	panic(method + ": unexpected call from summarizer test")
}

func (f *summarizerFakeStore) PutMemory(context.Context, string, Memory, PutOpts) (Memory, error) {
	f.unused("PutMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) GetMemory(context.Context, string, string) (Memory, error) {
	f.unused("GetMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) MemoryTree(context.Context, string, string, TreeOpts) (TreePage, error) {
	f.unused("MemoryTree")
	return TreePage{}, nil
}

func (f *summarizerFakeStore) DeleteMemory(context.Context, string, string) error {
	f.unused("DeleteMemory")
	return nil
}

func (f *summarizerFakeStore) EditMemory(context.Context, string, string, string, string, Writer) (Memory, error) {
	f.unused("EditMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) AppendMemory(context.Context, string, string, string, Writer) (Memory, error) {
	f.unused("AppendMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) VerifyMemory(context.Context, string, string) (Memory, error) {
	f.unused("VerifyMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) MemoryPathsPage(context.Context, string, string, PathsOpts) (PathsPage, error) {
	return PathsPage{}, nil
}

func (f *summarizerFakeStore) MemoryPaths(context.Context, string, string, int) ([]PathCount, error) {
	f.unused("MemoryPaths")
	return nil, nil
}

func (f *summarizerFakeStore) MoveMemory(context.Context, string, string, string, Writer, *string) (Memory, error) {
	f.unused("MoveMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) CopyMemory(context.Context, string, string, string, Writer) (Memory, error) {
	f.unused("CopyMemory")
	return Memory{}, nil
}

func (f *summarizerFakeStore) DeleteMemoryTree(context.Context, string, string, *int32) (DeleteTreeResult, error) {
	f.unused("DeleteMemoryTree")
	return DeleteTreeResult{}, nil
}

func (f *summarizerFakeStore) DeleteMemoriesByID(context.Context, string, []string) ([]MemoryKey, error) {
	f.unused("DeleteMemoriesByID")
	return nil, nil
}

func (f *summarizerFakeStore) SearchBM25(context.Context, SearchQuery, Source) ([]Hit, error) {
	f.unused("SearchBM25")
	return nil, nil
}

func (f *summarizerFakeStore) SearchVector(context.Context, SearchQuery, Source, string, []float32) ([]Hit, error) {
	f.unused("SearchVector")
	return nil, nil
}

func (f *summarizerFakeStore) Conversation(context.Context, Scope, string) (ConversationMeta, error) {
	f.unused("Conversation")
	return ConversationMeta{}, nil
}

func (f *summarizerFakeStore) Messages(context.Context, Scope, string, int, int) ([]Message, error) {
	f.unused("Messages")
	return nil, nil
}

func (f *summarizerFakeStore) Window(context.Context, Scope, string) (Window, error) {
	f.unused("Window")
	return Window{}, nil
}

func (f *summarizerFakeStore) Summary(context.Context, Scope, string) (Summary, error) {
	f.unused("Summary")
	return Summary{}, nil
}

func (f *summarizerFakeStore) MemoryByID(context.Context, string, string) (Memory, error) {
	f.unused("MemoryByID")
	return Memory{}, nil
}

func (f *summarizerFakeStore) ExtractCursors(context.Context, []string, int) ([]ExtractCursor, error) {
	f.unused("ExtractCursors")
	return nil, nil
}

func (f *summarizerFakeStore) ExtractCursorsFor(context.Context, []string, []string) ([]ExtractCursor, error) {
	f.unused("ExtractCursorsFor")
	return nil, nil
}

func (f *summarizerFakeStore) WriteWindows(context.Context, string, []Window, int) error {
	f.unused("WriteWindows")
	return nil
}

func (f *summarizerFakeStore) MarkDerivedSkip(_ context.Context, conversationID string) (bool, error) {
	f.marks = append(f.marks, conversationID)
	if conversationID == f.markErrConv {
		return false, errors.New("mark exploded")
	}
	return conversationID == f.skipConv, nil
}

func (f *summarizerFakeStore) PendingEmbeds(context.Context, string, int, ...string) ([]EmbedItem, error) {
	f.unused("PendingEmbeds")
	return nil, nil
}

func (f *summarizerFakeStore) SetEmbeddings(context.Context, string, []EmbedItem, [][]float32) error {
	f.unused("SetEmbeddings")
	return nil
}

func (f *summarizerFakeStore) EnsureVectorIndexes(context.Context, string, int) error {
	f.unused("EnsureVectorIndexes")
	return nil
}

func (f *summarizerFakeStore) Status(context.Context) (Status, error) {
	f.unused("Status")
	return Status{}, nil
}

func summarizerMsg(conv string, ordinal int, role, text string) Message {
	return Message{ConversationID: conv, Ordinal: ordinal, Role: role, Content: json.RawMessage(strconv.Quote(text))}
}

func summarizerCompaction(conv string, ordinal int) Message {
	return Message{ConversationID: conv, Ordinal: ordinal, Role: "user", Kind: "compaction_summary",
		Content: json.RawMessage(strconv.Quote("earlier conversation collapsed here"))}
}

// summarizerToolResult is a message whose only content is a tool_result
// block; Extract drops those, so a post-summary tail of only these builds no
// segments.
func summarizerToolResult(conv string, ordinal int) Message {
	return Message{ConversationID: conv, Ordinal: ordinal, Role: "tool", Kind: "tool_result",
		Content: json.RawMessage(`[{"type":"tool_result","content":"done"}]`)}
}

func summarizerConv(id string) ConversationMeta {
	return summarizerConvAt(id, utcDate(2026, 1, 2))
}

func summarizerConvAt(id string, lastAt time.Time) ConversationMeta {
	return ConversationMeta{ID: id, OwnerUserID: "u1", Name: "conv " + id, MaxOrdinal: 1000, LastAt: lastAt}
}

// summarizerEnabledAt seeds every store with a fixed summaries_enabled_at.
var summarizerEnabledAt = utcDate(2026, 1, 1)

func summarizerStore() *summarizerFakeStore {
	return &summarizerFakeStore{state: map[string]string{"summaries_enabled_at": summarizerEnabledAt.Format(time.RFC3339)}}
}

// summarizerWith fills in a quiet logger so fallback warnings stay out of
// test output.
func summarizerWith(o SummarizerOptions) *Summarizer {
	o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewSummarizer(o)
}

func TestSummarizerFirstPassOnlyRecordsEnabledAt(t *testing.T) {
	c := assert.NewAborting(t)
	store := &summarizerFakeStore{eligible: []ConversationMeta{summarizerConv("c1")}}
	comp := summarizerCompleter("m", "TITLE: t\n\nbody")
	s := summarizerWith(SummarizerOptions{Store: store, Completer: comp, Now: func() time.Time { return utcDate(2026, 3, 4) }})
	c.NoError(s.Pass(context.Background()), "Pass")
	want := utcDate(2026, 3, 4).UTC().Format(time.RFC3339)
	c.Eq(want, store.state["summaries_enabled_at"], "summaries_enabled_at")
	c.Empty(comp.calls, "Complete calls = %d, want 0", len(comp.calls))
	c.Empty(store.upserts, "upserts = %d, want 0", len(store.upserts))
}

func TestSummarizerSegmentBudgetDerivedFromContextWindow(t *testing.T) {
	c := assert.NewAborting(t)
	window, fallback := 1_000_000, UnknownContextTokens
	s := summarizerWith(SummarizerOptions{Completer: &summarizerFakeCompleter{model: "m", window: window, windowOK: true, failAt: -1}})
	want := int(float64(window-SummaryPromptOverheadTokens-SummaryMaxOutputTokens) * 0.9)
	c.Eq(want, s.SegmentBudgetTokens(), "budget")
	s = summarizerWith(SummarizerOptions{
		Completer:        &summarizerFakeCompleter{model: "m", window: 1_000_000, windowOK: true, failAt: -1},
		MaxSegmentTokens: 200_000,
	})
	c.Eq(200_000, s.SegmentBudgetTokens(), "capped budget")
	s = summarizerWith(SummarizerOptions{Completer: &summarizerFakeCompleter{model: "m", failAt: -1}})
	c.Eq(int(float64(fallback-SummaryPromptOverheadTokens-SummaryMaxOutputTokens)*0.9), s.SegmentBudgetTokens(), "unknown-window budget =")
	s = summarizerWith(SummarizerOptions{Completer: &summarizerFakeCompleter{model: "m", window: 5000, windowOK: true, failAt: -1}})
	c.Eq(4000, s.SegmentBudgetTokens(), "floored budget")
}

func TestSummarizerSingleSegmentCopiesToConversationLevel(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", "please fix the login flow"),
		summarizerMsg("c1", 1, "assistant", "resetting the OAuth gate fixed the login flow"),
	}}
	comp := summarizerCompleter("m", "TITLE: Login fix\n\nFixed the login flow by resetting the OAuth gate.")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Len(comp.calls, 1, "Complete calls = %d, want 1", len(comp.calls))
	c.Len(store.upserts, 2, "upserts = %d, want 2", len(store.upserts))
	seg, conv := store.upserts[0], store.upserts[1]
	c.False(seg.Level != "segment" || seg.Seq != 0 || seg.OrdinalFrom != 0 || seg.OrdinalTo != 1, "segment row = %+v", seg)
	c.False(seg.Title != "Login fix" || seg.Summary != "Fixed the login flow by resetting the OAuth gate.", "segment text = %q / %q", seg.Title, seg.Summary)
	c.False(seg.Model != "m" || seg.PromptVersion != SummaryPromptVersion || seg.CostUSD != 0.05, "segment meta = model %q version %d cost %v", seg.Model, seg.PromptVersion, seg.CostUSD)
	c.False(seg.InputTokens != 100 || seg.OutputTokens != 50, "segment tokens = %d/%d", seg.InputTokens, seg.OutputTokens)
	c.False(conv.Level != "conversation" || conv.Seq != 0 || conv.CostUSD != 0, "conversation row = %+v", conv)
	c.False(conv.Title != seg.Title || conv.Summary != seg.Summary || conv.OrdinalFrom != 0 || conv.OrdinalTo != 1, "conversation row not a copy: %+v", conv)
}

func TestSummarizerRollingPassesStorySoFar(t *testing.T) {
	ck := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", strings.Repeat("a", 9000)),
		summarizerMsg("c1", 1, "assistant", strings.Repeat("b", 9000)),
		summarizerMsg("c1", 2, "user", strings.Repeat("c", 9000)),
	}}
	comp := summarizerCompleter("m",
		"TITLE: one\n\none body",
		"TITLE: two\n\ntwo body",
		"TITLE: three\n\nthree body",
		"TITLE: all\n\nfull story",
	)
	// MaxSegmentTokens 4100 -> budget 16400 chars (over the 4000 floor); each
	// ~9000-char message fills a segment, so three segments roll plus one reduce.
	s := summarizerWith(SummarizerOptions{Store: store, Completer: comp, MaxSegmentTokens: 4100})
	ck.NoError(s.Pass(context.Background()), "Pass")
	ck.Len(comp.calls, 4, "Complete calls = %d, want 4 (3 rolling + reduce)", len(comp.calls))
	for _, c := range comp.calls {
		ck.False(c.system != summarySegmentPrompt && c != comp.calls[3], "rolling call used the wrong system prompt: %q", c.system)
		ck.False(c.maxTokens != SummaryMaxOutputTokens || c.owner != "u1", "call meta = %+v", c)
	}
	ck.Eq(summaryReducePrompt, comp.calls[3].system, "reduce system prompt =")
	seg0 := "user: " + strings.Repeat("a", 9000)
	ck.Eq("Next part of the conversation:\n"+seg0, comp.calls[0].user, "first segment prompt =")
	want2 := "Story so far:\none body\n\n---\n\nNext part of the conversation:\nassistant: " + strings.Repeat("b", 9000)
	ck.Eq(want2, comp.calls[1].user, "second segment prompt =")
	ck.StrContains(comp.calls[1].user, "one body", "story so far missing")
	if !strings.Contains(comp.calls[3].user, "Part 1: one body") || !strings.Contains(comp.calls[3].user, "Part 3: three body") {
		t.Fatalf("reduce prompt missing parts: %q", comp.calls[3].user)
	}
	ck.Len(store.upserts, 4, "upserts = %d, want 4", len(store.upserts))
	for i, up := range store.upserts[:3] {
		ck.False(up.Level != "segment" || up.Seq != i || up.OrdinalFrom != i || up.OrdinalTo != i, "segment %d row = %+v", i, up)
	}
	if conv := store.upserts[3]; conv.Level != "conversation" || conv.OrdinalFrom != 0 || conv.OrdinalTo != 2 {
		t.Fatalf("conversation row = %+v", conv)
	}
}

func TestSummarizerCutsAtCompactionBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", "first half of the work"),
		summarizerCompaction("c1", 1),
		summarizerMsg("c1", 2, "assistant", "resumed the work afterwards"),
	}}
	comp := summarizerCompleter("m",
		"TITLE: one\n\nfirst body",
		"TITLE: two\n\nsecond body",
		"TITLE: all\n\ncombined",
	)
	s := summarizerWith(SummarizerOptions{Store: store, Completer: comp})
	c.NoError(s.Pass(context.Background()), "Pass")
	c.Len(comp.calls, 3, "Complete calls = %d, want 3 (2 segments + reduce)", len(comp.calls))
	c.False(strings.Contains(comp.calls[0].user, "compaction") || strings.Contains(comp.calls[1].user, "compaction"), "compaction summary text leaked into a prompt")
	c.Eq("Next part of the conversation:\nuser: first half of the work", comp.calls[0].user, "first segment prompt =")
	want := "Story so far:\nfirst body\n\n---\n\nNext part of the conversation:\nassistant: resumed the work afterwards"
	c.Eq(want, comp.calls[1].user, "second segment prompt")
	c.Len(store.upserts, 3, "upserts = %d, want 3", len(store.upserts))
	if up := store.upserts[0]; up.OrdinalFrom != 0 || up.OrdinalTo != 0 {
		t.Fatalf("first segment spans %d-%d, want 0-0", up.OrdinalFrom, up.OrdinalTo)
	}
	if up := store.upserts[1]; up.OrdinalFrom != 2 || up.OrdinalTo != 2 {
		t.Fatalf("second segment spans %d-%d, want 2-2", up.OrdinalFrom, up.OrdinalTo)
	}
	if up := store.upserts[2]; up.Level != "conversation" || up.OrdinalFrom != 0 || up.OrdinalTo != 2 {
		t.Fatalf("conversation row = %+v", up)
	}
}

// A kind='compaction_tail' row duplicates a message that already sits before
// the summary, so it must neither flush a segment nor contribute text: the
// pre-summary segment still ends at the original and the post-summary segment
// starts at the next real message.
func TestCompactionRecallSegmentsIgnoreTail(t *testing.T) {
	c := assert.NewAborting(t)
	bText := "second turn body"
	s := summarizerWith(SummarizerOptions{Completer: summarizerCompleter("m")})
	msgs := []Message{
		summarizerMsg("c1", 0, "user", "first turn body"),
		summarizerMsg("c1", 1, "assistant", bText),
		summarizerCompaction("c1", 2),
		{ConversationID: "c1", Ordinal: 3, Role: "assistant", Kind: "compaction_tail",
			Content: json.RawMessage(strconv.Quote(bText))},
		summarizerMsg("c1", 4, "user", "third turn body"),
	}

	segs := s.buildSegments(msgs)

	c.Len(segs, 2, "got %d segments, want 2", len(segs))
	c.False(segs[0].from != 0 || segs[0].to != 1, "first segment spans %d-%d, want 0-1", segs[0].from, segs[0].to)
	c.False(segs[1].from != 4 || segs[1].to != 4, "second segment spans %d-%d, want 4-4", segs[1].from, segs[1].to)
	c.NotStrContains(segs[1].text, bText, "the tail copy leaked into the post-summary segment")
	if got := strings.Count(segs[0].text+"\n"+segs[1].text, bText); got != 1 {
		t.Fatalf("tail copy's text appears %d times, want 1 (only the original)", got)
	}
}

func TestSummarizerIncrementalOnlyNewTail(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.summaries = map[string][]Summary{"c1": {{
		ID: "s0", ConversationID: "c1", Level: "segment", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
		Title: "old", Summary: "old tail body", PromptVersion: SummaryPromptVersion,
	}}}
	store.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 51, "user", "the new tail message")}}
	comp := summarizerCompleter("m", "TITLE: new\n\nnew tail body", "TITLE: all\n\nwhole story")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	if len(store.msgsFrom) != 1 || store.msgsFrom[0].from != 51 || store.msgsFrom[0].conversationID != "c1" {
		t.Fatalf("MessagesFrom calls = %+v, want [c1 51]", store.msgsFrom)
	}
	c.Len(comp.calls, 2, "Complete calls = %d, want 2 (new segment + reduce)", len(comp.calls))
	c.Len(store.upserts, 2, "upserts = %d, want 2", len(store.upserts))
	seg := store.upserts[0]
	c.False(seg.Level != "segment" || seg.Seq != 1 || seg.OrdinalFrom != 51 || seg.OrdinalTo != 51, "new segment row = %+v", seg)
	conv := store.upserts[1]
	c.False(conv.Level != "conversation" || conv.OrdinalFrom != 0 || conv.OrdinalTo != 51, "conversation row = %+v", conv)
	c.StrContains(comp.calls[0].user, "old tail body", "rolling prompt missing kept story")
	if !strings.Contains(comp.calls[1].user, "Part 1: old tail body") || !strings.Contains(comp.calls[1].user, "Part 2: new tail body") {
		t.Fatalf("reduce prompt missing parts: %q", comp.calls[1].user)
	}
}

func TestSummarizerSkipsReduceWhenConversationRowCurrent(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.summaries = map[string][]Summary{"c1": {
		{ID: "s0", ConversationID: "c1", Level: "segment", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
			Title: "one", Summary: "one body", PromptVersion: SummaryPromptVersion},
		{ID: "s1", ConversationID: "c1", Level: "segment", Seq: 1, OrdinalFrom: 51, OrdinalTo: 90,
			Title: "two", Summary: "two body", PromptVersion: SummaryPromptVersion},
		{ID: "c-row", ConversationID: "c1", Level: "conversation", Seq: 0, OrdinalFrom: 0, OrdinalTo: 90,
			Title: "all", Summary: "whole story", PromptVersion: SummaryPromptVersion},
	}}
	// Post-summary tail extracts to nothing (tool_result-only): no new
	// segments, and a current-version conversation row already covers the
	// chain, so this pass must cost nothing.
	store.msgs = map[string][]Message{"c1": {summarizerToolResult("c1", 91)}}
	comp := summarizerCompleter("m")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Empty(comp.calls, "Complete calls = %d, want 0", len(comp.calls))
	c.Empty(store.upserts, "upserts = %d, want 0", len(store.upserts))
}

func TestSummarizerReducesWhenConversationRowMissing(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	// Same shape as the skip case, but no conversation-level row: crash
	// recovery must still reduce the kept chain.
	store.summaries = map[string][]Summary{"c1": {
		{ID: "s0", ConversationID: "c1", Level: "segment", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
			Title: "one", Summary: "one body", PromptVersion: SummaryPromptVersion},
		{ID: "s1", ConversationID: "c1", Level: "segment", Seq: 1, OrdinalFrom: 51, OrdinalTo: 90,
			Title: "two", Summary: "two body", PromptVersion: SummaryPromptVersion},
	}}
	store.msgs = map[string][]Message{"c1": {summarizerToolResult("c1", 91)}}
	comp := summarizerCompleter("m", "TITLE: all\n\nwhole story")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Len(comp.calls, 1, "Complete calls = %d, want 1 (reduce)", len(comp.calls))
	c.Eq(summaryReducePrompt, comp.calls[0].system, "reduce system prompt =")
	c.Len(store.upserts, 1, "upserts = %d, want 1", len(store.upserts))
	conv := store.upserts[0]
	c.False(conv.Level != "conversation" || conv.OrdinalFrom != 0 || conv.OrdinalTo != 90, "conversation row = %+v", conv)
}

func TestSummarizerReducesWhenConversationRowStaleVersion(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	// Segments are current but the conversation-level row was written by an
	// older prompt version: the version check in hasCurrentConversationRow
	// must fall through and re-reduce the chain.
	store.summaries = map[string][]Summary{"c1": {
		{ID: "s0", ConversationID: "c1", Level: "segment", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
			Title: "one", Summary: "one body", PromptVersion: SummaryPromptVersion},
		{ID: "s1", ConversationID: "c1", Level: "segment", Seq: 1, OrdinalFrom: 51, OrdinalTo: 90,
			Title: "two", Summary: "two body", PromptVersion: SummaryPromptVersion},
		{ID: "c-row", ConversationID: "c1", Level: "conversation", Seq: 0, OrdinalFrom: 0, OrdinalTo: 90,
			Title: "stale", Summary: "stale version", PromptVersion: SummaryPromptVersion - 1},
	}}
	store.msgs = map[string][]Message{"c1": {summarizerToolResult("c1", 91)}}
	comp := summarizerCompleter("m", "TITLE: all\n\nwhole story")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Len(comp.calls, 1, "Complete calls = %d, want 1 (reduce)", len(comp.calls))
	c.Eq(summaryReducePrompt, comp.calls[0].system, "reduce system prompt =")
	c.Len(store.upserts, 1, "upserts = %d, want 1", len(store.upserts))
	conv := store.upserts[0]
	c.False(conv.Level != "conversation" || conv.PromptVersion != SummaryPromptVersion || conv.OrdinalFrom != 0 || conv.OrdinalTo != 90, "conversation row = %+v", conv)
}

func TestSummarizerReducesWhenConversationRowShort(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	// Crash between the two upserts: the conversation-level row is
	// current-version but stops at ordinal 50 while the kept chain runs to
	// 90. Coverage, not just version, must gate the skip.
	store.summaries = map[string][]Summary{"c1": {
		{ID: "s0", ConversationID: "c1", Level: "segment", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
			Title: "one", Summary: "one body", PromptVersion: SummaryPromptVersion},
		{ID: "s1", ConversationID: "c1", Level: "segment", Seq: 1, OrdinalFrom: 51, OrdinalTo: 90,
			Title: "two", Summary: "two body", PromptVersion: SummaryPromptVersion},
		{ID: "c-row", ConversationID: "c1", Level: "conversation", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
			Title: "partial", Summary: "partial story", PromptVersion: SummaryPromptVersion},
	}}
	store.msgs = map[string][]Message{"c1": {summarizerToolResult("c1", 91)}}
	comp := summarizerCompleter("m", "TITLE: all\n\nwhole story")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Len(comp.calls, 1, "Complete calls = %d, want 1 (reduce)", len(comp.calls))
	c.Eq(summaryReducePrompt, comp.calls[0].system, "reduce system prompt =")
	c.Len(store.upserts, 1, "upserts = %d, want 1", len(store.upserts))
	conv := store.upserts[0]
	c.False(conv.Level != "conversation" || conv.OrdinalTo != 90, "conversation row = %+v", conv)
}

func TestSummarizerBackfillBudgetMissingWarns(t *testing.T) {
	c := assert.NewAborting(t)
	// backfill_since armed with no budget key: the Warn must fire and
	// backfill_since must be cleared (budget reads as 0, spend 0 >= 0).
	for _, budget := range []struct{ name, value string }{{"missing", ""}, {"unparseable", "not-a-float"}} {
		store := summarizerStore()
		store.state["backfill_since"] = summarizerEnabledAt.Format(time.RFC3339)
		if budget.value != "" || budget.name == "unparseable" {
			store.state["backfill_budget_usd"] = budget.value
		}
		var buf bytes.Buffer
		s := summarizerWith(SummarizerOptions{Store: store, Completer: summarizerCompleter("m")})
		s.logger = slog.New(slog.NewTextHandler(&buf, nil))
		c.NoError(s.Pass(context.Background()), "%s: Pass", budget.name)
		got := store.state["backfill_since"]
		c.Eq("", got, "%s: backfill_since = %q, want cleared", budget.name, got)
		c.StrContains(buf.String(), "backfill active without backfill_budget_usd", "%s: warn not logged", budget.name)
	}

	// A set, parseable budget with spend under it: no warning, and
	// backfill_since stays armed.
	store := summarizerStore()
	store.state["backfill_since"] = summarizerEnabledAt.Format(time.RFC3339)
	store.state["backfill_budget_usd"] = "5"
	store.state["backfill_spent_usd"] = "1"
	var buf bytes.Buffer
	s := summarizerWith(SummarizerOptions{Store: store, Completer: summarizerCompleter("m")})
	s.logger = slog.New(slog.NewTextHandler(&buf, nil))
	c.NoError(s.Pass(context.Background()), "Pass")
	c.Eq(summarizerEnabledAt.Format(time.RFC3339), store.state["backfill_since"], "backfill_since")
	c.Eq("", buf.String(), "unexpected log output")
}

func TestSummarizerPromptVersionBumpRestarts(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.summaries = map[string][]Summary{"c1": {{
		ID: "s9", ConversationID: "c1", Level: "segment", Seq: 0, OrdinalFrom: 0, OrdinalTo: 50,
		Summary: "stale version", PromptVersion: SummaryPromptVersion - 1,
	}}}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", "hello again"),
		summarizerMsg("c1", 1, "assistant", "starting over"),
	}}
	comp := summarizerCompleter("m", "TITLE: fresh\n\nrestarted body")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	if len(store.deleted) != 1 || store.deleted[0].conversationID != "c1" || store.deleted[0].fromSeq != 0 {
		t.Fatalf("DeleteSegmentsFrom calls = %+v, want [c1 0]", store.deleted)
	}
	if len(store.msgsFrom) != 1 || store.msgsFrom[0].from != 0 {
		t.Fatalf("MessagesFrom = %+v, want from 0", store.msgsFrom)
	}
	c.Len(comp.calls, 1, "Complete calls = %d, want 1", len(comp.calls))
	if !strings.HasPrefix(comp.calls[0].user, "Next part of the conversation:\n") {
		t.Fatalf("restart must not roll a stale story so far: %q", comp.calls[0].user)
	}
	c.Len(store.upserts, 2, "upserts = %d, want 2", len(store.upserts))
	seg := store.upserts[0]
	c.False(seg.Level != "segment" || seg.Seq != 0 || seg.OrdinalFrom != 0 || seg.OrdinalTo != 1, "restarted segment row = %+v", seg)
	if up := store.upserts[1]; up.Level != "conversation" || up.OrdinalFrom != 0 || up.OrdinalTo != 1 {
		t.Fatalf("conversation row = %+v", up)
	}
}

func TestSummarizerFailureRecorded(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1"), summarizerConv("c2")}
	store.msgs = map[string][]Message{
		"c1": {summarizerMsg("c1", 0, "user", "first conversation text")},
		"c2": {summarizerMsg("c2", 0, "user", "second conversation text")},
	}
	comp := summarizerCompleter("m", "TITLE: ok\n\nbody")
	comp.failAt = 0
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Len(store.failures, 1, "failures = %d, want 1", len(store.failures))
	f := store.failures[0]
	c.False(f.conversationID != "c1" || f.promptVersion != SummaryPromptVersion || f.model != "m" || !strings.Contains(f.errText, "completer exploded"), "failure record = %+v", f)
	c.GreaterOrEqual(2, len(store.upserts), "c2 not processed: upserts = %+v", store.upserts)
	for _, up := range store.upserts {
		c.Eq("c2", up.ConversationID, "c1 was not skipped: upsert %+v", up)
	}
}

func TestSummarizerBackfillBudgetStops(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.state["backfill_since"] = summarizerEnabledAt.Format(time.RFC3339)
	store.state["backfill_budget_usd"] = "5"
	store.state["backfill_spent_usd"] = "5"
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 0, "user", "some text")}}
	comp := summarizerCompleter("m", "TITLE: t\n\nbody", "TITLE: all\n\nall")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Eq("", store.state["backfill_since"], "backfill_since")

	// Under budget: backfill_since stays, and a conversation whose last
	// activity predates summaries_enabled_at has its spend accounted.
	store2 := summarizerStore()
	store2.state["backfill_since"] = summarizerEnabledAt.Format(time.RFC3339)
	store2.state["backfill_budget_usd"] = "5"
	store2.state["backfill_spent_usd"] = "4"
	store2.eligible = []ConversationMeta{summarizerConvAt("c1", utcDate(2025, 12, 31))}
	store2.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 0, "user", "backfill text")}}
	comp2 := summarizerCompleter("m", "TITLE: t\n\nbody")
	c.NoError(summarizerWith(SummarizerOptions{Store: store2, Completer: comp2}).Pass(context.Background()), "Pass")
	c.Eq(summarizerEnabledAt.Format(time.RFC3339), store2.state["backfill_since"], "backfill_since")
	spent, err := strconv.ParseFloat(store2.state["backfill_spent_usd"], 64)
	c.False(err != nil || math.Abs(spent-4.05) > 1e-9, "backfill_spent_usd = %v (err %v), want 4.05", spent, err)
}

func TestSummarizerParsesTitle(t *testing.T) {
	c := assert.NewAborting(t)
	title, body := parseSummaryOutput("TITLE: Login fix\n\nFixed the login flow by resetting the OAuth gate.")
	c.False(title != "Login fix" || body != "Fixed the login flow by resetting the OAuth gate.", "titled parse = %q / %q", title, body)
	title, body = parseSummaryOutput("TITLE:   spaced title \n\nbody")
	c.False(title != "spaced title" || body != "body", "trimmed parse = %q / %q", title, body)
	long := strings.Repeat("x", 100)
	title, body = parseSummaryOutput(long)
	c.False(title != strings.Repeat("x", 80) || body != long, "untitled parse = %q / %q", title, body)
	if title, body = parseSummaryOutput(""); title != "" || body != "" {
		t.Fatalf("empty parse = %q / %q", title, body)
	}
}

func TestSummarizerFailsClosedWhenMarkErrors(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1"), summarizerConv("c2")}
	store.msgs = map[string][]Message{
		"c1": {summarizerMsg("c1", 0, "user", "first conversation text")},
		"c2": {summarizerMsg("c2", 0, "user", "second conversation text")},
	}
	store.markErrConv = "c1"
	comp := summarizerCompleter("m", "TITLE: ok\n\nbody")
	c.NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	// The candidate whose mark errored is skipped without summarising or
	// recording a failure; the other candidate is summarised as usual.
	c.EqDeep([]string{"c1", "c2"}, store.marks, "every candidate must be probed")
	c.Empty(store.failures, "an errored mark must not record a summary failure")
	c.Len(comp.calls, 1, "Complete calls = %d, want 1 (only c2)", len(comp.calls))
	c.Len(store.upserts, 2, "upserts = %d, want 2 (c2's segment + conversation row)", len(store.upserts))
	for _, up := range store.upserts {
		c.Eq("c2", up.ConversationID, "the errored conversation must not be summarised: %+v", up)
	}
}

func TestSummarizerPassCarriesConversationKeySelection(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	conv := summarizerConv("c1")
	conv.OwnerUserID = "owner-1"
	conv.KeyName = "acme"
	store.eligible = []ConversationMeta{conv}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", "hello"),
	}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	c.Require().NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Eq("openrouter/sum-model", store.lastEligibleOpts.Model, "EligibleForSummary model")
	c.Eq("openrouter", store.lastEligibleOpts.Provider, "EligibleForSummary provider")
	c.Require().Len(comp.calls, 1, "Complete calls")
	c.True(comp.ctxSelOK[0], "completer context carries a selection")
	c.Eq("owner-1", comp.ctxOwners[0], "selection owner")
	c.Eq("acme", comp.ctxSels[0]["openrouter"], "selection key name for the summary provider")
}

func TestSummarizerKeyFailureBlocksKeyAndIsNotAFailure(t *testing.T) {
	c := assert.NewAborting(t)
	now := utcDate(2026, 3, 4)
	store := summarizerStore()
	conv := summarizerConv("c1")
	conv.OwnerUserID = "owner-1"
	conv.KeyName = "acme"
	store.eligible = []ConversationMeta{conv}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", "hello"),
	}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	comp.failErr = &KeyUnavailableError{Provider: "openrouter", Name: "acme", Err: errors.New("revoked")}
	s := summarizerWith(SummarizerOptions{Store: store, Completer: comp, Now: func() time.Time { return now }})
	c.Require().NoError(s.Pass(context.Background()), "Pass")
	c.Empty(store.failures, "a key failure must not count as a summary failure")
	c.Require().Len(store.blocks, 1, "one key block recorded")
	b := store.blocks[0]
	c.Eq("owner-1", b.owner, "blocked owner")
	c.Eq("openrouter", b.provider, "blocked provider")
	c.Eq("acme", b.name, "blocked key name")
	c.Eq(now.Add(time.Hour).UTC(), b.until.UTC(), "blocked for one hour")
}

func TestSummarizerKeyFailureWithoutErrorNameUsesConversationKey(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	conv := summarizerConv("c1")
	conv.OwnerUserID = "owner-1"
	conv.KeyName = "acme"
	store.eligible = []ConversationMeta{conv}
	store.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 0, "user", "hello")}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	comp.failErr = &KeyUnavailableError{Provider: "openrouter", Err: errors.New("revoked")}
	c.Require().NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Require().Len(store.blocks, 1, "blocked key")
	c.Eq("acme", store.blocks[0].name, "conversation's key name fills a nameless failure")
}

func TestSummarizerSkipsQuietlyForErrSummarySkipped(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	store.eligible = []ConversationMeta{summarizerConv("c1")}
	store.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 0, "user", "hello")}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	comp.failErr = ErrSummarySkipped
	c.Require().NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Empty(store.failures, "a skipped summary is not a failure")
	c.Empty(store.blocks, "a skipped summary records no key block")
}

func TestSummarizerUpstream401BlocksTheConversationKey(t *testing.T) {
	c := assert.NewAborting(t)
	now := utcDate(2026, 3, 4)
	store := summarizerStore()
	conv := summarizerConv("c1")
	conv.OwnerUserID = "owner-1"
	conv.KeyName = "acme"
	store.eligible = []ConversationMeta{conv}
	store.msgs = map[string][]Message{"c1": {
		summarizerMsg("c1", 0, "user", "hello"),
	}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	comp.failErr = stubHTTPStatusError{status: 401}
	s := summarizerWith(SummarizerOptions{Store: store, Completer: comp, Now: func() time.Time { return now }})
	c.Require().NoError(s.Pass(context.Background()), "Pass")
	c.Empty(store.failures, "an upstream 401 must not count as a summary failure")
	c.Require().Len(store.blocks, 1, "one key block recorded")
	c.Eq("owner-1", store.blocks[0].owner, "blocked owner")
	c.Eq("openrouter", store.blocks[0].provider, "blocked provider")
	c.Eq("acme", store.blocks[0].name, "the conversation's key is blocked")
	c.Eq(now.Add(time.Hour).UTC(), store.blocks[0].until.UTC(), "blocked for one hour")
}

func TestSummarizerOpenBreakerBlocksForKeyDuration(t *testing.T) {
	c := assert.NewAborting(t)
	now := utcDate(2026, 3, 4)
	store := summarizerStore()
	conv := summarizerConv("c1")
	conv.OwnerUserID = "owner-1"
	conv.KeyName = "acme"
	store.eligible = []ConversationMeta{conv}
	store.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 0, "user", "hello")}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	comp.failErr = &KeyUnavailableError{Provider: "openrouter", Name: "acme", BlockFor: 5 * time.Minute, Err: errors.New("breaker open")}
	s := summarizerWith(SummarizerOptions{Store: store, Completer: comp, Now: func() time.Time { return now }})
	c.Require().NoError(s.Pass(context.Background()), "Pass")
	c.Empty(store.failures, "an open breaker counts no summary failure")
	c.Require().Len(store.blocks, 1, "one block")
	c.Eq(now.Add(5*time.Minute).UTC(), store.blocks[0].until.UTC(), "blocked for the error's five-minute duration")
}

func TestSummarizerOwnerlessKeyFailureRecordsAFailure(t *testing.T) {
	c := assert.NewAborting(t)
	store := summarizerStore()
	conv := summarizerConv("c1")
	conv.OwnerUserID = ""
	conv.KeyName = "central"
	store.eligible = []ConversationMeta{conv}
	store.msgs = map[string][]Message{"c1": {summarizerMsg("c1", 0, "user", "hello")}}
	comp := summarizerCompleter("openrouter/sum-model", "TITLE: t\n\nbody")
	comp.failErr = &KeyUnavailableError{Provider: "openrouter", Name: "central", Err: errors.New("no central")}
	c.Require().NoError(summarizerWith(SummarizerOptions{Store: store, Completer: comp}).Pass(context.Background()), "Pass")
	c.Empty(store.blocks, "no block row is possible for an ownerless conversation")
	c.Require().Len(store.failures, 1, "the failure is counted so the row ages out")
}
