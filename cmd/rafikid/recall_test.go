// SPDX-License-Identifier: Apache-2.0

package main

// Unit tests for the daemon's recall wiring: the caller binding (scope and
// memory-owner rules), the runtime assembly (the typed-nil trap), the context
// and tree renderers, and the summarizer completer's entrypoint contract.
// DB-backed coverage — the completer's capture entrypoint — uses scratchPool
// and skips without RAFIKI_TEST_DSN, like every other DB-gated test here.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/embed"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/llm/llmtest"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providerkeysdb"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// fakeSender records the last request and answers with a fixed reply — the
// llm.Sender a test client routes through instead of a real provider.
type fakeSender struct {
	got   *msg.Request
	reply *msg.Response
}

func (s *fakeSender) Send(_ context.Context, req *msg.Request, _ msg.EncodeOptions) (*msg.Response, error) {
	s.got = req
	if s.reply != nil {
		return s.reply, nil
	}
	return &msg.Response{}, nil
}

func (s *fakeSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	resp, err := s.Send(ctx, req, opts)
	if err != nil {
		return nil, err
	}
	return llmtest.NewDecoder(llmtest.Events(resp)), nil
}

// fakeRecallStore answers only the calls a test wires; anything else panics
// through the embedded nil interface, which keeps the fake small.
type fakeRecallStore struct {
	recall.Store

	searchScope recall.Scope
	searchOwner string
	searchHits  []recall.Hit
	searchQuery recall.SearchQuery

	window   recall.Window
	messages []recall.Message
	msgFrom  int
	msgTo    int

	memories          []recall.Memory
	memory            recall.Memory
	getOwner, getPath string
	treeOpts          recall.TreeOpts
	putOpts           recall.PutOpts
	putMemory         recall.Memory
	putOwner          string
	putWriter         recall.Writer
}

func (f *fakeRecallStore) SearchPaths(context.Context, recall.SearchQuery) ([]recall.Hit, error) {
	return nil, nil
}

func (f *fakeRecallStore) SearchBM25(ctx context.Context, q recall.SearchQuery, src recall.Source) ([]recall.Hit, error) {
	f.searchQuery = q
	f.searchScope = q.Scope
	f.searchOwner = q.MemoryOwner
	// The same fail-closed contract recalldb implements: an invalid scope
	// admits nothing, before any other work.
	if !q.Scope.Valid() {
		return nil, recall.ErrInvalidScope
	}
	return f.searchHits, nil
}

func (f *fakeRecallStore) PutMemory(ctx context.Context, ownerUserID string, m recall.Memory, o recall.PutOpts) (recall.Memory, error) {
	f.putOwner, f.putWriter = ownerUserID, o.Writer
	f.putOpts, f.putMemory = o, m
	m.ID = "m-id"
	return m, nil
}

func (f *fakeRecallStore) Window(ctx context.Context, scope recall.Scope, id string) (recall.Window, error) {
	return f.window, nil
}

func (f *fakeRecallStore) Messages(ctx context.Context, scope recall.Scope, conversationID string, fromOrdinal, toOrdinal int) ([]recall.Message, error) {
	f.msgFrom = fromOrdinal
	f.msgTo = toOrdinal
	return f.messages, nil
}

func (f *fakeRecallStore) GetMemory(_ context.Context, owner, path string) (recall.Memory, error) {
	f.getOwner, f.getPath = owner, path
	return f.memory, nil
}

func (f *fakeRecallStore) MemoryTreeOutline(_ context.Context, _, _ string, depth int) ([]recall.Memory, int, error) {
	f.treeOpts = recall.TreeOpts{Depth: depth, OmitBody: true}
	out := append([]recall.Memory(nil), f.memories...)
	for i := range out {
		out[i].Body, _, _ = strings.Cut(out[i].Body, "\n")
	}
	return out, len(out), nil
}

// bindingWith wires a controller whose recall runtime is backed by st — the
// shape startRecall leaves behind on a daemon with a database.
func bindingWith(st recall.Store, owner users.Identity) *recallBinding {
	c := &Controller{recall: &recallRuntime{st: st}}
	actor := recall.Actor{}
	if owner.UserID != "" {
		actor = recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner.UserID}
	}
	return makeRecallBinding(c, owner, actor, false)
}

func TestRecallBindingScopeFromIdentity(t *testing.T) {
	c := assert.NewAborting(t)
	admin := bindingWith(&fakeRecallStore{}, users.Identity{UserID: "u-admin", IsAdmin: true})
	c.Eq((recall.Scope{All: true}), admin.scope, "admin scope")
	user := bindingWith(&fakeRecallStore{}, users.Identity{UserID: "u-bob"})
	c.Eq((recall.Scope{OwnerUserID: "u-bob"}), user.scope, "user scope")
	anon := bindingWith(&fakeRecallStore{}, users.Identity{})
	c.Eq((recall.Scope{}), anon.scope, "anonymous scope")

	// The zero scope must reach the store and be refused there — the binding
	// degrades exactly like newMCPConversationReader's deny-all Scope, and
	// recall.Search surfaces the store's ErrInvalidScope.
	fs := &fakeRecallStore{}
	_, err := bindingWith(fs, users.Identity{}).Recall(t.Context(), toolsRecallQuery("ghosts"))
	c.ErrorIs(err, recall.ErrInvalidScope, "zero-scope Recall error")
	c.Eq((recall.Scope{}), fs.searchScope, "store saw scope")
}

// toolsRecallQuery builds the tool-facing query shape the recall tool sends.
func toolsRecallQuery(text string) tools.RecallQuery {
	return tools.RecallQuery{Query: text}
}

func TestRecallBindingMemoryOwnerAlwaysCaller(t *testing.T) {
	c := assert.NewAborting(t)
	fs := &fakeRecallStore{}
	b := bindingWith(fs, users.Identity{UserID: "u-admin", IsAdmin: true})
	if _, err := b.Recall(t.Context(), toolsRecallQuery("x")); err != nil {
		t.Fatalf("Recall: %v", err)
	}
	c.Eq("u-admin", fs.searchOwner, "search MemoryOwner")
	_, err := b.MemoryPutOpts(t.Context(), "proj.r.note", "body", nil, nil, recall.PutOpts{})
	c.NoError(err, "MemoryPut")
	c.Eq("u-admin", fs.putOwner, "PutMemory owner")
}

func TestRecallBindingRecordsMemoryWriter(t *testing.T) {
	c := assert.NewAborting(t)
	fs := &fakeRecallStore{}
	ctrl := &Controller{recall: &recallRuntime{st: fs}}
	b := newRecallBinding(ctrl, users.Identity{UserID: "u-owner"}, "c_Writer")
	ctx := context.WithValue(t.Context(), tools.ConversationIDKey{}, "conv-id")
	_, err := b.MemoryPutOpts(ctx, "proj.note", "body", nil, nil, recall.PutOpts{})
	c.NoError(err, "put")
	c.Eq(recall.Writer{ChildID: "c_Writer", ConversationID: "conv-id"}, fs.putWriter, "writer from binding and context")
}

func TestRecallBindingNilWhenDisabled(t *testing.T) {
	c := &Controller{} // a DB-less daemon: startRecall never ran
	rb := newRecallBinding(c, users.Identity{UserID: "u-alice"}, "c_alice")
	// The interface itself must be nil — a typed-nil *recallBinding here would
	// defeat every recall blueprint's decline.
	assert.NewAborting(t).Nil(rb, "newRecallBinding on a nil recall runtime")
}

// TestRecallWiring runs the wiring tests whose pinned names do not contain
// the verify pattern ('TestRecall|TestMCPFace' — an UNANCHORED substring
// match): TestStartRecall* and TestLLMCompleter* would otherwise silently
// skip inside the gate. Same shim rule as the other pinned-name suites; the
// subtests call the bodies directly.
func TestRecallWiring(t *testing.T) {
	t.Run("start-recall-no-config-leaves-interfaces-nil", TestStartRecallNoConfigLeavesInterfacesNil)
	t.Run("start-recall-no-pool-disables", TestStartRecallNoPoolDisables)
	t.Run("llm-completer-uses-summary-entrypoint", TestLLMCompleterUsesSummaryEntrypoint)
	t.Run("llm-completer-resolves-catalog-model", TestLLMCompleterResolvesCatalogModel)
	t.Run("llm-completer-completion-cost-fallback", TestLLMCompleterCompletionCostFallback)
	t.Run("llm-completer-prices-responses-model", TestLLMCompleterPricesResponsesModelByCatalogID)
}

func TestStartRecallNoConfigLeavesInterfacesNil(t *testing.T) {
	c := assert.NewAborting(t)
	// bothCaps is a database with both extensions — what the test database
	// has, and what this test's assertions assume.
	bothCaps := recallCaps{textsearch: true, vector: true}
	rt := buildRecallRuntime(nil, &providers.Set{}, nil, discardLogger(), bothCaps)
	c.NotNil(rt.st, "store must always be built when a pool exists")
	c.NotNil(rt.indexer, "indexer must always be built; it runs BM25-only without an embedder")
	c.False(rt.searchOff, "searchOff with pg_textsearch installed")
	c.Nil(rt.emb, "embedder")
	c.Nil(rt.sums, "summarizer")
	c.Eq("", rt.summaryModel, "summaryModel")

	// The positive branch: both configs present and a client to complete on
	// materialize both — proving the nil above is a branch decision, not an
	// accident of the constructor.
	sender := &fakeSender{}
	client, err := llm.NewClient(llm.WithProviderSender("anthropic", sender), llm.WithDefaultModel("claude-haiku-4-5"))
	c.NoError(err, "llm.NewClient")
	prov := &providers.Set{
		Embeddings: &providers.EmbeddingsConfig{URL: "http://127.0.0.1:1/v1/embeddings", Model: "emb-1", Dimensions: 8},
		Summaries:  &providers.SummariesConfig{Model: "claude-haiku-4-5", MaxSegmentTokens: 9000},
	}
	rt = buildRecallRuntime(nil, prov, client, discardLogger(), bothCaps)
	c.NotNil(rt.emb, "[embeddings] config must build the embedder")
	c.NotNil(rt.sums, "[summaries] config with a client must build the summarizer")
	c.Eq("claude-haiku-4-5", rt.summaryModel, "summaryModel")

	// Summaries configured but no client: the completer is what the
	// summarizer drives, so without one the pass stays off — windowing and
	// memories are client-free and still run.
	rt = buildRecallRuntime(nil, prov, nil, discardLogger(), bothCaps)
	c.Nil(rt.sums, "summarizer built without an llm client")
}

func TestStartRecallNoPoolDisables(t *testing.T) {
	c := &Controller{}
	startRecall(t.Context(), c, nil, &providers.Set{}, nil, discardLogger())
	assert.NewAborting(t).Nil(c.recall, "startRecall without a pool wired")
}

func TestRecallContextWindowRendersNeighbours(t *testing.T) {
	c := assert.NewCollecting(t)
	msg := func(ord int, role, text string) recall.Message {
		return recall.Message{
			ConversationID: "c1", Ordinal: ord, Role: role,
			Content: []byte(`[{"type":"text","text":"` + text + `"}]`),
		}
	}
	fs := &fakeRecallStore{
		window: recall.Window{ID: "w1", ConversationID: "c1", OrdinalFrom: 10, OrdinalTo: 12},
		messages: []recall.Message{
			msg(9, "user", "before question"),
			msg(10, "assistant", "span answer"),
			msg(11, "user", "follow-up"),
			msg(12, "assistant", "closing"),
		},
	}
	b := bindingWith(fs, users.Identity{UserID: "u-bob"})
	out, err := b.Context(t.Context(), "w:w1", 1, 2, 8000)
	c.Require().NoError(err, "Context")
	// before=1, after=2 around ordinals 10..12: the window asks for 9..14.
	if fs.msgFrom != 9 || fs.msgTo != 14 {
		t.Fatalf("Messages range = %d..%d, want 9..14", fs.msgFrom, fs.msgTo)
	}
	for _, want := range []string{"#9 user: before question", "#10 assistant: span answer", "#12 assistant: closing"} {
		c.StrContains(out, want, "context output missing")
	}

	// The summary shape: id, conversation name, ordinals, title, body.
	summaryStore := &fakeRecallStoreWithConversation{summary: recall.Summary{
		ID: "s1", ConversationID: "c1", OrdinalFrom: 2, OrdinalTo: 9,
		Title: "A title", Summary: "A body",
	}}
	sb := bindingWith(summaryStore, users.Identity{UserID: "u-bob"})
	out, err = sb.Context(t.Context(), "s:s1", 0, 0, 8000)
	c.Require().NoError(err, "summary Context")
	for _, want := range []string{"conversation c1 · A conversation", "ordinals 2-9", "A title", "A body"} {
		c.StrContains(out, want, "summary context missing")
	}
}

// fakeRecallStoreWithConversation adds the Conversation lookup the summary
// context path needs (the summary row carries no name of its own).
type fakeRecallStoreWithConversation struct {
	fakeRecallStore
	summary recall.Summary
}

func (f *fakeRecallStoreWithConversation) Summary(ctx context.Context, scope recall.Scope, id string) (recall.Summary, error) {
	return f.summary, nil
}

func (f *fakeRecallStoreWithConversation) Conversation(ctx context.Context, scope recall.Scope, conversationID string) (recall.ConversationMeta, error) {
	return recall.ConversationMeta{ID: conversationID, Name: "A conversation"}, nil
}

func TestMemoryTreeToolNeverReturnsBodies(t *testing.T) {
	c := assert.NewAborting(t)
	b := bindingWith(&fakeRecallStore{}, users.Identity{UserID: "u-bob"})
	fs := b.st.(*fakeRecallStore)
	fs.memories = []recall.Memory{{Path: "child.old.note", Body: "first\nsecond", Size: 12, Version: 2}}
	tool, err := tools.MemoryTreeBlueprint{}.Materialize(tools.ToolOpts{Recall: b})
	c.NoError(err, "materialize")
	out, err := tool.Execute(t.Context(), tools.ToolInput(`{"path":"child","depth":2}`))
	c.NoError(err, "execute")
	c.EqDeep(recall.TreeOpts{Depth: 2, OmitBody: true}, fs.treeOpts, "outline requested from store")
	c.Eq("child.old.note (12 bytes, v2): first", out.Text, "only the first line is shown")
}

func TestMemoryReadLineRange(t *testing.T) {
	c := assert.NewAborting(t)
	fs := &fakeRecallStore{memory: recall.Memory{Body: "one\ntwo\n\nfour\n"}}
	b := bindingWith(fs, users.Identity{UserID: "u-bob"})
	read, err := b.MemoryRead(t.Context(), "child.old.note", 2, 2)
	c.NoError(err, "read range")
	c.Eq("     2\ttwo\n     3\t\n(lines 2-3 of 4)", read, "numbered range with trailer")
	c.Eq([2]string{"u-bob", "child.old.note"}, [2]string{fs.getOwner, fs.getPath}, "owner and legacy key reach GetMemory")
	read, err = b.MemoryRead(t.Context(), "child.old.note", 0, 0)
	c.NoError(err, "read defaults")
	c.Eq("     1\tone\n     2\ttwo\n     3\t\n     4\tfour", read, "whole body with real lines only")
	read, err = b.MemoryRead(t.Context(), "child.old.note", 5, 2)
	c.NoError(err)
	c.Eq("(line offset 5 out of range; 4 lines total)", read)
	fs.memory.Body = strings.Repeat("line\n", 201)
	read, err = b.MemoryRead(t.Context(), "child.old.note", 0, 0)
	c.NoError(err, "read default limit")
	c.StrContains(read, "   200\tline\n(lines 1-200 of 201)", "default limit trailer")
	fs.memory.Body = ""
	read, err = b.MemoryRead(t.Context(), "child.old.note", 0, 0)
	c.NoError(err, "read empty body")
	c.Eq("(empty memory)", read)
}

func TestRecallMemoryBindingOptions(t *testing.T) {
	c := assert.NewAborting(t)
	fs := &fakeRecallStore{}
	b := newRecallBinding(&Controller{recall: &recallRuntime{st: fs}}, users.Identity{UserID: "u-bob"}, "c_Writer")
	when := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var createOnly int64
	_, err := b.MemoryPutOpts(t.Context(), "proj.note", "body", nil, &when, recall.PutOpts{ExpectVersion: &createOnly})
	c.NoError(err, "put options")
	c.Eq(&createOnly, fs.putOpts.ExpectVersion, "version passed to store")
	c.Eq(&when, fs.putMemory.ValidUntil, "expiry passed to store")
	c.Eq(recall.Writer{ChildID: "c_Writer"}, fs.putOpts.Writer, "writer with no conversation")
	_, err = b.Recall(t.Context(), tools.RecallQuery{
		Query: "note", Sources: []string{"memory"}, Under: "child.old",
		Meta: json.RawMessage(`{"k":"v"}`), VerifiedSince: &when, ExcludeExpired: true,
	})
	c.NoError(err, "recall options")
	c.Eq("child.old", fs.searchQuery.Under, "legacy prefix reaches search")
	c.Eq(`{"k":"v"}`, string(fs.searchQuery.Meta), "metadata reaches search")
	c.Eq(&when, fs.searchQuery.VerifiedSince, "verification time reaches search")
	c.True(fs.searchQuery.ExcludeExpired, "expiry filter reaches search")
}

var memoryMCPToolNames = []string{
	"memory_append",
	"memory_copy",
	"memory_delete",
	"memory_delete_tree",
	"memory_edit",
	"memory_get",
	"memory_move",
	"memory_paths",
	"memory_put",
	"memory_read",
	"memory_tree",
	"memory_verify",
}

func TestMemoryToolsRegisteredOnMCPFace(t *testing.T) {
	c := assert.NewAborting(t)
	var names []string
	for _, bp := range mcpBlueprints {
		names = append(names, bp.Name())
	}
	for _, name := range memoryMCPToolNames {
		c.Contains(names, name, "MCP face is missing")
	}
}

// TestRecallUnknownSourceNameErrors pins the addendum's strictness: the tool
// layer passes source names through unvalidated, so the binding must refuse
// an unknown one rather than silently dropping the filter.
func TestRecallUnknownSourceNameErrors(t *testing.T) {
	b := bindingWith(&fakeRecallStore{searchHits: []recall.Hit{{ID: "m:1", Source: recall.SourceMemory}}}, users.Identity{UserID: "u-bob"})
	q := toolsRecallQuery("x")
	q.Sources = []string{"memory", "summarry"}
	if _, err := b.Recall(t.Context(), q); err == nil || !strings.Contains(err.Error(), "summarry") {
		t.Fatalf("unknown source error = %v, want it to name the offending source", err)
	}
}

// TestLLMCompleterUsesSummaryEntrypoint is DB-backed because the entrypoint
// is capture metadata — invisible to a sender, written to the conversation
// row. The indexer's candidate queries filter on exactly this value, so this
// is the self-capture-exclusion contract pinned end to end.
func TestLLMCompleterUsesSummaryEntrypoint(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	sender := &fakeSender{reply: &msg.Response{
		Content: []msg.Block{msg.Text{Text: "the summary text"}},
		Model:   "claude-haiku-4-5",
		Usage:   msg.Usage{Input: msg.Ptr(100), Output: msg.Ptr(40)},
	}}
	client, err := llm.NewClient(
		llm.WithProviderSender("anthropic", sender),
		llm.WithStore(pool),
		llm.WithDefaultModel("claude-haiku-4-5"),
		llm.WithLogger(discardLogger()),
	)
	c.NoError(err, "llm.NewClient")
	pricer := insights.Pricer(func(model string) (routing.ModelPricing, bool) {
		return routing.ModelPricing{PromptUSD: 1, CompletionUSD: 2}, true
	})
	comp := &llmCompleter{client: client, model: "claude-haiku-4-5", pricer: pricer}
	got, err := comp.Complete(ctx, "", "summarize this", "the transcript", 1234)
	c.NoError(err, "Complete")
	c.False(got.Text != "the summary text" || got.Model != "claude-haiku-4-5", "completion = %+v", got)
	c.False(got.InputTokens != 100 || got.OutputTokens != 40, "usage = %d/%d, want 100/40 from the response", got.InputTokens, got.OutputTokens)
	// detectCost's arithmetic: input*1 + output*2.
	c.Eq(180, got.CostUSD, "CostUSD")
	c.NotNil(sender.got, "sender saw no request")
	c.Eq(1234, sender.got.MaxTokens, "MaxTokens")
	if sys := sender.got.System; len(sys) == 0 || sys[0].Text != "summarize this" {
		t.Fatalf("system = %+v, want the summarizer prompt", sys)
	}

	// The load-bearing pin: the captured conversation's origin entrypoint.
	var entrypoint string
	c.NoError(pool.QueryRow(ctx,
		`SELECT origin_entrypoint FROM conversations.conversation WHERE origin_entrypoint = $1`,
		recall.SummaryEntrypoint).Scan(&entrypoint), "no conversation captured under %q", recall.SummaryEntrypoint)
	c.Eq(recall.SummaryEntrypoint, entrypoint, "entrypoint =")
}

// TestLLMCompleterResolvesCatalogModel pins the catalog-model resolution the
// completer performs once at construction: the shared catalog indexes
// OpenRouter-NATIVE ids (z-ai/glm-5.3-flash), so a provider-qualified
// [summaries] model (the documented providers.toml shape) must be split
// before any ContextWindow/pricing query — the raw string never matches and
// would silently degrade the segment budget to the unknown-context fallback.
// Rides the TestRecallWiring shim (the pinned name lacks the -run pattern).
func TestLLMCompleterResolvesCatalogModel(t *testing.T) {
	prov := func(models map[string]providers.ModelDecl) *providers.Set {
		return &providers.Set{
			DefaultProvider: "anthropic",
			Providers: map[string]providers.Provider{
				"anthropic":  {Kind: "anthropic", APIKeyEnv: "ANTHROPIC_API_KEY"},
				"openrouter": {Kind: "anthropic-openrouter", APIKeyEnv: "OPENROUTER_API_KEY", Models: models},
			},
		}
	}

	t.Run("provider-qualified id splits to the catalog-native id", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newLLMCompleter(nil, prov(nil), "openrouter/z-ai/glm-5.3-flash", nil)
		ck.Eq("openrouter/z-ai/glm-5.3-flash", c.model, "model")
		ck.Eq("z-ai/glm-5.3-flash", c.catalogModel, "catalogModel")
	})
	t.Run("declared model resolves to the real id", func(t *testing.T) {
		p := prov(map[string]providers.ModelDecl{"glm": {ID: "z-ai/glm-5.3-flash", ContextWindow: 1310720}})
		c := newLLMCompleter(nil, p, "openrouter/glm", nil)
		assert.NewAborting(t).Eq("z-ai/glm-5.3-flash", c.catalogModel, "catalogModel")
	})
	t.Run("bare id resolves against the default provider unchanged", func(t *testing.T) {
		c := newLLMCompleter(nil, prov(nil), "claude-haiku-4-5", nil)
		assert.NewAborting(t).Eq("claude-haiku-4-5", c.catalogModel, "catalogModel")
	})
	t.Run("unknown provider falls back to the raw string", func(t *testing.T) {
		c := newLLMCompleter(nil, prov(nil), "weird/x", nil)
		assert.NewAborting(t).Eq("weird/x", c.catalogModel, "catalogModel")
	})
	t.Run("nil provider set falls back to the raw string", func(t *testing.T) {
		c := newLLMCompleter(nil, nil, "openrouter/z-ai/glm-5.3-flash", nil)
		assert.NewAborting(t).Eq("openrouter/z-ai/glm-5.3-flash", c.catalogModel, "catalogModel")
	})
}

// TestLLMCompleterCompletionCostFallback pins completionCost's fallback: the
// response echoes the serving provider's id, but when that spelling misses the
// catalog the configured model's provider-local id is tried before giving up —
// a summary's cost is never silently zero because the responder spelled the id
// differently than the catalog does. Rides the TestRecallWiring shim.
func TestLLMCompleterCompletionCostFallback(t *testing.T) {
	c := assert.NewAborting(t)
	usage := msg.Usage{Input: msg.Ptr(1000), Output: msg.Ptr(100)}
	known := func(ids ...string) insights.Pricer {
		set := map[string]struct{}{}
		for _, id := range ids {
			set[id] = struct{}{}
		}
		return func(model string) (routing.ModelPricing, bool) {
			if _, ok := set[model]; !ok {
				return routing.ModelPricing{}, false
			}
			return routing.ModelPricing{}, true // zero prices; ok is what the test pins
		}
	}
	// Zero prices make Cost 0 — indistinguishable from a miss. Assert "found"
	// instead: track which id the pricer saw.
	var saw []string
	recorder := func(model string) (routing.ModelPricing, bool) {
		saw = append(saw, model)
		return routing.ModelPricing{}, false
	}
	completionCost(recorder, "echoed-id", "z-ai/glm-5.3-flash", usage)
	c.False(len(saw) != 2 || saw[0] != "echoed-id" || saw[1] != "z-ai/glm-5.3-flash", "pricer saw %v, want [echoed-id z-ai/glm-5.3-flash]", saw)
	saw = nil
	completionCost(recorder, "echoed-id", "echoed-id", usage)
	c.Len(saw, 1, "pricer saw")
	saw = nil
	c.Eq(0, completionCost(known("echoed-id"), "echoed-id", "z-ai/glm-5.3-flash", usage), "cost")
}

// TestLLMCompleterPricesResponsesModelByCatalogID pins the pricer the daemon's
// summarizer is built with — newSummaryCompleter, the only constructor
// buildRecallRuntime uses — and the context window beside it, which now goes
// through the same catalog ids. A [summaries] model on an openai-responses
// provider is priced and sized through Set.CatalogIDs, so a pass records a real
// spend and a real segment budget; the raw lookups they replaced only resolve
// catalog-SHAPED ids, so "gpt-6.1-sol" against an "openai/gpt-6.1-sol" entry
// missed and every summary was recorded free and sized by the unknown window.
// Summaries are not a budget input, so this is reporting rather than
// enforcement — but a zero is indistinguishable from a free model.
//
// DB-backed like its sibling above, because Complete captures a conversation.
// Rides the TestRecallWiring shim.
func TestLLMCompleterPricesResponsesModelByCatalogID(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	cat := seedResponsesCatalog()
	prov := mustParseProviders(t, responsesProvidersTOML)
	sender := &fakeSender{reply: &msg.Response{
		Content: []msg.Block{msg.Text{Text: "the summary text"}},
		Model:   "gpt-6.1-sol", // the provider-local spelling the upstream echoes
		Usage:   msg.Usage{Input: msg.Ptr(1_000_000), Output: msg.Ptr(500_000)},
	}}
	client, err := llm.NewClient(
		llm.WithProviders(prov),
		llm.WithCatalog(cat),
		llm.WithProviderSender("oa", sender),
		llm.WithStore(pool),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")

	comp := newSummaryCompleter(client, prov, "oa/gpt-6.1-sol")
	got, err := comp.Complete(ctx, "", "summarize this", "the transcript", 1024)
	c.Require().NoError(err, "Complete")
	c.Eq("the summary text", got.Text, "Text")
	// $3/1M input for 1M + $15/1M output for 0.5M: the openai/gpt-6.1-sol entry.
	c.LessOrEqual(1e-9, math.Abs(got.CostUSD-10.5), "CostUSD = %v, want 10.5", got.CostUSD)

	// The window comes through the same candidates: the provider-local
	// "gpt-6.1-sol" alone misses, the "openai/gpt-6.1-sol" entry answers.
	tokens, ok := comp.ContextWindow()
	c.True(ok, "ContextWindow missed a Responses-kind model id")
	c.Eq(responsesContextWindow, tokens, "ContextWindow")
	// A model the catalog does not know still reports unknown, never a guess.
	unknown, ok := newSummaryCompleter(client, prov, "oa/no-such-model").ContextWindow()
	c.False(ok, "ContextWindow claimed a window for a model the catalog does not know")
	c.Eq(0, unknown, "ContextWindow for an unknown model")
}

func TestMemoryOutlineBudget(t *testing.T) {
	c := assert.NewAborting(t)
	const base = "p.n (0 bytes, v0): "
	const tail = "; call memory_tree on a narrower path or use memory_paths with a narrow prefix and depth)"
	footer := func(n int, path string) string { return fmt.Sprintf("(%d more memories under %s%s", n, path, tail) }
	longPrefix := strings.Repeat("abcdefghij.", 1000) + "p"
	row := recall.Memory{Path: "p.n"}
	row.Body = strings.Repeat("界", recall.TreeMaxChars-len(base))
	c.Eq(base+row.Body, memoryOutline([]recall.Memory{row}, "p", 1), "exact character boundary needs no footer")
	row.Body += "界"
	c.Eq(footer(1, "p"), memoryOutline([]recall.Memory{row}, "p", 1), "oversized line never sliced")
	// Every line overflows; return only the footer with the full omitted count.
	row.Path = longPrefix + ".n"
	c.Eq(footer(3, longPrefix), memoryOutline([]recall.Memory{row, row, row}, longPrefix, 3))
	// With a shorter prefix, the first line plus the footer exactly fits.
	longPrefix = longPrefix[:9001]
	row.Path = longPrefix + ".n"
	baseLong := longPrefix + ".n (0 bytes, v0): "
	f := footer(2, longPrefix)
	row.Body = strings.Repeat("界", recall.TreeMaxChars-len(baseLong)-1-len(f))
	rows := []recall.Memory{row, row, row}
	got := memoryOutline(rows, longPrefix, len(rows))
	c.Eq(recall.TreeMaxChars, utf8.RuneCountInString(got))
	c.Eq(baseLong+row.Body+"\n"+f, got)
	rows[0].Body += "界"
	c.Eq(footer(3, longPrefix), memoryOutline(rows, longPrefix, len(rows)), "one over budget drops the whole line")
	huge := strings.Repeat("a.", recall.TreeMaxChars/2) + "p"
	got = memoryOutline([]recall.Memory{row, row, row}, huge, 3)
	c.Eq(recall.TreeMaxChars, len(got))
	c.True(strings.HasPrefix(got, "(3 more memories under a."))
	c.True(strings.HasSuffix(got, "..."+tail))
}

func TestMemoryOutlineBudgetKeepsMultipleLines(t *testing.T) {
	c := assert.NewAborting(t)
	// Each row costs 100 characters including its newline, so the
	// rendered previews and omission footer must compete for the budget.
	memories := make([]recall.Memory, 213)
	lines := make([]string, len(memories))
	for i := range memories {
		name := fmt.Sprintf("%03d", i)
		body := strings.Repeat("x", 99-len("p.000 (0 bytes, v0): "))
		memories[i] = recall.Memory{Path: "p." + name, Body: body}
		lines[i] = "p." + name + " (0 bytes, v0): " + body
	}
	const fetched = 201
	got := memoryOutline(memories[:fetched], "p", len(memories))
	chars := utf8.RuneCountInString(got)
	c.True(chars <= recall.TreeMaxChars, fmt.Sprintf("outline uses %d characters, cap is %d", chars, recall.TreeMaxChars))
	out := strings.Split(got, "\n")
	rows, footer := out[:len(out)-1], out[len(out)-1]
	c.True(len(rows) > 1, "outline must keep multiple rows")
	c.True(len(rows) <= fetched, "outline cannot keep more rows than supplied")
	for i, row := range rows {
		c.Eq(lines[i], row, "outline keeps whole rows in order")
	}
	var omitted int
	_, err := fmt.Sscanf(footer, "(%d more memories under p;", &omitted)
	c.NoError(err, "outline ends with an omission footer")
	c.Eq(len(memories), len(rows)+omitted, "count includes rows beyond fetched previews")
}

// summaryTestServer answers one Anthropic message request with valid JSON and
// records the credential header it saw.
func summaryTestServer(t *testing.T, header *string, hits *int, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*hits++
		if header != nil {
			*header = r.Header.Get("X-Api-Key")
		}
		if status == 0 {
			status = http.StatusOK
		}
		if body == "" {
			body = `{"id":"msg_1","type":"message","role":"assistant","model":"m-summary","content":[{"type":"text","text":"the summary"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestSummaryCompleterSpendsTheConversationKey is the summary path with a
// client built by the test: SourceFromContext resolves the selection the
// Summarizer stores on the context, and the request carries that key.
func TestSummaryCompleterSpendsTheConversationKey(t *testing.T) {
	c := assert.NewAborting(t)
	var header string
	hits := 0
	srv := summaryTestServer(t, &header, &hits, 0, "")
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "acme", "sk-user-acme-123456", false)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"anthropic": "acme"})
	got, err := comp.Complete(ctx, "owner-1", "system", "user", 512)
	c.Require().NoError(err, "Complete")
	c.Eq("the summary", got.Text, "summary text")
	c.Eq(1, hits, "one request")
	c.Eq("sk-user-acme-123456", header, "the named key was spent")
}

func TestSummaryCompleterEmptyKeyNameUsesOwnersDefault(t *testing.T) {
	c := assert.NewAborting(t)
	var header string
	hits := 0
	srv := summaryTestServer(t, &header, &hits, 0, "")
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "default-key", "sk-default-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"anthropic": ""})
	_, err = comp.Complete(ctx, "owner-1", "system", "user", 512)
	c.Require().NoError(err, "Complete")
	c.Eq("sk-default-123456", header, "the owner's default key was spent")
}

func TestSummaryCompleterNamedKeyNeverFallsBack(t *testing.T) {
	c := assert.NewAborting(t)
	var header string
	hits := 0
	srv := summaryTestServer(t, &header, &hits, 0, "")
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "default-key", "sk-default-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"anthropic": "deleted"})
	_, err = comp.Complete(ctx, "owner-1", "system", "user", 512)
	c.Require().Error(err, "a deleted named key must fail")
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "error %T must be *recall.KeyUnavailableError", err)
	c.Eq("anthropic", keyErr.Provider, "provider")
	c.Eq("deleted", keyErr.Name, "key name")
	c.StrContains(err.Error(), "deleted", "error names the key")
	c.Eq(0, hits, "no request may be sent with another key")
}

func TestSummaryCompleterUpstream401IsAKeyFailure(t *testing.T) {
	c := assert.NewAborting(t)
	var header string
	hits := 0
	srv := summaryTestServer(t, &header, &hits, http.StatusUnauthorized,
		`{"type":"error","error":{"type":"authentication_error","message":"bad key"}}`)
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "acme", "sk-user-acme-123456", false)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"anthropic": "acme"})
	_, err = comp.Complete(ctx, "owner-1", "system", "user", 512)
	c.Require().Error(err, "Complete error")
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "error %T must be *recall.KeyUnavailableError", err)
	c.Eq("anthropic", keyErr.Provider, "provider")
	c.Eq("acme", keyErr.Name, "key name")
	c.Eq(1, hits, "the upstream was contacted once")
}

func TestSummaryCompleterSkipsWithoutAChatGPTLogin(t *testing.T) {
	c := assert.NewAborting(t)
	set := providerKeyTestSet("http://127.0.0.1:0")
	client, err := llm.NewClient(llm.WithProviders(set), llm.WithLogger(discardLogger()))
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "chatgpt/gpt-summary")
	_, err = comp.Complete(context.Background(), "owner-1", "system", "user", 512)
	c.True(errors.Is(err, recall.ErrSummarySkipped), "a ChatGPT summary provider with no owner login skips, got %v", err)
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "the skip is a key-unavailable block so the pending row stops taking a LIMIT slot")
	c.Eq("chatgpt", keyErr.Provider, "provider")
	c.Eq("central", keyErr.Name, "effective key name")
}

func TestSummaryCompleterNoSelectionResolvesCentralOnly(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")
	var header string
	hits := 0
	srv := summaryTestServer(t, &header, &hits, 0, "")
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "acme", "sk-user-acme-123456", false)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	_, err = comp.Complete(context.Background(), "owner-1", "system", "user", 512)
	c.Require().NoError(err, "Complete")
	c.Eq("sk-central-123456", header, "a context with no selection resolves to the central key")
}

// TestBackgroundEmbedKeyResolvesOwnerKeysAndNeverFallsBack pins the embedding
// key rule: an unnamed selection uses the owner's default key, a named key is
// never replaced by the default, central or another account, and an ownerless
// row uses central only.
func TestBackgroundEmbedKeyResolvesOwnerKeysAndNeverFallsBack(t *testing.T) {
	c := assert.NewAborting(t)
	set := providerKeyTestSet("http://127.0.0.1:0")
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "default-key", "sk-default-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	ctx := context.Background()

	resolved, err := keys.backgroundEmbedKey(ctx, "anthropic", "owner-1", "")
	c.Require().NoError(err, "empty name resolves the owner's default")
	c.Eq("sk-default-123456", resolved.Value, "default key value")
	c.Eq("default-key", resolved.Name, "effective key name")

	resolved, err = keys.backgroundEmbedKey(ctx, "anthropic", "owner-1", "deleted")
	c.Require().Error(err, "a deleted named key must fail")
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "error %T must be *recall.KeyUnavailableError", err)
	c.Eq("anthropic", keyErr.Provider, "provider")
	c.Eq("deleted", keyErr.Name, "the deleted key is named, never the default")
	c.Eq("", resolved.Value, "no key value on failure")
	c.StrContains(err.Error(), "deleted", "error names the key")

	t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")
	resolved, err = keys.backgroundEmbedKey(ctx, "anthropic", "", "")
	c.Require().NoError(err, "ownerless resolves central")
	c.Eq("sk-central-123456", resolved.Value, "central key value")
	c.Eq("central", resolved.Name, "central key name")

	t.Setenv("PK_TEST_ANTHROPIC", "")
	resolved, err = keys.backgroundEmbedKey(ctx, "anthropic", "owner-2", "")
	c.Require().NoError(err, "no keys and no central calls the endpoint unauthenticated")
	c.Eq("", resolved.Value, "no credential")
}

// TestBackgroundEmbedClientSendsEachOwnersKey drives the real embeddings
// client with the daemon's per-owner key resolution: two owners in one batch
// produce two requests, each carrying its own key, and a deleted named key
// sends nothing at all.
func TestBackgroundEmbedClientSendsEachOwnersKey(t *testing.T) {
	c := assert.NewAborting(t)
	var auths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auths = append(auths, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	}))
	t.Cleanup(srv.Close)
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "openrouter", "acme", "sk-acme-123456", true)
	store.add("owner-b", "openrouter", "personal", "sk-personal-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	cl := embed.New(providers.EmbeddingsConfig{
		URL: srv.URL, Model: "m", Dimensions: 1, Provider: "openrouter",
	}, nil, keys.backgroundEmbedKey)

	ctxA := providerkeys.WithSelection(context.Background(), "owner-a", providerkeys.Selection{"openrouter": "acme"})
	_, err := cl.Embed(ctxA, []string{"from owner A"})
	c.Require().NoError(err, "owner A embed")
	ctxB := providerkeys.WithSelection(context.Background(), "owner-b", providerkeys.Selection{"openrouter": ""})
	_, err = cl.Embed(ctxB, []string{"from owner B"})
	c.Require().NoError(err, "owner B embed")
	c.Require().Len(auths, 2, "one request per owner")
	c.Eq("Bearer sk-acme-123456", auths[0], "owner A's named key")
	c.Eq("Bearer sk-personal-123456", auths[1], "owner B's default key")

	// A named key that was deleted is never replaced by owner A's default or
	// the central key.
	t.Setenv("PK_TEST_OPENROUTER", "sk-central-123456")
	ctxDeleted := providerkeys.WithSelection(context.Background(), "owner-a", providerkeys.Selection{"openrouter": "deleted"})
	_, err = cl.Embed(ctxDeleted, []string{"must not send"})
	c.Require().Error(err, "deleted named key fails")
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "error %T must be *recall.KeyUnavailableError", err)
	c.Eq("deleted", keyErr.Name, "deleted key named")
	c.Len(auths, 2, "no request may be sent with another key")
}

// fakeSummaryCreds is the slice of providerCreds the summary completer uses
// for a ChatGPT-login provider, plus HasCredential to pin the owner-login
// check.
type fakeSummaryCreds struct {
	has        map[string]bool
	hasErr     error
	tokenCalls int
}

func (f *fakeSummaryCreds) Available() (bool, string) { return true, "" }

func (f *fakeSummaryCreds) TokenSourceFor(owner, provider string) llm.TokenSource {
	f.tokenCalls++
	return llm.StaticToken("sk-chatgpt-stub")
}

func (f *fakeSummaryCreds) ModelFactsFor(_, _ string) llm.ModelFacts { return nil }

func (f *fakeSummaryCreds) HasCredential(_ context.Context, owner, provider string) (bool, error) {
	if f.hasErr != nil {
		return false, f.hasErr
	}
	return f.has[owner+"/"+provider], nil
}

func TestSummaryCompleterChatGPTUsesOwnerLoginWhenPresent(t *testing.T) {
	c := assert.NewAborting(t)
	set := providerKeyTestSet("http://127.0.0.1:0")
	client, err := llm.NewClient(llm.WithProviders(set), llm.WithLogger(discardLogger()))
	c.Require().NoError(err, "llm.NewClient")
	creds := &fakeSummaryCreds{has: map[string]bool{"owner-1/chatgpt": true}}
	comp := newSummaryCompleter(client, set, "chatgpt/gpt-summary", recallDeps{creds: creds, logger: discardLogger()})

	got, skip, err := comp.chatGPTClient(context.Background(), "owner-1")
	c.Require().NoError(err, "chatGPTClient")
	c.False(skip, "an owner with a login is not skipped")
	c.True(got != nil, "a client carrying the owner's login sender is built")
	c.Eq(1, creds.tokenCalls, "the owner's token source was wired into the sender")

	noLogin := &fakeSummaryCreds{has: map[string]bool{}}
	comp = newSummaryCompleter(client, set, "chatgpt/gpt-summary", recallDeps{creds: noLogin, logger: discardLogger()})
	got, skip, err = comp.chatGPTClient(context.Background(), "owner-1")
	c.Require().NoError(err, "chatGPTClient without login")
	c.True(skip, "an owner without a login is skipped quietly")
	c.True(got == nil, "no client is built without a login")
	c.Eq(0, noLogin.tokenCalls, "no sender is built for an owner with no login")
}

func TestSummaryCompleterChatGPTCredentialCheckErrorSkips(t *testing.T) {
	c := assert.NewAborting(t)
	set := providerKeyTestSet("http://127.0.0.1:0")
	client, err := llm.NewClient(llm.WithProviders(set), llm.WithLogger(discardLogger()))
	c.Require().NoError(err, "llm.NewClient")
	creds := &fakeSummaryCreds{hasErr: errors.New("credential store down")}
	comp := newSummaryCompleter(client, set, "chatgpt/gpt-summary", recallDeps{creds: creds, logger: discardLogger()})
	got, skip, err := comp.chatGPTClient(context.Background(), "owner-1")
	c.Require().Error(err, "a credential-store error is transient, not a quiet skip")
	c.False(skip, "not skipped")
	c.True(got == nil, "no client")
	c.False(isKeyBlockFailure(err), "a transient credential-check error must not block the key")
	c.Eq(0, creds.tokenCalls, "no sender is built")
}

// TestRecallSearchWithoutCentralKeyFallsBackToKeyword pins that keyword search
// still works when no key resolves for the query embedding, with no embedding
// request sent.
func TestRecallSearchWithoutAnyKeyFallsBackToKeyword(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("PK_TEST_ANTHROPIC", "")
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.Header.Get("Authorization") != "" {
			t.Error("no key exists, so none may be sent")
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	keys := newProviderKeys(store, func() *providers.Set { return set })
	cl := embed.New(providers.EmbeddingsConfig{
		URL: srv.URL, Model: "m", Dimensions: 1, Provider: "anthropic",
	}, nil, keys.backgroundEmbedKey)
	st := &fakeRecallStore{searchHits: []recall.Hit{{ID: "h1", Source: recall.SourceWindow}}}
	q := recall.SearchQuery{
		Scope:   recall.Scope{OwnerUserID: "owner-1"},
		Text:    "needle",
		Sources: []recall.Source{recall.SourceWindow},
	}
	got, err := recall.Search(context.Background(), st, cl, q, 5)
	c.Require().NoError(err, "keyword search still works when the endpoint refuses")
	c.Require().Len(got, 1, "keyword hits returned")
	c.Eq("h1", got[0].ID, "hit id")
	c.Eq(1, hits, "the configured endpoint is asked once")
}

// TestRecallEmbeddingsProviderWiresUserKeys pins buildRecallRuntime's
// [embeddings] wiring: with provider set the embeddings client resolves user
// keys through it; with provider unset only api_key_env is used and no user
// key reaches the endpoint.
func TestRecallEmbeddingsProviderWiresUserKeys(t *testing.T) {
	c := assert.NewAborting(t)
	var auths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auths = append(auths, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	}))
	t.Cleanup(srv.Close)
	set := providerKeyTestSet(srv.URL)
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "acme", "sk-user-acme-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")

	bothCaps := recallCaps{textsearch: true, vector: true}
	prov := &providers.Set{
		Providers: set.Providers,
		Embeddings: &providers.EmbeddingsConfig{
			URL: srv.URL, APIKeyEnv: "PK_TEST_ANTHROPIC", Model: "m", Dimensions: 1, Provider: "anthropic",
		},
	}
	rt := buildRecallRuntime(nil, prov, nil, discardLogger(), bothCaps, recallDeps{keys: keys})
	c.Require().NotNil(rt.emb, "embedder built")
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"anthropic": "acme"})
	_, err := rt.emb.Embed(ctx, []string{"with provider"})
	c.Require().NoError(err, "embed with provider")
	c.Require().Len(auths, 1, "one request")
	c.Eq("Bearer sk-user-acme-123456", auths[0], "the configured provider's user key is sent")

	// Without provider, the endpoint uses only api_key_env and never the
	// stored user key.
	prov.Embeddings.Provider = ""
	rt = buildRecallRuntime(nil, prov, nil, discardLogger(), bothCaps, recallDeps{keys: keys})
	_, err = rt.emb.Embed(ctx, []string{"without provider"})
	c.Require().NoError(err, "embed without provider")
	c.Require().Len(auths, 2, "second request")
	c.Eq("Bearer sk-central-123456", auths[1], "only api_key_env is used when provider is unset")
}

// backgroundAnthropicServer answers one Anthropic-shaped summary call with the
// chosen status and records the Authorization header and hit count.
func backgroundAnthropicServer(t *testing.T, status int, auths *[]string, hits *int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*hits++
		*auths = append(*auths, r.Header.Get("X-Api-Key"))
		w.Header().Set("Content-Type", "application/json")
		if status != http.StatusOK {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"authentication_error","message":"refused"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"the summary"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func summaryFallbackProvider(aURL, bURL string) *providers.Set {
	return &providers.Set{
		DefaultProvider: "a",
		Providers: map[string]providers.Provider{
			"a": {Name: "a", Kind: providers.KindAnthropic, BaseURL: aURL, APIKeyEnv: "PK_A_CENTRAL", Fallback: []string{"b"}},
			"b": {Name: "b", Kind: providers.KindAnthropic, BaseURL: bURL, APIKeyEnv: "PK_B_CENTRAL"},
		},
	}
}

func summaryBackgroundContext(owner, primaryKey string, convMap map[string]string) context.Context {
	ctx := providerkeys.WithSelection(context.Background(), owner,
		providerkeys.Selection{"a": primaryKey})
	return recall.WithConversationKeys(ctx, convMap, false)
}

func TestSummariesFailOverOnlyCentralToCentral(t *testing.T) {
	for _, tc := range []struct {
		name       string
		convMap    map[string]string
		primaryKey string
	}{
		{"both named", map[string]string{"a": "acme", "b": "acme"}, "acme"},
		{"named primary, central fallback", map[string]string{"a": "acme", "b": "central"}, "acme"},
		{"named primary only", map[string]string{"a": "acme"}, "acme"},
	} {
		for _, failure := range []string{"402", "500", "open-breaker"} {
			t.Run(tc.name+"/"+failure, func(t *testing.T) {
				ck := assert.NewAborting(t)
				aStatus := http.StatusOK
				switch failure {
				case "402":
					aStatus = http.StatusPaymentRequired
				case "500":
					aStatus = http.StatusInternalServerError
				}
				var aAuths, bAuths []string
				aHits, bHits := 0, 0
				srvA := backgroundAnthropicServer(t, aStatus, &aAuths, &aHits)
				srvB := backgroundAnthropicServer(t, http.StatusOK, &bAuths, &bHits)
				set := summaryFallbackProvider(srvA.URL, srvB.URL)
				store := newFakeProviderKeyStore()
				store.add("owner-1", "a", "acme", "sk-a-acme", true)
				store.add("owner-1", "a", "personal", "sk-a-personal", false)
				store.add("owner-1", "b", "acme", "sk-b-acme", true)
				store.add("owner-1", "b", "personal", "sk-b-personal", false)
				keys := newProviderKeys(store, func() *providers.Set { return set })
				t.Setenv("PK_A_CENTRAL", "sk-a-central")
				t.Setenv("PK_B_CENTRAL", "sk-b-central")
				client, err := llm.NewClient(
					llm.WithProviders(set),
					llm.WithKeySource(keys.SourceFromContext()),
					llm.WithBreaker(15*time.Minute),
					llm.WithLogger(discardLogger()),
				)
				ck.Require().NoError(err, "llm.NewClient")
				comp := newSummaryCompleter(client, set, "a/m-summary", recallDeps{keys: keys, logger: discardLogger()})
				if failure == "open-breaker" {
					client.Breakers().For("a", backgroundKeyID("owner-1", "a", "acme")).RecordResult(time.Now(), true)
				}
				_, err = comp.Complete(summaryBackgroundContext("owner-1", tc.primaryKey, tc.convMap), "owner-1", "system", "user", 512)
				ck.Require().Error(err, "the named primary must fail")
				var keyErr *recall.KeyUnavailableError
				switch failure {
				case "402":
					ck.True(errors.As(err, &keyErr), "402 is a key failure, got %v", err)
					ck.Eq("a", keyErr.Provider, "provider")
					ck.Eq("acme", keyErr.Name, "named key")
					ck.Eq(1, aHits, "primary contacted once")
				case "500":
					ck.False(errors.As(err, &keyErr), "a 500 counts as a summary failure, not a key failure")
					ck.Eq(1, aHits, "primary contacted once")
				case "open-breaker":
					ck.True(errors.As(err, &keyErr), "an open breaker blocks, got %v", err)
					ck.Eq("a", keyErr.Provider, "provider")
					ck.Eq("acme", keyErr.Name, "named key")
					ck.Eq(5*time.Minute, keyErr.BlockFor, "five-minute block")
					ck.Eq(0, aHits, "an open breaker sends nothing to the primary")
				}
				ck.Eq(0, bHits, "a named primary must never fail over, so B gets zero requests")
			})
		}
	}

	t.Run("all central fails over", func(t *testing.T) {
		ck := assert.NewAborting(t)
		var aAuths, bAuths []string
		aHits, bHits := 0, 0
		srvA := backgroundAnthropicServer(t, http.StatusInternalServerError, &aAuths, &aHits)
		srvB := backgroundAnthropicServer(t, http.StatusOK, &bAuths, &bHits)
		set := summaryFallbackProvider(srvA.URL, srvB.URL)
		store := newFakeProviderKeyStore()
		keys := newProviderKeys(store, func() *providers.Set { return set })
		t.Setenv("PK_A_CENTRAL", "sk-a-central")
		t.Setenv("PK_B_CENTRAL", "sk-b-central")
		client, err := llm.NewClient(
			llm.WithProviders(set),
			llm.WithKeySource(keys.SourceFromContext()),
			llm.WithBreaker(15*time.Minute),
			llm.WithLogger(discardLogger()),
		)
		ck.Require().NoError(err, "llm.NewClient")
		comp := newSummaryCompleter(client, set, "a/m-summary", recallDeps{keys: keys, logger: discardLogger()})
		got, err := comp.Complete(summaryBackgroundContext("owner-1", "central", map[string]string{"a": "central", "b": "central"}), "owner-1", "system", "user", 512)
		ck.Require().NoError(err, "central to central failover succeeds")
		ck.Eq("the summary", got.Text, "summary text")
		ck.Eq(1, bHits, "fallback B contacted")
		ck.Eq("sk-b-central", bAuths[0], "fallback B spent its central key")
	})

	t.Run("fallback refusal blocks the fallback provider", func(t *testing.T) {
		ck := assert.NewAborting(t)
		var aAuths, bAuths []string
		aHits, bHits := 0, 0
		srvA := backgroundAnthropicServer(t, http.StatusInternalServerError, &aAuths, &aHits)
		srvB := backgroundAnthropicServer(t, http.StatusUnauthorized, &bAuths, &bHits)
		set := summaryFallbackProvider(srvA.URL, srvB.URL)
		store := newFakeProviderKeyStore()
		keys := newProviderKeys(store, func() *providers.Set { return set })
		t.Setenv("PK_A_CENTRAL", "sk-a-central")
		t.Setenv("PK_B_CENTRAL", "sk-b-central")
		client, err := llm.NewClient(
			llm.WithProviders(set),
			llm.WithKeySource(keys.SourceFromContext()),
			llm.WithBreaker(15*time.Minute),
			llm.WithLogger(discardLogger()),
		)
		ck.Require().NoError(err, "llm.NewClient")
		comp := newSummaryCompleter(client, set, "a/m-summary", recallDeps{keys: keys, logger: discardLogger()})
		_, err = comp.Complete(summaryBackgroundContext("owner-1", "central", map[string]string{"a": "central", "b": "central"}), "owner-1", "system", "user", 512)
		ck.Require().Error(err, "fallback 401 fails")
		var keyErr *recall.KeyUnavailableError
		ck.True(errors.As(err, &keyErr), "key failure, got %v", err)
		ck.Eq("b", keyErr.Provider, "the fallback provider that refused")
		ck.Eq("central", keyErr.Name, "its effective key")
		ck.Eq(1, bHits, "B contacted")
	})

	t.Run("fallback missing central key counts a failure", func(t *testing.T) {
		ck := assert.NewAborting(t)
		var aAuths, bAuths []string
		aHits, bHits := 0, 0
		srvA := backgroundAnthropicServer(t, http.StatusInternalServerError, &aAuths, &aHits)
		srvB := backgroundAnthropicServer(t, http.StatusOK, &bAuths, &bHits)
		set := summaryFallbackProvider(srvA.URL, srvB.URL)
		store := newFakeProviderKeyStore()
		keys := newProviderKeys(store, func() *providers.Set { return set })
		t.Setenv("PK_A_CENTRAL", "sk-a-central")
		t.Setenv("PK_B_CENTRAL", "")
		client, err := llm.NewClient(
			llm.WithProviders(set),
			llm.WithKeySource(keys.SourceFromContext()),
			llm.WithBreaker(15*time.Minute),
			llm.WithLogger(discardLogger()),
		)
		ck.Require().NoError(err, "llm.NewClient")
		comp := newSummaryCompleter(client, set, "a/m-summary", recallDeps{keys: keys, logger: discardLogger()})
		_, err = comp.Complete(summaryBackgroundContext("owner-1", "central", map[string]string{"a": "central", "b": "central"}), "owner-1", "system", "user", 512)
		ck.Require().Error(err, "primary failure returned")
		var keyErr *recall.KeyUnavailableError
		ck.False(errors.As(err, &keyErr), "a skipped fallback leaves the primary's ordinary error, not a key block")
		ck.Eq(0, bHits, "no request to B without its central key")
		ck.Eq(1, aHits, "A contacted")
	})
}

func insertRecallUser(t *testing.T, dsnPool *pgxpool.Pool, username string) string {
	t.Helper()
	var id string
	assert.NewAborting(t).NoError(dsnPool.QueryRow(context.Background(),
		`INSERT INTO conversations.users (username, token_sha256) VALUES ($1, $2) RETURNING id::text`,
		username, "tok-"+username).Scan(&id), "insert user")
	return id
}

func optionalUUID(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func insertRecallConversation(t *testing.T, pool *pgxpool.Pool, owner, externalRef, keysJSON string, closed bool) string {
	t.Helper()
	var id string
	var err error
	if keysJSON == "" {
		err = pool.QueryRow(context.Background(), `INSERT INTO conversations.conversation
			(owner_user_id, origin_entrypoint, driven_by, external_ref, closed_at)
			VALUES ($1::uuid, 'claude', 'client', $2, CASE WHEN $3 THEN now() ELSE NULL END)
			RETURNING id::text`, owner, optionalUUID(externalRef), closed).Scan(&id)
	} else {
		err = pool.QueryRow(context.Background(), `INSERT INTO conversations.conversation
			(owner_user_id, origin_entrypoint, driven_by, external_ref, provider_keys, closed_at)
			VALUES ($1::uuid, 'claude', 'client', $2, $3::jsonb, CASE WHEN $4 THEN now() ELSE NULL END)
			RETURNING id::text`, owner, optionalUUID(externalRef), keysJSON, closed).Scan(&id)
	}
	assert.NewAborting(t).NoError(err, "insert conversation")
	return id
}

func insertRecallWindow(t *testing.T, pool *pgxpool.Pool, convID, owner, text string) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `INSERT INTO conversations.conversation_window
		(conversation_id, owner_user_id, seq, ordinal_from, ordinal_to, text, sealed, extractor_version)
		VALUES ($1::uuid, $2::uuid, 0, 0, 0, $3, true, $4)`,
		convID, optionalUUID(owner), text, recall.ExtractorVersion)
	assert.NewAborting(t).NoError(err, "insert window")
}

func insertRecallMessage(t *testing.T, pool *pgxpool.Pool, convID, text string) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `INSERT INTO conversations.conversation_message
		(conversation_id, ordinal, role, content) VALUES ($1::uuid, 0, 'user', $2::jsonb)`,
		convID, fmt.Sprintf(`[{"type":"text","text":%q}]`, text))
	assert.NewAborting(t).NoError(err, "insert message")
}

func insertRecallChild(t *testing.T, pool *pgxpool.Pool, childID, keysJSON string, closed bool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `INSERT INTO conversations.child
		(child_id, kind, status, spawned_at, provider_keys, closed_at)
		VALUES ($1, 'claude', 'exited', now(), $2::jsonb, CASE WHEN $3 THEN now() ELSE NULL END)`,
		childID, keysJSON, closed)
	assert.NewAborting(t).NoError(err, "insert child")
}

// TestRecallBackgroundRequestsUseChildKeyForNewThreadAfterStamp pins stamp
// reach: a child on acme, owner default personal, an earlier stamped
// conversation, then a new thread created with no child change; both its
// embedding and summary requests carry acme, never personal or central.
func TestRecallBackgroundRequestsUseChildKeyForNewThreadAfterStamp(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "recall-reach-owner")
	box, err := secretbox.New(bytes.Repeat([]byte{4}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	_, err = keyStore.Put(ctx, owner, "anthropic", "personal", "sk-personal-123456", true)
	c.Require().NoError(err, "Put personal default")
	_, err = keyStore.Put(ctx, owner, "anthropic", "acme", "sk-acme-123456", false)
	c.Require().NoError(err, "Put acme")
	t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")

	var summaryAuths []string
	summaryHits := 0
	summarySrv := backgroundAnthropicServer(t, http.StatusOK, &summaryAuths, &summaryHits)
	set := providerKeyTestSet(summarySrv.URL)
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })

	childID := "c_recall_reach_child"
	insertRecallChild(t, pool, childID, `{"anthropic":"acme"}`, true)
	first := insertRecallConversation(t, pool, owner, childID, `{"anthropic":"acme"}`, true)
	thread := insertRecallConversation(t, pool, owner, childID+":t-new", "", true)
	insertRecallWindow(t, pool, first, owner, "first text")
	insertRecallWindow(t, pool, thread, owner, "thread text")
	insertRecallMessage(t, pool, first, "first")
	insertRecallMessage(t, pool, thread, "thread")
	st := recalldb.New(pool)
	c.Require().NoError(st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-2*time.Hour).Format(time.RFC3339)), "enabled at")

	items, err := st.PendingEmbeds(ctx, "m-embed", 50, "anthropic")
	c.Require().NoError(err, "PendingEmbeds")
	byID := itemsByIDForTest(items)
	c.Require().NotEmpty(byID, "pending items")
	for id, it := range byID {
		c.Eq("acme", it.KeyName, "embedding item %s resolves acme, never personal", id)
	}

	var embedAuths []string
	embedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		embedAuths = append(embedAuths, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	}))
	t.Cleanup(embedSrv.Close)
	emb := embed.New(providers.EmbeddingsConfig{
		URL: embedSrv.URL, Model: "m-embed", Dimensions: 1, Provider: "anthropic",
	}, nil, keys.backgroundEmbedKey)
	for _, it := range items {
		ictx := providerkeys.WithSelection(ctx, it.OwnerUserID, providerkeys.Selection{"anthropic": it.KeyName})
		_, err := emb.Embed(ictx, []string{it.Text})
		c.Require().NoError(err, "embed item")
	}
	c.Require().Len(embedAuths, len(items), "one embedding request per pending item")
	for _, auth := range embedAuths {
		c.Eq("Bearer sk-acme-123456", auth, "every embedding request carries acme, never personal or central")
	}

	metas, err := st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, recall.EligibleOpts{
		PromptVersion: recall.SummaryPromptVersion, Model: "m-summary", Provider: "anthropic", Limit: 50,
	})
	c.Require().NoError(err, "EligibleForSummary")
	metaByID := map[string]recall.ConversationMeta{}
	for _, m := range metas {
		metaByID[m.ID] = m
	}
	threadMeta, ok := metaByID[thread]
	c.Require().True(ok, "new thread eligible")
	c.Eq("acme", threadMeta.KeyName, "new thread summary key is acme")
	c.Eq("acme", threadMeta.ProviderKeys["anthropic"], "new thread map carried")

	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	sctx := providerkeys.WithSelection(ctx, threadMeta.OwnerUserID, providerkeys.Selection{"anthropic": threadMeta.KeyName})
	sctx = recall.WithConversationKeys(sctx, threadMeta.ProviderKeys, threadMeta.CentralOnly)
	_, err = comp.Complete(sctx, threadMeta.OwnerUserID, "system", "user", 512)
	c.Require().NoError(err, "summary complete")
	c.Require().Len(summaryAuths, 1, "one summary request")
	c.Eq("sk-acme-123456", summaryAuths[0], "the summary request carries acme, never personal or central")
}

func itemsByIDForTest(items []recall.EmbedItem) map[string]recall.EmbedItem {
	out := make(map[string]recall.EmbedItem, len(items))
	for _, it := range items {
		out[it.ID] = it
	}
	return out
}

// TestSummaryEmptyConversationMapUsesOwnerDefault pins the task 3.1
// passthrough claude marker: a user-token session writes {} on a NULL
// conversation row, and its summary uses the owner's default key (then
// central), while a legacy SQL NULL conversation with no child stays central.
func TestSummaryEmptyConversationMapUsesOwnerDefault(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "recall-empty-map-owner")
	box, err := secretbox.New(bytes.Repeat([]byte{5}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	_, err = keyStore.Put(ctx, owner, "anthropic", "personal", "sk-personal-123456", true)
	c.Require().NoError(err, "Put personal default")
	t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")

	var auths []string
	hits := 0
	srv := backgroundAnthropicServer(t, http.StatusOK, &auths, &hits)
	set := providerKeyTestSet(srv.URL)
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })

	empty := insertRecallConversation(t, pool, owner, "", `{}`, true)
	legacy := insertRecallConversation(t, pool, owner, "", "", true)
	insertRecallMessage(t, pool, empty, "empty map message")
	insertRecallMessage(t, pool, legacy, "legacy message")
	st := recalldb.New(pool)
	c.Require().NoError(st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-2*time.Hour).Format(time.RFC3339)), "enabled at")

	metas, err := st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, recall.EligibleOpts{
		PromptVersion: recall.SummaryPromptVersion, Model: "m-summary", Provider: "anthropic", Limit: 50,
	})
	c.Require().NoError(err, "EligibleForSummary")
	metaByID := map[string]recall.ConversationMeta{}
	for _, m := range metas {
		metaByID[m.ID] = m
	}
	emptyMeta, ok := metaByID[empty]
	c.Require().True(ok, "empty map conversation eligible")
	c.Eq("", emptyMeta.KeyName, "empty map names no key: owner default")
	c.False(emptyMeta.CentralOnly, "empty map is not central only")
	legacyMeta, ok := metaByID[legacy]
	c.Require().True(ok, "legacy conversation eligible")
	c.Eq("central", legacyMeta.KeyName, "legacy NULL with no child is central only")

	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
	for _, meta := range []recall.ConversationMeta{emptyMeta, legacyMeta} {
		sctx := providerkeys.WithSelection(ctx, meta.OwnerUserID, providerkeys.Selection{"anthropic": meta.KeyName})
		sctx = recall.WithConversationKeys(sctx, meta.ProviderKeys, meta.CentralOnly)
		_, err := comp.Complete(sctx, meta.OwnerUserID, "system", "user", 512)
		c.Require().NoError(err, "summary complete")
	}
	c.Require().Len(auths, 2, "two summary requests")
	c.Eq("sk-personal-123456", auths[0], "the {} passthrough conversation summarises through the owner's default, not central")
	c.Eq("sk-central-123456", auths[1], "the legacy NULL conversation uses central only")
}

// TestBackgroundEmbedAndSummaryTransientErrorsAreNotKeyBlocks pins that a transient store
// or context error never becomes a one-hour key block: it stays an ordinary
// error (a summary failure, or a pass-stopping embed error).
func TestBackgroundEmbedAndSummaryTransientErrorsAreNotKeyBlocks(t *testing.T) {
	ctx := context.Background()
	set := providerKeyTestSet("http://127.0.0.1:0")

	t.Run("embed key list failure", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.listErr = errors.New("database blip")
		keys := newProviderKeys(store, func() *providers.Set { return set })
		_, err := keys.backgroundEmbedKey(ctx, "anthropic", "owner-1", "")
		ck.Require().Error(err, "list error surfaces")
		var keyErr *recall.KeyUnavailableError
		ck.False(errors.As(err, &keyErr), "a list blip is not a key-unavailable block")
		ck.StrContains(err.Error(), "database blip", "original error visible")
	})

	t.Run("embed key open failure", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.add("owner-1", "anthropic", "acme", "sk-acme-123456", true)
		store.openErr = errors.New("database blip")
		keys := newProviderKeys(store, func() *providers.Set { return set })
		_, err := keys.backgroundEmbedKey(ctx, "anthropic", "owner-1", "acme")
		ck.Require().Error(err, "open error surfaces")
		var keyErr *recall.KeyUnavailableError
		ck.False(errors.As(err, &keyErr), "an open blip is not a key-unavailable block")
	})

	t.Run("embed undecryptable key blocks", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.add("owner-1", "anthropic", "acme", "sk-acme-123456", true)
		store.openErr = providerkeysdb.ErrUndecryptable
		keys := newProviderKeys(store, func() *providers.Set { return set })
		_, err := keys.backgroundEmbedKey(ctx, "anthropic", "owner-1", "acme")
		ck.Require().Error(err, "undecryptable key surfaces")
		var keyErr *recall.KeyUnavailableError
		ck.True(errors.As(err, &keyErr), "an undecryptable key is a definitive key failure")
		ck.Eq("acme", keyErr.Name, "effective key name")
	})

	t.Run("embed no-secrets and corrupt keys block", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"no secrets key", providerkeysdb.ErrNoSecretsKey},
			{"corrupt ciphertext", secretbox.ErrOpen},
		} {
			ck := assert.NewAborting(t)
			store := newFakeProviderKeyStore()
			store.add("owner-1", "anthropic", "acme", "sk-acme-123456", true)
			store.openErr = tc.err
			keys := newProviderKeys(store, func() *providers.Set { return set })
			_, err := keys.backgroundEmbedKey(ctx, "anthropic", "owner-1", "acme")
			ck.Require().Error(err, "%s surfaces", tc.name)
			var keyErr *recall.KeyUnavailableError
			ck.True(errors.As(err, &keyErr), "%s is a definitive key failure", tc.name)
			ck.Eq("acme", keyErr.Name, "effective key name")
		}
	})

	t.Run("summary default lookup failure", func(t *testing.T) {
		ck := assert.NewAborting(t)
		var header string
		hits := 0
		srv := summaryTestServer(t, &header, &hits, 0, "")
		pset := providerKeyTestSet(srv.URL)
		store := newFakeProviderKeyStore()
		store.listErr = errors.New("database blip")
		keys := newProviderKeys(store, func() *providers.Set { return pset })
		client, err := llm.NewClient(
			llm.WithProviders(pset),
			llm.WithKeySource(keys.SourceFromContext()),
			llm.WithLogger(discardLogger()),
		)
		ck.Require().NoError(err, "llm.NewClient")
		comp := newSummaryCompleter(client, pset, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
		sctx := providerkeys.WithSelection(ctx, "owner-1", providerkeys.Selection{"anthropic": ""})
		sctx = recall.WithConversationKeys(sctx, map[string]string{}, false)
		_, err = comp.Complete(sctx, "owner-1", "system", "user", 512)
		ck.Require().Error(err, "list error surfaces")
		var keyErr *recall.KeyUnavailableError
		ck.False(errors.As(err, &keyErr), "a list blip must not be a key-unavailable block")
		ck.Eq(0, hits, "no request sent")
	})

	t.Run("summary key open failure", func(t *testing.T) {
		ck := assert.NewAborting(t)
		var header string
		hits := 0
		srv := summaryTestServer(t, &header, &hits, 0, "")
		pset := providerKeyTestSet(srv.URL)
		store := newFakeProviderKeyStore()
		store.add("owner-1", "anthropic", "acme", "sk-acme-123456", true)
		store.openErr = errors.New("database blip")
		keys := newProviderKeys(store, func() *providers.Set { return pset })
		client, err := llm.NewClient(
			llm.WithProviders(pset),
			llm.WithKeySource(keys.SourceFromContext()),
			llm.WithLogger(discardLogger()),
		)
		ck.Require().NoError(err, "llm.NewClient")
		comp := newSummaryCompleter(client, pset, "anthropic/m-summary", recallDeps{keys: keys, logger: discardLogger()})
		sctx := providerkeys.WithSelection(ctx, "owner-1", providerkeys.Selection{"anthropic": "acme"})
		sctx = recall.WithConversationKeys(sctx, map[string]string{"anthropic": "acme"}, false)
		_, err = comp.Complete(sctx, "owner-1", "system", "user", 512)
		ck.Require().Error(err, "open blip surfaces")
		var keyErr *recall.KeyUnavailableError
		ck.False(errors.As(err, &keyErr), "a store blip must not be a key-unavailable block")
		ck.Eq(0, hits, "no request sent")
	})
}

func TestSummariesOwnerDefaultNamedPrimaryNeverFailsOver(t *testing.T) {
	for _, failure := range []string{"402", "500"} {
		t.Run(failure, func(t *testing.T) {
			c := assert.NewAborting(t)
			status := http.StatusPaymentRequired
			if failure == "500" {
				status = http.StatusInternalServerError
			}
			var aAuths, bAuths []string
			aHits, bHits := 0, 0
			srvA := backgroundAnthropicServer(t, status, &aAuths, &aHits)
			srvB := backgroundAnthropicServer(t, http.StatusOK, &bAuths, &bHits)
			set := summaryFallbackProvider(srvA.URL, srvB.URL)
			store := newFakeProviderKeyStore()
			store.add("owner-1", "a", "personal", "sk-a-personal", true)
			store.add("owner-1", "b", "bpersonal", "sk-b-personal", true)
			keys := newProviderKeys(store, func() *providers.Set { return set })
			t.Setenv("PK_A_CENTRAL", "sk-a-central")
			t.Setenv("PK_B_CENTRAL", "sk-b-central")
			client, err := llm.NewClient(
				llm.WithProviders(set),
				llm.WithKeySource(keys.SourceFromContext()),
				llm.WithBreaker(15*time.Minute),
				llm.WithLogger(discardLogger()),
			)
			c.Require().NoError(err, "llm.NewClient")
			comp := newSummaryCompleter(client, set, "a/m-summary", recallDeps{keys: keys, logger: discardLogger()})
			_, err = comp.Complete(summaryBackgroundContext("owner-1", "", map[string]string{}), "owner-1", "system", "user", 512)
			c.Require().Error(err, "the default-named primary fails")
			var keyErr *recall.KeyUnavailableError
			if failure == "402" {
				c.True(errors.As(err, &keyErr), "402 is a key failure")
				c.Eq("personal", keyErr.Name, "the default key is named")
			} else {
				c.False(errors.As(err, &keyErr), "500 counts a failure")
			}
			c.Eq(1, aHits, "primary contacted")
			c.Eq(0, bHits, "the owner's default makes the primary named, so there is no failover")
		})
	}
}

// TestBackgroundKeySourceGatesProviderSelection pins that a ChatGPT-login
// provider is unavailable when a selection exists and does not name it: a
// named-key background job must not fail over to it and bill the owner's
// subscription. A selection naming it central (or no selection) still allows it.
// Any other provider the selection leaves out gets no credential, which the
// client never fails over with.
func TestBackgroundKeySourceGatesProviderSelection(t *testing.T) {
	c := assert.NewAborting(t)
	set := providerKeyTestSet("http://127.0.0.1:0")
	store := newFakeProviderKeyStore()
	store.add("owner-1", "anthropic", "acme", "sk-acme-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	src := keys.SourceFromContext()
	ctxNamed := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"anthropic": "acme"})
	local, err := src(ctxNamed, "local")
	c.Require().NoError(err, "a provider the selection leaves out")
	c.Eq("", local.Value, "no credential")
	for _, provider := range []string{"chatgpt"} {
		_, err := src(ctxNamed, provider)
		c.Require().Error(err, "provider %s absent from a named selection must be unavailable", provider)
		var keyErr *llm.KeyUnavailableError
		c.True(errors.As(err, &keyErr), "provider %s: %T", provider, err)
		c.Eq(provider, keyErr.Provider, "provider")
		cred, err := src(providerkeys.WithSelection(context.Background(), "owner-1",
			providerkeys.Selection{"anthropic": "acme", provider: "central"}), provider)
		c.Require().NoError(err, "provider %s explicitly selected central is allowed", provider)
		c.Eq("central", cred.ID, "central credential")
		cred, err = src(context.Background(), provider)
		c.Require().NoError(err, "no selection allows provider %s with central", provider)
		c.Eq("central", cred.ID, "central credential")
	}
	cred, err := src(ctxNamed, "anthropic")
	c.Require().NoError(err, "the named provider resolves its key")
	c.Eq("sk-acme-123456", cred.Value, "key value")
}

// TestRecallEmbedIndexerNamedKeyNoSecretsOrCorruptBlocksAndServesOthers pins
// that a stored named key the daemon cannot open (no RAFIKI_SECRETS_KEY, or a
// corrupt ciphertext) blocks that key for an hour instead of failing embedPass
// every tick and starving another user's rows.
func TestRecallEmbedIndexerNamedKeyNoSecretsOrCorruptBlocksAndServesOthers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		noSecrets bool
	}{
		{"no secrets key", true},
		{"corrupt ciphertext", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			pool := scratchPool(t)
			ctx := context.Background()
			ownerA := insertRecallUser(t, pool, "recall-unopenable-a-"+strings.ReplaceAll(tc.name, " ", "-"))
			ownerB := insertRecallUser(t, pool, "recall-unopenable-b-"+strings.ReplaceAll(tc.name, " ", "-"))
			box, err := secretbox.New(bytes.Repeat([]byte{1}, 32))
			c.NoError(err, "secretbox.New")
			writeStore := providerkeysdb.New(pool, box)
			_, err = writeStore.Put(ctx, ownerA, "anthropic", "acme", "sk-acme-123456", true)
			c.Require().NoError(err, "Put acme")
			daemonStore := writeStore
			if tc.noSecrets {
				daemonStore = providerkeysdb.New(pool, nil)
			} else {
				if _, err := pool.Exec(ctx, `UPDATE conversations.provider_key SET sealed = '\x00'::bytea
					WHERE owner_user_id = $1::uuid AND name = 'acme'`, ownerA); err != nil {
					t.Fatalf("corrupt sealed key: %v", err)
				}
			}
			t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")
			var auths []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auths = append(auths, r.Header.Get("Authorization"))
				_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
			}))
			t.Cleanup(srv.Close)
			set := providerKeyTestSet(srv.URL)
			keys := newProviderKeys(daemonStore, func() *providers.Set { return set })
			convA := insertRecallConversation(t, pool, ownerA, "", `{"anthropic":"acme"}`, false)
			convB := insertRecallConversation(t, pool, ownerB, "", `{}`, false)
			insertRecallWindow(t, pool, convA, ownerA, "acme text")
			insertRecallWindow(t, pool, convB, ownerB, "central text")
			st := recalldb.New(pool)
			emb := embed.New(providers.EmbeddingsConfig{
				URL: srv.URL, Model: "m-embed", Dimensions: 1, Provider: "anthropic",
			}, nil, keys.backgroundEmbedKey)
			ix := recall.NewIndexer(recall.IndexerOptions{Store: st, Embedder: emb, Logger: discardLogger()})
			c.Require().NoError(ix.Tick(ctx), "the unopenable key must not fail embedPass")
			c.Require().NoError(ix.Tick(ctx), "the next tick stays clean")
			c.Require().Len(auths, 1, "only the other user's row was embedded")
			c.Eq("Bearer sk-central-123456", auths[0], "the other user's central key")
			var blocks int
			c.Require().NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.provider_key_block
				WHERE owner_user_id = $1::uuid AND provider = 'anthropic' AND name = 'acme' AND blocked_until > now()`,
				ownerA).Scan(&blocks), "count blocks")
			c.Eq(1, blocks, "the unopenable named key is blocked for an hour")
		})
	}
}

// TestSummaryBatchModelKeepsProviderSelection pins that a :batch model suffix
// does not break the summary provider resolution or its selection.
func TestSummaryBatchModelKeepsProviderSelection(t *testing.T) {
	c := assert.NewAborting(t)
	set := providerKeyTestSet("http://127.0.0.1:0")
	store := newFakeProviderKeyStore()
	store.add("owner-1", "openrouter", "acme", "sk-or-acme-123456", true)
	keys := newProviderKeys(store, func() *providers.Set { return set })
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(keys.SourceFromContext()),
		llm.WithLogger(discardLogger()),
	)
	c.Require().NoError(err, "llm.NewClient")
	comp := newSummaryCompleter(client, set, "openrouter/deepseek/deepseek-chat:batch", recallDeps{keys: keys, logger: discardLogger()})
	c.Eq("openrouter", comp.providerName, "provider name from the :batch model")
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"openrouter": "acme"})
	ctx = recall.WithConversationKeys(ctx, map[string]string{"openrouter": "acme"}, false)
	sendCtx, effective, fallbacks, named, err := comp.backgroundContext(ctx)
	c.Require().NoError(err, "backgroundContext")
	c.Eq("acme", effective, "effective key")
	c.True(named, "named primary")
	c.Len(fallbacks, 0, "named primary has no fallback chain")
	ctxOwner, sel, ok := providerkeys.SelectionFrom(sendCtx)
	c.True(ok, "selection context")
	c.Eq("owner-1", ctxOwner, "owner")
	c.Eq("acme", sel["openrouter"], "selection key for the :batch provider")
}
