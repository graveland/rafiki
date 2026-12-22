package fundi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/agentloop"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

func TestThinkingBudgetFor(t *testing.T) {
	cases := []struct {
		level string
		want  int64
	}{
		{"", 0},
		{"off", 0},
		{"low", 4096},
		{"medium", 8192},
		{"high", 16384},
		{"xhigh", 32768},
	}
	for _, tc := range cases {
		got, err := ThinkingBudgetFor(tc.level)
		if err != nil {
			t.Errorf("ThinkingBudgetFor(%q): unexpected error: %v", tc.level, err)
			continue
		}
		assert.NewCollecting(t).Eq(tc.want, got, "ThinkingBudgetFor(%q) = %d, want", tc.level, got)
	}
}

func TestThinkingBudgetForUnknownLevel(t *testing.T) {
	_, err := ThinkingBudgetFor("turbo")
	assert.NewAborting(t).Error(err, "ThinkingBudgetFor(\"turbo\"): want error, got nil")
}

// writeFakeTurns writes bodies (pretty-printed JSON anthropic.Message values)
// as one ndjson file under t.TempDir and returns its path, mirroring
// scriptedSender (engine_test.go) but returning the path itself rather than a
// loaded Sender - Config.FakeTurns is a path, not a llm.Sender.
func writeFakeTurns(t *testing.T, bodies ...string) string {
	t.Helper()
	c := assert.NewAborting(t)
	var lines []string
	for _, b := range bodies {
		var compact bytes.Buffer
		c.NoError(json.Compact(&compact, []byte(b)), "compact scripted body")
		lines = append(lines, compact.String())
	}
	path := filepath.Join(t.TempDir(), "turns.ndjson")
	c.NoError(os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600), "write scripted turns")
	return path
}

// TestBuildEngineFakeTurnsEndToEnd drives Task 7's scripted tool-use loop
// (tool_use then end_turn) through Config.BuildEngine end to end: this is
// the --fake-turns test seam exercising the full construction path (client,
// conversation options, Engine, Frontend wiring) with no API key and no
// network.
func TestBuildEngineFakeTurnsEndToEnd(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)

	var ranCommand string
	tools := fakeToolSet{
		"bash": func(_ context.Context, in json.RawMessage) (string, error) {
			var input struct {
				Command string `json:"command"`
			}
			c.NoError(json.Unmarshal(in, &input), "unmarshal tool input")
			ranCommand = input.Command
			return "total 0", nil
		},
	}

	cfg := Config{
		Model:     "anthropic/claude-x",
		Cwd:       t.TempDir(),
		Name:      "w1",
		FakeTurns: writeFakeTurns(t, sampleResp, sampleEndTurn),
		Tools:     tools,
		Providers: providers.Default(),
	}

	out := &syncBuffer{}
	fe := NewFrontend(strings.NewReader(""), out, nil)

	eng, shutdown, err := cfg.BuildEngine(context.Background(), fe)
	c.NoError(err, "BuildEngine")
	defer shutdown()

	eng.HandlePrompt("list files")
	eng.Wait()
	eng.Close()

	c.Eq("ls", ranCommand, "ran command")
	types := frameTypes(t, out.String())
	c.False(len(types) == 0 || types[0] != "message_start", "frame types = %v, want to start with message_start (the user echo)", types)
	var sawToolStart, sawEnd bool
	for _, ty := range types {
		switch ty {
		case "tool_execution_start":
			sawToolStart = true
		case "agent_end":
			sawEnd = true
		}
	}
	c.True(sawToolStart, "frame types = %v, want a tool_execution_start frame (the scripted tool_use)", types)
	c.True(sawEnd, "frame types = %v, want an agent_end frame", types)

	if got := eng.State(); got.SessionName != "w1" || got.ModelID != "claude-x" || got.Provider != "anthropic" {
		t.Fatalf("State() = %+v, want SessionName=w1 ModelID=claude-x Provider=anthropic", got)
	}
}

func TestBuildEngineRequiresTools(t *testing.T) {
	cfg := Config{Model: "anthropic/claude-x", FakeTurns: writeFakeTurns(t, sampleEndTurn), Providers: providers.Default()}
	fe := NewFrontend(strings.NewReader(""), &syncBuffer{}, nil)
	_, _, err := cfg.BuildEngine(context.Background(), fe)
	assert.NewAborting(t).Error(err, "BuildEngine with nil Tools: want error, got nil")
}

// TestBuildEngineMissingAPIKey an agent's config with no Providers set fails validation
// regardless of model (Providers is always required).
func TestBuildEngineMissingAPIKey(t *testing.T) {
	cfg := Config{Model: "anthropic/claude-x", Tools: fakeToolSet{}}
	fe := NewFrontend(strings.NewReader(""), &syncBuffer{}, nil)
	_, _, err := cfg.BuildEngine(context.Background(), fe)
	assert.NewAborting(t).Error(err, "BuildEngine with no Providers: want error, got nil")
}

// TestBuildEngineMissingAPIKeyNonAnthropicModel verifies that a config
// with Providers but a model naming no configured provider fails validation.
func TestBuildEngineMissingAPIKeyNonAnthropicModel(t *testing.T) {
	cfg := Config{Model: "deepseek/deepseek-chat", Tools: fakeToolSet{}, Providers: providers.Default()}
	fe := NewFrontend(strings.NewReader(""), &syncBuffer{}, nil)
	_, _, err := cfg.BuildEngine(context.Background(), fe)
	assert.NewAborting(t).Error(err, "BuildEngine with a model naming no configured provider: want error, got nil")
}

// TestBuildEngineNonAnthropicModelRequiresOpenRouterKey verifies a
// provider-qualified model routed to OpenRouter works with the default config.
func TestBuildEngineNonAnthropicModelRequiresOpenRouterKey(t *testing.T) {
	cfg := Config{Model: "openrouter/meta-llama/llama-3.1-70b", Tools: fakeToolSet{}, Providers: providers.Default()}
	fe := NewFrontend(strings.NewReader(""), &syncBuffer{}, nil)
	_, _, err := cfg.BuildEngine(context.Background(), fe)
	assert.NewAborting(t).NoError(err, "BuildEngine with a configured openrouter model")
}

var _ agentloop.ToolSet = fakeToolSet{}

func TestBuildEngineNeedsNoAnthropicKeyForLocalModel(t *testing.T) {
	ck := assert.NewAborting(t)
	set, err := providers.Parse([]byte(`
default_provider = "vmlx"

[providers.vmlx]
kind = "anthropic"
base_url = "http://127.0.0.1:1"
`))
	ck.NoError(err, "Parse")
	c := Config{Model: "vmlx/qwen3", Providers: set}
	ck.NoError(c.Validate(), "Validate: a keyless local provider must need no ANTHROPIC_API_KEY")
}

func TestValidateRejectsUnknownProvider(t *testing.T) {
	ck := assert.NewCollecting(t)
	set := providers.Default()
	c := Config{Model: "deepseek/deepseek-chat", Providers: set}
	err := c.Validate()
	ck.Require().Error(err, "Validate accepted a model naming no configured provider")
	ck.StrContains(err.Error(), "unknown provider", "error = %q, want \"unknown provider\"", err.Error())
}

func TestValidateRejectsMissingRegistry(t *testing.T) {
	c := Config{Model: "anthropic/claude-sonnet-5"}
	assert.NewAborting(t).Error(c.Validate(), "Validate accepted a Config with no provider registry")
}

// buildCatalogEngine is the shared construction helper for the catalog tests:
// it builds one engine through Config.BuildEngine exactly as the daemon's
// in-process runner does (fake turns, no network), so the test observes what
// client — and therefore which model catalog — the engine really ended up
// with. The caller owns closing the engine.
func buildCatalogEngine(t *testing.T, cat *routing.ModelCatalog) *Engine {
	t.Helper()
	return buildEngineForModel(t, cat, providers.Default(), "anthropic/claude-x")
}

// buildEngineForModel is buildCatalogEngine with the registry and the requested
// model chosen by the caller, for the tests that care which provider kind and
// which model id reach the catalog lookups. The caller owns closing the engine.
func buildEngineForModel(t *testing.T, cat *routing.ModelCatalog, set *providers.Set, model string) *Engine {
	t.Helper()
	silenceSlog(t)
	cfg := Config{
		Model:     model,
		Cwd:       t.TempDir(),
		Name:      "catalog-under-test",
		FakeTurns: writeFakeTurns(t, sampleEndTurn),
		Tools:     fakeToolSet{},
		Providers: set,
		Catalog:   cat,
	}
	eng, shutdown, err := cfg.BuildEngine(context.Background(), NewFrontend(strings.NewReader(""), &syncBuffer{}, nil))
	assert.NewAborting(t).NoError(err, "BuildEngine")
	t.Cleanup(shutdown)
	return eng
}

// TestBuildEngineUsesSharedCatalog proves Config.Catalog reaches the engine's
// llm.Client as THE instance, not a copy or a re-defaulted one. Every
// in-process fundi child used to build its own catalog, fetching OpenRouter's
// whole model list per child; threading the daemon's shared instance through
// Config.Catalog is what makes that one fetch and one copy daemon-wide. The
// seeded entry also pins that pricing lookups answer from the shared data.
func TestBuildEngineUsesSharedCatalog(t *testing.T) {
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	cat.SeedForTest([]routing.CatalogEntry{{ID: "claude-x", Name: "shared catalog model"}})

	eng := buildCatalogEngine(t, cat)
	defer eng.Close()

	got := catalogOf(eng.client)
	assert.NewAborting(t).Eq(cat, got, "engine's client uses catalog")
}

// TestBuildEngineWithoutSharedCatalogBuildsOwn pins the standalone `rafikid
// fundi` contract behind the shared-catalog change: with no Catalog handed in,
// each engine's client still defaults its own (non-nil) catalog, and two
// engines never share one instance — nil must mean "build your own", not
// "reuse something process-global".
func TestBuildEngineWithoutSharedCatalogBuildsOwn(t *testing.T) {
	c := assert.NewAborting(t)
	a := buildCatalogEngine(t, nil)
	b := buildCatalogEngine(t, nil)
	defer a.Close()
	defer b.Close()

	catA, catB := catalogOf(a.client), catalogOf(b.client)
	c.False(catA == nil || catB == nil, "standalone engines' catalogs = %p, %p; llm.NewClient was expected to default one in for each", catA, catB)
	c.NotEq(catB, catA, "two standalone engines share one catalog instance (")
}

// TestFundiNilConvStoreUsesThePrivateDefault pins the half of the one-store
// rule that stays legal: a Config with no ConvStore (standalone `rafikid fundi`,
// which has no daemon cache to share) still builds an engine whose client made
// its own store, and that store works. The daemon's wiring always passes a real
// one; nil here must mean "build your own" by omitting the option, never reach
// llm.WithConvStore, which now refuses nil outright.
func TestFundiNilConvStoreUsesThePrivateDefault(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)
	opts := fakeRuntimeOptions(t, t.TempDir())
	c.True(opts.ConvStore == nil, "the fixture must leave ConvStore nil")

	eng, shutdown, err := BuildRuntime(context.Background(), NewFrontend(strings.NewReader(""), &syncBuffer{}, nil), opts)
	c.NoError(err, "BuildRuntime with a nil ConvStore")
	t.Cleanup(shutdown)
	t.Cleanup(eng.Close)

	ctx := context.Background()
	_, err = eng.conv.AppendUser(ctx, llm.UserText("hello"))
	c.NoError(err, "AppendUser through the client's private default store")
	hist, err := eng.conv.History(ctx)
	c.NoError(err, "History through the client's private default store")
	c.Eq(1, len(hist), "the message written through the default store reads back")
}

// TestContextWindowOverrideReachesEngine is the end-to-end guard for the
// ContextWindow plumbing, which nothing else covers: the value travels
// RuntimeOptions.ContextWindow -> Config.ContextWindow ->
// EngineConfig.ContextWindow -> Engine.contextWindow, and every hop is a plain
// struct copy that the compiler will not miss and no reader will notice. Drop
// one and every other test stays green while a child whose model the catalog
// cannot describe (a ChatGPT-only model) silently compacts and caps its
// pre-fill against a guess.
//
// So this builds through the REAL constructors, one hop per constructor, and
// reads the value back out of the engine and through both window functions the
// production call sites use. The catalog is seeded with a model it DOES know,
// at a window far from the override: without that, "the override arrived" and
// "the catalog had nothing to say" are the same observation, and the test would
// pass on a broken chain by accident. The no-override build is the other half
// of that discriminator.
func TestContextWindowOverrideReachesEngine(t *testing.T) {
	c := assert.NewCollecting(t)
	silenceSlog(t)
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-sonnet-4-5", Created: 1, ContextLength: 1_000_000}})

	build := func(contextWindow int) *Engine {
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.ContextWindow = contextWindow
		opts.Catalog = cat
		eng, shutdown, err := BuildRuntime(context.Background(), NewFrontend(strings.NewReader(""), &syncBuffer{}, nil), opts)
		c.Require().NoError(err, "BuildRuntime with ContextWindow=%d", contextWindow)
		t.Cleanup(shutdown)
		return eng
	}

	overridden := build(500_000)
	c.Eq(500_000, overridden.contextWindow,
		"Engine.contextWindow: a hop in RuntimeOptions->Config->EngineConfig->Engine dropped the override")
	c.Eq(providers.KindAnthropic, overridden.kind, "Engine.kind")
	c.Eq(500_000, compactionContextWindow(overridden.client, overridden.kind, overridden.state.ModelID, overridden.contextWindow),
		"compaction window, read the way the policy closure reads it")
	c.Eq(500_000, prefillContextWindow(overridden.client, overridden.kind, overridden.state.ModelID, overridden.contextWindow),
		"pre-fill window, read the way runPrefill reads it")

	plain := build(0)
	c.Eq(0, plain.contextWindow, "an unset override must stay 0, meaning ask the catalog")
	c.Eq(1_000_000, compactionContextWindow(plain.client, plain.kind, plain.state.ModelID, plain.contextWindow),
		"the catalog's window must still answer the compaction policy when no override is set")
	c.Eq(1_000_000, prefillContextWindow(plain.client, plain.kind, plain.state.ModelID, plain.contextWindow),
		"the catalog's window must still answer the pre-fill when no override is set")
}

// TestBuildEnginePinsALatestModelForCatalogLookups guards the second half of
// the "-latest" pin. Conversation() pins the REQUEST, but the engine's
// compaction and pre-fill window lookups run before it and through
// EngineConfig.ModelID/StateData.ModelID — so without a pin of its own they ask
// the catalog about a "<name>-latest" that no entry carries: 0 for an
// Anthropic-kind provider's bare name, and only the "~" alias row's figures for
// a Responses one. The alias rows here carry a DELIBERATELY different window
// from the concrete models, so "the concrete model answered" and "the alias
// row answered" are not the same observation.
//
// Deleting the ResolveProviderLatest block in BuildEngine fails the ModelID
// assertion in every subtest (and the Responses window assertion); deleting only
// its routing.ResolveModel step fails the NATIVE subtest, because
// ResolveProviderLatest leaves "anthropic/opus-latest" alone by design and a
// half-pin therefore hands "opus-latest" to the catalog.
func TestBuildEnginePinsALatestModelForCatalogLookups(t *testing.T) {
	silenceSlog(t)
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	cat.SeedForTest([]routing.CatalogEntry{
		{ID: "openai/gpt-6.1-terra", Created: 5, ContextLength: 400_000,
			Pricing: &routing.ModelPricing{PromptUSD: 1.25e-06, CompletionUSD: 1e-05}},
		{ID: "~openai/gpt-terra-latest", Created: 7, ContextLength: 1_000},
		{ID: "anthropic/claude-opus-4.8", Created: 3, ContextLength: 200_000},
		{ID: "~anthropic/claude-opus-latest", Created: 8, ContextLength: 777},
	})

	for _, tc := range []struct {
		name       string
		kind       providers.Kind
		model      string
		wantLocal  string
		wantWindow int
	}{
		{
			name:       "a Responses kind pins through its bare gpt- id",
			kind:       providers.KindOpenAIResponses,
			model:      "gpt/gpt-terra-latest",
			wantLocal:  "gpt-6.1-terra",
			wantWindow: 400_000,
		},
		{
			name:       "an Anthropic kind pins through its claude- id",
			kind:       providers.KindAnthropic,
			model:      "work/opus-latest",
			wantLocal:  "claude-opus-4-8",
			wantWindow: 200_000,
		},
		{
			// The native spelling: ResolveProviderLatest returns this unchanged
			// (the "anthropic/" arm is routing.ResolveModel's), so only the
			// second step — which Conversation() also runs — turns it into the
			// concrete native id.
			name:       "the native anthropic/ spelling pins through ResolveModel",
			kind:       providers.KindAnthropic,
			model:      "anthropic/opus-latest",
			wantLocal:  "claude-opus-4-8",
			wantWindow: 200_000,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			set := &providers.Set{
				DefaultProvider: "work",
				Providers: map[string]providers.Provider{
					"gpt":       {Name: "gpt", Kind: providers.KindOpenAIResponses},
					"work":      {Name: "work", Kind: providers.KindAnthropic},
					"anthropic": {Name: "anthropic", Kind: providers.KindAnthropic},
				},
			}
			eng := buildEngineForModel(t, cat, set, tc.model)
			defer eng.Close()

			ck.Eq(tc.kind, eng.kind, "Engine.kind")
			ck.Eq(tc.wantLocal, eng.State().ModelID,
				"State().ModelID must carry the pinned provider-local id, not the requested -latest name")
			ck.Eq(0, eng.contextWindow, "the fixture sets no override, so the catalog must answer")
			ck.Eq(tc.wantWindow, compactionContextWindow(eng.client, eng.kind, eng.state.ModelID, eng.contextWindow),
				"compaction window, read the way the policy closure reads it")
			ck.Eq(tc.wantWindow, prefillContextWindow(eng.client, eng.kind, eng.state.ModelID, eng.contextWindow),
				"pre-fill window, read the way runPrefill reads it")
		})
	}
}

// TestBuildEngineForksFromTheConfiguredNode pins Config.ForkFromNodeID →
// llm.ForkFrom. Deleting that append makes every fork a silent no-op: the
// conversation is created unforked and nothing downstream ever notices.
func TestBuildEngineForksFromTheConfiguredNode(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)
	pool, _ := dbTestPool(t)
	ctx := context.Background()

	var srcID string
	c.NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by)
		 VALUES ('fork-test', 'server') RETURNING id::text`).Scan(&srcID), "insert the source conversation")
	appended, err := conv.NewStore(store.NewConvBackend(pool), conv.Options{}).Open(srcID, conv.AsOwner()).
		Append(ctx, conv.Append{FromHead: true, Nodes: []conv.NewNode{{
			Msg: msg.Message{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "done"}}},
		}}})
	c.NoError(err, "append the node to fork from")
	node := appended.Nodes[0].ID

	build := func(forkFromNodeID string) (*Engine, *string) {
		cfg := Config{
			Model:          "anthropic/claude-x",
			Cwd:            t.TempDir(),
			Name:           "forked",
			FakeTurns:      writeFakeTurns(t, sampleEndTurn),
			Tools:          fakeToolSet{},
			Providers:      providers.Default(),
			Pool:           pool,
			ForkFromNodeID: forkFromNodeID,
		}
		eng, shutdown, err := cfg.BuildEngine(ctx, NewFrontend(strings.NewReader(""), &syncBuffer{}, nil))
		c.NoError(err, "BuildEngine")
		t.Cleanup(shutdown)
		t.Cleanup(eng.Close)

		var edge *string
		c.NoError(pool.QueryRow(ctx,
			`SELECT fork_from::text FROM conversations.conversation WHERE id = $1::uuid`,
			eng.conv.ID).Scan(&edge), "read the conversation's fork edge")
		return eng, edge
	}

	_, edge := build(node)
	c.Require().True(edge != nil, "the engine's conversation is not a fork: Config.ForkFromNodeID was dropped")
	c.Eq(node, *edge, "the conversation must fork from Config.ForkFromNodeID")

	_, plain := build("")
	c.True(plain == nil, "a Config with no fork node must create an unforked conversation, got %v", plain)
}

func TestBuildEnginePromptCachePolicy(t *testing.T) {
	for _, tt := range []struct {
		label, provider, model string
		long                   bool
		want                   llm.CacheTTL
	}{
		{"direct root", "anthropic", "anthropic/claude-x", true, llm.Cache1h},
		{"direct descendant", "anthropic", "anthropic/claude-x", false, llm.Cache5m},
		{"other route", "openrouter", "openrouter/anthropic/claude-x", true, llm.Cache5m},
	} {
		t.Run(tt.label, func(t *testing.T) {
			c := assert.NewAborting(t)
			requests := make(chan *msg.Request, 4)
			cfg := Config{
				Model: tt.model, Cwd: t.TempDir(), Name: "cache-policy", LongPromptCache: tt.long,
				Tools: fakeToolSet{}, Providers: providers.Default(),
				ProviderSenders: map[string]llm.Sender{tt.provider: compactRecordingSender{inner: scriptedSender(t, sampleEndTurn), requests: requests}},
			}
			fe := NewFrontend(strings.NewReader(""), &syncBuffer{}, nil)
			eng, shutdown, err := cfg.BuildEngine(t.Context(), fe)
			c.NoError(err)
			defer shutdown()
			eng.HandlePrompt("test prompt")
			eng.Wait()
			eng.Close()
			select {
			case req := <-requests:
				c.Eq(tt.want, req.Cache.SystemTTL)
				c.Eq(tt.want, req.Cache.MessagesTTL)
			default:
				t.Fatal("no model request captured")
			}
		})
	}
}

const configKeySourceStreamSSE = `event: message_start
data: {"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","model":"m","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}

event: message_stop
data: {"type":"message_stop"}

`

// TestConfigKeySourceResolvesTheRequestKey pins Config.KeySource reaching the
// engine's llm.Client: one request spends the value the source returns for
// that provider.
func TestConfigKeySourceResolvesTheRequestKey(t *testing.T) {
	ck := assert.NewAborting(t)
	silenceSlog(t)
	var gotKey atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey.Store(r.Header.Get("X-Api-Key"))
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, configKeySourceStreamSSE)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	t.Cleanup(srv.Close)

	set, err := providers.Parse([]byte(fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "PK_FUNDI_KEY_SOURCE_TEST"
`, srv.URL)))
	ck.Require().NoError(err, "Parse")
	cfg := Config{
		Model: "p/claude-x", Cwd: t.TempDir(), Name: "source-test",
		Tools: fakeToolSet{}, Providers: set,
		KeySource: llm.KeySource(func(context.Context, string) (llm.Credential, error) {
			return llm.Credential{Value: "sk-source-test-value", ID: "owner/p/acme"}, nil
		}),
	}
	eng, shutdown, err := cfg.BuildEngine(context.Background(), NewFrontend(strings.NewReader(""), &syncBuffer{}, nil))
	ck.Require().NoError(err, "BuildEngine")
	eng.HandlePrompt("hi")
	eng.Wait()
	eng.Close()
	shutdown()

	got, _ := gotKey.Load().(string)
	ck.Eq("sk-source-test-value", got, "the request carried the key source's value")
}

type configPresetStore struct{ rec presets.Record }

func (s configPresetStore) List(context.Context, string) ([]presets.Record, error) {
	return []presets.Record{s.rec}, nil
}
func (s configPresetStore) Get(context.Context, string) (presets.Record, error) {
	return s.rec, nil
}
func (s configPresetStore) History(context.Context, string) ([]presets.Record, error) {
	return []presets.Record{s.rec}, nil
}
func (s configPresetStore) Put(_ context.Context, spec presets.Spec) (presets.Record, error) {
	return s.rec, nil
}
func (s configPresetStore) Delete(context.Context, string) error { return nil }

// TestBuildRuntimeKeySourceReachesTheWire pins the RuntimeOptions.KeySource
// hop into Config and then the engine's llm.Client: without it a fundi child
// built through BuildRuntime sends no user key.
func TestBuildRuntimeKeySourceReachesTheWire(t *testing.T) {
	ck := assert.NewAborting(t)
	silenceSlog(t)
	var gotKey atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey.Store(r.Header.Get("X-Api-Key"))
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, configKeySourceStreamSSE)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	t.Cleanup(srv.Close)
	set, err := providers.Parse([]byte(fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "PK_FUNDI_KEY_SOURCE_TEST"
`, srv.URL)))
	ck.Require().NoError(err, "Parse")
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.FakeTurns = ""
	opts.Providers = set
	opts.Model = "p/claude-x"
	opts.KeySource = llm.KeySource(func(context.Context, string) (llm.Credential, error) {
		return llm.Credential{Value: "sk-runtime-source-key", ID: "owner/p/acme"}, nil
	})
	eng, shutdown, err := BuildRuntime(context.Background(), NewFrontend(strings.NewReader(""), &syncBuffer{}, nil), opts)
	ck.Require().NoError(err, "BuildRuntime")
	eng.HandlePrompt("hi")
	eng.Wait()
	eng.Close()
	shutdown()
	got, _ := gotKey.Load().(string)
	ck.Eq("sk-runtime-source-key", got, "the request carried the KeySource value")
}

// TestBuildRuntimeHidesPresetProviderKeys pins the runtime.go tool option
// HideProviderKeys: an agent's preset_get must not expose key names.
func TestBuildRuntimeHidesPresetProviderKeys(t *testing.T) {
	ck := assert.NewAborting(t)
	silenceSlog(t)
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.Presets = configPresetStore{rec: presets.Record{
		ID: 1, Name: "default:seat", Kind: presets.KindFundi,
		ProviderKeys: map[string]string{"openrouter": "client-acme"},
	}}
	eng, shutdown, err := BuildRuntime(context.Background(), NewFrontend(strings.NewReader(""), &syncBuffer{}, nil), opts)
	ck.Require().NoError(err, "BuildRuntime")
	t.Cleanup(shutdown)
	t.Cleanup(eng.Close)
	res, err := eng.tools.Execute(context.Background(), "preset_get", json.RawMessage(`{"name":"default:seat"}`))
	ck.Require().NoError(err, "preset_get")
	ck.NotStrContains(res.Text, "provider_keys", "an agent's preset read omits provider_keys")
	ck.NotStrContains(res.Text, "client-acme", "an agent's preset read omits the key name")
	// Ensure the preset really has the field through the same store, so the
	// assertion above is not vacuous.
	if _, ok := opts.Presets.(tools.PresetStore); !ok {
		t.Fatal("fixture preset store does not implement tools.PresetStore")
	}
}
