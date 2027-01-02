package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

// TestDarajaClaudeParams_NoProxyConfiguredLeavesFieldsEmpty proves the
// unproxied case (no daemon proxy face, or claude not in RAFIKI_PROXY_KINDS)
// degrades to exactly the pre-Phase-2 ClaudeParams: no proxy fields set, so
// daraja's env stays untouched, matching before these fields existed.
func TestDarajaClaudeParams_NoProxyConfiguredLeavesFieldsEmpty(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	// c.proxyURL is "" by default in newTestController — no proxy face wired.
	p := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude, Model: "claude-sonnet-5"}, "c_noproxy")
	ck.False(p.ProxyUrl != "" || p.ProxyToken != "" || p.PassthroughAuth, "darajaClaudeParams with no proxy configured = %+v, want no proxy fields set", p)
	ck.False(p.Model != "claude-sonnet-5" || p.PermissionMode != "bypassPermissions", "darajaClaudeParams = %+v, want Model/PermissionMode preserved unchanged", p)
}

// TestDarajaClaudeParams_PassthroughTriState proves the auto/on/off resolution
// against model — the whole point of exposing this as a request field rather
// than a daemon-wide default.
func TestDarajaClaudeParams_PassthroughTriState(t *testing.T) {
	cases := []struct {
		name            string
		passthroughAuth string
		model           string
		want            bool
	}{
		{"auto + anthropic model bills subscription", "", "claude-sonnet-5", true},
		{"auto + non-anthropic model bills daemon key", "", "openai/gpt-4o", false},
		{"auto + no model bills subscription", "", "", true},
		{"explicit off overrides anthropic model", "off", "claude-sonnet-5", false},
		{"explicit on overrides non-anthropic model", "on", "openai/gpt-4o", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestController(t)
			c.proxyURL, c.proxyToken = "http://127.0.0.1:1/", "tok"
			p := c.darajaClaudeParams(protocol.SpawnRequest{
				Kind: protocol.KindClaude, Model: tc.model, PassthroughAuth: tc.passthroughAuth,
			}, "c_passthrough")
			assert.NewCollecting(t).Eq(tc.want, p.PassthroughAuth, "PassthroughAuth")
			if p.ProxyUrl != c.proxyURL || p.ProxyToken != c.proxyToken {
				t.Errorf("ProxyUrl/ProxyToken = %q/%q, want %q/%q", p.ProxyUrl, p.ProxyToken, c.proxyURL, c.proxyToken)
			}
		})
	}
}

// TestDarajaClaudeParams_RecordRequestsThreadsThrough is a narrow regression
// guard: a request-level opt-in silently dropped costs a debugging session
// with no error anywhere, the same failure class proxyChildEnv's own
// RecordRequests threading already had to get right once.
func TestDarajaClaudeParams_RecordRequestsThreadsThrough(t *testing.T) {
	c := newTestController(t)
	c.proxyURL = "http://127.0.0.1:1/"
	p := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude, RecordRequests: true}, "c_record")
	assert.NewCollecting(t).True(p.RecordRequests, "RecordRequests did not thread through darajaClaudeParams")
}

// TestDarajaClaudeParams_ThreadsWithAppendSystemPromptAndExtraArgs pins the
// fix this task exists for: AppendSystemPrompt and ExtraArgs were silently
// dropped from every ClaudeParams before the proto was widened, so every
// child spawned through an executor pool lost its custom system prompt and
// operator escape-hatch flags with no error anywhere.
func TestDarajaClaudeParams_ThreadsWithAppendSystemPromptAndExtraArgs(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	p := c.darajaClaudeParams(protocol.SpawnRequest{
		Kind:               protocol.KindClaude,
		Model:              "claude-sonnet-5",
		AppendSystemPrompt: "be brief",
		ExtraArgs:          []string{"--foo"},
	}, "c_argv")
	ck.Eq("be brief", p.AppendSystemPrompt, "AppendSystemPrompt")
	ck.EqDiff([]string{"--foo"}, p.ExtraArgs, "ExtraArgs")
	// Unproxied child (no proxy face in newTestController): only the two
	// launch-only flags above are new; everything else stays as before.
	if p.Model != "claude-sonnet-5" || p.PermissionMode != "bypassPermissions" {
		t.Errorf("Model/PermissionMode = %q/%q, want preserved unchanged", p.Model, p.PermissionMode)
	}
}

// TestDarajaClaudeParams_CarriesPerChildMCPToken pins the executor path's
// delivery of the per-child MCP secret: it rides ClaudeParams beside
// ProxyToken (same authenticated RPC, then into the daraja process's
// environment by AdminService.Launch — never argv), is minted per child, is
// reused when the same child's params are rebuilt (resume/respawn), is never
// the shared proxy bearer, and is absent on the unproxied path where daraja
// leaves the environment alone.
func TestDarajaClaudeParams_CarriesPerChildMCPToken(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)

	if p := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude}, "c_unproxied"); p.McpToken != "" {
		t.Fatalf("unproxied darajaClaudeParams McpToken = %q, want empty", p.McpToken)
	}

	c.proxyURL, c.proxyToken = "http://127.0.0.1:1/", "boot-secret"
	pA := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude}, "c_a")
	pB := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude}, "c_b")
	if pA.McpToken == "" || pB.McpToken == "" {
		t.Fatalf("proxied params must carry an MCP secret, got %q and %q", pA.McpToken, pB.McpToken)
	}
	ck.NotEq(pB.McpToken, pA.McpToken, "two children must carry different MCP secrets")
	ck.NotEq(c.proxyToken, pA.McpToken, "the per-child MCP secret must never be the shared proxy bearer")
	if again := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude}, "c_a"); again.McpToken != pA.McpToken {
		t.Fatalf("rebuilt params for the same child = %q, want %q (resume must reuse the minted secret)", again.McpToken, pA.McpToken)
	}
}

// TestAgentRunnerKind proves agentRunner only builds an in-process Runner for
// Kind: "fundi" and leaves every other kind on the subprocess path (nil
// Runner, nil error) unchanged.
func TestAgentRunnerKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	for _, kind := range []string{protocol.KindClaude} {
		req := protocol.SpawnRequest{Kind: kind, Cwd: t.TempDir(), Executors: []string{childstore.ExecutorSetAll}}
		runner, err := c.agentRunner(req, "c_"+kind, false, "", "", nil)
		ck.Require().NoError(err, "agentRunner(kind=%s)", kind)
		ck.Nil(runner, "agentRunner(kind=%s) returned a non-nil Runner, want nil", kind)
	}

	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5"}
	runner, err := c.agentRunner(req, "c_agent", false, "", "", nil)
	ck.Require().NoError(err, "agentRunner(kind=agent)")
	ck.NotNil(runner, "agentRunner(kind=agent) returned a nil Runner, want non-nil")
}

// TestAgentRunnerRefWinsOverExtraArgs is the agentRunner-level counterpart to
// TestAgentRefIsDaemonControlled: it goes through the full agentRunner path
// (not just buildAgentArgv/parseAgentFlags/toRuntimeOptions directly), so it
// is the test that actually catches a dropped appendDaemonRef call inside
// agentRunner/spawnAgentRuntimeOptions itself, so the earlier tests call
// appendDaemonRef directly and would keep passing even if agentRunner forgot
// to call it.
func TestAgentRunnerRefWinsOverExtraArgs(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	req := protocol.SpawnRequest{
		Kind:      protocol.KindFundi,
		Cwd:       t.TempDir(),
		Model:     "anthropic/claude-sonnet-4-5",
		ExtraArgs: []string{"--ref", "spoofed-child-id"},
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_authoritative", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq("c_authoritative", ro.Ref, "Ref")
}

// TestAgentRuntimeOptionsQuotaNilOnDBLessDaemon guards against the classic Go
// nil-pointer-in-non-nil-interface trap: ro.Quota must be a true nil
// tools.QuotaReader (opts.Quota == nil) on a DB-less daemon, or quota_status
// would materialize into every spawn-capable agent's tools[] and permanently
// answer "no data captured" instead of declining outright, per its
// Materialize doc comment.
func TestAgentRuntimeOptionsQuotaNilOnDBLessDaemon(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t) // pool == nil
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_no_db", false, "brent", "user-id-123")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Nil(ro.Quota, "Quota")
}

// TestAgentRunnerAPIKeyOverlay proves req.APIKey reaches RuntimeOptions
// as APIKeyOverride for an in-process child, regardless of which provider
// the model addresses.
func TestAgentRunnerAPIKeyOverlay(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	ck := assert.NewCollecting(t)
	c := newTestController(t)

	anthropicReq := protocol.SpawnRequest{
		Kind:   protocol.KindFundi,
		Cwd:    t.TempDir(),
		Model:  "anthropic/claude-sonnet-4-5",
		APIKey: "sk-ant-test-key",
	}
	ro, err := c.spawnAgentRuntimeOptions(anthropicReq, "c_key_anthropic", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq(anthropicReq.APIKey, ro.APIKeyOverride, "APIKeyOverride")

	openrouterReq := protocol.SpawnRequest{
		Kind:   protocol.KindFundi,
		Cwd:    t.TempDir(),
		Model:  "openrouter/deepseek/deepseek-chat",
		APIKey: "sk-or-test-key",
	}
	ro, err = c.spawnAgentRuntimeOptions(openrouterReq, "c_key_openrouter", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq(openrouterReq.APIKey, ro.APIKeyOverride, "APIKeyOverride")
}

// TestAgentRunnerAPIKeyOverlayWinsOverExtraArgsModel verifies that the
// per-spawn key is forwarded as APIKeyOverride regardless of ExtraArgs --model.
func TestAgentRunnerAPIKeyOverlayWinsOverExtraArgsModel(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	ck := assert.NewCollecting(t)
	c := newTestController(t)

	req := protocol.SpawnRequest{
		Kind:      protocol.KindFundi,
		Cwd:       t.TempDir(),
		Model:     "anthropic/x",
		ExtraArgs: []string{"--model", "openrouter/deepseek/y"},
		APIKey:    "sk-test-key",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_model_override_key", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq(req.APIKey, ro.APIKeyOverride, "APIKeyOverride")
}

// TestAgentRunnerEnvOverlay proves that forwarded env vars reach
// RuntimeOptions.Env and that API keys are NOT placed in Env where os.Setenv
// would expose them. APIKeyOverride is carried separately. Also proves that
// req.APIKey wins over anything forwarded in env.
func TestAgentRunnerEnvOverlay(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "ambient-anthropic")
	t.Setenv("OPENROUTER_API_KEY", "ambient-openrouter")
	ck := assert.NewCollecting(t)
	c := newTestController(t)

	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
		Env: map[string]string{
			"ANTHROPIC_API_KEY": "forwarded-anthropic",
			"http_proxy":        "http://example.invalid:8080",
		},
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_env_overlay", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	// API key env vars are NOT forwarded to Env
	for _, key := range []string{"ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"} {
		_, ok := ro.Env[key]
		ck.False(ok, "Env[%q] should be absent (API keys must not reach os.Setenv)", key)
	}
	// Non-API env vars must reach Env.
	ck.Eq("http://example.invalid:8080", ro.Env["http_proxy"], "Env[http_proxy]")

	// An explicit req.APIKey must be forwarded as APIKeyOverride.
	req.APIKey = "explicit-key"
	ro, err = c.spawnAgentRuntimeOptions(req, "c_env_overlay_explicit_wins", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq("explicit-key", ro.APIKeyOverride, "APIKeyOverride")
}

// TestAgentSpawnHasExplicitDBSingleDash proves the single-dash spellings
// flag.FlagSet also accepts (-db, -db=...) are detected, not just the
// double-dash forms - flag.NewFlagSet takes one or two leading dashes, so a
// detector that only matched "--db"/"--db=" let a single-dash caller's DSN
// through undetected, silently discarding it (the exact failure mode this
// check exists to eliminate).
func TestAgentSpawnHasExplicitDBSingleDash(t *testing.T) {
	for _, extraArgs := range [][]string{
		{"-db", "postgres://caller-supplied"},
		{"-db=postgres://caller-supplied"},
	} {
		assert.NewCollecting(t).True(agentSpawnHasExplicitDB(extraArgs), "agentSpawnHasExplicitDB(%v) = false, want true", extraArgs)
	}
}

// TestAgentRunnerRejectsExplicitDB proves an explicit --db in req.ExtraArgs is
// rejected rather than silently discarded: the in-process path always uses
// the daemon's own shared pool (c.pool), so honoring a caller's own DSN would
// require opening a second pool this code never does.
func TestAgentRunnerRejectsExplicitDB(t *testing.T) {
	c := newTestController(t)
	for _, extraArgs := range [][]string{
		{"--db", "postgres://caller-supplied"},
		{"--db=postgres://caller-supplied"},
	} {
		req := protocol.SpawnRequest{
			Kind:      protocol.KindFundi,
			Cwd:       t.TempDir(),
			Model:     "anthropic/claude-sonnet-4-5",
			ExtraArgs: extraArgs,
		}
		_, err := c.spawnAgentRuntimeOptions(req, "c_explicit_db", false, "", "")
		assert.NewCollecting(t).Error(err, "spawnAgentRuntimeOptions(ExtraArgs=%v): want an error rejecting explicit --db, got nil", extraArgs)
	}
}

// TestAgentRuntimeOptionsSharesControllerCatalog proves every in-process
// agent child gets the controller's ONE shared model catalog in its runtime
// options: without this wiring each child's llm.Client builds its own catalog
// and fetches OpenRouter's whole model list itself, so 200 children meant 200
// fetches and hundreds of MB. spawnAgentRuntimeOptions covers spawn, resume and
// startup recovery, so one assertion here pins all three paths.
func TestAgentRuntimeOptionsSharesControllerCatalog(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	c.SetCatalog(cat)

	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_shared_catalog", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq(cat, ro.Catalog, "ro.Catalog")
}

// TestAgentRuntimeOptionsSharesProviderGuard proves every in-process agent
// child gets the daemon's provider guard: without it the child's llm.Client
// sends no provider.ignore, so operator bans (`rafiki providers ban`) and
// cache ejections never reach fundi children at all.
func TestAgentRuntimeOptionsSharesProviderGuard(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	g := routing.NewProviderGuard(routing.DefaultEjectTTL, slog.New(slog.DiscardHandler))
	c.SetProviderGuard(g)

	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_shared_guard", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.True(ro.ProviderGuard == g, "ro.ProviderGuard is not the controller's guard")
}

// TestAgentRunnerIgnoresEnvDefaultedDB proves the daemon's own
// $RAFIKI_DB (read as agentFlags.db's default by newAgentFlagSet, with
// zero ExtraArgs involved) is NOT treated as an explicit --db and does not
// trip the rejection above — it names the same database the shared pool
// already points at, so an ordinary deployment with a configured database
// must still be able to spawn agent children.
func TestAgentRunnerIgnoresEnvDefaultedDB(t *testing.T) {
	t.Setenv(paths.DB, "postgres://daemons-own-pool")
	c := newTestController(t)
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	_, err := c.spawnAgentRuntimeOptions(req, "c_env_default_db", false, "", "")
	assert.NewCollecting(t).NoError(err, "spawnAgentRuntimeOptions with only $RAFIKI_DB set (no explicit --db): got error")
}

// TestArgvRoundTripsIntoRuntimeOptions is the anti-drop guard for this task.
// buildAgentArgv is the single place per-child config is expressed; parsing it
// back must reproduce every value. A field that buildAgentArgv emits and
// toRuntimeOptions ignores is silently lost for every in-process child, which
// is precisely how Resume lost SkillsDirs and MCPConfig while all tests passed.
func TestArgvRoundTripsIntoRuntimeOptions(t *testing.T) {
	c := assert.NewCollecting(t)
	mcp := t.TempDir() + "/mcp.json"
	req := protocol.SpawnRequest{
		Kind:               protocol.KindFundi,
		Cwd:                t.TempDir(),
		Model:              "anthropic/claude-sonnet-4-5",
		Thinking:           "high",
		SystemPrompt:       "SYSTEM-MARKER",
		AppendSystemPrompt: "APPEND-MARKER",
		Skills:             []string{"alpha", "beta"},
		Name:               "NAME-MARKER",
		SkillsDirs:         []string{"/tmp/skills-one", "/tmp/skills-two"},
		MCPConfig:          mcp,
	}

	argv := buildAgentArgv(req, "c_round", t.TempDir())
	c.Require().Eq(protocol.KindFundi, argv[0], "argv[0]")

	f, err := parseAgentFlags(argv[1:])
	c.Require().NoError(err, "parseAgentFlags(%q)", argv[1:])

	got, err := f.toRuntimeOptions(req.Cwd, nil, false, nil)
	c.Require().NoError(err, "toRuntimeOptions")

	c.Eq(req.Model, got.Model, "Model")
	c.Eq(req.SystemPrompt, got.SystemPromptOverride, "SystemPromptOverride")
	c.Eq(req.AppendSystemPrompt, got.AppendSystemPrompt, "AppendSystemPrompt")
	c.Eq("alpha,beta", got.Skills, "Skills = %q, want \"alpha,beta\"", got.Skills)
	c.Eq(req.Name, got.Name, "Name")
	c.Eq(mcp, got.MCPConfig, "MCPConfig")
	c.NotEq("", got.SpillDir, "SpillDir is empty; buildAgentArgv always passes --spill-dir")
	c.NotEq(0, got.ThinkingBudget, "ThinkingBudget = 0 for --thinking high; the conversion was skipped")
	// SkillsDirs must include both --skills-dir values. assembleSkillDirs
	// prepends the configured and per-project dirs, so assert containment.
	joined := strings.Join(got.SkillsDirs, ":")
	for _, want := range req.SkillsDirs {
		c.StrContains(joined, want, "SkillsDirs %v missing", got.SkillsDirs)
	}
}

// TestExtraArgsOverrideEarlierFlags proves the last-flag-wins convention
// buildAgentArgv documents survives the in-process path. ExtraArgs are appended
// last precisely so a caller can override, and an in-process child that ignored
// them would diverge from a subprocess one.
func TestExtraArgsOverrideEarlierFlags(t *testing.T) {
	c := assert.NewCollecting(t)
	req := protocol.SpawnRequest{
		Kind:      protocol.KindFundi,
		Cwd:       t.TempDir(),
		Model:     "anthropic/claude-sonnet-4-5",
		ExtraArgs: []string{"--model", "deepseek/deepseek-chat"},
	}
	argv := buildAgentArgv(req, "c_extra", t.TempDir())
	f, err := parseAgentFlags(argv[1:])
	c.Require().NoError(err, "parseAgentFlags")
	got, err := f.toRuntimeOptions(req.Cwd, nil, false, nil)
	c.Require().NoError(err, "toRuntimeOptions")
	c.Eq("deepseek/deepseek-chat", got.Model, "Model")
}

// TestAgentRefIsDaemonControlled proves the child id reaches the engine. It
// normally arrives via the injected RAFIKI_CHILD_ID env var, which an in-process
// child never inherits, so it must be appended to argv after ExtraArgs — a
// caller must not be able to point one child at another's conversation.
func TestAgentRefIsDaemonControlled(t *testing.T) {
	c := assert.NewCollecting(t)
	req := protocol.SpawnRequest{
		Kind:      protocol.KindFundi,
		Cwd:       t.TempDir(),
		Model:     "anthropic/claude-sonnet-4-5",
		ExtraArgs: []string{"--ref", "spoofed-child-id"},
	}
	argv := appendDaemonRef(buildAgentArgv(req, "c_authoritative", t.TempDir()), "c_authoritative")
	f, err := parseAgentFlags(argv[1:])
	c.Require().NoError(err, "parseAgentFlags")
	got, err := f.toRuntimeOptions(req.Cwd, nil, false, nil)
	c.Require().NoError(err, "toRuntimeOptions")
	c.Eq("c_authoritative", got.Ref, "Ref")
}

// TestToRuntimeOptionsUsesSharedLSPAndToolsWebResolution is the behavioral
// half of finding 15's regression guard (the structural half is
// TestLSPAndToolsWebHelpersSharedAcrossCallSites in agent_test.go): for a
// matrix of --lsp-config/--tools-web/$RAFIKI_TOOLS_WEB combinations, it
// proves toRuntimeOptions' LSPConfig and ToolsWeb fields equal what calling
// effectiveLSPConfig/toolsWebValue directly (the exact calls runAgent also
// makes, in agent.go) produces for the identical inputs. Before the
// extraction, runAgent and toRuntimeOptions each hand-rolled this precedence
// with no shared helper, so nothing forced the two to compute the same
// answer on a given input; this test would have failed the moment either
// copy drifted.
func TestToRuntimeOptionsUsesSharedLSPAndToolsWebResolution(t *testing.T) {
	cwdWithLSP := t.TempDir()
	assert.NewAborting(t).NoError(os.WriteFile(filepath.Join(cwdWithLSP, ".lsp.json"), []byte(`{}`), 0o644))
	cwdWithoutLSP := t.TempDir()

	cases := []struct {
		name        string
		lspConfig   string
		cwd         string
		toolsWeb    bool
		toolsWebSet bool
		envWeb      string
	}{
		{"defaulted lsp present, tools-web unset", "", cwdWithLSP, false, false, ""},
		{"defaulted lsp absent, tools-web unset", "", cwdWithoutLSP, false, false, ""},
		{"explicit lsp missing survives, tools-web flag on", "/nope/lsp.json", cwdWithoutLSP, true, true, ""},
		{"tools-web flag off beats env on", "", cwdWithoutLSP, false, true, "1"},
		{"tools-web from env only", "", cwdWithoutLSP, false, false, "1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RAFIKI_TOOLS_WEB", tc.envWeb)
			c := assert.NewCollecting(t)

			f := agentFlags{
				model:       "anthropic/claude-sonnet-4-5",
				lspConfig:   tc.lspConfig,
				toolsWeb:    tc.toolsWeb,
				toolsWebSet: tc.toolsWebSet,
			}
			ro, err := f.toRuntimeOptions(tc.cwd, nil, false, nil)
			c.Require().NoError(err, "toRuntimeOptions")

			wantLSP := effectiveLSPConfig(tc.lspConfig, tc.cwd)
			c.Eq(wantLSP, ro.LSPConfig, "toRuntimeOptions LSPConfig")

			wantWeb := toolsWebValue(tc.toolsWeb, tc.toolsWebSet)
			c.Eq(wantWeb, ro.ToolsWeb, "toRuntimeOptions ToolsWeb")
		})
	}
}

func TestToRuntimeOptions_ModelDefaultAppliesWhenCallerSpecifiesNothing(t *testing.T) {
	c := assert.NewCollecting(t)
	prov, err := providers.Parse([]byte(modelDefaultsTOML)) // reuses the fixture from Task 2's model_defaults_test.go
	c.Require().NoError(err, "Parse")
	f := agentFlags{model: "vmlx/qwen"}
	ro, err := f.toRuntimeOptions(t.TempDir(), nil, false, prov)
	c.Require().NoError(err, "toRuntimeOptions")
	c.True(ro.NoSkills, "expected NoSkills=true: vmlx/qwen declares skills=\"\"")
	c.False(ro.MCPServers != "codescan" || ro.NoMCP, "MCPServers=%q NoMCP=%v, want MCPServers=\"codescan\" NoMCP=false", ro.MCPServers, ro.NoMCP)
	c.Eq(3276, ro.ContextFilesBudget, "ContextFilesBudget")
}

func TestToRuntimeOptions_ExplicitCallerValueWinsOverModelDefault(t *testing.T) {
	c := assert.NewCollecting(t)
	prov, err := providers.Parse([]byte(modelDefaultsTOML))
	c.Require().NoError(err, "Parse")
	f := agentFlags{model: "vmlx/qwen", skills: "*", mcpServers: "other-only"}
	ro, err := f.toRuntimeOptions(t.TempDir(), nil, false, prov)
	c.Require().NoError(err, "toRuntimeOptions")
	c.False(ro.Skills != "*" || ro.NoSkills, "Skills=%q NoSkills=%v, want Skills=\"*\" NoSkills=false (caller override must win over the model's skills=\"\" default)", ro.Skills, ro.NoSkills)
	c.Eq("other-only", ro.MCPServers, "MCPServers = %q, want the caller's explicit \"other-only\"", ro.MCPServers)
}

func TestToRuntimeOptions_NoAliasLeavesEverythingAtCallerValue(t *testing.T) {
	c := assert.NewCollecting(t)
	prov, err := providers.Parse([]byte(modelDefaultsTOML))
	c.Require().NoError(err, "Parse")
	f := agentFlags{model: "anthropic/claude-sonnet-5"} // no alias declared for this model
	ro, err := f.toRuntimeOptions(t.TempDir(), nil, false, prov)
	c.Require().NoError(err, "toRuntimeOptions")
	c.False(ro.NoSkills || ro.Skills != "", "Skills=%q NoSkills=%v, want the untouched zero value", ro.Skills, ro.NoSkills)
	c.Eq(0, ro.ContextFilesBudget, "ContextFilesBudget")
}

func baseRequest() protocol.SpawnRequest {
	return protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp",
		Model: "anthropic/claude-sonnet-4-5",
	}
}

// A human typing --executor-selector gets explainNoMatch's per-candidate
// diagnostic immediately. Downgrading this to a slog.Warn produced a running,
// billing agent whose every workspace tool errored, with nothing surfaced.
// A human typing --executor-selector that matches nothing no longer kills the
// spawn: the child starts unbound with the whole workspace tier present, and
// explainNoMatch's per-candidate diagnostic rides back as a warning — the text
// its workspace tools will also fail with until an executor connects. Refusing
// outright read as a dead daemon and invited a retry loop.
func TestTopLevelSpawnMatchingNothingStartsUnbound(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.execPool = &fakePool{}
	c.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	req := baseRequest()
	req.Cwd = ""
	req.ExecutorSelector = "env=nowhere"
	var warnings []string
	ro, err := c.agentRuntimeOptionsFor(req, "c1", false, "brent", "", "", "", &warnings)
	ck.NoError(err, "a top-level spawn whose selector matches nothing must start unbound, not be refused")
	ck.NotNil(ro.Executor, "Executor must still be non-nil, or MaterializeAll drops the "+
		"whole workspace tier and the child silently runs tools in the daemon")
	ck.Require().Len(warnings, 1, "warnings = %v, want exactly the unbound diagnostic", warnings)
	ck.StrContains(warnings[0], "env=nowhere", "the warning must carry explainNoMatch's diagnostic, got: %v", warnings[0])
	ck.StrContains(warnings[0], "no executor available yet; the child starts unbound: ", "warning prefix: %q", warnings[0])
}

// A child spawned by an agent may start unbound: an executor restart parks its
// connection for up to a full health tick, and surviving that window is what
// lazy binding is for.
func TestParentedSpawnWithNoLiveExecutorStartsUnbound(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.execPool = &fakePool{}
	c.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	seedChild(t, c)
	req := baseRequest()
	req.Cwd = ""
	req.ParentChildID = "c_parent"
	req.ExecutorSelector = "env=nowhere"
	ro, err := c.spawnAgentRuntimeOptions(req, "c1", false, "brent", "")
	ck.NoError(err, "a parented spawn must be allowed to start unbound")
	ck.NotNil(ro.Executor, "Executor must still be non-nil, or MaterializeAll drops the "+
		"whole workspace tier and the child silently runs tools in the daemon")
}

// An auto-resumed child (e.g. recovering on daemon restart before executors
// reconnect) is allowed to start unbound: its workspace tools will lazy-bind
// once the matching executor connects.
func TestAutoResumeWithNoLiveExecutorStartsUnbound(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.execPool = &fakePool{}
	c.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	req := baseRequest()
	req.ExecutorSelector = "env=nowhere"
	c.st.Insert(&childstore.Session{ChildID: "c1", Kind: req.Kind, Cwd: req.Cwd, Status: protocol.StatusExited})
	ro, err := c.spawnAgentRuntimeOptions(req, "c1", true, "brent", "")
	ck.NoError(err, "an auto-resumed spawn must be allowed to start unbound")
	ck.NotNil(ro.Executor, "Executor must still be non-nil, or MaterializeAll drops the "+
		"whole workspace tier and the child silently runs tools in the daemon")
}

// markUnbound writes "unbound" through the store-then-stash path so Spawn
// picks it up and stores it on initialization labels.
func TestAnUnboundChildSaysSoInItsLabels(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.execPool = &fakePool{}
	c.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	seedChild(t, c)
	req := baseRequest()
	req.Cwd = ""
	req.ParentChildID = "c_parent"
	req.ExecutorSelector = "env=nowhere"
	_, err := c.spawnAgentRuntimeOptions(req, "c1", false, "brent", "")
	ck.NoError(err)
	wl, ok := c.takeWorkspaceLabels("c1")
	ck.True(ok, "markUnbound must stash the 'unbound' state for Spawn to pick up")
	ck.Eq("unbound", wl.executorState, "executorState")
}

// When a live executor admits the child's selector, the workspace block is
// built from the bound executor's row.
func TestABoundChildGetsTheWorkspaceBlock(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.execPool = &fakePool{
		live: []execpool.LiveExecutor{{
			Executor: executors.Executor{
				ID:      "exec-1",
				Enabled: true,
				Labels:  map[string]string{"env": "home"},
				Roots:   []string{"/tmp"},
			},
		}},
	}
	c.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	c.st.Insert(&childstore.Session{
		ChildID: "c_parent", Status: protocol.StatusIdle,
		Kind: protocol.KindFundi,
	})
	req := baseRequest()
	req.ParentChildID = "c_parent"
	req.ExecutorSelector = "env=home"
	// The set Spawn fixes before the runtime is built; the child has no row yet,
	// so the binder reads it from the request.
	req, err := c.resolveSpawnExecutorSet(req, executorOwner{Name: "brent"})
	ck.NoError(err)
	ro, err := c.spawnAgentRuntimeOptions(req, "c1", false, "brent", "")
	ck.NoError(err)
	ck.NotNil(ro.Workspace, "a child that binds at spawn must get the workspace block; the "+
		"system prompt is fixed for its lifetime")
	ck.False(ro.Workspace.Roots == nil || ro.Workspace.Roots[0] != "/tmp", "workspace block must carry the executor's roots, got %+v", ro.Workspace)
}

// When no executor matches (not even as a candidate), the workspace block
// is nil. This is acceptable per the design: naming the wrong machine is
// worse than none.
func TestUnboundChildWithNoCandidatesGetsNilWorkspace(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.execPool = &fakePool{}
	c.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	seedChild(t, c)
	req := baseRequest()
	req.Cwd = ""
	req.ParentChildID = "c_parent"
	req.ExecutorSelector = "env=nowhere"
	ro, err := c.spawnAgentRuntimeOptions(req, "c1", false, "brent", "")
	ck.NoError(err)
	ck.Nil(ro.Workspace, "with no live candidate, workspace block must be nil; a block "+
		"naming the wrong machine is worse than none")
}

// TestAgentRuntimeOptionsWiresOnConsumed proves ro.OnConsumed is not merely
// non-nil but actually reaches Controller.consumeFrames and retires the right
// rows: without this wiring every delivered message stays 'sent' forever and
// is redelivered on the next daemon restart.
//
// A bare "ro.OnConsumed != nil" check would pass against a closure that does
// nothing. This seeds a real inbox row, records a sentFrame mapping for it
// exactly as deliverInbox does, invokes the callback with that frame id, and
// asserts the row became terminal (no longer pending) and the frame's
// bookkeeping was forgotten.
func TestAgentRuntimeOptionsWiresOnConsumed(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	mem := inbox.NewMemory()
	c.inbox = c.newInboxQueue(mem)

	req := baseRequest()
	ro, err := c.spawnAgentRuntimeOptions(req, "c_1", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Require().NotNil(ro.OnConsumed, "OnConsumed must be wired: without it every delivered message stays 'sent' forever")

	ctx := context.Background()
	rec, err := mem.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"})
	ck.Require().NoError(err, "Accept")
	ck.Require().NoError(mem.MarkSent(ctx, []string{rec.ID}), "MarkSent")
	c.sentMu.Lock()
	c.sentFrames["F1"] = sentFrame{childID: "c_1", rowIDs: []string{rec.ID}}
	c.sentMu.Unlock()

	ro.OnConsumed([]string{"F1"})

	if rows, err := mem.Pending(ctx, "c_1"); err != nil || len(rows) != 0 {
		t.Fatalf("the acked row should be terminal, still pending: %+v (err=%v)", rows, err)
	}
	c.sentMu.Lock()
	_, still := c.sentFrames["F1"]
	c.sentMu.Unlock()
	ck.False(still, "an acked frame must be forgotten")
}

func TestAgentRunnerGrantsMaxCostToTheEngine(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	budget := 12.50
	req := protocol.SpawnRequest{
		Kind:    protocol.KindFundi,
		Cwd:     t.TempDir(),
		Model:   "anthropic/claude-sonnet-4-5",
		MaxCost: &budget,
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_budgeted", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq(12.50, ro.MaxCost, "ro.MaxCost")
}

func TestAgentRunnerUnsetMaxCostIsUnlimited(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_unbudgeted", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq(0, ro.MaxCost, "ro.MaxCost")
}

// TestAgentRunnerCurrentMaxCostReadsLiveStoreValue proves the runtime options'
// CurrentMaxCost accessor is a closure over the childstore row, not a snapshot
// of grantedCost: a Controller.SetChildBudget mutation on the row reaches a
// running child's own cost guardrail with nothing rebuilt.
func TestAgentRunnerCurrentMaxCostReadsLiveStoreValue(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_live_budget", Status: protocol.StatusIdle,
		StartedAt: time.Now(), Kind: protocol.KindFundi, MaxCost: 5.00,
	})
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_live_budget", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Require().NotNil(ro.CurrentMaxCost, "CurrentMaxCost accessor is nil; a live budget raise can never reach the engine")
	ck.Eq(5.00, ro.CurrentMaxCost(), "CurrentMaxCost()")

	// Mutate the store directly, the way Controller.SetChildBudget does —
	// the accessor must see it immediately, with nothing rebuilt.
	cost := 500.00
	ck.Require().NoError(c.st.SetBudget("c_live_budget", &cost, nil))
	ck.Eq(500.00, ro.CurrentMaxCost(), "CurrentMaxCost() after a store update")
}

// darajaClaudeParams passes the normalized server names the chain allows.
func TestDarajaClaudeParams_CarriesNormalizedMCPServers(t *testing.T) {
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{
		"linear-acme":{"url":"https://mcp.example.invalid/mcp"},
		"other":{"url":"https://other.example.invalid/mcp"}
	}}`))
	c := newTestController(t)
	c.proxyURL, c.proxyToken = "http://127.0.0.1:1/", "tok"
	p := c.darajaClaudeParams(protocol.SpawnRequest{
		Kind: protocol.KindClaude, MCPChain: [][]string{{"linear-*"}},
	}, "c_daraja_names")
	ck := assert.NewAborting(t)
	ck.EqDiff([]string{"linear_acme"}, p.McpServers, "normalized names the chain allows")
	for _, a := range append([]string{p.McpToken, p.ProxyToken}, p.ExtraArgs...) {
		ck.NotStrContains(a, "mcp.example.invalid", "target URL must never reach the launch")
	}
}

// applyClaudeMCPSupport drops the names and warns with the operator-facing
// text when the launch executor predates mcp_child_servers.
func TestApplyClaudeMCPSupportWarnsOnOldExecutor(t *testing.T) {
	ck := assert.NewAborting(t)
	exec := executors.Executor{ID: "exec-old", Labels: map[string]string{"machine": "greyshift"}}
	c := newTestController(t)
	c.execPoolConn = newMCPPool(t, fakeMCPExec{token: "t-old", exec: exec})
	params := &darajapb.ClaudeParams{McpServers: []string{"linear_acme"}}
	var warnings []string
	c.applyClaudeMCPSupport(exec, params, "c_old", &warnings)
	ck.Nil(params.McpServers, "no names are sent to an old executor")
	ck.EqDiff([]string{"executor greyshift is too old to give claude agents MCP servers; upgrade it"}, warnings, "warning text")
}

// TestEditToolWarningsAfterLaunchPublishOnTheRelaunchPath pins the routing of a
// fundi child's MCP warnings through a real launch: the launch build's warning
// lands in the spawn response slice, and a later rebuild's warning (raised
// without any MCPSource call count change) publishes on the relaunch-warning
// path instead. It fails if the runner's Build wrapper stops closing the
// launch window.
func TestEditToolWarningsAfterLaunchPublishOnTheRelaunchPath(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	dir := t.TempDir()
	configPath := filepath.Join(dir, "mcp.json")
	ck.Require().NoError(os.WriteFile(configPath, []byte(`{"mcpServers":{}}`), 0o644), "write mcp config")

	// A non-admin owner's explicit mcp_config is ignored, which is a warning
	// the MCP resolver produces at launch and again at every rebuild.
	req := baseRequest()
	req.Cwd = dir
	req.MCPConfig = configPath
	const childID = "c_edit_warn"
	var warnings []string
	runner, err := c.agentRunner(req, childID, false, "brent", "user-f8", nil, &warnings)
	ck.Require().NoError(err, "agentRunner")

	events, cancel := c.native.Subscribe(childID)
	defer cancel()

	ch, err := child.Spawn(context.Background(), child.SpawnSpec{ChildID: childID, Cwd: dir, Runner: runner})
	ck.Require().NoError(err, "spawn the in-process child")
	t.Cleanup(func() { _, _ = ch.Shutdown(2*time.Second, 2*time.Second) })
	select {
	case <-ch.Idle():
	case <-time.After(20 * time.Second):
		t.Fatal("the child never answered get_state")
	}

	launchWarnings := c.warningsCopy(&warnings)
	ck.Require().True(len(launchWarnings) > 0, "no launch warning reached the spawn response")
	ck.StrContains(strings.Join(launchWarnings, "\n"), "was ignored", "launch warning text")
	for _, ev := range drainEvents(events) {
		ck.Nil(ev.GetWarning(), "a launch warning must not publish on the bus, got %v", ev)
	}

	// A rebuild after the launch re-resolves the servers and warns again.
	ck.Require().NoError(ch.Send([]byte(`{"type":"prompt","id":"f1","message":"/clear"}`)), "send /clear")
	var got *rafikiv1.WarningEvent
	deadline := time.After(20 * time.Second)
	for got == nil {
		select {
		case ev := <-events:
			if w := ev.GetWarning(); w != nil {
				got = w
			}
		case <-deadline:
			t.Fatal("no relaunch warning published for the post-launch rebuild")
		}
	}
	ck.StrContains(got.GetMessage(), "was ignored", "relaunch warning text")
	ck.Eq(len(launchWarnings), len(c.warningsCopy(&warnings)),
		"a post-launch warning must not append to the spawn response slice")
}

// TestAgentRuntimeOptionsAppliesTheStoredSelection pins that the daemon reads
// the operator's stored tools choice before anything asks AllowsBuiltin, reads
// it live afterwards, and that MCPSource rebuilds its scope from the row on
// every call using the selection's server list as the whole chain.
func TestAgentRuntimeOptionsAppliesTheStoredSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	dir := t.TempDir()
	cfg := filepath.Join(dir, "mcp.json")
	ck.Require().NoError(os.WriteFile(cfg, []byte(`{"mcpServers":{"linear":{"command":"echo"}}}`), 0o600), "write mcp config")
	const childID = "c_edit_selection"
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindFundi, Cwd: dir,
		MCPConfig: cfg, MCPChain: [][]string{{"all"}},
		ToolSet: []string{"read"},
	})
	req := baseRequest()
	req.Cwd = dir

	ro, err := c.agentRuntimeOptionsFor(req, childID, false, "", "", "", "")
	ck.Require().NoError(err, "agentRuntimeOptionsFor")
	ck.Require().NotNil(ro.Selection, "Selection is wired")
	ck.True(ro.AllowsBuiltin("read"), "the stored tools list allows read")
	ck.False(ro.AllowsBuiltin("bash"), "the stored tools list removes bash")

	// An edit reaches the next check without a relaunch.
	ck.Require().NoError(c.st.Update(childID, func(s *childstore.Session) {
		s.ToolSet = []string{"bash"}
	}), "edit tools")
	ck.True(currentOptions(ro).AllowsBuiltin("bash"), "a live edit reaches a later check")
	ck.False(currentOptions(ro).AllowsBuiltin("read"), "the removed tool is not allowed after the edit")
	sel := ro.Selection()
	ck.Require().NotNil(sel.Tools, "the selection reads the row's tools")
	ck.EqDeep([]string{"bash"}, *sel.Tools, "the selection follows the edit")

	ctx := context.Background()
	servers, _ := ro.MCPSource(ctx, nil, fundi.Selection{})
	ck.EqDeep([]string{"linear"}, mcpNames(servers), "the row's chain allows the configured server")
	none := []string{}
	servers, _ = ro.MCPSource(ctx, nil, fundi.Selection{MCPServers: &none})
	ck.Len(servers, 0, "an edited empty list is the whole chain: no servers")
	one := []string{"linear"}
	servers, _ = ro.MCPSource(ctx, nil, fundi.Selection{MCPServers: &one})
	ck.EqDeep([]string{"linear"}, mcpNames(servers), "an edited list names the server")
	ck.Require().NoError(c.st.Update(childID, func(s *childstore.Session) {
		s.MCPServerSet = []string{}
	}), "edit servers")
	// A source call with no applied selection keeps the row's last applied
	// chain (the pending edit is not announced early); the selection the
	// engine holds does carry it.
	servers, _ = ro.MCPSource(ctx, nil, fundi.Selection{})
	ck.EqDeep([]string{"linear"}, mcpNames(servers),
		"a source call without an applied selection does not use the pending edit")
	servers, _ = ro.MCPSource(ctx, nil, ro.Selection())
	ck.Len(servers, 0, "the current selection's empty server list is the whole chain")
}

// TestAgentRuntimeOptionsUsesTheSpawnRequestSelectionBeforeARowExists pins the
// other half: a fresh spawn (a person's fork carries its source's lists on the
// request) applies the request's selection, and its MCP source honours an
// edited server list as the whole chain.
func TestAgentRuntimeOptionsUsesTheSpawnRequestSelectionBeforeARowExists(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	dir := t.TempDir()
	cfg := filepath.Join(dir, "mcp.json")
	ck.Require().NoError(os.WriteFile(cfg, []byte(`{"mcpServers":{"linear":{"command":"echo"}}}`), 0o600), "write mcp config")
	req := baseRequest()
	req.Cwd = dir
	req.MCPConfig = cfg
	req.MCPChain = [][]string{{"all"}}
	req.ToolSet = []string{"read"}
	req.MCPServerSet = []string{}

	ro, err := c.agentRuntimeOptionsFor(req, "c_fresh_selection", false, "", "", "", "")
	ck.Require().NoError(err, "agentRuntimeOptionsFor")
	ck.True(ro.AllowsBuiltin("read"), "the request's tools list allows read")
	ck.False(ro.AllowsBuiltin("bash"), "the request's tools list removes bash")
	servers, _ := ro.MCPSource(context.Background(), nil, ro.Selection())
	ck.Len(servers, 0, "the request's edited empty server list is the whole chain")
}
