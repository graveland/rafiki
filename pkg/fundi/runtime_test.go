package fundi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/skills"

	"github.com/multigres/testkit/assert"
)

// fakeRuntimeOptions returns options that build a working engine with no API
// credentials and no database: FakeTurns replaces the upstream sender.
//
// FakeTurns is a path to an ndjson file of scripted anthropic.Message bodies
// (see Config.FakeTurns / LoadFakeSender), not literal reply text, so this
// uses the writeFakeTurns/sampleEndTurn helpers already in this test package
// (config_test.go, engine_test.go) rather than a bare string.
func fakeRuntimeOptions(t *testing.T, cwd string) RuntimeOptions {
	t.Helper()
	return RuntimeOptions{
		Model:          "anthropic/claude-sonnet-4-5",
		Cwd:            cwd,
		Ref:            "test-ref",
		SpillDir:       t.TempDir(),
		FakeTurns:      writeFakeTurns(t, sampleEndTurn),
		NoSkills:       true,
		NoContextFiles: true,
		Providers:      providers.Default(),
	}
}

// TestBuildRuntimeConstructsEngine is a construction smoke test: it only
// proves BuildRuntime returns a working engine end to end (tool registry,
// skills, MCP, Config, Engine all wired). It does NOT prove the project tier
// is resolved correctly — see TestResolveContentUsesProjectContextOverride and
// TestResolveContentNilProjectContextSkipsLocalRead for those regression
// guards, which are real because they can observe the resolved content
// directly instead of going through Config.ContextFiles into a system prompt
// no test can reach.
func TestBuildRuntimeConstructsEngine(t *testing.T) {
	c := assert.NewAborting(t)
	opts := fakeRuntimeOptions(t, t.TempDir())

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime")
	defer shutdown()
	c.NotNil(eng, "BuildRuntime returned a nil engine")
	c.False(eng.refreshSystemPrompt == nil, "BuildRuntime must wire the /clear prompt rebuild")
}

// TestResolveContentUsesProjectContextOverride is the regression guard this
// task exists to install: it proves resolveContent (and therefore
// BuildRuntime) resolves the project tier from opts.ProjectContext, never by
// reading opts.Cwd or the process working directory off disk. The daemon's
// own filesystem is irrelevant to a fundi child — the project tier, when
// there is one, is always fetched from whichever machine holds the workspace
// and handed down as the override.
//
// This is a two-sided discriminator: opts.Cwd and the process cwd each get
// their own AGENTS.md with a distinct marker, so a resolveContent that read
// either of them instead of trusting the override would surface the WRONG
// marker, not just fail to find the right one.
func TestResolveContentUsesProjectContextOverride(t *testing.T) {
	c := assert.NewCollecting(t)
	childCwd := t.TempDir()
	c.Require().NoError(os.WriteFile(filepath.Join(childCwd, "AGENTS.md"), []byte("MARKER-CHILD-CWD"), 0o644), "write child AGENTS.md")

	// The process cwd gets its OWN marker. That is what makes this a real
	// discriminator: reading the wrong directory does not merely fail to find
	// the right marker, it finds a different one.
	processCwd := t.TempDir()
	c.Require().NoError(os.WriteFile(filepath.Join(processCwd, "AGENTS.md"), []byte("MARKER-PROCESS-CWD"), 0o644), "write process AGENTS.md")
	prev, err := os.Getwd()
	c.Require().NoError(err, "getwd")
	c.Require().NoError(os.Chdir(processCwd), "chdir")
	t.Cleanup(func() {
		c.NoError(os.Chdir(prev), "restore cwd")
	})

	override := "MARKER-EXECUTOR-OVERRIDE"
	got, _, err := resolveContent(RuntimeOptions{Cwd: childCwd, NoSkills: true, ProjectContext: &override})
	c.Require().NoError(err, "resolveContent")
	c.StrContains(got, "MARKER-EXECUTOR-OVERRIDE", "context files missing the override marker; got")
	c.False(strings.Contains(got, "MARKER-CHILD-CWD") || strings.Contains(got, "MARKER-PROCESS-CWD"), "context files contain a cwd marker: content was resolved from disk instead of the ProjectContext override")
}

// TestResolveContentNilProjectContextSkipsLocalRead proves the other half of
// the same fix directly: when no executor is bound (ProjectContext nil),
// resolveContent must NOT fall back to reading opts.Cwd off the daemon's own
// disk — even when real content sits right there. No executor means no
// project tier, never "read it locally instead"; see the workspace-tier rule
// that a fundi child with no executor gets no filesystem tools either.
func TestResolveContentNilProjectContextSkipsLocalRead(t *testing.T) {
	c := assert.NewCollecting(t)
	cwd := t.TempDir()
	c.Require().NoError(os.WriteFile(filepath.Join(cwd, "AGENTS.md"), []byte("MARKER-SHOULD-NOT-APPEAR"), 0o644), "write AGENTS.md")

	got, _, err := resolveContent(RuntimeOptions{Cwd: cwd, NoSkills: true})
	c.Require().NoError(err, "resolveContent")
	c.NotStrContains(got, "MARKER-SHOULD-NOT-APPEAR", "resolveContent read opts.Cwd locally despite a nil ProjectContext (no executor bound)")
}

// TestResolveContentSkillsStarMeansAll checks that Skills: "*" is treated as
// an explicit "all", not a literal filter name that matches nothing.
func TestResolveContentSkillsStarMeansAll(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := t.TempDir()
	skillDir := filepath.Join(skillsDir, "example")
	c.NoError(os.MkdirAll(skillDir, 0o755))
	skillMD := "---\nname: example\ndescription: an example skill\n---\nbody\n"
	c.NoError(os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skillMD), 0o644))

	_, discovered, err := resolveContent(RuntimeOptions{
		Cwd:            t.TempDir(),
		NoContextFiles: true,
		SkillsDirs:     []string{skillsDir},
		Skills:         "*",
	})
	c.NoError(err, "resolveContent")
	c.Len(discovered, 1, "Skills=\"*\" must discover every skill (want 1, got %d)", len(discovered))
}

// TestBuildRuntimeRejectsRelativeCwd guards the same failure from the other
// side: a relative cwd would resolve against the daemon's directory.
func TestBuildRuntimeRejectsRelativeCwd(t *testing.T) {
	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	opts := fakeRuntimeOptions(t, "relative/path")
	_, _, err := BuildRuntime(context.Background(), fe, opts)
	assert.NewAborting(t).Error(err, "expected an error for a relative Cwd, got nil")
}

// Later tiers shadow earlier ones, and shadowing is by QUALIFIED name — so a
// bare directory skill named "deploy" and a database skill "rafiki:deploy" are
// different skills that coexist, while two skills with the same qualified name
// collapse to the later tier's.
func TestFoldSkillsLaterTiersShadowEarlier(t *testing.T) {
	c := assert.NewCollecting(t)
	db := []skills.SkillMeta{
		{Namespace: "rafiki", Name: "coordinating", Description: "from db", Inline: true},
		{Namespace: "rafiki", Name: "deploy", Description: "db deploy", Inline: true},
	}
	local := []skills.SkillMeta{
		{Name: "deploy", Description: "local deploy", Path: "/l/deploy/SKILL.md"},
	}
	project := []skills.SkillMeta{
		{Name: "deploy", Description: "project deploy", Remote: true},
	}

	got := FoldSkills(db, local, project)

	c.Require().Len(got, 3, "got %d skills, want 3", len(got))
	byQN := map[string]skills.SkillMeta{}
	for _, s := range got {
		byQN[s.QualifiedName()] = s
	}
	if d := byQN["deploy"]; d.Description != "project deploy" {
		t.Errorf("bare deploy: got %q, want the project tier to win", d.Description)
	}
	if d := byQN["rafiki:deploy"]; d.Description != "db deploy" {
		t.Errorf("rafiki:deploy: got %q, want the db row untouched by a bare local skill", d.Description)
	}
	_, ok := byQN["rafiki:coordinating"]
	c.True(ok, "rafiki:coordinating went missing")
}

// Ordering is load-bearing: the inventory sits in the system prompt under
// rafiki's prompt-cache breakpoint, so unstable order busts the cache prefix
// on every turn.
func TestFoldSkillsIsSortedByQualifiedName(t *testing.T) {
	got := FoldSkills(
		[]skills.SkillMeta{{Namespace: "rafiki", Name: "zebra", Inline: true}},
		[]skills.SkillMeta{{Name: "alpha"}},
		[]skills.SkillMeta{{Namespace: "pg", Name: "middle", Inline: true}},
	)
	var names []string
	for _, s := range got {
		names = append(names, s.QualifiedName())
	}
	want := []string{"alpha", "pg:middle", "rafiki:zebra"}
	assert.NewCollecting(t).EqDiff(want, names, "got")
}

// TestBuildRuntimeInProcessWorkspaceKeepsWorkspaceTools pins the standalone
// `rafikid fundi` guarantee: a process that is its own workspace gets the file
// and shell tools via an in-process executor, so the executor rule has one
// path rather than an exemption. Without this the standalone CLI would compile
// and run while silently losing every filesystem tool.
func TestBuildRuntimeInProcessWorkspaceKeepsWorkspaceTools(t *testing.T) {
	c := assert.NewCollecting(t)
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.InProcessWorkspace = true

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.Require().NoError(err, "BuildRuntime")
	defer shutdown()

	names := map[string]bool{}
	for _, def := range eng.tools.Definitions() {
		names[def.Name] = true
	}
	for _, name := range []string{"read", "write", "edit", "Glob", "Grep", "ls", "bash"} {
		c.False(!names[name], "%q is missing; the standalone mode must keep its workspace tools", name)
	}
	for _, name := range []string{"glob", "grep"} {
		c.False(names[name], "the lowercase %q was replaced by the Claude-shaped spelling", name)
	}
}

// TestBuildRuntimeNoBuiltinToolsPrefillRuns pins the tool-less pre-fill
// wiring end to end: with NoBuiltinTools the MODEL's tool definitions are
// empty, yet a configured pre-fill still runs — through the internal reader
// BuildRuntime materializes (real read via the in-process executor) — and
// persists the ONE user text row, so a tool-less batch seat gets its files.
func TestBuildRuntimeNoBuiltinToolsPrefillRuns(t *testing.T) {
	c := assert.NewAborting(t)
	cwd := t.TempDir()
	c.NoError(os.WriteFile(filepath.Join(cwd, "a.txt"), []byte("alpha line\nbeta line\n"), 0o644), "write a.txt")
	opts := fakeRuntimeOptions(t, cwd)
	opts.InProcessWorkspace = true
	opts.NoBuiltinTools = true
	opts.Prefill = []protocol.PrefillRead{{Path: "a.txt"}}

	out := &syncBuffer{}
	fe := NewFrontend(strings.NewReader(""), out, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime")
	defer shutdown()

	// The model sees no tools at all.
	if defs := eng.tools.Definitions(); len(defs) != 0 {
		names := make([]string, 0, len(defs))
		for _, d := range defs {
			names = append(names, d.Name)
		}
		t.Fatalf("model tool definitions = %v, want none under NoBuiltinTools", names)
	}

	// The pre-fill ran anyway, through the internal reader. A prompt turn
	// serializes behind it on the same worker goroutine — and the in-memory
	// store must not be polled concurrently — so queue one and wait; the
	// scripted fake turns answer it.
	eng.HandlePrompt("go")
	eng.Wait()
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 3, "history has %d rows, want 3 (text prefill, task, reply)", len(hist))
	row := hist[0].Msg
	c.False(row.Role != msg.User || len(row.Content) != 1, "prefill row = %+v, want one user text block", row.Content)
	text := nodeText(hist[0])
	if !strings.HasPrefix(text, PrefillTextPreamble) {
		t.Fatalf("prefill row does not start with the text marker: %q", text)
	}
	c.StrContains(text, "=== a.txt ===\n     1\talpha line\n     2\tbeta line\n", "prefill row missing a.txt's header + numbered contents; got:\n")
	for _, b := range row.Content {
		switch b.(type) {
		case msg.ToolUse, msg.ToolResult:
			t.Fatalf("tool-less pre-fill row carries a tool block: %T", b)
		}
	}
}

// TestBuildRuntimeNilPoolIsInMemory pins the contract Task 5 depends on: no
// pool means an in-memory conversation, and BuildRuntime must never open one.
// A BuildRuntime that dialled a database here would make every unit test in
// this package require postgres.
func TestBuildRuntimeNilPoolIsInMemory(t *testing.T) {
	c := assert.NewAborting(t)
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.Pool = nil

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime with a nil pool")
	defer shutdown()
	c.NotNil(eng, "nil engine")
}

// hasToolNamed reports whether registry advertises a tool with the given
// name, via the same Definitions() list sent to the model on every turn.
func hasToolNamed(registry *tools.Registry, name string) bool {
	for _, def := range registry.Definitions() {
		if def.Name == name {
			return true
		}
	}
	return false
}

// TestMaterializeAllOmitsSkillToolWithZeroSkills is the regression guard for
// the refactor that swapped an explicit, guarded skill-tool registration for
// tools.DefaultBlueprint.MaterializeAll. MaterializeAll used to register every
// blueprint unconditionally, including SkillBlueprint, whose Materialize
// happily built a working "skill" tool over an empty skill set. That tool
// could only ever respond "unknown skill; available skills: " to every call,
// and it silently broke --no-skills' promise (usage.go: "disables skill
// discovery and the skill tool entirely") since NoSkills only ever affected
// discovery, never registration.
func TestMaterializeAllOmitsSkillToolWithZeroSkills(t *testing.T) {
	registry := tools.DefaultBlueprint.MaterializeAll(tools.ToolOpts{})
	assert.NewAborting(t).False(hasToolNamed(registry, "skill"), "skill tool advertised despite zero discovered skills")
}

// TestMaterializeAllIncludesSkillToolWithSkills is the positive-side
// discriminator: it proves SkillBlueprint declines conditionally on
// opts.Skills, rather than the skill tool having been dropped outright.
func TestMaterializeAllIncludesSkillToolWithSkills(t *testing.T) {
	registry := tools.DefaultBlueprint.MaterializeAll(tools.ToolOpts{
		Skills: []skills.SkillMeta{{Name: "reviewer", Description: "reviews code"}},
	})
	assert.NewAborting(t).True(hasToolNamed(registry, "skill"), "skill tool missing despite a non-empty discovered skill set")
}

// TestBuildRuntimeNoSkillsOmitsSkillTool exercises the same guarantee through
// the real BuildRuntime → resolveContent → MaterializeAll path, pinning that
// NoSkills actually reaches materialization and not just discovery.
func TestBuildRuntimeNoSkillsOmitsSkillTool(t *testing.T) {
	c := assert.NewAborting(t)
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.NoSkills = true

	_, discovered, err := resolveContent(opts)
	c.NoError(err, "resolveContent")
	c.Empty(discovered, "NoSkills discovered %d skills, want 0", len(discovered))

	registry := tools.DefaultBlueprint.MaterializeAll(tools.ToolOpts{Skills: discovered})
	c.False(hasToolNamed(registry, "skill"), "skill tool advertised with --no-skills set")
}

// TestRuntimeToolAllowlistFiltersBuiltinsOnly drives the built-in tool
// allowlist through the real BuildRuntime path: Tools filters the materialized
// registry to exactly the named built-ins, NoBuiltinTools wins by leaving
// none, and an empty Tools is today's behaviour — the full default set.
// InProcessWorkspace is set so the workspace tier (read/bash/…) actually
// materializes; without it those tools decline and an allowlist naming them
// could not be distinguished from a typo. The registry is read through
// eng.tools.Definitions(), the same list the model sees on every turn.
func TestRuntimeToolAllowlistFiltersBuiltinsOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	build := func(mutate func(*RuntimeOptions)) *Engine {
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.InProcessWorkspace = true
		if mutate != nil {
			mutate(&opts)
		}
		fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
		eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
		c.Require().NoError(err, "BuildRuntime")
		t.Cleanup(shutdown)
		return eng
	}
	toolNames := func(eng *Engine) []string {
		var names []string
		for _, def := range eng.tools.Definitions() {
			names = append(names, def.Name)
		}
		return names
	}

	allowed := build(func(o *RuntimeOptions) { o.Tools = "read,bash" })
	got := toolNames(allowed)
	slices.Sort(got)
	c.EqDiff([]string{"bash", "call_tool", "read"}, got, "Tools=\"read,bash\" left %v, want exactly [bash call_tool read]", got)

	none := build(func(o *RuntimeOptions) { o.NoBuiltinTools = true })
	if names := toolNames(none); len(names) != 0 {
		t.Errorf("NoBuiltinTools left %d tools registered, want 0: %v", len(names), names)
	}

	// Empty means all: the same workspace tools the unfiltered standalone mode
	// guarantees must still be present.
	full := build(nil)
	names := toolNames(full)
	for _, name := range []string{"read", "write", "edit", "Glob", "Grep", "ls", "bash"} {
		c.Contains(names, name, "Tools=\"\" is missing %q; an empty allowlist must keep the full default set", name)
	}
}

// Tool allowlists match names case-insensitively, both when the registry is
// filtered and in AllowsBuiltin: a preset or spawn naming "glob" must reach
// the "Glob" tool rather than silently leaving the agent with no search tool.
func TestRuntimeToolAllowlistMatchesNamesCaseInsensitively(t *testing.T) {
	c := assert.NewCollecting(t)
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.InProcessWorkspace = true
	opts.Tools = "glob,GREP"
	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.Require().NoError(err, "BuildRuntime")
	t.Cleanup(shutdown)
	var names []string
	for _, def := range eng.tools.Definitions() {
		names = append(names, def.Name)
	}
	slices.Sort(names)
	c.EqDiff([]string{"Glob", "Grep", "call_tool"}, names, "Tools=%q left %v, want [Glob Grep call_tool]", opts.Tools, names)
	c.True(opts.AllowsBuiltin("Glob"), "AllowsBuiltin(\"Glob\") with Tools=%q", opts.Tools)
	c.True(opts.AllowsBuiltin("Grep"), "AllowsBuiltin(\"Grep\") with Tools=%q", opts.Tools)
	c.False(opts.AllowsBuiltin("read"), "AllowsBuiltin(\"read\") with Tools=%q", opts.Tools)
}

// wantsLSP reports whether BuildRuntime should construct a language-server
// manager. Only a process that is its own workspace can reach the lsp_* tools
// through opts.LSP; everywhere else they are proxied to the executor or not
// registered at all.
func TestWantsLSPOnlyForInProcessWorkspace(t *testing.T) {
	c := assert.NewCollecting(t)
	c.True(wantsLSP(RuntimeOptions{InProcessWorkspace: true}), "InProcessWorkspace=true must want LSP; the standalone mode would lose its language servers")
	c.False(wantsLSP(RuntimeOptions{}), "a plain RuntimeOptions must not want LSP; the daemon's manager is unreachable")
}

// TestBuildRuntimeRequiresRipgrep pins the startup dependency check: a
// missing rg must fail loudly once in checkRipgrep rather than once per tool
// call. rgPath (pkg/fundi/tools) is a cached sync.OnceValue and cannot be
// un-cached by t.Setenv, which is exactly why checkRipgrep does its own
// exec.LookPath instead of calling tools.RipgrepAvailable — this test would
// be vacuous (pass no matter what PATH says) against the cached path.
func TestBuildRuntimeRequiresRipgrep(t *testing.T) {
	if !tools.RipgrepAvailable() {
		t.Skip("ripgrep not on PATH; this test asserts the happy path is reachable")
	}
	// PATH without rg makes the dependency check fire.
	t.Setenv("PATH", t.TempDir())
	if err := checkRipgrep(); err == nil {
		t.Fatal("expected an error when ripgrep is absent")
	} else if !strings.Contains(err.Error(), "ripgrep") {
		t.Fatalf("error must name the missing dependency, got: %v", err)
	}
}

// TestBuildRuntimeRequiresRTKWhenModeOn pins the one behaviour that makes
// RTKOn different from RTKAuto.
//
// Both modes fall through to plain bash when rtk is absent, so before this
// check `on` was byte-identical to `auto`: an operator who set it precisely
// to make the dependency non-optional got a silently uncompressed session
// with no error and no log line, burning many times the tokens on
// git/docker/kubectl output. The per-call path still fails open by design;
// the guarantee is stated once, here.
func TestBuildRuntimeRequiresRTKWhenModeOn(t *testing.T) {
	// PATH without rtk makes the dependency check fire.
	t.Setenv("PATH", t.TempDir())

	if err := checkRTK(tools.RTKOn); err == nil {
		t.Fatal("--bash-rtk=on with no rtk on PATH must be a startup error")
	} else if !strings.Contains(err.Error(), "rtk") {
		t.Fatalf("error must name the missing dependency, got: %v", err)
	}

	// auto and off must remain unaffected: falling back to plain bash is
	// their whole contract, and failing startup for them would break every
	// deployment that never had rtk.
	for _, mode := range []tools.RTKMode{tools.RTKAuto, tools.RTKOff} {
		assert.NewCollecting(t).NoError(checkRTK(mode), "checkRTK(%q) must not fail when rtk is absent, got", mode)
	}
}

// TestBuildRuntimeMissingMCPConfigIsAnError pins the contract cmd/rafikid relies
// on: BuildRuntime errors on any MCPConfig path that does not exist. The
// "silently skip a defaulted <cwd>/.mcp.json" behaviour stays in cmd/rafikid,
// which passes an empty MCPConfig in that case.
func TestBuildRuntimeMissingMCPConfigIsAnError(t *testing.T) {
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.MCPConfig = filepath.Join(t.TempDir(), "does-not-exist.json")

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	_, _, err := BuildRuntime(context.Background(), fe, opts)
	assert.NewAborting(t).Error(err, "expected an error for a non-existent MCPConfig, got nil")
}

// TestBuildRuntimeAlwaysSuppliesATaskStore verifies the never-nil invariant:
// even with a nil Pool, ToolOpts.Tasks must be non-nil (memory store). A nil
// store would panic inside the task tools on first use.
func TestBuildRuntimeAlwaysSuppliesATaskStore(t *testing.T) {
	c := assert.NewAborting(t)
	opts := fakeRuntimeOptions(t, t.TempDir())

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime")
	defer shutdown()
	c.NotNil(eng, "BuildRuntime returned a nil engine")
	// Engine constructed without panic — the task store is non-nil.
}

// TestResolveContentTruncatesContextFilesToBudget proves resolveContent
// (and therefore BuildRuntime) applies opts.ContextFilesBudget to the
// combined context-files content, the same way the earlier
// TestResolveContentUsesProjectContextOverride proves the override source.
func TestResolveContentTruncatesContextFilesToBudget(t *testing.T) {
	c := assert.NewCollecting(t)
	override := strings.Repeat("A", 10000)
	got, _, err := resolveContent(RuntimeOptions{
		Cwd:                t.TempDir(),
		NoSkills:           true,
		ProjectContext:     &override,
		ContextFilesBudget: 10, // 40 bytes at estimatedCharsPerToken=4
	})
	c.Require().NoError(err, "resolveContent")
	c.Less(len(override), len(got), "expected truncated content shorter than the 10000-byte input, got")
	c.StrContains(got, "truncated to fit this model's context budget", "expected a truncation marker, got")
}

// TestResolveContentZeroBudgetIsUnlimited confirms the default
// (ContextFilesBudget unset, the zero value) behaves exactly as before this
// task — no truncation at all.
func TestResolveContentZeroBudgetIsUnlimited(t *testing.T) {
	c := assert.NewCollecting(t)
	override := strings.Repeat("A", 10000)
	got, _, err := resolveContent(RuntimeOptions{
		Cwd:            t.TempDir(),
		NoSkills:       true,
		ProjectContext: &override,
	})
	c.Require().NoError(err, "resolveContent")
	c.Eq(override, got, "expected content unchanged with no budget set, got %d bytes (want %d)", len(got), len(override))
}

func TestFilterMCPServers(t *testing.T) {
	cfg := map[string]tools.MCPServerConfig{
		"a": {Command: "cmd-a"},
		"b": {Command: "cmd-b"},
	}

	cases := []struct {
		name      string
		allowlist string
		wantKeys  []string
	}{
		{"empty means all", "", []string{"a", "b"}},
		{"star means all", "*", []string{"a", "b"}},
		{"one name", "a", []string{"a"}},
		{"unknown name filters to nothing", "nonexistent", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			got := filterMCPServers(cfg, tc.allowlist)
			c.Require().Len(got, len(tc.wantKeys), "filterMCPServers(%q) = %v, want keys %v", tc.allowlist, got, tc.wantKeys)
			for _, k := range tc.wantKeys {
				_, ok := got[k]
				c.True(ok, "filterMCPServers(%q) missing key %q", tc.allowlist, k)
			}
		})
	}
}

// TestBuildRuntimeNoMCPSkipsConnection proves opts.NoMCP short-circuits the
// whole MCP connect block even when MCPConfig points at a real file — no
// attempt to dial anything.
func TestBuildRuntimeNoMCPSkipsConnection(t *testing.T) {
	c := assert.NewAborting(t)
	mcpPath := filepath.Join(t.TempDir(), ".mcp.json")
	// A server config that would fail to connect if ConnectMCP ever tried:
	// "command-that-does-not-exist" is not on PATH.
	c.NoError(os.WriteFile(mcpPath, []byte(`{"mcpServers":{"x":{"command":"command-that-does-not-exist"}}}`), 0o644))

	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.MCPConfig = mcpPath
	opts.NoMCP = true

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime")
	defer shutdown()
	c.NotNil(eng, "BuildRuntime returned a nil engine")
}

// The database tier is the BASE layer: a daemon-local directory or a workspace
// project skill with the same qualified name wins over it. Bare names never
// collide with namespaced ones, so this only bites within a namespace.
func TestInlineSkillsAreTheLowestTier(t *testing.T) {
	c := assert.NewCollecting(t)
	inline := []skills.SkillMeta{
		{Namespace: "rafiki", Name: "shared", Description: "from db", Inline: true},
	}
	project := []skills.SkillMeta{
		{Namespace: "rafiki", Name: "shared", Description: "from project", Remote: true},
	}
	got := FoldSkills(inline, nil, project)
	c.Require().Len(got, 1, "got %d, want 1", len(got))
	c.Eq("from project", got[0].Description, "got")
}

// TestChildEnvForwardsOverlayPerChild pins the per-child environment join:
// the forwarded caller env overlays the serving process's environment for
// THIS child's ToolOpts.Env, each child's join is independent, and — because
// the result rides exec.Cmd instead of os.Setenv — the serving process's OWN
// environment is never the vehicle. The old implementation Setenv'd the
// forwarded map into the process, which made the last-spawned child's values
// global, leaked one child's variables into another's subprocesses, and
// silently replaced what the operator's environment files deliberately set.
func TestChildEnvForwardsOverlayPerChild(t *testing.T) {
	base := []string{"PATH=/opt/daemon/bin", "HOME=/home/op"}

	first := childEnv(base, map[string]string{"FORWARDED_PROBE": "first", "PATH": "/first/bin"})
	second := childEnv(base, map[string]string{"OTHER_PROBE": "second"})

	c := assert.NewAborting(t)
	c.Eq("/first/bin", tools.EnvGet(first, "PATH"), "forwarded PATH wins for its child")
	c.Eq("first", tools.EnvGet(first, "FORWARDED_PROBE"), "forwarded key lands")
	c.Eq("/home/op", tools.EnvGet(first, "HOME"), "base-only keys pass through")
	c.Eq("/opt/daemon/bin", tools.EnvGet(second, "PATH"), "a sibling without the overlay keeps the base PATH")
	c.Eq("", tools.EnvGet(second, "FORWARDED_PROBE"), "one child's forwarded key never reaches another's env")
	c.Eq("/opt/daemon/bin", tools.EnvGet(base, "PATH"), "the base itself is never mutated")
}

// TestBuildRuntimeLeavesProcessEnvUntouched pins the no-Setenv half of the
// contract at the construction level: building an engine with a forwarded env
// must not change the serving process's environment.
func TestBuildRuntimeLeavesProcessEnvUntouched(t *testing.T) {
	c := assert.NewAborting(t)
	before := os.Environ()

	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.Env = map[string]string{"FORWARDED_PROBE": "child"}

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime")
	t.Cleanup(shutdown)
	c.NotNil(eng, "nil engine")

	after := os.Environ()
	c.Eq(len(before), len(after), "process environ length unchanged")
	for i := range before {
		if before[i] != after[i] {
			t.Errorf("process environ changed at %d: %q -> %q", i, before[i], after[i])
		}
	}
}

// fakeRecallBinding is a do-nothing tools.RecallBinding. BuildRuntime only
// needs a non-nil binding to register the recall and memory tools; this test
// never calls them.
type fakeRecallBinding struct{ tools.RecallBinding }

// TestRecallSectionFromRuntimeOptions pins the RuntimeOptions -> Config ->
// SysPromptConfig hop end to end: only an owned child with a wired binding
// gets recall guidance. Inspect the actual model request via the child's
// injected provider sender.
func TestRecallSectionFromRuntimeOptions(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)

	systemText := func(owner string, binding tools.RecallBinding) string {
		sender := newCapturingSender(t, sampleEndTurn)
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.FakeTurns = ""
		opts.OwnerUserID = owner
		opts.Recall = binding
		opts.ProviderSenders = map[string]llm.Sender{"anthropic": sender}

		fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
		eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
		c.Require().NoError(err, "BuildRuntime")
		defer shutdown()

		eng.HandlePrompt("hi")
		eng.Wait()
		c.Require().Len(sender.captured, 1, "expected exactly one API request")

		var sb strings.Builder
		for _, block := range sender.captured[0].System {
			sb.WriteString(block.Text)
		}
		return sb.String()
	}

	c.StrContains(systemText("owner", fakeRecallBinding{}), "## Recall", "an owned child with a wired binding gets recall guidance")
	c.NotStrContains(systemText("owner", nil), "## Recall", "an unwired child gets no recall guidance")
	c.NotStrContains(systemText("", fakeRecallBinding{}), "## Recall", "an ownerless child gets no recall guidance")
}

// TestRecallSectionGatedOnFilteredToolSet pins that the recall nudge follows the
// allowlist-FILTERED tool set, not the binding alone. The section names the
// recall and memory tools, so a `tools` allowlist (or --no-builtin-tools) that
// strips them must silence it even with a non-nil binding. Reverting the gate to
// `opts.Recall != nil` makes the stripped case emit `## Recall` and fails here.
func TestRecallSectionGatedOnFilteredToolSet(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)

	systemText := func(toolAllowlist string, noBuiltinTools bool) string {
		sender := newCapturingSender(t, sampleEndTurn)
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.FakeTurns = ""
		opts.OwnerUserID = "owner"
		opts.Recall = fakeRecallBinding{}
		opts.NoBuiltinTools = noBuiltinTools
		opts.Tools = toolAllowlist
		opts.ProviderSenders = map[string]llm.Sender{"anthropic": sender}

		fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
		eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
		c.Require().NoError(err, "BuildRuntime")
		defer shutdown()

		eng.HandlePrompt("hi")
		eng.Wait()
		c.Require().Len(sender.captured, 1, "expected exactly one API request")

		var sb strings.Builder
		for _, block := range sender.captured[0].System {
			sb.WriteString(block.Text)
		}
		return sb.String()
	}

	c.StrContains(systemText("", false), "## Recall", "no allowlist keeps recall guidance")
	c.NotStrContains(systemText("read", false), "## Recall", "stripping recall and memory tools silences guidance")
	c.NotStrContains(systemText("memory_get,recall,recall_context", false), "## Recall", "retaining recall without memory_put is insufficient")
	c.NotStrContains(systemText("memory_get,memory_put,recall_context", false), "## Recall", "retaining memory_put without recall is insufficient")
	c.NotStrContains(systemText("memory_get,memory_put,recall", false), "## Recall", "retaining recall without recall_context is insufficient")
	c.NotStrContains(systemText("memory_put,recall,recall_context", false), "## Recall", "retaining memory_put without memory_get is insufficient")
	c.StrContains(systemText("memory_get,memory_put,recall,recall_context", false), "## Recall", "retaining memory and recall tools keeps legacy guidance")
	c.NotStrContains(systemText("", true), "## Recall", "disabling built-ins silences recall guidance")
}

// TestWaitSectionFollowsFilteredToolSet pins that the waiting rule is gated on
// the tool set the child actually has: it names subagents and background jobs,
// so an allowlist that strips agent_spawn and bash_start must silence it. The
// positive case needs an executor binding to register those tools, so it is
// covered at the BuildSystemPrompt level.
func TestWaitSectionFollowsFilteredToolSet(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)

	systemText := func(toolAllowlist string) string {
		sender := newCapturingSender(t, sampleEndTurn)
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.FakeTurns = ""
		opts.Tools = toolAllowlist
		opts.ProviderSenders = map[string]llm.Sender{"anthropic": sender}

		fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
		eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
		c.Require().NoError(err, "BuildRuntime")
		defer shutdown()

		eng.HandlePrompt("hi")
		eng.Wait()
		c.Require().Len(sender.captured, 1, "expected exactly one API request")

		var sb strings.Builder
		for _, block := range sender.captured[0].System {
			sb.WriteString(block.Text)
		}
		return sb.String()
	}

	c.NotStrContains(systemText("read"), "## Waiting", "an allowlist without agent_spawn or bash_start must silence the section; got")
}

// waitTestTool is a registry member with nothing behind it: canWait only ever
// asks for the NAME.
type waitTestTool string

func (n waitTestTool) Name() string            { return string(n) }
func (waitTestTool) Description() string       { return "test tool" }
func (waitTestTool) InputSchema() tools.Schema { return tools.Schema{Type: "object"} }

func (waitTestTool) Execute(context.Context, tools.ToolInput) (tools.ToolResult, error) {
	return tools.ToolResult{}, nil
}

// canWait is the waiting section's gate and must cover every tool that can
// leave work running. bash is the one that matters most: every bash call is
// auto-background-eligible (pkg/execpool sets AutoBackground for `bash`), so a
// preset that keeps bash while dropping bash_start and agent_spawn is still a
// child that ends up waiting on a job — and the previous
// "agent_spawn or bash_start" gate told exactly that child nothing.
func TestCanWaitCoversEveryAsyncTool(t *testing.T) {
	c := assert.NewAborting(t)
	async := []string{
		"bash", "bash_start", "agent_spawn", "agent_view", "agent_send",
		"pymodule_start", "ScheduleWakeup", "task_list",
	}
	for _, name := range async {
		c.True(slices.Contains(waitTools, name),
			"waitTools must name %q: a child whose allowlist keeps only that tool can still be left waiting", name)
		reg := tools.NewRegistry()
		reg.Register(waitTestTool(name))
		c.True(canWait(reg), "canWait with only %q registered", name)
	}

	// The section is paid for on every request, so a child with nothing async
	// in its allowlist must not get it.
	reg := tools.NewRegistry()
	reg.Register(waitTestTool("read"))
	reg.Register(waitTestTool("edit"))
	c.False(canWait(reg), "a read/edit-only child must not get the waiting section")
}

// canReport is the reporting section's gate: the child must actually have the
// outcome verb, or the prompt is telling it to call a tool it does not have.
func TestCanReportFollowsTheAgentResultTool(t *testing.T) {
	c := assert.NewAborting(t)
	with := tools.NewRegistry()
	with.Register(waitTestTool((tools.AgentResultBlueprint{}).Name()))
	c.True(canReport(with), "a child with agent_result gets the reporting section")

	without := tools.NewRegistry()
	without.Register(waitTestTool("read"))
	without.Register(waitTestTool((tools.AgentReportBlueprint{}).Name()))
	c.False(canReport(without),
		"agent_report alone is a mid-flight note, not the turn-end signal, so it must not open the section")
}

// A /clear must ask the LIVE project source, not replay the spawn-time
// snapshot: that is the whole point of re-reading CLAUDE.md for a running
// agent. The stale marker must not survive the refresh.
func TestResolveFreshContentUsesLiveProjectContext(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateHome(t)
	stale := "SPAWN_TIME_INSTRUCTIONS"
	opts := RuntimeOptions{
		Cwd:            t.TempDir(),
		NoSkills:       true,
		ProjectContext: &stale,
		RefreshProjectContext: func(context.Context) (string, []skills.SkillMeta, error) {
			return "EDITED_INSTRUCTIONS", nil, nil
		},
	}

	got, err := resolveFreshContent(context.Background(), opts)
	c.Require().NoError(err, "resolveFreshContent")
	c.StrContains(got.contextFiles, "EDITED_INSTRUCTIONS", "the live project tier must be used")
	c.NotStrContains(got.contextFiles, "SPAWN_TIME_INSTRUCTIONS", "the spawn-time snapshot must not survive a refresh")
	c.Require().NotNil(got.projectTier, "the refreshed project tier rides back for a later edit")
	c.StrContains(*got.projectTier, "EDITED_INSTRUCTIONS", "the tier handed back is the one the refresh read")
}

// A failed refresh is reported, never silently replaced with an empty tier: the
// caller keeps the previous prompt instead of dropping every instruction file.
func TestResolveFreshContentFailsWhenTheLiveReadFails(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateHome(t)
	opts := RuntimeOptions{
		Cwd:      t.TempDir(),
		NoSkills: true,
		RefreshProjectContext: func(context.Context) (string, []skills.SkillMeta, error) {
			return "", nil, errors.New("executor unreachable")
		},
	}
	_, err := resolveFreshContent(context.Background(), opts)
	c.Require().Error(err, "a failed live read must fail the refresh")
	c.StrContains(err.Error(), "executor unreachable", "the cause must survive: %v", err)
}

// A process that IS its own workspace reads its own cwd's project tier. Without
// this an in-process agent's CLAUDE.md was invisible, and a /clear could not
// fetch it either.
func TestResolveContentInProcessWorkspaceReadsItsCwd(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateHome(t)
	cwd := t.TempDir()
	c.Require().NoError(os.WriteFile(filepath.Join(cwd, "AGENTS.md"), []byte("LOCAL_WORKSPACE_MARKER"), 0o644), "write AGENTS.md")

	got, _, err := resolveContent(RuntimeOptions{Cwd: cwd, NoSkills: true, InProcessWorkspace: true})
	c.Require().NoError(err, "resolveContent")
	c.StrContains(got, "LOCAL_WORKSPACE_MARKER", "an in-process workspace must read its own project tier")
}

// End to end through BuildRuntime: a /clear re-reads the workspace's
// instruction files and the next turn runs on the version that exists NOW. This
// is the wiring guard for the whole feature — the spawn-time prompt must not be
// what a cleared agent keeps running on.
func TestBuildRuntimeClearRereadsCLAUDEFromItsWorkspace(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateHome(t)
	cwd := t.TempDir()
	mustWriteFile(t, filepath.Join(cwd, "CLAUDE.md"), "BEFORE_MARKER")

	rec := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn, sampleEndTurn)}
	opts := fakeRuntimeOptions(t, cwd)
	opts.NoContextFiles = false
	opts.InProcessWorkspace = true
	opts.FakeTurns = ""
	opts.ProviderSenders = map[string]llm.Sender{"anthropic": rec}

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.Require().NoError(err, "BuildRuntime")
	defer shutdown()

	// Before the clear the spawn-time prompt is the one in use.
	eng.HandlePrompt("first")
	eng.Wait()
	c.StrContains(rec.last(), "BEFORE_MARKER", "the spawn prompt must carry the file as it was at spawn")

	// Edit the instruction file, then clear: the next turn must see the edit.
	mustWriteFile(t, filepath.Join(cwd, "CLAUDE.md"), "AFTER_MARKER")
	eng.HandlePrompt("/clear")
	eng.Wait()
	eng.HandlePrompt("second")
	eng.Wait()

	last := rec.last()
	c.StrContains(last, "AFTER_MARKER", "the post-clear turn must run on the re-read instruction file")
	c.NotStrContains(last, "BEFORE_MARKER", "the spawn-time context must not survive the clear")
}

// The skill tool's inventory is rebuilt beside the prompt, so the model can
// never be told about a skill the tool cannot load (or lose one it was told
// about). An empty fresh inventory drops the tool entirely, matching the
// build-time rule that a skill tool over nothing is not offered — and a later
// clear with skills again must ADD IT BACK, because the permission gate is the
// spawn-time --no-skills/--tools decision, not whether the tool happens to be
// registered at that moment.
func TestRefreshSkillToolKeepsTheInventoryInStep(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir()
	onePath := filepath.Join(dir, "one", "SKILL.md")
	twoPath := filepath.Join(dir, "two", "SKILL.md")
	mustWriteFile(t, onePath, "---\nname: one\ndescription: one\n---\nONE_BODY")
	mustWriteFile(t, twoPath, "---\nname: two\ndescription: two\n---\nTWO_BODY")
	one := skills.SkillMeta{Name: "one", Description: "one", Path: onePath, Dir: filepath.Dir(onePath)}
	two := skills.SkillMeta{Name: "two", Description: "two", Path: twoPath, Dir: filepath.Dir(twoPath)}

	reg := tools.NewRegistry()
	tool, err := (tools.SkillBlueprint{}).Materialize(tools.ToolOpts{Skills: []skills.SkillMeta{one}})
	c.Require().NoError(err, "materialize the spawn-time skill tool")
	reg.Register(tool)

	refreshSkillTool(reg, tools.ToolOpts{}, RuntimeOptions{}, []skills.SkillMeta{two})
	out, err := reg.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"two"}`))
	c.Require().NoError(err, "the refreshed inventory must load the new skill")
	c.StrContains(out.Text, "TWO_BODY", "body of the new skill")
	_, err = reg.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"one"}`))
	c.Require().Error(err, "a skill dropped from the inventory must not still load")
	c.StrContains(err.Error(), "unknown skill", "the error must name the miss: %v", err)

	refreshSkillTool(reg, tools.ToolOpts{}, RuntimeOptions{}, nil)
	c.False(reg.Retains("skill"), "an empty fresh inventory must drop the skill tool")

	// The removal is not irrevocable: skills can come back, and a permitted
	// child must regain the tool.
	refreshSkillTool(reg, tools.ToolOpts{}, RuntimeOptions{}, []skills.SkillMeta{one})
	out, err = reg.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"one"}`))
	c.Require().NoError(err, "a permitted child regains the skill tool when skills return")
	c.StrContains(out.Text, "ONE_BODY", "body of the skill added back")

	// A spawn-time refusal stays a refusal: --no-skills and a --tools allowlist
	// that excludes skill are decisions a clear must not widen.
	refreshSkillTool(reg, tools.ToolOpts{}, RuntimeOptions{NoSkills: true}, []skills.SkillMeta{two})
	_, err = reg.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"two"}`))
	c.Require().Error(err, "--no-skills must survive a clear")
	refreshSkillTool(reg, tools.ToolOpts{}, RuntimeOptions{Tools: "read,bash"}, []skills.SkillMeta{two})
	_, err = reg.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"two"}`))
	c.Require().Error(err, "a --tools allowlist without skill must survive a clear")
}

// An in-process workspace that ALSO has a live project source (the daemon sets
// one only when there is an executor, so the two do not co-occur today) must
// prefer the live source: the whole point of the refresh is that the workspace
// machine answers, never a local stand-in for it.
func TestResolveFreshContentPrefersTheLiveSourceOverTheLocalWorkspace(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateHome(t)
	cwd := t.TempDir()
	mustWriteFile(t, filepath.Join(cwd, "CLAUDE.md"), "LOCAL_CWD_MARKER")
	opts := RuntimeOptions{
		Cwd:                cwd,
		NoSkills:           true,
		InProcessWorkspace: true,
		RefreshProjectContext: func(context.Context) (string, []skills.SkillMeta, error) {
			return "LIVE_EXECUTOR_MARKER", nil, nil
		},
	}

	got, err := resolveFreshContent(context.Background(), opts)
	c.Require().NoError(err, "resolveFreshContent")
	c.StrContains(got.contextFiles, "LIVE_EXECUTOR_MARKER", "the live project source must win")
	c.NotStrContains(got.contextFiles, "LOCAL_CWD_MARKER", "a local cwd read must not be used when a live source answered")
}

// With MCPSource set, MCPConfig is ignored, the source runs at start and at
// every rebuild (/clear, /compact and a conversation compaction), and warnings
// reach MCPWarn.
func TestBuildRuntimeMCPSourceReloadsOnEveryRebuild(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)
	var calls atomic.Int32
	var mu sync.Mutex
	var warnings []string
	source := func(context.Context, []string, Selection) ([]tools.MCPServer, []string) {
		calls.Add(1)
		return []tools.MCPServer{{
			Name:   "src",
			Digest: "d",
			Dial: func(context.Context) (mcp.Transport, error) {
				return nil, errors.New("offline")
			},
			Load: func(context.Context) ([]tools.MCPTool, bool) {
				return []tools.MCPTool{{
					Name:        "ping",
					Description: "src ping",
					InputSchema: json.RawMessage(`{"type":"object"}`),
				}}, true
			},
		}}, []string{"source warning"}
	}
	cwd := t.TempDir()
	opts := fakeRuntimeOptions(t, cwd)
	opts.FakeTurns = ""
	opts.MCPConfig = filepath.Join(cwd, "missing-mcp.json")
	opts.MCPSource = source
	opts.MCPWarn = func(ws []string) {
		mu.Lock()
		warnings = append(warnings, ws...)
		mu.Unlock()
	}
	opts.ProviderSenders = map[string]llm.Sender{"anthropic": scriptedSender(t, slashSummaryBody, slashSummaryBody)}
	opts.CommitCompaction = func(context.Context, conv.TxExec, string, string) error { return nil }

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.Require().NoError(err, "BuildRuntime must ignore MCPConfig when MCPSource is set")
	defer shutdown()
	c.Eq(int32(1), calls.Load(), "MCPSource calls at start")
	box, ok := eng.tools.(toolSetWithConvID).ToolSet.(*tools.Toolbox)
	c.Require().True(ok, "engine tools must wrap a Toolbox")
	c.True(box.Registry().Retains("mcp__src__ping"), "MCP tool from the source")

	seedFourRows(t, eng)
	eng.HandlePrompt("/compact")
	eng.Wait()
	c.Eq(int32(2), calls.Load(), "MCPSource calls after /compact")

	eng.HandlePrompt("/clear")
	eng.Wait()
	c.Eq(int32(3), calls.Load(), "MCPSource calls after /clear")

	seedFourRows(t, eng)
	_, err = eng.conv.Compact(context.Background(), "")
	c.Require().NoError(err, "conversation compaction")
	c.Eq(int32(4), calls.Load(), "MCPSource calls after a conversation compaction")

	fe.in = strings.NewReader(`{"type":"compact","id":"frame-id","operation_id":"op-1","message":"handover text","handover_bytes":13,"handover_source":"text"}` + "\n")
	c.Require().NoError(fe.Run(), "agent-written compaction frame")
	eng.Wait()
	c.Eq(int32(5), calls.Load(), "MCPSource calls after an agent-written compaction")

	mu.Lock()
	got := append([]string(nil), warnings...)
	mu.Unlock()
	c.True(len(got) > 0, "MCPWarn received no source warnings")
	c.Eq("source warning", got[0], "source warning passed to MCPWarn")
}

// With the MCPConfig path, a server too slow to connect at start is retried on
// the next prompt rebuild, so the warning about /clear and compaction is true.
func TestBuildRuntimeMCPConfigReloadsOnRebuild(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.Require().NoError(err, "reserve a port")
	addr := ln.Addr().String()
	c.NoError(ln.Close(), "close the reserved listener")
	mcpPath := filepath.Join(t.TempDir(), ".mcp.json")
	c.NoError(os.WriteFile(mcpPath, []byte(`{"mcpServers":{"srv":{"url":"http://`+addr+`/mcp"}}}`), 0o644), "write mcp config")

	server := mcp.NewServer(&mcp.Implementation{Name: "cfg"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: "cfg ping"},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
		})
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.FakeTurns = ""
	opts.MCPConfig = mcpPath
	opts.ProviderSenders = map[string]llm.Sender{"anthropic": scriptedSender(t, slashSummaryBody, slashSummaryBody)}

	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.Require().NoError(err, "BuildRuntime")
	defer shutdown()
	box, ok := eng.tools.(toolSetWithConvID).ToolSet.(*tools.Toolbox)
	c.Require().True(ok, "engine tools must wrap a Toolbox")
	reg := box.Registry()
	c.False(reg.Retains("mcp__srv__ping"), "an offline config server has no tool at start")

	srv := &http.Server{Handler: mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)}
	ln2, err := net.Listen("tcp", addr)
	c.Require().NoError(err, "listen on the reserved port")
	go func() { _ = srv.Serve(ln2) }()
	t.Cleanup(func() { _ = srv.Close() })

	time.Sleep(2100 * time.Millisecond)
	eng.HandlePrompt("/clear")
	eng.Wait()
	c.True(reg.Retains("mcp__srv__ping"), "a late config server appears on the next rebuild")
}

// testParentReporter is a ParentReporter with no behaviour: the runtime tests
// only need the binding to make agent_result materialize.
type testParentReporter struct{}

func (testParentReporter) Report(context.Context, string, string) error { return nil }
func (testParentReporter) SetResult(context.Context, string) error      { return nil }

// TestReportingSectionOnlyForParentedChild pins the Outcome gate: the
// Reporting-back section tells the child how its turn end wakes its parent,
// which is a lie for a top-level agent. The child must still have agent_result
// (the tool stays for top-level agents, as a verdict clients surface), so the
// section is gated on TopLevel, not on the tool's absence.
func TestReportingSectionOnlyForParentedChild(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)

	systemText := func(topLevel bool) string {
		sender := newCapturingSender(t, sampleEndTurn)
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.FakeTurns = ""
		opts.Parent = testParentReporter{}
		opts.TopLevel = topLevel
		opts.ProviderSenders = map[string]llm.Sender{"anthropic": sender}

		fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
		eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
		c.Require().NoError(err, "BuildRuntime")
		defer shutdown()

		eng.HandlePrompt("hi")
		eng.Wait()
		c.Require().Len(sender.captured, 1, "expected exactly one API request")

		var sb strings.Builder
		for _, block := range sender.captured[0].System {
			sb.WriteString(block.Text)
		}
		return sb.String()
	}

	c.StrContains(systemText(false), "## Reporting back", "a parented child must be told how its turn end reaches its parent")
	c.NotStrContains(systemText(true), "## Reporting back", "a top-level agent has no parent to report to")
}
