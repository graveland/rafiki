package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	"go.graveland.dev/rafiki/pkg/clientstate"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/modelquery"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// remoteProfileForTest seeds an isolated profile manifest naming a remote
// daemon, and points the process at it — for tests exercising buildSpawnRequest's
// --cwd-against-a-remote-profile check (mustProfile(cmd).URL != "").
func remoteProfileForTest(t *testing.T, url string) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"remote": {Name: "remote", URL: url},
	}}), "Save")
	c.NoError(profile.SavePointer("remote"), "SavePointer")
}

// newTestCreateCmd returns a cobra.Command with spawn flags registered, suitable
// for use in buildSpawnRequest unit tests.
func newTestCreateCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "create"}
	addSpawnFlags(cmd)
	return cmd
}

func TestBuildSpawnRequest_ExplicitCwd(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/explicit/path"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("/explicit/path", req.Cwd, "Cwd")
}

func TestBuildSpawnRequest_DefaultCwd(t *testing.T) {
	c := assert.NewCollecting(t)
	// When --cwd is omitted, buildSpawnRequest should use os.Getwd(). The
	// default kind is fundi, which defaults cwd unconditionally regardless of
	// where the profile's daemon lives — its filesystem access goes through
	// whichever executor gets bound, not the daemon's own process — so there
	// is no remote-profile branch to isolate from here (unlike the claude
	// case below).
	wantCwd, err := os.Getwd()
	if err != nil {
		t.Skip("os.Getwd() failed — skipping:", err)
	}

	cmd := newTestCreateCmd()
	// cwd left at its zero value ("") intentionally.

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq(wantCwd, req.Cwd, "Cwd")
}

// A claude child used to be a literal subprocess of rafikid (cmd.Dir =
// req.Cwd, pkg/child/runner.go), so defaulting its cwd from the CLIENT
// against a remote daemon would silently ship a path valid only here — this
// was true before daraja existed. It no longer is: once the daemon has an
// executor pool, --kind claude routes through whichever executor gets
// bound — by default the session executor `rafiki create` starts on the
// CLIENT's own machine, rooted at exactly this cwd — exactly like fundi
// below. So the client's own os.Getwd() must default for claude too, remote
// daemon or not, and buildSpawnRequest must NOT require an explicit --cwd
// the way it used to.
func TestBuildSpawnRequest_RemoteDefaultsCwdForClaude(t *testing.T) {
	c := assert.NewCollecting(t)
	remoteProfileForTest(t, "https://rafiki.example.dev")

	wantCwd, err := os.Getwd()
	if err != nil {
		t.Skip("os.Getwd() failed — skipping:", err)
	}

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("kind", protocol.KindClaude))
	// cwd left at its zero value ("") intentionally.

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error defaulting --cwd for a claude child against a remote daemon")
	c.Eq(wantCwd, req.Cwd, "Cwd")

	// An explicit --cwd still wins.
	c.Require().NoError(cmd.Flags().Set("cwd", "/remote/project"))
	req, err = buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error with explicit --cwd")
	c.Eq("/remote/project", req.Cwd, "Cwd")
}

// A fundi child never forks a daemon-local process: its filesystem access, if
// any, goes through whichever executor gets bound — by default the session
// executor `rafiki create` starts on the CLIENT's own machine, rooted at
// exactly this cwd. So the client's own os.Getwd() is always a valid default,
// remote daemon or not — the same reasoning the claude case above now shares.
func TestBuildSpawnRequest_RemoteDefaultsCwdForFundi(t *testing.T) {
	c := assert.NewCollecting(t)
	remoteProfileForTest(t, "https://rafiki.example.dev")

	wantCwd, err := os.Getwd()
	if err != nil {
		t.Skip("os.Getwd() failed — skipping:", err)
	}

	cmd := newTestCreateCmd()
	// kind left at its default (fundi); cwd left at its zero value ("").

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error defaulting --cwd for a fundi child against a remote daemon")
	c.Eq(wantCwd, req.Cwd, "Cwd")
}

func TestBuildSpawnRequest_RelativeCwdRejected(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.NoError(cmd.Flags().Set("cwd", "relative/path"))

	_, err := buildSpawnRequest(cmd, nil)
	c.Error(err, "expected error for relative --cwd, got nil")
}

// TestBuildSpawnRequest_SkillsDirAndMCPConfig covers task A6: --skills-dir
// (repeatable) and --mcp-config, previously reachable only via --extra-arg,
// now flow straight into their own SpawnRequest fields.
func TestBuildSpawnRequest_SkillsDirAndMCPConfig(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("skills-dir", "/a/skills"))
	c.Require().NoError(cmd.Flags().Set("skills-dir", "/b/skills"))
	c.Require().NoError(cmd.Flags().Set("mcp-config", "/cfg/.mcp.json"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.EqDiff([]string{"/a/skills", "/b/skills"}, req.SkillsDirs, "SkillsDirs")
	c.Eq("/cfg/.mcp.json", req.MCPConfig, "MCPConfig")
}

// TestBuildSpawnRequest_SkillsDirAndMCPConfigOmittedByDefault confirms the
// new fields stay unset (so buildAgentArgv emits neither flag) when the
// caller never touches them — matching every other optional spawn flag.
func TestBuildSpawnRequest_SkillsDirAndMCPConfigOmittedByDefault(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Empty(req.SkillsDirs, "SkillsDirs")
	c.Eq("", req.MCPConfig, "MCPConfig")
}

// TestCreateSkipDerivedIndexReachesTheRequest pins --skip-derived-index onto the
// built request and the Connect wire message: true when the flag is passed,
// false (the derive-as-today zero value) when it is not.
func TestCreateSkipDerivedIndexReachesTheRequest(t *testing.T) {
	c := assert.NewCollecting(t)

	on := newTestCreateCmd()
	isolateProfiles(t)
	resetProfileCache()
	c.Require().NoError(on.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(on.Flags().Set("skip-derived-index", "true"))
	req, err := buildSpawnRequest(on, nil)
	c.Require().NoError(err, "buildSpawnRequest")
	c.True(req.SkipDerivedIndex, "req.SkipDerivedIndex with the flag")
	c.True(connectSpawnRequest(req).GetSkipDerivedIndex(), "wire SkipDerivedIndex with the flag")

	off := newTestCreateCmd()
	isolateProfiles(t)
	resetProfileCache()
	c.Require().NoError(off.Flags().Set("cwd", "/tmp"))
	req, err = buildSpawnRequest(off, nil)
	c.Require().NoError(err, "buildSpawnRequest")
	c.False(req.SkipDerivedIndex, "req.SkipDerivedIndex without the flag")
	c.False(connectSpawnRequest(req).GetSkipDerivedIndex(), "wire SkipDerivedIndex without the flag")
}

// TestCreateWorkspaceToolsFlagMapped pins --workspace-tools onto the built
// request and the Connect wire message, VERBATIM. "native" must not be folded
// into "": on the wire "" means "unset, let a preset decide", so folding it
// would let a preset's rafiki silently outrank the value the caller declared.
func TestCreateWorkspaceToolsFlagMapped(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, tc := range []struct {
		flag, wantReq, wantWire string
	}{
		{"rafiki", protocol.WorkspaceToolsRafiki, protocol.WorkspaceToolsRafiki},
		{protocol.WorkspaceToolsNative, protocol.WorkspaceToolsNative, protocol.WorkspaceToolsNative},
	} {
		isolateProfiles(t)
		resetProfileCache()
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
		c.Require().NoError(cmd.Flags().Set("kind", protocol.KindClaude))
		c.Require().NoError(cmd.Flags().Set("workspace-tools", tc.flag), "--workspace-tools %s", tc.flag)

		req, err := buildSpawnRequest(cmd, nil)
		c.Require().NoError(err, "--workspace-tools %s", tc.flag)
		c.Eq(tc.wantReq, req.WorkspaceTools, "req.WorkspaceTools with --workspace-tools %s", tc.flag)
		c.Eq(tc.wantWire, connectSpawnRequest(req).GetWorkspaceTools(), "wire WorkspaceTools with --workspace-tools %s", tc.flag)
	}

	// No flag: nothing is declared, so the request and the wire stay empty and
	// a preset's own workspace_tools can still apply.
	isolateProfiles(t)
	resetProfileCache()
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("kind", protocol.KindClaude))
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err)
	c.Eq("", req.WorkspaceTools, "req.WorkspaceTools without the flag")
	c.Eq("", connectSpawnRequest(req).GetWorkspaceTools(), "wire WorkspaceTools without the flag")

	// A value outside the vocabulary fails before any dial, naming both values
	// rather than letting the daemon refuse a request the client built.
	isolateProfiles(t)
	resetProfileCache()
	cmd = newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("workspace-tools", "none"))
	_, err = buildSpawnRequest(cmd, nil)
	c.Require().Error(err, "--workspace-tools none = nil error")
	c.StrContains(err.Error(), `"native"`, "the refusal names the accepted values: %v", err)
	c.StrContains(err.Error(), `"rafiki"`, "the refusal names the accepted values: %v", err)
}

// TestCreateWorkspaceToolsRefusedForFundi pins the client-side refusal for
// every non-claude kind, in the daemon's own words, and pins WHY the check
// lives on the final kind: a preset supplies a kind buildSpawnRequest cannot
// know, and it outranks the profile and remembered kinds it resolved alone.
func TestCreateWorkspaceToolsRefusedForFundi(t *testing.T) {
	c := assert.NewCollecting(t)
	const want = "workspace_tools applies to claude children; fundi always uses rafiki's workspace tools"

	// Only a claude child has built-in file and shell tools to replace. Both
	// values are refused for the other kinds: an inert flag reads as "it
	// worked", and native is just as inapplicable as rafiki.
	for _, kind := range []string{protocol.KindFundi, protocol.KindScript} {
		for _, mode := range []string{protocol.WorkspaceToolsNative, protocol.WorkspaceToolsRafiki} {
			err := workspaceToolsRefusal(kind, mode)
			c.Require().Error(err, "workspaceToolsRefusal(%q, %q), want a refusal", kind, mode)
			c.Eq(want, err.Error(), "refusal text for kind %q mode %q", kind, mode)
		}
	}
	for _, mode := range []string{"", protocol.WorkspaceToolsNative, protocol.WorkspaceToolsRafiki} {
		c.NoError(workspaceToolsRefusal(protocol.KindClaude, mode), "workspaceToolsRefusal(claude, %q)", mode)
	}
	// Nothing declared: nothing to refuse, whatever the kind.
	c.NoError(workspaceToolsRefusal(protocol.KindFundi, ""), "an absent --workspace-tools must pass")

	// The resolved-kind case. buildSpawnRequest resolves fundi here (no --kind),
	// and it must NOT refuse: the preset below supplies claude, and a preset's
	// kind is part of the resolution chain. The refusal is judged after the
	// preset has spoken, which is where runCreate calls it.
	isolateProfiles(t)
	resetProfileCache()
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("workspace-tools", protocol.WorkspaceToolsRafiki))
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "buildSpawnRequest must not judge the pre-preset kind")
	c.Require().NoError(applyCreatePreset(&req, "claude-seat", presets.Record{Name: "claude-seat", Kind: presets.KindClaude}, "", false, ""),
		"applyCreatePreset")
	c.NoError(workspaceToolsRefusal(req.Kind, req.WorkspaceTools),
		"a claude preset may carry a declared mode")

	// The same flag against a preset whose kind is fundi is refused: that kind
	// is what the spawn would actually be.
	isolateProfiles(t)
	resetProfileCache()
	cmd = newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("workspace-tools", protocol.WorkspaceToolsRafiki))
	req, err = buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "buildSpawnRequest")
	c.Require().NoError(applyCreatePreset(&req, "fundi-seat", presets.Record{Name: "fundi-seat", Kind: presets.KindFundi}, "", false, ""),
		"applyCreatePreset")
	err = workspaceToolsRefusal(req.Kind, req.WorkspaceTools)
	c.Require().Error(err, "a preset that resolves the kind to fundi must be refused too")
	c.Eq(want, err.Error(), "refusal text after the preset resolved the kind")
}

func TestBuildSpawnRequest_NameFromArgs(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))

	req, err := buildSpawnRequest(cmd, []string{"my-session"})
	c.Require().NoError(err, "unexpected error")
	c.Eq("my-session", req.Name, "Name")
}

// ─── Mutual-exclusivity tests ─────────────────────────────────────────────────

// executeWithFlags runs cmd with the given flag args and returns any error.
// The RunE function is replaced with a no-op so the test only exercises Cobra's
// flag validation (mutual-exclusivity checks) without executing real business
// logic.
func executeWithFlags(cmd *cobra.Command, flagArgs ...string) error {
	// Replace RunE so we don't need a real daemon.
	cmd.RunE = func(_ *cobra.Command, _ []string) error { return nil }
	cmd.SetArgs(flagArgs)
	return cmd.Execute()
}

func TestCreateCmd_KillAndKeepAreMutuallyExclusive(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newCreateCmd()
	err := executeWithFlags(cmd, "--kill-on-exit", "--keep-on-exit")
	c.Require().Error(err, "expected error when both --kill-on-exit and --keep-on-exit are set, got nil")
	// Cobra's message contains "if any flags in the group" when mutual exclusion fires.
	c.False(!strings.Contains(err.Error(), "kill-on-exit") || !strings.Contains(err.Error(), "keep-on-exit"), "expected flag names in error, got: %v", err)
}

func TestCreateCmd_KillOnExitAlone_OK(t *testing.T) {
	cmd := newCreateCmd()
	assert.NewCollecting(t).NoError(executeWithFlags(cmd, "--kill-on-exit"), "unexpected error with only --kill-on-exit")
}

func TestCreateCmd_KeepOnExitAlone_OK(t *testing.T) {
	cmd := newCreateCmd()
	assert.NewCollecting(t).NoError(executeWithFlags(cmd, "--keep-on-exit"), "unexpected error with only --keep-on-exit")
}

// ─── Label flag tests ─────────────────────────────────────────────────────────

func TestBuildSpawnRequest_LabelFlag(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	// Register the --label flag (added by addSpawnFlags).
	c.Require().NoError(cmd.Flags().Set("label", "env=prod"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("prod", req.Labels["env"], "Labels[env]")
}

// ─── --model completion respects the resolved profile's kind ──────────────────
//
// Pins Fix 6: since Task 10 changed --kind's default from "fundi" to "",
// the --model completion function used to pass an unset --kind flag's raw
// value ("") straight to completeModel, which internally maps "" to "fundi"
// -- so a profile with kind = "claude" got fundi-only (OpenRouter) model
// completions when --kind was never typed on the line. The completion
// function must resolve the same way buildSpawnRequest does: via
// resolveKind(flagKind, profileKind).

// stubModelsControl records the Kind a ListModels call asked for.
type stubModelsControl struct {
	rafikiv1connect.UnimplementedControlHandler
	gotKind string
}

func (s *stubModelsControl) ListModels(
	_ context.Context,
	req *connect.Request[rafikiv1.ListModelsRequest],
) (*connect.Response[rafikiv1.ListModelsResponse], error) {
	s.gotKind = req.Msg.GetKind()
	return connect.NewResponse(&rafikiv1.ListModelsResponse{}), nil
}

func TestModelCompletionUsesTheResolvedProfilesKind(t *testing.T) {
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	t.Setenv("XDG_CACHE_HOME", filepath.Join(t.TempDir(), "cache"))

	dir, err := os.MkdirTemp("", "h")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")

	stub := &stubModelsControl{}
	routePath, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, routePath, handler)

	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"claudework": {Name: "claudework", Socket: sock, Kind: protocol.KindClaude},
	}}), "Save")
	c.NoError(profile.SavePointer("claudework"), "SavePointer")

	cmd := newTestCreateCmd()
	// --kind deliberately left unset, matching the bug report exactly.
	fn, ok := cmd.GetFlagCompletionFunc("model")
	c.True(ok, "no completion function registered for --model")
	fn(cmd, nil, "")

	c.Eq(protocol.KindClaude, stub.gotKind, "ListModels asked for kind")
}

// localProfileForTest seeds an isolated profile manifest naming a local
// socket, with the given spawn defaults, and points the process at it.
// RAFIKI_DEFAULT_MODEL/PRESET/LABELS are retired client-side (profile.CheckRetiredEnv
// errors on them via mustProfile), so any test that used to exercise a
// default via those variables seeds a profile field instead.
func localProfileForTest(t *testing.T, p profile.Profile) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	p.Name = "test"
	p.Socket = "/tmp/rafiki-test.sock"
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{"test": p}}), "Save")
	c.NoError(profile.SavePointer("test"), "SavePointer")
}

// TestBuildSpawnRequest_ModelNotDefaultedFromProfile confirms Step 4.3: the
// profile's model is no longer applied inside buildSpawnRequest at all —
// req.Model carries only the --model flag. The full chain (preset > profile >
// remembered) is finished off in runCreate via resolveModel, pinned by
// TestModelPrecedence.
func TestBuildSpawnRequest_ModelNotDefaultedFromProfile(t *testing.T) {
	c := assert.NewCollecting(t)
	localProfileForTest(t, profile.Profile{Model: "prof-model"})
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("", req.Model, "Model")
}

func TestBuildSpawnRequest_ProfileDefaultLabels(t *testing.T) {
	c := assert.NewCollecting(t)
	localProfileForTest(t, profile.Profile{Labels: map[string]string{"context": "work", "env": "prod"}})
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.False(req.Labels["context"] != "work" || req.Labels["env"] != "prod", "Labels from the profile's default labels: %v", req.Labels)
}

func TestBuildSpawnRequest_FlagLabelWinsOverProfile(t *testing.T) {
	c := assert.NewCollecting(t)
	// Explicit --label should override the profile's labels on the same key.
	localProfileForTest(t, profile.Profile{Labels: map[string]string{"env": "staging"}})
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("label", "env=prod"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("prod", req.Labels["env"], "Labels[env]")
}

func TestBuildSpawnRequest_InvalidLabelKey(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.NoError(cmd.Flags().Set("label", "bad key=val"))
	_, err := buildSpawnRequest(cmd, nil)
	c.Error(err, "expected error for invalid label key")
}

func TestBuildSpawnRequest_KindClaude(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("kind", protocol.KindClaude))
	c.Require().NoError(cmd.Flags().Set("config-dir", "/x"))
	c.Require().NoError(cmd.Flags().Set("append-system-prompt", "be terse"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq(protocol.KindClaude, req.Kind, "Kind")
	c.Eq("/x", req.ConfigDir, "ConfigDir")
	c.Eq("be terse", req.AppendSystemPrompt, "AppendSystemPrompt")
}

func TestBuildSpawnRequest_KindDefaultsAgent(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	// The default is the native runtime, not a foreign subprocess: it is the kind
	// with in-band abort and per-turn cost accounting, and the only one whose
	// model ids this repo can resolve. --model completion keys off the same
	// default (kind scoping lives daemon-side; see cmd/rafikid's sourcesForKind).
	c.Eq(protocol.KindFundi, req.Kind, "Kind")
	c.Eq("", req.ConfigDir, "ConfigDir")
}

func TestBuildSpawnRequest_ReservedLabelKey(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.NoError(cmd.Flags().Set("label", "rafiki/model=evil"))
	_, err := buildSpawnRequest(cmd, nil)
	c.Error(err, "expected error for rafiki/ prefix")
}

func TestBuildSpawnRequest_ParentFlag(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.NoError(cmd.Flags().Set("parent", "c_abc123"))
	req, err := buildSpawnRequest(cmd, nil)
	c.NoError(err, "unexpected error")
	c.Eq("c_abc123", req.ParentChildID, "ParentChildID")
}

func TestBuildSpawnRequest_ParentFlagOmitted(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("", req.ParentChildID, "ParentChildID")
}

// The flag is the only way a human can target an executor: the sole other
// writer of SpawnRequest.ExecutorSelector in this repo is the in-process
// agent_spawn tool.
func TestBuildSpawnRequest_ExecutorSelectorFlag(t *testing.T) {
	t.Setenv(paths.ExecutorSelector, "")
	c := assert.NewCollecting(t)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("executor-selector", "owner=brent,env=home"))
	c.Require().NoError(cmd.Flags().Set("cwd", "/w"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("owner=brent,env=home", req.ExecutorSelector, "ExecutorSelector")
}

// The environment default must apply when the flag is NOT passed. This is the
// half that --executor-socket got wrong: gating the read on Flags().Changed()
// makes a computed flag default unreachable, because Changed() reports whether
// the user typed the flag, not whether the value is non-zero.
//
// t.Setenv MUST precede newTestCreateCmd: addSpawnFlags evaluates
// paths.Get(...) when it REGISTERS the flag, not when the flag is read.
func TestBuildSpawnRequest_ExecutorSelectorFromEnv(t *testing.T) {
	t.Setenv(paths.ExecutorSelector, "owner=brent")
	c := assert.NewCollecting(t)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/w"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("owner=brent", req.ExecutorSelector, "ExecutorSelector")
}

// An explicit flag beats the environment.
func TestBuildSpawnRequest_ExecutorSelectorFlagBeatsEnv(t *testing.T) {
	t.Setenv(paths.ExecutorSelector, "owner=brent")
	c := assert.NewCollecting(t)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("executor-selector", "env=ci"))
	c.Require().NoError(cmd.Flags().Set("cwd", "/w"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("env=ci", req.ExecutorSelector, "ExecutorSelector")
}

// --no-local-executor is a session posture, not a spawn field. It must not
// appear on the wire: the daemon has no opinion about whether the client
// offered its own machine.
func TestNoLocalExecutorIsNotASpawnField(t *testing.T) {
	t.Setenv(paths.ExecutorSelector, "")
	c := assert.NewCollecting(t)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("no-local-executor", "true"))
	c.Require().NoError(cmd.Flags().Set("cwd", "/w"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "unexpected error")
	c.Eq("", req.ExecutorSelector, "ExecutorSelector")
}

func TestMaxCostConvertsThroughConfiguredCurrency(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	clientstate.UpdateScoped(clientstate.Scope{}, func(s *clientstate.State) {
		s.Currency = &clientstate.Currency{Code: "CAD", Rate: 1.38}
	})

	cmd := newTestCreateCmd()
	c.NoError(cmd.Flags().Set("cwd", t.TempDir()))
	c.NoError(cmd.Flags().Set("max-cost", "13.80"))

	req, err := buildSpawnRequest(cmd, nil)
	c.NoError(err)
	c.NotNil(req.MaxCost, "MaxCost is nil, want a converted USD value")
	if diff := *req.MaxCost - 10.0; diff > 1e-9 || diff < -1e-9 {
		t.Errorf("MaxCost = %v, want ~10.0 (13.80 CAD at 1.38 CAD/USD)", *req.MaxCost)
	}
}

func TestMaxCostWithNoCurrencyIsUnconverted(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", t.TempDir()))
	c.Require().NoError(cmd.Flags().Set("max-cost", "10"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err)
	c.False(req.MaxCost == nil || *req.MaxCost != 10, "MaxCost = %v, want 10 (no currency configured)", req.MaxCost)
}

func TestResolveExecutor(t *testing.T) {
	cases := []struct {
		name                       string
		flagExecutor, flagSelector string
		remembered                 string
		rememberedEligible         bool
		wantRef, wantSelector      string
	}{
		{name: "flag wins", flagExecutor: "greyshift", flagSelector: "env=home", remembered: "silvershift", rememberedEligible: true, wantRef: "greyshift"},
		{name: "selector wins over remembered", flagSelector: "env=home", remembered: "silvershift", rememberedEligible: true, wantSelector: "env=home"},
		{name: "remembered wins when eligible", remembered: "greyshift", rememberedEligible: true, wantRef: "greyshift"},
		{name: "remembered ignored when not eligible", remembered: "greyshift", rememberedEligible: false, wantRef: "", wantSelector: ""},
		{name: "nothing given", wantRef: "", wantSelector: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotRef, gotSel := resolveExecutor(tc.flagExecutor, tc.flagSelector, tc.remembered, tc.rememberedEligible)
			assert.NewAborting(t).False(gotRef != tc.wantRef || gotSel != tc.wantSelector, "got ref=%q selector=%q, want ref=%q selector=%q", gotRef, gotSel, tc.wantRef, tc.wantSelector)
		})
	}
}

func TestCreateTextFields(t *testing.T) {
	c := assert.NewCollecting(t)
	// The Connect SpawnResponse carries the child id only (the framed payload's
	// session/model fields were dropped on the wire); the text view renders
	// exactly what the record carries.
	var buf bytes.Buffer
	c.Require().NoError(renderCreateSummary(&buf, &rafikiv1.SpawnResponse{ChildId: "c_123"}, outputTable), "renderCreateSummary")
	c.Eq("childId: c_123\n", buf.String(), "text output")

	// A field the record does not carry is skipped, not printed as a dash.
	var empty bytes.Buffer
	c.Require().NoError(renderCreateSummary(&empty, &rafikiv1.SpawnResponse{}, outputTable), "renderCreateSummary empty")
	c.Eq("", empty.String(), "empty-field output")
}

// The detached create JSON is the Spawn response's canonical protojson —
// pretty and JSONL are the same bytes modulo whitespace (protoout's contract).
func TestCreateJSONShape(t *testing.T) {
	c := assert.NewCollecting(t)
	resp := &rafikiv1.SpawnResponse{ChildId: "c_123"}

	var buf bytes.Buffer
	c.Require().NoError(renderCreateSummary(&buf, resp, outputJSON), "renderCreateSummary")
	c.Eq("{\n  \"childId\": \"c_123\"\n}\n", buf.String(), "json output")

	var line bytes.Buffer
	c.Require().NoError(renderCreateSummary(&line, resp, outputJSONL), "renderCreateSummary")
	c.Eq(`{"childId":"c_123"}`+"\n", line.String(), "jsonl output")
}

// TestConnectSpawnRequestCarriesEveryField pins the protocol→wire conversion:
// every field buildSpawnRequest assembles rides onto rafikiv1.SpawnRequest —
// including the operator-only 15–29 (a child credential is refused daemon-side,
// never client-side) — and the budgets stay pointers so unset and zero keep
// their opposite meanings.
func TestConnectSpawnRequestCarriesEveryField(t *testing.T) {
	depth, cost, kids := 0, 0.0, 0 // explicit zeros must stay SET on the wire
	in := protocol.SpawnRequest{
		Name:               "worker",
		Cwd:                "/tmp/w",
		Kind:               protocol.KindFundi,
		ConfigDir:          "/cfg",
		AppendSystemPrompt: "be brief",
		Model:              "anthropic/claude-sonnet-4-5",
		Thinking:           "low",
		NoSession:          true,
		ResumeSession:      "s.jsonl",
		ForkSession:        "f.jsonl",
		NoExtensions:       true,
		Extensions:         []string{"x"},
		Verbose:            true,
		ExtraArgs:          []string{"--fast"},
		SkillsDirs:         []string{"/skills"},
		MCPConfig:          "/mcp.json",
		Labels:             map[string]string{"env": "home"},
		ParentChildID:      "c_parent",
		Env:                map[string]string{"K": "V"},
		RecordRequests:     true,
		PassthroughAuth:    "on",
		SkipDerivedIndex:   true,
		ExecutorSelector:   "env=home",
		ExecutorRef:        "greyshift",
		Executors:          []string{"greyshift", "x_1"},
		Preset:             "impl",
		Script:             &protocol.ScriptSpec{Repo: "local", Script: "driver", Args: []string{"--fast"}},
		Prefill:            []protocol.PrefillRead{{Path: "/a.md", Start: 1, End: 9}},
		MaxDepth:           &depth,
		MaxCost:            &cost,
		MaxChildren:        &kids,
	}
	out := connectSpawnRequest(in)

	assert.NewAborting(t).False(out.GetCwd() != in.Cwd || out.GetName() != in.Name || out.GetKind() != in.Kind ||
		out.GetModel() != in.Model || out.GetPreset() != in.Preset ||
		out.GetConfigDir() != in.ConfigDir || out.GetAppendSystemPrompt() != in.AppendSystemPrompt ||
		out.GetThinking() != in.Thinking || out.GetNoSession() != in.NoSession ||
		out.GetResumeSession() != in.ResumeSession || out.GetForkSession() != in.ForkSession ||
		out.GetNoExtensions() != in.NoExtensions || !slices.Equal(out.GetExtensions(), in.Extensions) ||
		out.GetVerbose() != in.Verbose || !slices.Equal(out.GetExtraArgs(), in.ExtraArgs) ||
		!slices.Equal(out.GetSkillsDirs(), in.SkillsDirs) || out.GetMcpConfig() != in.MCPConfig ||
		out.GetParentChildId() != in.ParentChildID || out.GetRecordRequests() != in.RecordRequests ||
		out.GetPassthroughAuth() != in.PassthroughAuth || out.GetExecutorSelector() != in.ExecutorSelector ||
		out.GetExecutorRef() != in.ExecutorRef || out.GetSkipDerivedIndex() != in.SkipDerivedIndex, "a scalar field was lost on the wire: %+v", out)
	assert.NewAborting(t).EqDeep([]string{"greyshift", "x_1"}, out.GetExecutors(), "executors lost on the wire")
	if out.GetLabels()["env"] != "home" || out.GetEnv()["K"] != "V" {
		t.Fatalf("a map field was lost: labels=%v env=%v", out.GetLabels(), out.GetEnv())
	}
	if out.Script == nil || out.Script.GetRepo() != "local" || out.Script.GetScript() != "driver" ||
		!slices.Equal(out.Script.GetArgs(), []string{"--fast"}) {
		t.Fatalf("script spec lost: %v", out.Script)
	}
	if len(out.Prefill) != 1 || out.Prefill[0].GetPath() != "/a.md" ||
		out.Prefill[0].GetStart() != 1 || out.Prefill[0].GetEnd() != 9 {
		t.Fatalf("prefill lost: %v", out.Prefill)
	}

	// Explicit zeros stay SET — zero means "may not spawn" / "spend nothing",
	// and only the pointer preserves that on the wire.
	if out.MaxDepth == nil || *out.MaxDepth != 0 {
		t.Fatalf("zero max_depth must stay set, got %v", out.MaxDepth)
	}
	if out.MaxCost == nil || *out.MaxCost != 0 {
		t.Fatalf("zero max_cost must stay set, got %v", out.MaxCost)
	}
	if out.MaxChildren == nil || *out.MaxChildren != 0 {
		t.Fatalf("zero max_children must stay set, got %v", out.MaxChildren)
	}

	// Unset budgets stay unset: nil, not zero (unset means default/unlimited).
	empty := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp"})
	if empty.MaxDepth != nil || empty.MaxCost != nil || empty.MaxChildren != nil {
		t.Fatalf("unset budgets must stay nil, got %v/%v/%v", empty.MaxDepth, empty.MaxCost, empty.MaxChildren)
	}
}

// TestCreatePresetDropsAmbientModel pins the preset branch of create's request shaping:
// the request carries the preset name and the preset's kind, its model is
// ONLY the --model flag value (empty when the flag is unset, even though a
// profile model exists), and an explicit --kind that contradicts the preset
// fails.
func TestCreatePresetDropsAmbientModel(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := presets.Record{Name: "reviewer", Kind: presets.KindClaude, Model: "claude-x"}

	// No --model flag: Model stays empty even with a profile model in play.
	req2 := &protocol.SpawnRequest{}
	c.Require().NoError(applyCreatePreset(req2, "reviewer", rec, "", false, ""), "applyCreatePreset")
	c.Eq("reviewer", req2.Preset, "Preset")
	c.Eq(presets.KindClaude, req2.Kind, "Kind")
	c.Eq("", req2.Model, "Model")

	// An explicit --model flag is kept.
	req3 := &protocol.SpawnRequest{}
	c.Require().NoError(applyCreatePreset(req3, "reviewer", rec, "", false, "flag-model"), "applyCreatePreset")
	c.Eq("flag-model", req3.Model, "Model")

	// A matching explicit --kind is fine.
	req4 := &protocol.SpawnRequest{}
	c.NoError(applyCreatePreset(req4, "reviewer", rec, presets.KindClaude, true, ""), "applyCreatePreset with a matching --kind")

	// A conflicting --kind fails.
	err := applyCreatePreset(&protocol.SpawnRequest{}, "reviewer", rec, "fundi", true, "")
	c.Require().Error(err, "applyCreatePreset with a conflicting --kind = nil error, want a failure")
	c.StrContains(err.Error(), `--kind "fundi" conflicts with preset "reviewer" (kind "claude")`, "error = %v, want the conflict named", err)
}

// ─── resolvePresetName ───────────────────────────────────────────────────────
//
// The preset NAME is resolved client-side (the --preset flag, else the
// resolved profile's `preset` field); the preset's CONTENT now resolves in
// the daemon. These tests pin only that name resolution — no presets.json
// fixtures, which stopped existing with the client-side loader.

// TestProfilePresetName_AppliedWhenFlagUnset checks that the resolved
// profile's `preset` field is read (via resolvePresetName) when --preset is
// not passed.
func TestProfilePresetName_AppliedWhenFlagUnset(t *testing.T) {
	c := assert.NewCollecting(t)
	localProfileForTest(t, profile.Profile{Preset: "mypreset"})

	cmd := newCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	// The same resolution runCreate does, not a copy of it.
	c.Eq("mypreset", resolvePresetName(cmd), "presetName")
}

// TestProfilePresetName_FlagWinsOverProfile checks that an explicit --preset
// wins over the profile's `preset` field.
func TestProfilePresetName_FlagWinsOverProfile(t *testing.T) {
	c := assert.NewCollecting(t)
	localProfileForTest(t, profile.Profile{Preset: "profpreset"})

	cmd := newCreateCmd()
	c.Require().NoError(cmd.Flags().Set("preset", "flagpreset"))
	c.Eq("flagpreset", resolvePresetName(cmd), "presetName")
}

// TestResolveModelChainWithoutPreset pins the 3-argument model chain: the
// named preset no longer takes part client-side — it resolves in the daemon
// — so the chain is flag > profile > remembered.
func TestResolveModelChainWithoutPreset(t *testing.T) {
	cases := []struct {
		name       string
		flagModel  string
		profModel  string
		remembered string
		want       string
	}{
		{"flag wins over everything", "flag-m", "prof-m", "remembered-m", "flag-m"},
		{"profile default beats the remembered model", "", "prof-m", "remembered-m", "prof-m"},
		{"remembered is the last resort", "", "", "remembered-m", "remembered-m"},
		{"nothing set leaves it to the daemon", "", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveModel(tc.flagModel, tc.profModel, tc.remembered)
			assert.NewAborting(t).Eq(tc.want, got, "resolveModel(%q,%q,%q) = %q, want", tc.flagModel, tc.profModel, tc.remembered, got)
		})
	}
}

// ─── secrets: flag > preset > profile > remembered > absent ──────────────────

// TestResolveSecretsChain pins the secret-set precedence. The preset is the
// case the chain exists for: a remembered `all` must not outrank a preset that
// sets `[]`, and a preset's set is sent as an ABSENT field because the daemon
// applies it (applyPreset fills the field only when the request is absent).
func TestResolveSecretsChain(t *testing.T) {
	c := assert.NewAborting(t)
	flag := []string{"github", "aws-*"}
	presetNone := []string{}
	presetSome := []string{"prod.db"}
	profile := []string{"npm"}
	remembered := []string{"all"}

	got := resolveSecrets(&flag, &presetSome, profile, remembered, true)
	c.Require().NotNil(got, "--secrets must win")
	c.EqDeep(flag, *got, "--secrets must win over the preset, the profile and the memory")

	got = resolveSecrets(nil, &presetSome, profile, remembered, true)
	c.Nil(got, "a preset that sets the field must leave the request field ABSENT so the daemon applies it")

	got = resolveSecrets(nil, &presetNone, profile, remembered, true)
	c.Nil(got, "a preset that sets NONE must also leave the field absent, not send a remembered all")

	got = resolveSecrets(nil, nil, profile, remembered, true)
	c.Require().NotNil(got, "the profile's key must be sent")
	c.EqDeep(profile, *got, "the profile's key beats the remembered set")

	got = resolveSecrets(nil, nil, nil, remembered, true)
	c.Require().NotNil(got, "a remembered set must be replayed")
	c.EqDeep(remembered, *got, "the remembered set is the last resort")

	c.Nil(resolveSecrets(nil, nil, nil, nil, false), "nothing declared and nothing remembered leaves the field absent")

	// An explicit empty set travels as a NON-NIL empty slice, which is what
	// makes it different from an absent field on the wire.
	none := []string{}
	got = resolveSecrets(&none, nil, profile, remembered, true)
	c.Require().NotNil(got, "an explicit none must be sent, not dropped")
	c.Empty(*got, "an explicit none is the empty set")
}

func TestParseSecretsFlag(t *testing.T) {
	c := assert.NewCollecting(t)

	cmd := newTestCreateCmd()
	got, err := parseSecretsFlag(cmd)
	c.Require().NoError(err, "absent --secrets")
	c.Nil(got, "an absent --secrets must leave the field absent")

	for _, tc := range []struct {
		value string
		want  []string
	}{
		{"all", []string{"all"}},
		{"github,aws-*", []string{"github", "aws-*"}},
		{" github , aws-* ", []string{"github", "aws-*"}},
		{"none", []string{}},
	} {
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("secrets", tc.value), "--secrets %s", tc.value)
		got, err := parseSecretsFlag(cmd)
		c.Require().NoError(err, "--secrets %s", tc.value)
		c.Require().NotNil(got, "--secrets %s must be sent", tc.value)
		c.EqDeep(tc.want, *got, "--secrets %s", tc.value)
	}

	for _, bad := range []string{"", "none,all", "a**b", "github,,npm", "GitHub"} {
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("secrets", bad), "--secrets %q", bad)
		_, err := parseSecretsFlag(cmd)
		c.Error(err, "--secrets %q = nil error", bad)
		c.StrContains(err.Error(), "--secrets", "error = %v, want the flag named", err)
	}
}

// TestCreateSecretsAreRecordedForReplay pins the memory: what a successful
// create SENT is recorded, an explicit none included, and an absent field is
// not recorded at all (a preset supplied it, and that is not a choice to
// replay).
func TestCreateSecretsAreRecordedForReplay(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateProfiles(t)

	none := []string{}
	rememberCreateSecrets("work", &none)
	got, ok := clientstate.LastSecretsFor("work")
	c.True(ok, "an explicit none must be remembered")
	c.Require().NotNil(got, "a remembered none must come back non-nil")
	c.Empty(got, "a remembered none is the empty set")

	// The replay: a bare create with no flag, no preset and no profile key
	// resolves the remembered none and sends it, rather than falling back to
	// the daemon's default.
	replayed := resolveSecrets(nil, nil, nil, got, ok)
	c.Require().NotNil(replayed, "the remembered none must be replayed")
	c.Empty(*replayed, "the replayed set")

	some := []string{"github"}
	rememberCreateSecrets("work", &some)
	got, ok = clientstate.LastSecretsFor("work")
	c.True(ok, "a set must be remembered")
	c.EqDeep(some, got, "the remembered set")

	rememberCreateSecrets("work", nil)
	_, ok = clientstate.LastSecretsFor("work")
	c.True(ok, "an absent field must not clear what was already remembered")

	// A different profile has its own memory.
	_, ok = clientstate.LastSecretsFor("other")
	c.False(ok, "another profile must not see this one's remembered set")
}

// TestConnectSpawnRequestCarriesSecretsTriState pins the wire: absent stays
// nil, an explicit empty set becomes a NON-NIL StringList with no items, and a
// set carries its items. Collapsing the first two would turn "none" into
// "inherit".
func TestConnectSpawnRequestCarriesSecretsTriState(t *testing.T) {
	c := assert.NewAborting(t)

	absent := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp"})
	c.Nil(absent.GetSecrets(), "an absent set must leave the wire field unset")

	none := []string{}
	empty := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp", Secrets: &none})
	c.Require().NotNil(empty.GetSecrets(), "an explicit none must be a non-nil StringList")
	c.Empty(empty.GetSecrets().GetItems(), "an explicit none carries no items")

	some := []string{"github", "aws-*"}
	full := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp", Secrets: &some})
	c.Require().NotNil(full.GetSecrets(), "a set must be a non-nil StringList")
	c.EqDeep(some, full.GetSecrets().GetItems(), "the set's items")
}

// TestCreateRegistersTheSecretsFlag pins that the flag exists on create at all:
// a chain nothing can reach is not a feature.
func TestCreateRegistersTheSecretsFlag(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.Require().NotNil(cmd.Flags().Lookup("secrets"), "create has no --secrets flag")
}

// ─── kind precedence, remembered last ────────────────────────────────────────
// The remembered kind is the WEAKEST input: --kind and a profile's `kind` field
// are declarations, a preset's kind (applied in the daemon) outranks all three,
// and the memory only beats the fundi default. A remembered `script` is ignored
// outright — a script child needs a pymodule spec the memory cannot carry, so
// replaying it would build a request the CLI has to refuse.
func TestResolveKindPrecedence(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		name                      string
		flag, profile, remembered string
		want                      string
	}{
		{"flag wins over everything", protocol.KindClaude, "fundi", "fundi", protocol.KindClaude},
		{"profile beats remembered", "", "claude", "fundi", protocol.KindClaude},
		{"remembered beats the default", "", "", "claude", protocol.KindClaude},
		{"nothing declared, nothing remembered", "", "", "", protocol.KindFundi},
		{"a remembered script is never replayed", "", "", protocol.KindScript, protocol.KindFundi},
	} {
		c.Eq(tc.want, resolveKind(tc.flag, tc.profile, tc.remembered), tc.name)
	}
}

// ─── the form's defaults carry the declared budget ───────────────────────────

// `create -i --max-cost 5` must show the cap in the form: the defaults carry
// it, and the form then sends what it shows. Without it the flag was a silent
// no-op on the interactive path, which is the only path it could reach.
func TestCreateFormDefaultsCarryTheDeclaredMaxCost(t *testing.T) {
	c := assert.NewAborting(t)
	five := 5.0

	d := createFormDefaults(protocol.SpawnRequest{Kind: protocol.KindClaude, MaxCost: &five})

	c.Require().NotNil(d.MaxCost, "the declared budget was dropped from the form's defaults")
	c.Eq(5.0, *d.MaxCost, "defaults MaxCost")
	c.Eq(protocol.KindClaude, d.Kind, "defaults Kind")
}

// Nil is "the caller declared nothing", which is NOT unlimited: the remembered
// budget still applies underneath it (seedRemembered).
func TestCreateFormDefaultsLeaveAnUndeclaredBudgetNil(t *testing.T) {
	assert.NewAborting(t).Nil(createFormDefaults(protocol.SpawnRequest{}).MaxCost,
		"an undeclared MaxCost must stay nil, not become 0")
}

func TestParseForkFromFlag(t *testing.T) {
	c := assert.NewCollecting(t)

	// Bare child: empty cursor = last completed turn.
	ff, err := parseForkFromFlag("c_01ABC")
	c.Require().NoError(err)
	c.EqDiff(protocol.ForkFrom{ChildID: "c_01ABC"}, *ff, "bare child")

	// Cursor spellings the daemon's parseForkCursor accepts: an ordinal and
	// the message-within-row form, which a fork ignores the tail of.
	ff, err = parseForkFromFlag("c_01ABC@m:42")
	c.Require().NoError(err)
	c.EqDiff(protocol.ForkFrom{ChildID: "c_01ABC", Cursor: "m:42"}, *ff, "ordinal cursor")

	ff, err = parseForkFromFlag("c_01ABC@m:42.3")
	c.Require().NoError(err)
	c.EqDiff(protocol.ForkFrom{ChildID: "c_01ABC", Cursor: "m:42.3"}, *ff, "sub-message cursor")

	// Empty is no fork at all, not an error — the flag is optional.
	ff, err = parseForkFromFlag("")
	c.Require().NoError(err)
	c.Eq(true, ff == nil, "empty flag must parse to nil")

	for _, tc := range []struct {
		in   string
		want string
	}{
		{"@m:3", "child"},                 // no child id
		{"c_01ABC@", "cursor"},            // @ with nothing after
		{"c_01ABC@12", "m:<ordinal>"},     // missing the m: prefix
		{"c_01ABC@m:", "m:<ordinal>"},     // prefix with no ordinal
		{"c_01ABC@m:x", "m:<ordinal>"},    // not a number
		{"c_01ABC@m:1.2x", "m:<ordinal>"}, // sub-message not a number
		{"c_01ABC@m:x.2", "m:<ordinal>"},  // ordinal not a number
	} {
		_, err := parseForkFromFlag(tc.in)
		c.NotEq(nil, err, "parseForkFromFlag(%q) must refuse", tc.in)
		c.StrContains(err.Error(), tc.want, "refusal for %q names the shape", tc.in)
	}
}

// A --fork-from spawn is a statement of intent on the wire: ForkFrom rides
// the request and the kind is forced to fundi when it merely RESOLVED to
// something else (a profile's or remembered kind), while an explicitly typed
// non-fundi --kind is refused rather than silently overridden.
func TestBuildSpawnRequest_ForkFromForcesFundi(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateProfiles(t)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("fork-from", "c_01ABC@m:7"))

	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err)
	c.Require().NotNil(req.ForkFrom, "ForkFrom must ride the request")
	c.EqDiff(protocol.ForkFrom{ChildID: "c_01ABC", Cursor: "m:7"}, *req.ForkFrom, "ForkFrom")
	c.Eq(protocol.KindFundi, req.Kind, "a fork's kind is fundi whatever resolved")

	// Explicit kind conflict: refused, naming the flag.
	cmd = newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("fork-from", "c_01ABC"))
	c.Require().NoError(cmd.Flags().Set("kind", "claude"))
	_, err = buildSpawnRequest(cmd, nil)
	c.NotEq(nil, err, "an explicit --kind claude with --fork-from must be refused")
	c.StrContains(err.Error(), "--kind", "the refusal names the conflicting flag")

	// fork_session (--fork, the claude session.jsonl path) and a conversation
	// fork are different mechanisms: combining them is a user error.
	cmd = newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("fork-from", "c_01ABC"))
	c.Require().NoError(cmd.Flags().Set("fork", "/tmp/s.jsonl"))
	_, err = buildSpawnRequest(cmd, nil)
	c.NotEq(nil, err, "--fork-from with --fork must be refused")

	// Same for --from-tag, and the two fork spellers are mutually exclusive.
	cmd = newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("fork-from", "c_01ABC"))
	c.Require().NoError(cmd.Flags().Set("from-tag", "release"))
	_, err = buildSpawnRequest(cmd, nil)
	c.NotEq(nil, err, "--fork-from with --from-tag must be refused")

	// A tag alone rides FromTag and forces the kind the same way.
	cmd = newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
	c.Require().NoError(cmd.Flags().Set("from-tag", "release"))
	req, err = buildSpawnRequest(cmd, nil)
	c.Require().NoError(err)
	c.Eq("release", req.FromTag, "FromTag")
	c.Eq(protocol.KindFundi, req.Kind, "a from-tag spawn is fundi too")
}

// The wire mapping: the client-assembled ForkFrom reaches the Connect request
// field for field, and FromTag rides bare. This is the mirror of the daemon's
// forkFromFromProto.
func TestConnectSpawnRequestCarriesFork(t *testing.T) {
	c := assert.NewCollecting(t)

	out := connectSpawnRequest(protocol.SpawnRequest{
		ForkFrom: &protocol.ForkFrom{ChildID: "c_01ABC", Cursor: "m:9"},
		FromTag:  "release",
	})
	c.Require().NotNil(out.ForkFrom, "ForkFrom")
	c.Eq("c_01ABC", out.ForkFrom.ChildId, "ForkFrom.ChildId")
	c.Eq("m:9", out.ForkFrom.Cursor, "ForkFrom.Cursor")
	c.Eq("release", out.FromTag, "FromTag")

	// No fork: the pointer stays nil, which is what the daemon reads as none.
	out = connectSpawnRequest(protocol.SpawnRequest{})
	c.Eq(true, out.ForkFrom == nil, "absent fork must stay nil")
	c.Eq("", out.FromTag, "absent tag must stay empty")
}

// ─── forkOverflow: the compact-on-fork detection ──────────────────────────────
//
// The helper reads two things from the daemon: the source's last completed
// turn (the size the fork borrows, off the durable event log) and the
// destination's context window. Both are allowed to be UNKNOWN, and unknown
// never refuses — that rule is what the "never refuses" tests below pin,
// because a refusal built on a guess would block a fork that would have worked.

// forkOverflowStub answers the four reads forkOverflow makes: GetChild for the
// child's latest durable ordinal (the replay watermark), StreamEvents for the
// durable log itself, ListModels for the listing's window, and ModelInfo for a
// model the listing cannot price (a declared model, or an alias).
type forkOverflowStub struct {
	rafikiv1connect.UnimplementedControlHandler

	latest *int32
	events []*rafikiv1.Event
	models []*rafikiv1.ModelRow
	info   *rafikiv1.ModelInfoResponse

	gotKind  string
	gotModel string
	gotTypes []string
}

func (s *forkOverflowStub) GetChild(
	_ context.Context,
	_ *connect.Request[rafikiv1.GetChildRequest],
) (*connect.Response[rafikiv1.GetChildResponse], error) {
	return connect.NewResponse(&rafikiv1.GetChildResponse{
		Child: &rafikiv1.ChildSummary{ChildId: "c_01SRC", LatestOrdinal: s.latest},
	}), nil
}

func (s *forkOverflowStub) StreamEvents(
	ctx context.Context,
	req *connect.Request[rafikiv1.StreamEventsRequest],
	stream *connect.ServerStream[rafikiv1.Event],
) error {
	s.gotTypes = req.Msg.GetTypes()
	for _, ev := range s.events {
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	// The real daemon follows live and never ends the stream on its own; the
	// caller cancels once it has replayed up to its watermark.
	<-ctx.Done()
	return nil
}

func (s *forkOverflowStub) ListModels(
	_ context.Context,
	req *connect.Request[rafikiv1.ListModelsRequest],
) (*connect.Response[rafikiv1.ListModelsResponse], error) {
	s.gotKind = req.Msg.GetKind()
	return connect.NewResponse(&rafikiv1.ListModelsResponse{Models: s.models}), nil
}

func (s *forkOverflowStub) ModelInfo(
	_ context.Context,
	req *connect.Request[rafikiv1.ModelInfoRequest],
) (*connect.Response[rafikiv1.ModelInfoResponse], error) {
	s.gotModel = req.Msg.GetModel()
	if s.info == nil {
		return connect.NewResponse(&rafikiv1.ModelInfoResponse{Model: req.Msg.GetModel()}), nil
	}
	return connect.NewResponse(s.info), nil
}

// forkOverflowClient serves the stub over a real Connect handler and returns a
// client for it — the streaming RPC has no usable fake, and this exercises the
// same transport the CLI uses (epoch header included).
func forkOverflowClient(t *testing.T, stub *forkOverflowStub) rafikiv1connect.ControlClient {
	t.Helper()
	_, handler := rafikiv1connect.NewControlHandler(stub)
	srv := httptest.NewServer(epochResponseHeader(handler))
	t.Cleanup(srv.Close)
	client := &http.Client{Transport: &bearerTransport{base: http.DefaultTransport}}
	return rafikiv1connect.NewControlClient(client, srv.URL)
}

// turnEnd builds one durable turn_end event carrying the given usage.
func turnEnd(ordinal int32, input, cacheRead, cacheWrite int64) *rafikiv1.Event {
	return &rafikiv1.Event{
		Ordinal: proto.Int32(ordinal),
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{
			Usage: &rafikiv1.Usage{
				InputTokens:      proto.Int64(input),
				CacheReadTokens:  proto.Int64(cacheRead),
				CacheWriteTokens: proto.Int64(cacheWrite),
			},
		}},
	}
}

// TestForkOverflowUsesTheLastTurnUsage pins both halves of the measurement: the
// size is the LAST turn_end's input+cache_read+cache_write (the rail's own sum,
// i.e. the prompt size the next call carries), and the window comes from the
// listing row for the destination.
func TestForkOverflowUsesTheLastTurnUsage(t *testing.T) {
	c := assert.NewAborting(t)
	window := int32(1000)
	latest := int32(5)
	stub := &forkOverflowStub{
		latest: &latest,
		events: []*rafikiv1.Event{
			{Ordinal: proto.Int32(0), Payload: &rafikiv1.Event_TurnStart{TurnStart: &rafikiv1.TurnStart{}}},
			turnEnd(1, 10, 0, 0),
			{Ordinal: proto.Int32(4), Payload: &rafikiv1.Event_TurnStart{TurnStart: &rafikiv1.TurnStart{}}},
			turnEnd(5, 100, 200, 50),
		},
		models: []*rafikiv1.ModelRow{{Id: "fakeor/tiny", ContextWindow: &window}},
	}

	tokens, got, known, err := forkOverflow(context.Background(), connectEndpoint{}, forkOverflowClient(t, stub), "c_01SRC", "fakeor/tiny")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(int64(350), tokens, "tokens = the last turn_end's input+cache_read+cache_write")
	c.Eq(window, got, "window =")
	c.True(known, "a size and a window are both known")
	c.Eq(protocol.KindFundi, stub.gotKind, "the listing is asked for fundi's universe")
	c.Len(stub.gotTypes, 0, "the replay is unfiltered: the watermark can be a non-turn_end event")
}

// TestForkOverflowUnknownWindowNeverRefuses pins the unknown-window rule: a
// destination the daemon cannot price (no listing row, and ModelInfo answers
// known=false) reports known=false, and FitsWindow then never refuses.
func TestForkOverflowUnknownWindowNeverRefuses(t *testing.T) {
	c := assert.NewAborting(t)
	latest := int32(1)
	stub := &forkOverflowStub{
		latest: &latest,
		events: []*rafikiv1.Event{turnEnd(1, 5000, 0, 0)},
	}

	tokens, window, known, err := forkOverflow(context.Background(), connectEndpoint{}, forkOverflowClient(t, stub), "c_01SRC", "nowhere/unknown")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(int64(5000), tokens, "the size is still reported")
	c.Eq(int32(0), window, "an unpriced model has no window")
	c.False(known, "an unknown window is not a known answer")
	c.True(modelquery.FitsWindow(tokens, window), "an unknown window must never overflow")
	c.Eq("nowhere/unknown", stub.gotModel, "the window falls through to ModelInfo")
}

// TestForkOverflowUnknownTokensNeverRefuses pins the other half: a source with
// no completed turn (no turn_end in its durable log) has no borrowable size, so
// nothing can be over-window — the fork is allowed.
func TestForkOverflowUnknownTokensNeverRefuses(t *testing.T) {
	c := assert.NewAborting(t)
	window := int32(1000)
	latest := int32(3)
	stub := &forkOverflowStub{
		latest: &latest,
		events: []*rafikiv1.Event{
			{Ordinal: proto.Int32(3), Payload: &rafikiv1.Event_TurnStart{TurnStart: &rafikiv1.TurnStart{}}},
		},
		models: []*rafikiv1.ModelRow{{Id: "fakeor/tiny", ContextWindow: &window}},
	}

	tokens, got, known, err := forkOverflow(context.Background(), connectEndpoint{}, forkOverflowClient(t, stub), "c_01SRC", "fakeor/tiny")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(int64(0), tokens, "no turn_end means no size")
	c.Eq(window, got, "the window is still known")
	c.False(known, "one unknown side makes the comparison unknown")
	c.True(modelquery.FitsWindow(tokens, got), "unknown never overflows")

	// A child that has logged NOTHING has no latest ordinal at all, and the
	// helper must not stream for it: an unset watermark is not 0.
	empty := &forkOverflowStub{models: []*rafikiv1.ModelRow{{Id: "fakeor/tiny", ContextWindow: &window}}}
	tokens, _, known, err = forkOverflow(context.Background(), connectEndpoint{}, forkOverflowClient(t, empty), "c_01SRC", "fakeor/tiny")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(int64(0), tokens, "an empty log has no size")
	c.False(known, "known =")
	c.Len(empty.gotTypes, 0, "an unset watermark must not open a stream")
}

// TestForkOverflowMatchesAProviderQualifiedID pins the two spellings the CLI
// accepts: the row whose id IS the model, and — for a bare id — the row whose
// id ends in "/"+model. A declared model has no window in the listing, so the
// answer falls through to ModelInfo, which is where the daemon resolves the
// provider registry.
func TestForkOverflowMatchesAProviderQualifiedID(t *testing.T) {
	c := assert.NewAborting(t)
	qualified, other := int32(1000), int32(200000)
	latest := int32(1)
	stub := &forkOverflowStub{
		latest: &latest,
		events: []*rafikiv1.Event{turnEnd(1, 5000, 0, 0)},
		models: []*rafikiv1.ModelRow{
			{Id: "fakeor/mini", ContextWindow: &qualified},
			{Id: "other/mini", ContextWindow: &other},
		},
	}
	client := forkOverflowClient(t, stub)

	// The exact id wins over any suffix match.
	_, window, known, err := forkOverflow(context.Background(), connectEndpoint{}, client, "c_01SRC", "fakeor/mini")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(qualified, window, "the exact id's row")
	c.True(known, "known =")

	// A bare id matches the row whose final segment it is (the listing is
	// sorted by id, so the first such row is deterministic).
	_, window, _, err = forkOverflow(context.Background(), connectEndpoint{}, client, "c_01SRC", "mini")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(qualified, window, "a bare id matches the first /mini row")

	// A declared model carries no window in the listing at all; ModelInfo is
	// where the daemon resolves the provider registry, so the answer still
	// arrives.
	stub.models = []*rafikiv1.ModelRow{{Id: "fakeor/tiny"}}
	declared := int32(1000)
	stub.info = &rafikiv1.ModelInfoResponse{Model: "fakeor/tiny", Known: true, ContextWindow: declared}
	_, window, known, err = forkOverflow(context.Background(), connectEndpoint{}, client, "c_01SRC", "fakeor/tiny")
	c.Require().NoError(err, "forkOverflow")
	c.Eq(declared, window, "a declared model's window comes from ModelInfo")
	c.True(known, "known =")
}

// TestForkOverflowRefusesCompactWithATagFork pins the one combination --compact
// cannot serve: a tag fork names no source child id (the daemon resolves the
// tag at spawn time), so neither the source's model nor the borrowed history
// can be read, and compactfork needs both. Refused BEFORE anything is spawned,
// because an inert flag would leave the operator believing a compaction
// happened while the fork fell through to the reactive overflow net.
func TestForkOverflowRefusesCompactWithATagFork(t *testing.T) {
	c := assert.NewAborting(t)

	err := compactRefusal(true, protocol.SpawnRequest{FromTag: "release"})
	c.Require().Error(err, "--compact with --from-tag must be refused")
	c.StrContains(err.Error(), "--compact", "the refusal names the flag")
	c.StrContains(err.Error(), "--from-tag", "the refusal names the fork spelling that cannot work")
	c.StrContains(err.Error(), "child id", "the refusal says what to do instead")

	// A tag fork WITHOUT the flag is an ordinary fork and stays allowed.
	c.NoError(compactRefusal(false, protocol.SpawnRequest{FromTag: "release"}), "a tag fork without --compact")

	// --compact with no fork at all borrows nothing to compact.
	err = compactRefusal(true, protocol.SpawnRequest{})
	c.Require().Error(err, "--compact without a fork must be refused")
	c.StrContains(err.Error(), "--fork-from", "the refusal names the flag that makes --compact meaningful")

	// The shape that works: a child-id fork with the flag.
	c.NoError(compactRefusal(true, protocol.SpawnRequest{
		ForkFrom: &protocol.ForkFrom{ChildID: "c_01ABC"},
	}), "a child-id fork with --compact")
}

// ── home executor ────────────────────────────────────────────────────────────

// listExecutorsFake is the one Control RPC home resolution calls, so a test
// drives the rule with a fake client and no socket. The embedded interface
// supplies the unimportant methods.
type listExecutorsFake struct {
	rafikiv1connect.ControlClient

	rows  []*rafikiv1.ExecutorRow
	err   error
	calls int
	got   *rafikiv1.ListExecutorsRequest
}

func (f *listExecutorsFake) ListExecutors(
	_ context.Context, req *connect.Request[rafikiv1.ListExecutorsRequest],
) (*connect.Response[rafikiv1.ListExecutorsResponse], error) {
	f.calls++
	f.got = req.Msg
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(&rafikiv1.ListExecutorsResponse{Rows: f.rows}), nil
}

// executorRow is what the daemon lists: a machine label is the row's own
// Labels["machine"], so a selector can match it like any other label.
func executorRow(machine string, eligible bool, labels map[string]string) *rafikiv1.ExecutorRow {
	l := map[string]string{"machine": machine}
	for k, v := range labels {
		l[k] = v
	}
	return &rafikiv1.ExecutorRow{Id: "e_" + machine, Machine: machine, Labels: l, Eligible: eligible}
}

// homeMachine isolates the profile and names this machine, the two pieces of
// the environment the rule reads.
func homeMachine(t *testing.T, name string) {
	t.Helper()
	isolateProfiles(t)
	t.Setenv(paths.ExecutorName, name)
}

// The client names this machine as the child's home only when the daemon has
// just listed it eligible under the selector the spawn carries: the daemon
// REFUSES a home outside the child's reachable set, so naming an executor it
// did not confirm would turn a spawn into a refusal.
func TestHomeExecutorFilledWhenLocalEligible(t *testing.T) {
	c := assert.NewAborting(t)
	homeMachine(t, "greyshift")

	fake := &listExecutorsFake{rows: []*rafikiv1.ExecutorRow{
		executorRow("silvershift", true, map[string]string{"owner": "brent"}),
		executorRow("greyshift", true, map[string]string{"owner": "brent"}),
	}}
	req := &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorSelector: "owner=brent"}

	fillHomeExecutor(context.Background(), fake.ListExecutors, req, false)

	c.Eq("greyshift", req.HomeExecutor, "this machine's eligible row is the child's home")
	c.Eq(1, fake.calls, "ListExecutors calls")
	c.Eq(protocol.KindFundi, fake.got.GetKind(), "the listing must be scoped to the child's kind")
	c.Eq("owner=brent", fake.got.GetSelector(), "the listing must ask about the selector the spawn carries")
}

// An ineligible row, a lister failure and a machine with no name all leave the
// field empty: empty means "the daemon resolves a home", and a pre-flight that
// cannot answer must never fail a spawn.
func TestHomeExecutorNotFilledWhenIneligible(t *testing.T) {
	c := assert.NewAborting(t)
	homeMachine(t, "greyshift")

	fake := &listExecutorsFake{rows: []*rafikiv1.ExecutorRow{
		executorRow("greyshift", false, map[string]string{"owner": "brent"}),
	}}
	ineligible := &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorSelector: "owner=brent"}
	fillHomeExecutor(context.Background(), fake.ListExecutors, ineligible, false)
	c.Eq("", ineligible.HomeExecutor, "an ineligible machine must never be named; the daemon would refuse it")

	failing := &listExecutorsFake{err: errors.New("daemon unreachable")}
	failed := &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorSelector: "owner=brent"}
	fillHomeExecutor(context.Background(), failing.ListExecutors, failed, false)
	c.Eq("", failed.HomeExecutor, "a lister failure must leave the home to the daemon")
	c.Eq(1, failing.calls, "a lister failure is not retried")

	t.Setenv(paths.ExecutorName, "")
	unnamed := &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorSelector: "owner=brent"}
	fillHomeExecutor(context.Background(), fake.ListExecutors, unnamed, false)
	c.Eq("", unnamed.HomeExecutor, "a machine with no name has no home to name")
}

// --home is the caller's decision: it rides the request verbatim (the daemon
// is the authority that refuses an unreachable one) and the eligibility fill
// never touches it.
func TestHomeExecutorFlagWins(t *testing.T) {
	c := assert.NewAborting(t)
	homeMachine(t, "greyshift")

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("home", "silvershift"))
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "buildSpawnRequest")
	c.Eq("silvershift", req.HomeExecutor, "--home must ride the request verbatim")
	c.Eq("silvershift", connectSpawnRequest(req).GetHomeExecutor(), "connectSpawnRequest must carry the home field")

	fake := &listExecutorsFake{rows: []*rafikiv1.ExecutorRow{
		executorRow("greyshift", true, map[string]string{"owner": "brent"}),
	}}
	spawn := &protocol.SpawnRequest{
		Kind:             protocol.KindFundi,
		ExecutorSelector: "owner=brent",
		HomeExecutor:     "silvershift",
	}
	fillHomeExecutor(context.Background(), fake.ListExecutors, spawn, false)
	c.Eq("silvershift", spawn.HomeExecutor, "a declared home must never be replaced by an inferred one")
	c.Eq(0, fake.calls, "a declared home needs no listing at all")
}

// The paths that must not infer a home: an explicit executor (the daemon
// resolves home from the ref), the session executor (its selector already
// names exactly this machine), a kind that is not fundi, and a spawn with no
// selector at all.
func TestHomeExecutorSkippedForRefAndSessionExecutor(t *testing.T) {
	homeMachine(t, "greyshift")

	cases := []struct {
		name            string
		req             *protocol.SpawnRequest
		sessionExecutor bool
	}{
		{
			name: "a named executor",
			req:  &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorRef: "greyshift", ExecutorSelector: "owner=brent"},
		},
		{
			name:            "the session executor",
			req:             &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorSelector: "owner=brent"},
			sessionExecutor: true,
		},
		{
			name: "a claude child",
			req:  &protocol.SpawnRequest{Kind: protocol.KindClaude, ExecutorSelector: "owner=brent"},
		},
		{
			name: "no selector",
			req:  &protocol.SpawnRequest{Kind: protocol.KindFundi},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			fake := &listExecutorsFake{rows: []*rafikiv1.ExecutorRow{
				executorRow("greyshift", true, map[string]string{"owner": "brent"}),
			}}
			fillHomeExecutor(context.Background(), fake.ListExecutors, tc.req, tc.sessionExecutor)
			ck.Eq("", tc.req.HomeExecutor, "this path must not infer a home")
			ck.Eq(0, fake.calls, "this path must not spend a round trip")
		})
	}
}

// The daemon's eligible flag is computed for a SELECTORLESS spawn, so a machine
// eligible in general can still be outside this child's reachable set. Naming
// it would be refused after the request was built, which is worse than leaving
// home empty for the daemon.
func TestHomeExecutorNotFilledWhenSelectorExcludesThisMachine(t *testing.T) {
	c := assert.NewAborting(t)
	homeMachine(t, "greyshift")

	fake := &listExecutorsFake{rows: []*rafikiv1.ExecutorRow{
		executorRow("greyshift", true, map[string]string{"env": "home"}),
	}}
	req := &protocol.SpawnRequest{Kind: protocol.KindFundi, ExecutorSelector: "env=prod"}

	fillHomeExecutor(context.Background(), fake.ListExecutors, req, false)

	c.Eq("", req.HomeExecutor, "a machine outside the selector must not be named as the home")
	c.Eq(1, fake.calls, "the row set was still read; only this machine's match failed")
}

// ── runCreate: the home argument, the warning print, and -i --home ───────────

// createStubControl serves what `rafiki create` reaches for a spawn: the
// executor listing home resolution asks for, and Spawn. Everything else answers
// Unimplemented via the embed.
type createStubControl struct {
	rafikiv1connect.UnimplementedControlHandler

	executors []*rafikiv1.ExecutorRow
	childID   string
	warnings  []string
	// preset, when set, answers GetPreset for create's --preset branch.
	preset *rafikiv1.PresetRow

	// spawned is the request the daemon was asked to spawn — the only place the
	// test can see what the client actually sent.
	spawned *rafikiv1.SpawnRequest
}

func (s *createStubControl) ListExecutors(
	context.Context, *connect.Request[rafikiv1.ListExecutorsRequest],
) (*connect.Response[rafikiv1.ListExecutorsResponse], error) {
	return connect.NewResponse(&rafikiv1.ListExecutorsResponse{Rows: s.executors}), nil
}

func (s *createStubControl) GetPreset(
	_ context.Context, req *connect.Request[rafikiv1.GetPresetRequest],
) (*connect.Response[rafikiv1.GetPresetResponse], error) {
	if s.preset == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("no preset"))
	}
	return connect.NewResponse(&rafikiv1.GetPresetResponse{Rows: []*rafikiv1.PresetRow{s.preset}}), nil
}

// GetChild answers a fork source lookup: an id the create names, with no
// recorded turns so the fork fit is unknown and no event replay is needed.
func (s *createStubControl) GetChild(
	_ context.Context, req *connect.Request[rafikiv1.GetChildRequest],
) (*connect.Response[rafikiv1.GetChildResponse], error) {
	return connect.NewResponse(&rafikiv1.GetChildResponse{
		Child: &rafikiv1.ChildSummary{ChildId: req.Msg.GetChildId(), Kind: protocol.KindFundi},
	}), nil
}

// ListModels and ModelInfo answer the fork fit lookup with an unknown window.
func (s *createStubControl) ListModels(
	context.Context, *connect.Request[rafikiv1.ListModelsRequest],
) (*connect.Response[rafikiv1.ListModelsResponse], error) {
	return connect.NewResponse(&rafikiv1.ListModelsResponse{}), nil
}

func (s *createStubControl) ModelInfo(
	_ context.Context, req *connect.Request[rafikiv1.ModelInfoRequest],
) (*connect.Response[rafikiv1.ModelInfoResponse], error) {
	return connect.NewResponse(&rafikiv1.ModelInfoResponse{Model: req.Msg.GetModel()}), nil
}

func (s *createStubControl) Spawn(
	_ context.Context, req *connect.Request[rafikiv1.SpawnRequest],
) (*connect.Response[rafikiv1.SpawnResponse], error) {
	s.spawned = req.Msg
	id := s.childID
	if id == "" {
		id = "c_new"
	}
	return connect.NewResponse(&rafikiv1.SpawnResponse{ChildId: id, Warnings: s.warnings}), nil
}

// serveCreateStub isolates profiles, then serves stub on the scratch profile's
// own socket — the path newConnectEndpoint dials.
func serveCreateStub(t *testing.T, stub *createStubControl) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()

	// A short directory, not t.TempDir(): unix socket paths are capped at ~104
	// bytes and t.TempDir() nests under the full test name.
	dir, err := os.MkdirTemp("", "c22")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })

	sock := filepath.Join(dir, "controller.sock")
	routePath, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, routePath, handler)

	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
}

// createCmdForRun builds a real `rafiki create` command with argv parsed, for
// tests that drive runCreate itself rather than a helper under it.
func createCmdForRun(t *testing.T, argv ...string) *cobra.Command {
	t.Helper()
	cmd := newCreateCmd()
	cmd.SetArgs(argv)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	assert.NewAborting(t).NoError(cmd.ParseFlags(argv), "parse %v", argv)
	return cmd
}

// runCreate must tell the home fill that the session-executor path ran: that
// selector already names exactly this machine, so the daemon resolves the same
// home from it. Passing false there would let the fill name this machine and
// the request would carry it — which is what this test fails on.
func TestRunCreateSkipsHomeWhenTheSessionExecutorRan(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(paths.ExecutorName, "greyshift")
	stub := &createStubControl{executors: []*rafikiv1.ExecutorRow{
		executorRow("greyshift", true, map[string]string{"owner": "brent"}),
	}}
	serveCreateStub(t, stub)

	seam := createStartSessionExecutor
	createStartSessionExecutor = func(context.Context, string, profile.Resolved) (string, func(), error) {
		return "owner=brent", func() {}, nil
	}
	t.Cleanup(func() { createStartSessionExecutor = seam })

	cmd := createCmdForRun(t, "--detached")
	c.Require().NoError(runCreate(cmd, nil), "runCreate")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.Eq("owner=brent", stub.spawned.GetExecutorSelector(), "the session executor's selector rides")
	c.Eq("", stub.spawned.GetHomeExecutor(),
		"the session executor's selector already names this machine; the fill must be skipped")
}

// The other side of the same argument: when the caller declared the selector
// (so the session path did not run), the fill does name this machine, and only
// after the selector is resolved.
func TestRunCreateFillsHomeForADeclaredSelector(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(paths.ExecutorName, "greyshift")
	stub := &createStubControl{executors: []*rafikiv1.ExecutorRow{
		executorRow("greyshift", true, map[string]string{"owner": "brent"}),
	}}
	serveCreateStub(t, stub)

	cmd := createCmdForRun(t, "--detached", "--executor-selector", "owner=brent")
	c.Require().NoError(runCreate(cmd, nil), "runCreate")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.Eq("greyshift", stub.spawned.GetHomeExecutor(), "an eligible local row under the declared selector is the home")
	c.Eq("owner=brent", stub.spawned.GetExecutorSelector(), "the declared selector rides")
}

// A spawn is not a failure when the daemon answers with warnings: the child
// exists, so each one is printed to stderr as `warning: <text>` (out of a
// --detached record's stdout), exactly as the task brief words it.
func TestRunCreatePrintsSpawnWarnings(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(paths.ExecutorName, "greyshift")
	stub := &createStubControl{warnings: []string{
		"selector matches no live executor",
		"no home executor resolved",
	}}
	serveCreateStub(t, stub)

	read := captureStderr(t)
	cmd := createCmdForRun(t, "--detached", "--executor-selector", "owner=brent")
	err := runCreate(cmd, nil)
	note := read()

	c.Require().NoError(err, "runCreate")
	c.StrContains(note, "warning: selector matches no live executor", "stderr")
	c.StrContains(note, "warning: no home executor resolved", "stderr")
}

// -i forces the form, and the form has no home row: accepting --home there
// would parse it and then send nothing. Refused at parse time instead, so the
// caller learns before a spawn is built.
func TestInteractiveWithHomeIsRefusedAtParseTime(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newCreateCmd()
	cmd.SetArgs([]string{"-i", "--home", "greyshift"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	err := cmd.Execute()
	c.Require().Error(err, "-i with --home must be refused: the form cannot show the home it would send")
	c.StrContains(err.Error(), "interactive", "the refusal names the flag group")
	c.StrContains(err.Error(), "home", "the refusal names the flag group")
}

// printSpawnWarnings is the ONE place the wording lives: a `warning: <text>`
// line per entry, in the daemon's order, and nothing at all for no entries.
// Both verbs that read a Spawn response (create and models switch) call it, so
// the switch path is guarded by this function rather than by a copy of it.
func TestPrintSpawnWarnings(t *testing.T) {
	cases := []struct {
		name     string
		warnings []string
		want     string
	}{
		{"no warnings writes nothing", nil, ""},
		{"one warning is one line", []string{"no home executor resolved"},
			"warning: no home executor resolved\n"},
		{"two warnings keep the daemon's order", []string{
			"selector matches no live executor",
			"home executor not connected",
		}, "warning: selector matches no live executor\nwarning: home executor not connected\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			printSpawnWarnings(&buf, tc.warnings)
			assert.NewCollecting(t).Eq(tc.want, buf.String(), "written")
		})
	}
}

// spawnerFake is the one Control method spawnWithWarnings calls: a response, or
// an error, plus the request it was handed.
type spawnerFake struct {
	resp *rafikiv1.SpawnResponse
	err  error
	got  *rafikiv1.SpawnRequest
}

func (f *spawnerFake) Spawn(
	_ context.Context, req *connect.Request[rafikiv1.SpawnRequest],
) (*connect.Response[rafikiv1.SpawnResponse], error) {
	f.got = req.Msg
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(f.resp), nil
}

// spawnWithWarnings is the ONE place a spawn's warnings are printed, and both
// `rafiki create` and `rafiki models switch` spawn through it — so this pins
// both call sites by construction rather than by the two copies agreeing. A
// failed spawn prints nothing: that message is the caller's to write.
func TestSpawnWithWarnings(t *testing.T) {
	req := &rafikiv1.SpawnRequest{Cwd: "/tmp", Kind: protocol.KindFundi}

	t.Run("two warnings are two lines in order", func(t *testing.T) {
		ck := assert.NewAborting(t)
		fake := &spawnerFake{resp: &rafikiv1.SpawnResponse{ChildId: "c_new", Warnings: []string{
			"selector matches no live executor",
			"home executor not connected",
		}}}
		var buf bytes.Buffer
		resp, err := spawnWithWarnings(context.Background(), fake, req, &buf)
		ck.Require().NoError(err, "spawnWithWarnings")
		ck.Eq("c_new", resp.GetChildId(), "the response rides back to the caller")
		ck.Eq("warning: selector matches no live executor\nwarning: home executor not connected\n",
			buf.String(), "the warnings written to w")
		ck.Eq("/tmp", fake.got.GetCwd(), "the request went out as built")
	})

	t.Run("a failed spawn writes nothing", func(t *testing.T) {
		ck := assert.NewAborting(t)
		fake := &spawnerFake{err: connect.NewError(connect.CodeInvalidArgument, errors.New("cwd is required"))}
		var buf bytes.Buffer
		resp, err := spawnWithWarnings(context.Background(), fake, req, &buf)
		ck.Require().Error(err, "the spawn error must travel to the caller")
		ck.Nil(resp, "no response on failure")
		ck.Eq("", buf.String(), "a refusal is the caller's message, never a warning")
	})

	t.Run("no warnings writes nothing", func(t *testing.T) {
		c := assert.NewAborting(t)
		fake := &spawnerFake{resp: &rafikiv1.SpawnResponse{ChildId: "c_new"}}
		var buf bytes.Buffer
		_, err := spawnWithWarnings(context.Background(), fake, req, &buf)
		c.Require().NoError(err, "spawnWithWarnings")
		c.Eq("", buf.String(), "the warnings written to w")
	})
}

// --executors accepts a comma list and repeats; blanks are dropped, and an
// absent flag leaves the field nil so the daemon applies its default set.
func TestBuildSpawnRequest_ExecutorsFlag(t *testing.T) {
	t.Setenv(paths.ExecutorSelector, "")
	c := assert.NewCollecting(t)

	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("executors", "greyshift, x_1"))
	c.Require().NoError(cmd.Flags().Set("executors", "all,"))
	c.Require().NoError(cmd.Flags().Set("cwd", "/w"))
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "buildSpawnRequest")
	c.EqDeep([]string{"greyshift", "x_1", "all"}, req.Executors, "Executors")

	bare := newTestCreateCmd()
	c.Require().NoError(bare.Flags().Set("cwd", "/w"))
	req, err = buildSpawnRequest(bare, nil)
	c.Require().NoError(err, "buildSpawnRequest bare")
	c.Nil(req.Executors, "an absent flag must leave Executors nil")
}

// -i forces the form, which has no executors row, so --executors would be
// parsed and then dropped. Refused at parse time like --home.
func TestInteractiveWithExecutorsIsRefusedAtParseTime(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newCreateCmd()
	cmd.SetArgs([]string{"-i", "--executors", "greyshift"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	err := cmd.Execute()
	c.Require().Error(err, "-i with --executors must be refused: the form cannot show the set it would send")
	c.StrContains(err.Error(), "interactive", "the refusal names the flag group")
	c.StrContains(err.Error(), "executors", "the refusal names the flag group")
}

// A set plus a selector would name executors outside the set.
func TestExecutorsWithSelectorIsRefusedAtParseTime(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newCreateCmd()
	cmd.SetArgs([]string{"--executors", "greyshift", "--executor-selector", "owner=brent"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	err := cmd.Execute()
	c.Require().Error(err, "--executors with --executor-selector must be refused")
	c.StrContains(err.Error(), "executors", "the refusal names the flag group")
	c.StrContains(err.Error(), "executor-selector", "the refusal names the flag group")
}

// A fundi spawn with a set must not start the local session executor: its
// machine=<host> selector would ride beside the set. The env-default selector
// is dropped for the same reason. --executor may still combine with a set.
func TestRunCreateWithExecutorsSendsNoSelectorAndNoSessionExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(paths.ExecutorName, "greyshift")
	t.Setenv(paths.ExecutorSelector, "owner=brent")
	stub := &createStubControl{}
	serveCreateStub(t, stub)

	started := false
	seam := createStartSessionExecutor
	createStartSessionExecutor = func(context.Context, string, profile.Resolved) (string, func(), error) {
		started = true
		return "machine=greyshift", func() {}, nil
	}
	t.Cleanup(func() { createStartSessionExecutor = seam })

	cmd := createCmdForRun(t, "--detached", "--executors", "greyshift,x_1")
	c.Require().NoError(runCreate(cmd, nil), "runCreate")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.False(started, "the session executor must not start when a set is given")
	c.Eq("", stub.spawned.GetExecutorSelector(), "no selector may ride beside a set")
	c.EqDeep([]string{"greyshift", "x_1"}, stub.spawned.GetExecutors(), "the set rides")
}

// --executor may ride beside a set: the daemon checks the home is in it.
func TestRunCreateWithExecutorsAndExecutorKeepsBoth(t *testing.T) {
	c := assert.NewAborting(t)
	stub := &createStubControl{}
	serveCreateStub(t, stub)

	cmd := createCmdForRun(t, "--detached", "--executors", "greyshift,x_1", "--executor", "greyshift")
	c.Require().NoError(runCreate(cmd, nil), "runCreate")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.Eq("greyshift", stub.spawned.GetExecutorRef(), "--executor combines with a set")
	c.EqDeep([]string{"greyshift", "x_1"}, stub.spawned.GetExecutors(), "the set rides")
}

// A comma list completes its last element and keeps the typed head.
func TestExecutorsCompletionKeepsTheCommaHead(t *testing.T) {
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	t.Setenv("XDG_CACHE_HOME", filepath.Join(t.TempDir(), "cache"))

	cmd := newTestCreateCmd()
	fn, ok := cmd.GetFlagCompletionFunc("executors")
	c.Require().True(ok, "no completion function registered for --executors")

	got, _ := fn(cmd, nil, "greyshift,al")
	c.EqDeep([]string{"greyshift,all"}, got, "the head is kept and the last element completed")

	got, _ = fn(cmd, nil, "al")
	c.EqDeep([]string{"all"}, got, "a bare element completes without a head")
}

func TestCreatePinFlags(t *testing.T) {
	c := assert.NewAborting(t)
	isolateProfiles(t)
	cmd := newTestCreateCmd()
	c.NoError(cmd.ParseFlags([]string{"--pin", "first= keep, = all ", "--pin-memory", "second=user.rules", "--pin", "third=next"}))
	req, err := buildSpawnRequest(cmd, nil)
	c.NoError(err)
	want := []protocol.PinSpec{{Text: " keep, = all ", Why: "first"}, {MemoryPath: "user.rules", Why: "second"}, {Text: "next", Why: "third"}}
	c.EqDeep(want, req.Pins)
	c.EqDeep(want, presets.PinsFromProto(connectSpawnRequest(req).GetPins()))
	for _, pair := range [][]string{{"--pin", "missing-separator"}, {"--pin", "=text"}, {"--pin-memory", "reason="}} {
		cmd := newTestCreateCmd()
		c.NoError(cmd.ParseFlags(pair))
		_, err := buildSpawnRequest(cmd, nil)
		c.Error(err)
		c.StrContains(err.Error(), pair[0])
	}
}

func TestCreateAndPresetPutSharePinFlagSyntax(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newPresetPutCmd()
	c.NoError(cmd.ParseFlags([]string{"--pin-memory", "second=user.rules", "--pin", "third=x=y"}))
	pins, err := parsePinFlags(cmd)
	c.NoError(err)
	req, err := presetPutRequest("seat", []byte(`{"pins":[{"text":"from file","why":"first"}]}`), nil, nil, nil, nil, pins...)
	c.NoError(err)
	c.EqDeep([]protocol.PinSpec{{Text: "from file", Why: "first"}, {MemoryPath: "user.rules", Why: "second"}, {Text: "x=y", Why: "third"}}, presets.FromProto(req.GetPreset()).Pins)
}

// create registers --key: a flag nothing declares cannot be reached.
func TestCreateRegistersTheKeyFlag(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.Require().NotNil(cmd.Flags().Lookup("key"), "create has no --key flag")
}

// buildSpawnRequest parses repeatable --key entries and refuses a duplicate
// provider before any spawn.
func TestBuildSpawnRequestKeyFlag(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newTestCreateCmd()
	c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"), "set flag")
	c.Require().NoError(cmd.Flags().Set("key", "openrouter/acme"), "set flag")
	c.Require().NoError(cmd.Flags().Set("key", "anthropic/central"), "set flag")
	req, err := buildSpawnRequest(cmd, nil)
	c.Require().NoError(err, "buildSpawnRequest")
	c.EqDiff(map[string]string{"openrouter": "acme", "anthropic": "central"}, req.ProviderKeys, "explicit provider keys")

	dup := newTestCreateCmd()
	c.Require().NoError(dup.Flags().Set("cwd", "/tmp"), "set flag")
	c.Require().NoError(dup.Flags().Set("key", "openrouter/acme"), "set flag")
	c.Require().NoError(dup.Flags().Set("key", "openrouter/personal"), "set flag")
	_, err = buildSpawnRequest(dup, nil)
	c.Error(err, "duplicate provider")
	c.StrContains(err.Error(), `provider "openrouter" is listed twice`, "duplicate error")
}

// create's key precedence: --key beats the preset, which beats the profile.
// A profile's key is sent only for a provider the preset does not set.
func TestResolveCreateProviderKeysPrecedence(t *testing.T) {
	c := assert.NewAborting(t)
	profileKeys := map[string]string{"openrouter": "profile", "anthropic": "work", "openai": "mine"}

	got := resolveCreateProviderKeys(protocol.SpawnRequest{}, nil, profileKeys)
	c.EqDeep(profileKeys, got, "profile keys with no preset")

	got = resolveCreateProviderKeys(protocol.SpawnRequest{ProviderKeys: map[string]string{"openrouter": "explicit"}},
		map[string]string{"openrouter": "preset", "anthropic": "preset-work"}, profileKeys)
	c.EqDeep(map[string]string{
		"openrouter": "explicit",
		"openai":     "mine",
	}, got, "explicit beats preset; preset's provider blocks the profile (the daemon applies the preset); profile fills the rest")

	got = resolveCreateProviderKeys(protocol.SpawnRequest{ProviderKeys: map[string]string{"openrouter": "explicit"}},
		map[string]string{"openrouter": "preset"}, nil)
	c.EqDeep(map[string]string{"openrouter": "explicit"}, got, "explicit beats preset with no profile")

	got = resolveCreateProviderKeys(protocol.SpawnRequest{}, nil, nil)
	c.Nil(got, "no keys stays absent")

	// An explicit preset empty map sets no provider, so profile keys still ride.
	got = resolveCreateProviderKeys(protocol.SpawnRequest{}, map[string]string{}, profileKeys)
	c.EqDeep(profileKeys, got, "an explicit preset empty selection sets no provider")
}

// A fork or switch (a spawn carrying fork_from, from_tag, carry_schedules_from
// or adopt_children_from) sends only explicit --key entries: the daemon's
// source rule ranks the source above preset, default and central, and a
// profile's keys must never be merged in.
func TestResolveCreateProviderKeysSourceSpawnsSendOnlyExplicit(t *testing.T) {
	c := assert.NewAborting(t)
	profileKeys := map[string]string{"openrouter": "profile", "anthropic": "work"}
	presetKeys := map[string]string{"openai": "preset"}

	cases := []protocol.SpawnRequest{
		{ForkFrom: &protocol.ForkFrom{ChildID: "c_src"}},
		{FromTag: "checkpoint"},
		{CarrySchedulesFrom: "c_src"},
		{AdoptChildrenFrom: "c_src"},
	}
	for i, req := range cases {
		got := resolveCreateProviderKeys(req, presetKeys, profileKeys)
		c.Nil(got, "case %d: profile and preset keys must not ride a source spawn", i)

		req.ProviderKeys = map[string]string{"openrouter": "explicit"}
		got = resolveCreateProviderKeys(req, presetKeys, profileKeys)
		c.EqDeep(map[string]string{"openrouter": "explicit"}, got, "case %d: explicit --key is kept", i)
	}
}

// A fork spawn built from a profile that has keys sends none of them through
// buildSpawnRequest + the merge, unless --key was passed explicitly.
func TestForkSpawnOmitsProfileKeys(t *testing.T) {
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"work": {Name: "work", Socket: "/tmp/work.sock", Keys: map[string]string{"openrouter": "acme"}},
	}}), "Save")
	c.NoError(profile.SavePointer("work"), "SavePointer")

	plain := newTestCreateCmd()
	c.Require().NoError(plain.Flags().Set("cwd", "/tmp"), "set flag")
	req, err := buildSpawnRequest(plain, nil)
	c.NoError(err, "plain build")
	p, err := profile.Resolve(profile.Selection{})
	c.Require().NoError(err, "resolve profile")
	c.EqDeep(map[string]string{"openrouter": "acme"}, resolveCreateProviderKeys(req, nil, p.Keys),
		"an ordinary create sends the profile's keys")

	fork := newTestCreateCmd()
	c.Require().NoError(fork.Flags().Set("cwd", "/tmp"), "set flag")
	c.Require().NoError(fork.Flags().Set("fork-from", "c_src"), "set flag")
	req, err = buildSpawnRequest(fork, nil)
	c.Require().NoError(err, "fork build")
	c.Nil(resolveCreateProviderKeys(req, nil, p.Keys), "a fork sends no profile keys")

	forkKey := newTestCreateCmd()
	c.Require().NoError(forkKey.Flags().Set("cwd", "/tmp"), "set flag")
	c.Require().NoError(forkKey.Flags().Set("fork-from", "c_src"), "set flag")
	c.Require().NoError(forkKey.Flags().Set("key", "openrouter/personal"), "set flag")
	req, err = buildSpawnRequest(forkKey, nil)
	c.Require().NoError(err, "fork build with --key")
	c.EqDeep(map[string]string{"openrouter": "personal"}, resolveCreateProviderKeys(req, nil, p.Keys),
		"a fork's explicit --key is sent instead of the profile's")
}

// connectSpawnRequest preserves the tri-state ProviderKeys: nil stays absent,
// a non-nil map is a present message.
func TestConnectSpawnRequestCarriesProviderKeys(t *testing.T) {
	c := assert.NewAborting(t)
	absent := connectSpawnRequest(protocol.SpawnRequest{})
	c.Nil(absent.GetProviderKeys(), "nil stays absent")
	present := connectSpawnRequest(protocol.SpawnRequest{ProviderKeys: map[string]string{"openrouter": "acme"}})
	c.Require().NotNil(present.GetProviderKeys(), "non-nil is present")
	c.EqDiff(map[string]string{"openrouter": "acme"}, present.GetProviderKeys().GetKeys(), "keys")
}

// A spawn that names a parent (--parent) inherits its parent's provider-key
// selection and the daemon refuses an explicit selection there, so the client
// must never merge the profile's or preset's keys into a parented spawn.
func TestResolveCreateProviderKeysParentedSpawnSendsNoProfileKeys(t *testing.T) {
	c := assert.NewAborting(t)
	profileKeys := map[string]string{"openrouter": "profile", "anthropic": "work"}
	presetKeys := map[string]string{"anthropic": "seat"}

	got := resolveCreateProviderKeys(protocol.SpawnRequest{ParentChildID: "c_parent"}, presetKeys, profileKeys)
	c.Nil(got, "a parented spawn sends no profile or preset keys")

	got = resolveCreateProviderKeys(protocol.SpawnRequest{
		ParentChildID: "c_parent",
		ProviderKeys:  map[string]string{"openrouter": "explicit"},
	}, presetKeys, profileKeys)
	c.EqDeep(map[string]string{"openrouter": "explicit"}, got, "an explicit --key still rides for the daemon's refusal")
}

// ─── --mcp-servers: flag > preset > profile > absent ─────────────────────────

// TestResolveMCPServersChain pins create's MCP server set precedence. A preset
// that sets the field wins over the profile and leaves the request field
// ABSENT so the daemon applies the preset's own set as a chain link.
func TestResolveMCPServersChain(t *testing.T) {
	c := assert.NewAborting(t)
	flag := []string{"linear-*", "github"}
	presetNone := []string{}
	presetSome := []string{"work-*"}
	profileSet := []string{"npm"}

	got := resolveMCPServers(&flag, presetSome, true, &profileSet)
	c.EqDeep(flag, got, "--mcp-servers wins over the preset and the profile")

	got = resolveMCPServers(nil, presetSome, true, &profileSet)
	c.Nil(got, "a preset that sets the field leaves the request field absent")

	got = resolveMCPServers(nil, presetNone, true, &profileSet)
	c.Nil(got, "a preset that sets NONE also leaves the field absent")

	got = resolveMCPServers(nil, nil, false, &profileSet)
	c.EqDeep(profileSet, got, "the profile's set is sent when neither flag nor preset sets one")

	got = resolveMCPServers(nil, nil, false, nil)
	c.Nil(got, "nothing declared leaves the field absent")

	none := []string{}
	got = resolveMCPServers(&none, nil, false, &profileSet)
	c.Require().NotNil(got, "an explicit none must be sent, not dropped")
	c.Empty(got, "an explicit none is the empty set")
}

func TestParseCreateMCPServersFlag(t *testing.T) {
	c := assert.NewAborting(t)

	cmd := newTestCreateCmd()
	got, err := parseCreateMCPServersFlag(cmd)
	c.Require().NoError(err, "absent --mcp-servers")
	c.Nil(got, "an absent --mcp-servers must leave the field absent")

	for _, tc := range []struct {
		value string
		want  []string
	}{
		{"all", []string{"all"}},
		{"linear-*,github", []string{"linear-*", "github"}},
		{" linear-* , github ", []string{"linear-*", "github"}},
		{"none", []string{}},
	} {
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("mcp-servers", tc.value), "--mcp-servers %s", tc.value)
		got, err := parseCreateMCPServersFlag(cmd)
		c.Require().NoError(err, "--mcp-servers %s", tc.value)
		c.Require().NotNil(got, "--mcp-servers %s must be sent", tc.value)
		c.EqDeep(tc.want, *got, "--mcp-servers %s", tc.value)
	}

	for _, bad := range []string{"", "a**b", "none,all", "github,,npm"} {
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("mcp-servers", bad), "--mcp-servers %q", bad)
		_, err := parseCreateMCPServersFlag(cmd)
		c.Require().Error(err, "--mcp-servers %q = nil error", bad)
		c.StrContains(err.Error(), "--mcp-servers", "error = %v, want the flag named", err)
	}
}

// TestConnectSpawnRequestCarriesMCPServersTriState pins the wire: absent stays
// nil, an explicit empty set becomes a NON-NIL StringList with no items, and a
// set carries its items.
func TestConnectSpawnRequestCarriesMCPServersTriState(t *testing.T) {
	c := assert.NewAborting(t)

	absent := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp"})
	c.Nil(absent.GetMcpServers(), "an absent set must leave the wire field unset")

	none := []string{}
	empty := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp", MCPServers: none})
	c.Require().NotNil(empty.GetMcpServers(), "an explicit none must be a non-nil StringList")
	c.Empty(empty.GetMcpServers().GetItems(), "an explicit none carries no items")

	some := []string{"linear-*", "github"}
	full := connectSpawnRequest(protocol.SpawnRequest{Cwd: "/tmp", MCPServers: some})
	c.Require().NotNil(full.GetMcpServers(), "a set must be a non-nil StringList")
	c.EqDeep(some, full.GetMcpServers().GetItems(), "the set's items")
}

// TestCreateRegistersTheMCPServersFlag pins that the flag and its completion
// exist on create at all: a chain nothing can reach is not a feature.
func TestCreateRegistersTheMCPServersFlag(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newTestCreateCmd()
	c.Require().NotNil(cmd.Flags().Lookup("mcp-servers"), "create has no --mcp-servers flag")
	_, ok := cmd.GetFlagCompletionFunc("mcp-servers")
	c.True(ok, "no completion function registered for --mcp-servers")
}

// setScratchProfileMCPServers gives the scratch create profile a default
// mcp_servers value, keeping the rest of the profile intact.
func setScratchProfileMCPServers(t *testing.T, value string) {
	t.Helper()
	c := assert.NewAborting(t)
	set, err := profile.Load()
	c.Require().NoError(err, "profile.Load")
	p, ok := set.Get("scratch")
	c.Require().True(ok, "scratch profile")
	p.MCPServers = value
	set.Profiles["scratch"] = p
	c.Require().NoError(profile.Save(set), "profile.Save")
	resetProfileCache()
}

// TestRunCreateMCPServersPrecedence drives the real create request shaping over
// a scratch daemon: the flag wins, then the preset, then the profile.
func TestRunCreateMCPServersPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		flag      string
		profile   string
		preset    *[]string
		want      []string
		wantEmpty bool
	}{
		{"nothing declared leaves the field absent", "", "", nil, nil, false},
		{"profile only", "", "github", nil, []string{"github"}, false},
		{"flag beats profile", "linear-*", "github", nil, []string{"linear-*"}, false},
		{"flag all beats profile", "all", "github", nil, []string{"all"}, false},
		{"flag none beats profile", "none", "github", nil, nil, true},
		{"preset beats profile", "", "github", &[]string{"work-*"}, nil, false},
		{"flag beats preset", "linear-*", "github", &[]string{"work-*"}, []string{"linear-*"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			stub := &createStubControl{}
			if tc.preset != nil {
				stub.preset = presets.ToProto(presets.Record{
					Name: "seat", Kind: presets.KindFundi,
					MCPServers: append([]string{}, (*tc.preset)...),
				})
			}
			serveCreateStub(t, stub)
			if tc.profile != "" {
				setScratchProfileMCPServers(t, tc.profile)
			}
			argv := []string{"--detached", "--executors", "greyshift"}
			if tc.flag != "" {
				argv = append(argv, "--mcp-servers", tc.flag)
			}
			if tc.preset != nil {
				argv = append(argv, "--preset", "seat")
			}
			cmd := createCmdForRun(t, argv...)
			c.Require().NoError(runCreate(cmd, nil), "runCreate")
			c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
			got := stub.spawned.GetMcpServers()
			switch {
			case tc.wantEmpty:
				c.Require().NotNil(got, "an explicit none must be a non-nil StringList")
				c.Empty(got.GetItems(), "none carries no items")
			case tc.want == nil:
				c.Nil(got, "the field must stay absent")
			default:
				c.Require().NotNil(got, "a set must be a non-nil StringList")
				c.EqDeep(tc.want, got.GetItems(), "the set's items")
			}
		})
	}
}

// A declared --mcp-servers takes the direct path instead of opening the create
// form (the TUI has no MCP server row to carry it), and an explicit
// --interactive is refused rather than silently dropping the flag.
func TestCreateFormMCPRefusal(t *testing.T) {
	c := assert.NewCollecting(t)

	cmd := newCreateCmd()
	suppress, err := createFormMCPRefusal(cmd)
	c.NoError(err, "no --mcp-servers")
	c.False(suppress, "no --mcp-servers leaves the form decision alone")

	cmd = newCreateCmd()
	c.Require().NoError(cmd.Flags().Set("mcp-servers", "linear-*"))
	suppress, err = createFormMCPRefusal(cmd)
	c.NoError(err, "bare --mcp-servers")
	c.True(suppress, "a declared --mcp-servers must suppress the automatic form")

	cmd = newCreateCmd()
	c.Require().NoError(cmd.Flags().Set("mcp-servers", "linear-*"))
	c.Require().NoError(cmd.Flags().Set("interactive", "true"))
	_, err = createFormMCPRefusal(cmd)
	c.Error(err, "--mcp-servers with --interactive must be refused")
	c.StrContains(err.Error(), "--mcp-servers", "error names the flag: %v", err)
	c.StrContains(err.Error(), "--interactive", "error names --interactive: %v", err)
}

// TestCreateClaudeToolFlagsMapped pins --claude-mcp-servers and --claude-tools
// onto the built request and the Connect wire message, each tri-state: a flag
// never given sends nothing, "none" is a present empty list, "all" is the
// sentinel entry, and a comma list is those entries.
func TestCreateClaudeToolFlagsMapped(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, tc := range []struct {
		flag       string
		value      string
		wantAbsent bool
		want       []string
	}{
		{"claude-mcp-servers", "", true, nil},
		{"claude-mcp-servers", "none", false, []string{}},
		{"claude-mcp-servers", "all", false, []string{"all"}},
		{"claude-mcp-servers", " claude_docs , linear/docs ", false, []string{"claude_docs", "linear/docs"}},
		{"claude-tools", "", true, nil},
		{"claude-tools", "none", false, []string{}},
		{"claude-tools", "all", false, []string{"all"}},
		{"claude-tools", " Read , Bash ", false, []string{"Read", "Bash"}},
	} {
		isolateProfiles(t)
		resetProfileCache()
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
		c.Require().NoError(cmd.Flags().Set("kind", protocol.KindClaude))
		if !tc.wantAbsent {
			c.Require().NoError(cmd.Flags().Set(tc.flag, tc.value), "--%s %s", tc.flag, tc.value)
		}

		req, err := buildSpawnRequest(cmd, nil)
		c.Require().NoError(err, "--%s %q", tc.flag, tc.value)
		var gotReq *[]string
		var gotWire *rafikiv1.StringList
		if tc.flag == "claude-mcp-servers" {
			gotReq = req.ClaudeMCPServers
			gotWire = connectSpawnRequest(req).GetClaudeMcpServers()
		} else {
			gotReq = req.ClaudeTools
			gotWire = connectSpawnRequest(req).GetClaudeTools()
		}
		if tc.wantAbsent {
			c.Nil(gotReq, "--%s absent must leave the request field unset", tc.flag)
			c.Nil(gotWire, "--%s absent must leave the wire field unset", tc.flag)
			continue
		}
		c.Require().NotNil(gotReq, "--%s %q request field", tc.flag, tc.value)
		c.EqDeep(tc.want, *gotReq, "--%s %q request items", tc.flag, tc.value)
		c.Require().NotNil(gotWire, "--%s %q must be a non-nil StringList", tc.flag, tc.value)
		c.EqDeep(tc.want, gotWire.GetItems(), "--%s %q wire items", tc.flag, tc.value)
	}
}

// TestCreateClaudeToolFlagsRefuseBadValues pins that a blank value, an entry
// the daemon would reject and "all" mixed with names all fail before any dial,
// naming the flag that was wrong.
func TestCreateClaudeToolFlagsRefuseBadValues(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, tc := range []struct {
		flag, value string
	}{
		{"claude-mcp-servers", ""},
		{"claude-mcp-servers", "   "},
		{"claude-mcp-servers", "bad name"},
		{"claude-mcp-servers", "all,github"},
		{"claude-tools", ""},
		{"claude-tools", "Read Bash"},
		{"claude-tools", "all,Read"},
	} {
		isolateProfiles(t)
		resetProfileCache()
		cmd := newTestCreateCmd()
		c.Require().NoError(cmd.Flags().Set("cwd", "/tmp"))
		c.Require().NoError(cmd.Flags().Set("kind", protocol.KindClaude))
		c.Require().NoError(cmd.Flags().Set(tc.flag, tc.value))
		_, err := buildSpawnRequest(cmd, nil)
		c.Require().Error(err, "--%s %q = nil error", tc.flag, tc.value)
		c.StrContains(err.Error(), "--"+tc.flag, "error names the flag: %v", err)
	}
}

// TestCreateClaudeToolsRefusedForOtherKinds pins the client-side refusal in
// the brief's words, for every non-claude kind, and pins why it runs on the
// FINAL kind: a preset supplies the kind buildSpawnRequest cannot know.
func TestCreateClaudeToolsRefusedForOtherKinds(t *testing.T) {
	c := assert.NewCollecting(t)
	servers := []string{"all"}
	tools := []string{"all"}

	for _, kind := range []string{protocol.KindFundi, protocol.KindScript} {
		for _, tc := range []struct {
			name           string
			servers, tools *[]string
		}{
			{"claude-mcp-servers", &servers, nil},
			{"claude-tools", nil, &tools},
		} {
			err := claudeToolsRefusal(kind, tc.servers, tc.tools)
			c.Require().Error(err, "claudeToolsRefusal(%q, %s), want a refusal", kind, tc.name)
			c.StrContains(err.Error(), "applies only to claude agents", "refusal text for kind %q %s", kind, tc.name)
			c.StrContains(err.Error(), tc.name, "refusal names the flag for kind %q %s", kind, tc.name)
		}
	}
	c.NoError(claudeToolsRefusal(protocol.KindClaude, &servers, &tools), "claude accepts both")
	c.NoError(claudeToolsRefusal(protocol.KindFundi, nil, nil), "an absent flag must pass")
	none := []string{}
	c.Error(claudeToolsRefusal(protocol.KindFundi, &none, nil), "an explicit none is still a declaration")
}

// TestRunCreateClaudeToolFlags drives the real create request shaping over a
// scratch daemon: the flags reach the wire, absent leaves both unset even when
// the preset states them, and a non-claude kind is refused on the final kind
// a preset supplied.
func TestRunCreateClaudeToolFlagsReachTheDaemon(t *testing.T) {
	c := assert.NewAborting(t)

	// The flag rides to the daemon.
	stub := &createStubControl{}
	serveCreateStub(t, stub)
	cmd := createCmdForRun(t, "--detached", "--executor", "greyshift", "--kind", protocol.KindClaude,
		"--claude-mcp-servers", "claude_docs,linear/docs", "--claude-tools", "all")
	c.Require().NoError(runCreate(cmd, nil), "runCreate")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.EqDeep([]string{"claude_docs", "linear/docs"}, stub.spawned.GetClaudeMcpServers().GetItems(), "claude_mcp_servers")
	c.EqDeep([]string{"all"}, stub.spawned.GetClaudeTools().GetItems(), "claude_tools")

	// Absent flags send nothing: the daemon applies the preset's own values.
	stub = &createStubControl{preset: presets.ToProto(presets.Record{
		Name: "seat", Kind: presets.KindClaude, ClaudeTools: []string{"Bash"},
	})}
	serveCreateStub(t, stub)
	cmd = createCmdForRun(t, "--detached", "--executor", "greyshift", "--preset", "seat")
	c.Require().NoError(runCreate(cmd, nil), "runCreate with a claude preset")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.Nil(stub.spawned.GetClaudeMcpServers(), "an absent --claude-mcp-servers must leave the field unset")
	c.Nil(stub.spawned.GetClaudeTools(), "an absent --claude-tools must leave the field unset")

	// A fundi preset outranks --kind, and the final kind refuses the flags.
	stub = &createStubControl{preset: presets.ToProto(presets.Record{Name: "seat", Kind: presets.KindFundi})}
	serveCreateStub(t, stub)
	cmd = createCmdForRun(t, "--detached", "--executor", "greyshift", "--preset", "seat", "--claude-tools", "all")
	err := runCreate(cmd, nil)
	c.Require().Error(err, "a fundi preset must refuse --claude-tools")
	c.StrContains(err.Error(), "applies only to claude agents", "error = %v", err)
	c.Nil(stub.spawned, "a refused spawn must not reach the daemon")
}

// TestClaudeToolFlagsTakeTheDirectPath pins that the flags are shaping: a
// declared selection decides what to spawn, so create goes straight to
// spawning rather than asking in a form.
func TestClaudeToolFlagsTakeTheDirectPath(t *testing.T) {
	for _, argv := range [][]string{
		{"--claude-mcp-servers", "claude_docs"},
		{"--claude-tools", "none"},
	} {
		cmd, args := createCmdFor(t, argv...)
		assert.NewCollecting(t).False(wantsCreateForm(cmd, args, true), "%v should spawn directly, not open the form", argv)
	}
}

// With -i the same flags open the form and prefill the Claude's-own-tools
// row, so the form path carries what the caller declared rather than dropping
// it.
func TestCreateClaudeToolFlagsWithInteractiveOpenTheFormPrefilled(t *testing.T) {
	c := assert.NewAborting(t)
	for _, argv := range [][]string{
		{"-i", "--claude-mcp-servers", "claude_docs"},
		{"-i", "--claude-tools", "none"},
	} {
		cmd, args := createCmdFor(t, argv...)
		c.True(wantsCreateForm(cmd, args, true), "%v must open the form", argv)
	}

	servers := []string{"claude_docs", "linear"}
	tools := []string{}
	d := createFormDefaults(protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: "/tmp", ClaudeMCPServers: &servers, ClaudeTools: &tools,
	})
	c.Require().NotNil(d.ClaudeMCPServers, "the declared servers reach the form")
	c.EqDeep(servers, *d.ClaudeMCPServers, "servers unchanged")
	c.Require().NotNil(d.ClaudeTools, "the declared none reaches the form")
	c.Len(*d.ClaudeTools, 0, "a declared none carries no items")
	c.Nil(createFormDefaults(protocol.SpawnRequest{Kind: protocol.KindClaude}).ClaudeMCPServers,
		"an absent declaration stays absent")
}

// TestResolveCreateMCPServersForkOmitsProfileAndPresetSets pins F4: a fundi
// fork or switch sends only an explicit --mcp-servers, because the daemon
// copies the source's edited server set and a profile- or preset-derived choice
// would count as the caller stating that choice and drop that edit. Non-fork
// spawns, claude forks and script children keep their existing chains.
func TestResolveCreateMCPServersForkOmitsProfileAndPresetSets(t *testing.T) {
	c := assert.NewAborting(t)
	profileSet := []string{"github"}
	presetSet := []string{"work-*"}
	flag := []string{"linear-*"}
	none := []string{}
	for _, req := range []protocol.SpawnRequest{
		{Kind: protocol.KindFundi, ForkFrom: &protocol.ForkFrom{ChildID: "c_src"}},
		{Kind: protocol.KindFundi, FromTag: "point"},
	} {
		c.Nil(resolveCreateMCPServers(req, nil, nil, false, &profileSet), "a fundi fork sends no profile set")
		c.Nil(resolveCreateMCPServers(req, nil, presetSet, true, &profileSet), "a fundi fork sends no preset set")
		c.EqDeep(flag, resolveCreateMCPServers(req, &flag, presetSet, true, &profileSet), "an explicit flag rides the fork")
		got := resolveCreateMCPServers(req, &none, nil, false, &profileSet)
		c.Require().NotNil(got, "an explicit none rides the fork as present-empty")
		c.Empty(got, "none carries no items")
	}
	plain := protocol.SpawnRequest{Kind: protocol.KindFundi}
	c.EqDeep(profileSet, resolveCreateMCPServers(plain, nil, nil, false, &profileSet), "an ordinary spawn keeps the profile set")
	c.Nil(resolveCreateMCPServers(plain, nil, presetSet, true, &profileSet), "a preset's set leaves the field absent")
	c.EqDeep(flag, resolveCreateMCPServers(plain, &flag, presetSet, true, &profileSet), "the flag wins")
	claudeFork := protocol.SpawnRequest{Kind: protocol.KindClaude, ForkFrom: &protocol.ForkFrom{ChildID: "c_src"}}
	c.EqDeep(profileSet, resolveCreateMCPServers(claudeFork, nil, nil, false, &profileSet),
		"a claude fork keeps the profile set the daemon does not copy over")
	script := protocol.SpawnRequest{Kind: protocol.KindScript}
	c.Nil(resolveCreateMCPServers(script, nil, nil, false, &profileSet), "a script child sends no profile set")
}

// TestRunCreateForkSendsNoProfileMCPServers drives the real create request
// shaping: a profile with `mcp_servers` does not put those servers on a fundi
// fork's wire request, while an explicit --mcp-servers does.
func TestRunCreateForkSendsNoProfileMCPServers(t *testing.T) {
	c := assert.NewAborting(t)
	stub := &createStubControl{}
	serveCreateStub(t, stub)
	setScratchProfileMCPServers(t, "github")
	cmd := createCmdForRun(t, "--detached", "--executors", "greyshift", "--fork-from", "c_src")
	c.Require().NoError(runCreate(cmd, nil), "runCreate")
	c.Require().NotNil(stub.spawned, "no Spawn reached the daemon")
	c.Require().NotNil(stub.spawned.GetForkFrom(), "the fork rides the request")
	c.Nil(stub.spawned.GetMcpServers(), "a fork must not send the profile's mcp_servers as a stated choice")

	stub2 := &createStubControl{}
	serveCreateStub(t, stub2)
	setScratchProfileMCPServers(t, "github")
	cmd = createCmdForRun(t, "--detached", "--executors", "greyshift", "--fork-from", "c_src", "--mcp-servers", "linear-*")
	c.Require().NoError(runCreate(cmd, nil), "runCreate with --mcp-servers")
	c.Require().NotNil(stub2.spawned, "no Spawn reached the daemon")
	c.Require().NotNil(stub2.spawned.GetMcpServers(), "an explicit flag rides the fork")
	c.EqDeep([]string{"linear-*"}, stub2.spawned.GetMcpServers().GetItems(), "the explicit set")
}
