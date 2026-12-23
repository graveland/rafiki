// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/insightstypes"
	"go.graveland.dev/rafiki/pkg/profile"

	"github.com/multigres/testkit/assert"
)

// seedRemoteProfile isolates profile state for the test and seeds a single
// remote profile pointed at url, with token as its credential (empty means
// no token file is written at all).
func seedRemoteProfile(t *testing.T, name, url, token string) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		name: {Name: name, URL: url},
	}}), "Save")
	if token != "" {
		c.NoError(profile.WriteToken(name, token), "WriteToken")
	}
	c.NoError(profile.SavePointer(name), "SavePointer")
}

// seedLocalProfile is seedRemoteProfile's socket-based counterpart.
func seedLocalProfile(t *testing.T, name, socket string) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		name: {Name: name, Socket: socket},
	}}), "Save")
	c.NoError(profile.SavePointer(name), "SavePointer")
}

// The cache is the only part of this path testable without a live daemon: the
// fetch itself needs a Connect server. What matters here is that a cached
// answer is served without one, and that a drop forces a refetch.
func TestChildCompletionServesFromCache(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://example.invalid", "t")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	want := []completionChild{{ChildID: "c_1", Name: "alpha", Status: "idle"}}
	cacheWrite("children", completionEndpointKey(nil), want)

	got := completionChildrenCached(nil, childCacheTTL)
	assert.NewAborting(t).False(len(got) != 1 || got[0].Name != "alpha", "got %+v, want the cached row", got)
}

func TestDropChildCompletionCacheForcesARefetch(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://example.invalid", "t")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	cacheWrite("children", completionEndpointKey(nil), []completionChild{{Name: "alpha"}})
	dropChildCompletionCache(nil)

	assert.NewCollecting(t).Empty(completionChildrenCached(nil, childCacheTTL), "got")
}

// An unreachable daemon must yield no candidates, never an error or an exit.
func TestChildCompletionOnAnUnreachableDaemonIsEmpty(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://127.0.0.1:1", "t")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	done := make(chan []completionChild, 1)
	go func() { done <- completionChildren(nil) }()
	select {
	case got := <-done:
		assert.NewCollecting(t).Empty(got, "got")
	case <-time.After(5 * time.Second):
		t.Fatal("completion blocked the shell for 5s; it must bound its own deadline")
	}
}

// The completion key follows the resolved PROFILE, not an env var: the old
// bug this task closes was a helper reading only --socket and never
// consulting RAFIKI_URL, so a remote operator got no candidates at all,
// silently. Now the key is the profile's URL when it names a remote, and a
// "unix:"-prefixed socket path when it names a local daemon.
func TestCompletionEndpointKeyFollowsTheProfile(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://daemon.example", "t")
	assert.NewCollecting(t).Eq("https://daemon.example", completionEndpointKey(nil), "key")

	seedLocalProfile(t, "work", "/tmp/work-scratch/controller.sock")
	if got := completionEndpointKey(nil); !strings.HasPrefix(got, "unix:") {
		t.Errorf("key = %q, want a unix: key for a local (socket) profile", got)
	}
}

// A -P profile override must move the cache KEY with it — the key names the
// endpoint the answer came from, and a command pointed at a scratch daemon's
// profile must not read, write or drop the default profile's entries. The key
// must also equal the identity the endpoint resolver answers, so reads,
// writes and drops can never drift from what is actually dialed.
func TestCompletionKeyFollowsTheProfileOverride(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateProfiles(t)
	resetProfileCache()
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	c.Require().NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"default": {Name: "default", Socket: "/tmp/default-scratch/controller.sock"},
		"scratch": {Name: "scratch", Socket: "/tmp/scratch-1/rafiki/controller.sock"},
	}}), "Save")
	c.Require().NoError(profile.SavePointer("default"), "SavePointer")

	cmd := &cobra.Command{}
	cmd.Flags().StringP("profile", "P", "", "")
	c.Require().NoError(cmd.Flags().Set("profile", "scratch"))

	want := "unix:/tmp/scratch-1/rafiki/controller.sock"
	c.Eq(want, completionEndpointKey(cmd), "key")
	c.NotEq("unix:/tmp/default-scratch/controller.sock", completionEndpointKey(cmd), "key")

	ep, err := newConnectEndpoint(cmd)
	c.Require().NoError(err, "newConnectEndpoint")
	c.Eq(completionEndpointKey(cmd), ep.identity, "endpoint identity")
}

// A remote endpoint with no token cannot succeed. It must be a miss, not the
// error newConnectEndpoint returns for interactive callers.
func TestChildCompletionWithoutATokenIsEmpty(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://example.invalid", "")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	assert.NewCollecting(t).Empty(completionChildren(nil), "got")
}

// ─── Task 5.1: the completion sweep ───────────────────────────────────────────

// seedCompletionCache writes names straight into a cache entry for kind, so a
// completer can be exercised without a live daemon (the fetch itself needs
// one; see TestChildCompletionOnAnUnreachableDaemonIsEmpty for that path).
func seedCompletionCache(t *testing.T, kind string, names any) {
	t.Helper()
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	cacheWrite(kind, completionEndpointKey(nil), names)
}

// seedChildrenCompletionCache seeds the children cache with two rows and
// returns the completer's expected id/name universe.
func seedChildrenCompletionCache(t *testing.T) {
	t.Helper()
	seedCompletionCache(t, "children", []completionChild{
		{ChildID: "c_01HXABC", Name: "alpha", Status: "idle"},
		{ChildID: "c_02HXDEF", Name: "beta", Status: "exited"},
	})
}

func TestCompleteStatusOffersChildren(t *testing.T) {
	c := assert.NewCollecting(t)
	seedRemoteProfile(t, "personal", "https://example.invalid", "t")
	seedChildrenCompletionCache(t)

	cmd := newStatusCmd()
	c.Require().NotNil(cmd.ValidArgsFunction, "ValidArgsFunction not set — `rafiki status <TAB>` completes nothing")
	got, directive := cmd.ValidArgsFunction(cmd, nil, "")
	c.Eq(cobra.ShellCompDirectiveNoFileComp, directive, "directive")
	for _, want := range []string{"c_01HXABC", "alpha", "beta"} {
		c.True(containsCandidate(got, want), "candidates %v missing %q", got, want)
	}
	if got, _ := cmd.ValidArgsFunction(cmd, []string{"alpha"}, ""); len(got) != 0 {
		t.Errorf("past the single target got %v, want none", got)
	}
	// The arg signature the completion promises: one OPTIONAL target. NoArgs
	// would make the offered candidates unusable; more than one is rejected.
	c.NoError(cmd.Args(cmd, nil), "zero args rejected")
	c.NoError(cmd.Args(cmd, []string{"alpha"}), "one arg rejected")
	c.Error(cmd.Args(cmd, []string{"alpha", "beta"}), "two args accepted; status takes at most one target")
}

func TestCompleteSkillsNamespaced(t *testing.T) {
	c := assert.NewCollecting(t)
	seedRemoteProfile(t, "personal", "https://example.invalid", "t")
	seedCompletionCache(t, "skills", []completionSkill{
		{Namespace: "rafiki", Name: "commit-style"},
		{Namespace: "acme", Name: "deploy"},
	})

	if got := completeSkills(nil, ""); !containsCandidate(got, "rafiki:commit-style") || !containsCandidate(got, "acme:deploy") {
		t.Errorf("bare TAB got %v, want every qualified ns:name ref", got)
	}
	// A bare prefix names the skill: the candidate is still the qualified ref,
	// since splitQualified resolves a colonless arg against the default
	// namespace only.
	got := completeSkills(nil, "com")
	c.False(len(got) != 1 || got[0] != "rafiki:commit-style", "completeSkills(nil, %q) = %v, want [rafiki:commit-style]", "com", got)
	// A colon fixes the namespace; past it only the qualified form matches.
	got = completeSkills(nil, "rafiki:co")
	c.False(len(got) != 1 || got[0] != "rafiki:commit-style", "completeSkills(nil, %q) = %v, want [rafiki:commit-style]", "rafiki:co", got)
	// The namespace alone is a prefix of the qualified ref.
	got = completeSkills(nil, "acme")
	c.False(len(got) != 1 || got[0] != "acme:deploy", "completeSkills(nil, %q) = %v, want [acme:deploy]", "acme", got)
	// A colon-prefixed query never falls back to bare names — it would offer
	// unrelated namespaces' skills past a fixed namespace.
	if got := completeSkills(nil, "nope:"); len(got) != 0 {
		t.Errorf("completeSkills(nil, %q) = %v, want none", "nope:", got)
	}
}

func TestCompleteUsers(t *testing.T) {
	c := assert.NewCollecting(t)
	seedRemoteProfile(t, "personal", "https://example.invalid", "t")
	seedCompletionCache(t, "users", []string{"brent", "alice"})

	got := completeUsers(nil, "")
	c.False(len(got) != 2 || got[0] != "alice" || got[1] != "brent", "completeUsers(nil, \"\") = %v, want [alice brent]", got)
	got = completeUsers(nil, "br")
	c.False(len(got) != 1 || got[0] != "brent", "completeUsers(nil, \"br\") = %v, want [brent]", got)
	if got := completeUsers(nil, "z"); len(got) != 0 {
		t.Errorf("completeUsers(nil, \"z\") = %v, want none", got)
	}
}

// TestUserCompletionFetchesFromListUsers pins the fetch path behind the
// cache: on a miss the completer reads ListUsers over Connect — the same RPC
// `rafiki user list` reads, through the same endpoint resolver every other
// completion helper uses. It used to dial the framed control plane, which
// ignored RAFIKI_URL entirely.
func TestUserCompletionFetchesFromListUsers(t *testing.T) {
	stub := &userStubControl{rows: sampleUserRows()}
	serveUserScratch(t, stub, "rfk_tok")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	got := completeUsers(nil, "al")
	assert.NewAborting(t).False(len(got) != 1 || got[0] != "alice", "completeUsers(nil, \"al\") = %v, want [alice] straight from ListUsers", got)
	if req := stub.lastList(); req == nil || req.Msg.GetIncludeDeleted() {
		t.Fatal("the completion must list ACTIVE users only (the rm candidates)")
	}
}

// A remote profile with no token cannot succeed. It must be a miss, not an
// exit — the same contract the children completer pins.
func TestUserCompletionWithoutATokenIsEmpty(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://example.invalid", "")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	assert.NewCollecting(t).Empty(completeUsers(nil, ""), "got")
}

// An unreachable daemon must yield no candidates, never an error or an exit,
// and must not block the shell past the completer's own deadline.
func TestUserCompletionOnAnUnreachableDaemonIsEmpty(t *testing.T) {
	seedRemoteProfile(t, "personal", "https://127.0.0.1:1", "t")
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	done := make(chan []string, 1)
	go func() { done <- completeUsers(nil, "") }()
	select {
	case got := <-done:
		assert.NewCollecting(t).Empty(got, "got")
	case <-time.After(5 * time.Second):
		t.Fatal("user completion blocked the shell for 5s; it must bound its own deadline")
	}
}

func TestCompleteClaudeModel(t *testing.T) {
	c := assert.NewCollecting(t)
	seedRemoteProfile(t, "personal", "https://example.invalid", "t")
	seedCompletionCache(t, "models-claude", []string{
		"claude-sonnet-5", "claude-opus-4-6", "glm-5.3-flash",
	})

	got := completeModel(nil, "claude", "")
	c.Require().Len(got, 3, "completeModel(nil, claude, \"\") = %v, want all three ids", got)
	got = completeModel(nil, "claude", "clau")
	c.False(len(got) != 2 || got[0] != "claude-opus-4-6" || got[1] != "claude-sonnet-5", "completeModel(nil, claude, \"clau\") = %v, want the two claude ids", got)
}

// TestEnumCompletions pins every FixedCompletions registration Task 5.1
// added: the offered set, and that file completion is suppressed. Driving the
// real registered func (GetFlagCompletionFunc) rather than the local slice
// means a registration that never lands, or lands on a renamed flag, fails
// here instead of silently offering nothing.
func TestEnumCompletions(t *testing.T) {
	cases := []struct {
		name string
		cmd  func() *cobra.Command
		flag string
		want []string
	}{
		{"conversations stats --path", newConversationsStatsCmd, "path", []string{"proxy", "direct"}},
		{"conversations search --path", newConversationsSearchCmd, "path", []string{"proxy", "direct"}},
		{"list --status", newListCmd, "status",
			[]string{"spawning", "idle", "streaming", "running", "tool_running", "compacting", "maintenance", "batch_wait", "blocked_ui", "shutting_down", "exited"}},
		{"tasks --status", newTasksCmd, "status",
			[]string{"pending", "in_progress", "blocked", "completed", "failed", "orphaned", "dropped"}},
		{"executor enroll --isolation", newExecutorEnrollCmd, "isolation",
			[]string{"none", "container", "vm"}},
		{"executor enroll --workspace-mode", newExecutorEnrollCmd, "workspace-mode",
			[]string{"ephemeral", "pinned"}},
		{"executor create --isolation", newExecutorCreateCmd, "isolation",
			[]string{"none", "container", "vm"}},
		{"executor create --workspace-mode", newExecutorCreateCmd, "workspace-mode",
			[]string{"ephemeral", "pinned"}},
		{"claude --passthrough-auth", newClaudeCmd, "passthrough-auth",
			[]string{string(passthroughAuto), string(passthroughOn), string(passthroughOff)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			cmd := tc.cmd()
			fn, ok := cmd.GetFlagCompletionFunc(tc.flag)
			c.Require().True(ok, "no completion registered for --%s", tc.flag)
			got, directive := fn(cmd, nil, "")
			c.Eq(cobra.ShellCompDirectiveNoFileComp, directive, "directive")
			c.Require().Len(got, len(tc.want), "got %v, want %v", got, tc.want)
			for _, w := range tc.want {
				c.True(containsCandidate(got, w), "got %v, missing %q", got, w)
			}
		})
	}
}

// The catalogue-query names complete from the static insightstypes list --
// never a daemon round trip -- because TestCatalogueMatchesSharedQueryNames
// holds that list in step with pkg/insights' registry. This test drives the
// REAL ValidArgsFunction so a rename or a dropped registration fails here
// instead of silently offering nothing (the failure class the __complete
// probe in the original bug report showed).
func TestCompleteQueryNames(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newConversationsQueryCmd()
	c.Require().NotNil(cmd.ValidArgsFunction, "ValidArgsFunction not set — `rafiki conversations query <TAB>` completes nothing")
	got, directive := cmd.ValidArgsFunction(cmd, nil, "")
	c.Eq(cobra.ShellCompDirectiveNoFileComp, directive, "directive")
	c.Require().Len(got, len(insightstypes.QueryNames), "got %v, want all %v", got, insightstypes.QueryNames)
	for _, want := range insightstypes.QueryNames {
		c.True(containsCandidate(got, want), "got %v, missing %q", got, want)
	}
	got, _ = cmd.ValidArgsFunction(cmd, nil, "co")
	c.False(len(got) != 1 || !containsCandidate(got, "coverage"), "prefix 'co' got %v, want [coverage]", got)
	got, _ = cmd.ValidArgsFunction(cmd, nil, "c")
	c.False(len(got) != 2 || !containsCandidate(got, "classes") || !containsCandidate(got, "coverage"), "prefix 'c' got %v, want [classes coverage]", got)
	if got, _ := cmd.ValidArgsFunction(cmd, nil, "z"); len(got) != 0 {
		t.Errorf("prefix 'z' got %v, want none", got)
	}
	// The verb takes exactly one name; past it there is nothing to offer.
	if got, _ := cmd.ValidArgsFunction(cmd, []string{"tools"}, ""); len(got) != 0 {
		t.Errorf("past the single target got %v, want none", got)
	}
}

func containsCandidate(candidates []string, want string) bool {
	for _, c := range candidates {
		if c == want {
			return true
		}
	}
	return false
}

// completionKeyControl answers ListProviderKeys for the provider-key
// completion tests on a real profile socket, the endpoint resolver every
// completion helper goes through.
type completionKeyControl struct {
	rafikiv1connect.UnimplementedControlHandler
	res *rafikiv1.ListProviderKeysResponse
}

func (f *completionKeyControl) ListProviderKeys(context.Context, *connect.Request[rafikiv1.ListProviderKeysRequest]) (*connect.Response[rafikiv1.ListProviderKeysResponse], error) {
	return connect.NewResponse(f.res), nil
}

func seedProviderKeyCompletion(t *testing.T, res *rafikiv1.ListProviderKeysResponse) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "cmpk")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")
	routePath, handler := rafikiv1connect.NewControlHandler(&completionKeyControl{res: res})
	serveConnectOnUnixSocket(t, sock, routePath, handler)
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
}

// Provider key completion offers <provider>/<name> refs through
// newConnectEndpoint, and --key also offers <provider>/central for the
// providers with a central key. A prefix filters; a failure yields nothing.
func TestCompleteProviderKeyRefs(t *testing.T) {
	c := assert.NewCollecting(t)
	seedProviderKeyCompletion(t, &rafikiv1.ListProviderKeysResponse{
		Rows: []*rafikiv1.ProviderKeyRow{
			{Provider: "openrouter", Name: "acme"},
			{Provider: "anthropic", Name: "work"},
		},
		CentralProviders: []string{"openrouter"},
	})

	cmd := &cobra.Command{}
	got := completeProviderKeyRefs(cmd, "", false)
	c.EqDeep([]string{"anthropic/work", "openrouter/acme"}, got, "stored refs")

	got = completeProviderKeyRefs(cmd, "", true)
	c.EqDeep([]string{"anthropic/work", "openrouter/acme", "openrouter/central"}, got, "with central")

	got = completeProviderKeyRefs(cmd, "openr", true)
	c.EqDeep([]string{"openrouter/acme", "openrouter/central"}, got, "prefix filter")

	flagCands, directive := completeKeyFlag(cmd, nil, "")
	c.Eq(cobra.ShellCompDirectiveNoFileComp, directive, "flag directive")
	c.EqDeep([]string{"anthropic/work", "openrouter/acme", "openrouter/central"}, flagCands, "flag candidates")

	posCands, directive := completeStoredProviderKeyRefs(cmd, nil, "")
	c.Eq(cobra.ShellCompDirectiveNoFileComp, directive, "positional directive")
	c.EqDeep([]string{"anthropic/work", "openrouter/acme"}, posCands, "positional candidates exclude central")
	none, _ := completeStoredProviderKeyRefs(cmd, []string{"openrouter/acme"}, "")
	c.Eq(0, len(none), "past the first arg there is nothing to offer")
}

// seedMCPServerCompletion isolates the profile state and serves one
// ListMcpDefinitions answer on the scratch profile's socket.
func seedMCPServerCompletion(t *testing.T, rows []*rafikiv1.McpDefinitionRow, central []*rafikiv1.McpCentralEntry) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "cmpm")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")
	routePath, handler := rafikiv1connect.NewControlHandler(&fakeMCPDefs{rows: rows, central: central})
	serveConnectOnUnixSocket(t, sock, routePath, handler)
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
}

// TestCompleteMCPServerNames pins the MCP server completion: definition and
// central entry names through newConnectEndpoint, deduplicated, sorted, with a
// comma list completing its last element; an unreachable daemon yields nothing
// and never blocks the shell.
func TestCompleteMCPServerNames(t *testing.T) {
	c := assert.NewCollecting(t)
	seedMCPServerCompletion(t,
		[]*rafikiv1.McpDefinitionRow{
			{Definition: &rafikiv1.McpDefinition{Name: "linear-acme"}},
			{Definition: &rafikiv1.McpDefinition{Name: "hesabu"}},
		},
		[]*rafikiv1.McpCentralEntry{{Name: "github"}, {Name: "hesabu"}})

	cmd := &cobra.Command{}
	c.EqDeep([]string{"github", "hesabu", "linear-acme"}, completionMCPServers(cmd, true),
		"definition and central names, once each, sorted")
	c.EqDeep([]string{"hesabu", "linear-acme"}, completionMCPServers(cmd, false),
		"definitions only")

	cands, directive := completeMCPServersFlag(cmd, nil, "")
	c.Eq(cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveNoSpace, directive, "flag directive")
	c.EqDeep([]string{"github", "hesabu", "linear-acme"}, cands, "flag candidates")

	cands, _ = completeMCPServersFlag(cmd, nil, "hesabu,lin")
	c.EqDeep([]string{"hesabu,linear-acme"}, cands, "the comma head is kept and the last element completed")

	defs, _ := completeMCPDefinitionNames(cmd, nil, "li")
	c.EqDeep([]string{"linear-acme"}, defs, "definition completion excludes central entries")

	names, _ := completeMCPServerNames(cmd, nil, "git")
	c.EqDeep([]string{"github"}, names, "login/logout completion includes central entries")

	withConfig := &cobra.Command{}
	withConfig.Flags().String("mcp-config", "", "")
	c.Require().NoError(withConfig.Flags().Set("mcp-config", "/tmp/elsewhere.json"))
	none, _ := completeMCPServerNames(withConfig, nil, "")
	c.Empty(none, "a --mcp-config file's entries are daemon-side, so nothing is offered")

	// Every --mcp-servers flag is wired to the completion.
	for name, cm := range map[string]*cobra.Command{
		"create":      newTestCreateCmd(),
		"preset put":  newPresetPutCmd(),
		"profile add": newProfileAddCmd(),
		"profile set": newProfileSetCmd(),
	} {
		_, ok := cm.GetFlagCompletionFunc("mcp-servers")
		c.True(ok, "%s has no completion function for --mcp-servers", name)
	}

	// An unreachable daemon yields no candidates, never an error or a block.
	seedRemoteProfile(t, "personal", "https://127.0.0.1:1", "t")
	done := make(chan []string, 1)
	go func() { done <- completionMCPServers(nil, true) }()
	select {
	case got := <-done:
		c.Empty(got, "an unreachable daemon yields no candidates")
	case <-time.After(5 * time.Second):
		t.Fatal("MCP completion blocked the shell for 5s; it must bound its own deadline")
	}
}
