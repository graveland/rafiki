// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func createCmdFor(t *testing.T, argv ...string) (*cobra.Command, []string) {
	t.Helper()
	cmd := newCreateCmd()
	cmd.SetArgs(argv)
	assert.NewAborting(t).NoError(cmd.ParseFlags(argv), "parse %v", argv)
	return cmd, cmd.Flags().Args()
}

// Bare create is the one invocation with nothing to go on.
func TestBareCreateWantsTheForm(t *testing.T) {
	cmd, args := createCmdFor(t)
	assert.NewCollecting(t).True(wantsCreateForm(cmd, args, true), "bare create should open the form")
}

// Anything that SHAPES the child is a statement of intent, so create honours
// it rather than asking again.
func TestShapingFlagsSuppressTheForm(t *testing.T) {
	for _, argv := range [][]string{
		{"reviewer"},
		{"--model", "anthropic/claude-opus-5"},
		{"--kind", "claude"},
		{"--detached"},
		{"--cwd", "/tmp"},
		// --home decides WHERE the child runs, so it must spawn directly: the
		// form has no home row, and a shaping flag the form cannot carry would
		// be silently dropped.
		{"--home", "greyshift"},
		// --parent picks which agent this spawn descends from; the form has no
		// parent field, so it must spawn directly.
		{"--parent", "c_parent"},
	} {
		cmd, args := createCmdFor(t, argv...)
		assert.NewCollecting(t).False(wantsCreateForm(cmd, args, true), "%v should spawn directly, not open the form", argv)
	}
}

// -i forces the form even with a parent flag, so the form path refuses it
// rather than spawning without the parent.
func TestCreateFormRefusesParentFlag(t *testing.T) {
	c := assert.NewAborting(t)
	c.Error(createFormParentRefusal(protocol.SpawnRequest{ParentChildID: "c_parent"}), "--parent cannot use the form")
	c.NoError(createFormParentRefusal(protocol.SpawnRequest{}), "no parent is fine")
}

// A flag that says what happens AFTER the spawn is not a shaping flag.
func TestNonShapingFlagsStillOpenTheForm(t *testing.T) {
	cmd, args := createCmdFor(t, "--keep-on-exit")
	assert.NewCollecting(t).True(wantsCreateForm(cmd, args, true), "--keep-on-exit describes exit behaviour, not the child")
}

// -i forces the form even with shaping flags, which is how you get a PREFILLED
// form rather than no form at all.
func TestInteractiveForcesTheFormEvenWithFlags(t *testing.T) {
	cmd, args := createCmdFor(t, "-i", "--kind", "claude")
	assert.NewCollecting(t).True(wantsCreateForm(cmd, args, true), "-i should force the form")
}

// A form cannot render into a pipe, so a non-TTY always spawns directly --
// otherwise create in a script would hang on a screen nobody sees.
func TestNonTTYNeverOpensTheForm(t *testing.T) {
	for _, argv := range [][]string{{}, {"-i"}} {
		cmd, args := createCmdFor(t, argv...)
		assert.NewCollecting(t).False(wantsCreateForm(cmd, args, false), "%v opened the form with no terminal", argv)
	}
}

// Every name in shapingFlags must exist, or the guard silently stops guarding
// that flag: Lookup returns nil and the loop skips it.
func TestEveryShapingFlagExists(t *testing.T) {
	cmd := newCreateCmd()
	for _, name := range shapingFlags {
		assert.NewCollecting(t).NotNil(cmd.Flags().Lookup(name), "shapingFlags names %q, which create does not define", name)
	}
}

// --executor decides what child gets spawned and where, so it suppresses the
// form like any other shaping flag (reachable with the form only via -i).
func TestExecutorFlagSuppressesTheForm(t *testing.T) {
	cmd, args := createCmdFor(t, "--executor", "greyshift")
	assert.NewCollecting(t).False(wantsCreateForm(cmd, args, true), "--executor should spawn directly, not open the form")
}

// The session executor is a fundi-only offer. A launch-required kind can never
// be served by it (it never advertises LaunchKinds), so the form path must not
// stand one up there -- the exact gap the executor-selection plan's Task 6
// review called out.
func TestWantsSessionExecutor(t *testing.T) {
	for _, tc := range []struct {
		name            string
		selector, kind  string
		noLocalExecutor bool
		want            bool
		executorRef     string
	}{
		{"fundi with nothing else is the zero-config default", "", "fundi", false, true, ""},
		{"claude never gets the session executor", "", "claude", false, false, ""},
		{"an explicit selector opts out entirely", "owner=brent,env=prod", "fundi", false, false, ""},
		{"an explicit executor opts out entirely", "", "fundi", false, false, "greyshift"},
		{"--no-local-executor opts out entirely", "", "fundi", true, false, ""},
		{"an unknown kind gets nothing", "", "", false, false, ""},
	} {
		got := wantsSessionExecutor(tc.selector, tc.executorRef, tc.kind, tc.noLocalExecutor)
		assert.NewCollecting(t).Eq(tc.want, got, "%s: wantsSessionExecutor(%q, %q, %v) = %v, want", tc.name, tc.selector, tc.kind, tc.noLocalExecutor, got)
	}
}

// The form has no MCP server row, so the defaults must carry the profile's or
// preset's set or the form spawn would drop it and get every server.
func TestCreateFormDefaultsCarryTheMCPServersSet(t *testing.T) {
	c := assert.NewCollecting(t)
	none := []string{}
	got := createFormDefaults(protocol.SpawnRequest{Cwd: "/tmp/x", MCPServers: none})
	c.Require().NotNil(got.MCPServers, "a declared empty set must reach the form")
	c.Len(*got.MCPServers, 0, "none carries no items")

	named := []string{"github"}
	got = createFormDefaults(protocol.SpawnRequest{Cwd: "/tmp/x", MCPServers: named})
	c.Require().NotNil(got.MCPServers, "a declared set must reach the form")
	c.EqDeep([]string{"github"}, *got.MCPServers, "the set rides unchanged")

	got = createFormDefaults(protocol.SpawnRequest{Cwd: "/tmp/x"})
	c.Nil(got.MCPServers, "an absent declaration stays absent")
}

// The form must be prefilled with exactly what a bare create would have
// spawned -- the preset name included, so accepting the form spawns with it
// (create's own Long help). The model prefill stays empty under a preset:
// the daemon resolves the preset's model.
func TestCreateFormDefaultsCarryThePreset(t *testing.T) {
	c := assert.NewCollecting(t)
	got := createFormDefaults(protocol.SpawnRequest{
		Name: "scout", Kind: "fundi", Preset: "reviewer", ExecutorRef: "greyshift", Cwd: "/tmp/x",
	})
	c.Eq("reviewer", got.Preset, "Preset")
	c.False(got.Name != "scout" || got.Kind != "fundi" || got.Executor != "greyshift" || got.Cwd != "/tmp/x", "defaults wrong: %+v", got)
	c.Eq("", got.Model, "Model")
}

// `create -i --preset X` where X states a server set leaves the initial form's
// set absent so the daemon applies the preset; the cockpit's other forms
// (`n`, fork, switch) hold no preset, so the options must carry the profile's
// own set separately or they spawn with every server.
func TestCreateFormCockpitOptionsKeepThePresetSetSeparateFromTheProfile(t *testing.T) {
	c := assert.NewCollecting(t)
	isolateProfiles(t)
	c.Require().NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: "/tmp/create-mcp.sock", MCPServers: "none"},
	}}), "profile.Save")
	c.Require().NoError(profile.SavePointer("scratch"), "SavePointer")
	resetProfileCache()
	resolved, err := profile.Resolve(profile.Selection{})
	c.Require().NoError(err, "profile.Resolve")
	c.Eq("scratch", resolved.Name, "scratch profile")
	profileSet, err := profileMCPServerSet(resolved)
	c.Require().NoError(err, "profileMCPServerSet")
	c.Require().NotNil(profileSet, "the profile states none")
	c.Len(*profileSet, 0, "none carries no items")

	// What runCreate assembles for --preset seat when the preset states a set:
	// resolveMCPServers leaves the request's MCP servers absent.
	presetSet := resolveMCPServers(nil, []string{"work-*"}, true, profileSet)
	req := protocol.SpawnRequest{Cwd: "/tmp/x", Preset: "seat", MCPServers: presetSet}
	opts, err := createFormCockpitOptions(resolved, req, connectEndpoint{baseURL: "http://127.0.0.1:1"}, "auto", "")
	c.Require().NoError(err, "createFormCockpitOptions")
	c.Eq("seat", opts.CreateDefaults.Preset, "the preset rides the initial form")
	c.Nil(opts.CreateDefaults.MCPServers, "the preset's set stays absent on the initial form")
	c.Require().NotNil(opts.ProfileMCPServers, "the profile's none must reach the cockpit")
	c.Len(*opts.ProfileMCPServers, 0, "none carries no items")

	// With no preset the profile's none is the initial form's set too.
	req = protocol.SpawnRequest{Cwd: "/tmp/x", MCPServers: resolveMCPServers(nil, nil, false, profileSet)}
	opts, err = createFormCockpitOptions(resolved, req, connectEndpoint{baseURL: "http://127.0.0.1:1"}, "auto", "")
	c.Require().NoError(err, "createFormCockpitOptions")
	c.Require().NotNil(opts.CreateDefaults.MCPServers, "the profile none reaches the initial form")
	c.Len(*opts.CreateDefaults.MCPServers, 0, "none carries no items")
	c.Require().NotNil(opts.ProfileMCPServers, "the profile's none reaches the cockpit")
	c.Len(*opts.ProfileMCPServers, 0, "none carries no items")
}
