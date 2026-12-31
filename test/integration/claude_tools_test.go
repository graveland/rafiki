// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end proof that a claude child launches with the Claude Code servers
// and built-in tools it was chosen: the daemon lists the machine through the
// fakeclaude fixture, resolves the selection into argv flags, and launches the
// child with them. Only a real daemon subprocess launching a real child
// process proves the whole path from Spawn to the fixture's argv.

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/claudetools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// claudeToolsTempDir returns a fresh temp dir resolved through any symlinks,
// so the fixture's os.Getwd (which reports the real path on macOS) matches the
// cwd the daemon was handed.
func claudeToolsTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if real, err := filepath.EvalSymlinks(dir); err == nil {
		return real
	}
	return dir
}

// claudeToolsChildLaunch reports whether a fakeclaude event is the child's own
// launch; a claudetools.List run is recorded as a "listing" event instead.
func claudeToolsChildLaunch(e fakeEvent) bool {
	return e.Event == "launch"
}

// claudeToolsLaunch waits for the fixture to record the child's launch in cwd
// and returns its argv.
func claudeToolsLaunch(t *testing.T, events, cwd string) []string {
	t.Helper()
	ev := waitFakeEvent(t, events, "launch the claude child in "+cwd, func(e fakeEvent) bool {
		return claudeToolsChildLaunch(e) && e.Cwd == cwd
	})
	return ev.Argv
}

func claudeToolsArgvValue(t *testing.T, argv []string, flag string) string {
	t.Helper()
	for i, a := range argv {
		if a == flag && i+1 < len(argv) {
			return argv[i+1]
		}
		if v, ok := strings.CutPrefix(a, flag+"="); ok {
			return v
		}
	}
	t.Fatalf("argv %v has no %s", argv, flag)
	return ""
}

func claudeToolsHasFlag(argv []string, flag string) bool {
	for _, a := range argv {
		if a == flag || strings.HasPrefix(a, flag+"=") {
			return true
		}
	}
	return false
}

// claudeToolsDeny is the --disallowedTools list as a set.
func claudeToolsDeny(argv []string) map[string]bool {
	out := map[string]bool{}
	raw := claudeToolsArgvValueInstance(argv, "--disallowedTools")
	if raw == "" {
		return out
	}
	for _, name := range strings.Split(raw, ",") {
		out[strings.TrimSpace(name)] = true
	}
	return out
}

func claudeToolsArgvValueInstance(argv []string, flag string) string {
	for i, a := range argv {
		if a == flag && i+1 < len(argv) {
			return argv[i+1]
		}
		if v, ok := strings.CutPrefix(a, flag+"="); ok {
			return v
		}
	}
	return ""
}

// TestClaudeToolsTopLevelChildGetsClaudeDocsAndDeniesLinear pins the default
// for a top-level child: it lists the machine, keeps claude_docs (the default
// server) and denies every server it was not given.
func TestClaudeToolsTopLevelChildGetsClaudeDocsAndDeniesLinear(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, events := claudeDeliveryDaemon(t)
	client := d.control(t)
	cwd := claudeToolsTempDir(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:       cwd,
		NoSession: true,
		Kind:      protocol.KindClaude,
		Model:     "anthropic/sonnet-latest",
	}))
	ck.NoError(err, "spawn claude child")
	childID := resp.Msg.GetChildId()
	ck.NotEq("", childID, "spawn returned no child id")

	argv := claudeToolsLaunch(t, events, cwd)
	ck.False(claudeToolsHasFlag(argv, "--strict-mcp-config"),
		"a partial selection must not be strict: argv = %v", argv)
	ck.Eq(strings.Join(claudetools.DefaultTools(false), ","), claudeToolsArgvValue(t, argv, "--tools"),
		"the default built-in tools in native workspace mode")
	deny := claudeToolsDeny(argv)
	ck.True(deny["mcp__claude_ai_Linear"], "Linear must be denied: argv = %v", argv)
	ck.False(deny["mcp__claude_ai_Claude_Docs"], "claude_docs must be kept: argv = %v", argv)

	// The resolved selection is stored on the row the cockpit reads.
	summary := getChild(t, client, childID)
	ck.Require().NotNil(summary.GetClaudeMcpServers(), "the row carries claude_mcp_servers")
	ck.EqDiff([]string{"claude_docs"}, summary.GetClaudeMcpServers().GetItems(), "stored claude_mcp_servers")
	ck.Require().NotNil(summary.GetClaudeTools(), "the row carries claude_tools")
	ck.EqDiff(claudetools.DefaultTools(false), summary.GetClaudeTools().GetItems(), "stored claude_tools")
}

// TestClaudeToolsPartialSelectionDeniesOtherLinearTools pins a server/tool
// entry: only the chosen Linear tool stays, every other Linear tool is denied
// by name, and the unselected claude_docs server is denied whole.
func TestClaudeToolsPartialSelectionDeniesOtherLinearTools(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, events := claudeDeliveryDaemon(t)
	client := d.control(t)
	cwd := claudeToolsTempDir(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:              cwd,
		NoSession:        true,
		Kind:             protocol.KindClaude,
		Model:            "anthropic/sonnet-latest",
		ClaudeMcpServers: &rafikiv1.StringList{Items: []string{"linear/get_issue"}},
	}))
	ck.NoError(err, "spawn claude child")
	ck.NotEq("", resp.Msg.GetChildId(), "spawn returned no child id")

	argv := claudeToolsLaunch(t, events, cwd)
	deny := claudeToolsDeny(argv)
	ck.True(deny["mcp__claude_ai_Claude_Docs"], "claude_docs was not selected and must be denied: argv = %v", argv)
	ck.True(deny["mcp__claude_ai_Linear__list_issues"], "the other Linear tools must be denied: argv = %v", argv)
	ck.True(deny["mcp__claude_ai_Linear__create_issue"], "the other Linear tools must be denied: argv = %v", argv)
	ck.False(deny["mcp__claude_ai_Linear__get_issue"], "the chosen Linear tool must stay: argv = %v", argv)

	summary := getChild(t, client, resp.Msg.GetChildId())
	ck.Require().NotNil(summary.GetClaudeMcpServers(), "the row carries claude_mcp_servers")
	ck.EqDiff([]string{"linear/get_issue"}, summary.GetClaudeMcpServers().GetItems(), "stored claude_mcp_servers")
}

// TestClaudeToolsSubagentLaunchesStrict pins a subagent's default: no Claude
// Code MCP server at all, launched as --strict-mcp-config, with no listing
// needed to know it.
func TestClaudeToolsSubagentLaunchesStrict(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, events := claudeDeliveryDaemon(t)
	client := d.control(t)
	parentCwd := claudeToolsTempDir(t)
	childCwd := claudeToolsTempDir(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	parent, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:       parentCwd,
		NoSession: true,
		Kind:      protocol.KindClaude,
		Model:     "anthropic/sonnet-latest",
	}))
	ck.NoError(err, "spawn the parent claude child")
	claudeToolsLaunch(t, events, parentCwd)

	child, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:           childCwd,
		NoSession:     true,
		Kind:          protocol.KindClaude,
		Model:         "anthropic/sonnet-latest",
		ParentChildId: parent.Msg.GetChildId(),
	}))
	ck.NoError(err, "spawn the claude subagent")
	argv := claudeToolsLaunch(t, events, childCwd)
	ck.True(claudeToolsHasFlag(argv, "--strict-mcp-config"),
		"a subagent with no Claude Code servers must be strict: argv = %v", argv)
	ck.Eq(strings.Join(claudetools.DefaultTools(false), ","), claudeToolsArgvValue(t, argv, "--tools"),
		"the subagent's default built-in tools in native workspace mode")
	for name := range claudeToolsDeny(argv) {
		ck.False(strings.HasPrefix(name, "mcp__"), "a strict subagent denies no server by name: argv = %v", argv)
	}

	// No listing ran for the subagent: its server list needs no inventory.
	for _, e := range fakeEvents(t, events) {
		if e.Event != "listing" || e.Cwd != childCwd {
			continue
		}
		t.Fatalf("a subagent with no Claude Code servers ran a listing: argv = %v", e.Argv)
	}

	summary := getChild(t, client, child.Msg.GetChildId())
	ck.Require().NotNil(summary.GetClaudeMcpServers(), "the subagent row carries claude_mcp_servers")
	ck.Len(summary.GetClaudeMcpServers().GetItems(), 0, "a subagent's stored claude_mcp_servers is an explicit empty list")
}

// TestClaudeToolsListRefusesAnotherUser pins the listing's owner boundary end
// to end: the owner lists what Claude Code loads for its own child, and another
// user is refused before any listing runs.
func TestClaudeToolsListRefusesAnotherUser(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, _ := claudeDeliveryDaemon(t)
	client := d.connectClient()

	tokenA := d.createMCPUser(t)
	tokenB := d.createMCPUser(t)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	spawned, err := client.Spawn(ctx, authorize(tokenA, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:       t.TempDir(),
		NoSession: true,
		Kind:      protocol.KindClaude,
		Model:     "anthropic/sonnet-latest",
	})))
	ck.NoError(err, "spawn as user A")
	childA := spawned.Msg.GetChildId()
	ck.NotEq("", childA, "spawn returned no child id")
	t.Cleanup(func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rcancel()
		_, _ = client.Kill(rctx, authorize(tokenA, connect.NewRequest(&rafikiv1.KillRequest{ChildId: childA})))
	})

	// The owner lists its own child.
	list, err := client.ListClaudeTools(ctx, authorize(tokenA, connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: childA})))
	ck.NoError(err, "ListClaudeTools as the owner")
	ck.Require().NotEmpty(list.Msg.GetServers(), "the listing answered no servers")
	foundDocs := false
	for _, srv := range list.Msg.GetServers() {
		if srv.GetShortName() == "claude_docs" {
			foundDocs = true
		}
	}
	ck.True(foundDocs, "the listing must fill short_name: %v", list.Msg.GetServers())
	ck.NotNil(list.Msg.GetListedAt(), "listed_at")
	ck.NotEmpty(list.Msg.GetBuiltins(), "builtins")

	// Another user is refused the listing of a child it does not own.
	_, err = client.ListClaudeTools(ctx, authorize(tokenB, connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: childA})))
	ck.Require().Error(err, "another user must be refused")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")

	// A fundi child is refused as not a claude child.
	fundi, err := client.Spawn(ctx, authorize(tokenA, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:       t.TempDir(),
		NoSession: true,
		Kind:      protocol.KindFundi,
		Model:     "anthropic/sonnet-latest",
	})))
	ck.NoError(err, "spawn a fundi child as user A")
	fundiID := fundi.Msg.GetChildId()
	t.Cleanup(func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rcancel()
		_, _ = client.Kill(rctx, authorize(tokenA, connect.NewRequest(&rafikiv1.KillRequest{ChildId: fundiID})))
	})
	_, err = client.ListClaudeTools(ctx, authorize(tokenA, connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: fundiID})))
	ck.Require().Error(err, "a fundi child cannot be listed")
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
}

// TestClaudeToolsPlannedListingOwnerChecks pins the planned-spawn owner
// boundary through the mounted route: a non-admin user names only agents it
// owns, and a foreign parent and an unknown one answer one identical refusal.
// An owned parent answers the planned choice without starting or storing
// anything, and choice_only needs no cwd and names no listing.
func TestClaudeToolsPlannedListingOwnerChecks(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, _ := claudeDeliveryDaemon(t)
	client := d.connectClient()
	tokenA := d.createMCPUser(t)
	tokenB := d.createMCPUser(t)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	spawnOne := func(token, cwd string) string {
		ct := assert.NewAborting(t)
		resp, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
			Cwd:       cwd,
			NoSession: true,
			Kind:      protocol.KindClaude,
			Model:     "anthropic/sonnet-latest",
		})))
		ct.NoError(err, "spawn")
		id := resp.Msg.GetChildId()
		ct.NotEq("", id, "spawn returned no child id")
		t.Cleanup(func() {
			rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer rcancel()
			_, _ = client.Kill(rctx, authorize(token, connect.NewRequest(&rafikiv1.KillRequest{ChildId: id})))
		})
		return id
	}
	childA := spawnOne(tokenA, claudeToolsTempDir(t))
	childB := spawnOne(tokenB, claudeToolsTempDir(t))

	planned := func(parent string) *rafikiv1.ListClaudeToolsRequest {
		return &rafikiv1.ListClaudeToolsRequest{
			Spawn: &rafikiv1.SpawnRequest{
				Cwd: claudeToolsTempDir(t), NoSession: true, Kind: protocol.KindClaude,
				Model: "anthropic/sonnet-latest", ParentChildId: parent,
			},
		}
	}

	own, err := client.ListClaudeTools(ctx, authorize(tokenA, connect.NewRequest(planned(childA))))
	ck.NoError(err, "list a planned spawn under A's own child")
	ck.Eq("default", own.Msg.GetChoiceSource(), "choice_source")
	ck.Require().NotNil(own.Msg.GetChosenMcpServers(), "chosen_mcp_servers")
	ck.Len(own.Msg.GetChosenMcpServers().GetItems(), 0, "a subagent's default servers are none")
	ck.Require().NotNil(own.Msg.GetChosenTools(), "chosen_tools")
	ck.NotEmpty(own.Msg.GetChosenTools().GetItems(), "the default built-in tools")
	ck.Eq("", own.Msg.GetMachine(), "a local launch names no machine")
	ck.NotEmpty(own.Msg.GetServers(), "the planned listing fills the machine's servers")

	_, foreignErr := client.ListClaudeTools(ctx, authorize(tokenA, connect.NewRequest(planned(childB))))
	ck.Require().Error(foreignErr, "a foreign parent must be refused")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(foreignErr), "code")
	_, unknownErr := client.ListClaudeTools(ctx, authorize(tokenA, connect.NewRequest(planned("c_does_not_exist"))))
	ck.Require().Error(unknownErr, "an unknown parent must be refused")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(unknownErr), "code")
	var fce, uce *connect.Error
	ck.Require().True(errors.As(foreignErr, &fce) && errors.As(unknownErr, &uce), "want connect errors")
	const notOwned = "is not owned by you; you may only view, steer or kill agents you own"
	ck.StrContains(fce.Message(), "agent "+childB+" "+notOwned, "a foreign parent answers the owner guard's one refusal")
	ck.StrContains(uce.Message(), "agent c_does_not_exist "+notOwned, "an unknown parent answers the same refusal")

	choice, err := client.ListClaudeTools(ctx, authorize(tokenA, connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
		Spawn:      &rafikiv1.SpawnRequest{Kind: protocol.KindClaude, ParentChildId: childA},
		ChoiceOnly: true,
	})))
	ck.NoError(err, "choice_only needs no cwd")
	ck.Nil(choice.Msg.GetListedAt(), "choice_only must not list the machine")
	ck.Eq("default", choice.Msg.GetChoiceSource(), "choice_source")
}

// claudeToolSearchProbe writes an executable `claude` wrapper into binDir. The
// fakeclaude fixture records argv only, so the wrapper is what makes the launch
// environment observable: it writes ENABLE_TOOL_SEARCH and then one argument
// per line to a fresh file in records, and then execs the fixture with the same
// arguments. A tool listing carries no --input-format and is skipped by the
// reader; only a launch is the subject.
func claudeToolSearchProbe(t *testing.T, binDir, records string) {
	t.Helper()
	fake := buildFakeClaude(t)
	script := "#!/bin/sh\n" +
		"tmp='" + records + "/tmp.$$'\n" +
		"{ printf '%s\\n' \"${ENABLE_TOOL_SEARCH-}\"; for a in \"$@\"; do printf '%s\\n' \"$a\"; done; } > \"$tmp\"\n" +
		"mv \"$tmp\" '" + records + "/argv.$$'\n" +
		"exec '" + fake + "' \"$@\"\n"
	assert.NewAborting(t).NoError(os.WriteFile(filepath.Join(binDir, "claude"), []byte(script), 0o755),
		"write the claude probe")
}

// awaitClaudeToolSearchLaunch waits for the probe to record a launch and
// returns the ENABLE_TOOL_SEARCH value it saw and the launch argv.
func awaitClaudeToolSearchLaunch(t *testing.T, records string) (string, []string) {
	t.Helper()
	var enable string
	var argv []string
	awaitChrome(t, func() bool {
		paths, _ := filepath.Glob(filepath.Join(records, "argv.*"))
		for _, p := range paths {
			raw, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
			if len(lines) < 2 || !slices.Contains(lines[1:], "--input-format") {
				continue
			}
			enable, argv = lines[0], lines[1:]
			return true
		}
		return false
	}, "a claude launch through the probe in "+records)
	return enable, argv
}

// spawnClaudeToolSearchChild launches a rafiki-mode claude child on a live
// executor with the probe wrapper first on PATH, and returns the daemon, the
// child id, the ENABLE_TOOL_SEARCH value the child started with and its argv.
func spawnClaudeToolSearchChild(t *testing.T, model string) (*grantDaemon, string, string, []string) {
	t.Helper()
	ck := assert.NewAborting(t)
	dsn := requireExecutorDB(t)
	records, binDir := t.TempDir(), t.TempDir()
	claudeToolSearchProbe(t, binDir, records)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	g := bootGrantDaemon(t, dsn)
	g.enrollExecutorExtra(t, map[string]string{"env": "home"}, "--launch", "claude")
	g.waitForLiveExecutors(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := g.control(t).Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:              t.TempDir(),
		Kind:             protocol.KindClaude,
		Model:            model,
		ExecutorSelector: "env=home",
		WorkspaceTools:   protocol.WorkspaceToolsRafiki,
	}))
	ck.Require().NoError(err, "claude spawn on %s", model)
	childID := resp.Msg.GetChildId()
	t.Cleanup(func() { killChildren(t, g.control(t), childID) })
	enable, argv := awaitClaudeToolSearchLaunch(t, records)
	return g, childID, enable, argv
}

// claudeToolSearchMCPConfig reads the --mcp-config file a launch argv names and
// returns the alwaysLoad value of its rafiki entry, and whether the entry
// carried the field at all.
func claudeToolSearchMCPConfig(t *testing.T, argv []string) (alwaysLoad, present bool) {
	t.Helper()
	ck := assert.NewAborting(t)
	path := claudeToolsArgvValue(t, argv, "--mcp-config")
	raw, err := os.ReadFile(path)
	ck.Require().NoError(err, "read the staged MCP config %s", path)
	var doc struct {
		MCPServers map[string]struct {
			AlwaysLoad *bool `json:"alwaysLoad"`
		} `json:"mcpServers"`
	}
	ck.Require().NoError(json.Unmarshal(raw, &doc), "MCP config JSON %s", raw)
	entry, ok := doc.MCPServers["rafiki"]
	ck.Require().True(ok, "MCP config %s has no rafiki entry", raw)
	if entry.AlwaysLoad == nil {
		return false, false
	}
	return *entry.AlwaysLoad, true
}

// TestClaudeToolsRafikiChildLaunchesWithToolSearch pins the three launch facts a
// rafiki-mode claude child must carry: the tool search loader appended to its
// single --tools= element, ENABLE_TOOL_SEARCH=true in its environment, and
// alwaysLoad on the rafiki entry of its MCP config. The stored claude_tools
// keeps the caller's selection alone.
func TestClaudeToolsRafikiChildLaunchesWithToolSearch(t *testing.T) {
	ck := assert.NewAborting(t)
	g, childID, enable, argv := spawnClaudeToolSearchChild(t, "anthropic/claude-x")

	wantTools := strings.Join(append(claudetools.DefaultTools(true), "ToolSearch"), ",")
	ck.Eq(wantTools, claudeToolsArgvValue(t, argv, "--tools"),
		"the rafiki-mode launch must append ToolSearch to its --tools allowlist: argv = %v", argv)
	ck.Eq("true", enable, "a rafiki-mode child on an Anthropic model must defer its tools")
	alwaysLoad, present := claudeToolSearchMCPConfig(t, argv)
	ck.True(present && alwaysLoad, "the rafiki MCP entry must be alwaysLoad: argv = %v", argv)

	summary := getChild(t, g.control(t), childID)
	ck.Require().NotNil(summary.GetClaudeTools(), "the row carries claude_tools")
	ck.False(slices.Contains(summary.GetClaudeTools().GetItems(), "ToolSearch"),
		"the stored claude_tools must not carry the appended loader: %v", summary.GetClaudeTools().GetItems())
}

// TestClaudeToolsNonAnthropicChildStaysEager pins the guard for a rafiki-mode
// child on a non-Anthropic model: it keeps ENABLE_TOOL_SEARCH=false and no
// alwaysLoad, because a model that cannot call an omitted tool would 400 on the
// first deferred request.
func TestClaudeToolsNonAnthropicChildStaysEager(t *testing.T) {
	ck := assert.NewAborting(t)
	_, _, enable, argv := spawnClaudeToolSearchChild(t, "openrouter/moonshotai/kimi-k3")

	ck.Eq("false", enable, "a rafiki-mode child on a non-Anthropic model must keep tool search off")
	alwaysLoad, _ := claudeToolSearchMCPConfig(t, argv)
	ck.False(alwaysLoad, "a non-Anthropic child's rafiki MCP entry must not be alwaysLoad: argv = %v", argv)
}
