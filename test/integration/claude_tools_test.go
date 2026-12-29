// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end proof that a claude child launches with the Claude Code servers
// and built-in tools it was chosen: the daemon lists the machine through the
// fakeclaude fixture, resolves the selection into argv flags, and launches the
// child with them. Only a real daemon subprocess launching a real child
// process proves the whole path from Spawn to the fixture's argv.

import (
	"context"
	"path/filepath"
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

// claudeToolsListingLaunch reports whether a fakeclaude launch event is the
// child's own launch (stream-json input), not a claudetools.List run (headless
// -p with no input format).
func claudeToolsChildLaunch(e fakeEvent) bool {
	if e.Event != "launch" {
		return false
	}
	for _, a := range e.Argv {
		if a == "--input-format" {
			return true
		}
	}
	return false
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
		if e.Event != "launch" || e.Cwd != childCwd || claudeToolsChildLaunch(e) {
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
