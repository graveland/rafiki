// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end proof that a claude child's tool selection is edited live and on
// the row: a real daemon relaunches an idle child through the fakeclaude
// fixture on the new argv, and a daemon restart before the relaunch resumes the
// child with the selection stored on its row.

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// claudeRelaunchDaemon boots a DB-backed local-subprocess claude daemon (the
// same topology claudeDeliveryDaemon uses) under a daemon id the test can hand
// back on restart.
func claudeRelaunchDaemon(t *testing.T, env ...string) (*daemon, string, string) {
	t.Helper()
	events := t.TempDir()
	daemonID := nextDaemonID()
	extra := append([]string{
		"RAFIKI_EXECUTORS_ENABLED=0",
		"CLAUDE_BINARY=" + buildFakeClaude(t),
		"FAKE_CLAUDE_DIR=" + events,
	}, env...)
	d := bootDaemonDB(t, daemonID, extra...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return d, events, daemonID
}

// claudeRelaunchLaunch waits for the fixture to record the child's own launch
// (stream-json input) in cwd under a pid other than exclude.
func claudeRelaunchLaunch(t *testing.T, events, cwd string, exclude int) fakeEvent {
	t.Helper()
	return waitFakeEvent(t, events, "a relaunch of the claude child in "+cwd, func(e fakeEvent) bool {
		return claudeToolsChildLaunch(e) && e.Cwd == cwd && e.Pid != exclude
	})
}

func TestClaudeRelaunchLiveEditRestartsTheChild(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, events, _ := claudeRelaunchDaemon(t, "FAKE_CLAUDE_EARLY_INIT=1", "FAKE_CLAUDE_KEEP_RESUMED_SESSION=1")
	client := d.control(t)
	cwd := claudeToolsTempDir(t)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:              cwd,
		NoSession:        true,
		Kind:             protocol.KindClaude,
		Model:            "anthropic/sonnet-latest",
		ClaudeMcpServers: &rafikiv1.StringList{Items: []string{"claude_docs"}},
		ClaudeTools:      &rafikiv1.StringList{Items: []string{"Skill"}},
	}))
	ck.NoError(err, "spawn claude child")
	childID := resp.Msg.GetChildId()
	first := waitFakeEvent(t, events, "the first claude launch in "+cwd, func(e fakeEvent) bool {
		return claudeToolsChildLaunch(e) && e.Cwd == cwd
	})
	ck.Eq("Skill", claudeToolsArgvValue(t, first.Argv, "--tools"), "the spawn runs the chosen tools")
	ck.False(claudeToolsHasFlag(first.Argv, "--resume"), "a fresh spawn does not resume")

	// Edit the live child's tools: it is idle, so it restarts on the new argv.
	edit, err := client.SetSettings(ctx, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:     childID,
		ClaudeTools: &rafikiv1.StringList{Items: []string{"Skill", "WebSearch"}},
	}))
	ck.NoError(err, "edit claude_tools on the live child")
	ck.EqDiff([]string{"Skill", "WebSearch"}, edit.Msg.GetClaudeTools().GetItems(), "the response echoes the stored tools")

	second := claudeRelaunchLaunch(t, events, cwd, first.Pid)
	ck.Eq("Skill,WebSearch", claudeToolsArgvValue(t, second.Argv, "--tools"), "the relaunch runs the new tools")
	ck.Eq(claudeToolsArgvValue(t, first.Argv, "--disallowedTools"),
		claudeToolsArgvValue(t, second.Argv, "--disallowedTools"), "the relaunch keeps the server selection")
	ck.StrContains(" "+strings.Join(second.Argv, " ")+" ", " --resume ", "the relaunch resumes the same session")

	// One edit is one relaunch: nothing else starts the child again.
	time.Sleep(500 * time.Millisecond)
	launches := 0
	for _, e := range fakeEvents(t, events) {
		if claudeToolsChildLaunch(e) && e.Cwd == cwd {
			launches++
		}
	}
	ck.Eq(2, launches, "one edit relaunches the claude child once")

	summary := getChild(t, client, childID)
	ck.EqDiff([]string{"Skill", "WebSearch"}, summary.GetClaudeTools().GetItems(), "the stored claude_tools is the edit")
	ck.EqDiff([]string{"claude_docs"}, summary.GetClaudeMcpServers().GetItems(), "the stored servers are unchanged")
}

// Editing a claude agent's rafiki MCP servers restarts it once on the new
// gateway entries, resuming the same session, and stores the operator's list
// on the row.
func TestClaudeRelaunchGatewayEditRestartsWithTheNewServers(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, events, _ := claudeRelaunchDaemon(t, "FAKE_CLAUDE_EARLY_INIT=1", "FAKE_CLAUDE_KEEP_RESUMED_SESSION=1")
	client := d.control(t)
	cwd := claudeToolsTempDir(t)
	writeDefsGlobalMCP(t, d, `{"mcpServers":{
		"gw_a":{"url":"http://127.0.0.1:1/mcp"},
		"gw_b":{"url":"http://127.0.0.1:1/mcp"}}}`)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:              cwd,
		NoSession:        true,
		Kind:             protocol.KindClaude,
		Model:            "anthropic/sonnet-latest",
		McpServers:       &rafikiv1.StringList{Items: []string{"gw_a"}},
		ClaudeMcpServers: &rafikiv1.StringList{Items: []string{"claude_docs"}},
		ClaudeTools:      &rafikiv1.StringList{Items: []string{"Skill"}},
	}))
	ck.NoError(err, "spawn claude child")
	childID := resp.Msg.GetChildId()
	first := waitFakeEvent(t, events, "the first claude launch in "+cwd, func(e fakeEvent) bool {
		return claudeToolsChildLaunch(e) && e.Cwd == cwd
	})
	ck.EqDiff([]string{"gw_a", "rafiki"}, claudeRelaunchMCPConfigServers(t, first.Argv),
		"the spawn lists the gateway server it was launched with")
	ck.False(claudeToolsHasFlag(first.Argv, "--resume"), "a fresh spawn does not resume")

	// Edit the gateway list: add gw_b and remove gw_a. The child is idle, so it
	// restarts on the new entries.
	edit, err := client.SetSettings(ctx, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:    childID,
		McpServers: &rafikiv1.StringList{Items: []string{"gw_b"}},
	}))
	ck.NoError(err, "edit mcp_servers on the live child")
	ck.EqDiff([]string{"gw_b"}, edit.Msg.GetMcpServers().GetItems(), "the response echoes the stored list")

	second := claudeRelaunchLaunch(t, events, cwd, first.Pid)
	ck.EqDiff([]string{"gw_b", "rafiki"}, claudeRelaunchMCPConfigServers(t, second.Argv),
		"the relaunch lists the new gateway server entry and drops the removed one")
	ck.StrContains(" "+strings.Join(second.Argv, " ")+" ", " --resume ", "the relaunch resumes the same session")

	// One edit is one relaunch: nothing else starts the child again.
	time.Sleep(500 * time.Millisecond)
	launches := 0
	for _, e := range fakeEvents(t, events) {
		if claudeToolsChildLaunch(e) && e.Cwd == cwd {
			launches++
		}
	}
	ck.Eq(2, launches, "one edit relaunches the claude child once")

	// The edit is on the durable row through the targeted column write.
	pool, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	ck.NoError(err, "open pool")
	defer pool.Close()
	var stored []string
	err = pool.QueryRow(ctx, `SELECT mcp_server_set FROM conversations.child
		WHERE child_id = $1 AND closed_at IS NULL`, childID).Scan(&stored)
	ck.NoError(err, "read the stored gateway list")
	ck.EqDiff([]string{"gw_b"}, stored, "the stored mcp_server_set is the edit")
}

// claudeRelaunchMCPConfigServers reads the server names a launch's --mcp-config
// lists: rafiki's own entry plus one per gateway server.
func claudeRelaunchMCPConfigServers(t *testing.T, argv []string) []string {
	t.Helper()
	ck := assert.NewAborting(t)
	raw, err := os.ReadFile(claudeToolsArgvValue(t, argv, "--mcp-config"))
	ck.Require().NoError(err, "read the staged MCP config")
	var doc struct {
		MCPServers map[string]json.RawMessage `json:"mcpServers"`
	}
	ck.Require().NoError(json.Unmarshal(raw, &doc), "MCP config JSON %s", raw)
	names := make([]string, 0, len(doc.MCPServers))
	for name := range doc.MCPServers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// The selection is stored on the row, so a daemon that restarts before the
// relaunch resumes the child with the stored selection.
func TestClaudeRelaunchRestartResumesWithTheStoredSelection(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, events, daemonID := claudeRelaunchDaemon(t, "FAKE_CLAUDE_EARLY_INIT=1", "FAKE_CLAUDE_KEEP_RESUMED_SESSION=1")
	client := d.control(t)
	cwd := claudeToolsTempDir(t)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:              cwd,
		NoSession:        true,
		Kind:             protocol.KindClaude,
		Model:            "anthropic/sonnet-latest",
		ClaudeMcpServers: &rafikiv1.StringList{Items: []string{"claude_docs"}},
		ClaudeTools:      &rafikiv1.StringList{Items: []string{"Skill"}},
	}))
	ck.NoError(err, "spawn claude child")
	childID := resp.Msg.GetChildId()
	first := waitFakeEvent(t, events, "the first claude launch in "+cwd, func(e fakeEvent) bool {
		return claudeToolsChildLaunch(e) && e.Cwd == cwd
	})
	ck.Eq("Skill", claudeToolsArgvValue(t, first.Argv, "--tools"), "the spawn runs the chosen tools")

	// Stop the daemon, write the new selection to the child's row, and boot
	// again: recovery resumes the child from that row with no relaunch check
	// ever having run.
	d.stopDaemonNoRemove()
	pool, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	ck.NoError(err, "open pool")
	defer pool.Close()
	tag, err := pool.Exec(ctx, `UPDATE conversations.child
		SET claude_tools = ARRAY['Skill','WebSearch']::text[]
		WHERE child_id = $1 AND closed_at IS NULL`, childID)
	ck.NoError(err, "store the selection on the row")
	ck.True(tag.RowsAffected() == 1, "the child row must be updated")

	d2 := restartDaemon(t, d, daemonID)
	client2 := d2.control(t)
	resumed := claudeRelaunchLaunch(t, events, cwd, first.Pid)
	ck.Eq("Skill,WebSearch", claudeToolsArgvValue(t, resumed.Argv, "--tools"), "the recovered launch reads the stored selection")
	ck.True(slices.Contains(resumed.Argv, "--resume"), "the recovered launch resumes its session: argv %v", resumed.Argv)

	awaitChrome(t, func() bool {
		summary, err := client2.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID}))
		return err == nil && strings.Join(summary.Msg.GetChild().GetClaudeTools().GetItems(), ",") == "Skill,WebSearch"
	}, "the recovered child lists its stored tools")
}

// A rafiki background job outlives the restart that a tools edit causes: the
// job goes on in its workspace, the restarted child is told when it exits, and
// can read what it printed. The kill of the child ends what still runs.
func TestClaudeRelaunchKeepsARunningBackgroundJob(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t, append([]string{"RAFIKI_EXECUTORS_ENABLED=1"}, mcpOAuthDaemonEnv(t)...)...)
	pool := openPool(t, requireExecutorDB(t))
	t.Cleanup(pool.Close)
	f := &defsFixture{t: t, d: d, pool: pool, client: d.connectClient()}
	userID, token := f.user("relaunch-jobs", false)

	// The child's own MCP token reaches the test through its environment.
	bin, events, dir := t.TempDir(), t.TempDir(), claudeToolsTempDir(t)
	tokenFile := filepath.Join(events, "mcp-token")
	script := "#!/bin/sh\n[ -n \"$RAFIKI_MCP_TOKEN\" ] && printf %s \"$RAFIKI_MCP_TOKEN\" > '" + tokenFile + "'\nexec '" + buildFakeClaude(t) + "' \"$@\"\n"
	ck.Require().NoError(os.WriteFile(filepath.Join(bin, "claude"), []byte(script), 0o755))
	machine := "relaunch-jobs-" + uniqueSuffix()
	ex := newDefsExecEnv(f, userID, machine, []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"FAKE_CLAUDE_DIR=" + events, "FAKE_CLAUDE_EARLY_INIT=1", "FAKE_CLAUDE_KEEP_RESUMED_SESSION=1",
	}, "--launch", "claude")
	f.waitExecutor(ex.id, true, 20*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	resp, err := f.client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: dir, Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest",
		WorkspaceTools: protocol.WorkspaceToolsRafiki,
		ClaudeTools:    &rafikiv1.StringList{Items: []string{"Skill"}},
	})))
	ck.Require().NoError(err, "spawn claude child")
	childID := resp.Msg.GetChildId()
	first := claudeRelaunchLaunch(t, events, dir, 0)

	childMCP := func() *mcp.ClientSession {
		raw, err := os.ReadFile(tokenFile)
		ck.Require().NoError(err, "the child's MCP token")
		return mcpConnect(t, d.proxyURL, string(raw))
	}
	startJob := func(sess *mcp.ClientSession, command string) string {
		text := mcpOK(t, sess, "Bash", map[string]any{"command": command, "run_in_background": true, "executor": machine})
		m := regexp.MustCompile(`\b[0-9a-f]{16}\b`).FindString(text)
		ck.Require().NotEq("", m, "no job handle in %q", text)
		return m
	}
	sess := childMCP()
	release, stopped := filepath.Join(dir, "release"), filepath.Join(dir, "ticks")
	job := startJob(sess, "echo before; while [ ! -e '"+release+"' ]; do sleep 0.1; done; echo after")
	startJob(sess, "while :; do echo x >> '"+stopped+"'; sleep 0.1; done")
	awaitChrome(t, func() bool {
		return getChild(t, d.control(t), childID).GetWaitingOn() == "job"
	}, "the daemon knows the jobs")

	_, err = f.client.SetSettings(ctx, authorize(token, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:     childID,
		ClaudeTools: &rafikiv1.StringList{Items: []string{"Skill", "WebSearch"}},
	})))
	ck.Require().NoError(err, "edit claude_tools")
	second := claudeRelaunchLaunch(t, events, dir, first.Pid)
	ck.Eq("Skill,WebSearch,ToolSearch", claudeToolsArgvValue(t, second.Argv, "--tools"))

	ck.Require().NoError(os.WriteFile(release, nil, 0o600))
	waitFakeEvent(t, events, "be told of the job's exit after the restart", func(e fakeEvent) bool {
		return strings.Contains(e.Text, job) && strings.Contains(e.Text, "finished with exit code 0")
	})
	out := mcpOK(t, childMCP(), "bash_output", map[string]any{"handle": job, "executor": machine})
	ck.StrContains(out, "before")
	ck.StrContains(out, "after")

	size := func() int64 {
		st, err := os.Stat(stopped)
		ck.Require().NoError(err)
		return st.Size()
	}
	was := size()
	awaitChrome(t, func() bool { return size() > was }, "the other job still runs")
	killChildren(t, d.control(t), childID)
	awaitChrome(t, func() bool {
		was := size()
		time.Sleep(500 * time.Millisecond)
		return size() == was
	}, "the kill ends the other job")
}

// awaitChrome polls cond until it holds or the test fails.
func awaitChrome(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}
