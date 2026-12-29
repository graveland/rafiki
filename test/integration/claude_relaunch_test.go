// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end proof that a claude child's tool selection is edited live and on
// the row: a real daemon relaunches an idle child through the fakeclaude
// fixture on the new argv, and a daemon restart before the relaunch resumes the
// child with the selection stored on its row.

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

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
