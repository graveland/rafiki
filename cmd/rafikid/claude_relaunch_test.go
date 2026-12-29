// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// relaunchClaudeFixture spawns a local claude child with the given tool
// selection against the shared listing fixture, and returns the controller,
// the child id and the argv log the fake binary writes one line per launch to.
func relaunchClaudeFixture(t *testing.T, servers, tools *[]string) (*Controller, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	ctrl := newTestController(t)
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind:             protocol.KindClaude,
		Cwd:              t.TempDir(),
		PiBinary:         script,
		NoSession:        true,
		ClaudeMCPServers: servers,
		ClaudeTools:      tools,
	}, users.Identity{})
	ck.Require().NoError(err, "spawn claude child")
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(res.ChildID)
		return ok && ch.Metadata().SessionID != ""
	})
	// The first launch logs its argv as its first act.
	relaunchArgvLines(t, argvLog, 1)
	return ctrl, res.ChildID, argvLog
}

// relaunchArgvLines waits for at least want argv lines and returns them.
func relaunchArgvLines(t *testing.T, log string, want int) []string {
	t.Helper()
	var lines []string
	awaitWithin(t, 15*time.Second, fmt.Sprintf("%d claude launches", want), func() bool {
		raw, err := os.ReadFile(log)
		if err != nil {
			return false
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" {
			return false
		}
		lines = strings.Split(trimmed, "\n")
		return len(lines) >= want
	})
	return lines
}

// relaunchArgvFlag reads one --flag=value token out of a logged argv line.
func relaunchArgvFlag(line, flag string) string {
	for _, f := range strings.Fields(line) {
		if v, ok := strings.CutPrefix(f, flag+"="); ok {
			return v
		}
	}
	return ""
}

// relaunchChildPid returns the live child's pid.
func relaunchChildPid(t *testing.T, c *Controller, childID string) int {
	t.Helper()
	ch, ok := c.cm.Get(childID)
	assert.NewAborting(t).Require().True(ok, "child %s is not live", childID)
	return ch.PID()
}

func relaunchWaitIdle(t *testing.T, c *Controller, childID string, oldPid int) int {
	t.Helper()
	awaitWithin(t, 15*time.Second, "the relaunched child is idle under a new pid", func() bool {
		ch, ok := c.cm.Get(childID)
		return ok && ch.PID() != oldPid && ch.Status() == protocol.StatusIdle
	})
	return relaunchChildPid(t, c, childID)
}

func publishTurnEnd(c *Controller, childID string) {
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{}},
	})
}

func TestClaudeRelaunchIdleEditReusesTheSession(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)

	newTools := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &newTools})
	ck.Require().NoError(err, "edit claude_tools")

	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the relaunch runs the new tools")
	ck.StrContains(lines[1], "--resume fresh", "the relaunch resumes the same session")
	ck.StrContains(lines[1], "mcp__claude_ai_Notion", "the relaunch keeps the servers it was launched with denied")

	// One edit is one relaunch: the launched selection is now the stored one.
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 2), 2, "a single edit relaunches once")
	ck.EqDeep(newTools, settingsSnapshot(t, c, id).ClaudeTools, "the stored tools are the edit")
	ck.EqDeep(newTools, c.launchedClaudeSelection(id).tools, "the launched tools are the edit")
}

// An edit that changes nothing starts nothing: the same list re-sent leaves the
// process alone, and a put-back edit never relaunches at all.
func TestClaudeRelaunchNoOpEditStartsNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)

	same := []string{"Skill"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &same})
	ck.Require().NoError(err, "no-op edit")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a no-op edit must not restart the child")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a no-op edit launches nothing")

	// Put back before the turn ends.
	_, statusOK := c.st.SetStatus(id, protocol.StatusStreaming)
	ck.Require().True(statusOK, "seed status")
	edited := []string{"WebSearch"}
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit mid-turn")
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &same})
	ck.Require().NoError(err, "put the edit back")
	_, idle := c.st.SetStatus(id, protocol.StatusIdle)
	ck.Require().True(idle, "turn done")
	publishTurnEnd(c, id)
	time.Sleep(400 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a put-back edit must not restart the child")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a put-back edit launches nothing")
}

func TestClaudeRelaunchMidTurnEditWaitsForTheTurn(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	_, running := c.st.SetStatus(id, protocol.StatusStreaming)
	ck.Require().True(running, "seed a running turn")

	edited := []string{"Skill", "WebFetch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit mid-turn")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a mid-turn edit must not stop the running turn")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches while the turn runs")

	_, idle := c.st.SetStatus(id, protocol.StatusIdle)
	ck.Require().True(idle, "turn done")
	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebFetch", relaunchArgvFlag(lines[1], "--tools"), "the relaunch applies the edit after the turn")
}

func TestClaudeRelaunchTwoEditsInOneTurnCauseOneRelaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	_, running := c.st.SetStatus(id, protocol.StatusStreaming)
	ck.Require().True(running, "seed a running turn")

	first := []string{"WebSearch"}
	second := []string{"WebFetch", "TaskStop"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &first})
	ck.Require().NoError(err, "first edit")
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &second})
	ck.Require().NoError(err, "second edit")
	_, idle := c.st.SetStatus(id, protocol.StatusIdle)
	ck.Require().True(idle, "turn done")
	publishTurnEnd(c, id)

	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("WebFetch,TaskStop", relaunchArgvFlag(lines[1], "--tools"), "the last edit is what runs")
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 2), 2, "two edits in one turn relaunch once")
}

// An edit that lands while a relaunch is resolving its listing is applied by
// the next pass of the same check, never lost.
func TestClaudeRelaunchEditDuringRelaunchIsAppliedAfter(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	ctrl := newTestController(t)
	// Expire listings at once so each relaunch lists again instead of answering
	// from the previous launch's cache entry.
	ctrl.claudeListings.ttl = time.Nanosecond
	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		if calls.Add(1) == 2 {
			close(entered)
			<-release
		}
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
		ClaudeMCPServers: &servers, ClaudeTools: &tools,
	}, users.Identity{})
	ck.Require().NoError(err, "spawn claude child")
	id := res.ChildID
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	oldPid := relaunchChildPid(t, ctrl, id)

	first := []string{"WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &first})
	ck.Require().NoError(err, "first edit")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its listing")
	}
	second := []string{"WebSearch", "WebFetch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &second})
	ck.Require().NoError(err, "edit during the relaunch")
	close(release)

	// The second pass applies the edit made during the first. Its launch may
	// replace the first relaunch's process before that one logs its argv, so
	// the proof is the selection it ends on, not a fixed launch count.
	awaitWithin(t, 20*time.Second, "the edit made during the relaunch is launched", func() bool {
		return relaunchArgvFlag(lastArgvLine(t, argvLog), "--tools") == "WebSearch,WebFetch"
	})
	awaitWithin(t, 15*time.Second, "the child is idle under a new pid", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.PID() != oldPid && ch.Status() == protocol.StatusIdle
	})
	ck.StrContains(lastArgvLine(t, argvLog), "--resume fresh", "the relaunch resumes the same session")
	ck.EqDeep(second, settingsSnapshot(t, ctrl, id).ClaudeTools, "the stored tools are the second edit")
	ck.EqDeep(second, ctrl.launchedClaudeSelection(id).tools, "the launched tools are the second edit")
}

// lastArgvLine returns the newest launched argv line the fake claude logged.
func lastArgvLine(t *testing.T, log string) string {
	t.Helper()
	raw := strings.TrimSpace(readFileOrEmpty(log))
	if raw == "" {
		return ""
	}
	lines := strings.Split(raw, "\n")
	return lines[len(lines)-1]
}

// A child with no session yet launches again without --resume; a session id is
// never invented for it.
func TestClaudeRelaunchChildWithNoSessionLaunchesWithoutResume(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := silentClaude(t)
	ctrl := newTestController(t)
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
		ClaudeMCPServers: &servers, ClaudeTools: &tools,
	}, users.Identity{})
	ck.Require().NoError(err, "spawn silent claude child")
	id := res.ChildID
	awaitWithin(t, 5*time.Second, "child idle", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.Status() == protocol.StatusIdle
	})
	relaunchArgvLines(t, argvLog, 1)
	oldPid := relaunchChildPid(t, ctrl, id)

	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")

	relaunchWaitIdle(t, ctrl, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the relaunch applies the new tools")
	ck.NotStrContains(lines[1], "--resume", "a child with no session launches again without --resume")
	ck.Eq("", settingsSnapshot(t, ctrl, id).SessionID, "no session id is invented")
}

func TestClaudeRelaunchExitedChildStoresOnly(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	relaunchArgvLines(t, argvLog, 1)

	killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.Kill(killCtx, id, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "kill")
	waitForExited(t, c.st, id, 5*time.Second)

	edited := []string{"Skill", "WebSearch"}
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit exited child")
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "an exited child must not be relaunched by an edit")
	ck.EqDeep(edited, settingsSnapshot(t, c, id).ClaudeTools, "the edit is stored for the next resume")
}

// relaunchGen returns the live child's launch generation, as the task hook
// carries it.
func relaunchGen(t *testing.T, c *Controller, childID string) uint64 {
	t.Helper()
	ck := assert.NewAborting(t)
	ch, ok := c.cm.Get(childID)
	ck.Require().True(ok, "child %s is not live", childID)
	gen, ok := c.claudeDeliveries.generationOf(ch)
	ck.Require().True(ok, "child %s has no launch generation", childID)
	return gen
}

func claudeTaskStarted(c *Controller, childID string, gen uint64, taskID, taskType string) {
	c.handleClaudeTask(childID, gen, child.TaskObservation{
		TaskID: taskID, ToolUseID: "toolu_" + taskID, TaskType: taskType, Started: true,
	})
}

func claudeTaskFinished(c *Controller, childID string, gen uint64, taskID, status string) {
	c.handleClaudeTask(childID, gen, child.TaskObservation{
		TaskID: taskID, ToolUseID: "toolu_" + taskID, Status: status,
	})
}

// A background Task subagent between its requests has an open task: the edit
// waits, and the task's own end starts the relaunch with no parent TurnEnd.
func TestClaudeRelaunchWaitsForABackgroundTask(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "bg1", "local_agent")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a background subagent running")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a running background subagent must hold the relaunch")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches while the background subagent runs")

	// The task ends by itself; no parent TurnEnd follows for a background task.
	claudeTaskFinished(c, id, gen, "bg1", "completed")
	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the task's end starts the relaunch")
}

// A background Bash command has a task_id of its own and holds the relaunch
// too; the last open task ending is what starts it.
func TestClaudeRelaunchBackgroundBashHoldsUntilTheLastTaskEnds(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "agent1", "local_agent")
	claudeTaskStarted(c, id, gen, "bash1", "local_bash")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a background Bash command running")
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a background Bash command holds the relaunch")

	// The nested Bash ends first: the agent task is still open.
	claudeTaskFinished(c, id, gen, "bash1", "completed")
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "one task ending while another is open must not relaunch")

	claudeTaskFinished(c, id, gen, "agent1", "failed")
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

// A task whose end is never reported does not hold the relaunch after the
// process exits: the set belongs to that launch, and a resume begins a fresh
// one.
func TestClaudeRelaunchUnreportedTaskEndDoesNotHoldAfterExit(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "bg1", "local_agent")

	killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.Kill(killCtx, id, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "kill")
	waitForExited(t, c.st, id, 5*time.Second)
	open, known := c.claudeTasks.state(id)
	ck.False(known && open, "a process exit must clear its unreported tasks")

	_, err = c.Resume(t.Context(), id, "")
	ck.Require().NoError(err, "resume")
	awaitWithin(t, 10*time.Second, "resumed child idle", func() bool {
		ch, ok := c.cm.Get(id)
		return ok && ch.Status() == protocol.StatusIdle
	})
	relaunchArgvLines(t, argvLog, 2)
	resumedPid := relaunchChildPid(t, c, id)

	edited := []string{"Skill", "WebSearch"}
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit after the resume")
	relaunchWaitIdle(t, c, id, resumedPid)
	lines := relaunchArgvLines(t, argvLog, 3)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[2], "--tools"), "an unreported task end must not hold the next launch's relaunch")
}

// A process the daemon reattached to has no task set (unknown): an edit waits
// for its next TurnEnd, which marks it observed and lets the relaunch go.
func TestClaudeRelaunchUnknownProcessWaitsForTurnEnd(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	c.claudeTasks.end(id, 0) // a reattached process: this daemon never saw it launch

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit on an unknown process")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "an unknown (reattached) process must wait for its next TurnEnd")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches before the TurnEnd")

	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

func TestClaudeRelaunchBusyClaimEndsTheAttempt(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	ck.Require().True(c.spawnClaims.tryClaim(id), "hold the lifecycle claim")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit under a busy claim")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a busy claim must end the attempt, not block")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches while the claim is held")

	c.spawnClaims.release(id)
	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

// A failed resume leaves the selection stored, the child exited and resumable,
// and publishes one claude_relaunch_failed error event. Nothing retries.
func TestClaudeRelaunchFailedResumeReportsAndLeavesTheChildExited(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	events, cancel := c.native.Subscribe(id)
	defer cancel()

	// A secret set in native workspace mode is refused on resume, so the
	// relaunch stops the child and cannot start the replacement.
	ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) {
		s.WorkspaceTools = ""
		s.SecretSet = []string{"all"}
	}), "make the resume refuse")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")

	var failure *rafikiv1.ErrorEvent
	awaitWithin(t, 15*time.Second, "the claude_relaunch_failed error event", func() bool {
		for _, ev := range drainEvents(events) {
			if e := ev.GetError(); e != nil && e.GetCode() == claudeRelaunchFailedCode {
				failure = e
			}
		}
		return failure != nil
	})
	ck.StrContains(failure.GetMessage(), "could not restart with the new tools: ", "error message prefix")
	ck.StrContains(failure.GetMessage(), "secrets need rafiki workspace tools", "the failure reason")

	snap := settingsSnapshot(t, c, id)
	ck.Eq(protocol.StatusExited, snap.Status, "the failed resume leaves the child exited and resumable")
	ck.EqDeep(edited, snap.ClaudeTools, "the selection stays stored")

	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a failed relaunch does not retry by itself")
}

// A message accepted while the child is stopping stays in the durable inbox
// and is delivered once the replacement runs, exactly once.
func TestClaudeRelaunchMessageDuringTheRelaunchIsDeliveredOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeListings.ttl = time.Nanosecond
	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		if calls.Add(1) == 2 {
			close(entered)
			<-release
		}
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
		ClaudeMCPServers: &servers, ClaudeTools: &tools,
	}, users.Identity{})
	ck.Require().NoError(err, "spawn claude child")
	id := res.ChildID
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	oldPid := relaunchChildPid(t, ctrl, id)

	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its listing")
	}
	const marker = "hello-during-relaunch"
	_, err = ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{
		ChildID: id, Mode: inbox.ModePrompt, Text: marker,
	})
	ck.Require().NoError(err, "a message is accepted while the child is relaunching")
	close(release)

	relaunchWaitIdle(t, ctrl, id, oldPid)
	awaitWithin(t, 15*time.Second, "the message reaches the replacement", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the message is delivered exactly once")
}

// relaunchStdinClaude writes a fake claude that logs its argv per launch and
// every stdin line, and stays alive reading stdin.
func relaunchStdinClaude(t *testing.T) (script, argvLog, stdinLog string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "relaunchclaude.sh")
	argvLog = filepath.Join(dir, "argv.log")
	stdinLog = filepath.Join(dir, "stdin.log")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + argvLog + "\n" +
		"SID=fresh\n" +
		"prev=\"\"\n" +
		"for a in \"$@\"; do case \"$prev\" in --resume) SID=$a;; esac; prev=\"$a\"; done\n" +
		"printf '%s\\n' \"{\\\"type\\\":\\\"system\\\",\\\"subtype\\\":\\\"init\\\",\\\"session_id\\\":\\\"$SID\\\",\\\"model\\\":\\\"claude-opus-4-8\\\"}\"\n" +
		"while IFS= read -r line; do printf '%s\\n' \"$line\" >> " + stdinLog + "; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, argvLog, stdinLog
}

func readFileOrEmpty(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(raw)
}

// The shared relaunch re-checks ownership under the claim before anything is
// stopped: /model keeps its own text before the claim, and the shared path
// must refuse a foreign row without stopping or launching it.
func TestClaudeRelaunchOwnershipRecheckedUnderTheClaim(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	c.daemonID = "this-daemon"
	_, labelErr := c.st.SetLabels(id, map[string]string{"rafiki/daemon": "other-daemon"}, nil)
	ck.Require().NoError(labelErr, "label a foreign row")

	// /model keeps its own text, refused before the claim.
	_, err := c.handleSlashCommand(t.Context(), modelCommand(id, "/model claude-sonnet-5"))
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "/model refusal must be coded: %v", err)
	ck.Eq("/model requires a current owned Claude child", ce.Message, "/model's own text")

	// The shared path re-checks under the claim and refuses the same row.
	err = c.relaunchClaude(t.Context(), id, claudeRelaunchOverride{session: "fresh"})
	ck.Require().True(errors.As(err, &ce), "relaunch must refuse a foreign row: %v", err)
	ck.Eq(protocol.ErrNotResumable, ce.Code, "refusal code")
	ck.StrContains(ce.Message, "a relaunch needs a current owned Claude child", "under-claim ownership refusal")
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "nothing may be stopped for a foreign row")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing may be launched for a foreign row")
}
