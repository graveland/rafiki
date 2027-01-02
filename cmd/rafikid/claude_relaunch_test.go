// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// relaunchClaudeFixture spawns a local claude child with the given tool
// selection against the shared listing fixture, and returns the controller,
// the child id and the argv log the fake binary writes one line per launch to.
func relaunchClaudeFixture(t *testing.T, servers, tools *[]string) (*Controller, string, string) {
	return relaunchClaudeFixtureWith(t, servers, tools, nil)
}

// relaunchClaudeFixtureWith is relaunchClaudeFixture with a hook that runs on
// the fresh controller before the child is spawned, so a field the display
// worker reads can be installed without racing it.
func relaunchClaudeFixtureWith(t *testing.T, servers, tools *[]string, setup func(*Controller)) (*Controller, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	ctrl := newTestController(t)
	if setup != nil {
		setup(ctrl)
	}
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

func relaunchWaitIdle(t *testing.T, c *Controller, childID string, oldPid int, grace ...time.Duration) int {
	t.Helper()
	wait := 15 * time.Second
	if len(grace) > 0 && grace[0] > 0 {
		wait = grace[0]
	}
	awaitWithin(t, wait, "the relaunched child is idle under a new pid", func() bool {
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
	launched, recorded := c.launchedClaudeSelection(id)
	ck.Require().True(recorded, "the launch is recorded")
	ck.EqDeep(newTools, launched.tools, "the launched tools are the edit")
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

// relaunchTurnScript is a fake claude that logs its argv, emits init, and for
// every stdin prompt writes a main-thread assistant frame (streaming) followed
// after a short delay by a result frame (idle), like the real binary's
// stream-json. The idle transition, not a hand-set status, must drive the
// relaunch check.
func relaunchTurnScript(t *testing.T) (script, argvLog string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "turnclaude.sh")
	argvLog = filepath.Join(dir, "argv.log")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + argvLog + "\n" +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"n=0\n" +
		"while IFS= read -r line; do\n" +
		"  n=$((n+1))\n" +
		"  printf '%s\\n' \"{\\\"type\\\":\\\"assistant\\\",\\\"message\\\":{\\\"id\\\":\\\"msg-$n\\\",\\\"role\\\":\\\"assistant\\\",\\\"model\\\":\\\"claude-opus-4-8\\\",\\\"content\\\":[{\\\"type\\\":\\\"text\\\",\\\"text\\\":\\\"working\\\"}]}}\"\n" +
		"  sleep 0.2\n" +
		"  printf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, argvLog
}

// relaunchTurnFixture spawns the turn-script child with the standard listing
// fixture and returns it with its argv log.
func relaunchTurnFixture(t *testing.T) (*Controller, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	script, argvLog := relaunchTurnScript(t)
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
	ck.Require().NoError(err, "spawn turn claude child")
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(res.ChildID)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	return ctrl, res.ChildID, argvLog
}

// relaunchStartTurn sends one prompt so the fake claude starts a real turn.
func relaunchStartTurn(t *testing.T, c *Controller, childID string) {
	t.Helper()
	ch, ok := c.cm.Get(childID)
	assert.NewAborting(t).Require().True(ok, "child is not live")
	assert.NewAborting(t).Require().NoError(ch.Send([]byte(`{"type":"prompt","message":"go","id":"p1"}`)), "send prompt")
	awaitWithin(t, 5*time.Second, "the child is streaming", func() bool {
		ch, ok := c.cm.Get(childID)
		return ok && ch.Status() == protocol.StatusStreaming
	})
}

// A mid-turn edit waits for the turn; when claude's own result frame ends it,
// the idle transition triggers the relaunch. Repeated under -race because the
// stdout TurnEnd is published before the store shows idle.
func TestClaudeRelaunchMidTurnEditAppliesOnIdleFromStdoutFrames(t *testing.T) {
	for i := 0; i < 5; i++ {
		ck := assert.NewAborting(t)
		c, id, argvLog := relaunchTurnFixture(t)
		oldPid := relaunchChildPid(t, c, id)
		relaunchStartTurn(t, c, id)

		edited := []string{"Skill", "WebFetch"}
		_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
		ck.Require().NoError(err, "edit mid-turn (iteration %d)", i)
		ck.Eq(oldPid, relaunchChildPid(t, c, id), "a mid-turn edit must not stop the running turn (iteration %d)", i)

		started := time.Now()
		awaitWithin(t, 15*time.Second, fmt.Sprintf("iteration %d: relaunch", i), func() bool {
			ch, ok := c.cm.Get(id)
			if !ok || ch.PID() == oldPid {
				if time.Since(started) > 3*time.Second && time.Since(started) < 3*time.Second+20*time.Millisecond {
					snap, _ := c.st.Get(id)
					chStatus := "gone"
					if ok {
						chStatus = string(ch.Status())
					}
					c.claudeRelaunch.mu.Lock()
					st := c.claudeRelaunch.children[id]
					c.claudeRelaunch.mu.Unlock()
					t.Logf("DEBUG stuck iter=%d status=%s snap=%s await=%v written=%v inflight=%v tasks=%v state=%+v", i, chStatus, snap.Status, c.claudeDeliveries.awaitingAnswer(id), c.claudeDeliveries.userFramePending(id), c.captureFlights.inFlight(id), c.claudeTasks.open(id), st)
				}
				return false
			}
			return ch.Status() == protocol.StatusIdle
		})
		lines := relaunchArgvLines(t, argvLog, 2)
		ck.Eq("Skill,WebFetch", relaunchArgvFlag(lines[1], "--tools"), "the idle transition applies the edit (iteration %d)", i)
	}
}

// A stop that races the child's own exit must not leave the row
// "shutting_down" over "exited". A claude relaunch sends Interrupt before the
// shutdown ladder, and claude can exit on that interrupt; when handleChildExit
// finishes first, the stop's later shutting_down write used to land on the
// already-exited row, which stopClaudeExactClaimed then read as "current
// wrapper has not finished settling" and the relaunch gave up with the edit
// unapplied. Drive the interleaving directly: interrupt the child to exit
// (completing handleChildExit), then run the stop that writes shutting_down.
func TestClaudeRelaunchLateStopStatusDoesNotOverwriteExited(t *testing.T) {
	ck := assert.NewAborting(t)
	c, id, _ := relaunchTurnFixture(t)
	ch, ok := c.cm.Get(id)
	ck.Require().True(ok, "child is live")
	ck.Require().NoError(ch.Interrupt(), "interrupt the claude child")
	awaitWithin(t, 5*time.Second, "the child exits on the interrupt", func() bool {
		snap, ok := c.st.Get(id)
		_, live := c.cm.Get(id)
		return ok && snap.Status == protocol.StatusExited && !live
	})
	events, cancel := c.native.Subscribe(id)
	defer cancel()
	_, err := c.stopForKill(t.Context(), id, ch, false, time.Second, time.Second)
	ck.Require().NoError(err, "stopForKill on the already-exited child")
	snap := settingsSnapshot(t, c, id)
	ck.Eq(protocol.StatusExited, snap.Status, "the late shutting_down write must not overwrite exited")
	for _, ev := range drainEvents(events) {
		ck.True(ev.GetAgentStatus() == nil, "no agent_status may publish after the exit, got %+v", ev)
	}
}

// Two edits during one stdout-driven turn cause one relaunch at its idle end.
func TestClaudeRelaunchTwoEditsInOneTurnCauseOneRelaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	c, id, argvLog := relaunchTurnFixture(t)
	oldPid := relaunchChildPid(t, c, id)
	relaunchStartTurn(t, c, id)

	first := []string{"WebSearch"}
	second := []string{"WebFetch", "TaskStop"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &first})
	ck.Require().NoError(err, "first edit")
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &second})
	ck.Require().NoError(err, "second edit")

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
	launched, recorded := ctrl.launchedClaudeSelection(id)
	ck.Require().True(recorded, "the launch is recorded")
	ck.EqDeep(second, launched.tools, "the launched tools are the second edit")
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
// waits, and the task's end does not relaunch at once (the completion wakes a
// follow-up turn that reports it); the follow-up turn's end does.
func TestClaudeRelaunchWaitsForABackgroundTask(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	c.claudeTaskFallback = 30 * time.Second
	oldPid := relaunchChildPid(t, c, id)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "bg1", "local_agent")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a background subagent running")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a running background subagent must hold the relaunch")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches while the background subagent runs")

	// The task ends: the follow-up turn it wakes reports the result, and that
	// turn's end is the trigger, not the task end itself.
	claudeTaskFinished(c, id, gen, "bg1", "completed")
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a task ending must not relaunch before its follow-up turn ends")
	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the follow-up turn's end starts the relaunch")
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
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "the last task ending waits for the follow-up turn's end")
	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

// A task that ends with no follow-up turn (a stopped task) relaunches after
// the task-end fallback.
func TestClaudeRelaunchStoppedTaskEndsRelaunchesAfterFallback(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	c.claudeTaskFallback = 80 * time.Millisecond
	oldPid := relaunchChildPid(t, c, id)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "stopped1", "local_agent")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a task running")
	time.Sleep(30 * time.Millisecond)
	claudeTaskFinished(c, id, gen, "stopped1", "stopped")

	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the fallback applies the edit with no follow-up turn")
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
	ck.False(c.claudeTasks.open(id), "a process exit must clear its unreported tasks")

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

// A job that ends between the stop and the resume finds its owner exited. The
// replacement is told of it, once.
func TestClaudeRelaunchJobExitWhileStoppedIsDeliveredOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.evbuf = eventbuf.New(eventbuf.Config{}, clock.RealClock())
	ctrl.evbuf.SetAccepter(notifyAccepter{c: ctrl})
	ctrl.claudeListings.ttl = time.Nanosecond
	var id string
	var once sync.Once
	ended := make(chan struct{})
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		if snap, ok := ctrl.st.Get(id); ok && snap.Status == protocol.StatusExited {
			once.Do(func() {
				ctrl.handleJobEvent(jobExitedEvent("exec-1", "h1", id, "make check", 0))
				close(ended)
			})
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
	id = res.ChildID
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	oldPid := relaunchChildPid(t, ctrl, id)
	relaunchWithJob(t, ctrl, id)

	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err)
	relaunchWaitIdle(t, ctrl, id, oldPid)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the job did not end while the child was stopped")
	}
	const marker = "background job h1"
	awaitWithin(t, 15*time.Second, "the notice reaches the replacement", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the notice is delivered exactly once")
}

// An exit that comes after its relaunch gave up is an ordinary one: nobody is
// left to release a workspace that it would keep.
func TestClaudeExitAfterAnAbandonedRelaunchReleasesTheJobsWorkspace(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, _ := relaunchClaudeFixture(t, &servers, &tools)
	pool := relaunchWithJob(t, c, id)

	c.selfKilled.set(id, killMark{parent: true, relaunch: true})
	_, err := c.Kill(t.Context(), id, 0, 0)
	ck.Require().NoError(err)
	awaitWithin(t, 5*time.Second, "the job's workspace is released", func() bool {
		return slices.Contains(pool.releases(), wsRelease{"exec-1", "ws-job"})
	})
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
	_, err = c.relaunchClaude(t.Context(), id, claudeRelaunchOverride{session: "fresh"})
	ck.Require().True(errors.As(err, &ce), "relaunch must refuse a foreign row: %v", err)
	ck.Eq(protocol.ErrNotResumable, ce.Code, "refusal code")
	ck.StrContains(ce.Message, "a relaunch needs a current owned Claude child", "under-claim ownership refusal")
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "nothing may be stopped for a foreign row")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing may be launched for a foreign row")
}

// blockingCompactStore is a compactops.Store whose Open blocks once when armed,
// so a test can act inside the claim window of a relaunch.
type blockingCompactStore struct {
	armed   atomic.Bool
	calls   atomic.Int32
	blockAt int32
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingCompactStore) Open(context.Context, string) (compactops.Op, bool, error) {
	// The pre-claim idle check opens once before the claim and its inbox hold
	// exist; blocking on the under-claim open is what a test needs.
	if b.armed.Load() && b.calls.Add(1) == b.blockAt {
		b.once.Do(func() {
			close(b.entered)
			<-b.release
		})
	}
	return compactops.Op{}, false, nil
}

func (b *blockingCompactStore) Admit(context.Context, compactops.Op) (compactops.Op, error) {
	return compactops.Op{}, nil
}
func (b *blockingCompactStore) Get(context.Context, string) (compactops.Op, error) {
	return compactops.Op{}, nil
}
func (b *blockingCompactStore) FailedErrors(context.Context, []string) (map[string]string, error) {
	return nil, nil
}
func (b *blockingCompactStore) Advance(context.Context, string, string, compactops.Phase, compactops.Phase, compactops.Fields) (compactops.Op, error) {
	return compactops.Op{}, nil
}
func (b *blockingCompactStore) CancelOpen(context.Context, string, string, string) (compactops.Op, bool, error) {
	return compactops.Op{}, false, nil
}
func (b *blockingCompactStore) ForDaemon(context.Context, string) ([]compactops.Op, error) {
	return nil, nil
}
func (b *blockingCompactStore) DoneBoundary(context.Context, string, string) (string, error) {
	return "", nil
}

// A message accepted while a relaunch holds the claim stays in the durable
// inbox (not written to the process about to stop) and is delivered exactly
// once after the resume; the session id resumed is the live process's own.
func TestClaudeRelaunchHoldsInboxDuringTheClaimWindow(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 2, entered: make(chan struct{}), release: make(chan struct{})}
	ctrl.compactions = gate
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

	gate.armed.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}

	const marker = "hello-in-claim-window"
	_, err = ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: marker})
	ck.Require().NoError(err, "a message accepted in the claim window is queued, not refused")
	ck.NotStrContains(readFileOrEmpty(stdinLog), marker, "nothing may be written to the process about to stop")
	close(gate.release)

	relaunchWaitIdle(t, ctrl, id, oldPid)
	awaitWithin(t, 15*time.Second, "the message reaches the replacement", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the message is delivered exactly once")
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.StrContains(lines[1], "--resume fresh", "the session resumed is the live process's own")
}

// A send landing during the stop (shutting_down) window is accepted, deferred
// and delivered exactly once after the resume, not refused as shutting down.
func TestClaudeRelaunchSendDuringStopIsQueuedAndDeliveredOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaudeSlowStop(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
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
	awaitWithin(t, 10*time.Second, "the child is shutting down", func() bool {
		snap, ok := ctrl.st.Get(id)
		return ok && snap.Status == protocol.StatusShuttingDown
	})

	const marker = "hello-during-stop"
	_, err = ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: marker})
	ck.Require().NoError(err, "a send during a relaunch stop is queued durably, not refused as shutting down")
	ck.NotStrContains(readFileOrEmpty(stdinLog), marker, "nothing is written to the stopping process")

	relaunchWaitIdle(t, ctrl, id, oldPid)
	awaitWithin(t, 15*time.Second, "the message reaches the replacement", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the message is delivered exactly once")
}

// relaunchStdinClaudeSlowStop is relaunchStdinClaude with SIGINT ignored, so
// the stop pass through shutting_down long enough to be observed.
func relaunchStdinClaudeSlowStop(t *testing.T) (script, argvLog, stdinLog string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "slowclaude.sh")
	argvLog = filepath.Join(dir, "argv.log")
	stdinLog = filepath.Join(dir, "stdin.log")
	body := "#!/bin/bash\n" +
		"trap '' INT\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + argvLog + "\n" +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"while IFS= read -r line; do printf '%s\\n' \"$line\" >> " + stdinLog + "; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, argvLog, stdinLog
}

// A local abort restarts the child through Resume, which begins a fresh task
// set: an open task on the aborted process cannot block the next edit. The
// daraja abort restart clears the set with resetClaudeTasksForRestart.
func TestClaudeRelaunchAbortResetsTheTaskSet(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "t1", "local_agent")

	ck.Require().NoError(c.handleClaudeAbort(id), "abort restarts the child")
	awaitWithin(t, 15*time.Second, "the aborted child is relaunched", func() bool {
		ch, ok := c.cm.Get(id)
		return ok && ch.Status() == protocol.StatusIdle
	})
	relaunchArgvLines(t, argvLog, 2)
	ck.False(c.claudeTasks.open(id), "an abort restart clears the killed process's tasks")

	// The daraja abort restart's own reset call.
	gen = relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "t2", "local_bash")
	c.resetClaudeTasksForRestart(id)
	ck.False(c.claudeTasks.open(id), "a daraja abort restart clears the killed process's tasks")

	oldPid := relaunchChildPid(t, c, id)
	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit after the abort")
	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 3)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[2], "--tools"), "the edit after an abort relaunches")
}

// relaunchWithJob gives childID a job running in ws-job, and a home workspace.
func relaunchWithJob(t *testing.T, c *Controller, childID string) *fakePool {
	t.Helper()
	pool := &fakePool{}
	c.execPool = pool
	_, err := c.st.SetLabels(childID, map[string]string{"rafiki/workspace": "ws-home"}, nil)
	assert.NewAborting(t).Require().NoError(err)
	ev := jobRunningEvent("exec-1", "h1", childID, "npm run dev")
	ev.WorkspaceID = "ws-job"
	c.handleJobEvent(ev)
	return pool
}

// A rafiki workspace job may never end, so it does not hold the relaunch: its
// workspace outlives the stop and is released when the child exits for good,
// also when the job has ended by then.
func TestClaudeRelaunchKeepsARunningJob(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	pool := relaunchWithJob(t, c, id)
	oldPid := relaunchChildPid(t, c, id)

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a rafiki job running")
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
	awaitWithin(t, 5*time.Second, "the home workspace is released", func() bool { return len(pool.releases()) > 0 })
	c.claudeRelaunch.wg.Wait()
	ck.EqDeep([]wsRelease{{"", "ws-home"}}, pool.releases(), "the job's workspace is kept")
	ck.Eq(1, c.runningJobsFor(id))

	c.handleJobEvent(jobExitedEvent("exec-1", "h1", id, "npm run dev", 0))
	_, err = c.Kill(t.Context(), id, 0, 0)
	ck.Require().NoError(err)
	awaitWithin(t, 5*time.Second, "the kept workspace is released", func() bool {
		return slices.Contains(pool.releases(), wsRelease{"exec-1", "ws-job"})
	})
}

// A job that ends while the relaunch lists the tools has its notice held for
// the replacement, so its workspace, which has the output, is kept too.
func TestClaudeRelaunchKeepsAJobThatEndsBeforeTheStop(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, _ := relaunchClaudeFixture(t, &servers, &tools)
	pool := relaunchWithJob(t, c, id)
	c.claudeListings.ttl = time.Nanosecond
	c.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		c.handleJobEvent(jobExitedEvent("exec-1", "h1", id, "npm run dev", 0))
		return claudeListingInventory(), nil
	}
	oldPid := relaunchChildPid(t, c, id)

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err)
	relaunchWaitIdle(t, c, id, oldPid)
	awaitWithin(t, 5*time.Second, "the home workspace is released", func() bool { return len(pool.releases()) > 0 })
	c.claudeRelaunch.wg.Wait()
	ck.Eq(0, c.runningJobsFor(id), "the job ended before the stop")
	ck.EqDeep([]wsRelease{{"", "ws-home"}}, pool.releases())
	ck.True(c.keptWorkspaces.has(jobWorkspace{"exec-1", "ws-job"}))
}

// A relaunch that cannot start the replacement leaves an exited child, whose
// jobs end with it.
func TestClaudeRelaunchFailedResumeReleasesTheJobsWorkspace(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, _ := relaunchClaudeFixture(t, &servers, &tools)
	pool := relaunchWithJob(t, c, id)
	ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) {
		s.WorkspaceTools = ""
		s.SecretSet = []string{"all"}
	}), "make the resume refuse")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err)
	awaitWithin(t, 15*time.Second, "the job's workspace is released", func() bool {
		return slices.Contains(pool.releases(), wsRelease{"exec-1", "ws-job"})
	})
	c.claudeRelaunch.wg.Wait()
	ck.Eq(0, c.runningJobsFor(id))
	ck.Eq(protocol.StatusExited, settingsSnapshot(t, c, id).Status)
}

// A Claude task lives inside the process, so it still holds the relaunch while
// a rafiki job runs beside it.
func TestClaudeRelaunchHeldByAClaudeTaskBesideAJob(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	relaunchWithJob(t, c, id)
	oldPid := relaunchChildPid(t, c, id)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "t1", "local_bash")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a claude task running")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a running claude task must hold the relaunch")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches while the task runs")

	c.resetClaudeTasksForRestart(id)
	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

// rateWatchSnapshot reads childID's watch state under its lock: a test must
// not read the state pointer's fields while a timer goroutine may write them.
func rateWatchSnapshot(c *Controller, childID string) (known, armed bool, attempts int) {
	c.rateWatch.mu.Lock()
	defer c.rateWatch.mu.Unlock()
	st := c.rateWatch.stateLocked(childID, false)
	if st == nil {
		return false, false, 0
	}
	return true, st.timer != nil, st.attempts
}

// A pending rate-limit auto-resume survives the relaunch stop and fires
// against the resumed child.
func TestClaudeRelaunchKeepsAPendingRateLimitResume(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	shrinkRateWatch(t, c)
	oldPid := relaunchChildPid(t, c, id)
	c.RateLimited(id, time.Now().Add(2*time.Second))
	if known, armed, _ := rateWatchSnapshot(c, id); !known || !armed {
		t.Fatal("RateLimited did not arm a pending resume")
	}

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
	if known, armed, attempts := rateWatchSnapshot(c, id); !known || (!armed && attempts == 0) {
		t.Fatal("the relaunch stop dropped the pending rate-limit auto-resume")
	}
	ck.GreaterOrEqual(1, waitForResumePrompts(t, c, id, 1, 8*time.Second), "the resumed child never received the continuation prompt")
}

// relaunchSettleFixture spawns a claude child whose controller has a capturing
// event buffer attached BEFORE the spawn (a running controller's evbuf is read
// by its child goroutines, so it must not be replaced after launch) and gives
// the child a parent, so a test can see the "exited" settle the parent would
// be woken with.
func relaunchSettleFixture(t *testing.T, beforeEdit func(c *Controller, id string)) (*Controller, string, *clock.FakeClock, *capturedFlush) {
	t.Helper()
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	c := newTestController(t)
	clk := clock.NewFakeClock(time.Unix(0, 0))
	buf := eventbuf.New(eventbuf.Config{Debounce: 5 * time.Second}, clk)
	cap := &capturedFlush{}
	buf.SetFlush(cap.fn)
	buf.SetBusy(func(string) bool { return false })
	c.evbuf = buf
	c.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	c.st.Insert(&childstore.Session{ChildID: "c_coord", Status: protocol.StatusIdle, StartedAt: time.Now()})
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	res, err := c.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
		ClaudeMCPServers: &servers, ClaudeTools: &tools,
	}, users.Identity{})
	ck.Require().NoError(err, "spawn claude child")
	id := res.ChildID
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := c.cm.Get(id)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) {
		s.Labels[childstore.LabelParent] = "c_coord"
		s.Labels[childstore.LabelRoot] = "c_coord"
	}), "give the child a parent")
	if beforeEdit != nil {
		beforeEdit(c, id)
	}
	return c, id, clk, cap
}

func parentExitedSettles(cap *capturedFlush) int {
	n := 0
	for _, b := range cap.batches() {
		if b.childID != "c_coord" {
			continue
		}
		for _, f := range b.fragments {
			if strings.Contains(f, "exited") {
				n++
			}
		}
	}
	return n
}

// A successful relaunch sends the parent no "exited" settle; a failed resume
// still reports the exit it is.
func TestClaudeRelaunchParentSettle(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Run("success sends no exited settle", func(t *testing.T) {
		c, id, clk, cap := relaunchSettleFixture(t, nil)
		oldPid := relaunchChildPid(t, c, id)
		edited := []string{"Skill", "WebSearch"}
		_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
		ck.Require().NoError(err, "edit")
		relaunchWaitIdle(t, c, id, oldPid)
		clk.Advance(6 * time.Second)
		ck.Eq(0, parentExitedSettles(cap), "a successful relaunch must not wake the parent with exited")
	})

	t.Run("failed resume still reports the exit", func(t *testing.T) {
		c, id, clk, cap := relaunchSettleFixture(t, func(c *Controller, id string) {
			ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) {
				s.WorkspaceTools = ""
				s.SecretSet = []string{"all"}
			}), "make the resume refuse")
		})
		edited := []string{"Skill", "WebSearch"}
		_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
		ck.Require().NoError(err, "edit")
		awaitWithin(t, 15*time.Second, "the parent is told the child exited", func() bool {
			clk.Advance(6 * time.Second)
			return parentExitedSettles(cap) > 0
		})
	})
}

// An edit stored while claude tasks are running warns with the counts, and no
// open task means no warning; killing and resuming the child then launches
// with the stored selection.
func TestClaudeRelaunchPendingEditWarnsAndKillResumeAppliesIt(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)

	// No open task: no warning.
	quiet := []string{"Skill", "WebSearch"}
	res, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &quiet})
	ck.Require().NoError(err, "edit without tasks")
	ck.Empty(res.Warnings, "no open task means no warning")
	relaunchWaitIdle(t, c, id, relaunchChildPid(t, c, id))
	relaunchArgvLines(t, argvLog, 2)
	time.Sleep(100 * time.Millisecond)

	// One command and one subagent open: the warning names both counts.
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "cmd1", "local_bash")
	claudeTaskStarted(c, id, gen, "agent1", "local_agent")
	c.claudeTaskFallback = 30 * time.Second
	edited := []string{"Skill", "WebFetch"}
	res, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit while tasks run")
	ck.Require().Len(res.Warnings, 1, "one pending warning")
	ck.Eq("the new tools apply when claude's background tasks end (2 running: 1 command(s), 1 subagent(s)); to apply them now, kill the agent and resume it",
		res.Warnings[0], "warning text with both counts")
	ck.Len(relaunchArgvLines(t, argvLog, 2), 2, "a held edit launches nothing")

	// Kill and resume the child: it launches with the stored selection.
	killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = c.Kill(killCtx, id, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "kill")
	waitForExited(t, c.st, id, 5*time.Second)
	_, err = c.Resume(t.Context(), id, "")
	ck.Require().NoError(err, "resume")
	lines := relaunchArgvLines(t, argvLog, 3)
	ck.Eq("Skill,WebFetch", relaunchArgvFlag(lines[2], "--tools"), "kill and resume launches with the stored selection")
}

// A message deferred by the relaunch hold is delivered once when the edit is
// put back under the claim and the relaunch is abandoned without a resume.
func TestClaudeRelaunchPutBackDeliversTheDeferredMessageOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 2, entered: make(chan struct{}), release: make(chan struct{})}
	ctrl.compactions = gate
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

	gate.armed.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}
	const marker = "hello-put-back"
	_, err = ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: marker})
	ck.Require().NoError(err, "message accepted in the claim window")
	ck.NotStrContains(readFileOrEmpty(stdinLog), marker, "held while the relaunch runs")

	// Put the edit back before the claim is released: the relaunch ends with
	// no resume, and the deferred row must deliver to the still-live child.
	original := []string{"Skill"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &original})
	ck.Require().NoError(err, "put the edit back")
	close(gate.release)

	awaitWithin(t, 15*time.Second, "the deferred message is delivered", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the deferred message is delivered exactly once")
	ck.Eq(oldPid, relaunchChildPid(t, ctrl, id), "a put-back edit must not restart the child")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a put-back edit launches nothing")
}

// relaunchSlowAnswerClaude logs stdin and, for each line, waits for a release
// file before answering with an assistant frame and a result frame, so a test
// can hold the gap between the write and claude's own answer without a sleep.
func relaunchSlowAnswerClaude(t *testing.T) (script, argvLog, stdinLog, release string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "slowanswer.sh")
	argvLog = filepath.Join(dir, "argv.log")
	stdinLog = filepath.Join(dir, "stdin.log")
	release = filepath.Join(dir, "release-answer")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + argvLog + "\n" +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"n=0\n" +
		"while IFS= read -r line; do\n" +
		"  printf '%s\\n' \"$line\" >> " + stdinLog + "\n" +
		"  n=$((n+1))\n" +
		"  while [ ! -f " + release + " ]; do sleep 0.02; done\n" +
		"  printf '%s\\n' \"{\\\"type\\\":\\\"assistant\\\",\\\"message\\\":{\\\"id\\\":\\\"msg-$n\\\",\\\"role\\\":\\\"assistant\\\",\\\"model\\\":\\\"claude-opus-4-8\\\",\\\"content\\\":[{\\\"type\\\":\\\"text\\\",\\\"text\\\":\\\"working\\\"}]}}\"\n" +
		"  printf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, argvLog, stdinLog, release
}

// A daemon-pushed row (no delivery uuid) written just before the hold is not
// lost: the process that was handed it is allowed to answer before the
// relaunch stops it, and the row is delivered exactly once.
func TestClaudeRelaunchPushedRowHoldsUntilTheProcessAnswers(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog, release := relaunchSlowAnswerClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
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

	const marker = "pushed-report"
	_, err = ctrl.inboxStore.Accept(t.Context(), inbox.Inbound{
		ChildID: id, Mode: inbox.ModePrompt, Text: marker, Source: "subagents",
	})
	ck.Require().NoError(err, "accept a pushed row")
	ck.Require().NoError(ctrl.inbox.Deliver(t.Context(), id, "subagents"), "deliver the pushed row")
	awaitWithin(t, 5*time.Second, "the pushed row reaches the process", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})

	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit right after the pushed write")
	time.Sleep(200 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, ctrl, id), "the process handed a pushed row must answer before the relaunch")

	// The fake now answers (assistant clears the mark, result ends the turn)
	// and the idle transition then relaunches.
	ck.NoError(os.WriteFile(release, nil, 0o600))
	relaunchWaitIdle(t, ctrl, id, oldPid, 30*time.Second)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the pushed row is delivered exactly once")
}

// A follow-up turn whose first request is in flight longer than the task-end
// fallback is not killed: a capture in flight holds the relaunch.
func TestClaudeRelaunchFollowUpInFlightLongerThanFallbackIsNotKilled(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	c.claudeTaskFallback = 80 * time.Millisecond
	oldPid := relaunchChildPid(t, c, id)
	gen := relaunchGen(t, c, id)
	claudeTaskStarted(c, id, gen, "stopped1", "local_agent")
	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit")

	// The follow-up turn's request is in flight before the status flips.
	permit, ok := c.ReserveCapture(t.Context(), server.CaptureIntake{Session: id, HasStore: true})
	ck.Require().True(ok, "reserve the follow-up request's capture")
	claudeTaskFinished(c, id, gen, "stopped1", "stopped")
	time.Sleep(400 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a follow-up request in flight must hold the relaunch past the fallback")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing launches while the follow-up request runs")

	permit.Done()
	publishTurnEnd(c, id)
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

// A rate-limit auto-resume whose timer fires while a relaunch holds the claim
// is delivered once, against the resumed child, never as a second nudge.
func TestClaudeRelaunchRateLimitTimerMidRelaunchNudgesOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 2, entered: make(chan struct{}), release: make(chan struct{})}
	c, id, argvLog := relaunchClaudeFixtureWith(t, &servers, &tools, func(c *Controller) { c.compactions = gate })
	shrinkRateWatch(t, c)
	oldPid := relaunchChildPid(t, c, id)
	gate.armed.Store(true)
	c.RateLimited(id, time.Now().Add(30*time.Millisecond))
	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}
	time.Sleep(150 * time.Millisecond) // the rate-limit timer fires inside the claim window
	close(gate.release)

	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
	awaitWithin(t, 10*time.Second, "the continuation prompt reaches the resumed child", func() bool {
		ch, ok := c.cm.Get(id)
		if !ok {
			return false
		}
		for _, f := range ch.InSnapshot() {
			if strings.Contains(string(f), rateLimitResumeText) {
				return true
			}
		}
		return false
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, waitForResumePrompts(t, c, id, 1, time.Second), "exactly one continuation prompt is delivered")
	if _, _, attempts := rateWatchSnapshot(c, id); attempts > 1 {
		t.Fatalf("a second rate-limit attempt was spent: %d", attempts)
	}
}

// The user-frame mark counts writes against assistant answers, so a frame
// written after the previous turn's assistant frame stays pending across that
// turn's idle transition.
func TestClaudeUserFramePendingCountsEachWrite(t *testing.T) {
	ck := assert.NewAborting(t)
	var r claudeDeliveryRegistry
	r.markUserWritten("c_1")
	r.answerUserWritten("c_1")
	ck.False(r.userFramePending("c_1"), "an answered write is not pending")
	r.markUserWritten("c_1")
	ck.True(r.userFramePending("c_1"), "a write during the previous turn's tail is still pending")
	r.markUserWritten("c_1")
	r.answerUserWritten("c_1")
	ck.False(r.userFramePending("c_1"), "a later assistant frame answers every write so far")
}

// relaunchTailClaude answers each stdin line with an assistant frame and a
// result frame, and waits before reading the next line, so a test can write a
// second frame in the tail of the first turn and edit while the child is idle.
func relaunchTailClaude(t *testing.T) (script, argvLog, stdinLog string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "tailclaude.sh")
	argvLog = filepath.Join(dir, "argv.log")
	stdinLog = filepath.Join(dir, "stdin.log")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + argvLog + "\n" +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"n=0\n" +
		"while IFS= read -r line; do\n" +
		"  n=$((n+1))\n" +
		"  printf '%s\\n' \"$line\" >> " + stdinLog + "\n" +
		"  printf '%s\\n' \"{\\\"type\\\":\\\"assistant\\\",\\\"message\\\":{\\\"id\\\":\\\"msg-$n\\\",\\\"role\\\":\\\"assistant\\\",\\\"model\\\":\\\"claude-opus-4-8\\\",\\\"content\\\":[{\\\"type\\\":\\\"text\\\",\\\"text\\\":\\\"working\\\"}]}}\"\n" +
		"  sleep 0.4\n" +
		"  printf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"fresh\",\"model\":\"claude-opus-4-8\"}'\n" +
		"  if [ \"$n\" = 1 ]; then sleep 1.5; fi\n" +
		"done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, argvLog, stdinLog
}

// A frame written in a turn's tail stays pending after that turn ends: an edit
// at idle waits for it instead of stopping the process before it reads it.
func TestClaudeRelaunchTailRowStaysHeldAcrossTheTurnsIdle(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchTailClaude(t)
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
	ck.Require().NoError(err, "spawn claude child")
	id := res.ChildID
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	oldPid := relaunchChildPid(t, ctrl, id)
	const tailLine = `{"type":"prompt","message":"tail-row","id":"p2"}`
	ck.Require().NoError(ctrl.sendFrame(id, json.RawMessage(`{"type":"prompt","message":"first","id":"p1"}`)), "first prompt")
	awaitWithin(t, 5*time.Second, "the first turn is streaming", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.Status() == protocol.StatusStreaming
	})
	// Written in the tail of the first turn: after its assistant frame, before
	// its result frame.
	ck.Require().NoError(ctrl.sendFrame(id, json.RawMessage(tailLine)), "tail prompt")

	awaitWithin(t, 5*time.Second, "the first turn ends", func() bool {
		snap, ok := ctrl.st.Get(id)
		return ok && snap.Status == protocol.StatusIdle
	})
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit at idle with a tail frame pending")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, ctrl, id), "a tail frame keeps the process alive until claude answers it")

	awaitWithin(t, 15*time.Second, "the tail turn ends and the edit applies", func() bool {
		ch, ok := ctrl.cm.Get(id)
		return ok && ch.PID() != oldPid && ch.Status() == protocol.StatusIdle
	})
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), "tail-row"), "the tail frame is delivered exactly once")
}

// A daemon-pushed row whose delivery passed the hold check before a relaunch
// set it must not be written to the process about to stop: the mark rechecks
// the hold, leaves the row pending, and the replacement receives it once.
func TestClaudeRelaunchPushedMessagePastHoldCheckIsNotLost(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	raw, rerr := os.ReadFile(script)
	ck.Require().NoError(rerr, "read fake")
	body := strings.Replace(string(raw), `printf '%s\n' "$line" >>`, `printf '%s %s\n' "$$" "$line" >>`, 1)
	ck.NotEq(string(raw), body, "the fake logs the writing pid")
	ck.Require().NoError(os.WriteFile(script, []byte(body), 0o755), "rewrite fake")
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 3, entered: make(chan struct{}), release: make(chan struct{})}
	ctrl.compactions = gate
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

	inSend, goSend := make(chan struct{}), make(chan struct{})
	first := true
	ctrl.sendFrameFn = func(childID string, f json.RawMessage) error {
		if first {
			first = false
			close(inSend)
			<-goSend
		}
		return ctrl.sendFrame(childID, f)
	}
	const marker = "job-exit-notice"
	_, err = ctrl.inboxStore.Accept(t.Context(), inbox.Inbound{
		ChildID: id, Mode: inbox.ModePrompt, Text: marker, Source: "subagents",
	})
	ck.Require().NoError(err, "accept a pushed row")
	done := make(chan error, 1)
	go func() { done <- ctrl.inbox.Deliver(context.Background(), id, "subagents") }()
	<-inSend // past deliverInbox's hold check, before the mark
	gate.armed.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}
	// prepare has already read userFramePending=false; let the parked write try.
	close(goSend)
	ck.ErrorIs(<-done, errInboxRelaunchHeld, "the write is refused once the hold is seen")
	ck.NotStrContains(readFileOrEmpty(stdinLog), marker, "nothing is written to the process about to stop")
	close(gate.release)

	newPid := relaunchWaitIdle(t, ctrl, id, oldPid)
	wroteBy := func(pid int) bool {
		for _, line := range strings.Split(readFileOrEmpty(stdinLog), "\n") {
			if strings.HasPrefix(line, fmt.Sprintf("%d ", pid)) && strings.Contains(line, marker) {
				return true
			}
		}
		return false
	}
	awaitWithin(t, 15*time.Second, "the pushed row reaches the replacement", func() bool { return wroteBy(newPid) })
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the pushed row is delivered exactly once")
	ck.False(wroteBy(oldPid), "the stopped process never received the row")
	pend, perr := ctrl.inboxStore.Pending(context.Background(), id)
	ck.Require().NoError(perr, "pending rows")
	ck.Len(pend, 0, "the row is consumed once the replacement took it")
}

// A cold listing is warmed before the old process is stopped, so the child is
// not down while a 45-second listing runs; the relaunch proceeds when it ends.
func TestClaudeRelaunchWarmsListingBeforeStopping(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	ctrl := newTestController(t)
	var calls atomic.Int32
	var block atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	ctrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		calls.Add(1)
		if block.Load() {
			once.Do(func() {
				close(entered)
				<-release
			})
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

	ctrl.claudeListings.mu.Lock()
	ctrl.claudeListings.entries = nil
	ctrl.claudeListings.mu.Unlock()
	block.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never started its listing")
	}
	time.Sleep(250 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, ctrl, id), "the old process stays alive while the listing runs")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "nothing is stopped or launched while the listing runs")
	close(release)

	newPid := relaunchWaitIdle(t, ctrl, id, oldPid)
	ck.NotEq(oldPid, newPid, "the relaunch proceeds after the listing")
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the relaunch runs the new tools")
	ck.StrContains(lines[1], "mcp__claude_ai_Notion", "the relaunch keeps denying the unselected servers")
	ck.Eq(int32(2), calls.Load(), "the listing ran once at spawn and once warmed before the stop")
}

// blockedWarmUp is a claude child whose listing cache was cleared and whose
// next listing fetch blocks until release, so a test can act inside the
// warm-up window that runs while the old process is still live.
type blockedWarmUp struct {
	ctrl    *Controller
	id      string
	oldPid  int
	argvLog string
	release func()
}

// blockedWarmUpFixture spawns a claude child, clears its listing cache and
// starts an edit that reaches the blocked listing warm-up, returning once the
// warm-up has entered the fetch.
func blockedWarmUpFixture(t *testing.T) blockedWarmUp {
	t.Helper()
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	ctrl := newTestController(t)
	var block atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	ctrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		if block.Load() {
			once.Do(func() {
				close(entered)
				<-release
			})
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

	ctrl.claudeListings.mu.Lock()
	ctrl.claudeListings.entries = nil
	ctrl.claudeListings.mu.Unlock()
	block.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit claude_tools")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never started its listing")
	}
	return blockedWarmUp{ctrl: ctrl, id: id, oldPid: oldPid, argvLog: argvLog, release: func() { close(release) }}
}

// A turn that starts during the listing warm-up (the old process stays live
// for the whole cold listing) must not be stopped by the relaunch that
// follows: the conditions are re-read after the warm-up and the attempt ends
// with no stop, leaving the edit to apply at the turn's end.
func TestClaudeRelaunchTurnStartDuringWarmUpSkipsTheStop(t *testing.T) {
	ck := assert.NewAborting(t)
	f := blockedWarmUpFixture(t)
	_, ok := f.ctrl.st.SetStatus(f.id, protocol.StatusStreaming)
	ck.Require().True(ok, "seed a turn starting during the warm-up")
	f.release()
	time.Sleep(400 * time.Millisecond)
	ck.Eq(f.oldPid, relaunchChildPid(t, f.ctrl, f.id), "a turn started during the warm-up keeps the old process")
	ck.Len(relaunchArgvLines(t, f.argvLog, 1), 1, "nothing is stopped or launched")

	// The edit was deferred, not dropped: it applies at the turn's end.
	_, ok = f.ctrl.st.SetStatus(f.id, protocol.StatusIdle)
	ck.Require().True(ok, "seed the turn's end")
	publishTurnEnd(f.ctrl, f.id)
	newPid := relaunchWaitIdle(t, f.ctrl, f.id, f.oldPid)
	ck.NotEq(f.oldPid, newPid, "the deferred edit applies once the turn ends")
	lines := relaunchArgvLines(t, f.argvLog, 2)
	ck.Eq("Skill,WebSearch", relaunchArgvFlag(lines[1], "--tools"), "the deferred relaunch runs the new tools")
}

// An edit put back during the listing warm-up cancels the relaunch before the
// stop: the old process survives and nothing is launched.
func TestClaudeRelaunchPutBackDuringWarmUpSkipsTheStop(t *testing.T) {
	ck := assert.NewAborting(t)
	f := blockedWarmUpFixture(t)
	original := []string{"Skill"}
	_, err := f.ctrl.SetChildSettings(t.Context(), f.id, protocol.SettingsChange{ClaudeTools: &original})
	ck.Require().NoError(err, "put the edit back during the warm-up")
	f.release()
	time.Sleep(500 * time.Millisecond)
	ck.Eq(f.oldPid, relaunchChildPid(t, f.ctrl, f.id), "a put-back edit must not restart the child")
	ck.Len(relaunchArgvLines(t, f.argvLog, 1), 1, "a put-back edit launches nothing")
	launched, recorded := f.ctrl.launchedClaudeSelection(f.id)
	ck.Require().True(recorded, "the launch is recorded")
	ck.EqDeep(original, launched.tools, "the launch keeps its tools")
}

// A daemon-pushed row deferred by the hold is delivered once after a
// successful resume (every source is drained, not only direct messages).
func TestClaudeRelaunchPushedRowDeferredThenResumed(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 2, entered: make(chan struct{}), release: make(chan struct{})}
	ctrl.compactions = gate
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

	gate.armed.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}
	const marker = "pushed-during-hold"
	_, err = ctrl.inboxStore.Accept(t.Context(), inbox.Inbound{
		ChildID: id, Mode: inbox.ModePrompt, Text: marker, Source: "subagents",
	})
	ck.Require().NoError(err, "accept a pushed row during the hold")
	if derr := ctrl.inbox.Deliver(t.Context(), id, "subagents"); derr != nil && !errors.Is(derr, errInboxRelaunchHeld) {
		ck.NoError(derr, "the pushed row is deferred, not failed")
	}
	ck.NotStrContains(readFileOrEmpty(stdinLog), marker, "the pushed row is deferred while the hold is set")
	close(gate.release)

	relaunchWaitIdle(t, ctrl, id, oldPid)
	awaitWithin(t, 15*time.Second, "the pushed row reaches the replacement", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the pushed row is delivered exactly once after the resume")
}

// The same pushed row, deferred by a hold that is abandoned by a put-back,
// delivers once when the hold is released without resuming.
func TestClaudeRelaunchPushedRowDeferredThenPutBack(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog, stdinLog := relaunchStdinClaude(t)
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 2, entered: make(chan struct{}), release: make(chan struct{})}
	ctrl.compactions = gate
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

	gate.armed.Store(true)
	edited := []string{"Skill", "WebSearch"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}
	const marker = "pushed-put-back"
	_, err = ctrl.inboxStore.Accept(t.Context(), inbox.Inbound{
		ChildID: id, Mode: inbox.ModePrompt, Text: marker, Source: "subagents",
	})
	ck.Require().NoError(err, "accept a pushed row during the hold")
	if derr := ctrl.inbox.Deliver(t.Context(), id, "subagents"); derr != nil && !errors.Is(derr, errInboxRelaunchHeld) {
		ck.NoError(derr, "the pushed row is deferred, not failed")
	}
	ck.NotStrContains(readFileOrEmpty(stdinLog), marker, "deferred while the hold is set")
	original := []string{"Skill"}
	_, err = ctrl.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &original})
	ck.Require().NoError(err, "put the edit back")
	close(gate.release)

	awaitWithin(t, 15*time.Second, "the pushed row reaches the still-live child", func() bool {
		return strings.Contains(readFileOrEmpty(stdinLog), marker)
	})
	time.Sleep(400 * time.Millisecond)
	ck.Eq(1, strings.Count(readFileOrEmpty(stdinLog), marker), "the pushed row is delivered exactly once after the put-back")
	ck.Eq(oldPid, relaunchChildPid(t, ctrl, id), "a put-back edit must not restart the child")
}

// A capture flight's Done landing after the idle check triggers the check
// again when the last request completes.
func TestClaudeRelaunchCaptureDoneAfterIdleTriggersTheCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	c, id, argvLog := relaunchClaudeFixture(t, &servers, &tools)
	oldPid := relaunchChildPid(t, c, id)
	permit, ok := c.ReserveCapture(t.Context(), server.CaptureIntake{Session: id, HasStore: true})
	ck.Require().True(ok, "reserve a capture in flight")

	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit with a request in flight")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a request in flight holds the relaunch")

	permit.Done() // the permit's Done lands after the idle check saw it in flight
	relaunchWaitIdle(t, c, id, oldPid)
	relaunchArgvLines(t, argvLog, 2)
}

// A rate-limit auto-resume whose timer fired while a relaunch held the claim
// stays pending when the edit is put back and the relaunch is abandoned.
func TestClaudeRelaunchPutBackKeepsPendingRateLimitResume(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	gate := &blockingCompactStore{blockAt: 2, entered: make(chan struct{}), release: make(chan struct{})}
	c, id, argvLog := relaunchClaudeFixtureWith(t, &servers, &tools, func(c *Controller) { c.compactions = gate })
	shrinkRateWatch(t, c)
	oldPid := relaunchChildPid(t, c, id)
	gate.armed.Store(true)
	c.RateLimited(id, time.Now().Add(30*time.Millisecond))
	edited := []string{"Skill", "WebSearch"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &edited})
	ck.Require().NoError(err, "edit")
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the relaunch never reached its claim window")
	}
	time.Sleep(120 * time.Millisecond) // the timer fires while the relaunch holds the claim
	original := []string{"Skill"}
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{ClaudeTools: &original})
	ck.Require().NoError(err, "put the edit back")
	close(gate.release)

	ck.GreaterOrEqual(1, waitForResumePrompts(t, c, id, 1, 10*time.Second), "a put-back relaunch dropped the pending rate-limit resume")
	time.Sleep(300 * time.Millisecond)
	ck.Eq(1, waitForResumePrompts(t, c, id, 1, time.Second), "exactly one continuation prompt is delivered")
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a put-back edit must not restart the child")
	ck.Len(relaunchArgvLines(t, argvLog, 1), 1, "a put-back edit launches nothing")
}

// relaunchGatewayFixture spawns a claude child whose gateway server list is the
// spawn's own mcp_servers set, on a proxied daemon, so each launch's
// --mcp-config lists one entry per gateway server. The central mcp.json serves
// servers a, b and c.
func relaunchGatewayFixture(t *testing.T, script, argvLog string, gateway []string) (*Controller, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{
		"a":{"command":"echo"},
		"b":{"command":"echo"},
		"c":{"command":"echo"}}}`))
	ctrl := newTestController(t)
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	// Only a proxied launch injects the per-server gateway entries.
	ctrl.proxyURL = "http://127.0.0.1:9"
	ctrl.proxyToken = "tok-boot"
	servers := []string{"claude_ai_Linear"}
	tools := []string{"Skill"}
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
		MCPServers: gateway, ClaudeMCPServers: &servers, ClaudeTools: &tools,
	}, users.Identity{})
	ck.Require().NoError(err, "spawn gateway claude child")
	awaitWithin(t, 5*time.Second, "initial claude session id", func() bool {
		ch, ok := ctrl.cm.Get(res.ChildID)
		return ok && ch.Metadata().SessionID != ""
	})
	relaunchArgvLines(t, argvLog, 1)
	return ctrl, res.ChildID, argvLog
}

// relaunchLaunchedGateway reads the gateway server list childID's launch
// recorded, and fails when no launch recorded one at all.
func relaunchLaunchedGateway(t *testing.T, c *Controller, id string) []string {
	t.Helper()
	sel, ok := c.launchedClaudeSelection(id)
	assert.NewAborting(t).True(ok, "a launch record exists for %s", id)
	return sel.gateway
}

// relaunchMCPConfigEntries reads the server names a launch's --mcp-config
// lists: rafiki's own entry plus one per gateway server. The element names a
// staged file, and an inline document is accepted too.
func relaunchMCPConfigEntries(t *testing.T, line string) []string {
	t.Helper()
	ck := assert.NewAborting(t)
	ref := relaunchArgvFlag(line, "--mcp-config")
	ck.Require().NotEq("", ref, "the launch carries an --mcp-config element: %s", line)
	raw := []byte(ref)
	if !strings.HasPrefix(ref, "{") {
		var err error
		raw, err = os.ReadFile(ref)
		ck.Require().NoError(err, "read staged mcp config %s", ref)
	}
	var doc struct {
		MCPServers map[string]json.RawMessage `json:"mcpServers"`
	}
	ck.Require().NoError(json.Unmarshal(raw, &doc), "mcp config JSON")
	names := make([]string, 0, len(doc.MCPServers))
	for name := range doc.MCPServers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// An idle edit of a claude agent's rafiki MCP servers relaunches it once with
// the new gateway server entries and the same session.
func TestClaudeRelaunchGatewayEditReusesTheSession(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	c, id, argvLog := relaunchGatewayFixture(t, script, argvLog, []string{"a"})
	oldPid := relaunchChildPid(t, c, id)
	ck.EqDiff([]string{"a", "rafiki"}, relaunchMCPConfigEntries(t, relaunchArgvLines(t, argvLog, 1)[0]),
		"the spawn lists the gateway server the operator chose")

	added := []string{"a", "b"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{MCPServerSet: &added})
	ck.Require().NoError(err, "edit mcp_servers")

	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.EqDiff([]string{"a", "b", "rafiki"}, relaunchMCPConfigEntries(t, lines[1]),
		"the relaunch lists the new gateway server entries")
	ck.StrContains(lines[1], "--resume fresh", "the relaunch resumes the same session")

	// One edit is one relaunch: the launched list is now the stored one.
	time.Sleep(300 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 2), 2, "a single edit relaunches once")
	ck.EqDeep(added, settingsSnapshot(t, c, id).MCPServerSet, "the stored list is the edit")
	ck.EqDeep(added, relaunchLaunchedGateway(t, c, id), "the launched list is the edit")
}

// A gateway edit made mid-turn waits for the turn to end, and one put back
// before the turn ends restarts nothing. The running process keeps its launched
// gateway list until the relaunch.
func TestClaudeRelaunchGatewayEditMidTurnWaitsAndPutBackDoesNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := relaunchTurnScript(t)
	c, id, argvLog := relaunchGatewayFixture(t, script, argvLog, []string{"a"})
	oldPid := relaunchChildPid(t, c, id)
	relaunchStartTurn(t, c, id)

	added := []string{"a", "b"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{MCPServerSet: &added})
	ck.Require().NoError(err, "edit mcp_servers mid-turn")
	ck.Eq(oldPid, relaunchChildPid(t, c, id), "a mid-turn edit must not stop the running turn")
	ck.EqDeep(added, settingsSnapshot(t, c, id).MCPServerSet, "the edit is stored")
	ck.Nil(relaunchLaunchedGateway(t, c, id), "the running process keeps the list it launched with")

	// The turn's own result frame ends it and the relaunch applies the edit.
	relaunchWaitIdle(t, c, id, oldPid)
	lines := relaunchArgvLines(t, argvLog, 2)
	ck.EqDiff([]string{"a", "b", "rafiki"}, relaunchMCPConfigEntries(t, lines[1]),
		"the relaunch after the turn lists the new server entries")
	ck.StrContains(lines[1], "--resume fresh", "the relaunch resumes the same session")
	midPid := relaunchChildPid(t, c, id)
	ck.EqDeep(added, relaunchLaunchedGateway(t, c, id), "the launched list is the edit")

	// Put back: a second mid-turn edit reverted before the turn ends relaunches
	// nothing, because the launched list already matches the stored one.
	relaunchStartTurn(t, c, id)
	wider := []string{"a", "b", "c"}
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{MCPServerSet: &wider})
	ck.Require().NoError(err, "edit mid-turn again")
	_, err = c.SetChildSettings(t.Context(), id, protocol.SettingsChange{MCPServerSet: &added})
	ck.Require().NoError(err, "put the edit back")
	ck.Eq(midPid, relaunchChildPid(t, c, id), "a put-back edit must not restart the child")
	awaitWithin(t, 10*time.Second, "the turn ends after the put-back", func() bool {
		snap, ok := c.st.Get(id)
		return ok && snap.Status == protocol.StatusIdle
	})
	time.Sleep(400 * time.Millisecond)
	ck.Len(relaunchArgvLines(t, argvLog, 2), 2, "a put-back edit launches nothing")
	ck.EqDeep(added, relaunchLaunchedGateway(t, c, id), "the launched list is still the edit")
}

// A /model switch on a claude agent with an edited gateway list relaunches it
// on the new model with the gateway entries and the same session.
func TestClaudeRelaunchModelSwitchKeepsTheGatewayList(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	c, id, argvLog := relaunchGatewayFixture(t, script, argvLog, []string{"a"})
	oldPid := relaunchChildPid(t, c, id)

	added := []string{"a", "b"}
	_, err := c.SetChildSettings(t.Context(), id, protocol.SettingsChange{MCPServerSet: &added})
	ck.Require().NoError(err, "edit mcp_servers")
	midPid := relaunchWaitIdle(t, c, id, oldPid)
	// The edit relaunch is idle on process-up, which precedes its fake's argv
	// write: wait for that line before /model can stop the process.
	ck.Require().Len(relaunchArgvLines(t, argvLog, 2), 2, "the edit relaunch logs its argv")

	// The relaunch goroutine releases its lifecycle claim just after the
	// replacement is idle, so a busy refusal is retried.
	var handled bool
	awaitWithin(t, 10*time.Second, "/model accepted", func() bool {
		var slashErr error
		handled, slashErr = c.handleSlashCommand(t.Context(), modelCommand(id, "/model anthropic/claude-sonnet-5"))
		return slashErr == nil && handled
	})
	relaunchWaitIdle(t, c, id, midPid)
	// The /model relaunch is idle on process-up too, so wait for its argv line
	// with a wide window. The log holds the spawn, the edit relaunch and this
	// /model relaunch, in that order.
	var lines []string
	awaitWithin(t, 45*time.Second, "the /model relaunch logs its argv", func() bool {
		raw, readErr := os.ReadFile(argvLog)
		if readErr != nil {
			return false
		}
		lines = strings.Split(strings.TrimSpace(string(raw)), "\n")
		return len(lines) >= 3
	})
	ck.EqDiff([]string{"a", "b", "rafiki"}, relaunchMCPConfigEntries(t, lines[2]),
		"the /model relaunch keeps the gateway entries")
	ck.StrContains(lines[2], "--model claude-sonnet-5", "the /model relaunch runs on the new model")
	ck.StrContains(lines[2], "--resume fresh", "the /model relaunch resumes the same session")
}
