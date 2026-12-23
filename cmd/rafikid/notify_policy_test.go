// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/schedules"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

func quietSnap(mutate func(*childstore.Snapshot)) childstore.Snapshot {
	s := childstore.Snapshot{NotifyPolicy: protocol.NotifyResult}
	if mutate != nil {
		mutate(&s)
	}
	return s
}

func TestWakesSpawnerDefaultPolicyAlwaysWakes(t *testing.T) {
	assert.NewAborting(t).True(wakesSpawner(childstore.Snapshot{}, false, false, false),
		"a default-policy child must wake its spawner on every turn end")
}

func TestWakesSpawnerQuietDropsPlainTurnEnd(t *testing.T) {
	assert.NewAborting(t).False(wakesSpawner(quietSnap(nil), false, false, false),
		"a quiet child with nothing recorded must not wake its spawner")
}

func TestWakesSpawnerQuietWakesOnResult(t *testing.T) {
	assert.NewAborting(t).True(wakesSpawner(quietSnap(func(s *childstore.Snapshot) { s.Result = `"x"` }), false, false, false))
}

// TestWakesSpawnerQuietWakesOnNewQuestion pins the replacement for the stored
// pending question: the wake is a fact about the TURN (a question asked or
// revised since the last settle), not about the row, so an open question that
// was already reported wakes nobody.
func TestWakesSpawnerQuietWakesOnNewQuestion(t *testing.T) {
	assert.NewAborting(t).True(wakesSpawner(quietSnap(nil), false, false, true))
}

func TestWakesSpawnerQuietWakesOnLastTurnError(t *testing.T) {
	assert.NewAborting(t).True(wakesSpawner(quietSnap(func(s *childstore.Snapshot) { s.LastTurnError = "boom" }), false, false, false))
}

func TestWakesSpawnerQuietWakesOnUncleanTurnOutcome(t *testing.T) {
	assert.NewAborting(t).True(wakesSpawner(quietSnap(nil), true, false, false))
}

func TestWakesSpawnerQuietWakesOnOwnCapBreach(t *testing.T) {
	assert.NewAborting(t).True(wakesSpawner(quietSnap(nil), false, true, false))
}

// quietFixture is the settle fixture with c_w1 made quiet.
func quietFixture(t *testing.T) (*Controller, *clock.FakeClock, *capturedFlush) {
	t.Helper()
	c, clk, cap := settleFixture(t)
	assert.NewAborting(t).NoError(c.st.Update("c_w1", func(s *childstore.Session) {
		s.NotifyPolicy = protocol.NotifyResult
	}))
	return c, clk, cap
}

func coordBatches(cap *capturedFlush) []capturedBatch {
	var out []capturedBatch
	for _, b := range cap.batches() {
		if b.childID == "c_coord" && b.source == subagentEventSource {
			out = append(out, b)
		}
	}
	return out
}

// quietMCPFixture adds a quiet TOP-LEVEL owned child and a live MCP session for
// its owner, the audience of the fan-out route.
func quietMCPFixture(t *testing.T, c *Controller, owner string) *settleSession {
	t.Helper()
	prev := mcpSettlements
	reg := newMCPSessions()
	mcpSettlements = reg
	t.Cleanup(func() { mcpSettlements = prev })
	ss := newSettleSession(t, "info")
	reg.Add(owner, ss.ss)
	c.st.Insert(&childstore.Session{
		ChildID: "c_quiet_top", Name: "quiet top", OwnerUserID: owner, NotifyPolicy: protocol.NotifyResult,
		Status: protocol.StatusStreaming, StartedAt: time.Now(),
	})
	return ss
}

func TestNotifyTurnEndQuietChildSendsNoParentPushNoMCPFanout(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := quietFixture(t)
	ss := quietMCPFixture(t, c, "u-quiet-plain")

	c.notifyTurnEnd("c_w1")
	c.notifyTurnEnd("c_quiet_top")
	clk.Advance(6 * time.Second)

	ck.Empty(coordBatches(cap), "a quiet child's plain turn end must not push to its parent")
	ck.Eq("", assertSilence(t, ss.got), "a quiet child's plain turn end must not fan out to MCP sessions")
}

func TestNotifyTurnEndQuietChildWithResultSendsBoth(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := quietFixture(t)
	ss := quietMCPFixture(t, c, "u-quiet-result")
	for _, id := range []string{"c_w1", "c_quiet_top"} {
		ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) { s.Result = `"done"` }))
	}

	c.notifyTurnEnd("c_w1")
	c.notifyTurnEnd("c_quiet_top")
	clk.Advance(6 * time.Second)

	batches := coordBatches(cap)
	ck.Require().Len(batches, 1, "a quiet child with a result must push to its parent")
	ck.StrContains(strings.Join(batches[0].fragments, "\n"), "final result of c_w1: done")
	ck.StrContains(waitFor(t, ss.got), "c_quiet_top", "the MCP fan-out must name the settled child")
}

func TestNotifyTurnEndQuietWakesOnUncleanOutcomeAlone(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := quietFixture(t)
	c.turnOutcomes.set("c_w1", fundi.TurnOutcome{Err: errors.New("provider down")})

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	batches := coordBatches(cap)
	ck.Require().Len(batches, 1)
	ck.StrContains(strings.Join(batches[0].fragments, "\n"), "provider down", "the settle must carry the turn error as its reason")
}

func TestNotifyTurnEndQuietStillRunsResidueCheck(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := quietFixture(t)
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()
	ck.Require().NoError(c.st.Update("c_w1", func(s *childstore.Session) { s.SessionID = "conv-w1" }))
	_, err := store.Add(ctx, tasks.ChildLedger("", "c_w1"), "", []tasks.NewTask{{Content: "half-done thing"}})
	ck.Require().NoError(err)

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	var nudged bool
	for _, b := range cap.batches() {
		if b.childID == "c_w1" {
			nudged = true
		}
	}
	ck.True(nudged, "a dropped settle must still nudge the child about its own residue")
	ck.Empty(coordBatches(cap), "the dropped settle must not wake the spawner")
}

// A lookup miss takes the delivering path: the zero Snapshot a miss would
// yield is the default policy, which always wakes. The call must not panic and
// must leave the stored outcome consumed like any other settle.
func TestNotifyTurnEndMissingRowStillDelivers(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, _, _ := settleFixture(t)
	c.turnOutcomes.set("c_absent", fundi.TurnOutcome{Err: errors.New("boom")})

	c.notifyTurnEnd("c_absent")

	_, left := c.turnOutcomes.take("c_absent")
	ck.False(left, "the settle must consume the stored outcome")
	ck.True(wakesSpawner(childstore.Snapshot{}, false, false, false), "the zero Snapshot a miss yields must wake the spawner")
}

// TestQuietChildExitSettleIsNeverGated drives the real exit path: a short-lived
// process exits, handleChildExit settles it, and a quiet child's exit still
// reaches its spawner.
func TestQuietChildExitSettleIsNeverGated(t *testing.T) {
	ck := assert.NewAborting(t)
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skip("/bin/sh not available: this test needs a real process")
	}
	c, clk, cap := quietFixture(t)

	ch, err := child.Spawn(context.Background(), child.SpawnSpec{
		ChildID:  "c_w1",
		Cwd:      t.TempDir(),
		PiBinary: "/bin/sh",
		Argv:     []string{"-c", "exit 0"},
		Provider: child.ClaudeProvider{},
	})
	ck.Require().NoError(err, "Spawn")
	<-ch.Done()
	c.cm.Add("c_w1", ch)

	c.handleChildExit("c_w1", ch)
	clk.Advance(6 * time.Second)

	batches := coordBatches(cap)
	ck.Require().Len(batches, 1, "a quiet child's exit must still wake its spawner")
	ck.StrContains(strings.Join(batches[0].fragments, "\n"), "exited")
}

// TestQuietChildRestartFailureIsNeverGated drives loadChildren over a quiet
// script row that was live when the daemon died: its "failed (daemon
// restarted)" settle must still reach the parent.
func TestQuietChildRestartFailureIsNeverGated(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap := settleFixture(t)
	now := time.Now()
	c.children = &seedChildStore{recs: []childstore.ChildRecord{
		{
			ChildID: "c_coord", Kind: protocol.KindFundi,
			Status: string(protocol.StatusExited), SpawnedAt: now,
		},
		{
			ChildID: "c_quiet_script", Kind: protocol.KindScript, NotifyPolicy: protocol.NotifyResult,
			Status: string(protocol.StatusStreaming), SpawnedAt: now,
			Labels: map[string]string{
				childstore.LabelParent: "c_coord",
				childstore.LabelRoot:   "c_coord",
			},
		},
	}}

	c.loadChildren(context.Background())
	clk.Advance(6 * time.Second)

	var got string
	for _, b := range coordBatches(cap) {
		got += strings.Join(b.fragments, "\n")
	}
	ck.StrContains(got, "c_quiet_script", "a quiet child's restart failure must still wake its spawner")
	ck.StrContains(got, "failed (daemon restarted)")
}

// TestQuietChildSettleSeesRowFieldsAtIdleTransition pins that every signal the
// gate reads is on the row (or in the outcome store) by the time the idle
// transition runs the settle: the engine reports its outcome (OnTurnEnded)
// before AgentEnd drives the status to idle, and a result or question is
// recorded by a tool call inside the turn.
func TestQuietChildSettleSeesRowFieldsAtIdleTransition(t *testing.T) {
	cases := []struct {
		name string
		set  func(c *Controller)
	}{
		{"result", func(c *Controller) {
			_ = c.st.Update("c_w1", func(s *childstore.Session) { s.Result = `"r"` })
		}},
		{"new question", func(c *Controller) {
			c.noteQuestionAsked("c_w1")
		}},
		{"unclean outcome", func(c *Controller) {
			c.recordTurnOutcome("c_w1", fundi.TurnOutcome{Err: errors.New("boom")})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, clk, cap := quietFixture(t)
			tc.set(c)

			c.handleStatusChange("c_w1", protocol.StatusIdle, protocol.StatusStreaming)
			clk.Advance(6 * time.Second)

			ck.Len(coordBatches(cap), 1, "the idle transition must settle to the spawner")
		})
	}

	t.Run("nothing recorded", func(t *testing.T) {
		c, clk, cap := quietFixture(t)
		c.handleStatusChange("c_w1", protocol.StatusIdle, protocol.StatusStreaming)
		clk.Advance(6 * time.Second)
		assert.NewCollecting(t).Empty(coordBatches(cap), "a plain idle transition must stay quiet")
	})
}

func spawnNotifyReq(t *testing.T, notify, parent string) protocol.SpawnRequest {
	t.Helper()
	return protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t), NoSession: true,
		Notify: notify, ParentChildID: parent,
	}
}

func TestSpawnNotifyPersistsAndSurvivesResume(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx := t.Context()

	res, err := ctrl.Spawn(ctx, spawnNotifyReq(t, protocol.NotifyResult, ""), users.Identity{})
	ck.Require().NoError(err, "spawn")
	ck.Eq(protocol.NotifyResult, mustSnapshot(t, ctrl, res.ChildID).NotifyPolicy)

	killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = ctrl.Kill(killCtx, res.ChildID, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "kill")
	waitForExited(t, ctrl.st, res.ChildID, 5*time.Second)

	_, err = ctrl.Resume(ctx, res.ChildID, "")
	ck.Require().NoError(err, "resume")
	ck.Eq(protocol.NotifyResult, mustSnapshot(t, ctrl, res.ChildID).NotifyPolicy,
		"the resumed Session literal dropped NotifyPolicy")

	req := resumeRequestFromSnapshot(childstore.Snapshot{
		Cwd: "/tmp", Kind: protocol.KindClaude, SessionID: "s", NotifyPolicy: protocol.NotifyResult,
	}, "")
	ck.Eq(protocol.NotifyResult, req.Notify, "the respawn request dropped NotifyPolicy")
}

func TestSpawnNotifyIsNotInherited(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx := t.Context()

	parent, err := ctrl.Spawn(ctx, spawnNotifyReq(t, protocol.NotifyResult, ""), users.Identity{})
	ck.Require().NoError(err, "spawn parent")
	child, err := ctrl.Spawn(ctx, spawnNotifyReq(t, "", parent.ChildID), users.Identity{})
	ck.Require().NoError(err, "spawn child")
	ck.Eq("", mustSnapshot(t, ctrl, child.ChildID).NotifyPolicy, "a child must not take its parent's notify policy")

	all, err := ctrl.Spawn(ctx, spawnNotifyReq(t, protocol.NotifyAll, ""), users.Identity{})
	ck.Require().NoError(err, "spawn all")
	ck.Eq("", mustSnapshot(t, ctrl, all.ChildID).NotifyPolicy, "notify=all is stored as the empty default")
}

func TestSpawnNotifyUnknownValueRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)

	_, err := ctrl.Spawn(t.Context(), spawnNotifyReq(t, "none", ""), users.Identity{})
	ck.Require().Error(err)
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "err = %v, want a *connectapi.ControllerError", err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code)
}

// TestNotifyTurnEndQuietBreachMarkedAfterIdleWakesOnNextSettle pins the
// sequence the budget sweep can produce: a turn ends quiet and is dropped, the
// sweep marks the child's breach afterwards (and steers it), and the settle of
// the turn that steer causes reads the breach and wakes the spawner.
func TestNotifyTurnEndQuietBreachMarkedAfterIdleWakesOnNextSettle(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := quietFixture(t)

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Empty(coordBatches(cap), "the plain turn end must be dropped")

	c.breaches.mark("c_w1")
	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Len(coordBatches(cap), 1, "the settle after the breach was marked must wake the spawner")
}

// TestNotifyTurnEndQuietQuestionWakesOnce pins the question half of the wake
// policy end to end through the Controller: a question asked since the last
// settle wakes a quiet spawner, the SAME open question does not wake it again on
// the next unrelated settle, and a new ask (a revision, a second question) does.
// That is what keeps a coordinator asleep while it thinks, which a stored
// pending question could not do.
func TestNotifyTurnEndQuietQuestionWakesOnce(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := quietFixture(t)

	c.noteQuestionAsked("c_w1")
	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Len(coordBatches(cap), 1, "a question asked since the last settle must wake the spawner")

	// The question is still open, but it was already reported: an unrelated
	// settle wakes nobody.
	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Len(coordBatches(cap), 1, "a still-open question must not re-wake the spawner")

	// A revision (or a second question) is news again.
	c.noteQuestionAsked("c_w1")
	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Len(coordBatches(cap), 2, "a new question revision must wake the spawner again")
}

// TestNotifyTurnEndQuietQuestionReplyWakesOnce pins D1: an ASKER's reply bumps
// the revision and usually flips the question back to the operator's turn, so it
// is a new actionable revision and must wake a quiet spawner exactly as a create
// or an edit does. An operator's reply is the operator's own act and wakes
// nobody, and a second settle with the same revision does not re-wake.
func TestNotifyTurnEndQuietQuestionReplyWakesOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, _ := quietFixture(t)
	ss := quietMCPFixture(t, c, "u-quiet-reply")
	// c_quiet_top is top-level and owned; it needs a kind that may ask.
	ck.Require().NoError(c.st.Update("c_quiet_top", func(s *childstore.Session) {
		s.Kind = protocol.KindFundi
	}))
	store := &fakeQuestionStore{
		question: questions.Question{ID: "q_1", AskedBy: "c_quiet_top"},
	}
	c.questionStore = store
	toolSvc := c.questionServiceForChild("c_quiet_top")
	ck.Require().NotNil(toolSvc, "the quiet child must be asking-capable for this test")
	// The operator's reply arrives on the CONNECT face; the tool binding always
	// acts as its own child, so it cannot stand in for the operator here.
	connectSvc := &questionService{c: c, store: store}
	user := callerContext(&server.Identity{Via: server.ProvenanceUser, UserID: "u-quiet-reply"})

	// The operator's own reply is not the asker's news.
	_, err := connectSvc.ReplyQuestion(user, "q_1", 1, "which of the two did you mean?")
	ck.Require().NoError(err, "operator reply")
	c.notifyTurnEnd("c_quiet_top")
	clk.Advance(6 * time.Second)
	ck.Eq("", assertSilence(t, ss.got), "an operator reply must not wake the asker's spawner")

	// The asker's reply is a new revision: it wakes once.
	_, err = toolSvc.Reply(context.Background(), "q_1", 2, "the first one; the body now says so")
	ck.Require().NoError(err, "asker reply")
	c.notifyTurnEnd("c_quiet_top")
	ck.StrContains(waitFor(t, ss.got), "c_quiet_top", "an asker reply must wake a quiet spawner")

	// A second unrelated settle with the same revision does not.
	c.notifyTurnEnd("c_quiet_top")
	clk.Advance(6 * time.Second)
	ck.Eq("", assertSilence(t, ss.got), "a second settle must not re-wake the spawner")

	// A withdrawal is the asker CLOSING the question: there is no new operator
	// action to wait for, so it marks nothing either.
	_, err = toolSvc.Withdraw(context.Background(), "q_1", 3)
	ck.Require().NoError(err, "asker withdrawal")
	c.notifyTurnEnd("c_quiet_top")
	clk.Advance(6 * time.Second)
	ck.Eq("", assertSilence(t, ss.got), "a withdrawal must not wake the spawner")
}

// jobWaitFixture is the settle fixture with a background job running for
// childID, recorded the way the executor's JobRunning push records it.
func jobWaitFixture(t *testing.T, childID string) (*Controller, *clock.FakeClock, *capturedFlush) {
	t.Helper()
	c, clk, cap := settleFixture(t)
	c.handleJobEvent(jobRunningEvent("e1", "h1-"+childID, childID, "go test ./..."))
	return c, clk, cap
}

// TestNotifyTurnEndWaitingOnJobDoesNotWakeSpawner: a default-policy child that
// ended its turn with its own background job still running is waiting, not
// settled — the job's exit notice starts its next turn, whose settle is what
// the spawner needs. Notifying here would wake the spawner (steering it, if it
// is mid-turn) just to watch the child wait.
func TestNotifyTurnEndWaitingOnJobDoesNotWakeSpawner(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := jobWaitFixture(t, "c_w1")

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	ck.Empty(coordBatches(cap), "a child waiting on its own job must not wake its spawner")
}

// TestNotifyTurnEndWaitingOnJobWakesOnActionableTurn: the suppression is only
// for a turn that left nothing for the spawner. Every actionable settle still
// wakes it under either policy.
func TestNotifyTurnEndWaitingOnJobWakesOnActionableTurn(t *testing.T) {
	cases := []struct {
		name string
		set  func(c *Controller)
	}{
		{"new question", func(c *Controller) { c.noteQuestionAsked("c_w1") }},
		{"last turn error", func(c *Controller) {
			if err := c.st.Update("c_w1", func(s *childstore.Session) { s.LastTurnError = "boom" }); err != nil {
				panic(err)
			}
		}},
		{"unclean outcome", func(c *Controller) {
			c.turnOutcomes.set("c_w1", fundi.TurnOutcome{Err: errors.New("provider down")})
		}},
		{"own cap breach", func(c *Controller) { c.breaches.mark("c_w1") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, clk, cap := jobWaitFixture(t, "c_w1")
			tc.set(c)

			c.notifyTurnEnd("c_w1")
			clk.Advance(6 * time.Second)

			ck.Len(coordBatches(cap), 1, "an actionable settle must still wake a job-waiting child's spawner")
		})
	}
}

// TestNotifyTurnEndWaitingOnJobWakesOnResult: a result recorded in the turn
// that promoted a job still reaches the spawner (with its payload).
func TestNotifyTurnEndWaitingOnJobWakesOnResult(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := jobWaitFixture(t, "c_w1")
	ck.Require().NoError(c.st.Update("c_w1", func(s *childstore.Session) { s.Result = `"done"` }))

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	batches := coordBatches(cap)
	ck.Require().Len(batches, 1, "a result recorded at turn end must still wake the spawner")
	ck.StrContains(strings.Join(batches[0].fragments, "\n"), "final result of c_w1: done")
}

// TestNotifyTurnEndWaitingOnJobStillRunsResidueCheck: the dropped settle still
// nudges the child about its own unresolved tasks, like the quiet drop.
func TestNotifyTurnEndWaitingOnJobStillRunsResidueCheck(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := jobWaitFixture(t, "c_w1")
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()
	ck.Require().NoError(c.st.Update("c_w1", func(s *childstore.Session) { s.SessionID = "conv-w1" }))
	_, err := store.Add(ctx, tasks.ChildLedger("", "c_w1"), "", []tasks.NewTask{{Content: "half-done thing"}})
	ck.Require().NoError(err)

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	var nudged bool
	for _, b := range cap.batches() {
		if b.childID == "c_w1" {
			nudged = true
		}
	}
	ck.True(nudged, "a dropped settle must still nudge the child about its own residue")
	ck.Empty(coordBatches(cap), "the dropped settle must not wake the spawner")
}

// TestNotifyTurnEndWaitingOnJobSendsNoMCPFanout: the same rule covers the MCP
// face, which is the spawner of a top-level child.
func TestNotifyTurnEndWaitingOnJobSendsNoMCPFanout(t *testing.T) {
	ck := assert.NewCollecting(t)
	prev := mcpSettlements
	reg := newMCPSessions()
	mcpSettlements = reg
	t.Cleanup(func() { mcpSettlements = prev })
	c, clk, cap := settleFixture(t)
	ss := newSettleSession(t, "info")
	reg.Add("u-job-top", ss.ss)
	c.st.Insert(&childstore.Session{
		ChildID: "c_top_job", Name: "top job", OwnerUserID: "u-job-top",
		Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	c.handleJobEvent(jobRunningEvent("e1", "h-top", "c_top_job", "make build"))

	c.notifyTurnEnd("c_top_job")
	clk.Advance(6 * time.Second)

	ck.Empty(coordBatches(cap), "a top-level job-waiting child has no parent push")
	ck.Eq("", assertSilence(t, ss.got), "a job-waiting child must not fan out to MCP sessions")
}

// TestNotifyTurnEndOpenScheduleDoesNotSuppress: only a running JOB holds the
// settle back; a child waiting on its own schedule still notifies its spawner.
func TestNotifyTurnEndOpenScheduleDoesNotSuppress(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := settleFixture(t)
	c.schedules = schedules.NewMemory()
	b := newScheduleBinding(c, "c_w1")
	_, err := b.ScheduleWakeup(context.Background(), 10*time.Minute, "wake me")
	ck.Require().NoError(err, "open a wakeup schedule")

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	ck.Len(coordBatches(cap), 1, "an open schedule must not silence a default child's settle")
}

// TestNotifyTurnEndAfterJobExitWakesSpawner: once the job is gone, the settle
// reaches the spawner as before.
func TestNotifyTurnEndAfterJobExitWakesSpawner(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := jobWaitFixture(t, "c_w1")
	c.jobRunningMu.Lock()
	for _, byHandle := range c.jobRunning {
		delete(byHandle, "h1-c_w1")
	}
	c.jobRunningMu.Unlock()

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)

	ck.Len(coordBatches(cap), 1, "with no job running the settle must wake the spawner")
}

// TestNotifyTurnEndWaitingOnChildren: a child that ended its turn while one of
// its own children still has work is waiting, not settled.
func TestNotifyTurnEndWaitingOnChildren(t *testing.T) {
	type sub struct {
		id, parent, kind, notify string
		status                   protocol.Status
		job                      bool
		native                   bool
	}
	streaming, idle := protocol.StatusStreaming, protocol.StatusIdle
	cases := []struct {
		name     string
		subs     []sub
		set      func(c *Controller)
		notified bool
	}{
		{name: "working child", subs: []sub{{id: "c_g1", status: streaming}}},
		{name: "idle child waiting on its job", subs: []sub{{id: "c_g1", status: idle, job: true}}},
		{name: "idle child waiting on its own child", subs: []sub{
			{id: "c_g1", status: idle},
			{id: "c_gg1", parent: "c_g1", status: streaming},
		}},
		{name: "quiet script", subs: []sub{{id: "c_g1", kind: protocol.KindScript, notify: protocol.NotifyResult, status: streaming}}},
		{name: "idle child", subs: []sub{{id: "c_g1", status: idle}}, notified: true},
		{name: "exited child", subs: []sub{{id: "c_g1", status: protocol.StatusExited}}, notified: true},
		{name: "quiet working child", subs: []sub{{id: "c_g1", notify: protocol.NotifyResult, status: streaming}}},
		{name: "grandchild behind a quiet child", subs: []sub{
			{id: "c_g1", notify: protocol.NotifyResult, status: idle},
			{id: "c_gg1", parent: "c_g1", status: streaming},
		}},
		{name: "native child", subs: []sub{{id: "c_g1", native: true, status: streaming}}, notified: true},
		{name: "budget halted child", subs: []sub{{id: "c_g1", status: idle, job: true}},
			set: func(c *Controller) { c.breaches.mark("c_g1") }, notified: true},
		{name: "actionable turn", subs: []sub{{id: "c_g1", status: streaming}},
			set: func(c *Controller) { c.noteQuestionAsked("c_w1") }, notified: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, clk, cap := settleFixture(t)
			for _, s := range tc.subs {
				parent := s.parent
				if parent == "" {
					parent = "c_w1"
				}
				c.st.Insert(&childstore.Session{
					ChildID: s.id, Kind: s.kind, NotifyPolicy: s.notify, Native: s.native,
					Status: s.status, StartedAt: time.Now(),
					Labels: map[string]string{
						childstore.LabelParent: parent,
						childstore.LabelRoot:   "c_coord",
					},
				})
				if s.job {
					c.handleJobEvent(jobRunningEvent("e1", "h-"+s.id, s.id, "make"))
				}
			}
			if tc.set != nil {
				tc.set(c)
			}

			c.notifyTurnEnd("c_w1")
			clk.Advance(6 * time.Second)

			want := 0
			if tc.notified {
				want = 1
			}
			ck.Len(coordBatches(cap), want, "spawner batches")
		})
	}
}

// TestNotifyTurnEndWithheldSettleIsSentWhenTheLastChildStopsSilently: a quiet
// child that stops with no result wakes nobody, so the settle its parent was
// owed goes out then, and only then, and only once.
func TestNotifyTurnEndWithheldSettleIsSentWhenTheLastChildStopsSilently(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, clk, cap := settleFixture(t)
	for _, id := range []string{"c_g1", "c_g2"} {
		c.st.Insert(&childstore.Session{
			ChildID: id, NotifyPolicy: protocol.NotifyResult,
			Status: protocol.StatusStreaming, StartedAt: time.Now(),
			Labels: map[string]string{childstore.LabelParent: "c_w1", childstore.LabelRoot: "c_coord"},
		})
	}
	ck.Require().NoError(c.st.Update("c_w1", func(s *childstore.Session) { s.Status = protocol.StatusIdle }))
	stop := func(id string) {
		ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) { s.Status = protocol.StatusIdle }))
		c.notifyTurnEnd(id)
		clk.Advance(6 * time.Second)
	}

	c.notifyTurnEnd("c_w1")
	stop("c_g1")
	ck.Empty(coordBatches(cap), "one child is still working")

	stop("c_g2")
	ck.Require().Len(coordBatches(cap), 1, "the owed settle must be sent")
	ck.StrContains(strings.Join(coordBatches(cap)[0].fragments, "\n"), "c_w1")

	c.notifyTurnEnd("c_g2")
	clk.Advance(6 * time.Second)
	ck.Len(coordBatches(cap), 1, "an owed settle is sent once")
}
