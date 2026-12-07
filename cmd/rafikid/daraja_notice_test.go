// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

func TestDarajaCoordinatorNoticeSurvivesBootAndBudgetHold(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const worker = "c_remote"
	restart := newTestController(t)
	parent := spawnTestChild(t, restart, nil)
	ch, running := restart.cm.Get(parent)
	ck.True(running)
	db := tasksdb.NewPostgresStore(f.pool)
	qdb := inboxdb.New(f.pool)
	f.ctrl.daemonID, f.ctrl.tasks = "mine", db
	f.ctrl.execPoolConn, f.ctrl.darajaPool = &execpool.Pool{}, &darajapool.Pool{}
	parentRow := childstore.ChildRecord{ChildID: parent, OwnerUserID: f.owner, DaemonID: "mine", Kind: protocol.KindClaude, Status: string(protocol.StatusExited), SpawnedAt: time.Now()}
	ck.NoError(f.store.Upsert(ctx, parentRow))
	foreign, _, err := usersdb.NewPostgresStore(f.pool).Create(ctx, users.NewUser{Username: uniqueForkName("foreign")})
	ck.NoError(err)
	for _, row := range []childstore.ChildRecord{
		{ChildID: worker, OwnerUserID: f.owner, DaemonID: "mine", Kind: protocol.KindClaude, Status: string(protocol.StatusIdle), NotifyPolicy: protocol.NotifyResult},
		{ChildID: "c_foreign", OwnerUserID: foreign.ID, DaemonID: "mine", Kind: protocol.KindScript, Status: string(protocol.StatusIdle), NotifyPolicy: protocol.NotifyResult},
	} {
		row.SpawnedAt = time.Now()
		row.Labels = map[string]string{childstore.LabelParent: parent, "rafiki/daemon": "mine", "rafiki/daraja-pgid": "12345", "rafiki/executor": "offline"}
		ck.NoError(f.store.Upsert(ctx, row))
	}
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.remote"}
	_, err = db.Add(ctx, ledger, "", []tasks.NewTask{{Name: "work", Content: "unfinished"}})
	ck.NoError(err)
	_, err = db.Claim(ctx, ledger, "work", worker)
	ck.NoError(err)
	f.ctrl.loadChildren(ctx)
	ck.Eq(1, f.ctrl.pendingCount())
	f.ctrl.onDarajaDisconnect(worker) // duplicate observation in same launch
	pending, err := qdb.Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(pending, 1, "only the same-owner direct parent gets one notice even for notify=result")
	ck.Eq(inbox.DarajaNoticeSource, pending[0].Source)
	rows, err := f.store.List(ctx)
	ck.NoError(err)
	for _, row := range rows {
		if row.ChildID == worker {
			ck.Eq("1", row.Labels["rafiki/daraja-notice-mask"])
		}
	}
	// Real second boot, with its own childstore and pending resume state.
	second := newTestController(t)
	second.children, second.pool, second.tasks, second.daemonID = f.store, f.pool, db, "mine"
	second.execPoolConn, second.darajaPool = &execpool.Pool{}, &darajapool.Pool{}
	second.loadChildren(ctx)
	ck.Eq(1, second.pendingCount())
	_, loaded := second.st.Get(worker)
	ck.True(loaded)
	pending, err = qdb.Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(pending, 1)

	// A new controller (no delivery state from the first boot) reads the
	// durable queue and sends through the normal frame-building/write path.
	restart.pool, restart.children, restart.tasks, restart.daemonID = f.pool, f.store, db, "mine"
	restart.inbox = restart.newInboxQueue(qdb)
	restart.openScheduleGate(ctx)
	restart.breaches.mark(parent)
	restart.deliverLifecycleNotices(ctx, []string{parent})
	ck.False(hasFrame(ch, "prompt", worker))
	held, err := qdb.Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(held, 1)
	restart.breaches.clear(parent)
	restart.releaseHeldInbox(parent)
	waitLifecycleFrame(t, ch, worker)
	ck.True(hasFrame(ch, "prompt", worker))
	ck.True(hasFrame(ch, "prompt", "may still be live"))
	ck.True(hasFrame(ch, "prompt", "not automatically released"))

	// Even after retention removes the consumed row, writes made with a
	// snapshot that predates the marker must not create another notice.
	_, err = f.pool.Exec(ctx, `DELETE FROM conversations.agent_inbox WHERE child_id=$1`, parent)
	ck.NoError(err)
	// Historical exited rows with no work do not create boot notices.
	historical := childstore.ChildRecord{ChildID: "historical", OwnerUserID: f.owner, DaemonID: "mine", Kind: protocol.KindScript, Status: string(protocol.StatusExited), SpawnedAt: time.Now(), Labels: map[string]string{childstore.LabelParent: parent, "rafiki/daraja-pgid": "12345"}}
	ck.NoError(f.store.Upsert(ctx, historical))
	second.loadChildren(ctx)
	ck.NoError(f.ctrl.writeRecord(worker))
	f.ctrl.onDarajaDisconnect(worker)
	pending, err = qdb.Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(pending, 0)
	ck.NoError(f.ctrl.Close(worker))
	restart.reconcileExitedAssignments(ctx, "")
	restart.deliverLifecycleNotices(ctx, []string{parent})
	waitLifecycleFrame(t, ch, "closed without a remote stop receipt")
	work, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(work, 1)
	ck.Eq(worker, work[0].Assignee)
	ck.Eq(tasks.StatusInProgress, work[0].Status)
}

func TestDarajaIntentFencesRecoveryAndObservations(t *testing.T) {
	f := newForkFixture(t)
	c := f.ctrl
	c.daemonID = "mine"
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const parent, id = "ownerless-parent", "ownerless-worker"
	f.child(t, parent, "", "", "", "")
	// The parent is exited but not closed; this notice must persist for replay.
	_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET status='exited' WHERE child_id=$1`, parent)
	ck.NoError(err)
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Notify: protocol.NotifyResult, RowLabels: map[string]string{childstore.LabelParent: parent}}
	ck.NoError(c.beforeDarajaLaunch(req, id, "", "executor", nil)(ctx, [sha256.Size]byte{}))
	binding, _ := c.takeWorkspaceLabels(id)
	rec := *binding.darajaIntent
	first := rec.Labels[darajaNoticeLaunchLabel]
	_, err = uuid.Parse(first)
	ck.NoError(err)
	ck.True(c.beforeDarajaLaunch(req, id, "", "executor", nil)(ctx, [sha256.Size]byte{}) != nil, "fresh collision must refuse")
	queued, err := f.store.QueueDarajaNotice(ctx, id, "mine", first, "first", inbox.LifecycleUncertain)
	ck.NoError(err)
	ck.True(queued)
	// Simulate the pre-fix numeric mask found during rollout.
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET labels=labels || '{"rafiki/daraja-notice-mask": 1}' WHERE child_id=$1`, id)
	ck.NoError(err)
	_, err = f.store.List(ctx)
	ck.NoError(err)
	sess := childstore.SessionFromRecord(rec)
	sess.Status = protocol.StatusExited
	c.st.Insert(sess)
	snap := sess.Snapshot()
	stale := snap
	stale.OwnerUserID = f.owner
	ck.True(c.beforeDarajaLaunch(req, id, f.owner, "executor", &stale)(ctx, [sha256.Size]byte{}) != nil, "owner CAS")
	stale = snap
	stale.Labels = copyLabels(snap.Labels)
	stale.Labels[darajaNoticeLaunchLabel] = "not-current"
	ck.True(c.beforeDarajaLaunch(req, id, "", "executor", &stale)(ctx, [sha256.Size]byte{}) != nil, "generation CAS")
	ck.NoError(c.beforeDarajaLaunch(req, id, "", "executor", &snap)(ctx, [sha256.Size]byte{}))
	second := snap.Labels[darajaNoticeLaunchLabel]
	ck.False(first == second)
	// Crash at the RPC boundary: no activation write after the new intent.
	// The old bit must not mask recovery, nor may boot start a second wrapper.
	c.loadChildren(ctx)
	ck.Eq(0, c.pendingCount())
	ck.Eq(0, len(c.cm.LiveIDs()))
	pending, err := inboxdb.New(f.pool).Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(pending, 2)
	queued, err = f.store.QueueDarajaNotice(ctx, id, "mine", first, "old wrapper", inbox.LifecycleWrapperExit)
	ck.True(errors.Is(err, inbox.ErrStaleLifecycleObservation))
	ck.False(queued)
	// Close wins over stale intents, which cannot reopen the row.
	ck.NoError(f.store.Delete(ctx, id))
	ck.True(c.beforeDarajaLaunch(req, id, "", "executor", &snap)(ctx, [sha256.Size]byte{}) != nil, "close CAS")
	ck.True(f.store.Upsert(ctx, childstore.RecordFromSnapshot(snap)) != nil, "late managed upsert must not reopen a closed row")
	queued, err = f.store.QueueDarajaNotice(ctx, id, "mine", second, "closed", inbox.LifecycleClosed)
	ck.NoError(err)
	ck.True(queued)
	ck.NoError(f.store.Delete(ctx, parent))
	f.child(t, "after-parent-close", parent, parent, "", "")
	queued, err = f.store.QueueDarajaNotice(ctx, "after-parent-close", "", "", "closed parent", inbox.LifecycleLocalResumeFailure)
	ck.NoError(err)
	ck.False(queued)
}

func TestDarajaQuietWrapperExitPreservesResultDuringNoticeFailure(t *testing.T) {
	for _, mode := range []string{"disconnect", "db-outage", "no-db", "parent-closed"} {
		t.Run(mode, func(t *testing.T) {
			f := newForkFixture(t)
			ck := assert.NewAborting(t)
			c, clk, cap := killNoticeFixture(t)
			parent := spawnTestChild(t, c, nil)
			id := spawnTestChildWithParent(t, c, parent)
			_, err := c.st.SetLabels(id, map[string]string{"rafiki/daraja-pgid": "777"}, nil)
			ck.NoError(err)
			ck.NoError(c.st.Update(id, func(s *childstore.Session) {
				s.NotifyPolicy = protocol.NotifyResult
				s.Result = `"synthetic work product"`
			}))
			c.children = f.store
			if mode == "disconnect" || mode == "parent-closed" {
				ck.NoError(c.writeRecord(parent))
				ck.NoError(c.writeRecord(id))
				c.onDarajaDisconnect(id)
			}
			if mode == "no-db" {
				c.children = nil
			}
			if mode == "db-outage" {
				// Closed pool fails both child-row writes and the notice insert. Attach
				// the same durable accepter to exercise the normal orphan fallback.
				f.pool.Close()
				c.evbuf.SetAccepter(c.newInboxQueue(inboxdb.New(f.pool)))
			}
			if mode == "parent-closed" {
				_, err := c.Kill(t.Context(), parent, 0, 0)
				ck.NoError(err)
				ck.NoError(c.Close(parent))
			}
			_, err = c.Kill(t.Context(), id, 0, 0)
			ck.NoError(err)
			clk.Advance(6 * time.Second)
			batches := cap.batches()
			if mode == "parent-closed" {
				ck.Empty(batches)
				return
			}
			ck.Len(batches, 1)
			joined := strings.Join(batches[0].fragments, " ")
			ck.StrContains(joined, "wrapper exited")
			ck.StrContains(joined, "exit code 0")
			ck.StrContains(joined, "synthetic work product")
			ck.StrContains(joined, "may still be live")
			if mode == "disconnect" {
				pending, err := inboxdb.New(f.pool).Pending(t.Context(), parent)
				ck.NoError(err)
				ck.Len(pending, 2, "an earlier disconnect must not consume the wrapper observation bit")
			}
		})
	}
}

// An agent-driven kill of a remote child closes the relay and ends the wrapper;
// both are the kill's own doing and must not queue lifecycle notices. Without
// the mark the same sequence queues the disconnect and the wrapper exit. Both
// disconnect entry points are covered: the pool's launch-bound callback and
// the digest-less seam.
func TestDarajaAgentKillQueuesNoLifecycleNotices(t *testing.T) {
	for _, launchPath := range []bool{true, false} {
		for _, marked := range []bool{true, false} {
			name := "seam/"
			if launchPath {
				name = "launch/"
			}
			if marked {
				name += "agent-kill"
			} else {
				name += "foreign"
			}
			t.Run(name, func(t *testing.T) {
				f := newForkFixture(t)
				ck := assert.NewAborting(t)
				c, clk, cap := killNoticeFixture(t)
				parent := spawnTestChild(t, c, nil)
				id := spawnTestChildWithParent(t, c, parent)
				_, err := c.st.SetLabels(id, map[string]string{"rafiki/daraja-pgid": "777"}, nil)
				ck.NoError(err)
				ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.NotifyPolicy = protocol.NotifyResult }))
				c.children = f.store
				ck.NoError(c.writeRecord(parent))
				ck.NoError(c.writeRecord(id))
				if marked {
					c.selfKilled.set(id, killMark{parent: true})
				}
				if launchPath {
					digest := sha256.Sum256([]byte(id))
					c.darajaPool = darajapool.New(nil)
					c.darajaNoticeBindings.Store(id, darajaNoticeBinding{launch: "", digest: digest})
					c.onDarajaLaunchDisconnect(id, digest)
				} else {
					c.onDarajaDisconnect(id)
				}
				_, err = c.Kill(t.Context(), id, 0, 0)
				ck.NoError(err)
				clk.Advance(6 * time.Second)
				pending, err := inboxdb.New(f.pool).Pending(t.Context(), parent)
				ck.NoError(err)
				if marked {
					ck.Len(pending, 0, "a completed agent kill is already acknowledged to its caller")
					ck.Empty(cap.batches())
					return
				}
				ck.Len(pending, 2, "disconnect and wrapper exit both notify without a kill mark")
			})
		}
	}
}

// A marked kill acknowledges the remote stop only when the runner observed an
// exit. A daraja runner whose relay was unreachable reports (-1, "") without
// its Shutdown RPC ever reaching the remote host, so the wrapper exit notice
// must still fire: the disconnect notice was already suppressed by the mark.
func TestKillAcknowledgedNeedsAnObservedExit(t *testing.T) {
	ck := assert.NewCollecting(t)
	for _, tc := range []struct {
		name   string
		marked bool
		res    child.ShutdownResult
		want   bool
	}{
		{"remote exit after stop request", true, child.ShutdownResult{ByShutdown: true, ExitCode: 0}, true},
		{"remote handled SIGTERM", true, child.ShutdownResult{ByShutdown: true, ExitCode: sigtermExitCode}, true},
		{"remote killed by signal", true, child.ShutdownResult{ByShutdown: true, ExitCode: -1, Signal: "killed"}, true},
		{"passive clean exit", true, child.ShutdownResult{ExitCode: 0}, true},
		{"relay unreachable", true, child.ShutdownResult{ByShutdown: true, ExitCode: -1}, false},
		{"abandoned wait", true, child.ShutdownResult{ByShutdown: true, Abandoned: true, ExitCode: -1}, false},
		{"crash racing the kill", true, child.ShutdownResult{ExitCode: 2}, false},
		{"unmarked", false, child.ShutdownResult{ByShutdown: true, ExitCode: 0}, false},
	} {
		ck.Eq(tc.want, killAcknowledged(tc.marked, tc.res), tc.name)
	}
}

func TestDarajaParentlessExitReachesOperatorMCP(t *testing.T) {
	c := newTestController(t)
	ck := assert.NewAborting(t)
	owner := users.Identity{UserID: uniqueForkName("operator")}
	ss := newSettleSession(t, "info")
	mcpSettlements.Add(owner.UserID, ss.ss)
	t.Cleanup(func() { mcpSettlements.Remove(owner.UserID, ss.ss) })
	id := spawnOwnedChild(t, c, owner)
	_, err := c.st.SetLabels(id, map[string]string{"rafiki/daraja-pgid": "12"}, nil)
	ck.NoError(err)
	_, err = c.Kill(t.Context(), id, 0, 0)
	ck.NoError(err)
	got := waitFor(t, ss.got)
	ck.StrContains(got, "wrapper exited")
	ck.StrContains(got, "may still be live")
}

func TestLifecycleLocalTransientResumeNotice(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	f.ctrl.daemonID = ""
	const id, parent = "local-worker", "local-parent"
	f.child(t, parent, "", "", f.owner, "")
	f.child(t, id, parent, parent, f.owner, "")
	rec := childstore.ChildRecord{ChildID: id, Kind: protocol.KindFundi, Status: string(protocol.StatusIdle)}
	for range 2 {
		f.ctrl.recoveryResumeFailed(rec, errors.New("synthetic transient failure"))
	}
	pending, err := inboxdb.New(f.pool).Pending(t.Context(), parent)
	ck.NoError(err)
	ck.Len(pending, 1)
	ck.StrContains(pending[0].Text, "not a terminal outcome")
	idle := rec
	idle.OwnerUserID = f.owner
	idle.SpawnedAt = time.Now()
	idle.Labels = map[string]string{childstore.LabelParent: parent}
	ck.NoError(f.store.Upsert(t.Context(), idle))
	f.ctrl.recoveryResumeFailed(rec, errors.New("after idle"))
	pending, err = inboxdb.New(f.pool).Pending(t.Context(), parent)
	ck.NoError(err)
	ck.Len(pending, 2, "idle write must re-arm a real new failure")
	rows, err := f.store.List(t.Context())
	ck.NoError(err)
	for _, row := range rows {
		if row.ChildID == id {
			ck.Eq(string(protocol.StatusIdle), row.Status)
			return
		}
	}
	t.Fatal("missing retryable worker")
}

func waitLifecycleFrame(t *testing.T, ch *child.Child, text string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !hasFrame(ch, "prompt", text) {
		if time.Now().After(deadline) {
			t.Fatalf("missing lifecycle prompt: %s", text)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLifecycleStartupProbeTimeoutIsSpecificAndQuiet(t *testing.T) {
	c, clk, cap := killNoticeFixture(t)
	parent := spawnTestChild(t, c, nil)
	id := spawnTestChildWithParent(t, c, parent)
	ck := assert.NewAborting(t)
	ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.NotifyPolicy = protocol.NotifyResult }))
	live, ok := c.cm.Get(id)
	ck.True(ok)
	c.noticeStartupProbeTimeout(id, live) // Ready already: no false alarm.
	clk.Advance(6 * time.Second)
	ck.Empty(cap.batches())
	c.noticeStartupProbeTimeout(id, &child.Child{}) // Neither ready nor exited at the deadline.
	clk.Advance(6 * time.Second)
	ck.Len(cap.batches(), 1)
	ck.StrContains(cap.batches()[0].fragments[0], "did not answer its startup readiness probe")
	ck.StrContains(cap.batches()[0].fragments[0], "may still be working")
	clk.Advance(time.Minute)
	ck.Len(cap.batches(), 1, "no second alert for the same missed startup response")
}

func TestDarajaUnsentCommitAcknowledgementLossReleasesFreshName(t *testing.T) {
	f := newForkFixture(t)
	c := f.ctrl
	ck := assert.NewAborting(t)
	ctx := t.Context()
	c.children = lostDarajaIntentCommitAck{f.store}
	const id = "never-dispatched"
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Name: "reuse-unsent", RowLabels: map[string]string{}}
	err := c.beforeDarajaLaunch(req, id, f.owner, "executor", nil)(ctx, [sha256.Size]byte{})
	ck.True(err != nil)
	closed, err := f.store.IsClosed(ctx, id)
	ck.NoError(err)
	ck.True(closed, "a proven unsent reservation must not hold the name")
	c.children = f.store
	ck.NoError(c.beforeDarajaLaunch(req, "retry-unsent", f.owner, "executor", nil)(ctx, [sha256.Size]byte{}))
}

type lostDarajaIntentCommitAck struct{ *childstoredb.Store }

func (d lostDarajaIntentCommitAck) CommitDarajaIntent(ctx context.Context, rec childstore.ChildRecord, prior string, fresh bool) error {
	if err := d.Store.CommitDarajaIntent(ctx, rec, prior, fresh); err != nil {
		return err
	}
	return errors.New("synthetic missing DB commit acknowledgement before RPC")
}
