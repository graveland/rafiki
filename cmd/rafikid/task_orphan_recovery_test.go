// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
	"go.graveland.dev/rafiki/pkg/users"
)

// Use the local fake process for deterministic teardown, with a tracked
// conversation lease like a fundi launch. No periodic sweep is armed.
func TestTaskOrphanReleasesOwnLeaseBeforeImmediateSweep(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ctrl := f.ctrl
	db := tasksdb.NewPostgresStore(f.pool)
	ctrl.tasks = db
	ctrl.daemonID = "mine"
	ctrl.leases = store.NewLeases(f.pool)
	res, err := ctrl.Spawn(ctx, protocol.SpawnRequest{Cwd: t.TempDir(), Kind: protocol.KindClaude, PiBinary: fakePiBin(t), NoSession: true}, users.Identity{})
	ck.NoError(err)
	conv := f.conversation(t)
	lease, acquired, err := ctrl.leases.Acquire(ctx, conv, ctrl.daemonID, time.Minute)
	ck.NoError(err)
	ck.True(acquired)
	ctrl.trackLease(res.ChildID, lease)
	ck.NoError(ctrl.st.Update(res.ChildID, func(s *childstore.Session) {
		s.Kind = protocol.KindFundi // persist the conversation ID on exit
		s.SessionID = conv
	}))
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.assigned"}
	_, err = db.Add(ctx, ledger, "", []tasks.NewTask{{Name: "unfinished", Content: "assigned"}})
	ck.NoError(err)
	_, err = db.Claim(ctx, ledger, "unfinished", res.ChildID)
	ck.NoError(err)
	endChild(t, ctrl, res.ChildID)
	rows, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Eq(tasks.StatusPending, rows[0].Status)
	ck.Eq("", rows[0].Assignee)
}

func TestTaskOrphanRecoveryAfterTimeoutAndRestart(t *testing.T) {
	f := newForkFixture(t)
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db := tasksdb.NewPostgresStore(f.pool)
	f.ctrl.tasks = db
	f.ctrl.daemonID = "mine"
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.assigned"}
	for _, data := range []struct {
		id, daemon string
		status     protocol.Status
	}{
		{"exited", "mine", protocol.StatusExited}, {"foreign", "other", protocol.StatusExited}, {"live", "mine", protocol.StatusIdle},
		{"pending", "mine", protocol.StatusExited}, {"resuming", "mine", protocol.StatusExited},
		{"relaunch", "mine", protocol.StatusExited},
		{"leased", "mine", protocol.StatusExited}, {"closed", "retired", protocol.StatusExited},
	} {
		c.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: data.id, OwnerUserID: f.owner, DaemonID: data.daemon, Labels: map[string]string{"rafiki/daemon": data.daemon}, Kind: protocol.KindFundi, Status: string(data.status), SpawnedAt: time.Now()}))
		_, err := db.Add(ctx, ledger, "", []tasks.NewTask{{Name: data.id, Content: "assigned"}})
		c.NoError(err)
		_, err = db.Claim(ctx, ledger, data.id, data.id)
		c.NoError(err)
	}
	convID := f.conversation(t)
	_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET conversation_id=$1 WHERE child_id='leased'`, convID)
	c.NoError(err)
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET closed_at=now() WHERE child_id='closed'`)
	c.NoError(err)
	holder, err := f.pool.Begin(ctx)
	c.NoError(err)
	defer holder.Rollback(context.Background())
	c.NoError(recalldb.LockMemoryNamespace(ctx, holder, f.owner))
	errc := make(chan error, 1)
	attempt, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	before, unsubscribe := f.ctrl.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}, ledger.Scope)
	defer unsubscribe()
	go func() { _, err := f.ctrl.sweepExitedAssignments(attempt, "exited"); errc <- err }()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	wait := func() {
		t.Helper()
		for {
			var blocked bool
			c.NoError(f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND position('rafiki.memory.namespace:' in query)>0)`).Scan(&blocked))
			if blocked {
				return
			}
			select {
			case err := <-errc:
				t.Fatalf("sweep finished before lock barrier: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticker.C:
			}
		}
	}
	wait()
	assertBusy := func(err error) {
		var ce *connectapi.ControllerError
		c.True(errors.As(err, &ce))
		c.Eq(protocol.ErrNotResumable, ce.Code)
		c.Eq("child lifecycle operation already in progress: exited", ce.Message)
	}
	_, err = f.ctrl.Resume(ctx, "exited", "")
	assertBusy(err)
	_, err = f.ctrl.RespawnChild(ctx, "exited", "")
	assertBusy(err)
	c.ErrorIs(<-errc, context.DeadlineExceeded)
	c.NoError(holder.Rollback(ctx))

	// A lease acquired while the sweep is blocked must be seen by its final
	// durable check, not just by the initial page query.
	holder, err = f.pool.Begin(ctx)
	c.NoError(err)
	defer holder.Rollback(context.Background())
	c.NoError(recalldb.LockMemoryNamespace(ctx, holder, f.owner))
	go func() { _, err := f.ctrl.sweepExitedAssignments(ctx, "leased"); errc <- err }()
	wait()
	_, leased, err := store.NewLeases(f.pool).Acquire(ctx, convID, "other", time.Minute)
	c.NoError(err)
	c.True(leased)
	c.NoError(holder.Rollback(ctx))
	c.NoError(<-errc)
	c.Len(before.changes, 0, "rollback and a fenced sweep must publish nothing")

	restart := newTestController(t)
	restart.tasks = db
	restart.daemonID = "mine"
	restart.darajaLost.Store("relaunch", struct{}{})
	restart.pendResume(pendingResume{rec: childstore.ChildRecord{ChildID: "pending"}})
	c.True(restart.spawnClaims.tryClaim("resuming"))
	defer restart.spawnClaims.release("resuming")
	s, cancelSub := restart.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}, ledger.Scope)
	defer cancelSub()
	restart.reconcileExitedAssignments(ctx, "")
	restart.reconcileExitedAssignments(ctx, "")
	c.Len(s.changes, 2)
	c.Eq("closed", (<-s.changes).WriterChildID)
	c.Eq("exited", (<-s.changes).WriterChildID)
	rows, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	c.NoError(err)
	c.Len(rows, 8)
	for _, row := range rows {
		if row.Name == "exited" || row.Name == "closed" {
			c.Eq(tasks.StatusPending, row.Status)
			c.Eq("", row.Assignee)
		} else {
			c.Eq(tasks.StatusInProgress, row.Status)
			c.Eq(row.Name, row.Assignee)
		}
	}
}

func TestTaskOrphanDurableDeclinedAndFailedBootRecovery(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	db := tasksdb.NewPostgresStore(f.pool)
	f.ctrl.tasks, f.ctrl.daemonID, f.ctrl.leases = db, "mine", store.NewLeases(f.pool)
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.boot"}
	for _, row := range []struct{ id, daemon, kind, conv string }{
		{"script", "mine", protocol.KindScript, ""},
		{"declined", "other", protocol.KindClaude, ""},
		{"failed", "mine", protocol.KindClaude, f.conversation(t)},
		{"foreign", "live", protocol.KindScript, ""},
		{"leased", "mine", protocol.KindScript, f.conversation(t)},
	} {
		ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: row.id, OwnerUserID: f.owner,
			DaemonID: row.daemon, Labels: map[string]string{"rafiki/daemon": row.daemon}, Kind: row.kind,
			Status: string(protocol.StatusShuttingDown), SpawnedAt: time.Now(), ConversationID: row.conv}))
		_, err := db.Add(ctx, ledger, "", []tasks.NewTask{{Name: row.id, Content: "unfinished"}})
		ck.NoError(err)
		_, err = db.Claim(ctx, ledger, row.id, row.id)
		ck.NoError(err)
		if row.id == "leased" {
			_, ok, err := f.ctrl.leases.Acquire(ctx, row.conv, "other", time.Minute)
			ck.NoError(err)
			ck.True(ok)
		}
	}
	_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET updated_at=now()-interval '1 day' WHERE child_id='declined'`)
	ck.NoError(err)
	f.ctrl.loadChildren(ctx) // failed has history but no resume token; no provider or child launch.
	ck.Eventually(4*time.Second, "failed auto-resume durably exits", func() error {
		var n int
		if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.child WHERE status='exited' AND child_id IN ('script','declined','failed')`).Scan(&n); err != nil {
			return err
		}
		if n != 3 {
			return fmt.Errorf("only %d of 3 expected rows exited", n)
		}
		return nil
	})
	// Prove that the first controller didn't need to survive until the sweep.
	restart := newTestController(t)
	restart.tasks, restart.daemonID = db, "mine"
	sub, stop := restart.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}, ledger.Scope)
	defer stop()
	restart.reconcileExitedAssignments(ctx, "")
	restart.reconcileExitedAssignments(ctx, "")
	ck.Len(sub.changes, 3)
	for _, id := range []string{"declined", "failed", "script"} {
		ck.Eq(id, (<-sub.changes).WriterChildID)
	}
	rows, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(rows, 5)
	for _, row := range rows {
		if row.Name == "foreign" || row.Name == "leased" {
			ck.Eq(row.Name, row.Assignee)
			ck.Eq(tasks.StatusInProgress, row.Status)
		} else {
			ck.Eq("", row.Assignee)
			ck.Eq(tasks.StatusPending, row.Status)
		}
	}
}

func TestTaskOrphanStaleBootObservationDoesNotMarkNewLaunch(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	f.ctrl.daemonID = "mine"
	row := childstore.ChildRecord{ChildID: "child", DaemonID: "mine", OwnerUserID: f.owner, Kind: protocol.KindScript, Status: string(protocol.StatusShuttingDown), SpawnedAt: time.Now()}
	ck.NoError(f.store.Upsert(ctx, row))
	rows, err := f.store.List(ctx)
	ck.NoError(err)
	ck.Len(rows, 1)
	// Keep the same owner and status, but write a newer generation.
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET updated_at=updated_at+interval '1 second' WHERE child_id='child'`)
	ck.NoError(err)
	ck.True(!f.ctrl.recoverOne(ctx, rows[0], nil))
	newRows, err := f.store.List(ctx)
	ck.NoError(err)
	ck.Len(newRows, 1)
	ck.Eq(row.Status, newRows[0].Status)
	ck.True(newRows[0].UpdatedAt.Equal(rows[0].UpdatedAt.Add(time.Second)))
}

func TestTaskOrphanSweepRearmsBeforePanickingWork(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(0, 0))
	ctrl := &Controller{clk: clk, sched: sched.New(clk, 0)}
	defer ctrl.sched.Stop()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	calls := 0
	ctrl.scheduleExitedTaskSweep(ctx, clk.Now(), func() {
		calls++
		if calls == 1 {
			panic("synthetic sweep panic")
		}
	})
	clk.Advance(0)
	ck := assert.NewAborting(t)
	ck.Eq(1, calls)
	ck.Len(ctrl.sched.Pending(), 1)
	clk.Advance(time.Minute)
	ck.Eq(2, calls)
	stop()
	clk.Advance(time.Minute)
	ck.Eq(2, calls)
	ck.Len(ctrl.sched.Pending(), 0)
}

func TestTaskOrphanScanPagesByUnfinishedAssigneeIncludingIneligible(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	db := tasksdb.NewPostgresStore(f.pool)
	f.ctrl.tasks, f.ctrl.daemonID = db, "mine"
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.page"}
	jobs := make([]tasks.NewTask, exitedTaskPage+2)
	for i := range jobs {
		jobs[i] = tasks.NewTask{Name: fmt.Sprintf("task-%02d", i), Content: "test"}
	}
	_, err := db.Add(ctx, ledger, "", jobs)
	ck.NoError(err)
	for i, job := range jobs {
		id := job.Name
		if i == exitedTaskPage+1 {
			id = jobs[0].Name
		} // a second in-progress row for the same assignee
		_, err := db.Claim(ctx, ledger, job.Name, id)
		ck.NoError(err)
	}
	last := jobs[exitedTaskPage].Name
	ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: last, OwnerUserID: f.owner, Kind: protocol.KindScript, Status: string(protocol.StatusExited), DaemonID: "mine", SpawnedAt: time.Now()}))
	first := f.ctrl.reconcileExitedAssignments(ctx, "")
	ck.Eq(jobs[exitedTaskPage-1].Name, first)
	ck.Eq("", f.ctrl.reconcileExitedAssignments(ctx, first))
	rows, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	for _, row := range rows {
		if row.Name == last {
			ck.Eq(tasks.StatusPending, row.Status)
			ck.Eq("", row.Assignee)
		} else {
			ck.Eq(tasks.StatusInProgress, row.Status)
		}
	}
}
