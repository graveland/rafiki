// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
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
	defer func(tx pgx.Tx) { _ = tx.Rollback(context.Background()) }(holder)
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
	defer func(tx pgx.Tx) { _ = tx.Rollback(context.Background()) }(holder)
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
	clk := clock.NewFakeClock(time.Now())
	f.ctrl.sched.Stop()
	f.ctrl.clk, f.ctrl.sched = clk, sched.New(clk, 0)
	t.Cleanup(f.ctrl.sched.Stop)
	f.ctrl.execPoolConn = &execpool.Pool{}
	f.ctrl.darajaPool = &darajapool.Pool{}
	var lease store.Lease
	for _, row := range []struct{ id, daemon, kind, conv string }{
		{"script", "mine", protocol.KindScript, ""},
		{"declined", "other", protocol.KindClaude, ""},
		{"failed", "mine", protocol.KindClaude, f.conversation(t)},
		{"foreign", "live", protocol.KindScript, ""},
		{"remote-script", "mine", protocol.KindScript, ""},
		{"remote-claude", "mine", protocol.KindClaude, ""},
		{"leased", "mine", protocol.KindScript, f.conversation(t)},
	} {
		labels := map[string]string{"rafiki/daemon": row.daemon}
		if row.id == "remote-script" || row.id == "remote-claude" {
			labels["rafiki/daraja-pgid"] = "12345"
			labels["rafiki/executor"] = "offline-executor"
		}
		ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: row.id, OwnerUserID: f.owner,
			DaemonID: row.daemon, Labels: labels, Kind: row.kind,
			Status: string(protocol.StatusShuttingDown), SpawnedAt: time.Now(), ConversationID: row.conv}))
		_, err := db.Add(ctx, ledger, "", []tasks.NewTask{{Name: row.id, Content: "unfinished"}})
		ck.NoError(err)
		_, err = db.Claim(ctx, ledger, row.id, row.id)
		ck.NoError(err)
		if row.id == "leased" {
			var ok bool
			lease, ok, err = f.ctrl.leases.Acquire(ctx, row.conv, "other", time.Minute)
			ck.NoError(err)
			ck.True(ok)
		}
	}
	_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET updated_at=now()-interval '1 day' WHERE child_id='declined'`)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `UPDATE conversations.conversation SET driven_by='client', external_ref='failed'
	WHERE id=(SELECT conversation_id FROM conversations.child WHERE child_id='failed')`)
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
	status := func(id string) string {
		var got string
		ck.NoError(f.pool.QueryRow(ctx, `SELECT status FROM conversations.child WHERE child_id=$1`, id).Scan(&got))
		return got
	}
	for _, id := range []string{"leased", "remote-script", "remote-claude", "foreign"} {
		ck.Eq(string(protocol.StatusShuttingDown), status(id), id)
	}
	ck.Eq(1, f.ctrl.pendingCount())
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
	ck.Len(rows, 7)
	for _, row := range rows {
		if row.Name == "foreign" || row.Name == "leased" || row.Name == "remote-script" || row.Name == "remote-claude" {
			ck.Eq(row.Name, row.Assignee)
			ck.Eq(tasks.StatusInProgress, row.Status)
		} else {
			ck.Eq("", row.Assignee)
			ck.Eq(tasks.StatusPending, row.Status)
		}
	}
	ck.NoError(f.ctrl.leases.Release(ctx, lease))
	clk.Advance(time.Minute)
	ck.Eq(string(protocol.StatusExited), status("leased"))
	restart.reconcileExitedAssignments(ctx, "")
	restart.reconcileExitedAssignments(ctx, "")
	ck.Len(sub.changes, 1)
	ck.Eq("leased", (<-sub.changes).WriterChildID)
}

// The first boot cannot complete the lookup (DB error). Correcting that error
// lets a new controller re-walk the same durable row and classify the missing
// token. The assignment must survive the first boot, not the confirmed stop.
func TestTaskOrphanTransientClaudeResumeIsRetriedOnRestart(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const id = "retry-claude"
	db := tasksdb.NewPostgresStore(f.pool)
	f.ctrl.tasks, f.ctrl.daemonID = db, "mine"
	ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: id, DaemonID: "mine", OwnerUserID: f.owner,
		Kind: protocol.KindClaude, Status: string(protocol.StatusIdle), SpawnedAt: time.Now()}))
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.retry"}
	_, err := db.Add(ctx, ledger, "", []tasks.NewTask{{Name: "job", Content: "unfinished"}})
	ck.NoError(err)
	_, err = db.Claim(ctx, ledger, "job", id)
	ck.NoError(err)
	// Use a closed pool for the runtime's history lookup, leaving the child
	// and task stores alive so a misclassification could durably mark the row.
	badPool, err := pgxpool.NewWithConfig(ctx, f.pool.Config())
	ck.NoError(err)
	badPool.Close()
	f.ctrl.pool = badPool
	f.ctrl.loadChildren(ctx)
	ck.Eventually(4*time.Second, "first resume attempt finished", func() error {
		if f.ctrl.spawnClaims.relaunching(id) {
			return errors.New("still claimed")
		}
		return nil
	})
	current := func() string {
		var status string
		ck.NoError(f.pool.QueryRow(ctx, `SELECT status FROM conversations.child WHERE child_id=$1`, id).Scan(&status))
		return status
	}
	assertAssignment := func(want tasks.Status) {
		rows, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
		ck.NoError(err)
		ck.Len(rows, 1)
		ck.Eq(want, rows[0].Status)
	}
	ck.Eq(string(protocol.StatusIdle), current())
	f.ctrl.reconcileExitedAssignments(ctx, "")
	assertAssignment(tasks.StatusInProgress)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.conversation(origin_entrypoint,driven_by,external_ref) VALUES ('test','client',$1)`, id)
	ck.NoError(err)
	restart := newTestController(t)
	restart.pool, restart.children, restart.tasks, restart.daemonID = f.pool, f.store, db, "mine"
	restart.loadChildren(ctx)
	ck.Eventually(4*time.Second, "second boot definitively refused", func() error {
		if got := current(); got != string(protocol.StatusExited) {
			return fmt.Errorf("status = %s", got)
		}
		return nil
	})
	restart.reconcileExitedAssignments(ctx, "")
	assertAssignment(tasks.StatusPending)
}

// Lease acquisition fails inside the asynchronous fundi build rather than
// at child.Spawn. Its pre-ready exit must not overwrite the recoverable row.
func TestTaskOrphanFundiLeaseRefusalRetriedOnRestart(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const id = "retry-fundi"
	conversation := f.conversation(t)
	_, err := f.pool.Exec(ctx, `UPDATE conversations.conversation SET external_ref=$1 WHERE id=$2`, id, conversation)
	ck.NoError(err)
	f.ctrl.daemonID, f.ctrl.leases = "mine", store.NewLeases(f.pool)
	req := baseRequest()
	row := childstore.ChildRecord{ChildID: id, DaemonID: "mine", OwnerUserID: f.owner,
		Kind: protocol.KindFundi, Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		SessionID: conversation, ConversationID: conversation, Cwd: t.TempDir(), Provider: "anthropic", Model: strings.TrimPrefix(req.Model, "anthropic/")}
	ck.NoError(f.store.Upsert(ctx, row))
	lease, ok, err := f.ctrl.leases.Acquire(ctx, conversation, "other", time.Minute)
	ck.NoError(err)
	ck.True(ok)
	status := func() (got string) {
		ck.NoError(f.pool.QueryRow(ctx, `SELECT status FROM conversations.child WHERE child_id=$1`, id).Scan(&got))
		return got
	}
	f.ctrl.loadChildren(ctx)
	ck.Eventually(8*time.Second, "first resume attempt finished", func() error {
		if f.ctrl.spawnClaims.relaunching(id) {
			return errors.New("still claimed")
		}
		return nil
	})
	ck.Eq(string(protocol.StatusIdle), status())
	_, registered := f.ctrl.cm.Get(id)
	ck.False(registered)
	ck.NoError(f.ctrl.leases.Release(ctx, lease))
	restart := newTestController(t)
	restart.pool, restart.children, restart.convs, restart.daemonID, restart.leases = f.pool, f.store, f.ctrl.convs, "mine", f.ctrl.leases
	restart.loadChildren(ctx)
	ck.Eventually(8*time.Second, "second boot acquired lease and registered a live child", func() error {
		if _, registered := restart.cm.Get(id); !restart.holdsLease(id) || !registered {
			return errors.New("no resumed engine")
		}
		return nil
	})
}

func TestTaskOrphanDarajaExitProofExcludesRespawnAndAbandon(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, tc := range []struct {
		kind   string
		result child.ShutdownResult
		want   bool
	}{
		{protocol.KindScript, child.ShutdownResult{ExitCode: 0}, true},
		{protocol.KindScript, child.ShutdownResult{ExitCode: 1}, true},
		{protocol.KindScript, child.ShutdownResult{ExitCode: -1}, false},
		{protocol.KindScript, child.ShutdownResult{ExitCode: 0, Signal: "killed", Abandoned: true}, false},
		{protocol.KindClaude, child.ShutdownResult{ExitCode: 0}, false},
		{protocol.KindClaude, child.ShutdownResult{ExitCode: 0, ByShutdown: true}, false},
	} {
		snap := childstore.Snapshot{Kind: tc.kind, Labels: map[string]string{"rafiki/daraja-pgid": "12345"}}
		ck.Eq(tc.want, darajaExitProven(snap, tc.result), "%s %+v", tc.kind, tc.result)
	}
}

func TestTaskOrphanDarajaWithoutDurableStoreStaysAssigned(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.tasks = tasks.NewMemoryStore()
	const id = "remote-script"
	ctrl.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindScript, Status: protocol.StatusExited,
		Labels: map[string]string{"rafiki/daraja-pgid": "12345", darajaExitConfirmedLabel: "true"}})
	ledger := tasks.Ledger{Scope: "projects.daraja"}
	_, err := ctrl.tasks.Add(t.Context(), ledger, "", []tasks.NewTask{{Name: "work", Content: "assigned"}})
	ck.NoError(err)
	_, err = ctrl.tasks.Claim(t.Context(), ledger, "work", id)
	ck.NoError(err)
	released, err := ctrl.sweepExitedAssignments(t.Context(), id)
	ck.NoError(err)
	ck.Len(released, 0)
	rows, err := ctrl.tasks.List(t.Context(), tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Eq(id, rows[0].Assignee)
	ck.Eq(tasks.StatusInProgress, rows[0].Status)
}

// An authentic process exit is sweepable across restart. The locally
// abandoned relay wait (-1) is not, even if the child was subsequently closed.
func TestTaskOrphanDarajaRequiresKnownExitOutcome(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	db := tasksdb.NewPostgresStore(f.pool)
	f.ctrl.tasks, f.ctrl.daemonID = db, "mine"
	ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.daraja"}
	for _, tc := range []struct {
		id   string
		code *int
	}{{"confirmed", new(0)}, {"unreachable", new(-1)}, {"closed-without-proof", new(0)}} {
		labels := map[string]string{"rafiki/daraja-pgid": "12345"}
		if tc.id == "confirmed" {
			labels[darajaExitConfirmedLabel] = "true"
		}
		ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: tc.id, DaemonID: "mine", OwnerUserID: f.owner,
			Labels: labels, Kind: protocol.KindScript, ExitSignal: "killed",
			Status: string(protocol.StatusExited), ExitCode: tc.code, SpawnedAt: time.Now()}))
		_, err := db.Add(ctx, ledger, "", []tasks.NewTask{{Name: tc.id, Content: "unfinished"}})
		ck.NoError(err)
		_, err = db.Claim(ctx, ledger, tc.id, tc.id)
		ck.NoError(err)
	}
	// Closing the local row can revoke the credential and remove the
	// resumable placeholder; neither proves its old execution stopped.
	f.ctrl.loadChildren(ctx)
	ck.NoError(f.ctrl.Close("closed-without-proof"))
	closed, err := f.store.IsClosed(ctx, "closed-without-proof")
	ck.NoError(err)
	ck.True(closed)

	// A fresh controller must not depend on the pre-close live store. Test
	// both the mutation's own fence and the periodic sweep's eligibility.
	restart := newTestController(t)
	restart.children, restart.tasks, restart.daemonID = f.store, db, "mine"
	restart.loadChildren(ctx)
	_, loaded := restart.st.Get("closed-without-proof")
	ck.False(loaded)
	sub, stop := restart.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}, ledger.Scope)
	defer stop()
	for _, id := range []string{"unreachable", "closed-without-proof"} {
		rows, err := restart.sweepExitedAssignments(ctx, id)
		ck.NoError(err)
		ck.Len(rows, 0)
	}
	restart.reconcileExitedAssignments(ctx, "")
	restart.reconcileExitedAssignments(ctx, "")
	ck.Len(sub.changes, 1)
	ck.Eq("confirmed", (<-sub.changes).WriterChildID)
	rows, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(rows, 3)
	for _, row := range rows {
		if row.Name == "confirmed" {
			ck.Eq(tasks.StatusPending, row.Status)
		} else {
			ck.Eq(tasks.StatusInProgress, row.Status)
			ck.Eq(row.Name, row.Assignee)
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
	const preceding = 3 * exitedTaskPage
	jobs := make([]tasks.NewTask, preceding+2)
	for i := range jobs {
		jobs[i] = tasks.NewTask{Name: fmt.Sprintf("task-%02d", i), Content: "test"}
	}
	_, err := db.Add(ctx, ledger, "", jobs)
	ck.NoError(err)
	for i, job := range jobs {
		id := job.Name
		if i == preceding+1 {
			id = jobs[0].Name
		} // a second in-progress row for the same assignee
		_, err := db.Claim(ctx, ledger, job.Name, id)
		ck.NoError(err)
	}
	for _, job := range jobs[:preceding/2] {
		ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: job.Name, OwnerUserID: f.owner,
			Kind: protocol.KindScript, Status: string(protocol.StatusIdle), DaemonID: "mine", SpawnedAt: time.Now()}))
	}
	last := jobs[preceding].Name
	ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: last, OwnerUserID: f.owner, Kind: protocol.KindScript, Status: string(protocol.StatusExited), DaemonID: "mine", SpawnedAt: time.Now()}))
	// Capture the production query rather than testing a similar seek in isolation.
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.tasks (scope,handle,ordinal,content,status,assignee)
		SELECT 'history',g::text::ltree,g,'finished','completed', 'task-'||g FROM generate_series(1,20000) g;
		ANALYZE conversations.tasks`)
	ck.NoError(err)
	trace := &exitedQueryTrace{}
	cfg := f.pool.Config()
	cfg.ConnConfig.Tracer = trace
	traced, err := pgxpool.NewWithConfig(ctx, cfg)
	ck.NoError(err)
	defer traced.Close()
	page, err := tasksdb.NewPostgresStore(traced).ExitedWithAssignments(ctx, "", "mine", exitedTaskPage)
	ck.NoError(err)
	ck.Len(page, exitedTaskPage)
	ck.True(strings.HasPrefix(trace.sql, "WITH RECURSIVE"), "expected actual production query, got %q", trace.sql)
	planRows, err := f.pool.Query(ctx, "EXPLAIN (ANALYZE, COSTS OFF) "+trace.sql, "", "mine", exitedTaskPage)
	ck.NoError(err)
	planLines, err := pgx.CollectRows(planRows, pgx.RowTo[string])
	ck.NoError(err)
	plan := strings.Join(planLines, "\n")
	ck.True(strings.Contains(plan, "using tasks_unfinished_assignee_idx") && !strings.Contains(plan, "using tasks_assignee_idx"), "expected partial index in production recursive seek:\n%s", plan)
	ck.Eq(jobs[exitedTaskPage-1].Name, page[exitedTaskPage-1].Assignee)
	ck.Eq("", f.ctrl.reconcileExitedAssignments(ctx, ""))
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

// This pool is used for exactly one query; pgx invokes the tracer inline.
type exitedQueryTrace struct{ sql string }

func (q *exitedQueryTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	q.sql = d.SQL
	return ctx
}

func (*exitedQueryTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
