// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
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
