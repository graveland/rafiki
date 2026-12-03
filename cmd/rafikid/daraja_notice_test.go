// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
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

	// A new controller (no delivery state from the first boot) reads the
	// durable queue and sends through the normal frame-building/write path.
	restart.pool, restart.children, restart.tasks, restart.daemonID = f.pool, f.store, db, "mine"
	restart.inbox = restart.newInboxQueue(qdb)
	restart.openScheduleGate(ctx)
	restart.breaches.mark(parent)
	restart.deliverDarajaNotices(ctx, []string{parent})
	ck.False(hasFrame(ch, "prompt", worker))
	held, err := qdb.Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(held, 1)
	restart.breaches.clear(parent)
	restart.deliverDarajaNotices(ctx, []string{parent})
	ck.True(hasFrame(ch, "prompt", worker))
	ck.True(hasFrame(ch, "prompt", "may still be live"))
	ck.True(hasFrame(ch, "prompt", "not automatically released"))

	// Even after retention removes the consumed row, writes made with a
	// snapshot that predates the marker must not create another notice.
	_, err = f.pool.Exec(ctx, `DELETE FROM conversations.agent_inbox WHERE child_id=$1`, parent)
	ck.NoError(err)
	ck.NoError(f.ctrl.writeRecord(worker))
	f.ctrl.onDarajaDisconnect(worker)
	pending, err = qdb.Pending(ctx, parent)
	ck.NoError(err)
	ck.Len(pending, 0)
	ck.NoError(f.ctrl.Close(worker))
	restart.reconcileExitedAssignments(ctx, "")
	restart.deliverDarajaNotices(ctx, []string{parent})
	ck.True(hasFrame(ch, "prompt", "closed without a remote stop receipt"))
	work, err := db.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(work, 1)
	ck.Eq(worker, work[0].Assignee)
	ck.Eq(tasks.StatusInProgress, work[0].Status)
}
