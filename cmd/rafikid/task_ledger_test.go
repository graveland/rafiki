// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// tasksChangedOn drains ch and returns every TasksChanged event it saw. The
// bus delivers into a buffered channel, so a publish made before this runs is
// still waiting in it.
func tasksChangedOn(ch <-chan *rafikiv1.Event) []*rafikiv1.Event {
	var out []*rafikiv1.Event
	for {
		select {
		case ev := <-ch:
			if ev.GetTasksChanged() != nil {
				out = append(out, ev)
			}
		default:
			return out
		}
	}
}

// TestTaskLedgerFundiChildUsesItsSessionID pins the fundi half: the engine
// mints the conversation uuid, so the ledger is keyed by it and an engine that
// has not started yet yields the empty id rather than an invented one.
func ledgerFilter(owner, childID string) *tasks.Ledger {
	l := tasks.ChildLedger(owner, childID)
	return &l
}

// TestTaskLedgerAddPublishesOnTheCallersBusAfterCommit pins the notice path a
// task_add through a child's ledger produces: the event names the OWNER child
// as its child_id, and the row it reports is already readable when it lands.
func TestTaskLedgerAddPublishesOnTheCallersBusAfterCommit(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := displayServiceController(t)
	c.tasks = tasks.NewMemoryStore()
	const owner = "c_owner"
	c.st.Insert(&childstore.Session{
		ChildID: owner, Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		StartedAt: time.Now(), SessionID: "sess-owner",
	})

	ledger := tasks.ChildLedger("", owner)

	ch, cancel := c.native.Subscribe(owner)
	defer cancel()

	_, err := c.tasksFor(owner).Add(t.Context(), ledger, "", []tasks.NewTask{
		{Content: "write the thing", ActiveForm: "writing the thing"},
	})
	ck.Require().NoError(err, "Add through the notifying ledger")

	seen := tasksChangedOn(ch)
	ck.Len(seen, 1, "one Add is one TasksChanged event")
	if len(seen) != 1 {
		return
	}
	ck.Eq(owner, seen[0].GetChildId(), "the event names the ledger's owner as its child_id")
	ev := seen[0].GetTasksChanged()
	ck.Eq(tasks.NoticeAdded, ev.GetKind(), "kind")
	ck.Len(ev.GetTasks(), 1, "one row reported")
	row := ev.GetTasks()[0]
	ck.Eq("1", row.GetHandle(), "handle")
	ck.Eq("write the thing", row.GetContent(), "content")
	ck.Eq("writing the thing", row.GetActiveForm(), "active_form")
	ck.Eq(string(tasks.StatusPending), row.GetStatus(), "status")

	rows, err := c.tasks.List(t.Context(), tasks.ListFilter{Ledger: &ledger})
	ck.Require().NoError(err, "List after the event")
	ck.Len(rows, 1, "the row the event reported is already committed")
}

// TestTaskLedgerSpawnAssignPublishesOnTheSpawner pins Controller.Spawn's
// post-admission Assign: the child's row is assigned in the spawner's ledger,
// and the notice goes on the SPAWNER's bus, not the new child's.
func TestTaskLedgerSpawnAssignPublishesOnTheSpawner(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.tasks = tasks.NewMemoryStore()
	const parent = "c_spawner"
	ctrl.st.Insert(&childstore.Session{
		ChildID: parent, Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		StartedAt: time.Now(), SessionID: "sess-spawner", Labels: map[string]string{},
		MaxDepth: 1, MaxChildren: 2,
	})
	if _, err := ctrl.tasks.Add(t.Context(), tasks.ChildLedger("", parent), "", []tasks.NewTask{{Content: "delegate it"}}); err != nil {
		t.Fatalf("seed spawner ledger: %v", err)
	}

	ch, cancel := ctrl.native.Subscribe(parent)
	defer cancel()

	ctx, cancelSpawn := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelSpawn()
	res, err := ctrl.Spawn(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), Kind: protocol.KindClaude, PiBinary: fakePiBin(t), NoSession: true,
		ParentChildID: parent, Task: "1",
	}, users.Identity{})
	ck.NoError(err, "spawn a delegated child")

	seen := tasksChangedOn(ch)
	ck.Len(seen, 1, "the assignment is one TasksChanged event on the spawner's bus")
	if len(seen) == 1 {
		ck.Eq(parent, seen[0].GetChildId(), "the event names the spawner as its child_id")
		tc := seen[0].GetTasksChanged()
		ck.Eq(tasks.NoticeAssigned, tc.GetKind(), "kind")
		ck.Len(tc.GetTasks(), 1, "one row reported")
		ck.Eq(res.ChildID, tc.GetTasks()[0].GetAssignee(), "assignee is the spawned child")
		ck.Eq("1", tc.GetTasks()[0].GetHandle(), "handle")
	}
}

// TestTaskLedgerOrphanSweepPublishesOnTheParent pins handleChildExit's sweep:
// a dead child's unfinished work is orphaned in the parent's ledger and the
// notice lands on the parent's bus, with the assignee retained.
func TestTaskLedgerOrphanSweepPublishesOnTheParent(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.tasks = tasks.NewMemoryStore()
	const parent = "c_parent"
	ctrl.st.Insert(&childstore.Session{
		ChildID: parent, Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		StartedAt: time.Now(), SessionID: "sess-parent", Labels: map[string]string{},
		MaxDepth: 1, MaxChildren: 2,
	})

	ctx, cancelSpawn := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelSpawn()
	res, err := ctrl.Spawn(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), Kind: protocol.KindClaude, PiBinary: fakePiBin(t), NoSession: true,
		ParentChildID: parent,
	}, users.Identity{})
	ck.NoError(err, "spawn the child whose work will be orphaned")

	conv := tasks.ChildLedger("", parent)
	if _, err := ctrl.tasks.Add(t.Context(), conv, "", []tasks.NewTask{{Content: "unfinished"}}); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}
	if _, err := ctrl.tasks.Assign(t.Context(), conv, "1", res.ChildID); err != nil {
		t.Fatalf("assign to the child: %v", err)
	}

	ch, cancel := ctrl.native.Subscribe(parent)
	defer cancel()
	endChild(t, ctrl, res.ChildID)

	seen := tasksChangedOn(ch)
	ck.Len(seen, 1, "the sweep is one TasksChanged event on the parent's bus")
	if len(seen) != 1 {
		return
	}
	ck.Eq(parent, seen[0].GetChildId(), "the event names the parent, whose ledger the rows live in")
	tc := seen[0].GetTasksChanged()
	ck.Eq(tasks.NoticeOrphaned, tc.GetKind(), "kind")
	ck.Len(tc.GetTasks(), 1, "one row reported")
	row := tc.GetTasks()[0]
	ck.Eq("1", row.GetHandle(), "handle")
	ck.Eq(string(tasks.StatusOrphaned), row.GetStatus(), "status")
	ck.Eq(res.ChildID, row.GetAssignee(), "the assignee is retained: a coordinator needs to know who held it")
}

// TestTaskLedgerOrphanSweepWithoutParentIsSilent pins the other half: a
// top-level child's work is still orphaned, but nothing is published, because
// there is no owning ledger to announce it on.
func TestTaskLedgerOrphanSweepWithoutParentIsSilent(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.tasks = tasks.NewMemoryStore()

	ctx, cancelSpawn := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelSpawn()
	res, err := ctrl.Spawn(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), Kind: protocol.KindClaude, PiBinary: fakePiBin(t), NoSession: true,
	}, users.Identity{})
	ck.NoError(err, "spawn a top-level child")

	conv := tasks.ChildLedger("", "c_unregistered_owner")
	if _, err := ctrl.tasks.Add(t.Context(), conv, "", []tasks.NewTask{{Content: "unfinished"}}); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}
	if _, err := ctrl.tasks.Assign(t.Context(), conv, "1", res.ChildID); err != nil {
		t.Fatalf("assign to the child: %v", err)
	}

	// SubscribeAll, not the child's own bus: that bus is forgotten as the child
	// is torn down, so a wrongly-routed publish would vanish rather than fail
	// the assertion.
	ch, cancel := ctrl.native.SubscribeAll()
	defer cancel()
	endChild(t, ctrl, res.ChildID)

	ck.Len(tasksChangedOn(ch), 0, "no parent means no bus to announce the sweep on")

	rows, err := ctrl.tasks.List(t.Context(), tasks.ListFilter{Ledger: &conv})
	ck.NoError(err, "List after the exit")
	ck.Len(rows, 1, "the sweep still ran")
	if len(rows) == 1 {
		ck.Eq(tasks.StatusOrphaned, rows[0].Status, "status")
	}
}

// TestTaskLedgerNilStoreYieldsNilNotifier pins that a daemon with no ledger
// hands back nil rather than a wrapper around a nil store.
func TestTaskLedgerNilStoreYieldsNilNotifier(t *testing.T) {
	c := &Controller{}
	assert.NewAborting(t).True(c.tasksFor("c_any") == nil, "tasksFor on a store-less controller must be nil")
}

// endChild shuts childID down and waits for handleChildExit — which runs the
// orphan sweep — to finish before returning.
func endChild(t *testing.T, ctrl *Controller, childID string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ch, ok := ctrl.cm.Get(childID)
	ck.Require().True(ok, "child %q is in the manager", childID)
	_, _ = ch.Shutdown(5*time.Second, time.Second)
	ck.Require().True(waitForChildRemoval(ctrl.cm, childID, 30*time.Second),
		"child %q not removed after shutdown", childID)
}

func TestTaskChangeReachesTreeWatchers(t *testing.T) {
	a := assert.NewAborting(t)
	ctrl := displayServiceController(t)
	ctrl.tasks = tasks.NewMemoryStore()
	ledger := tasks.Ledger{OwnerUserID: "u-owner", Scope: "projects.demo"}
	sub, cancel := ctrl.treeSubscriptions.subscribe(ledger.OwnerUserID, ledger.Scope)
	defer cancel()
	bus, cancel := ctrl.native.Subscribe("c_writer")
	defer cancel()
	other, cancel := ctrl.treeSubscriptions.subscribe("u-foreign", ledger.Scope)
	defer cancel()
	_, err := ctrl.tasksFor("c_writer").Add(t.Context(), ledger, "", []tasks.NewTask{
		{Name: "first", Content: strings.Repeat("日", 121) + "\nprivate details"}, {Name: "second", Content: "Second task\r\nmore"},
	})
	a.NoError(err)
	a.Len(sub.changes, 2)
	a.Len(other.changes, 0)
	first := <-sub.changes
	second := <-sub.changes
	a.Eq("task", first.Kind)
	a.Eq(ledger.OwnerUserID, first.OwnerUserID)
	a.Eq("projects.demo.tasks.1", first.Path)
	a.Eq("first", first.Name)
	a.Eq(tasks.NoticeAdded, first.Op)
	a.Eq("c_writer", first.WriterChildID)
	a.Eq(strings.Repeat("日", 120), first.FirstLine)
	a.Eq("Second task", second.FirstLine)
	a.Len(tasksChangedOn(bus), 0, "project handles must not appear on the calling child bus")
	a.False(first.At.IsZero())
	a.Eq("projects.demo.tasks.2", second.Path)
}

func TestTaskControlMutationReachesTreeWatchers(t *testing.T) {
	a := assert.NewAborting(t)
	ctrl := &Controller{tasks: tasks.NewMemoryStore()}
	ctx := server.WithIdentity(t.Context(), &server.Identity{Via: server.ProvenanceUser, UserID: "owner", Username: "alice"})
	binding := ctrl.connectTaskLedger(ctx)
	ledger := tasks.Ledger{OwnerUserID: binding.OwnerUserID, Scope: "projects.control"}
	sub, cancel := ctrl.treeSubscriptions.subscribe(ledger.OwnerUserID, ledger.Scope)
	defer cancel()
	_, err := binding.Store.Add(ctx, ledger, "", []tasks.NewTask{{Content: "user write", Name: "first"}})
	a.NoError(err)
	a.Len(sub.changes, 1, "successful Control mutation publishes synchronously")
	change := <-sub.changes
	a.Eq("projects.control.tasks.1", change.Path)
	a.Eq(tasks.NoticeAdded, change.Op)
	a.Eq("", change.WriterChildID)
	rows, err := ctrl.tasks.List(ctx, tasks.ListFilter{Ledger: &ledger})
	a.NoError(err)
	a.Len(rows, 1)
	a.Eq("first", rows[0].Name)
	_, err = binding.Store.Add(ctx, ledger, "", []tasks.NewTask{{Name: "first"}})
	a.ErrorIs(err, tasks.ErrNameTaken)
	a.Len(sub.changes, 0, "a rejected write publishes nothing")
	edited, err := binding.Store.SetContent(ctx, ledger, "first", "new content\nsecond line")
	a.NoError(err)
	a.Len(sub.changes, 1, "content edit publishes an update")
	update := <-sub.changes
	a.Eq(tasks.NoticeUpdated, update.Op)
	a.Eq(change.Path, update.Path)
	a.Eq("new content", update.FirstLine)
	rows, err = ctrl.tasks.List(ctx, tasks.ListFilter{Ledger: &ledger})
	a.NoError(err)
	a.Eq("new content\nsecond line", rows[0].Content)
	a.Eq(edited.ID, rows[0].ID)
	a.Eq("first", rows[0].Name)
	_, err = binding.Store.SetContent(ctx, ledger, "unknown", "not written")
	a.ErrorIs(err, tasks.ErrNotFound)
	a.Len(sub.changes, 0, "a rejected content edit publishes nothing")
}

func TestTaskOrphanProjectSweepReachesTreeWatchers(t *testing.T) {
	a := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.tasks = tasks.NewMemoryStore()
	ctx, cancelSpawn := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancelSpawn()
	res, err := ctrl.Spawn(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), Kind: protocol.KindClaude, PiBinary: fakePiBin(t), NoSession: true,
	}, users.Identity{})
	a.NoError(err)
	ledger := tasks.Ledger{OwnerUserID: "owner", Scope: "projects.orphan"}
	_, err = ctrl.tasks.Add(ctx, ledger, "", []tasks.NewTask{{Name: "ready", Content: "claim me"}})
	a.NoError(err)
	_, err = ctrl.tasks.Claim(ctx, ledger, "ready", res.ChildID)
	a.NoError(err)
	sub, cancel := ctrl.treeSubscriptions.subscribe(ledger.OwnerUserID, ledger.Scope)
	defer cancel()
	endChild(t, ctrl, res.ChildID)
	a.Len(sub.changes, 1, "child exit releases the project claim and announces it")
	change := <-sub.changes
	a.Eq("projects.orphan.tasks.1", change.Path)
	a.Eq(tasks.NoticeUpdated, change.Op)
	a.Eq("ready", change.Name)
	a.Eq(res.ChildID, change.WriterChildID)
	rows, err := ctrl.tasks.Frontier(ctx, ledger, nil, 0)
	a.NoError(err)
	a.Len(rows, 1)
	a.Eq("", rows[0].Assignee)
	a.Eq(res.ChildID, rows[0].Metadata["released_from"])
}
