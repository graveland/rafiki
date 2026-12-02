// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/childstore"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// ownTaskLedger excludes native threads: their parent:thread IDs are not ltree
// labels, and a thread has no independent ledger.
func (c *Controller) ownTaskLedger(snap childstore.Snapshot) (tasks.Ledger, bool) {
	if snap.Native || strings.Contains(snap.ChildID, ":") {
		return tasks.Ledger{}, false
	}
	owner, _ := c.OwnerUserIDForChild(snap.ChildID)
	return tasks.ChildLedger(owner, snap.ChildID), true
}

// tasksFor observes committed task writes. Only the calling child's exact
// ledger can publish on its unscoped TasksChanged bus.
func (c *Controller) tasksFor(childID string) tasks.Store {
	if c.tasks == nil {
		return nil
	}
	notify := func(n tasks.Notice) {
		if childID != "" && n.Ledger.Scope == tasks.ChildLedger(n.Ledger.OwnerUserID, childID).Scope {
			c.publishTasksChanged(childID, n)
		}
		c.publishTaskTreeChange(childID, n)
	}
	observed := tasks.Notifying(c.tasks, notify)
	if db, ok := c.tasks.(*tasksdb.PostgresStore); ok {
		return taskResolutionStore{observed, db, c, childID, notify}
	}
	return observed
}

func (c *Controller) publishTaskTreeChange(writerChildID string, n tasks.Notice) {
	at := time.Now()
	for _, t := range n.Tasks {
		c.publishTreeChange(recall.Change{
			Kind: "task", OwnerUserID: n.Ledger.OwnerUserID,
			Path: n.Ledger.Scope + ".tasks." + t.Handle, Name: t.Name,
			Op: n.Kind, WriterChildID: writerChildID, FirstLine: recall.ChangeFirstLine(t.Content), At: at,
		})
	}
}

// publishTasksChanged reports a committed ledger mutation to childID's bus.
// The notice already carries the rows as they read after the store returned,
// so nothing is re-read here.
func (c *Controller) publishTasksChanged(childID string, n tasks.Notice) {
	rows := make([]*rafikiv1.TaskChange, 0, len(n.Tasks))
	for _, t := range n.Tasks {
		rows = append(rows, &rafikiv1.TaskChange{
			Handle:     t.Handle,
			Content:    t.Content,
			ActiveForm: t.ActiveForm,
			Status:     string(t.Status),
			Assignee:   t.Assignee,
			DropReason: t.DropReason,
		})
	}
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_TasksChanged{
			TasksChanged: &rafikiv1.TasksChanged{Kind: n.Kind, Tasks: rows},
		},
	})
}
