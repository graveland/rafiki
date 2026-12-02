// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func (c *Controller) sweepExitedAssignments(ctx context.Context, childID string) ([]tasks.Task, error) {
	if c.stopping.Load() {
		return nil, nil
	}
	// An executor-loss exit is headed for relaunch, not reassignment.
	if _, relaunch := c.darajaLost.Load(childID); relaunch {
		return nil, nil
	}
	// Like takeResumablePending, inspect the pending map and take the claim
	// under the same mutex. Never claim a pending child: that could make its
	// one executor-connect wake skip the entry and leave it stranded.
	c.pendingResumes.mu.Lock()
	_, pending := c.pendingResumes.m[childID]
	claimed := !pending && c.spawnClaims.tryClaim(childID)
	c.pendingResumes.mu.Unlock()
	if !claimed {
		return nil, nil
	}
	defer c.spawnClaims.release(childID)
	if snap, ok := c.st.Get(childID); ok && (snap.Status != protocol.StatusExited || !c.ownsChildRow(snap)) {
		return nil, nil
	}
	if db, ok := c.tasks.(*tasksdb.PostgresStore); ok {
		rows, err := db.OrphanExitedAssigned(ctx, childID, c.daemonID)
		if err == nil {
			tasks.NotifyOrphaned(rows, func(n tasks.Notice) { c.notifyExitedTaskLedger(childID, n) })
		}
		return rows, err
	}
	return tasks.Notifying(c.tasks, func(n tasks.Notice) { c.notifyExitedTaskLedger(childID, n) }).OrphanAssigned(ctx, childID)
}

func (c *Controller) notifyExitedTaskLedger(childID string, n tasks.Notice) {
	c.publishTaskTreeChange(childID, n)
	if ledgerChild, ok := strings.CutPrefix(n.Ledger.Scope, "child."); ok {
		if snap, registered := c.st.Get(ledgerChild); registered {
			if own, ok := c.ownTaskLedger(snap); ok && own == n.Ledger {
				c.publishTasksChanged(ledgerChild, n)
			}
		}
	}
}

const exitedTaskPage = 16

func (c *Controller) armExitedTaskSweep(ctx context.Context, after string, when time.Time) {
	if _, ok := c.tasks.(*tasksdb.PostgresStore); !ok || ctx.Err() != nil {
		return
	}
	c.at("sweep:exited-tasks", when, func() {
		next := c.reconcileExitedAssignments(ctx, after)
		c.armExitedTaskSweep(ctx, next, c.now().Add(time.Minute))
	})
}

// Bounded independently of corpus size. Advance past failures this pass so a
// single busy owner cannot permanently hide later rows. A new pass starts
// from the beginning, including after daemon restart.
func (c *Controller) reconcileExitedAssignments(lifetime context.Context, after string) string {
	db, ok := c.tasks.(*tasksdb.PostgresStore)
	if !ok || c.stopping.Load() {
		return after
	}
	ctx, cancel := context.WithTimeout(lifetime, 10*time.Second)
	defer cancel()
	ids, err := db.ExitedWithAssignments(ctx, after, c.daemonID, exitedTaskPage)
	if err != nil {
		if lifetime.Err() == nil {
			slog.Warn("scan exited task assignments failed", "error", err)
		}
		return after
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return after
		}
		item, stop := context.WithTimeout(ctx, 3*time.Second)
		_, err := c.sweepExitedAssignments(item, id)
		stop()
		if err != nil && lifetime.Err() == nil {
			slog.Debug("exited task assignment still pending", "childId", id, "error", err)
		}
		after = id
	}
	if len(ids) < exitedTaskPage {
		return ""
	}
	return after
}
