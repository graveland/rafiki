// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// Written only by the remote child exit monitor; cleared on relaunch.
const darajaExitConfirmedLabel = "rafiki/daraja-exit-confirmed"

// Only the non-respawning script's acknowledged outcome proves that its
// hosted work cannot run again. A Claude Exited event covers one process,
// not its respawning host; even Shutdown does not fence a racing Restart.
// The runner reports -1 when it lost contact, and abandon synthesizes 0/killed.
func darajaExitProven(snap childstore.Snapshot, res child.ShutdownResult) bool {
	return snap.Kind == protocol.KindScript && snap.Labels["rafiki/daraja-pgid"] != "" && !res.Abandoned && res.ExitCode >= 0
}

// The claim and pending-map check must be atomic with takeResumablePending.
func (c *Controller) claimExitedTaskWork(childID string) bool {
	if c.stopping.Load() {
		return false
	}
	if _, relaunch := c.darajaLost.Load(childID); relaunch {
		return false
	}
	c.pendingResumes.mu.Lock()
	defer c.pendingResumes.mu.Unlock()
	_, pending := c.pendingResumes.m[childID]
	return !pending && c.spawnClaims.tryClaimStopped(childID)
}

func (c *Controller) markRecoveryStopped(rec childstore.ChildRecord) {
	if !c.claimExitedTaskWork(rec.ChildID) {
		return
	}
	defer c.spawnClaims.release(rec.ChildID)
	c.markRecoveryStoppedClaimed(rec)
}

// Only terminal recovery paths call this; an exited placeholder is not proof
// of death. A daraja process may have survived this daemon's restart.
func (c *Controller) markRecoveryStoppedClaimed(rec childstore.ChildRecord) {
	if c.stopping.Load() || rec.Status == string(protocol.StatusExited) || childstore.IsDaraja(rec.Labels) {
		return
	}
	snap, present := c.st.Get(rec.ChildID)
	if !present || snap.Status != protocol.StatusExited ||
		(snap.Labels["rafiki/daemon"] != "" && snap.Labels["rafiki/daemon"] != rec.DaemonID) {
		return
	}
	writer, ok := c.children.(interface {
		MarkRecoveryExited(context.Context, childstore.ChildRecord, string) (marked, retry bool, err error)
	})
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.baseCtx, 3*time.Second)
	defer cancel()
	marked, retry, err := writer.MarkRecoveryExited(ctx, rec, c.daemonID)
	if marked && c.daemonID != "" {
		// The durable mark can adopt the exact foreign-lapsed observation
		// if the earlier best-effort adoption failed. Match Close's fence.
		_ = c.st.Update(rec.ChildID, func(s *childstore.Session) {
			if s.Labels == nil {
				s.Labels = make(map[string]string)
			}
			s.Labels["rafiki/daemon"] = c.daemonID
		})
	}
	if err != nil && c.baseCtx.Err() == nil {
		slog.Warn("record stopped child during recovery", "childId", rec.ChildID, "error", err)
	}
	if retry || err != nil {
		// Keep the original revision on retries. Never overwrite a later
		// launch, other owner or close, even after a lost DB response.
		c.at("recovery:exited:"+rec.ChildID, c.now().Add(time.Minute), func() { c.markRecoveryStopped(rec) })
	}
}

func (c *Controller) sweepExitedAssignments(ctx context.Context, childID string) ([]tasks.Task, error) {
	if !c.claimExitedTaskWork(childID) {
		return nil, nil
	}
	defer c.spawnClaims.release(childID)
	return c.sweepExitedAssignmentsClaimed(ctx, childID)
}

func (c *Controller) sweepExitedAssignmentsClaimed(ctx context.Context, childID string) ([]tasks.Task, error) {
	if snap, ok := c.st.Get(childID); ok && snap.Status != protocol.StatusExited {
		return nil, nil
	}
	if db, ok := c.tasks.(*tasksdb.PostgresStore); ok {
		rows, err := db.OrphanExitedAssigned(ctx, childID, c.daemonID)
		if err == nil {
			tasks.NotifyOrphaned(rows, func(n tasks.Notice) { c.notifyExitedTaskLedger(childID, n) })
		}
		return rows, err
	}
	// A non-durable store cannot establish durable stop proof for daraja.
	if snap, ok := c.st.Get(childID); ok && (!c.ownsChildRow(snap) || childstore.IsDaraja(snap.Labels)) {
		return nil, nil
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

const (
	exitedTaskPage         = 16
	exitedTaskPagesPerTick = 8
)

func (c *Controller) armExitedTaskSweep(ctx context.Context, after string, when time.Time) {
	if _, ok := c.tasks.(*tasksdb.PostgresStore); !ok {
		return
	}
	// The independent scheduled successor is armed before entering DB work.
	// Keep the previous cursor on panic; if a callback hangs unusually long,
	// its successors keep the schedule alive without overlapping the pass.
	c.scheduleExitedTaskSweep(ctx, when, func() {
		after = c.reconcileExitedAssignments(ctx, after)
	})
}

func (c *Controller) scheduleExitedTaskSweep(ctx context.Context, when time.Time, work func()) {
	var mu sync.Mutex
	var arm func(time.Time)
	arm = func(when time.Time) {
		if ctx.Err() != nil {
			return
		}
		c.at("sweep:exited-tasks", when, func() {
			if ctx.Err() != nil {
				return
			}
			arm(c.now().Add(time.Minute))
			if mu.TryLock() {
				defer mu.Unlock()
				work()
			}
		})
	}
	arm(when)
}

// Advance past failures this pass so a busy owner cannot permanently hide
// later rows. A new pass starts from the beginning, including after restart.
func (c *Controller) reconcileExitedAssignments(lifetime context.Context, after string) string {
	db, ok := c.tasks.(*tasksdb.PostgresStore)
	if !ok || c.stopping.Load() {
		return after
	}
	ctx, cancel := context.WithTimeout(lifetime, 10*time.Second)
	defer cancel()
	for range exitedTaskPagesPerTick {
		if ctx.Err() != nil {
			break
		}
		ids, err := db.ExitedWithAssignments(ctx, after, c.daemonID, exitedTaskPage)
		if err != nil {
			if lifetime.Err() == nil {
				slog.Warn("scan exited task assignments failed", "error", err)
			}
			break
		}
		for _, candidate := range ids {
			if ctx.Err() != nil {
				return after
			}
			id := candidate.Assignee
			after = id
			if candidate.UncertainClosed {
				c.queueDarajaNotice(id, "", "the daemon record was closed without a remote stop receipt", true)
			}
			if !candidate.Exited {
				continue
			}
			item, stop := context.WithTimeout(ctx, 3*time.Second)
			_, err := c.sweepExitedAssignments(item, id)
			stop()
			if err != nil && lifetime.Err() == nil {
				slog.Debug("exited task assignment still pending", "childId", id, "error", err)
			}
		}
		if len(ids) < exitedTaskPage {
			return "" // one traversal per tick; never revisit the same page
		}
	}
	return after
}
