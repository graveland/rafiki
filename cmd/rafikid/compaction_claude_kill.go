// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type resumeClaudeKillKey struct{}

func (c *Controller) armClaudeKill(id string) {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	if run := c.compactRuns[id]; run != nil {
		run.killRequested, run.killNeedsExactStop = true, true
	}
}

// Set before touching the executor. The locked child (owner and current
// binding) and locked op (observed phase) are the authorities, not status
// or an error string. A snapshot write cannot erase this reserved label.
func (c *Controller) persistClaudeKill(ctx context.Context, snap childstore.Snapshot, op compactops.Op) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	b := bindingOf(snap)
	args := []any{snap.ChildID, c.daemonID, snap.OwnerUserID, b.executor, b.launch, op.ID}
	var accepted string
	db, ok := c.children.(interface {
		MarkClaudeCompactionKill(context.Context, childstore.ChildRecord, string, compactops.Phase) error
	})
	if !ok {
		return errors.New("cannot persist Claude Kill without a durable child store")
	}
	rec := childstore.RecordFromSnapshot(snap)
	rec.DaemonID = c.daemonID
	err := db.MarkClaudeCompactionKill(ctx, rec, op.ID, op.Phase)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		// A committed write can lose its reply. Read back the exact marker
		// on a fresh bounded context, never mistake another launch for it.
		read, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		if check := c.pool.QueryRow(read, `SELECT child_id FROM conversations.child
 WHERE child_id=$1 AND coalesce(daemon_id,'')=$2 AND coalesce(owner_user_id::text,'')=$3
 AND closed_at IS NULL AND labels->>'rafiki/executor'=$4 AND labels->>'rafiki/daraja-notice-launch'=$5
 AND labels->>'rafiki/compaction-kill-op'=$6`, args...).Scan(&accepted); check == nil {
			err = nil
		}
	}
	if err != nil {
		return err
	}
	c.armClaudeKill(snap.ChildID)
	c.installClaudeBootFence(rec)
	return c.st.Update(snap.ChildID, func(s *childstore.Session) { s.Labels[childstore.ClaudeKillOpLabel] = op.ID })
}

// Only exact REAPED can clear the marker without a fresh Resume. Force the
// boot status to exited too: the row may still say idle from before a crash.
func (c *Controller) settleClaudeKill(ctx context.Context, id string) error {
	snap, ok := c.st.Get(id)
	if !ok || snap.Labels[childstore.ClaudeKillOpLabel] == "" {
		return errDarajaBindingMismatch
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	b := bindingOf(snap)
	tag, err := c.pool.Exec(ctx, `WITH owned AS MATERIALIZED (
 SELECT child_id FROM conversations.child WHERE child_id=$1 AND coalesce(daemon_id,'')=$2
 AND coalesce(owner_user_id::text,'')=$3 AND closed_at IS NULL
 AND labels->>'rafiki/executor'=$4 AND labels->>'rafiki/daraja-notice-launch'=$5
 AND (labels->>'rafiki/compaction-kill-op'=$6 OR (NOT (labels ? 'rafiki/compaction-kill-op') AND status='exited')) FOR UPDATE
 ), settled AS MATERIALIZED (
 SELECT o.child_id FROM owned JOIN conversations.child_compaction o USING (child_id)
 WHERE o.id=$6 AND o.phase IN ('done','cancelled') FOR SHARE OF o
 ) UPDATE conversations.child SET labels=labels - 'rafiki/compaction-kill-op' - 'rafiki/rate-limit-resume-at',
 status='exited',pid=NULL,exited_at=coalesce(exited_at,now()),updated_at=now()
 WHERE child_id=(SELECT child_id FROM settled)`,
		id, c.daemonID, snap.OwnerUserID, b.executor, b.launch, snap.Labels[childstore.ClaudeKillOpLabel])
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errDarajaBindingMismatch
	}
	return c.st.Update(id, func(s *childstore.Session) {
		delete(s.Labels, childstore.ClaudeKillOpLabel)
		delete(s.Labels, rateLimitResumeLabel)
		s.Status = protocol.StatusExited
	})
}

func (c *Controller) isHeldManagedClaude(id string) bool {
	_, held := c.compactionHeld(id)
	snap, ok := c.st.Get(id)
	b := bindingOf(snap)
	return claudeCompactionAvailable && held && ok && snap.Kind == protocol.KindClaude && b.launch != "" && b.executor != ""
}

// Cancel only the in-flight work. The claimed durable precheck must still
// succeed before Kill becomes an intention the driver can act on.
func (c *Controller) interruptClaudeKillAttempt(id string) *compactionRun {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	if run := c.compactRuns[id]; run != nil && run.attemptCancel != nil {
		run.attemptCancel()
		return run
	}
	return nil
}

func (c *Controller) rekickInterruptedClaudeKill(id string, run *compactionRun) {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	// Only retry the interrupted hold, not a later operation on this child.
	// Close/Resume waiters take over retry ownership. The scheduled driver
	// also rechecks durable ownership and the tombstone under the claim.
	if op, held := c.compactHold[id]; held && c.compactRuns[id] == run &&
		!run.leaseLost && !run.closeWaiting && !run.killResumeWaiting {
		c.scheduleCompaction(id, op, 0)
	}
}

// The tracked runner was already asked to stop. Its Shutdown ACK can precede
// the executor's slot retirement, so wait for exact proof without issuing a
// second stop. The untracked/background path still makes one observation.
func (c *Controller) waitCurrentClaudeKillReaped(ctx context.Context, stopped childstore.Snapshot) error {
	snap, ok := c.st.Get(stopped.ChildID)
	if !ok || bindingOf(snap) != bindingOf(stopped) || snap.OwnerUserID != stopped.OwnerUserID {
		return errDarajaBindingMismatch
	}
	return c.stopClaudeExactClaimed(ctx, snap, nil)
}

// An unwrapped reconcile only takes one observation. UNKNOWN is a reason to
// retry in the background, not a reason to hold an operator's Resume hostage.
func (c *Controller) probeClaudeKillReaped(ctx context.Context, snap childstore.Snapshot) error {
	if _, live := c.cm.Get(snap.ChildID); live || snap.Status != protocol.StatusExited {
		return errDarajaBindingMismatch
	}
	if err := c.checkDarajaBinding(ctx, snap); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, exactStopWindow)
	defer cancel()
	reaped, err := c.queryDarajaReaped(ctx, snap.ChildID, bindingOf(snap))
	if err == nil && !reaped {
		err = errDarajaBindingMismatch
	}
	return err
}

// Wait only for an actual in-flight reconciliation to unwind. Ordinary
// relaunch contention retains its nonblocking refusal, as does concurrent Close.
func (c *Controller) claimClaudeKillResume(ctx context.Context, id string) bool {
	if !claudeCompactionAvailable {
		return false
	}
	c.compactMu.Lock()
	run := c.compactRuns[id]
	if run == nil || !run.killNeedsExactStop || run.closeWaiting || run.killResumeWaiting || run.attemptCancel == nil {
		c.compactMu.Unlock()
		return false
	}
	run.killResumeWaiting = true
	run.attemptCancel()
	c.compactMu.Unlock()
	defer func() {
		c.compactMu.Lock()
		run.killResumeWaiting = false
		c.compactMu.Unlock()
		c.kickCompaction(id)
	}()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if c.spawnClaims.tryClaim(id) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-c.baseCtx.Done():
			return false
		case <-tick.C:
		}
	}
}

// Resolve the tree witness before reusing the operation. No stop RPC, no
// compensation of an unwitnessed cut: the prior session remains fenced.
func (c *Controller) prepareKilledClaudeResume(ctx context.Context, snap childstore.Snapshot, op compactops.Op) error {
	id := snap.ChildID
	c.holdCompaction(id, op.ID)
	c.armClaudeKill(id)
	if err := c.finishKilledClaudeCut(ctx, id, errDarajaBindingMismatch, true); err != nil {
		return err
	}
	op, err := c.compactions.Get(ctx, op.ID)
	if err != nil || op.Phase == compactops.PhaseCancelled {
		return err
	}
	if op.Phase == compactops.PhaseDone {
		if snap.Labels[claudeCutOpLabel] == op.ID {
			state, err := c.claudeHandoverState(ctx, op)
			if err != nil {
				return err
			}
			if state == "dropped" {
				// Not a receipt: keep this association and the Kill marker
				// until the guarded intent rotates to a fresh session. The
				// original witnessed op and dropped row are not replayed.
				return nil
			}
			return c.consumeClaudeHandover(ctx, op, snap, false)
		}
		return nil // already consumed by a previous attempt
	}
	reason := "killed"
	_, err = c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseCancelled, compactops.Fields{Error: &reason})
	return err
}
