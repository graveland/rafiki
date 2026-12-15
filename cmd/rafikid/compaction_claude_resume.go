// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"

	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

// resumeFailedClaudeCut implements the operator's narrow recovery choice: a
// possibly-live adopted replacement may not share a capture UUID with an
// explicit Resume. Build a fresh session with the original hand-over as its
// only bootstrap, not Resume's ordinary --resume of that recorded UUID.
// A busy executor slot still refuses; this path never generically reaps it.
func (c *Controller) resumeFailedClaudeCut(ctx context.Context, id, apiKey string) (bool, protocol.SpawnResponseData, error) {
	var result protocol.SpawnResponseData
	if !claudeCompactionAvailable || c.compactions == nil {
		return false, result, nil
	}
	snap, ok := c.st.Get(id)
	if !ok || snap.Kind != protocol.KindClaude || snap.Native || snap.Status != protocol.StatusExited {
		return false, result, nil
	}
	// Inventory seeding can fail before the current intent gets an op label
	// (admitted/draining). Explicit Resume must find that op as well.
	read, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRead()
	label := snap.Labels[claudeCutOpLabel]
	if label == "" {
		op, open, err := c.compactions.Open(read, id)
		if err != nil {
			return true, result, errors.New("compact: cannot check operation state")
		}
		if open && op.Phase.Unfinished() {
			return true, result, c.resumeClaudeDriver(read, snap, op)
		}
		return false, result, nil
	}
	op, err := c.compactions.Get(read, label)
	if err != nil {
		return true, result, err
	}
	if op.ChildID != id || op.ChildKind != protocol.KindClaude {
		return true, result, errors.New("cannot verify Claude compaction association")
	}
	if op.Phase.Unfinished() {
		return true, result, c.resumeClaudeDriver(read, snap, op)
	}
	if op.Phase == compactops.PhaseDone {
		// Exited is a local placeholder, not evidence that the hand-over was
		// consumed. Explicit Resume may drive reconciliation, but only a verified
		// exact stop permits reusing the witnessed session.
		rec := childstore.RecordFromSnapshot(snap)
		rec.Status = string(protocol.StatusIdle)
		_, drive, seal, err := c.claudeBootPhase(read, rec, ownedByMe, op)
		if err != nil {
			return true, result, err
		}
		if drive {
			return true, result, c.resumeClaudeDriver(read, snap, op)
		}
		if seal {
			return true, result, compactBusy()
		}
		if err := c.checkDarajaBinding(read, snap); err != nil {
			return true, result, err
		}
		if snap.Labels[claudeCutStrictCaptureLabel] != "true" || !c.restoreClaudeBootCapture(read, rec) {
			c.unsealClaudeBootFence(id)
		}
		return false, result, nil
	}
	if op.Phase != compactops.PhaseFailed && op.Phase != compactops.PhaseCancelled {
		return true, result, compactBusy()
	}
	cancelRead()
	if err = c.prepareOwnedClaudeCut(ctx, snap); err != nil {
		return true, result, err
	}
	if !c.claudeExecutorLive(bindingOf(snap).executor) {
		return true, result, errors.New("compaction recovery requires the pinned executor")
	}
	if !server.ValidClaudeCaptureSession(snap.SessionID) {
		return true, result, errors.New("cannot fence the failed Claude session")
	}
	c.holdCompaction(id, op.ID)
	c.compactMu.Lock()
	run := c.compactRuns[id]
	cr := &claudeCompactionRun{strictCapture: true}
	run.claude = cr
	c.compactMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	c.compactMu.Lock()
	cr.cancel = cancel
	closeWaiting := run.closeWaiting
	c.compactMu.Unlock()
	defer func() { cancel(); c.compactMu.Lock(); cr.cancel = nil; c.compactMu.Unlock() }()
	failed := true
	defer func() {
		if failed && c.drivingClaudeCompaction(id, run) {
			c.releaseCompaction(id)
		}
	}()
	if closeWaiting {
		return true, result, compactBusy()
	}
	if c.pins != nil {
		cr.pins, err = c.preparePinLaunch(ctx, id, op.OwnerUserID, true)
		if err != nil {
			return true, result, err
		}
	}
	cr.pinsPrepared = true
	cid, err := c.lookupChildConversation(ctx, snap)
	if err != nil || cid == "" {
		return true, result, errors.New("cannot locate the Claude compaction conversation")
	}

	text := op.Handover
	if c.refuseSecretInput(op.OwnerUserID, text) != nil {
		text = withheldHandover
	}
	envelope := compactionEnvelope(op, text)
	if err := c.refuseSecretInput(op.OwnerUserID, envelope); err != nil {
		return true, result, err
	}
	cr.spec = captureHandoverSpec{Conversation: cid, Text: envelope}
	c.captureFlights.mu.Lock()
	previous := c.captureFlights.flight(id).cut
	c.captureFlights.mu.Unlock()
	if previous != nil {
		cr.cut, err = c.rotatePendingCaptureCut(ctx, previous, snap.SessionID, cr.spec)
	} else {
		var closed *captureCut
		closed, err = c.closeCaptureIntake(ctx, id, snap.SessionID, claudeCompactionDrain)
		if err == nil {
			if c.bumpCaptureGeneration(closed, cr.spec) {
				cr.cut = closed
			} else {
				c.reopenCaptureIntake(closed)
				err = errors.New("cannot fence Claude capture for Resume")
			}
		}
	}
	if err != nil {
		return true, result, err
	}

	// A request reserved before the cut can move the head even when its
	// retiring process was already deemed unreachable. Read only after Done.
	state, err := c.convs.Open(cid).State(ctx)
	if err != nil || !c.setPendingCaptureHead(cr.cut, state.HeadID) {
		c.sealPendingCaptureCut(cr.cut)
		return true, result, errors.New("cannot settle the Claude compaction head")
	}
	cr.spec.PreviousHead = state.HeadID
	if !c.drivingClaudeCompaction(id, run) {
		return true, result, context.Canceled
	}
	empty := ""
	next, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{NewSessionID: &empty, BoundaryNodeID: &empty, Error: &empty})
	if err != nil {
		return true, result, err
	}
	// Reuse the exact row ID even if a previous attempt retired it. This is an
	// explicit operator re-drive, never the automatic resend of a second row.
	if err = c.rependClaudeHandover(ctx, next, envelope); err != nil {
		c.failClaudeCompaction(next, run, "cannot prepare explicit Claude recovery hand-over")
		return true, result, err
	}
	launch := context.WithValue(ctx, exactClaudePredecessorKey{}, bindingOf(snap))
	launch = context.WithValue(launch, claudeCutLaunchKey{}, claudeCutLaunch{next, run})
	result, err = c.resumeClaimed(launch, id, apiKey, false)
	if err != nil {
		c.failClaudeCompaction(next, run, "explicit fresh Claude recovery launch failed")
		return true, result, err
	}
	failed = false
	c.kickCompaction(id)
	return true, result, nil
}

// Resume holds the lifecycle claim. Installing a hold from an unverified
// observation would let a foreign row disturb capture and inbox admission.
func (c *Controller) resumeClaudeDriver(ctx context.Context, snap childstore.Snapshot, op compactops.Op) error {
	if op.ChildID != snap.ChildID || op.ChildKind != protocol.KindClaude {
		return errors.New("cannot verify Claude compaction association")
	}
	if err := c.checkDarajaBinding(ctx, snap); err != nil {
		return err
	}
	c.holdCompaction(snap.ChildID, op.ID)
	c.kickCompaction(snap.ChildID)
	return compactBusy()
}

func (c *Controller) rependClaudeHandover(ctx context.Context, op compactops.Op, envelope string) error {
	_, err := c.pool.Exec(ctx, `WITH owned AS MATERIALIZED (
 SELECT c.child_id FROM conversations.child c JOIN conversations.child_compaction o USING (child_id)
 WHERE o.id=$1 AND c.child_id=$2 AND c.daemon_id=$5 AND c.closed_at IS NULL
   AND o.phase='delivering' AND c.labels->>'rafiki/compaction-op'=$1 FOR SHARE OF c, o
 ) UPDATE conversations.agent_inbox SET state='pending',updated_at=now(),drop_reason=NULL,body=$4
 WHERE id=$1 AND child_id=(SELECT child_id FROM owned) AND source=$3`, op.ID, op.ChildID, claudeHandoverSource, envelope, c.daemonID)
	return err
}
