// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

const claudeCompactionAvailable = true

const claudeCompactionDrain = 30 * time.Second
const claudeAdoptionAttempt = 3 * time.Second
const claudeMetadataWait = 2*claudeAdoptionAttempt + time.Second

type claudeCompactionRun struct {
	invocation    [32]byte // only populated by a live self-compaction admission
	strictCapture bool     // explicit fresh Resume: previous session may survive

	// Owned by the lifecycle claim; retiring and cancel are also read by
	// the exit handler and operator Kill, respectively, under compactMu.
	retiring        *child.Child
	deferredExit    func() // guarded by compactMu
	replacement     *child.Child
	handoverAttempt *child.Child // claimed writer; an ambiguous Send still counts
	adoption        sync.Mutex   // serializes the callback and driver's exact adoption retry
	retiredProven   bool
	stopAttempted   bool
	preStopReason   string
	preStopCapture  captureFlight
	retiringBinding claudeLaunchBinding
	pins            pins.Launch
	pinsPrepared    bool
	launchAttempts  int
	cancel          context.CancelFunc
	cut             *captureCut
	spec            captureHandoverSpec
}

// drainClaudeCompaction installs the capture boundary before any terminal
// stop. A timed-out reservation leaves the generation, conversation and
// process untouched. The head to cut is the post-drain head, not the tag's
// admission head: the initiating turn can append after Admit.
func (c *Controller) drainClaudeCompaction(ctx context.Context, op compactops.Op, snap childstore.Snapshot, run *claudeCompactionRun, timeout time.Duration, requireInvocation bool) error {
	if run.cut != nil {
		return nil
	}
	if !server.ValidClaudeCaptureSession(snap.SessionID) {
		return errors.New("compact: retiring Claude session is not known")
	}
	cid, err := c.lookupChildConversation(ctx, snap)
	if err != nil || cid == "" {
		return fmt.Errorf("compact: no verified conversation to cut: %w", err)
	}
	text := op.Handover
	if c.refuseSecretInput(op.OwnerUserID, text) != nil {
		text = withheldHandoverText(op)
	}
	envelope := compactionEnvelope(op, text)
	if err := c.refuseSecretInput(op.OwnerUserID, envelope); err != nil {
		return err
	}
	cut, err := c.closeCaptureIntake(ctx, op.ChildID, snap.SessionID, timeout)
	if err != nil {
		return fmt.Errorf("compact: Claude capture did not drain: %w", err)
	}
	armed := false
	defer func() {
		if !armed {
			c.reopenCaptureIntake(cut)
		}
	}()
	state, err := c.convs.Open(cid).State(ctx)
	if err != nil {
		return err
	}
	if state.HeadID == "" || (state.ClearPending && op.Phase != compactops.PhaseRelaunching) {
		return errors.New("compact: missing conversation head or another clear is pending")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if requireInvocation {
		if err := c.captureFlights.consumeCompactCall(cut, run.invocation); err != nil {
			return err
		}
	}
	spec := captureHandoverSpec{Conversation: cid, PreviousHead: state.HeadID, Text: envelope}
	if !c.bumpCaptureGenerationSaving(cut, spec, &run.preStopCapture) {
		return errors.New("compact: capture generation changed during drain")
	}
	armed = true
	run.cut, run.spec, run.retiringBinding = cut, spec, bindingOf(snap)
	return nil
}

// The current intent carries the operation ID and the exact cut head. Neither
// is a launch history. An ordinary Resume installs an unassociated intent.
const claudeCutOpLabel = "rafiki/compaction-op"
const claudeCutHeadLabel = "rafiki/compaction-head"

// A possibly surviving UUID requires exact current-session capture after
// boot, including after ordinary relaunch. This is a policy bit, not a
// history of launches or credentials.
const claudeCutStrictCaptureLabel = "rafiki/compaction-exact-capture"

type claudeCutLaunchKey struct{}
type claudeCutLaunch struct {
	op  compactops.Op
	run *compactionRun
}

func (c *Controller) drivingClaudeCompaction(id string, run *compactionRun) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	return c.compactRuns[id] == run && !run.killRequested && !run.leaseLost && !run.closeWaiting
}

func (c *Controller) deferClaudeCompactionExit(id string, ch *child.Child, teardown func()) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	run := c.compactRuns[id]
	if run == nil || run.claude == nil {
		return false
	}
	cr := run.claude
	if (cr.retiring != ch && cr.replacement != ch) || run.killRequested || run.leaseLost {
		// A final exit owns its normal tail; don't run the retiring tail as well.
		cr.deferredExit = nil
		return false
	}
	cr.deferredExit = teardown
	return true
}

// prepareOwnedClaudeCut verifies the latest durable launch before touching
// capture. Boot recovery waits for the pin rather than selecting another host.
func (c *Controller) prepareOwnedClaudeCut(ctx context.Context, snap childstore.Snapshot) error {
	if !c.claudeExecutorRouted() || c.captureStore == nil {
		return errors.New("managed Claude capture is unavailable")
	}
	return c.checkDarajaBinding(ctx, snap)
}

func (c *Controller) launchClaudeCut(ctx context.Context, op compactops.Op, run *compactionRun, predecessor claudeLaunchBinding) error {
	if ctx.Err() != nil || !c.drivingClaudeCompaction(op.ChildID, run) {
		return context.Canceled
	}
	if run.claude.launchAttempts >= 3 {
		return errors.New("compact: Claude compaction launch retry limit reached")
	}
	run.claude.launchAttempts++
	ctx = context.WithValue(ctx, exactClaudePredecessorKey{}, predecessor)
	ctx = context.WithValue(ctx, claudeCutLaunchKey{}, claudeCutLaunch{op, run})
	_, err := c.resumeClaimed(ctx, op.ChildID, "", false)
	return err
}

// recoverStoppedClaudeCandidate never interprets absence of the daemon wrapper
// as a stop. A superseded intent can be retried only after its own executor
// proof, never the proof used when committing that intent.
func (c *Controller) recoverStoppedClaudeCandidate(ctx context.Context, op compactops.Op, run *compactionRun, snap childstore.Snapshot) error {
	if err := c.stopClaudeExactClaimed(ctx, snap, nil); err != nil {
		return err
	}
	cr := run.claude
	// Ordinary cut intents are committed only after the retiring proof. An
	// explicit fresh recovery is the deliberate exception to that rule.
	cr.retiredProven = snap.Labels[claudeCutStrictCaptureLabel] != "true"
	cid, err := c.lookupChildConversation(ctx, snap)
	if err != nil || cid == "" {
		return errors.New("cannot resolve the Claude compaction conversation")
	}
	state, err := c.convs.Open(cid).State(ctx)
	if err != nil {
		return err
	}
	previous := snap.Labels[claudeCutHeadLabel]
	if previous == "" || previous != state.HeadID {
		return errors.New("compact: Claude compaction clear was consumed or its predecessor changed")
	}
	// An unbound successor never supplied an adopted session. Its durable child
	// row still carries the original retired UUID, which also remains fenced.
	recovered := op
	recovered.Phase = compactops.PhaseRelaunching
	prior := cr.cut
	if prior == nil {
		// Owned associated boot recovery was sealed before the HTTP face
		// opened. Reuse its exact handle only after proving the current stop.
		c.captureFlights.mu.Lock()
		f := c.captureFlights.flight(op.ChildID)
		if f.aborting && !f.finished {
			prior = f.cut
		}
		c.captureFlights.mu.Unlock()
	}
	if prior != nil {
		text := op.Handover
		if c.refuseSecretInput(op.OwnerUserID, text) != nil {
			text = withheldHandoverText(op)
		}
		cr.spec = captureHandoverSpec{Conversation: cid, PreviousHead: previous, Text: compactionEnvelope(op, text)}
		if err := c.refuseSecretInput(op.OwnerUserID, cr.spec.Text); err != nil {
			return err
		}
		cr.cut, err = c.rotatePendingCaptureCut(ctx, prior, snap.SessionID, cr.spec)
	} else {
		err = c.drainClaudeCompaction(ctx, recovered, snap, cr, claudeCompactionDrain, false)
	}
	if err != nil {
		return err
	}
	if cr.spec.PreviousHead != previous {
		return errors.New("compact: Claude cut predecessor changed")
	}
	if err := c.prepareClaudeCutPins(ctx, op, cr); err != nil {
		return err
	}
	if op.NewSessionID != "" {
		empty := ""
		if _, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, op.Phase, compactops.Fields{NewSessionID: &empty}); err != nil {
			return err
		}
	}
	return c.launchClaudeCut(ctx, op, run, bindingOf(snap))
}

func (c *Controller) prepareClaudeCutPins(ctx context.Context, op compactops.Op, cr *claudeCompactionRun) error {
	if cr.pinsPrepared {
		return nil
	}
	var section string
	if c.pins != nil {
		launch, err := c.preparePinLaunch(ctx, op.ChildID, op.OwnerUserID, true)
		if err != nil {
			return err
		}
		cr.pins = launch
		section = launch.Snapshot().Section()
	}
	if op.PinsDigest != fmt.Sprintf("%x", sha256.Sum256([]byte(section))) {
		return errors.New("compact: Claude replacement pins changed since admission")
	}
	cr.pinsPrepared = true
	return nil
}

func (c *Controller) driveClaudeCompaction(parent context.Context, op compactops.Op, run *compactionRun) {
	id := op.ChildID
	ctx, cancel := context.WithTimeout(parent, 60*time.Second)
	c.compactMu.Lock()
	if run.killRequested || run.leaseLost || run.closeWaiting {
		c.compactMu.Unlock()
		cancel()
		return
	}
	cr := run.claude
	if cr == nil {
		cr = &claudeCompactionRun{}
		run.claude = cr
	}
	cr.cancel = cancel
	c.compactMu.Unlock()
	defer func() { cancel(); c.compactMu.Lock(); cr.cancel = nil; c.compactMu.Unlock() }()
	if cr.preStopReason != "" {
		c.cancelClaudePreStop(op, run, cr.preStopReason)
		return
	}
	snap, known := c.st.Get(id)
	if !known {
		c.failClaudeCompaction(op, run, "Claude child is not tracked")
		return
	}
	ch, _ := c.cm.Get(id)
	if op.Phase == compactops.PhaseCancelled || op.Phase == compactops.PhaseFailed {
		c.releaseCompaction(id)
		return
	}
	if op.Phase != compactops.PhaseDone && op.Phase != compactops.PhaseDelivering {
		if err := c.prepareOwnedClaudeCut(ctx, snap); err != nil {
			if errors.Is(err, errDarajaBindingMismatch) || !c.now().Before(run.deadline) {
				c.failClaudeCompaction(op, run, "current owned Claude launch cannot be verified")
			} else {
				c.retryCompaction(id, op.ID, run)
			}
			return
		}
		if !c.claudeExecutorLive(bindingOf(snap).executor) {
			if c.now().Before(run.deadline) {
				c.retryCompaction(id, op.ID, run)
			} else {
				c.failClaudeCompaction(op, run, "pinned executor is unavailable")
			}
			return
		}
		if err := c.prepareClaudeCutPins(ctx, op, cr); err != nil {
			c.failClaudeCompaction(op, run, "cannot prepare verified Claude replacement pins")
			return
		}
	}

	if op.Phase == compactops.PhaseAdmitted {
		cid, err := c.lookupChildConversation(ctx, snap)
		if err != nil || cid == "" || c.ensureCompactionTag(ctx, op, cid) != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
		next, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseDraining, compactops.Fields{})
		if err != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
		op = next
	}
	if op.Phase == compactops.PhaseDraining {
		if err := c.drainClaudeCompaction(ctx, op, snap, cr, claudeCompactionDrain, true); err != nil {
			c.failClaudePreStop(op, run, err, "Claude capture did not drain; retry compact after requests settle")
			return
		}
		next, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseRelaunching, compactops.Fields{})
		if err != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
		op = next
	}
	if op.Phase == compactops.PhaseRelaunching {
		if snap.Labels[claudeCutOpLabel] == op.ID {
			// A prior invocation may have lost the phase update after installing the
			// replacement. Only its actual still-tracked wrapper is usable here.
			if ch == nil {
				if err := c.recoverStoppedClaudeCandidate(ctx, op, run, snap); err != nil {
					c.failClaudeCompaction(op, run, "Claude replacement launch outcome is unknown; use explicit Resume")
					return
				}
			} else if ch != cr.replacement {
				c.failClaudeCompaction(op, run, "tracked Claude launch changed during compaction")
				return
			}
		} else {
			if err := c.drainClaudeCompaction(ctx, op, snap, cr, claudeCompactionDrain, true); err != nil {
				c.failClaudePreStop(op, run, err, "cannot establish retiring Claude capture cut")
				return
			}
			c.compactMu.Lock()
			cr.retiring = ch
			c.compactMu.Unlock()
			cr.stopAttempted = true
			cr.preStopCapture = captureFlight{}
			if err := c.stopClaudeExactClaimed(ctx, snap, ch); err != nil {
				c.failClaudeCompaction(op, run, "Claude stop unconfirmed; no replacement started")
				return
			}
			cr.retiredProven = true
			if ctx.Err() != nil || !c.drivingClaudeCompaction(id, run) {
				return
			}

			if err := c.launchClaudeCut(ctx, op, run, bindingOf(snap)); err != nil {
				c.failClaudeCompaction(op, run, "Claude replacement launch failed; use explicit Resume")
				return
			}
		}
		// The only init may already have arrived before the wrapper was
		// installed. Reconcile in this phase as well as in delivery, even
		// when the phase commit is itself failing and retried.
		c.retryClaudeInit(op, run)
		next, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
		if err != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
		op = next
	}
	if op.Phase == compactops.PhaseDelivering || op.Phase == compactops.PhaseDone {
		c.finishOrDeliverClaudeCompaction(ctx, op, run)
	}
}

// abandonClaudeCut is called under the lifecycle claim, off capture/report
// goroutines. A replacement association implies the predecessor was proven
// stopped before its intent. Never use that predecessor proof for the current
// launch. In the UNKNOWN case keep intake sealed for explicit fresh Resume.
func (c *Controller) abandonClaudeCut(ctx context.Context, op compactops.Op, cr *claudeCompactionRun) bool {
	// A proven boundary is irreversible, irrespective of the current phase.
	if op.BoundaryNodeID != "" {
		return false
	}
	if cr == nil || cr.cut == nil {
		return true
	}
	snap, ok := c.st.Get(op.ChildID)
	if !ok || c.checkDarajaBinding(ctx, snap) != nil {
		return false
	}
	if snap.Labels[claudeCutOpLabel] == op.ID {
		ch, _ := c.cm.Get(op.ChildID)
		if ch != nil && ch != cr.replacement {
			return false
		}
		if !cr.retiredProven || c.stopClaudeExactClaimed(ctx, snap, ch) != nil {
			return false
		}
		if err := c.markClaudeCutStop(ctx, snap); err != nil {
			return false
		}
		if c.rollbackCaptureMarkerWith(ctx, cr.cut, 5*time.Second, false, func(ctx context.Context, cid string) error {
			return c.restoreClaudeCutSession(ctx, op, snap, cr.cut.retired, cid)
		}) != nil {
			return false
		}
	} else {
		if bindingOf(snap) != cr.retiringBinding {
			return false
		}
		if cr.retiredProven && c.markClaudeCutStop(ctx, snap) != nil {
			return false
		}
		if c.rollbackCaptureCut(ctx, cr.cut, 5*time.Second) != nil {
			return false
		}
	}
	c.compactMu.Lock()
	cr.cut = nil
	c.compactMu.Unlock()
	return true
}

// The task sweep uses the existing exit-confirmed stamp, not local Exited
// status. This is only called after the exact current launch is terminal.
func (c *Controller) markClaudeCutStop(ctx context.Context, snap childstore.Snapshot) error {
	b := bindingOf(snap)
	n, err := c.pool.Exec(ctx, `UPDATE conversations.child SET labels=labels||jsonb_build_object($6::text,'true'::text)
 WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NULL AND status='exited'
 AND coalesce(owner_user_id::text,'')=$3 AND labels->>'rafiki/executor'=$4
 AND labels->>'rafiki/daraja-notice-launch'=$5`, snap.ChildID, c.daemonID, snap.OwnerUserID, b.executor, b.launch, darajaExitConfirmedLabel)
	if err != nil {
		return err
	}
	if n.RowsAffected() != 1 {
		return errDarajaBindingMismatch
	}
	return c.st.Update(snap.ChildID, func(s *childstore.Session) { s.Labels[darajaExitConfirmedLabel] = "true" })
}

// Caller has exact terminal proof for both launches and sealed/drained capture.
// Session restoration and marker removal share the current child owner/intent
// lock. Leave committed conversation nodes untouched.
func (c *Controller) restoreClaudeCutSession(ctx context.Context, op compactops.Op, snap childstore.Snapshot, retired, cid string) error {
	b := bindingOf(snap)
	if !server.ValidClaudeCaptureSession(retired) || b.launch == "" {
		return errDarajaBindingMismatch
	}
	n, err := c.pool.Exec(ctx, `WITH restored AS (
 UPDATE conversations.child SET session_id=$7, labels=labels - 'rafiki/compaction-op' - 'rafiki/compaction-head'
 WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NULL AND labels->>'rafiki/executor'=$3
 AND labels->>'rafiki/daraja-notice-launch'=$4 AND labels->>'rafiki/compaction-op'=$5 AND session_id=$6
 AND coalesce(owner_user_id::text,'')=$9
 AND EXISTS (SELECT 1 FROM conversations.conversation WHERE id=$8::uuid AND external_ref=$1)
 RETURNING child_id
 ) UPDATE conversations.conversation SET clear_pending=false WHERE id=$8::uuid
 AND external_ref=(SELECT child_id FROM restored)`, op.ChildID, c.daemonID, b.executor, b.launch, op.ID, snap.SessionID, retired, cid, snap.OwnerUserID)
	if err != nil {
		return err
	}
	if n.RowsAffected() != 1 {
		return errDarajaBindingMismatch
	}
	return c.st.Update(op.ChildID, func(s *childstore.Session) {
		s.SessionID = retired
		delete(s.Labels, claudeCutOpLabel)
		delete(s.Labels, claudeCutHeadLabel)
	})
}

// Called after the claimed Kill attempted to stop the exact current launch.
// A read error is not absence of a witness: leave the hold for reconciliation.
func (c *Controller) finishKilledClaudeCut(ctx context.Context, id string, stopErr error, requireProof bool) error {
	c.compactMu.Lock()
	run, opID := c.compactRuns[id], c.compactHold[id]
	c.compactMu.Unlock()
	if run == nil {
		return nil
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	op, err := c.compactions.Get(cleanup, opID)
	if err != nil || op.ChildKind != protocol.KindClaude {
		return err
	}
	cr := run.claude
	snap, ok := c.st.Get(id)
	if ok && op.Phase == compactops.PhaseDone && op.BoundaryNodeID != "" && snap.Labels[claudeCutOpLabel] == "" {
		// Consumption already cleared the association. Kill still owes the
		// current runner's stop, but there is no cut left to roll back.
		return nil
	}
	if ok && snap.Labels[claudeCutOpLabel] == op.ID &&
		(op.Phase == compactops.PhaseRelaunching || op.Phase == compactops.PhaseDelivering || op.Phase == compactops.PhaseDone) {
		if cr != nil && cr.cut != nil {
			c.sealPendingCaptureCut(cr.cut)
			c.captureFlights.mu.Lock()
			drained := c.captureFlights.flight(id).drained
			c.captureFlights.mu.Unlock()
			if drained != nil {
				select {
				case <-drained:
				case <-cleanup.Done():
					return cleanup.Err()
				}
			}
		}
		spec, err := c.claudeCutWitnessSpec(cleanup, op, snap)
		if err != nil {
			return err
		}
		w, found, err := c.readClaudeCutWitness(cleanup, op, spec)
		if err != nil {
			return err
		}
		if found || op.Phase == compactops.PhaseDone {
			if !found || op.NewSessionID == "" || op.NewSessionID != snap.SessionID {
				return errors.New("cannot verify the witnessed Claude session")
			}
			if op.Phase != compactops.PhaseDone {
				op, err = c.compactions.Advance(cleanup, op.ID, c.daemonID, op.Phase, compactops.PhaseDone, compactops.Fields{BoundaryNodeID: &w.Boundary})
				if err != nil {
					return err
				}
			}
			if requireProof && stopErr != nil {
				c.installClaudeBootFence(childstore.RecordFromSnapshot(snap))
				return nil // keep the witnessed cut done and retry exact stop
			}
			if !requireProof {
				if err := c.stopClaudeExactClaimed(cleanup, snap, nil); err != nil {
					c.installClaudeBootFence(childstore.RecordFromSnapshot(snap))
					if !c.now().Before(run.deadline) {
						// Exhausted proof window: retain the committed boundary and
						// sealed association for the explicit fresh-Resume path.
						write, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
						defer stop()
						reason := "Claude cut witnessed but replacement stop unconfirmed; use fresh Resume"
						if _, writeErr := c.compactions.Advance(write, op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{Error: &reason}); writeErr != nil {
							return errors.Join(err, writeErr)
						}
						c.releaseCompaction(id)
					}
					return err
				}
			}
			if cr != nil && cr.cut != nil {
				if !c.finishDurableCaptureCut(cr.cut, w) {
					return errors.New("cannot settle the witnessed Claude capture cut")
				}
			} else if snap.Labels[claudeCutStrictCaptureLabel] != "true" || !c.restoreClaudeBootCapture(cleanup, childstore.RecordFromSnapshot(snap)) {
				c.unsealClaudeBootFence(id)
			}
			return c.consumeClaudeHandover(cleanup, op, snap, true)
		}
	}
	if op.BoundaryNodeID != "" {
		// A witnessed cut that could not be verified in the branch above
		// is not a pre-witness cancellation. Keep its association and fence.
		return errors.New("cannot reconcile witnessed Claude Kill")
	}
	if requireProof && stopErr != nil {
		return nil // no rollback, inbox rejection or cancellation without proof
	}
	if cr != nil && (stopErr != nil || !c.abandonClaudeCut(cleanup, op, cr)) {
		c.sealPendingCaptureCut(cr.cut)
	}
	if c.inboxStore != nil {
		_, _ = c.inboxStore.Reject(cleanup, []string{opID}, "compaction cancelled by Kill")
	}
	return nil
}

func (c *Controller) failClaudeCompaction(op compactops.Op, run *compactionRun, reason string) {
	if !c.drivingClaudeCompaction(op.ChildID, run) {
		return
	}
	if op.Phase == compactops.PhaseAdmitted || op.Phase == compactops.PhaseDraining ||
		(op.Phase == compactops.PhaseRelaunching && run.claude != nil &&
			run.claude.invocation != ([32]byte{}) && !run.claude.stopAttempted) {
		c.cancelClaudePreStop(op, run, reason)
		return
	}
	// Stop or seal capture before making failure visible. Do not allow a
	// later ordinary Resume to inherit a replacement's unconfirmed UUID.
	ctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
	defer cancel()
	if !c.abandonClaudeCut(ctx, op, run.claude) {
		c.sealPendingCaptureCut(run.claude.cut)
	}
	c.publishClaudeCompactionFailure(op, run, reason)
}

func (c *Controller) publishClaudeCompactionFailure(op compactops.Op, run *compactionRun, reason string) {
	if !c.drivingClaudeCompaction(op.ChildID, run) {
		return
	}
	writeCtx, stop := context.WithTimeout(c.baseCtx, 5*time.Second)
	defer stop()
	if _, err := c.compactions.Advance(writeCtx, op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{Error: &reason}); err != nil {
		c.retryCompaction(op.ChildID, op.ID, run)
		return
	}
	if c.inboxStore != nil {
		_, _ = c.inboxStore.Reject(writeCtx, []string{op.ID}, reason)
	}
	c.releaseCompaction(op.ChildID)
}

func (c *Controller) finishOrDeliverClaudeCompaction(ctx context.Context, op compactops.Op, run *compactionRun) {
	id, cr := op.ChildID, run.claude
	snap, ok := c.st.Get(id)
	if !ok || snap.Labels[claudeCutOpLabel] != op.ID {
		if op.Phase == compactops.PhaseDone {
			c.releaseCompaction(id)
		} else {
			c.failClaudeCompaction(op, run, "Claude compaction launch association changed")
		}
		return
	}
	spec := cr.spec
	if spec.Conversation == "" {
		var err error
		spec, err = c.claudeCutWitnessSpec(ctx, op, snap)
		if err != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
	}
	// Retry a lost/early adoption even if Claude already emitted its only init.
	adopted := c.retryClaudeInit(op, run)
	if adopted != "" {
		op.NewSessionID = adopted
		if latest, ok := c.st.Get(id); ok {
			snap = latest
		}
	}
	witness, found, err := c.readClaudeCutWitness(ctx, op, spec)
	if err != nil {
		c.retryCompaction(id, op.ID, run)
		return
	}
	if found && op.NewSessionID != "" {
		if liveWitness, ok := c.captureWitnessForClaudeRun(cr); ok && !sameClaudeHandoverWitness(liveWitness, witness) {
			c.retryCompaction(id, op.ID, run)
			return
		}
		if !c.drivingClaudeCompaction(id, run) {
			return
		}
		if op.Phase != compactops.PhaseDone {
			next, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseDone, compactops.Fields{BoundaryNodeID: &witness.Boundary})
			if err != nil {
				c.retryCompaction(id, op.ID, run)
				return
			}
			op = next
		}
		if op.NewSessionID != snap.SessionID {
			c.retryCompaction(id, op.ID, run)
			return
		}
		state, err := c.claudeHandoverState(ctx, op)
		if err != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
		var resumeErr error
		ch, live := c.cm.Get(id)
		if !live || state == "dropped" {
			if !c.claudeExecutorLive(bindingOf(snap).executor) && c.now().Before(run.deadline) {
				c.retryCompaction(id, op.ID, run)
				return
			}
			if err := c.stopClaudeExactClaimed(ctx, snap, ch); err != nil {
				if !c.drivingClaudeCompaction(id, run) {
					return
				}
				// The boundary is durable, but an unwrapped S may survive.
				// Keep the operation attached and the row unconsumed until
				// failure is durable; boot must not see an ordinary done op.
				c.installClaudeBootFence(childstore.RecordFromSnapshot(snap))
				c.sealPendingCaptureCut(cr.cut)
				c.publishClaudeCompactionFailure(op, run, "Claude cut witnessed but replacement stop unconfirmed; use fresh Resume")
				c.publishRelaunchWarnings(id, []string{"Claude cut committed but relaunch failed; use Resume: " + err.Error()})
				return
			}
			if !c.drivingClaudeCompaction(id, run) || ctx.Err() != nil {
				return
			}
			if cr.cut != nil {
				if !c.finishDurableCaptureCut(cr.cut, witness) {
					c.retryCompaction(id, op.ID, run)
					return
				}
			} else if snap.Labels[claudeCutStrictCaptureLabel] == "true" {
				if !c.restoreClaudeBootCapture(ctx, childstore.RecordFromSnapshot(snap)) {
					c.installClaudeBootFence(childstore.RecordFromSnapshot(snap))
					c.retryCompaction(id, op.ID, run)
					return
				}
			} else {
				c.unsealClaudeBootFence(id)
			}
			// Consume the witnessed event before the ordinary launch clears
			// its association, not after a successful launch.
			if err := c.consumeClaudeHandover(ctx, op, snap, true); err != nil {
				c.retryCompaction(id, op.ID, run)
				return
			}
			resumed := context.WithValue(ctx, exactClaudePredecessorKey{}, bindingOf(snap))
			_, resumeErr = c.resumeClaimed(resumed, id, "", false)
		} else {
			if cr.cut != nil && !c.finishDurableCaptureCut(cr.cut, witness) {
				c.retryCompaction(id, op.ID, run)
				return
			}
			if err := c.consumeClaudeHandover(ctx, op, snap, false); err != nil {
				c.retryCompaction(id, op.ID, run)
				return
			}
		}
		if resumeErr != nil && c.drivingClaudeCompaction(id, run) {
			c.publishRelaunchWarnings(id, []string{"Claude cut committed but relaunch failed; use Resume: " + resumeErr.Error()})
		}

		if !c.drivingClaudeCompaction(id, run) {
			return
		}
		orphans := c.releaseCompaction(id)
		c.releaseInboxOnExit(id)
		c.replayInbox(ctx, id)
		c.releaseVolatileSettles(id)
		c.deliverOrphans(id, orphans)
		return
	}
	if found || op.Phase == compactops.PhaseDone {
		// A durable request already consumed this hand-over. No second write,
		// even if the metadata commit is delayed or could not be recovered.
		c.retryCompaction(id, op.ID, run)
		return
	}
	ch, _ := c.cm.Get(id)
	if ch == nil {
		if !c.claudeExecutorLive(bindingOf(snap).executor) && c.now().Before(run.deadline) {
			c.retryCompaction(id, op.ID, run)
			return
		}
		if err := c.recoverStoppedClaudeCandidate(ctx, op, run, snap); err != nil {
			c.failClaudeCompaction(op, run, "Claude replacement unavailable and hand-over not witnessed")
			return
		}
		c.scheduleCompaction(id, op.ID, 0)
		return
	}
	if ch != cr.replacement {
		c.failClaudeCompaction(op, run, "unexpected Claude replacement")
		return
	}
	if _, halted := c.budgetHalted(id); halted {
		if renewed := c.now().Add(compactionWindow); renewed.After(run.deadline) {
			run.deadline = renewed
		}
		c.scheduleCompaction(id, op.ID, 5*time.Second)
		return
	}
	if !c.now().Before(run.deadline) {
		c.failClaudeCompaction(op, run, "Claude hand-over was not durably witnessed")
		return
	}
	if err := c.ensureClaudeHandoverRow(ctx, op, spec.Text); err != nil {
		c.retryCompaction(id, op.ID, run)
		return
	}
	c.compactMu.Lock()
	run.handoverRow = op.ID
	c.compactMu.Unlock()
	if cr.handoverAttempt != ch && ch.Status() == protocol.StatusIdle {
		// Quiet Claude needs stdin to emit init. But if it has already
		// announced its UUID, wait for the exact adoption before writing the
		// first hand-over (a refused request can leave it in Claude's history).
		if adopted != "" || !server.ValidClaudeCaptureSession(ch.ClaudeInitSession()) {
			_ = c.writeClaudeHandover(ctx, op, run, ch, spec.Text)
		}
	}
	c.scheduleCompaction(id, op.ID, time.Second)
}

func (c *Controller) claudeHandoverState(ctx context.Context, op compactops.Op) (string, error) {
	var state string
	err := c.pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE child_id=$1 AND id=$2 AND source=$3`, op.ChildID, op.ID, claudeHandoverSource).Scan(&state)
	return state, err
}

// Only callers with an exact stop may reconcile a previously dropped row.
// Lock the child first, but clear the labels only if the same statement
// consumed the exact reserved row. A zero-row update must not unseal boot.
func (c *Controller) consumeClaudeHandover(ctx context.Context, op compactops.Op, snap childstore.Snapshot, stoppedExactly bool) error {
	b := bindingOf(snap)
	tag, err := c.pool.Exec(ctx, `WITH current_child AS MATERIALIZED (
 SELECT child_id FROM conversations.child
 WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NULL AND labels->>'rafiki/executor'=$3
 AND labels->>'rafiki/daraja-notice-launch'=$4 AND coalesce(labels->>'rafiki/compaction-op',$5)=$5
 AND session_id=$6 AND coalesce(owner_user_id::text,'')=$7 FOR UPDATE
 ), consumed AS (
 UPDATE conversations.agent_inbox SET state='consumed',drop_reason=NULL,updated_at=now()
 WHERE child_id=(SELECT child_id FROM current_child) AND id=$5 AND source='handover'
 AND (state IN ('pending','sent','consumed') OR ($8 AND state='dropped'))
 RETURNING child_id
 ) UPDATE conversations.child SET labels=labels - 'rafiki/compaction-op' - 'rafiki/compaction-head'
 WHERE child_id=(SELECT child_id FROM consumed)`,
		op.ChildID, c.daemonID, b.executor, b.launch, op.ID, snap.SessionID, snap.OwnerUserID, stoppedExactly)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errDarajaBindingMismatch
	}
	return c.st.Update(op.ChildID, func(s *childstore.Session) {
		delete(s.Labels, claudeCutOpLabel)
		delete(s.Labels, claudeCutHeadLabel)
	})
}

// The durable attachment may predate or follow the redaction decision. Match
// only these exact envelopes; today's secret set is not historical evidence.
func (c *Controller) claudeCutWitnessSpec(ctx context.Context, op compactops.Op, snap childstore.Snapshot) (captureHandoverSpec, error) {
	cid, err := c.lookupChildConversation(ctx, snap)
	if err != nil || cid == "" {
		return captureHandoverSpec{}, errors.New("cannot locate the Claude compaction conversation")
	}
	return captureHandoverSpec{Conversation: cid, PreviousHead: snap.Labels[claudeCutHeadLabel], Text: compactionEnvelope(op, op.Handover)}, nil
}

func (c *Controller) readClaudeCutWitness(ctx context.Context, op compactops.Op, spec captureHandoverSpec) (captureHandoverWitness, bool, error) {
	return c.readClaudeHandoverWitness(ctx, spec, op.BoundaryNodeID, compactionEnvelope(op, withheldHandoverText(op)), compactionEnvelope(op, op.Handover))
}

func (c *Controller) retryClaudeInit(op compactops.Op, run *compactionRun) string {
	ch := run.claude.replacement
	if ch == nil {
		return ""
	}
	launch, _ := ch.ManagedLaunch()
	session := ch.ClaudeInitSession()
	if op.NewSessionID != "" && op.NewSessionID != session {
		return ""
	}
	if c.adoptClaudeCompactionInit(claudeCutLaunch{op, run}, launch, session) {
		return session
	}
	return ""
}

func (c *Controller) captureWitnessForClaudeRun(run *claudeCompactionRun) (captureHandoverWitness, bool) {
	if run.cut == nil {
		return captureHandoverWitness{}, false
	}
	return c.captureWitness(run.cut)
}

func (c *Controller) managedClaudeCutActive(id string) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	run := c.compactRuns[id]
	return run != nil && run.claude != nil
}

// This runs on the replacement's stdout callback, never from a capture
// report. It cannot take the lifecycle claim while a pipe is being drained.
func (c *Controller) adoptClaudeCompactionInit(launch claudeCutLaunch, launchID, session string) bool {
	op, run := launch.op, launch.run
	if !server.ValidClaudeCaptureSession(session) || launchID == "" {
		return false
	}
	c.compactMu.Lock()
	cr := run.claude
	c.compactMu.Unlock()
	if cr == nil || !cr.adoption.TryLock() {
		return false // the other path owns the same adoption (including retry)
	}
	defer cr.adoption.Unlock()
	for range 2 {
		bound, err := c.tryAdoptClaudeCompactionInit(launch, launchID, session)
		if err == nil {
			return bound
		}
	}
	c.kickCompaction(op.ChildID)
	return false
}

func (c *Controller) tryAdoptClaudeCompactionInit(launch claudeCutLaunch, launchID, session string) (bool, error) {
	op, run := launch.op, launch.run
	validRun := func() bool { // under compactMu
		return c.compactRuns[op.ChildID] == run && !run.killRequested && !run.leaseLost && run.claude != nil
	}
	c.compactMu.Lock()
	if !validRun() {
		c.compactMu.Unlock()
		return false, nil
	}
	ch, cut := run.claude.replacement, run.claude.cut
	current, _ := c.cm.Get(op.ChildID)
	if ch == nil || current != ch || cut == nil || session == cut.retired {
		c.compactMu.Unlock()
		return false, nil
	}
	actual, _ := ch.ManagedLaunch()
	if actual != launchID {
		c.compactMu.Unlock()
		return false, nil
	}
	c.captureFlights.mu.Lock()
	flight := c.captureFlights.flight(op.ChildID)
	c.captureFlights.mu.Unlock()
	if flight.cut == cut && flight.replacement == session && flight.closing == nil {
		c.compactMu.Unlock()
		return true, nil // already committed and published locally
	}
	c.compactMu.Unlock()
	ctx, cancel := context.WithTimeout(c.baseCtx, claudeAdoptionAttempt)
	defer cancel()
	// Lock the child first, in the same order as the phase CAS.
	tag, err := c.pool.Exec(ctx, `WITH current_child AS MATERIALIZED (
 SELECT child_id FROM conversations.child WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NULL
 AND labels->>($3::text)=$4 AND labels->>($5::text)=$6
 AND NOT (labels ? 'rafiki/compaction-kill-op') FOR UPDATE
 ), adopted AS (
 UPDATE conversations.child_compaction SET new_session_id=$7,updated_at=now()
 WHERE child_id=(SELECT child_id FROM current_child) AND id=$6 AND phase IN ('relaunching','delivering')
 AND new_session_id IN ('',$7) RETURNING child_id
 ) UPDATE conversations.child SET session_id=$7 WHERE child_id=(SELECT child_id FROM adopted)`,
		op.ChildID, c.daemonID, childstore.DarajaLaunchLabel, launchID, claudeCutOpLabel, op.ID, session)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() != 1 {
		return false, nil
	}
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	current, _ = c.cm.Get(op.ChildID)
	if !validRun() || current != ch || run.claude.replacement != ch || run.claude.cut != cut {
		return false, nil
	}
	_ = c.st.Update(op.ChildID, func(s *childstore.Session) { s.SessionID = session })
	if c.bindCaptureReplacement(cut, session) {
		c.scheduleCompaction(op.ChildID, op.ID, 0)
		return true, nil
	}
	return false, nil
}
