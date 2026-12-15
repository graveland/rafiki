// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"

	"go.graveland.dev/rafiki/pkg/compactops"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/server"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	errCompactTask    = errors.New("compact acts on the main conversation; a Task subagent cannot call it")
	errCompactWitness = errors.New("compact: no unused matching tool request in the current Claude session")
)

type compactCallKey struct {
	session string
	args    [32]byte
}

// Before each permit's Done, retain exact tool requests from the committed
// response. Do not drop entries on overflow: that could hide a competing match.
// A restart loses only authority, never grants it.
func (f *captureFlights) recordCompactCalls(r server.CaptureReport) {
	if r.Generation == 0 || r.ClaudeSession == "" || len(r.CompactCalls) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(r.Session)
	if s.generation != r.Generation || s.compactOverflow {
		return
	}
	if s.compactCalls == nil {
		s.compactCalls = make(map[compactCallKey]bool)
	}
	for _, args := range r.CompactCalls {
		k := compactCallKey{session: r.ClaudeSession, args: args}
		if hasTask, exists := s.compactCalls[k]; exists {
			s.compactCalls[k] = hasTask || r.CompactSubagent
		} else if len(s.compactCalls) >= 64 {
			s.compactOverflow = true
			break
		} else {
			s.compactCalls[k] = r.CompactSubagent
		}
	}
	f.save(r.Session, s)
}

func (f *captureFlights) consumeCompactCall(cut *captureCut, args [32]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	k := compactCallKey{session: cut.retired, args: args}
	hasTask, ok := s.compactCalls[k]
	if args == ([32]byte{}) || s.closing != cut || s.count != 0 || s.compactOverflow || !ok {
		return errCompactWitness
	}
	if hasTask {
		return errCompactTask
	}
	// A key represents all pending matching requests, not just the latest.
	delete(s.compactCalls, k)
	return nil
}

func (c *Controller) failClaudePreStop(op compactops.Op, run *compactionRun, err error, drainFailure string) {
	if errors.Is(err, errCompactTask) || errors.Is(err, errCompactWitness) {
		drainFailure = err.Error()
	}
	c.failClaudeCompaction(op, run, drainFailure)
}

// Called under the lifecycle claim, only when no stop has been attempted.
// Once we choose cancellation, a lost database reply must not send the
// driver back through the stop path.
func (c *Controller) cancelClaudePreStop(op compactops.Op, run *compactionRun, reason string) {
	if !c.drivingClaudeCompaction(op.ChildID, run) {
		return
	}
	cr := run.claude
	cr.preStopReason = reason
	id := op.ChildID
	ctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
	defer cancel()
	if op.Phase != compactops.PhaseCancelled {
		if _, err := c.compactions.Advance(ctx, op.ID, c.daemonID, op.Phase, compactops.PhaseCancelled, compactops.Fields{Error: &reason}); err != nil {
			c.retryCompaction(id, op.ID, run)
			return
		}
	}
	if cr.cut != nil {
		c.captureFlights.restoreUnlaunchedCut(cr.cut, cr.preStopCapture)
	}
	if c.inboxStore != nil {
		_, _ = c.inboxStore.Reject(ctx, []string{op.ID}, reason)
	}
	c.compactMu.Lock()
	boot := run.bootPreStop
	c.compactMu.Unlock()
	orphans := c.releaseCompaction(id)
	code := "compaction_cancelled"
	if reason == errCompactTask.Error() || reason == errCompactWitness.Error() {
		code = "invalid_argument"
	}
	c.publishEvent(id, &pb.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &pb.Event_Error{Error: &pb.ErrorEvent{
		Code: code, Message: reason,
	}}})
	if boot != nil && !cr.stopAttempted && cr.retiring == nil && !c.stopping.Load() {
		// The driver checked durable ownership under this claim. The boot
		// placeholder is not a stopped launch: apply the ordinary policy to
		// the original row, not its synthetic Exited snapshot.
		if boot.Labels[claudeCutStrictCaptureLabel] == "true" {
			c.restoreClaudeBootCapture(ctx, *boot)
		}
		c.recoverOrdinaryChild(ctx, *boot, ownedByMe, func(rec childstore.ChildRecord) {
			c.markRecoveryStoppedClaimed(rec)
			c.endNativeChildrenOfFailedResume(id)
		})
	}
	c.drainInbox(c.inbox, id)
	c.kickPeerInbox(id)
	c.releaseVolatileSettles(id)
	c.deliverOrphans(id, orphans)
}

// The generation was armed, but the old launch was never stopped, and no
// replacement metadata or durable clear marker was installed. Restore the
// preceding policy, never its generation number.
func (f *captureFlights) restoreUnlaunchedCut(cut *captureCut, prior captureFlight) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut || s.closing != cut || s.metadata == nil || s.count != 0 {
		return
	}
	close(s.metadata)
	prior.generation = s.generation + 1
	f.save(cut.child, prior)
}
