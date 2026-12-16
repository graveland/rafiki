// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"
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

type compactCallWitness struct {
	order   uint64
	hasTask bool
}

const compactCallLimit = 64

// Before each permit's Done, retain exact tool requests from the committed
// response. The oldest argument key yields to a new one when the map is full.
// A restart loses only authority, never grants it.
func (f *captureFlights) recordCompactCalls(r server.CaptureReport) {
	if r.Generation == 0 || r.ClaudeSession == "" || len(r.CompactCalls) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(r.Session)
	if s.generation != r.Generation {
		return
	}
	if s.compactCalls == nil {
		s.compactCalls = make(map[compactCallKey]compactCallWitness)
	}
	for _, args := range r.CompactCalls {
		k := compactCallKey{session: r.ClaudeSession, args: args}
		if witness, exists := s.compactCalls[k]; exists {
			witness.hasTask = witness.hasTask || r.CompactSubagent
			s.compactCalls[k] = witness
			continue
		}
		if len(s.compactCalls) == compactCallLimit {
			var oldest compactCallKey
			first := s.compactCallSeq
			for key, witness := range s.compactCalls {
				if witness.order <= first {
					oldest, first = key, witness.order
				}
			}
			delete(s.compactCalls, oldest)
			if !s.compactEvicted {
				s.compactEvicted = true
				slog.Debug("evicted oldest Claude compaction invocation witness", "childId", r.Session)
			}
		}
		s.compactCallSeq++
		s.compactCalls[k] = compactCallWitness{order: s.compactCallSeq, hasTask: r.CompactSubagent}
	}
	f.save(r.Session, s)
}

func (f *captureFlights) consumeCompactCall(cut *captureCut, args [32]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	k := compactCallKey{session: cut.retired, args: args}
	witness, ok := s.compactCalls[k]
	if args == ([32]byte{}) || s.closing != cut || s.count != 0 || !ok {
		return errCompactWitness
	}
	// A key represents all pending matching requests. Even a refusal
	// answers the call, so later calls need a newly captured witness.
	delete(s.compactCalls, k)
	if witness.hasTask {
		return errCompactTask
	}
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
		// The driver checked durable ownership under this claim. Use the
		// current snapshot, but don't let the synthetic Exited status decide
		// whether ordinary recovery can resume the old launch.
		rec := *boot
		if snap, ok := c.st.Get(id); ok {
			rec = childstore.RecordFromSnapshot(snap)
			rec.Status = boot.Status
			// The snapshot doesn't carry the observed row revision or owner.
			// Keep that original fence for MarkRecoveryExited; a newer row
			// write must still invalidate the observation.
			rec.UpdatedAt, rec.DaemonID = boot.UpdatedAt, boot.DaemonID
		}
		if rec.Labels[claudeCutStrictCaptureLabel] == "true" {
			c.restoreClaudeBootCapture(ctx, rec)
		}
		c.recoverOrdinaryChild(ctx, rec, ownedByMe, func(rec childstore.ChildRecord) {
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
