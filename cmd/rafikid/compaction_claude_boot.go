// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

// Ordinary owned children have already been classified by the bulk hold
// seed. Don't make their recovery depend on a per-child operation read.
func (c *Controller) claudeBootOperation(ctx context.Context, rec childstore.ChildRecord, own ownership) (compactops.Op, bool, error) {
	if id := rec.Labels[childstore.ClaudeKillOpLabel]; id != "" {
		op, err := c.compactions.Get(ctx, id)
		if err == nil && (op.ChildID != rec.ChildID || op.ChildKind != protocol.KindClaude) {
			err = compactops.ErrNotFound
		}
		return op, err == nil, err
	}
	if _, held := c.compactionHeld(rec.ChildID); held || own == foreignLapsed {
		op, found, err := c.compactions.Open(ctx, rec.ChildID)
		if err != nil || found {
			return op, found, err
		}
	}
	label := rec.Labels[claudeCutOpLabel]
	if label == "" {
		return compactops.Op{}, false, nil
	}
	op, err := c.compactions.Get(ctx, label)
	if errors.Is(err, compactops.ErrNotFound) {
		return op, false, err
	}
	if err == nil && (op.ChildID != rec.ChildID || op.ChildKind != protocol.KindClaude) {
		return op, false, compactops.ErrNotFound
	}
	return op, err == nil, err
}

func (c *Controller) claudeBootDecision(ctx context.Context, rec childstore.ChildRecord, own ownership) (op compactops.Op, drive, seal bool, err error) {
	op, found, err := c.claudeBootOperation(ctx, rec, own)
	if err != nil || !found {
		return op, false, false, err
	}
	return c.claudeBootPhase(ctx, rec, own, op)
}

func (c *Controller) claudeBootPhase(ctx context.Context, rec childstore.ChildRecord, own ownership, op compactops.Op) (compactops.Op, bool, bool, error) {
	if rec.Labels[childstore.ClaudeKillOpLabel] != "" {
		return op, true, true, nil
	}
	switch op.Phase {
	case compactops.PhaseDone:
		if rec.Labels[claudeCutOpLabel] != op.ID || own != ownedByMe {
			break
		}
		// A fully settled older cut must not stop a healthy live launch on boot.
		// Absence from Pending is not proof of consumption (sent, dropped or
		// missing). Missing rows fail closed, not into generic recovery.
		state, err := c.claudeHandoverState(ctx, op)
		if err != nil {
			return op, false, false, err
		}
		if state != "consumed" {
			return op, shouldAutoResume(rec), true, nil
		}
	case compactops.PhaseFailed, compactops.PhaseCancelled:
		return op, false, rec.Labels[claudeCutOpLabel] == op.ID, nil
	default:
		return op, op.Phase.Unfinished(), rec.Labels[claudeCutOpLabel] == op.ID, nil
	}
	return op, false, false, nil
}

// Install before the child is made visible. Even an unknown/missing recorded
// session cannot consume this cut's pending clear while the fence is sealed.
func (c *Controller) installClaudeBootFence(rec childstore.ChildRecord) {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(rec.ChildID)
	if s.cut == nil && s.closing == nil {
		cut := &captureCut{child: rec.ChildID, retired: rec.SessionID}
		s.generation++
		s.cut, s.closing, s.aborting = cut, cut, true
		f.save(rec.ChildID, s)
	}
}

func (c *Controller) recoverClaudeCompaction(ctx context.Context, rec childstore.ChildRecord, own ownership) bool {
	var op compactops.Op
	var drive, seal bool
	var err error
	// Retry only this child. A missing labeled operation is not an empty
	// successful read: that association cannot authorize a generic launch.
	for attempt := 0; attempt < 3; attempt++ {
		read, cancel := context.WithTimeout(ctx, 2*time.Second)
		op, drive, seal, err = c.claudeBootDecision(read, rec, own)
		cancel()
		if err == nil || errors.Is(err, compactops.ErrNotFound) {
			break
		}
		if ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		slog.Error("Claude compaction recovery not verified; keeping capture sealed", "childId", rec.ChildID, "error", err)
		seal = true
	}
	if !drive && !seal {
		if rec.Labels[claudeCutStrictCaptureLabel] != "true" {
			return false
		}
		// The strict label alone enforces exact admission even if loading
		// the finished /clear machinery cannot find the conversation yet.
		c.restoreClaudeBootCapture(ctx, rec)
		return false
	}
	if seal {
		c.installClaudeBootFence(rec)
	}
	sess := childstore.SessionFromRecord(rec)
	sess.Status = protocol.StatusExited
	c.st.Insert(sess)
	if drive {
		c.compactMu.Lock()
		c.holdCompactionLocked(rec.ChildID, op.ID)
		if own == ownedByMe && !seal && (op.Phase == compactops.PhaseAdmitted || op.Phase == compactops.PhaseDraining) {
			c.compactRuns[rec.ChildID].bootPreStop = &rec
		}
		c.compactMu.Unlock()
		if rec.Labels[childstore.ClaudeKillOpLabel] == op.ID {
			c.armClaudeKill(rec.ChildID)
		}
		c.kickCompaction(rec.ChildID)
	} else if err != nil && !errors.Is(err, compactops.ErrNotFound) && rec.DaemonID == c.daemonID {
		// A successfully seeded hold already identifies this child's unfinished
		// op. The driver re-reads it and checks current durable ownership.
		c.kickCompaction(rec.ChildID)
	}
	return true
}

// Reconstruct the exact admission rule, not an old launch binding. Ordinary
// Resume reuses this recorded UUID; trusted /clear can replace it as usual.
func (c *Controller) restoreClaudeBootCapture(ctx context.Context, rec childstore.ChildRecord) bool {
	if !server.ValidClaudeCaptureSession(rec.SessionID) {
		return false
	}
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cid, err := c.lookupChildConversation(read, childstore.SessionFromRecord(rec).Snapshot())
	if err != nil || cid == "" {
		return false
	}
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(rec.ChildID)
	if s.count != 0 || ((s.cut != nil || s.closing != nil) && !s.bootSealed()) {
		return false
	}
	f.save(rec.ChildID, captureFlight{generation: s.generation + 1, cut: &captureCut{child: rec.ChildID}, replacement: rec.SessionID, finished: true, handover: captureHandoverSpec{Conversation: cid}})
	return true
}

func (c *Controller) sealDegradedClaudeBoot(rec childstore.ChildRecord) {
	if claudeCompactionAvailable && rec.Kind == protocol.KindClaude && (rec.Labels[claudeCutOpLabel] != "" || rec.Labels[childstore.ClaudeKillOpLabel] != "") {
		c.installClaudeBootFence(rec)
	}
}

// A normal armed cut carries its conversation and is never removed here.
func (c *Controller) unsealClaudeBootFence(id string) {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(id)
	if s.bootSealed() && s.count == 0 {
		f.save(id, captureFlight{generation: s.generation + 1})
	}
}

func (s captureFlight) bootSealed() bool {
	return s.cut != nil && s.closing == s.cut && s.aborting && s.handover.Conversation == ""
}
