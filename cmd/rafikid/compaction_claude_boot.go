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
)

// Ordinary owned children have already been classified by the bulk hold
// seed. Don't make their recovery depend on a per-child operation read.
func (c *Controller) claudeBootOperation(ctx context.Context, rec childstore.ChildRecord, own ownership) (compactops.Op, bool, error) {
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
	return op, err == nil && op.ChildID == rec.ChildID && op.ChildKind == protocol.KindClaude, err
}

func (c *Controller) claudeBootDecision(ctx context.Context, rec childstore.ChildRecord, own ownership) (op compactops.Op, drive, seal bool, err error) {
	op, found, err := c.claudeBootOperation(ctx, rec, own)
	if err != nil || !found {
		return op, false, false, err
	}
	switch op.Phase {
	case compactops.PhaseDone:
		if rec.Labels[claudeCutOpLabel] != op.ID || own != ownedByMe || !shouldAutoResume(rec) {
			break
		}
		// A fully settled older cut must not stop a healthy live launch on boot.
		rows, err := c.inboxStore.Pending(ctx, rec.ChildID)
		if err != nil {
			return op, false, false, err
		}
		for _, row := range rows {
			if row.ID == op.ID && row.Source == claudeHandoverSource {
				return op, true, false, nil
			}
		}
	case compactops.PhaseFailed, compactops.PhaseCancelled:
		return op, false, rec.Labels[claudeCutOpLabel] == op.ID, nil
	default:
		return op, op.Phase.Unfinished(), false, nil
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
		return false
	}
	if seal {
		c.installClaudeBootFence(rec)
	}
	sess := childstore.SessionFromRecord(rec)
	sess.Status = protocol.StatusExited
	c.st.Insert(sess)
	if drive {
		c.holdCompaction(rec.ChildID, op.ID)
		c.kickCompaction(rec.ChildID)
	}
	return true
}
