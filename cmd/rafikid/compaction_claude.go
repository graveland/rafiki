// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/server"
)

type claudeCompactionRun struct {
	cut  *captureCut
	spec captureHandoverSpec
}

// drainClaudeCompaction installs the capture boundary before any terminal
// stop. A timed-out reservation leaves the generation, conversation and
// process untouched. The head to cut is the post-drain head, not the tag's
// admission head: the initiating turn can append after Admit.
func (c *Controller) drainClaudeCompaction(ctx context.Context, op compactops.Op, snap childstore.Snapshot, run *claudeCompactionRun, timeout time.Duration) error {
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
		text = withheldHandover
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
	if state.HeadID == "" || state.ClearPending {
		return errors.New("compact: missing conversation head or another clear is pending")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	spec := captureHandoverSpec{Conversation: cid, PreviousHead: state.HeadID, Text: envelope}
	if !c.bumpCaptureGeneration(cut, spec) {
		return errors.New("compact: capture generation changed during drain")
	}
	armed = true
	run.cut, run.spec = cut, spec
	return nil
}
