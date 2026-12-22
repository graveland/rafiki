// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func closeLifecycleBusy(childID string) error {
	return &connectapi.ControllerError{
		Code: protocol.ErrNotExited, Message: "child lifecycle operation already in progress: " + childID,
	}
}

// tryClaimClose refuses to claim while an exit handler still needs to do
// stopped-row work. Keep the manager read-locked across the check and the
// nonblocking claim so Add/Remove cannot cross that admission decision. The
// loss marker is set before the runner exits and survives Remove until the
// handler has registered the pending resume or attempted to take its claim.
// The claim mutex is a leaf; nothing waits on a lifecycle claim while locked.
func (c *Controller) tryClaimClose(childID string) (finalizing, claimed bool) {
	c.cm.mu.RLock()
	defer c.cm.mu.RUnlock()
	if _, tracked := c.cm.children[childID]; tracked {
		return true, false
	}
	if _, recovering := c.darajaLost.Load(childID); recovering {
		return true, false
	}
	return false, c.spawnClaims.tryClaimStopped(childID)
}

// Pause only an exited, owned Claude recovery. No Kill marker: this is a
// request to unwind an attempt, not to stop a process or reconcile a cut.
func (c *Controller) pauseClaudeRecoveryForClose(id string) func() {
	if !claudeCompactionAvailable {
		return nil
	}
	snap, ok := c.st.Get(id)
	if !ok || snap.Kind != protocol.KindClaude || snap.Status != protocol.StatusExited || !c.ownsChildRow(snap) {
		return nil
	}
	c.compactMu.Lock()
	run := c.compactRuns[id]
	if run == nil || run.closeWaiting {
		c.compactMu.Unlock()
		return nil
	}
	if _, live := c.cm.Get(id); live {
		c.compactMu.Unlock()
		return nil
	}
	run.closeWaiting = true
	if run.attemptCancel != nil {
		run.attemptCancel()
	}
	if run.claude != nil && run.claude.cancel != nil {
		run.claude.cancel()
	}
	c.compactMu.Unlock()
	return func() {
		c.compactMu.Lock()
		stillHeld := c.compactRuns[id] == run
		run.closeWaiting = false
		op := c.compactHold[id]
		c.compactMu.Unlock()
		if stillHeld {
			c.scheduleCompaction(id, op, 0)
		}
	}
}

func (c *Controller) waitClaimRecoveryClose(id string) (finalizing, claimed bool) {
	ctx, cancel := context.WithTimeout(c.baseCtx, 75*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if finalizing, claimed = c.tryClaimClose(id); finalizing || claimed {
			return finalizing, claimed
		}
		select {
		case <-ctx.Done():
			return false, false
		case <-tick.C:
		}
	}
}

// checkRelaunchOpen runs under the same claim as Close. A Delete may commit
// but lose its acknowledgement, leaving an exited snapshot for Close to retry.
// The durable tombstone must then refuse a replacement before it can launch.
func (c *Controller) checkRelaunchOpen(ctx context.Context, childID string) error {
	if c.children == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	closed, err := c.children.IsClosed(ctx, childID)
	if err != nil {
		return fmt.Errorf("check child tombstone %s: %w", childID, err)
	}
	if closed {
		return &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: "child has been closed: " + childID}
	}
	return nil
}

// tombstoneChild commits the already-persisted snapshot's close and event
// pruning before the caller publishes closure or forgets the snapshot. Any
// error, including cancellation, leaves the in-memory child available.
func (c *Controller) tombstoneChild(childID string) error {
	if c.children == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	if db, ok := c.children.(*childstoredb.Store); ok {
		err = db.DeleteOwned(ctx, childID, c.daemonID)
	} else {
		err = c.children.Delete(ctx, childID)
	}
	if err != nil {
		slog.Warn("close: child not tombstoned", "childId", childID, "errorType", fmt.Sprintf("%T", err))
		return fmt.Errorf("close %s: %w", childID, err)
	}
	c.releaseCompaction(childID)
	return nil
}

// Direct Close holds the lifecycle claim. Retire the op and its inbox row
// with the tombstone, not with a Kill or a stop-proof wait. The tombstone and
// phase fence callbacks already in SQL; release retires queued drivers and
// callbacks that have yet to enter. Leave capture sealed and the remote launch
// to the executor's stop/sweep path.
func (c *Controller) closeClaudeRecovery(id, opID string) error {
	db, ok := c.children.(interface {
		CloseClaudeRecovery(context.Context, string, string, string) (bool, error)
	})
	if !ok {
		return errors.New("close: Claude compaction recovery store unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unconfirmed, err := db.CloseClaudeRecovery(ctx, id, c.daemonID, opID)
	if err != nil {
		return fmt.Errorf("close %s: %w", id, err)
	}
	c.retireCompaction(id, true)
	if unconfirmed {
		const warning = "remote Claude stop unconfirmed; check the pinned executor"
		slog.Warn(warning, "childId", id)
		c.publishEvent(id, &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(),
			Payload: &rafikiv1.Event_Error{Error: &rafikiv1.ErrorEvent{Code: protocol.ErrExitedStopUnconfirmed, Message: warning}}})
	}
	return nil
}

// maxClosedAncestors bounds the chain a child_closed event carries. The tree is
// shallow by construction (spawn depth is capped), and the bound exists only so
// a malformed parent label cannot spin the walk that builds it.
const maxClosedAncestors = 64

// publishChildClosed announces a child that is about to leave the store.
//
// It runs after the owned row is tombstoned but before removing the in-memory
// snapshot, and at every close site (Close, the
// cascade's native children, CloseAllExited): the chain and labels it carries
// are read from the snapshot, and after the delete there is nothing left to
// read.
//
// Why the event carries its own lineage: every subscriber that is still drawing
// the row — a cockpit attached to an ANCESTOR in particular — resolves "is this
// child in my scope?" against the childstore, which is exactly what a close
// empties. pkg/eventlog's eventLineage is the other half of that contract.
//
// Durable, deliberately: it reaches live rail subscribers and is retained
// for explicit replay. The preceding prune retains the former head so this
// append continues the ordinal sequence without reusing a cursor.
func (c *Controller) publishChildClosed(childID string) {
	c.forgetConversationKeyStamp(childID)
	snap, ok := c.st.Get(childID)
	if !ok {
		return
	}
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_ChildClosed{ChildClosed: &rafikiv1.ChildClosed{
			Ancestors: c.ancestorChain(childID),
			Labels:    copyLabels(snap.Labels),
		}},
	})
}

// ancestorChain lists childID's ancestors, parent first and root last. A
// top-level child has none.
func (c *Controller) ancestorChain(childID string) []string {
	var out []string
	cur := childID
	for i := 0; i < maxClosedAncestors; i++ {
		parent, ok := c.st.ParentOf(cur)
		if !ok || parent == "" {
			break
		}
		out = append(out, parent)
		cur = parent
	}
	return out
}
