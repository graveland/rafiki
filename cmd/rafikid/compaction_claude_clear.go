// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/slashcmd"
)

const fencedClearInitTimeout = 30 * time.Second

type captureClearArm struct {
	mu        sync.Mutex
	cut       *captureCut
	runner    *child.Child
	row, uuid string
	reset     bool
	disarming bool
}

// The inbox lock may be held here. Schedule the close/drain outside it: the
// last capture report may itself need inbox or event locks before it can Done.
func (c *Controller) fencedClearBatch(b inbox.Batch) (*captureClearArm, error) {
	if _, finished := c.finishedCaptureSession(b.ChildID); !finished {
		return nil, nil
	}
	if value, ok := c.clearExpected.Load(b.ChildID); ok {
		if a, ok := value.(*captureClearArm); ok {
			a.mu.Lock()
			defer a.mu.Unlock()
			if len(b.IDs) == 1 && b.IDs[0] == a.row && a.uuid == "" && !a.disarming {
				return a, nil
			}
			return nil, errInboxDeferred
		}
	}
	if b.Mode != inbox.ModePrompt || b.Source != "" || len(b.Frags) != 1 || len(b.IDs) != 1 {
		return nil, nil
	}
	cmd, _, ok := slashcmd.Parse(b.Frags[0])
	if !ok || cmd != slashcmd.Clear {
		return nil, nil
	}
	c.at("capture-clear:"+b.ChildID, c.now(), func() { c.prepareFencedClear(b.ChildID, b.IDs[0]) })
	return nil, errInboxDeferred
}

func (c *Controller) prepareFencedClear(id, row string) {
	if !c.spawnClaims.tryClaimStopped(id) {
		c.at("capture-clear:"+id, c.now().Add(100*time.Millisecond), func() { c.prepareFencedClear(id, row) })
		return
	}
	defer c.spawnClaims.release(id)
	if _, held := c.compactionHeld(id); held {
		return
	}
	if _, armed := c.clearExpected.Load(id); armed {
		return
	}
	ctx, cancel := context.WithTimeout(c.baseCtx, claudeCompactionDrain)
	defer cancel()
	session, ok := c.finishedCaptureSession(id)
	runner, live := c.cm.Get(id)
	if !ok || !live || runner.Status() != protocol.StatusIdle {
		return
	}
	if _, halted := c.budgetHalted(id); halted {
		return
	}
	pending, err := c.inboxStore.Pending(ctx, id)
	if err != nil {
		return
	}
	eligible := false
	for _, in := range pending {
		if in.ID == row {
			eligible = true
			break
		}
	}
	if !eligible {
		return
	}
	cut, err := c.closeCaptureIntake(ctx, id, session, claudeCompactionDrain)
	if err != nil {
		return
	}
	if err = c.captureStore.MarkClearPending(ctx, id); err != nil {
		c.reopenCaptureIntake(cut)
		return
	}
	if !c.armCaptureClear(cut) {
		_ = c.abortCaptureClear(ctx, cut, 5*time.Second)
		return
	}
	arm := &captureClearArm{cut: cut, runner: runner, row: row}
	c.clearExpected.Store(id, arm)
	_ = c.inbox.Deliver(ctx, id, "")
	arm.mu.Lock()
	written := arm.uuid != ""
	arm.mu.Unlock()
	if !written {
		c.abortFencedClearArm(id, arm, false)
	} else {
		c.at("capture-clear-timeout:"+id, c.now().Add(fencedClearInitTimeout), func() {
			c.abortFencedClearArm(id, arm, true)
		})
	}
}

func (c *Controller) noteFencedClaudeClear(id string, gen uint64, md child.SnifferMetadata) bool {
	v, ok := c.clearExpected.Load(id)
	if !ok {
		return false
	}
	arm, ok := v.(*captureClearArm)
	if !ok {
		return false
	}
	c.claudeDeliveries.mu.Lock()
	current := c.claudeDeliveries.gens[id] == gen && c.claudeDeliveries.insts[arm.runner] == gen
	c.claudeDeliveries.mu.Unlock()
	if !current {
		return true
	}
	arm.mu.Lock()
	defer arm.mu.Unlock()
	v, ok = c.clearExpected.Load(id)
	if !ok || v != arm || arm.uuid == "" || arm.disarming {
		return true
	}
	if md.ClaudeResetUUID == arm.uuid && md.ClaudeResetSession == arm.cut.retired {
		arm.reset = true
		return true
	}
	if !arm.reset || !md.ClaudeInit || !server.ValidClaudeCaptureSession(md.SessionID) || md.SessionID == arm.cut.retired {
		return true
	}
	ctx, cancel := context.WithTimeout(c.baseCtx, 3*time.Second)
	defer cancel()
	unlockPublication := c.publishLocks.lock(id)
	defer unlockPublication()
	unlockRow, locked := c.childRowWrites.lock(ctx, id)
	if !locked {
		return true
	}
	defer unlockRow()
	snap, ok := c.st.Get(id)
	if !ok || snap.SessionID != arm.cut.retired {
		return true
	}
	launch, _ := arm.runner.ManagedLaunch()
	if launch == "" || launch != bindingOf(snap).launch {
		return true
	}
	n, err := c.pool.Exec(ctx, `UPDATE conversations.child SET session_id=$1, context_warned=false, updated_at=now()
 WHERE child_id=$2 AND daemon_id=$3 AND closed_at IS NULL AND labels->>'rafiki/daraja-notice-launch'=$4 AND session_id=$5
   AND kind='claude' AND coalesce(owner_user_id::text,'')=$6`, md.SessionID, id, c.daemonID, launch, arm.cut.retired, snap.OwnerUserID)
	if err != nil || n.RowsAffected() != 1 {
		return true
	}
	c.resetContextNotices(id)
	_ = c.st.Update(id, func(s *childstore.Session) { s.SessionID = md.SessionID })
	if c.rebindCaptureAfterClear(arm.cut, md.SessionID) {
		c.clearExpected.CompareAndDelete(id, arm)
		c.at("capture-clear-delivery:"+id, c.now(), func() { c.drainInbox(c.inbox, id); c.kickPeerInbox(id) })
	}
	return true
}

// A timeout or stale exit may disarm only the exact arm it observed.
func (c *Controller) abortFencedClearArm(id string, arm *captureClearArm, timedOut bool) {
	arm.mu.Lock()
	v, current := c.clearExpected.Load(id)
	if !current || v != arm || arm.disarming {
		arm.mu.Unlock()
		return
	}
	arm.disarming = true
	arm.mu.Unlock()
	// No arm or inbox lock may be held while waiting on capture.
	ctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
	err := c.abortCaptureClear(ctx, arm.cut, 5*time.Second)
	cancel()
	if err != nil {
		arm.mu.Lock()
		arm.disarming = false
		arm.mu.Unlock()
		c.at("capture-clear-timeout:"+id, c.now().Add(time.Second), func() { c.abortFencedClearArm(id, arm, timedOut) })
		return
	}
	c.clearExpected.CompareAndDelete(id, arm)
	if timedOut {
		c.publishRelaunchWarnings(id, []string{"Claude /clear did not confirm a new session"})
	}
	c.at("capture-clear-delivery:"+id, c.now(), func() { c.drainInbox(c.inbox, id); c.kickPeerInbox(id) })
}

func (c *Controller) disarmFencedClear(id string, runner *child.Child) {
	v, ok := c.clearExpected.Load(id)
	if !ok {
		return
	}
	if arm, ok := v.(*captureClearArm); ok {
		if runner == nil || arm.runner == runner {
			c.abortFencedClearArm(id, arm, false)
		}
	} else if runner == nil {
		c.clearExpected.CompareAndDelete(id, v)
	}
}
