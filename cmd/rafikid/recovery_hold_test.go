// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// A recovered fundi child must not be rebuilt while the executors expected back
// are away, must accept messages meanwhile, and must resume once released.
func TestRecoveryHoldDelaysAFundiResume(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureLogs(t)
	c := newTestController(t)
	c.recoveryHold = newRecoveryHold()
	const id = "c_held"
	seedExitedFundiChild(t, c, id, "", nil)
	snap, ok := c.st.Get(id)
	ck.True(ok, "the child is in the store")

	ck.True(c.spawnRecoveryResume(pendingResume{rec: childstore.RecordFromSnapshot(snap)}), "this boot keeps the child")
	time.Sleep(100 * time.Millisecond)
	ck.NotStrContains(logs.String(), "auto-resuming child", "the resume ran with its executors away")
	ck.NoError(c.validateSendTarget(id), "a message to a held child is queued, not refused")

	c.recoveryHold.release(t.Context(), 30*time.Second)
	ck.StrContains(logs.String(), "auto-resuming child", "release starts the resume")
	cur, ok := c.st.Get(id)
	ck.True(ok, "the child is in the store")
	ck.NotEq(protocol.StatusExited, cur.Status, "release returned before the resume ended")
}

// A daemon that stops while children are held must not start them.
func TestRecoveryHoldStartsNothingOnAStoppingDaemon(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureLogs(t)
	c := newTestController(t)
	c.recoveryHold = newRecoveryHold()
	const id = "c_held_stop"
	seedExitedFundiChild(t, c, id, "", nil)
	snap, _ := c.st.Get(id)
	ck.True(c.spawnRecoveryResume(pendingResume{rec: childstore.RecordFromSnapshot(snap)}), "held")
	c.stopping.Store(true)
	c.recoveryHold.release(t.Context(), 30*time.Second)
	ck.NotStrContains(logs.String(), "auto-resuming child", "a stopping daemon resumed a child")
	ck.False(c.spawnClaims.relaunching(id), "the claim is released")
}

func TestRecoveryHoldReleaseIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		h := newRecoveryHold()
		released, finished := h.enter()
		defer finished()
		start := time.Now()
		h.release(context.Background(), 10*time.Second)
		ck.Eq(10*time.Second, time.Since(start), "a resume that never ends holds control calls for the limit only")
		<-released

		late, done := h.enter()
		<-late
		done()
		var none *recoveryHold
		open, _ := none.enter()
		<-open
		none.release(context.Background(), time.Second)
	})
}
