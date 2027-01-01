// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tasks"
)

// Hold manager removal independently of process exit, as monitorChild does
// until handleChildExit finishes teardown.
func trackFinishedChild(t *testing.T, c *Controller, s *childstore.Session) *child.Child {
	t.Helper()
	ch, err := child.Spawn(t.Context(), child.SpawnSpec{ChildID: s.ChildID, Cwd: s.Cwd, Runner: closeExitRunner{}})
	assert.NewAborting(t).NoError(err)
	<-ch.Done()
	c.st.Insert(s)
	c.cm.Add(s.ChildID, ch)
	t.Cleanup(func() { c.cm.Remove(s.ChildID) })
	return ch
}

type closeExitRunner struct{ nopRunner }
type discardWriteCloser struct{ io.Writer }

func (discardWriteCloser) Close() error { return nil }

func (closeExitRunner) Start() (io.WriteCloser, io.ReadCloser, io.ReadCloser, error) {
	return discardWriteCloser{io.Discard}, io.NopCloser(strings.NewReader("")), io.NopCloser(strings.NewReader("")), nil
}

func TestCloseWaitsForImmediateExitOrphanSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newTestController(t)
		c.tasks = tasks.NewMemoryStore()
		const id = "c_exit_sweep"
		ch := trackFinishedChild(t, c, &childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: t.TempDir(), Status: protocol.StatusIdle})
		ledger := tasks.Ledger{Scope: "projects.close_sweep"}
		_, err := c.tasks.Add(t.Context(), ledger, "", []tasks.NewTask{{Name: "unfinished", Content: "assigned"}})
		ck.NoError(err)
		_, err = c.tasks.Claim(t.Context(), ledger, "unfinished", id)
		ck.NoError(err)

		done := make(chan error, 1)
		go func() { done <- c.Close(id) }()
		synctest.Wait() // Close is waiting for cm.Remove; the clock has not advanced.
		c.handleChildExit(id, ch)
		ck.NoError(<-done)
		rows, err := c.tasks.List(t.Context(), tasks.ListFilter{Ledger: &ledger})
		ck.NoError(err)
		ck.Len(rows, 1)
		ck.Eq(tasks.StatusPending, rows[0].Status)
		ck.Eq("", rows[0].Assignee, "no periodic reconciliation ran")
	})
}

type closeRecoveryPool struct {
	fakePool
	beforeLive func()
}

func (p *closeRecoveryPool) Live() []execpool.LiveExecutor {
	p.beforeLive()
	return p.fakePool.Live()
}

func TestClosePreservesLostDarajaRecoveryHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newTestController(t)
		c.daemonID = "mine"
		c.execPoolConn = execpool.New(newFakeExecStore())
		rp := darajapool.New(darajapool.NewRegistry())
		c.WireDaraja(rp, rp.Reg(), "")
		entered, release := make(chan struct{}), make(chan struct{})
		finished := make(chan struct{})
		c.execPool = &closeRecoveryPool{beforeLive: func() {
			close(entered)
			<-release
		}}
		const id = "c_lost_during_close"
		ch := trackFinishedChild(t, c, &childstore.Session{
			ChildID: id, Kind: protocol.KindClaude, Cwd: t.TempDir(), Status: protocol.StatusIdle,
			Labels: map[string]string{"rafiki/executor": "missing-home", "rafiki/daemon": c.daemonID},
		})
		go func() {
			defer close(finished)
			rp.FireLost(id)
			c.handleChildExit(id, ch)
		}()
		finish := sync.OnceFunc(func() { close(release); <-finished })
		defer finish()
		<-entered // cm.Remove ran, but recovery hasn't claimed or pended.
		_, tracked := c.cm.Get(id)
		ck.False(tracked)
		ce := controllerError(t, c.Close(id))
		ck.Eq(protocol.ErrNotExited, ce.Code)
		ck.Eq("child exit is still being finalized: "+id, ce.Message)
		closed, _, err := c.CloseAllExited(0, nil)
		ck.NoError(err)
		ck.Empty(closed)
		_, present := c.st.Get(id)
		ck.True(present)
		finish()
		ck.Eq(1, c.pendingCount(), "recovery must remain queued for the pinned executor")
		ck.NoError(c.Close(id), "after the handoff, Close may cancel the pending resume")
		ck.Eq(0, c.pendingCount())
	})
}

func TestCloseAndBulkRefuseTrackedExitedChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newTestController(t)
		db := &failingChildStore{failIDs: map[string]bool{}}
		c.children = db
		const id = "c_finalizing"
		trackFinishedChild(t, c, &childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: t.TempDir(), Status: protocol.StatusExited})
		ce := controllerError(t, c.Close(id))
		ck.Eq(protocol.ErrNotExited, ce.Code)
		ck.Eq("child exit is still being finalized: "+id, ce.Message)
		closed, _, err := c.CloseAllExited(0, nil)
		ck.NoError(err)
		ck.Empty(closed)
		ck.Empty(db.deleted)
		ck.Empty(db.failed, "neither close path should write the snapshot")
		_, present := c.st.Get(id)
		ck.True(present)
	})
}

var errTestChildLookup = errors.New("child tombstone lookup unavailable")

type failingChildLookup struct{ stubChildStore }

func (failingChildLookup) IsClosed(context.Context, string) (bool, error) {
	return false, errTestChildLookup
}

func TestRelaunchRefusesTombstoneLookupFailure(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.children = failingChildLookup{}
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	const id = "c_lookup_failed"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited, Cwd: t.TempDir(), SessionID: "old-session"})
	_, err := c.Resume(t.Context(), id, "")
	ck.ErrorIs(err, errTestChildLookup)
	_, tracked := c.cm.Get(id)
	ck.False(tracked)
	_, err = c.RespawnChild(t.Context(), id, "")
	ck.ErrorIs(err, errTestChildLookup)
	_, tracked = c.cm.Get(id)
	ck.False(tracked)
}

func TestRespawnRefusesExitedNativeChild(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	const id = "c_native"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited, Native: true})
	_, err := c.RespawnChild(t.Context(), id, "")
	ck.Eq(protocol.ErrNativeSubagent, controllerError(t, err).Code)
	_, tracked := c.cm.Get(id)
	ck.False(tracked)
}

func TestStoppedTaskClaimRefusesSend(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	const id = "c_task_sweep"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited})
	ck.True(c.claimExitedTaskWork(id))
	defer c.spawnClaims.release(id)
	ck.Eq(protocol.ErrChildExited, controllerError(t, c.validateSendTarget(id)).Code)
}

func TestCloseParentRefusesBusyNativeChild(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	db := &failingChildStore{failIDs: map[string]bool{}}
	c.children = db
	const parent, native = "c_parent", "c_native"
	c.st.Insert(&childstore.Session{ChildID: parent, Kind: protocol.KindClaude, Status: protocol.StatusExited})
	c.st.Insert(&childstore.Session{ChildID: native, Kind: protocol.KindClaude, Status: protocol.StatusExited, Native: true,
		Labels: map[string]string{"rafiki/parent": parent}})
	func() {
		ck.True(c.spawnClaims.tryClaimStopped(native))
		defer c.spawnClaims.release(native)
		ce := controllerError(t, c.Close(parent))
		ck.Eq(protocol.ErrNotExited, ce.Code)
		ck.Eq("child lifecycle operation already in progress: "+native, ce.Message)
		ck.Empty(db.deleted)
		_, present := c.st.Get(parent)
		ck.True(present)
	}()
	ck.NoError(c.Close(parent))
	ck.EqDeep([]string{native, parent}, db.deleted)
}
