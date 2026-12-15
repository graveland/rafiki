// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/sched"
)

func driveKillRecoveryOnClock(c *Controller) *clock.FakeClock {
	c.sched.Stop()
	clk := clock.NewFakeClock(c.now())
	c.clk, c.sched = clk, sched.New(clk, time.Second)
	c.schedGate.mu.Lock()
	c.schedGate.open = true
	c.schedGate.mu.Unlock()
	return clk
}

func TestCompactionClaudeStandaloneKillReconcilesAfterReconnect(t *testing.T) {
	for _, mode := range []string{"driver", "explicit-retry", "witnessed"} {
		t.Run(mode, func(t *testing.T) {
			if !claudeCompactionAvailable {
				t.Skip("requires enabled candidate overlay")
			}
			a := assert.NewAborting(t)
			seed := seedCloseRecovery
			if mode == "witnessed" {
				seed = seedWitnessedClaudeRecovery
			}
			f, id, op := seed(t)
			c := f.ctrl
			clk := driveKillRecoveryOnClock(c)
			t.Cleanup(c.sched.Stop)
			snap, _ := c.st.Get(id)
			binding := bindingOf(snap)
			pool := execpool.New(nil)
			c.execPool, c.execPoolConn = pool, pool
			srv := connectapi.NewServer(nil)
			srv.SetChildLifecycle(connectLifecycle{c: c})
			client := mountPathSyncRoute(t, srv)
			kill := func() string {
				_, err := client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
				return rpcreason.Reason(err)
			}
			a.Eq(protocol.StatusExited, snap.Status)
			_, tracked := c.cm.Get(id)
			a.False(tracked)
			a.Eq(protocol.ErrExitedStopUnconfirmed, kill()) // no peer connected
			pendingPhase := op.Phase
			if mode == "witnessed" {
				pendingPhase = compactops.PhaseDone
			}
			before, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			a.Eq(pendingPhase, before.Phase, "Kill must commit a witnessed cut even without a stop receipt")
			if mode == "witnessed" {
				a.NotEq("", before.BoundaryNodeID)
			}
			assertHeld := func() {
				_, held := c.compactionHeld(id)
				a.True(held, "no exact receipt; hold must survive")
				_, err := c.Resume(t.Context(), id, "")
				var refusal *connectapi.ControllerError
				a.True(errors.As(err, &refusal))
				a.Eq(protocol.ErrInvalidArgs, refusal.Code)
				a.StrContains(refusal.Message, "compacting")
			}
			clk.Advance(0) // scheduled by Kill; disconnected attempt must back off
			assertHeld()

			// A reconnected executor's REAPED answer for a different launch
			// is not proof. Change only its answer before the next retry.
			var queries atomic.Int32
			var exact atomic.Bool
			peer := &closeRecoveryPeer{exactStopAdmin: exactStopAdmin{query: func(req *adminpb.QueryLaunchRequest) *adminpb.QueryLaunchResponse {
				queries.Add(1)
				if req.GetChildId() != id || req.GetLaunchId() != binding.launch {
					t.Error("stop reconciliation queried a different launch")
				}
				launch := "stale-launch"
				if exact.Load() {
					launch = binding.launch
				}
				return &adminpb.QueryLaunchResponse{ChildId: id, LaunchId: launch, Outcome: adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED}
			}}}
			mountExactStopPeer(t, pool, binding.executor, f.owner, peer, peer)
			clk.Advance(time.Second)
			a.Eq(int32(1), queries.Load(), "real scheduled retry runs after reconnect")
			assertHeld()
			pending, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			a.EqDeep(before, pending, "wrong-launch proof neither cancels nor rewrites the operation")

			exact.Store(true)
			if mode == "explicit-retry" {
				a.Eq(protocol.ErrChildExited, kill())
			} else {
				clk.Advance(2 * time.Second)
			}
			_, held := c.compactionHeld(id)
			a.False(held, "exact proof clears the hold without Close")
			a.Eq(int32(2), queries.Load())
			a.Eq(int32(0), peer.launches.Load())
			a.Eq(int32(0), peer.reaps.Load())
			closed, err := f.store.IsClosed(t.Context(), id)
			a.NoError(err)
			a.False(closed, "standalone Kill does not close the child")
			after, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			if mode != "witnessed" {
				a.Eq(compactops.PhaseCancelled, after.Phase)
				a.Eq("killed", after.Error)
				return
			}
			a.EqDeep(before, after, "exact stop settles a completed cut, not a rollback or cancellation")
			var session, launch, state string
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT ch.session_id, ch.labels->>'rafiki/daraja-notice-launch', i.state
				FROM conversations.child ch JOIN conversations.agent_inbox i USING (child_id) WHERE ch.child_id=$1 AND i.id=$2`, id, op.ID).Scan(&session, &launch, &state))
			a.Eq(captureNew, session)
			a.Eq(binding.launch, launch)
			a.Eq("consumed", state)
		})
	}
}

func TestCompactionClaudeKillPrecheckFailureDoesNotRequestStop(t *testing.T) {
	for _, contended := range []bool{false, true} {
		name := "uncontended"
		if contended {
			name = "contended"
		}
		t.Run(name, func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id, op := seedCloseRecovery(t)
			c := f.ctrl
			clk := driveKillRecoveryOnClock(c)
			t.Cleanup(c.sched.Stop)
			unavailable, err := pgxpool.NewWithConfig(t.Context(), f.pool.Config())
			a.NoError(err)
			unavailable.Close()
			c.pool = unavailable // real QueryRow error; all durable rows stay in the private fixture
			srv := connectapi.NewServer(nil)
			srv.SetChildLifecycle(connectLifecycle{c: c})
			client := mountPathSyncRoute(t, srv)
			if contended {
				a.True(c.spawnClaims.tryClaimStopped(id))
				// Hold the claim across the incoming Kill.
				defer c.spawnClaims.release(id)
			}
			result := make(chan error, 1)
			go func() {
				_, err := client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
				result <- err
			}()
			if contended {
				// A tracked launch may be stopped before claim acquisition. An
				// untracked one must instead wait to perform its DB precheck.
				select {
				case err := <-result:
					t.Fatalf("Kill answered before lifecycle claim release: %v", err)
				case <-time.After(40 * time.Millisecond):
				}
				c.spawnClaims.release(id)
			}
			err = <-result
			a.Eq(connect.CodeInternal, connect.CodeOf(err))
			a.Eq(protocol.ErrInternal, rpcreason.Reason(err))
			a.StrContains(err.Error(), "cannot check Claude recovery child state")
			c.pool = f.pool
			c.kickCompaction(id)
			clk.Advance(0)
			got, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			a.Eq(op.Phase, got.Phase, "normal recovery still drives instead of cancelling as killed")
			_, held := c.compactionHeld(id)
			a.True(held)
		})
	}
}
