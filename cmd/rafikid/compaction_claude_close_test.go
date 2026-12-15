// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

type closeRecoveryPeer struct {
	exactStopAdmin
	launches, reaps atomic.Int32
}

func (p *closeRecoveryPeer) Launch(context.Context, *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	p.launches.Add(1)
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("unexpected launch"))
}

func (p *closeRecoveryPeer) ReapLaunch(context.Context, *connect.Request[adminpb.ReapLaunchRequest]) (*connect.Response[adminpb.ReapResponse], error) {
	p.reaps.Add(1)
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("unexpected reap"))
}

func TestCompactionClaudeCloseCancelsPausedRecovery(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires the enabled candidate overlay")
	}
	for _, phase := range []compactops.Phase{compactops.PhaseDelivering, compactops.PhaseDone} {
		t.Run(string(phase), func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id, op := compactionFixture(t)
			c := f.ctrl
			c.inboxStore = inboxdb.New(f.pool)
			t.Cleanup(func() {
				_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.agent_inbox WHERE child_id=$1`, id)
			})
			launch := uuid.NewString()
			const pin = "close-recovery-test-pin"
			a.NoError(c.st.Update(id, func(s *childstore.Session) {
				s.SessionID = captureNew
				s.Labels["rafiki/executor"] = pin
				s.Labels[childstore.DarajaLaunchLabel] = launch
				s.Labels[claudeCutOpLabel] = op.ID
			}))
			snap, _ := c.st.Get(id)
			_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$2,session_id=$3 WHERE child_id=$1`, id, snap.Labels, snap.SessionID)
			a.NoError(err)
			op, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
			a.NoError(err)
			a.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "unconsumed handover"))
			if phase == compactops.PhaseDone {
				boundary := "committed-boundary"
				op, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, phase, compactops.Fields{BoundaryNodeID: &boundary})
				a.NoError(err)
			}
			var queries atomic.Int32
			peer := &closeRecoveryPeer{exactStopAdmin: exactStopAdmin{query: func(req *adminpb.QueryLaunchRequest) *adminpb.QueryLaunchResponse {
				queries.Add(1)
				if req.GetChildId() != id || req.GetLaunchId() != launch {
					t.Error("query was not for the exact launch")
				}
				return &adminpb.QueryLaunchResponse{ChildId: id, LaunchId: launch, Outcome: adminpb.LaunchOutcome_LAUNCH_OUTCOME_UNKNOWN}
			}}}
			pool := execpool.New(nil)
			mountExactStopPeer(t, pool, pin, f.owner, peer, peer)
			c.execPool, c.execPoolConn = pool, pool
			reaped, err := c.queryDarajaReaped(t.Context(), id, bindingOf(snap))
			a.NoError(err)
			a.False(reaped, "fixture has no remote stop receipt")
			a.Eq(int32(1), queries.Load())

			server := connectapi.NewServer(nil)
			server.SetChildLifecycle(connectLifecycle{c: c})
			client := mountPathSyncRoute(t, server)
			closeChild := func(ctx context.Context) error {
				_, err := client.Close(ctx, connect.NewRequest(&pb.CloseRequest{ChildId: id}))
				return err
			}
			a.Eq(protocol.ErrNotExited, rpcreason.Reason(closeChild(t.Context())), "live snapshot cannot be closed")
			c.holdCompaction(id, op.ID)
			// Boot loads the durable live row as an Exited placeholder. Let a driver
			// tick run while its boot gate is still shut, so it parks a real retry.
			a.True(c.recoverClaudeCompaction(t.Context(), childstore.RecordFromSnapshot(snap), ownedByMe))
			_, err = f.store.CloseClaudeRecovery(t.Context(), id, "another-daemon", op.ID)
			a.Error(err, "a foreign daemon cannot close this durable recovery")
			_, err = f.store.CloseClaudeRecovery(t.Context(), id, c.daemonID, "different-operation")
			a.Error(err, "a stale hold cannot close a successor operation")
			c.driveCompaction(id, op.ID)
			c.cancelTimer("compact:" + op.ID)
			c.compactMu.Lock()
			run := c.compactRuns[id]
			c.compactMu.Unlock()
			a.NotNil(run)
			c.schedGate.mu.Lock()
			c.schedGate.open = true
			c.schedGate.mu.Unlock()

			// Pause Close on the durable child lock, after it takes the lifecycle
			// claim. Invoke the parked driver while Close is in flight; its retry
			// gets another chance below, after the tombstone.
			tx, err := f.pool.Begin(t.Context())
			a.NoError(err)
			defer func() { _ = tx.Rollback(context.Background()) }()
			_, err = tx.Exec(t.Context(), `SELECT child_id FROM conversations.child WHERE child_id=$1 FOR UPDATE`, id)
			a.NoError(err)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- closeChild(ctx) }()
			for {
				c.spawnClaims.mu.Lock()
				_, claimed := c.spawnClaims.ids[id]
				c.spawnClaims.mu.Unlock()
				if claimed {
					break
				}
				select {
				case err := <-result:
					t.Fatalf("Close did not wait at the test DB barrier: %v", err)
				case <-ctx.Done():
					t.Fatal("Close never took its lifecycle claim")
				case <-time.After(time.Millisecond):
				}
			}
			c.driveCompaction(id, op.ID)
			a.NoError(tx.Commit(t.Context()))
			a.NoError(<-result, "Close must finish within RPC deadline, without stop proof")
			c.driveCompaction(id, op.ID)
			a.False(c.adoptClaudeCompactionInit(claudeCutLaunch{op: op, run: run}, launch, captureOld))
			a.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "stale retry"))
			_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, compactops.PhaseCancelled, compactops.PhaseRelaunching, compactops.Fields{})
			a.True(errors.Is(err, compactops.ErrPhase))
			a.Eq(protocol.ErrNotFound, rpcreason.Reason(closeChild(t.Context())), "repeat is already gone")
			beforeRetry, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			unconfirmed, err := f.store.CloseClaudeRecovery(t.Context(), id, c.daemonID, op.ID)
			a.NoError(err, "durable retry after a lost commit acknowledgment")
			a.True(unconfirmed)
			_, known := c.st.Get(id)
			_, held := c.compactionHeld(id)
			a.False(known)
			a.False(held)
			var closed, stopConfirmed bool
			var status, session, signal string
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT closed_at IS NOT NULL,status,session_id,
    COALESCE(labels->>'rafiki/daraja-exit-confirmed'='true',false),COALESCE(exit_signal,'') FROM conversations.child WHERE child_id=$1`, id).Scan(&closed, &status, &session, &stopConfirmed, &signal))
			a.True(closed)
			a.Eq(string(protocol.StatusExited), status)
			a.Eq(captureNew, session)
			a.False(stopConfirmed)
			a.Empty(signal)
			got, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			want := compactops.PhaseCancelled
			if phase == compactops.PhaseDone {
				want = phase
			}
			a.EqDeep(beforeRetry, got, "durable retry cannot rewrite the operation or its warning")
			a.Eq(want, got.Phase)
			a.Eq(op.BoundaryNodeID, got.BoundaryNodeID)
			a.StrContains(got.Error, "stop unconfirmed")
			_, open, err := c.compactions.Open(t.Context(), id)
			a.NoError(err)
			a.False(open)
			var state, reason string
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT state,COALESCE(drop_reason,'') FROM conversations.agent_inbox WHERE id=$1`, op.ID).Scan(&state, &reason))
			a.Eq("dropped", state)
			a.StrContains(reason, "closed during Claude compaction recovery")
			events, err := c.evlog.Read(t.Context(), id, -1, 100)
			a.NoError(err)
			warnings, closes := 0, 0
			for _, record := range events {
				ev, err := record.Decode()
				a.NoError(err)
				if e := ev.GetError(); e.GetCode() == protocol.ErrExitedStopUnconfirmed {
					warnings++
				}
				if ev.GetChildClosed() != nil {
					closes++
				}
				a.Nil(ev.GetChildExited(), "do not fabricate a process exit")
			}
			a.Eq(1, warnings)
			a.Eq(1, closes)
			a.Eq(int32(1), queries.Load(), "no proof request during or after Close")
			a.Eq(int32(0), peer.reaps.Load(), "no stop request")
			a.Eq(int32(0), peer.launches.Load(), "no replacement")
		})
	}
}

func TestCompactionClaudeCloseRefusesTrackedLiveRemote(t *testing.T) {
	a := assert.NewAborting(t)
	f := newHostedModelFixture(t) // re-execs only the guarded go test peer, not rafikid
	runner, live := f.c.cm.Get(f.id)
	a.True(live)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := f.client.Close(ctx, connect.NewRequest(&pb.CloseRequest{ChildId: f.id}))
	a.Eq(protocol.ErrNotExited, rpcreason.Reason(err))
	current, live := f.c.cm.Get(f.id)
	a.True(live)
	a.Eq(runner, current)
	_, terminal := current.ManagedLaunch()
	a.Empty(terminal, "live Close did not signal the remote runner")
	closed, err := f.c.children.IsClosed(ctx, f.id)
	a.NoError(err)
	a.False(closed)
	// Test cleanup only: explicit Kill still owns stop authority.
	_, err = f.client.Kill(ctx, connect.NewRequest(&pb.KillRequest{ChildId: f.id}))
	a.NoError(err)
	_, err = f.client.Close(ctx, connect.NewRequest(&pb.CloseRequest{ChildId: f.id}))
	a.NoError(err)
}
