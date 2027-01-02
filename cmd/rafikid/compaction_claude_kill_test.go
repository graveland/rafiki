// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/pinsdb"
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
				a.True(c.claudeKillNeedsExactStop(id))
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

// Pause the driver's ownership read before it can advance the operation.
// A single read can instead fail with a cancelled query context; the next
// attempt still has the real pool and durable state available to it.
type traceClaudeKillOwnershipRead struct {
	paused   chan context.Context
	proceed  chan struct{}
	failRead int32
	reads    atomic.Int32
}

type claudeKillOwnershipReadKey struct{}

func (p *traceClaudeKillOwnershipRead) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if !strings.HasPrefix(q.SQL, "SELECT closed_at IS NOT NULL FROM conversations.child") {
		return ctx
	}
	n := p.reads.Add(1)
	if n == p.failRead {
		failed, cancel := context.WithCancel(ctx)
		cancel()
		return failed
	}
	if n == 1 && p.paused != nil {
		return context.WithValue(ctx, claudeKillOwnershipReadKey{}, true)
	}
	return ctx
}

func (p *traceClaudeKillOwnershipRead) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if ctx.Value(claudeKillOwnershipReadKey{}) == true {
		p.paused <- ctx
		<-p.proceed
	}
}

func TestCompactionClaudeInterruptedKillRekicks(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires enabled candidate overlay")
	}
	for _, mode := range []string{"precheck", "timeout", "uncontended-precheck", "committed-close", "lease-lost"} {
		t.Run(mode, func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id, op := seedWitnessedClaudeRecovery(t)
			c := f.ctrl
			clk := driveKillRecoveryOnClock(c)
			t.Cleanup(c.sched.Stop)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			trace := &traceClaudeKillOwnershipRead{}
			if mode == "uncontended-precheck" {
				trace.failRead = 1
			} else {
				trace.paused, trace.proceed = make(chan context.Context, 1), make(chan struct{})
				if mode == "precheck" {
					trace.failRead = 2
				}
			}
			cfg := f.pool.Config()
			cfg.ConnConfig.Tracer = trace
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			a.NoError(err)
			t.Cleanup(pool.Close)
			c.pool = pool

			// Seeded with no executor: recovery can commit the witness without
			// launching, but may not consume it until the replacement is safe.
			claimTimeout := 75 * time.Second
			if mode == "timeout" || mode == "lease-lost" {
				claimTimeout = 0 // expire only the claim wait, not the driver or daemon context
			}
			kill := func() error {
				if claimTimeout == 0 {
					_, err := c.killWithClaimTimeout(ctx, id, 0, 0, claimTimeout)
					return err
				}
				_, err := c.Kill(ctx, id, 0, 0)
				return err
			}
			if trace.paused == nil {
				err = kill()
			} else {
				done := make(chan struct{})
				go func() { c.driveCompaction(id, op.ID); close(done) }()
				unpause := sync.OnceFunc(func() { close(trace.proceed) })
				defer func() { unpause(); <-done }()
				var attempt context.Context
				select {
				case attempt = <-trace.paused:
				case <-ctx.Done():
					t.Fatal("driver did not reach the ownership read")
				}
				attemptDone := attempt.Done()
				if mode == "lease-lost" {
					a.True(c.markCompactionStop(id, false))
				}
				result := make(chan error, 1)
				go func() { result <- kill() }()
				select {
				case <-attemptDone:
					a.ErrorIs(attempt.Err(), context.Canceled, "Kill must interrupt the production attempt")
				case <-ctx.Done():
					t.Fatal("Kill did not interrupt the paused driver")
				}
				if mode == "committed-close" {
					_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET closed_at=now() WHERE child_id=$1`, id)
					a.NoError(err)
				}
				if claimTimeout == 0 {
					// Return while the cancelled attempt still owns the claim.
					select {
					case err = <-result:
					case <-ctx.Done():
						t.Fatal("Kill did not honor the claim deadline")
					}
				}
				unpause()
				<-done
				if claimTimeout != 0 {
					select {
					case err = <-result:
					case <-ctx.Done():
						t.Fatal("Kill did not return after claim release")
					}
				}
			}
			a.True(err != nil, "Kill must refuse")
			switch mode {
			case "timeout", "lease-lost":
				a.StrContains(err.Error(), "lifecycle reconciliation timed out")
			case "committed-close":
				a.ErrorIs(err, errClaudeRecoveryClosed)
			default:
				a.ErrorIs(err, errClaudeKillPrecheck)
				a.StrContains(err.Error(), "cannot check Claude recovery child state")
			}
			c.compactMu.Lock()
			run := c.compactRuns[id]
			armed := run != nil && (run.killRequested || run.killNeedsExactStop)
			c.compactMu.Unlock()
			a.NotNil(run, "refusal must not release the hold")
			a.False(armed, "refusal must not arm Kill in memory")
			var marker string
			a.NoError(f.pool.QueryRow(ctx, `SELECT coalesce(labels->>'rafiki/compaction-kill-op','') FROM conversations.child WHERE child_id=$1`, id).Scan(&marker))
			a.Empty(marker, "refusal must not persist Kill intent")
			before, err := c.compactions.Get(ctx, op.ID)
			a.NoError(err)
			a.Eq(compactops.PhaseDelivering, before.Phase, "the interrupted attempt must not advance the op")
			reads := trace.reads.Load()
			clk.Advance(0) // no manual kick
			after, err := c.compactions.Get(ctx, op.ID)
			a.NoError(err)
			if mode == "precheck" || mode == "timeout" {
				a.Eq(compactops.PhaseDone, after.Phase, "Kill must re-kick the interrupted driver")
				a.NotEq("", after.BoundaryNodeID)
			} else {
				a.EqDeep(before, after)
				a.Eq(reads, trace.reads.Load(), "unrelated Kill failure must not kick recovery")
			}
		})
	}
}

// Lose the reply only after the real PostgreSQL write commits.
type killAckLoss struct{ *childstoredb.Store }

func (s killAckLoss) MarkClaudeCompactionKill(ctx context.Context, rec childstore.ChildRecord, id string, phase compactops.Phase) error {
	if err := s.Store.MarkClaudeCompactionKill(ctx, rec, id, phase); err != nil {
		return err
	}
	return errors.New("simulated lost Kill commit response")
}

func restartKillController(t *testing.T, f *forkFixture) (*Controller, *clock.FakeClock) {
	t.Helper()
	c := newTestController(t)
	c.daemonID = f.ctrl.daemonID
	c.pool, c.children = f.pool, f.store
	c.compactions = compactopsdb.New(f.pool)
	c.captureStore = capture.NewCaptureStore(f.pool)
	c.convs = c.captureStore.ConvStore()
	c.inboxStore = inboxdb.New(f.pool)
	clk := driveKillRecoveryOnClock(c)
	t.Cleanup(c.sched.Stop)
	return c, clk
}

func recoverKillChild(t *testing.T, f *forkFixture, c *Controller, id string) {
	t.Helper()
	a := assert.NewAborting(t)
	a.NoError(c.seedCompactionHolds(t.Context()))
	records, err := f.store.List(t.Context())
	a.NoError(err)
	for _, rec := range records {
		if rec.ChildID == id {
			c.recoverOne(t.Context(), rec, nil)
			return
		}
	}
	t.Fatal("no durable child to recover")
}

func TestCompactionClaudeKillSurvivesRestart(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires enabled candidate overlay")
	}
	for _, witnessed := range []bool{false, true} {
		t.Run(fmt.Sprintf("witnessed=%t", witnessed), func(t *testing.T) {
			a := assert.NewAborting(t)
			seed := seedCloseRecovery
			if witnessed {
				seed = seedWitnessedClaudeRecovery
			}
			f, id, op := seed(t)
			c := f.ctrl
			driveKillRecoveryOnClock(c)
			t.Cleanup(c.sched.Stop)
			snap, _ := c.st.Get(id)
			b := bindingOf(snap)
			_, live := c.cm.Get(id)
			a.False(live)
			// Simulate a stale snapshot racing a commit that loses its reply.
			c.children = killAckLoss{f.store}
			_, err := c.Kill(t.Context(), id, 0, 0)
			var e *connectapi.ControllerError
			a.True(errors.As(err, &e))
			a.Eq(protocol.ErrExitedStopUnconfirmed, e.Code)
			rec := childstore.RecordFromSnapshot(snap)
			rec.DaemonID, rec.Status = c.daemonID, string(protocol.StatusIdle)
			a.NoError(f.store.Upsert(t.Context(), rec))
			before, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			c.sched.Stop()
			boot, clk := restartKillController(t, f)
			pool := execpool.New(nil)
			boot.execPool, boot.execPoolConn = pool, pool
			recoverKillChild(t, f, boot, id)
			stopped, _ := boot.st.Get(id)
			a.Eq(op.ID, stopped.Labels[childstore.ClaudeKillOpLabel], "Kill survives stale snapshot and restart")
			a.True(boot.claudeKillNeedsExactStop(id), "boot must rearm Kill, not normal cut recovery")
			var queries atomic.Int32
			peer := &closeRecoveryPeer{exactStopAdmin: exactStopAdmin{query: func(req *adminpb.QueryLaunchRequest) *adminpb.QueryLaunchResponse {
				queries.Add(1)
				return &adminpb.QueryLaunchResponse{ChildId: id, LaunchId: b.launch, Outcome: adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED}
			}}}
			clk.Advance(0) // disconnected at boot too
			mountExactStopPeer(t, pool, b.executor, f.owner, peer, peer)
			clk.Advance(time.Second)
			a.Eq(int32(1), queries.Load())
			a.Eq(int32(0), peer.launches.Load())
			a.Eq(int32(0), peer.reaps.Load())
			_, held := boot.compactionHeld(id)
			a.False(held)
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT status,coalesce(labels->>'rafiki/compaction-kill-op','') FROM conversations.child WHERE child_id=$1`, id).Scan(&rec.Status, &rec.SessionID))
			a.Eq("exited", rec.Status)
			a.Empty(rec.SessionID)
			after, err := boot.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			if witnessed {
				a.EqDeep(before, after)
			} else {
				a.Eq(compactops.PhaseCancelled, after.Phase)
			}
		})
	}
}

func TestCompactionClaudePermanentUnknownFreshResumeAfterExpiredUnwitnessedCut(t *testing.T) {
	testCompactionClaudeFreshResumeAfterExpiredCut(t, false)
}

func TestCompactionClaudeRecoveryBudgetHaltSuspendsDeliveryWindow(t *testing.T) {
	testCompactionClaudeFreshResumeAfterExpiredCut(t, true)
}

func testCompactionClaudeFreshResumeAfterExpiredCut(t *testing.T, halt bool) {
	t.Helper()
	a := assert.NewAborting(t)
	f, id, op := seedCloseRecovery(t)
	c := f.ctrl
	clk := driveKillRecoveryOnClock(c)
	t.Cleanup(c.sched.Stop)
	c.captureStore = capture.NewCaptureStore(f.pool)
	c.convs = c.captureStore.ConvStore()
	c.inboxStore = inboxdb.New(f.pool)
	c.inbox = c.newInboxQueue(c.inboxStore)
	producer := newCaptureHarness(t).c
	producer.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
	mux, _ := captureMounted(t, producer, c.captureStore, nil, nil)
	a.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), id, "", "retiring request", true, captureOld)))
	var head string
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT head_id::text FROM conversations.conversation WHERE external_ref=$1`, id).Scan(&head))
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.Labels["rafiki/executor"] = u1ExecutorID
		s.Labels["owner"] = f.owner
		s.Labels[claudeCutHeadLabel] = head
		s.ExecutorSet = []string{u1ExecutorID}
	}))
	snap, _ := c.st.Get(id)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$2,executor_set=$3 WHERE child_id=$1`, id, snap.Labels, snap.ExecutorSet)
	a.NoError(err)
	op, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{NewSessionID: ptrClaudeSession(captureNew)})
	a.NoError(err)
	_, err = c.Kill(t.Context(), id, 0, 0)
	var refusal *connectapi.ControllerError
	a.True(errors.As(err, &refusal), fmt.Sprint(err))
	a.Eq(protocol.ErrExitedStopUnconfirmed, refusal.Code)
	clk.Advance(compactionWindow + time.Second)
	before, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseDelivering, before.Phase, "UNKNOWN must leave the unwitnessed cut held")
	a.Empty(before.BoundaryNodeID)
	heldID, held := c.compactionHeld(id)
	a.True(held)
	a.Eq(op.ID, heldID)

	// Reconnect with empty launch inventory. The replacement is silent until
	// stdin, so it can receive the first hand-over before announcing init.
	dir, admin := wireHostedModelPeer(t, c, f.owner, `#!/bin/sh
while read -r line; do printf '%s\n' "$line" > input.tmp && mv input.tmp input; done
`)
	t.Cleanup(func() {
		c.sched.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.ShutdownAllChildren(ctx, time.Second, time.Second); err != nil {
			t.Logf("hosted replacement shutdown: %v", err)
		}
	})
	a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Cwd = dir }))
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET cwd=$2 WHERE child_id=$1`, id, dir)
	a.NoError(err)
	_, err = c.Resume(t.Context(), id, "")
	a.NoError(err)
	a.Eq(int32(1), admin.launches.Load())
	a.Eq(int32(0), admin.reaps.Load())
	if halt {
		c.breaches.mark(id)
		clk.Advance(time.Second)
		a.False(hostedFileExists(filepath.Join(dir, "input")), "a halted child must not receive the hand-over")
		clk.Advance(compactionWindow + time.Second)
		c.breaches.clear(id)
		clk.Advance(5 * time.Second)
	}
	clk.Advance(time.Second)
	after, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseDelivering, after.Phase, after.Error)
	state, err := c.claudeHandoverState(t.Context(), op)
	a.NoError(err)
	a.Eq("pending", state, "stdin write is not a durable witness")
	input := filepath.Join(dir, "input")
	waitForVaultLifecycle(t, "fresh hand-over on hosted stdin", func() bool { return hostedFileExists(input) })
	body, err := os.ReadFile(input)
	a.NoError(err)
	a.StrContains(string(body), "compaction "+op.ID+" from "+op.HandoverSource)
}

func TestCompactionClaudePermanentUnknownFreshResume(t *testing.T) {
	testCompactionClaudePermanentUnknownFreshResume(t, false)
}

func TestCompactionClaudePermanentUnknownFreshResumeWithDroppedHandover(t *testing.T) {
	testCompactionClaudePermanentUnknownFreshResume(t, true)
}

func testCompactionClaudePermanentUnknownFreshResume(t *testing.T, dropped bool) {
	t.Helper()
	if !claudeCompactionAvailable {
		t.Skip("requires managed Claude compaction")
	}
	a := assert.NewAborting(t)
	f, id, op := seedWitnessedClaudeRecovery(t)
	c := f.ctrl
	driveKillRecoveryOnClock(c)
	t.Cleanup(c.sched.Stop)
	// Use the real hosted test executor with a new volatile launch inventory.
	// The old generation stays UNKNOWN before and after the new Launch.
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.Labels["rafiki/executor"] = u1ExecutorID
		s.Labels["owner"] = f.owner
		s.ExecutorSet = []string{u1ExecutorID}
	}))
	snap, _ := c.st.Get(id)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$2,executor_set=$3 WHERE child_id=$1`, id, snap.Labels, snap.ExecutorSet)
	a.NoError(err)
	_, err = c.Kill(t.Context(), id, 0, 0)
	var refusal *connectapi.ControllerError
	a.True(errors.As(err, &refusal))
	a.Eq(protocol.ErrExitedStopUnconfirmed, refusal.Code)
	committed, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseDone, committed.Phase)
	if dropped {
		count, err := c.inboxStore.Reject(t.Context(), []string{op.ID}, "fixture dropped old witnessed row")
		a.NoError(err)
		a.Eq(1, count)
	}
	c.sched.Stop()

	boot, clk := restartKillController(t, f)
	const fresh = "33333333-3333-4333-8333-333333333333"
	dir, admin := wireHostedModelPeer(t, boot, f.owner, fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > argv.tmp && mv argv.tmp argv
printf '%%s\n' '{"type":"system","subtype":"init","session_id":%q}'
while read -r line; do printf '%%s\n' "$line" >> inputs; done
`, fresh))
	boot.pins = pinsdb.New(f.pool)
	boot.inbox = boot.newInboxQueue(boot.inboxStore)
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET cwd=$2 WHERE child_id=$1`, id, dir)
	a.NoError(err)
	recoverKillChild(t, f, boot, id)
	bootSnap, _ := boot.st.Get(id)
	a.Eq(captureNew, bootSnap.SessionID)
	a.Eq(f.owner, bootSnap.OwnerUserID)
	a.EqDeep([]string{u1ExecutorID}, bootSnap.ExecutorSet)
	pin := pinService{boot, id, f.owner, fixedCapability(false)}
	_, err = pin.Pin(t.Context(), "fresh resume pin sentinel", "", "test")
	a.NoError(err)
	old := bindingOf(bootSnap)
	var queries atomic.Int32
	queryStarted, queryCancelled := make(chan struct{}), make(chan struct{})
	hook := hostedQueryHook(func(ctx context.Context, req *adminpb.QueryLaunchRequest, msg *adminpb.QueryLaunchResponse) error {
		if req.GetLaunchId() == old.launch {
			if queries.Add(1) == 2 {
				close(queryStarted)
				<-ctx.Done()
				close(queryCancelled)
				return ctx.Err()
			}
			msg.Outcome = adminpb.LaunchOutcome_LAUNCH_OUTCOME_UNKNOWN
		}
		return nil
	})
	admin.queryHook.Store(&hook)
	mux, _ := captureMounted(t, boot, boot.captureStore, nil, nil)
	probe := func(session, body string) int {
		return captureServe(mux, captureHTTPRequest(t.Context(), id, "", body, true, session))
	}
	a.Eq(http.StatusServiceUnavailable, probe(captureNew, "stale request before Resume"))
	clk.Advance(0)
	a.Eq(int32(1), queries.Load())
	// A consumed historical input is never an automatic bootstrap.
	replayID, err := boot.inbox.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "historical operator prompt"})
	a.NoError(err)
	a.NoError(boot.inboxStore.MarkConsumed(t.Context(), []string{replayID}))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	driverDone := make(chan struct{})
	go func() { boot.driveCompaction(id, op.ID); close(driverDone) }()
	select {
	case <-queryStarted:
	case <-ctx.Done():
		t.Fatal("background reconcile never entered the blocked query")
	}
	_, err = boot.Resume(ctx, id, "")
	a.NoError(err, "explicit Resume cannot wait for exact REAPED")
	select {
	case <-queryCancelled:
	case <-ctx.Done():
		t.Fatal("Resume did not cancel in-flight reconciliation")
	}
	<-driverDone
	a.Eq(int32(1), admin.launches.Load())
	a.Eq(int32(0), admin.reaps.Load())
	a.Eq(int32(2), queries.Load(), "explicit Resume must not probe the suspect generation")
	argv := filepath.Join(dir, "argv")
	waitForVaultLifecycle(t, "fresh hosted argv", func() bool { return hostedFileExists(argv) })
	args, err := os.ReadFile(argv)
	a.NoError(err)
	a.NotStrContains(string(args), "--resume")
	fields := strings.Split(strings.TrimSpace(string(args)), "\n")
	i := slices.Index(fields, "--append-system-prompt-file")
	a.True(i >= 0 && i+1 < len(fields), "launch must pass the pin appendix")
	appendix, err := os.ReadFile(fields[i+1])
	a.NoError(err)
	a.StrContains(string(appendix), "fresh resume pin sentinel")
	waitForVaultLifecycle(t, "fresh hosted init", func() bool { ch, ok := boot.cm.Get(id); return ok && ch.ClaudeInitSession() == fresh })
	clk.Advance(time.Second)
	inputs := filepath.Join(dir, "inputs")
	waitForVaultLifecycle(t, "first hosted stdin", func() bool { return hostedFileExists(inputs) })
	body, err := os.ReadFile(inputs)
	a.NoError(err)
	a.Eq(1, len(strings.Split(strings.TrimSpace(string(body)), "\n")))
	a.StrContains(string(body), "cop_")
	a.StrContains(string(body), op.Handover)
	a.NotStrContains(string(body), "historical operator prompt")
	a.Eq(http.StatusServiceUnavailable, probe(captureNew, "stale request after Resume"))
	next, ok := boot.compactionHeld(id)
	a.True(ok)
	freshOp, err := boot.compactions.Get(t.Context(), next)
	a.NoError(err)
	a.NotEq(op.ID, freshOp.ID)
	a.Eq(http.StatusOK, probe(fresh, compactionEnvelope(freshOp, freshOp.Handover)))
	clk.Advance(time.Second)
	_, held := boot.compactionHeld(id)
	a.False(held)
	after, err := boot.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.EqDeep(committed, after, "Resume did not rewrite the witnessed cut")
	if dropped {
		state, err := boot.claudeHandoverState(t.Context(), op)
		a.NoError(err)
		a.Eq("dropped", state, "the dropped row is not promoted to stop or consumption evidence")
	}
	second, _ := restartKillController(t, f)
	recoverKillChild(t, f, second, id)
	secondMux, _ := captureMounted(t, second, second.captureStore, nil, nil)
	a.Eq(http.StatusServiceUnavailable, captureServe(secondMux, captureHTTPRequest(t.Context(), id, "", "stale request across second restart", true, captureNew)))
}

func TestCompactionClaudeKillIntentStoreFences(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.Labels["rafiki/executor"] = "pin"
		s.Labels[childstore.DarajaLaunchLabel] = "prior"
	}))
	snap, _ := c.st.Get(id)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$2 WHERE child_id=$1`, id, snap.Labels)
	a.NoError(err)
	rec := childstore.RecordFromSnapshot(snap)
	rec.DaemonID = c.daemonID
	_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseRelaunching, compactops.Fields{})
	a.NoError(err)
	a.Error(f.store.MarkClaudeCompactionKill(t.Context(), rec, op.ID, op.Phase), "stale phase cannot persist Kill")
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id='new-owner' WHERE child_id=$1`, id)
	a.NoError(err)
	a.Error(f.store.MarkClaudeCompactionKill(t.Context(), rec, op.ID, compactops.PhaseRelaunching), "stale owner cannot persist Kill")
	var marker string
	read := func() string {
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT coalesce(labels->>'rafiki/compaction-kill-op','') FROM conversations.child WHERE child_id=$1`, id).Scan(&marker))
		return marker
	}
	a.Empty(read())
	rec.DaemonID = "new-owner"
	a.NoError(f.store.MarkClaudeCompactionKill(t.Context(), rec, op.ID, compactops.PhaseRelaunching))
	a.Eq(op.ID, read())
	launch := rec
	launch.Labels = copyLabels(rec.Labels)
	launch.Labels[childstore.DarajaLaunchLabel] = "successor"
	launch.Labels[claudeCutOpLabel] = op.ID
	a.Error(f.store.CommitDarajaIntent(t.Context(), launch, "prior", false), "normal launch cannot displace a Kill")
	launch.Labels[childstore.ClaudeKillOpLabel] = op.ID
	a.Error(f.store.CommitDarajaIntent(t.Context(), launch, "prior", false), "explicit attempt still needs the delivering phase")
	_, err = c.compactions.Advance(t.Context(), op.ID, rec.DaemonID, compactops.PhaseRelaunching, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	launch.DaemonID = c.daemonID
	a.Error(f.store.CommitDarajaIntent(t.Context(), launch, "prior", false), "stale owner cannot consume Kill intent")
	a.Eq(op.ID, read())
	launch.DaemonID = rec.DaemonID
	a.NoError(f.store.CommitDarajaIntent(t.Context(), launch, "prior", false))
	a.Empty(read())
}

func TestCompactionClaudeCloseRetiresInterruptedExplicitResume(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires enabled candidate overlay")
	}
	a := assert.NewAborting(t)
	f, id, op := seedWitnessedClaudeRecovery(t)
	c := f.ctrl
	driveKillRecoveryOnClock(c)
	t.Cleanup(c.sched.Stop)
	_, err := c.Kill(t.Context(), id, 0, 0)
	var refusal *connectapi.ControllerError
	a.True(errors.As(err, &refusal))
	a.Eq(protocol.ErrExitedStopUnconfirmed, refusal.Code)
	witness, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseDone, witness.Phase)
	// Crash after fresh hand-over admission and before the launch CAS.
	staged := witness
	staged.ID += "-resume"
	staged, err = c.compactions.Admit(t.Context(), staged)
	a.NoError(err)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child_compaction WHERE id=$1`, staged.ID)
	})
	c.sched.Stop()
	boot, _ := restartKillController(t, f)
	recoverKillChild(t, f, boot, id)
	ids, _, err := boot.CloseAllExited(0, func(got string) bool { return got == id })
	a.NoError(err)
	a.Len(ids, 0)
	a.NoError(boot.Close(id), "direct Close does not require stop proof or an executor")
	closed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.True(closed)
	ended, err := boot.compactions.Get(t.Context(), staged.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, ended.Phase)
	done, err := boot.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseDone, done.Phase)
	a.Eq(witness.BoundaryNodeID, done.BoundaryNodeID)
}

// Pause after PostgreSQL consumed the hand-over but before the driver clears
// its in-memory hold. Cancellation at this point cannot undo the commit.
type pauseClaudeHandoverCommit struct {
	committed chan context.Context
	proceed   chan struct{}
}

type claudeHandoverCommitKey struct{}

func (p pauseClaudeHandoverCommit) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(q.SQL, "WITH current_child AS MATERIALIZED (") && strings.Contains(q.SQL, "id=$5 AND source='handover'") {
		return context.WithValue(ctx, claudeHandoverCommitKey{}, true)
	}
	return ctx
}

func (p pauseClaudeHandoverCommit) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if ctx.Value(claudeHandoverCommitKey{}) == true && q.Err == nil && q.CommandTag.RowsAffected() == 1 {
		p.committed <- ctx
		<-p.proceed
	}
}

func TestCompactionClaudeTrackedKill(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires enabled candidate overlay")
	}
	for _, contend := range []bool{false, true} {
		name := "settle-held"
		if contend {
			name = "driver-finishes"
		}
		t.Run(name, func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id, op := seedWitnessedClaudeRecovery(t)
			c := f.ctrl
			clk := driveKillRecoveryOnClock(c)
			t.Cleanup(c.sched.Stop)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			pause := pauseClaudeHandoverCommit{make(chan context.Context, 1), make(chan struct{})}
			if contend {
				config := f.pool.Config()
				config.ConnConfig.Tracer = pause
				pool, err := pgxpool.NewWithConfig(ctx, config)
				a.NoError(err)
				t.Cleanup(pool.Close)
				c.pool = pool
			}
			dir, admin := wireHostedModelPeer(t, c, f.owner, fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > argv
printf '%%s\n' "$$" > pid
printf '%%s\n' '{"type":"system","subtype":"init","session_id":%q}'
while read -r line; do :; done
`, captureNew))
			// Start the real guarded Host with the witness's session; then bind
			// its actual launch to the seeded delivering operation.
			seed, _ := c.st.Get(id)
			c.releaseCompaction(id)
			a.NoError(c.st.Update(id, func(s *childstore.Session) {
				s.Cwd = dir
				s.ExecutorSet = []string{u1ExecutorID}
				s.Labels["rafiki/executor"] = u1ExecutorID
				s.Labels["owner"] = f.owner
				delete(s.Labels, claudeCutOpLabel)
				delete(s.Labels, claudeCutHeadLabel)
			}))
			snap, _ := c.st.Get(id)
			_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET cwd=$2, labels=$3, executor_set=$4 WHERE child_id=$1`, id, dir, snap.Labels, snap.ExecutorSet)
			a.NoError(err)
			a.True(c.spawnClaims.tryClaim(id))
			_, err = c.resumeClaimed(ctx, id, "", false)
			c.spawnClaims.release(id)
			a.NoError(err)
			ch, tracked := c.cm.Get(id)
			a.True(tracked && ch.IsManagedClaudeRunner())
			waitForVaultLifecycle(t, "managed Claude init", func() bool { return ch.ClaudeInitSession() == captureNew })
			snap, _ = c.st.Get(id)
			b := bindingOf(snap)
			launch, _ := ch.ManagedLaunch()
			a.NotEq("", launch)
			a.Eq(launch, b.launch)
			pidBytes, err := os.ReadFile(filepath.Join(dir, "pid"))
			a.NoError(err)
			pid, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
			a.NoError(err)
			a.True(pid > 1)
			a.NoError(syscall.Kill(pid, 0), "guarded Claude process must be live before Kill")
			labels := copyLabels(snap.Labels)
			labels[claudeCutOpLabel], labels[claudeCutHeadLabel] = op.ID, seed.Labels[claudeCutHeadLabel]
			_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET labels=$2 WHERE child_id=$1`, id, labels)
			a.NoError(err)
			a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Labels = copyLabels(labels) }))
			c.holdCompaction(id, op.ID)

			// A Shutdown ACK can arrive before Admin's Wait/proof-pipe read.
			// Wait inside the observed query for the actual Admin receipt; do
			// not synthesize REAPED or retag proof from a different generation.
			var queries, reaped atomic.Int32
			hook := hostedQueryHook(func(qctx context.Context, req *adminpb.QueryLaunchRequest, msg *adminpb.QueryLaunchResponse) error {
				if req.GetChildId() != id || req.GetLaunchId() != b.launch {
					return fmt.Errorf("unexpected stop query: %v", req)
				}
				if queries.Add(1) == 1 {
					// Hold back the first exact observation, even if the real
					// executor already has proof. Only its later real REAPED
					// answer can confirm Kill.
					msg.Outcome = adminpb.LaunchOutcome_LAUNCH_OUTCOME_UNKNOWN
					return nil
				}
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				for msg.Outcome != adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED {
					select {
					case <-qctx.Done():
						return qctx.Err()
					case <-tick.C:
						out, err := admin.AdminServer.QueryLaunch(qctx, connect.NewRequest(req))
						if err != nil {
							return err
						}
						msg.Outcome = out.Msg.Outcome
					}
				}
				reaped.Add(1)
				return nil
			})
			admin.queryHook.Store(&hook)
			srv := connectapi.NewServer(nil)
			srv.SetChildLifecycle(connectLifecycle{c: c})
			client := mountPathSyncRoute(t, srv)
			kill := func() error {
				_, err := client.Kill(ctx, connect.NewRequest(&pb.KillRequest{ChildId: id}))
				return err
			}
			if contend {
				driverDone := make(chan struct{})
				go func() { c.driveCompaction(id, op.ID); close(driverDone) }()
				defer func() {
					select {
					case <-pause.proceed:
					default:
						close(pause.proceed)
					}
					<-driverDone
				}()
				var attempt context.Context
				select {
				case attempt = <-pause.committed:
				case <-ctx.Done():
					t.Fatal("driver never committed the hand-over")
				}
				_, held := c.compactionHeld(id)
				a.True(held)
				result := make(chan error, 1)
				go func() { result <- kill() }()
				select {
				case <-attempt.Done():
					a.ErrorIs(attempt.Err(), context.Canceled, "Kill must cancel the paused driver attempt")
				case err := <-result:
					t.Fatalf("Kill returned before driver released claim: %v", err)
				case <-ctx.Done():
					t.Fatal("Kill did not interrupt the paused driver")
				}
				a.NoError(syscall.Kill(pid, 0), "pre-claim Kill must not have stopped the process")
				close(pause.proceed)
				<-driverDone
				a.NoError(<-result)
			} else {
				a.NoError(kill())
			}
			a.ErrorIs(syscall.Kill(pid, 0), syscall.ESRCH, "Kill reported success with the managed process still live")
			_, tracked = c.cm.Get(id)
			a.False(tracked)
			a.Eq(int32(1), reaped.Load(), "success requires actual exact REAPED")
			_, held := c.compactionHeld(id)
			a.False(held, "exact-REAPED Kill must release the recovery hold")
			clk.Advance(time.Minute)
			a.Eq(int32(2), queries.Load(), "retry the unknown observation, then never probe after settlement")
			a.Eq(int32(0), admin.reaps.Load(), "Kill must not generically reap the executor slot")
			a.Eq(int32(1), admin.launches.Load(), "Kill must not automatically launch a successor")
			var marker, state string
			a.NoError(f.pool.QueryRow(ctx, `SELECT coalesce(labels->>'rafiki/compaction-kill-op',''), i.state
				FROM conversations.child JOIN conversations.agent_inbox i USING(child_id) WHERE child_id=$1 AND i.id=$2`, id, op.ID).Scan(&marker, &state))
			a.Empty(marker)
			a.Eq("consumed", state)
			done, err := c.compactions.Get(ctx, op.ID)
			a.NoError(err)
			a.Eq(compactops.PhaseDone, done.Phase)
			a.NotEq("", done.BoundaryNodeID)

			argv := filepath.Join(dir, "argv")
			a.NoError(os.Remove(argv))
			_, err = c.Resume(ctx, id, "")
			a.NoError(err, "ordinary Resume must not be held by a settled Kill")
			waitForVaultLifecycle(t, "ordinary Resume argv", func() bool {
				runner, ok := c.cm.Get(id)
				return ok && runner != ch && runner.ClaudeInitSession() == captureNew
			})
			args, err := os.ReadFile(argv)
			a.NoError(err)
			a.StrContains(string(args), "--resume\n"+captureNew+"\n")
			a.Eq(int32(2), admin.launches.Load())
			admin.queryHook.Store(nil)
			a.NoError(kill(), "retire the resumed test Host before tearing down its relay")
		})
	}
}
