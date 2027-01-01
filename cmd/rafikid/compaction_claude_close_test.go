// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/execpool"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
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
	for _, tc := range []struct {
		name      string
		phase     compactops.Phase
		confirmed bool
	}{{"delivering", compactops.PhaseDelivering, false}, {"done", compactops.PhaseDone, false}, {"confirmed", compactops.PhaseDelivering, true}} {
		phase := tc.phase
		t.Run(tc.name, func(t *testing.T) {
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
				if tc.confirmed {
					s.Labels["rafiki/daraja-exit-confirmed"] = "true"
				}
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
			a.NoError(c.st.Update(id, func(s *childstore.Session) {
				s.SessionID = captureOld
				s.Labels[childstore.DarajaLaunchLabel] = uuid.NewString()
				delete(s.Labels, "rafiki/daraja-exit-confirmed")
			}))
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
			currentPhase := compactops.PhaseCancelled
			if phase == compactops.PhaseDone {
				currentPhase = phase
			}
			_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, currentPhase, compactops.PhaseFailed, compactops.Fields{})
			a.True(errors.Is(err, compactops.ErrPhase))
			a.Eq(protocol.ErrNotFound, rpcreason.Reason(closeChild(t.Context())), "repeat is already gone")
			beforeRetry, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			unconfirmed, err := f.store.CloseClaudeRecovery(t.Context(), id, c.daemonID, op.ID)
			a.NoError(err, "durable retry after a lost commit acknowledgment")
			a.Eq(!tc.confirmed, unconfirmed)
			_, known := c.st.Get(id)
			_, held := c.compactionHeld(id)
			a.False(known)
			a.False(held)
			var closed, stopConfirmed bool
			var status, session, signal, durableLaunch string
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT closed_at IS NOT NULL,status,session_id,
    COALESCE(labels->>'rafiki/daraja-exit-confirmed'='true',false),COALESCE(exit_signal,''),labels->>($2::text) FROM conversations.child WHERE child_id=$1`, id, childstore.DarajaLaunchLabel).Scan(&closed, &status, &session, &stopConfirmed, &signal, &durableLaunch))
			a.True(closed)
			a.Eq(string(protocol.StatusExited), status)
			a.Eq(captureNew, session)
			a.Eq(tc.confirmed, stopConfirmed)
			a.Eq(launch, durableLaunch)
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
			a.Eq(!tc.confirmed, strings.Contains(got.Error, "stop unconfirmed"))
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
			wantWarnings := 1
			if tc.confirmed {
				wantWarnings = 0
			}
			a.Eq(wantWarnings, warnings)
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
}

func seedCloseRecovery(t *testing.T) (*forkFixture, string, compactops.Op) {
	t.Helper()
	if !claudeCompactionAvailable {
		t.Skip("requires enabled candidate overlay")
	}
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.Labels["rafiki/executor"] = "disconnected-pin"
		s.Labels[childstore.DarajaLaunchLabel] = uuid.NewString()
		s.Labels[claudeCutOpLabel] = op.ID
		s.SessionID = captureNew
	}))
	snap, _ := c.st.Get(id)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$2,session_id=$3 WHERE child_id=$1`, id, snap.Labels, snap.SessionID)
	a.NoError(err)
	c.holdCompaction(id, op.ID)
	a.True(c.recoverClaudeCompaction(t.Context(), childstore.RecordFromSnapshot(snap), ownedByMe))
	c.cancelTimer("compact:" + op.ID)
	return f, id, op
}

func TestCompactionClaudeCloseCLIWithDisconnectedExecutor(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := seedCloseRecovery(t)
	c := f.ctrl
	// An in-flight cut would normally enter witness reconciliation, which
	// cannot even resolve a witness spec from this boot placeholder.
	_, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	srv := connectapi.NewServer(nil)
	srv.SetChildLifecycle(connectLifecycle{c: c})
	srv.SetChildLister(c)
	client := mountPathSyncRoute(t, srv)
	get, err := client.GetChild(t.Context(), connect.NewRequest(&pb.GetChildRequest{ChildId: id}))
	a.NoError(err)
	a.Eq(string(protocol.StatusCompacting), get.Msg.GetChild().GetStatus())
	snap, _ := c.st.Get(id)
	a.Eq(protocol.StatusExited, snap.Status)
	_, err = client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
	a.Eq(protocol.ErrExitedStopUnconfirmed, rpcreason.Reason(err), "Kill is still an error")
	c.schedGate.mu.Lock()
	c.schedGate.open = true
	c.schedGate.mu.Unlock()
	c.driveCompaction(id, op.ID)
	_, held := c.compactionHeld(id)
	a.True(held, "a subsequent driver tick must not cancel recovery as killed")

	// The guarded CLI test peer executes the normal Cobra command on the
	// real UDS mount; neither process runs a rafikid executable.
	sock := filepath.Join(testSocketDir(t), "close.sock")
	ln, err := serveConnectUDS(t.Context(), srv, nil, newStreamRegistry(), nil, sock, nil)
	a.NoError(err)
	t.Cleanup(func() { _ = ln.Close() })
	//nolint:staticcheck // SA1019: the test runs where it was built and needs that toolchain, not the one on PATH.
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	cmd := exec.CommandContext(t.Context(), goBin, "test", "-count=1", "-v", "../rafiki", "-run", "^TestCloseRecoveryMountedRoutePeer$")
	cmd.Env = []string{"HOME=" + os.Getenv("HOME"), "TMPDIR=/tmp", "PATH=" + os.Getenv("PATH"), "RAFIKI_TEST_CLOSE_SOCKET=" + sock, "RAFIKI_TEST_CLOSE_CHILD=" + id}
	// Keep the peer isolated while preserving the parent's toolchain and offline build settings.
	for _, key := range []string{
		"GOTOOLCHAIN", "GOFLAGS", "GOMODCACHE", "GOCACHE", "GOPROXY", "GOSUMDB", "GOENV", "GOPATH", "GOROOT", "CGO_ENABLED",
		"XDG_CACHE_HOME", "XDG_CONFIG_HOME", "XDG_CONFIG_DIRS", "XDG_DATA_HOME", "XDG_DATA_DIRS", "XDG_RUNTIME_DIR", "XDG_STATE_HOME",
	} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	out, err := cmd.CombinedOutput()
	a.NoError(err, string(out))
	a.StrContains(string(out), "--- PASS: TestCloseRecoveryMountedRoutePeer")
	closed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.True(closed)
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
	a.StrContains(got.Error, "stop unconfirmed")
}

type closeAckLoss struct {
	*childstoredb.Store
	lost error
}

func (s *closeAckLoss) CloseClaudeRecovery(ctx context.Context, id, daemon, op string) (bool, error) {
	u, err := s.Store.CloseClaudeRecovery(ctx, id, daemon, op)
	if err == nil && s.lost != nil {
		err, s.lost = s.lost, nil
	}
	return u, err
}

func TestCompactionClaudeCloseLostAckThenDriverTick(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := seedCloseRecovery(t)
	c := f.ctrl
	lost := errors.New("lost commit reply")
	c.children = &closeAckLoss{Store: f.store, lost: lost}
	calls := 0
	c.compactMu.Lock()
	cr := &claudeCompactionRun{deferredExit: func() { calls++ }}
	c.compactRuns[id].claude = cr
	c.compactMu.Unlock()
	a.True(errors.Is(c.Close(id), lost))
	a.Eq(0, calls, "no exit tail without commit acknowledgment")
	before, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.StrContains(before.Error, "stop unconfirmed")
	c.schedGate.mu.Lock()
	c.schedGate.open = true
	c.schedGate.mu.Unlock()
	var logs bytes.Buffer
	prior := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	func() { defer slog.SetDefault(prior); c.driveCompaction(id, op.ID) }()
	a.False(strings.Contains(logs.String(), "ownership lost"))
	_, held := c.compactionHeld(id)
	a.True(held, "the driver must leave the retry and exit tail intact")
	// CLI and switch may retry via Kill first, even though Close committed.
	c.cancelTimer("compact:" + op.ID)
	srv := connectapi.NewServer(nil)
	srv.SetChildLifecycle(connectLifecycle{c: c})
	client := mountPathSyncRoute(t, srv)
	_, err = client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
	a.Eq(protocol.ErrChildExited, rpcreason.Reason(err))
	a.Eq(0, calls, "Kill retry is not authority to consume Close's exit tail")
	_, err = client.Close(t.Context(), connect.NewRequest(&pb.CloseRequest{ChildId: id}))
	a.NoError(err)
	a.Eq(1, calls)
	a.Error(c.Close(id))
	a.Eq(1, calls)
	after, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.EqDeep(before, after, "Close retry preserves the diagnostic exactly")
}

type closeBlockingOpRead struct {
	compactops.Store
	entered, cancelled chan struct{}
}

func (s *closeBlockingOpRead) Get(ctx context.Context, _ string) (compactops.Op, error) {
	close(s.entered)
	<-ctx.Done()
	close(s.cancelled)
	return compactops.Op{}, ctx.Err()
}

func TestCompactionClaudeCloseCancelsActiveDriverAndTakesClaim(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := seedCloseRecovery(t)
	c := f.ctrl
	c.schedGate.mu.Lock()
	c.schedGate.open = true
	c.schedGate.mu.Unlock()
	probe := &closeBlockingOpRead{Store: c.compactions, entered: make(chan struct{}), cancelled: make(chan struct{})}
	c.compactions = probe
	finished := make(chan struct{})
	go func() { defer close(finished); c.driveCompaction(id, op.ID) }()
	select {
	case <-probe.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("driver did not reach operation read")
	}
	a.NoError(c.Close(id))
	select {
	case <-probe.cancelled:
	default:
		t.Fatal("Close did not cancel the active attempt")
	}
	<-finished
	closed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.True(closed)
}

func TestCompactionClaudeCloseAllSkipsRecoveryHold(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := seedCloseRecovery(t)
	c := f.ctrl
	other := "c_" + uuid.NewString()
	c.st.Insert(&childstore.Session{ChildID: other, Kind: protocol.KindClaude, Status: protocol.StatusExited, StartedAt: time.Now(), Labels: map[string]string{"rafiki/daemon": c.daemonID}})
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id=$1`, other)
	})
	closed, _, err := c.CloseAllExited(0, func(candidate string) bool { return candidate == id || candidate == other })
	a.NoError(err)
	a.EqDeep([]string{other}, closed)
	got, held := c.compactionHeld(id)
	a.True(held)
	a.Eq(op.ID, got)
	isClosed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.False(isClosed)
	a.NoError(c.Close(id))
}

type closeSettleRecorder struct{ rows []inbox.Inbound }

func (r *closeSettleRecorder) Accept(_ context.Context, in inbox.Inbound) (string, error) {
	if in.Source == subagentEventSource {
		r.rows = append(r.rows, in)
	}
	return uuid.NewString(), nil
}

type closeWorkspaceRecorder struct {
	executorPool
	releases chan [2]string
}

func (r *closeWorkspaceRecorder) Release(_ context.Context, executor, workspace string) error {
	r.releases <- [2]string{executor, workspace}
	return nil
}

func TestCompactionClaudeCloseRunsSameDaemonDeferredExit(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires enabled candidate overlay")
	}
	a := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	c, id, pool := f.c, f.id, f.vault.pool
	snap := f.snapshot()
	parent := "c_" + uuid.NewString()
	c.st.Insert(&childstore.Session{ChildID: parent, Kind: protocol.KindFundi, Status: protocol.StatusIdle, OwnerUserID: snap.OwnerUserID})
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.Labels["rafiki/parent"] = parent
		s.Labels["rafiki/workspace"] = "close-tail-workspace"
	}))
	c.compactions = compactopsdb.New(pool)
	op, err := c.compactions.Admit(t.Context(), compactops.Op{ChildID: id, OwnerUserID: snap.OwnerUserID, DaemonID: c.daemonID, ChildKind: protocol.KindClaude, Handover: "test", HandoverSource: "text"})
	a.NoError(err)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM conversations.child_compaction WHERE id=$1`, op.ID)
	})
	c.holdCompaction(id, op.ID)
	runner, live := c.cm.Get(id)
	a.True(live)
	c.compactMu.Lock()
	cr := &claudeCompactionRun{retiring: runner}
	c.compactRuns[id].claude = cr
	c.compactMu.Unlock()
	_, err = f.client.Close(t.Context(), connect.NewRequest(&pb.CloseRequest{ChildId: id}))
	a.Eq(protocol.ErrNotExited, rpcreason.Reason(err), "live held wrapper cannot be stopped by Close")
	_, terminal := runner.ManagedLaunch()
	a.Empty(terminal)
	_, err = runner.Shutdown(3*time.Second, 3*time.Second)
	a.NoError(err)
	a.True(waitForChildRemoval(c.cm, id, 3*time.Second))
	c.cancelTimer("compact:" + op.ID)
	c.compactMu.Lock()
	deferred := cr.deferredExit != nil
	c.compactMu.Unlock()
	a.True(deferred, "real retiring wrapper exit deferred the tail")

	// Use the real exact proof and durable task fence, which intentionally
	// will not orphan assignments on wrapper exit alone. Then model the
	// parked retry before any replacement is installed.
	stopped := f.snapshot()
	a.True(c.spawnClaims.tryClaimStopped(id))
	func() {
		defer c.spawnClaims.release(id)
		a.NoError(c.stopClaudeExactClaimed(t.Context(), stopped, nil))
		a.NoError(c.markClaudeCutStop(t.Context(), stopped))
	}()
	op, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseRelaunching, compactops.Fields{})
	a.NoError(err)
	c.scheduleCompaction(id, op.ID, time.Hour)
	db := tasksdb.NewPostgresStore(pool)
	c.tasks = db
	ledger := tasks.Ledger{OwnerUserID: snap.OwnerUserID, Scope: "projects.close_tail"}
	_, err = db.Add(t.Context(), ledger, "", []tasks.NewTask{{Name: "unfinished", Content: "assigned"}})
	a.NoError(err)
	_, err = db.Claim(t.Context(), ledger, "unfinished", id)
	a.NoError(err)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM conversations.tasks WHERE owner_user_id=$1`, snap.OwnerUserID)
	})
	ref := &closeSettleRecorder{}
	c.evbuf = eventbuf.New(eventbuf.Config{Debounce: time.Hour}, clock.NewFakeClock(time.Now()))
	c.evbuf.SetAccepter(ref)
	release := &closeWorkspaceRecorder{executorPool: c.execPool, releases: make(chan [2]string, 4)}
	c.execPool = release
	f.vault.putToken(t, id, time.Now().Add(time.Hour))
	a.NoError(c.Close(id))
	a.Len(ref.rows, 1)
	a.Eq(parent, ref.rows[0].ChildID)
	a.StrContains(ref.rows[0].Text, id)
	rows, err := db.List(t.Context(), tasks.ListFilter{Ledger: &ledger})
	a.NoError(err)
	a.Len(rows, 1)
	a.Empty(rows[0].Assignee, "claimed exit sweep released the assignment")
	select {
	case got := <-release.releases:
		a.Eq([2]string{bindingOf(snap).executor, "close-tail-workspace"}, got)
	case <-time.After(3 * time.Second):
		t.Fatal("exit tail did not release workspace")
	}
	a.True(f.vault.revoked(t, id))
	_, _, revokes := f.vault.fv.counts()
	a.Eq(1, revokes)
	a.Error(c.Close(id))
	c.driveCompaction(id, op.ID)
	a.Len(ref.rows, 1)
	select {
	case <-release.releases:
		t.Fatal("duplicate workspace release")
	default:
	}
}

func TestCompactionClaudeCloseStaleDriverLeavesSuccessorHold(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := seedCloseRecovery(t)
	c := f.ctrl
	c.schedGate.mu.Lock()
	c.schedGate.open = true
	c.schedGate.mu.Unlock()
	// The stale queued callback arrives after the hold was replaced. Its
	// nonexistent operation must not make the driver release the current hold.
	c.driveCompaction(id, "superseded-operation")
	current, held := c.compactionHeld(id)
	a.True(held)
	a.Eq(op.ID, current)
	a.NoError(c.Close(id))
}
