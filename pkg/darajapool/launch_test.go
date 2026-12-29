// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	adminpb "go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/upgradeconn"

	"github.com/multigres/testkit/assert"
)

// fakeAdminClient is a minimal adminpbconnect.AdminServiceClient. launchFn is
// called synchronously by Launch itself; a test that wants the reverse dial
// to actually happen calls pool.installLive-equivalent (via a real
// connectFakeDaraja daraja) or fires OnConnect directly, from inside launchFn
// or from a separate goroutine, depending on what it's testing. statusFn is
// what the launch wait's 1s Status poll gets; nil means the fake predates the
// RPC and answers an error, the old-executor shape.
type fakeAdminClient struct {
	launchFn func(context.Context, *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error)
	statusFn func(context.Context, *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error)
	reapFn   func(context.Context, *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error)
}

func (f *fakeAdminClient) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	return f.launchFn(ctx, req)
}

func (f *fakeAdminClient) Status(ctx context.Context, req *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error) {
	if f.statusFn == nil {
		return nil, errors.New("fakeAdminClient: Status not implemented")
	}
	return f.statusFn(ctx, req)
}

func (f *fakeAdminClient) QueryLaunch(context.Context, *connect.Request[adminpb.QueryLaunchRequest]) (*connect.Response[adminpb.QueryLaunchResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, nil)
}

func (f *fakeAdminClient) ReapLaunch(context.Context, *connect.Request[adminpb.ReapLaunchRequest]) (*connect.Response[adminpb.ReapResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, nil)
}

func (f *fakeAdminClient) Reap(ctx context.Context, req *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error) {
	if f.reapFn == nil {
		return nil, errors.New("fakeAdminClient: Reap not implemented")
	}
	return f.reapFn(ctx, req)
}

func (f *fakeAdminClient) ListClaudeTools(context.Context, *connect.Request[adminpb.ListClaudeToolsRequest]) (*connect.Response[adminpb.ListClaudeToolsResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, nil)
}

// fakeExecPool implements adminLauncher, handing back a fixed client for any
// executor ID.
type fakeExecPool struct {
	client adminpbconnect.AdminServiceClient
	err    error
}

func (f *fakeExecPool) AdminClientFor(executorID string) (adminpbconnect.AdminServiceClient, error) {
	return f.client, f.err
}

func validSpec() *darajapb.ChildSpec {
	return &darajapb.ChildSpec{
		Kind:   darajapb.Kind_KIND_CLAUDE,
		Claude: &darajapb.ClaudeParams{Model: "claude-sonnet-5"},
	}
}

func TestLaunchReturnsPidPgidOnceTheReverseDialArrives(t *testing.T) {
	c := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)

	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			if req.Msg.GetChildId() == "" || req.Msg.GetTicket() == "" || req.Msg.GetDialAddr() == "" {
				t.Errorf("launch request missing a required field: %+v", req.Msg)
			}
			// Simulate the daraja's reverse dial completing right after the
			// executor accepts the launch — installLive is what a real
			// connection does, by installing the exact ticket digest.
			installTestLaunch(t, pool, req.Msg.GetTicket())
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 4242, Pgid: 4242}), nil
		},
	}}

	result, err := Launch(context.Background(), LaunchParams{
		ExecPool:   execPool,
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Cwd:        "/tmp",
		Spec:       validSpec(),
		Timeout:    2 * time.Second,
	})
	c.NoError(err, "Launch")
	c.False(result.Pid != 4242 || result.Pgid != 4242, "got %+v, want Pid=4242 Pgid=4242", result)
}

func TestLaunchTimesOutAndEvictsIfNoReverseDialArrives(t *testing.T) {
	c := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)

	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			// Never fires OnConnect — the daraja "never dials back".
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 1, Pgid: 1}), nil
		},
	}}

	start := time.Now()
	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   execPool,
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Cwd:        "/tmp",
		Spec:       validSpec(),
		Timeout:    100 * time.Millisecond,
	})
	elapsed := time.Since(start)
	c.Error(err, "want a timeout error, got nil")
	c.StrContains(err.Error(), "did not connect within", "want a timeout-shaped error, got: %v", err)
	c.LessOrEqual(time.Second, elapsed, "took")
}

// A connect timeout must say WHAT it saw, not just that nothing dialled: "did
// not connect" is the same sentence for a daraja that never started, one that
// died unseen, and one that is running but cannot reach this daemon. Without
// the last Status poll in the error, a claude spawn that never comes up is
// undiagnosable from the message.
func TestLaunchTimeoutNamesWhatTheLastStatusPollSaw(t *testing.T) {
	c := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)

	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 1, Pgid: 1}), nil
		},
		statusFn: func(ctx context.Context, req *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error) {
			return connect.NewResponse(&adminpb.StatusResponse{Known: true, Running: true}), nil
		},
	}}

	// Longer than one statusPollInterval so the poll actually runs before the
	// timeout fires; the point is the message, not the speed.
	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   execPool,
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Cwd:        "/tmp",
		Spec:       validSpec(),
		Timeout:    statusPollInterval + 200*time.Millisecond,
	})
	c.Require().Error(err, "want a timeout error, got nil")
	c.StrContains(err.Error(), "did not connect within", "timeout shape")
	c.StrContains(err.Error(), "running but never dialled back",
		"the timeout must carry what the last Status poll saw, got: %v", err)
}

// describeStatus is the timeout error's parenthetical. Each shape must read
// differently, and an executor that never answered must add nothing rather
// than assert a fault it cannot see.
func TestDescribeStatus(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq("", describeStatus(nil), "no answer must add nothing")
	c.StrContains(describeStatus(&adminpb.StatusResponse{Known: true, Running: true}),
		"never dialled back", "known and running")
	code := int32(7)
	c.StrContains(describeStatus(&adminpb.StatusResponse{Known: true, Running: false, ExitCode: &code, StderrTail: "boom"}),
		"boom", "a known dead daraja must carry its stderr tail")
	c.StrContains(describeStatus(&adminpb.StatusResponse{Known: false}),
		"never reported a daraja", "an executor with no record of the child")
}

// TestLaunchUnregistersItsOnConnectCallback proves Launch's one-shot
// registration does not accumulate: without unsubscribing, every claude spawn
// registers one closure on Pool.onConnect that lives forever after firing,
// growing the list by one per spawn and costing every SUBSEQUENT daraja
// connect one dead call per prior spawn — see the KNOWN, ACCEPTED LEAK note
// launch.go used to carry. Covers both exit paths: a successful connect and a
// timeout.
func TestLaunchUnregistersItsOnConnectCallback(t *testing.T) {
	reg := NewRegistry()
	pool := New(reg)

	connecting := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			installTestLaunch(t, pool, req.Msg.GetTicket())
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 1, Pgid: 1}), nil
		},
	}}
	timingOut := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 1, Pgid: 1}), nil
		},
	}}

	for i, execPool := range []*fakeExecPool{connecting, connecting, timingOut, connecting} {
		if _, err := Launch(context.Background(), LaunchParams{
			ExecPool:   execPool,
			Pool:       pool,
			Registry:   reg,
			DialAddr:   "/tmp/whatever.sock",
			ExecutorID: "exec-1",
			ChildID:    "c1",
			Cwd:        "/tmp",
			Spec:       validSpec(),
			Timeout:    100 * time.Millisecond,
		}); err != nil && execPool != timingOut {
			t.Fatalf("Launch #%d: %v", i, err)
		}
	}

	pool.onConnectMu.Lock()
	got := len(pool.onConnect)
	pool.onConnectMu.Unlock()
	assert.NewAborting(t).Eq(0, got, "Pool.onConnect holds")
}

func TestLaunchRejectsASpecWithNoClaudeParams(t *testing.T) {
	reg := NewRegistry()
	pool := New(reg)
	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   &fakeExecPool{},
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Spec:       &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE},
	})
	assert.NewAborting(t).Error(err, "want an error for a spec with no Claude params")
}

// A SCRIPT spec is the second valid launch payload: the executor resolves the
// script from its synced cache and Launch ships the params to it. The empty
// ScriptParams message (a kind without either variant) stays refused.
func TestLaunchAcceptsAScriptSpec(t *testing.T) {
	c := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)
	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   &fakeExecPool{err: errors.New("no admin client")},
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Spec: &darajapb.ChildSpec{
			Kind:   darajapb.Kind_KIND_SCRIPT,
			Script: &darajapb.ScriptParams{Repo: "local", Script: "driver"},
		},
	})
	// The fake pool refuses every admin client, so Launch fails there — the
	// assertion is only that the spec VALIDATED: the failure is the fake's,
	// not Launch's payload check.
	c.False(err == nil || !strings.Contains(err.Error(), "no admin client"), "a script spec must pass Launch's payload check (the fake pool refuses next), got: %v", err)

	_, err = Launch(context.Background(), LaunchParams{
		ExecPool: &fakeExecPool{}, Pool: pool, Registry: reg,
		DialAddr: "/tmp/whatever.sock", ExecutorID: "exec-1", ChildID: "c2",
		Spec: &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_SCRIPT},
	})
	c.False(err == nil || !strings.Contains(err.Error(), "requires spec"), "an empty script spec must still be refused, got: %v", err)
}

func TestLaunchPropagatesAdminClientForFailure(t *testing.T) {
	reg := NewRegistry()
	pool := New(reg)
	wantErr := errors.New("no admin client")
	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   &fakeExecPool{err: wantErr},
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Spec:       validSpec(),
	})
	assert.NewAborting(t).False(err == nil || !errors.Is(err, wantErr), "want an error wrapping %v, got %v", wantErr, err)
}

// The fail-fast arm: a daraja that exits before its reverse dial arrives must
// end the launch wait at ONCE with its exit code and stderr tail — not burn
// the whole timeout on a machine that will never dial back. The timeout here
// is deliberately far beyond the ~2s ceiling, so only the Status poll can be
// what ended the wait.
func TestLaunchFailsFastWhenDarajaExits(t *testing.T) {
	c := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)
	tail := "daraja: connect failed: dial 127.0.0.1:1: connection refused"

	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			// Never fires OnConnect — the daraja is alive at launch and dies
			// before dialling back.
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 9, Pgid: 9}), nil
		},
		statusFn: func(ctx context.Context, req *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error) {
			code := int32(3)
			return connect.NewResponse(&adminpb.StatusResponse{
				Known: true, Running: false, ExitCode: &code, StderrTail: tail,
			}), nil
		},
	}}

	start := time.Now()
	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   execPool,
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Cwd:        "/tmp",
		Spec:       validSpec(),
		Timeout:    30 * time.Second,
	})
	elapsed := time.Since(start)
	c.Error(err, "want the exited-before-connecting error, got nil")
	c.StrContains(err.Error(), "exited (code 3) before connecting", "error")
	c.StrContains(err.Error(), tail, "the stderr tail must ride the error")
	c.LessOrEqual(2*time.Second, elapsed, "Launch returned after")
}

// An executor that predates the Status RPC answers Unimplemented. That must
// be "keep waiting", not failure: the wait runs out its timeout exactly as it
// did before the poll existed, and the error is the timeout-shaped one.
func TestLaunchStatusUnimplementedKeepsWaiting(t *testing.T) {
	reg := NewRegistry()
	pool := New(reg)

	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 9, Pgid: 9}), nil
		},
		statusFn: func(ctx context.Context, req *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error) {
			return nil, connect.NewError(connect.CodeUnimplemented, errors.New("unknown method Status"))
		},
	}}

	_, err := Launch(context.Background(), LaunchParams{
		ExecPool:   execPool,
		Pool:       pool,
		Registry:   reg,
		DialAddr:   "/tmp/whatever.sock",
		ExecutorID: "exec-1",
		ChildID:    "c1",
		Cwd:        "/tmp",
		Spec:       validSpec(),
		// Two Status polls land inside this window (1s, 2s), both refused;
		// the wait must outlive them and end on the timeout arm.
		Timeout: 2500 * time.Millisecond,
	})
	c := assert.NewAborting(t)
	c.Error(err, "want the timeout error, got nil")
	c.StrContains(err.Error(), "did not connect within", "an Unimplemented Status must not end the wait, got: %v", err)
	c.False(strings.Contains(err.Error(), "exited"), "the fail-fast error leaked through an Unimplemented poll: %v", err)
}

// countingHandler counts slog records by message, so a test can pin "logged
// once" without parsing formatted output.
type countingHandler struct {
	mu     sync.Mutex
	counts map[string]int
}

func newCountingHandler() *countingHandler { return &countingHandler{counts: map[string]int{}} }

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *countingHandler) WithGroup(string) slog.Handler            { return h }

func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.counts[r.Message]++
	h.mu.Unlock()
	return nil
}

func (h *countingHandler) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[msg]
}

// A refused Status poll is reported ONCE per wait, not once per tick: two
// Unimplemented polls inside one wait must produce exactly one warning.
func TestLaunchStatusErrorIsLoggedOncePerWait(t *testing.T) {
	h := newCountingHandler()
	old := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(old) })

	reg := NewRegistry()
	pool := New(reg)
	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 9, Pgid: 9}), nil
		},
		statusFn: func(ctx context.Context, req *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error) {
			return nil, connect.NewError(connect.CodeUnimplemented, errors.New("unknown method Status"))
		},
	}}

	_, err := Launch(context.Background(), LaunchParams{
		ExecPool: execPool, Pool: pool, Registry: reg,
		DialAddr: "/tmp/whatever.sock", ExecutorID: "exec-1", ChildID: "c1",
		Cwd: "/tmp", Spec: validSpec(),
		Timeout: 2500 * time.Millisecond, // two polls, both refused
	})
	c := assert.NewAborting(t)
	c.Error(err, "want the timeout error")
	c.Eq(1, h.count("daraja launch: Status poll failed; waiting on the connect signal"), "Status failure warnings")
}

// A daraja the executor still tracks but that is not connected to this daemon
// is an orphan; Launch reaps it and launches once more.
func TestLaunchReapsAnOrphanedHostAndRelaunches(t *testing.T) {
	c := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)

	var launches, reaps int
	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			launches++
			if reaps == 0 {
				return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("child c1 is already hosted here"))
			}
			installTestLaunch(t, pool, req.Msg.GetTicket())
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: 7, Pgid: 7}), nil
		},
		reapFn: func(ctx context.Context, req *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error) {
			reaps++
			c.Eq("c1", req.Msg.GetChildId(), "reaped child")
			return connect.NewResponse(&adminpb.ReapResponse{Reaped: true}), nil
		},
	}}

	result, err := Launch(context.Background(), LaunchParams{
		ExecPool: execPool, Pool: pool, Registry: reg, DialAddr: "/tmp/whatever.sock",
		ExecutorID: "exec-1", ChildID: "c1", Cwd: "/tmp", Spec: validSpec(), Timeout: 2 * time.Second,
	})
	c.NoError(err, "Launch")
	c.Eq(int32(7), result.Pid, "pid")
	c.Eq(2, launches, "launch attempts")
	c.Eq(1, reaps, "reaps")
}

// A daraja that IS connected to this daemon is a live child: reaping it would
// kill work in progress, so the refusal stands.
func TestLaunchRefusesWhenTheHostIsConnected(t *testing.T) {
	c := assert.NewAborting(t)
	pool, childID, teardown := connectFakeDaraja(t, stubDaraja{})
	defer teardown()

	execPool := &fakeExecPool{client: &fakeAdminClient{
		launchFn: func(context.Context, *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("already hosted here"))
		},
		reapFn: func(context.Context, *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error) {
			t.Error("Reap called for a connected host")
			return connect.NewResponse(&adminpb.ReapResponse{}), nil
		},
	}}

	_, err := Launch(context.Background(), LaunchParams{
		ExecPool: execPool, Pool: pool, Registry: pool.Reg(), DialAddr: "/tmp/whatever.sock",
		ExecutorID: "exec-1", ChildID: childID, Cwd: "/tmp", Spec: validSpec(), Timeout: time.Second,
	})
	c.Error(err, "want the refusal")
	c.Eq(connect.CodeAlreadyExists, connect.CodeOf(err), "code")
}

func TestManagedLaunchWaitsForMatchingConnect(t *testing.T) {
	for _, name := range []string{"foreign-notification", "displaced-before-wake"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ck := assert.NewAborting(t)
				reg := NewRegistry()
				pool := New(reg)
				const id = "c1"
				old, err := reg.MintTicket(id)
				ck.NoError(err)
				oldIdentity, _, err := reg.rotate(upgradeconn.SchemeTicket, old, id)
				ck.NoError(err)
				foreign := &liveConn{digest: oldIdentity.digest, done: make(chan struct{})}
				var matching *liveConn
				var announced bool
				execPool := &fakeExecPool{client: &fakeAdminClient{
					launchFn: func(_ context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
						matching = &liveConn{digest: sha256.Sum256([]byte(req.Msg.GetTicket())), done: make(chan struct{})}
						if name == "foreign-notification" {
							ck.True(pool.installLive(oldIdentity, foreign, nil))
							// Model a matching install whose OnConnect fanout has
							// not fired yet. Only a wrongly queued foreign signal
							// can complete Launch before the fanout below.
							pool.conns[id] = matching
						} else {
							pool.conns[id] = matching
							pool.FireConnect(id)
							// A queued notification can outlive the connection
							// it announced. On wake the current peer is foreign.
							ck.True(pool.installLive(oldIdentity, foreign, nil))
						}
						return connect.NewResponse(&adminpb.LaunchResponse{Pid: 42}), nil
					},
					statusFn: func(context.Context, *connect.Request[adminpb.StatusRequest]) (*connect.Response[adminpb.StatusResponse], error) {
						pool.conns[id] = &liveConn{digest: matching.digest, done: make(chan struct{})}
						announced = true
						pool.FireConnect(id)
						return connect.NewResponse(&adminpb.StatusResponse{Known: true, Running: true}), nil
					},
				}}
				result, err := Launch(t.Context(), LaunchParams{ExecPool: execPool, Pool: pool, Registry: reg,
					DialAddr: "/tmp/unused.sock", ExecutorID: "exec-1", ChildID: id, Spec: validSpec(),
					Timeout: 3 * statusPollInterval, ManagedRelaunch: true})
				ck.NoError(err)
				ck.True(announced, "Launch returned before the matching connection was announced")
				ck.Eq(int32(42), result.Pid)
			})
		})
	}
}

func installTestLaunch(t *testing.T, pool *Pool, ticket string) {
	t.Helper()
	ck := assert.NewAborting(t)
	identity, _, err := pool.reg.rotate(upgradeconn.SchemeTicket, ticket, "")
	ck.NoError(err)
	ck.True(pool.installLive(identity, &liveConn{childID: identity.childID, digest: identity.digest, done: make(chan struct{})}, nil))
}

func TestLaunchRequiresTerminalPredecessorDoesNotReapByChild(t *testing.T) {
	c := assert.NewAborting(t)
	pool := New(NewRegistry())
	const launchID = "e1a9752b-4008-43a0-94d8-dda1ceeebaa1"
	var committed [sha256.Size]byte
	launches := 0
	client := &fakeAdminClient{
		launchFn: func(_ context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			launches++
			c.Eq(launchID, req.Msg.GetLaunchId())
			c.Eq(sha256.Sum256([]byte(req.Msg.GetTicket())), committed, "intent must already be committed")
			return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("predecessor remains"))
		},
		reapFn: func(context.Context, *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error) {
			t.Error("non-exact Reap must not run")
			return connect.NewResponse(&adminpb.ReapResponse{}), nil
		},
	}
	_, err := Launch(t.Context(), LaunchParams{
		ExecPool: &fakeExecPool{client: client}, Pool: pool, Registry: pool.Reg(), DialAddr: "/tmp/unused", ExecutorID: "exec-1", ChildID: "c1", Spec: validSpec(), LaunchID: launchID, RequireTerminalPredecessor: true,
		BeforeLaunch: func(_ context.Context, digest [sha256.Size]byte) error { committed = digest; return nil },
	})
	c.Eq(connect.CodeAlreadyExists, connect.CodeOf(err))
	c.Eq(1, launches)
}
