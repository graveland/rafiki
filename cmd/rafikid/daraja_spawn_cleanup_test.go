// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestDarajaSpawnCancellationReapsLaunchedProcess(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	root := t.TempDir()
	bin := filepath.Join(root, "test-daraja")
	ck.NoError(os.WriteFile(bin, []byte("#!/bin/sh\nexec /bin/sleep 60\n"), 0700))
	kinds := []string{"claude"}
	admin := executor.NewAdminServer(executor.AdminOptions{SelfBinary: bin, LaunchKinds: kinds, SocketDir: root})
	t.Cleanup(admin.Close)
	execServer := executor.NewServer(executor.Options{Root: root, LaunchKinds: kinds, NoLSP: true})
	t.Cleanup(func() { _ = execServer.Close() })
	reg := darajapool.NewRegistry()
	remote := darajapool.New(reg)
	ctrl.WireDaraja(remote, reg, "127.0.0.1:1")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	hooks := &cancelAfterDarajaLaunch{AdminServer: admin, pool: remote, cancel: cancel, started: make(chan string, 1)}
	mux := http.NewServeMux()
	mux.Handle(adminpbconnect.NewAdminServiceHandler(hooks))
	mux.Handle(executorpbconnect.NewExecutorServiceHandler(execServer))
	pool := execpool.New(nil)
	ctrl.execPool, ctrl.execPoolConn = pool, pool
	live := make(chan struct{}, 1)
	pool.SetOnConnect(func(string) { live <- struct{}{} })
	ticket, err := pool.Tickets().Mint(execpool.TicketGrant{ExecutorID: "test-daraja-executor", Owner: "spawn-test"})
	ck.NoError(err)
	host, guest := net.Pipe()
	defer host.Close()
	defer guest.Close()
	go func() { _ = pool.ServeConn(t.Context(), host) }()
	go func() {
		_ = execpool.Connect(t.Context(), execpool.ConnectOptions{Conn: guest, Ticket: ticket, Handler: mux})
	}()
	select {
	case <-live:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not connect")
	}
	_, err = ctrl.Spawn(ctx, protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: root, NoSession: true}, users.Identity{Username: "spawn-test"})
	ck.Eq("spawn: context canceled", controllerError(t, err).Message)
	select {
	case id := <-hooks.started:
		status, err := admin.Status(t.Context(), connect.NewRequest(&adminpb.StatusRequest{ChildId: id}))
		ck.NoError(err)
		ck.True(status.Msg.GetKnown(), "real admin server must have registered the process")
		ck.False(status.Msg.GetRunning(), "failed child.Spawn leaked the executor process")
	default:
		t.Fatal("real Admin.Launch was not reached")
	}
}

// Drive the Launch reverse-dial notification at a deterministic point: the
// real executor has started its process, and child.Spawn has not run yet.
// No daraja relay is needed for Admin.Reap; only the notification is simulated.
type cancelAfterDarajaLaunch struct {
	*executor.AdminServer
	pool    *darajapool.Pool
	cancel  context.CancelFunc
	started chan string
}

func (a *cancelAfterDarajaLaunch) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	resp, err := a.AdminServer.Launch(ctx, req)
	if err == nil {
		a.started <- req.Msg.GetChildId()
		a.cancel()
		a.pool.FireConnect(req.Msg.GetChildId())
	}
	return resp, err
}

func TestDarajaRelaunchCancellationReapsLaunchedProcess(t *testing.T) {
	for _, mode := range []string{"resume", "respawn", "resume-successor", "respawn-successor", "lost-ack", "older-executor"} {
		t.Run(mode, func(t *testing.T) { testDarajaRelaunchCleanup(t, mode) })
	}
}

func testDarajaRelaunchCleanup(t *testing.T, mode string) {
	ck := assert.NewAborting(t)
	ctrl, relay, _, id := setupDarajaRelaunchTest(t, mode)
	admin, remote := relay.AdminServer, relay.pool
	reqCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	relay.afterFirst, relay.lostAck = cancel, mode == "lost-ack"
	queued, err := ctrl.inboxStore.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "preserved queued work"})
	ck.NoError(err)
	var spawnCtx context.Context = reqCtx
	var observe *observeCanceledSpawnContext
	var successor uint64
	if strings.HasSuffix(mode, "-successor") {
		// Stage a newer delivery generation at the exact child.Spawn failure
		// seam. The controller serializes actual relaunches; this intentionally
		// exercises the generation fence without racing a second Resume call.
		observe = &observeCanceledSpawnContext{Context: reqCtx, onCanceled: func() {
			r := &ctrl.claudeDeliveries
			r.mu.Lock()
			failed := r.gens[id]
			r.mu.Unlock()
			if failed != 0 && successor == 0 {
				successor = r.beginLaunch(id)
			}
		}}
		spawnCtx = observe
	}
	if strings.HasPrefix(mode, "respawn") {
		_, err = ctrl.RespawnChild(spawnCtx, id, "old-session")
	} else {
		_, err = ctrl.Resume(spawnCtx, id, "")
	}
	if observe != nil {
		observe.mu.Lock()
		observe.onCanceled = nil
		observe.mu.Unlock()
	}
	if mode != "lost-ack" {
		ck.Eq("spawn: context canceled", controllerError(t, err).Message)
	} else {
		ck.True(err != nil)
	}
	if mode != "lost-ack" {
		if strings.HasSuffix(mode, "-successor") {
			ck.True(successor != 0, "did not observe the failed attempt's delivery generation")
		}
		r := &ctrl.claudeDeliveries
		r.mu.Lock()
		got, exists := r.gens[id]
		r.mu.Unlock()
		ck.Eq(successor, got, "failed child.Spawn must abandon only its own generation")
		ck.Eq(successor != 0, exists, "delivery generation presence after failed child.Spawn")
	}
	status, err := admin.Status(t.Context(), connect.NewRequest(&adminpb.StatusRequest{ChildId: id}))
	ck.NoError(err)
	ck.True(status.Msg.GetKnown(), "must have reached real Admin.Launch")
	if mode == "older-executor" {
		// This fake host cannot exit on relay revocation. A still-running
		// process proves cleanup did not fall back to legacy Reap by ID.
		ck.True(status.Msg.GetRunning(), "legacy executor got an unconditional reap during cleanup")
	} else {
		ck.False(status.Msg.GetRunning(), "canceled relaunch leaked the executor process")
	}
	_, err = remote.ClientFor(id)
	ck.True(err != nil, "failed launch still has a live relay")
	snap, ok := ctrl.st.Get(id)
	ck.True(ok)
	ck.Eq(protocol.StatusExited, snap.Status)

	pending, err := ctrl.inboxStore.Pending(t.Context(), id)
	ck.NoError(err)
	ck.Eq(1, len(pending))
	ck.Eq(queued.ID, pending[0].ID)

	for range 2 {
		res, err := ctrl.Resume(t.Context(), id, "")
		ck.NoError(err, "retry must not be refused as already running")
		ck.Eq(id, res.ChildID)
		ctrl.wsLabelsMu.Lock()
		_, stashed := ctrl.wsLabels[id]
		ctrl.wsLabelsMu.Unlock()
		ck.False(stashed, "successful relaunch leaked fresh-spawn workspace labels")
		_, err = ctrl.Kill(t.Context(), id, time.Second, time.Second)
		ck.NoError(err)
	}
}

func setupDarajaRelaunchTest(t *testing.T, mode string) (*Controller, *relaunchTestAdmin, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	root := t.TempDir()
	bin := filepath.Join(root, "test-daraja")
	ck.NoError(os.WriteFile(bin, []byte("#!/bin/sh\nexec /bin/sleep 60\n"), 0700))
	admin := executor.NewAdminServer(executor.AdminOptions{SelfBinary: bin, LaunchKinds: []string{"claude"}, SocketDir: root})
	t.Cleanup(admin.Close)
	execServer := executor.NewServer(executor.Options{Root: root, LaunchKinds: []string{"claude"}, NoLSP: true})
	t.Cleanup(func() { _ = execServer.Close() })
	reg := darajapool.NewRegistry()
	remote := darajapool.New(reg)
	relayHTTP := httptest.NewServer(remote.UpgradeHandler())
	t.Cleanup(relayHTTP.Close)
	addr := strings.TrimPrefix(relayHTTP.URL, "http://")
	ctrl.WireDaraja(remote, reg, addr)
	relay := &relaunchTestAdmin{AdminServer: admin, pool: remote, addr: addr}
	t.Cleanup(func() {
		relay.conns.Range(func(k, _ any) bool { _ = k.(net.Conn).Close(); return true })
		relay.wg.Wait()
	})
	mux := http.NewServeMux()
	adminPath, adminHandler := adminpbconnect.NewAdminServiceHandler(relay)
	mux.Handle(adminPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mode == "older-executor" && r.URL.Path == adminpbconnect.AdminServiceReapLaunchProcedure {
			http.NotFound(w, r)
			return
		}
		adminHandler.ServeHTTP(w, r)
	}))
	mux.Handle(executorpbconnect.NewExecutorServiceHandler(execServer))
	pool := execpool.New(nil)
	ctrl.execPool, ctrl.execPoolConn = pool, pool
	live := make(chan struct{}, 1)
	pool.SetOnConnect(func(string) { live <- struct{}{} })
	const execID = "test-daraja-executor"
	ticket, err := pool.Tickets().Mint(execpool.TicketGrant{ExecutorID: execID, Owner: "relaunch-test"})
	ck.NoError(err)
	host, guest := net.Pipe()
	t.Cleanup(func() { _ = host.Close(); _ = guest.Close() })
	go func() { _ = pool.ServeConn(t.Context(), host) }()
	go func() {
		_ = execpool.Connect(t.Context(), execpool.ConnectOptions{Conn: guest, Ticket: ticket, Handler: mux})
	}()
	select {
	case <-live:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not connect")
	}
	const id = "c_retry_daraja"
	ctrl.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: root, Status: protocol.StatusExited, SessionID: "old-session", Labels: map[string]string{"rafiki/executor": execID, "owner": "relaunch-test"}, ExecutorSet: []string{execID}})
	return ctrl, relay, root, id
}

// Use a real executor and real reverse relay upgrade. The process itself is a
// sleep, so the fixture serves the relay in-process and forwards Shutdown to
// the real executor to stop the process on each successful retry.
type relaunchTestAdmin struct {
	*executor.AdminServer
	pool       *darajapool.Pool
	addr       string
	firstRelay http.Handler
	firstPeer  chan relaunchTestPeer
	afterFirst func()
	lostAck    bool
	once       sync.Once
	conns      sync.Map
	wg         sync.WaitGroup
}

func (a *relaunchTestAdmin) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	resp, err := a.AdminServer.Launch(ctx, req)
	if err != nil {
		return nil, err
	}
	id := req.Msg.GetChildId()
	route, handler := darajapbconnect.NewDarajaServiceHandler(relaunchTestRelay{admin: a.AdminServer, id: id})
	mux := http.NewServeMux()
	mux.Handle(route, handler)
	var relay http.Handler = mux
	if a.firstRelay != nil {
		relay = a.firstRelay
		a.firstRelay = nil
	}
	peer, err := a.connectRelay(ctx, id, upgradeconn.SchemeTicket, req.Msg.GetTicket(), relay)
	if err != nil {
		return nil, err
	}
	a.once.Do(func() {
		if a.firstPeer != nil {
			a.firstPeer <- peer
		}
		if a.afterFirst != nil {
			a.afterFirst()
		}
		if a.lostAck {
			resp = nil
			err = connect.NewError(connect.CodeUnavailable, nil)
		}
	})
	return resp, err
}

type relaunchTestPeer struct {
	conn       net.Conn
	credential string
}

func (a *relaunchTestAdmin) connectRelay(ctx context.Context, id string, scheme upgradeconn.Scheme, secret string, handler http.Handler) (relaunchTestPeer, error) {
	ready := make(chan struct{}, 1)
	unsub := a.pool.OnConnect(func(cid string) {
		if cid == id {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	})
	defer unsub()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", a.addr)
	if err != nil {
		return relaunchTestPeer{}, err
	}
	hdr := http.Header{"Authorization": {string(scheme) + " " + secret}}
	hdr.Set(upgradeconn.HeaderChildID, id)
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	up, headers, err := upgradeconn.Dial(conn, upgradeconn.Daraja, a.addr, hdr)
	_ = conn.SetDeadline(time.Time{})
	if err != nil {
		_ = conn.Close()
		return relaunchTestPeer{}, err
	}
	a.conns.Store(conn, struct{}{})
	a.wg.Go(func() { defer a.conns.Delete(conn); defer conn.Close(); _ = daraja.ServeInverted(up, handler) })
	select {
	case <-ready:
		return relaunchTestPeer{conn, headers.Get(upgradeconn.HeaderCredential)}, nil
	case <-ctx.Done():
		_ = conn.Close()
		return relaunchTestPeer{}, ctx.Err()
	case <-time.After(5 * time.Second):
		_ = conn.Close()
		return relaunchTestPeer{}, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
}

type relaunchTestRelay struct {
	darajapbconnect.UnimplementedDarajaServiceHandler
	admin *executor.AdminServer
	id    string
}

func (r relaunchTestRelay) Relay(ctx context.Context, stream *connect.BidiStream[darajapb.RelayRequest, darajapb.RelayResponse]) error {
	if err := stream.Send(&darajapb.RelayResponse{}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func (r relaunchTestRelay) Shutdown(ctx context.Context, _ *connect.Request[darajapb.ShutdownRequest]) (*connect.Response[darajapb.ShutdownResponse], error) {
	_, err := r.admin.Reap(ctx, connect.NewRequest(&adminpb.ReapRequest{ChildId: r.id}))
	return connect.NewResponse(&darajapb.ShutdownResponse{}), err
}

// Err observes child.Spawn's normal cancellation check without changing the
// error it returns. Serialize with transport-side Err calls and disable the
// observer once the attempt returns.
type observeCanceledSpawnContext struct {
	context.Context
	mu         sync.Mutex
	onCanceled func()
}

func (c *observeCanceledSpawnContext) Err() error {
	err := c.Context.Err()
	if err != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.onCanceled != nil {
			c.onCanceled()
		}
	}
	return err
}

// Characterize the unresolved ownership choice: daraja restarts Claude on a
// subprocess exit, but the daemon treats that exit as terminal and sends
// Shutdown while closing wrapper stdin. Drop that RPC to keep the predecessor
// alive and exercise the reconnect path. The executor's
// tracked daraja is a sleep; the real Host and its service run in the test
// process and actually exit/respawn the fixture Claude.
func TestDarajaNaturalExitReconnectCanRefuseResume(t *testing.T) {
	for _, drop := range []bool{false, true} {
		name := "healthy-shutdown"
		if drop {
			name = "lost-shutdown"
		}
		t.Run(name, func(t *testing.T) { testDarajaNaturalExit(t, drop) })
	}
}

func testDarajaNaturalExit(t *testing.T, dropShutdown bool) {
	ck := assert.NewAborting(t)
	ctrl, relay, root, id := setupDarajaRelaunchTest(t, "natural-exit")
	fakeClaude := filepath.Join(root, "claude")
	ck.NoError(os.WriteFile(fakeClaude, []byte(`#!/bin/sh
if [ -f started ]; then exec /bin/cat; fi
: > started
read -r line
exit 0
`), 0700))
	host := daraja.NewHost(daraja.HostOptions{Binary: fakeClaude, Cwd: root,
		Spec: daraja.ChildSpec{Kind: daraja.KindClaude}, RespawnBackoff: time.Millisecond})
	ck.NoError(host.Start())
	t.Cleanup(func() { _, _, _ = host.Shutdown(time.Second) })
	firstPID := host.PID()
	server := daraja.NewServer(host)
	path, handler := server.Routes()
	mux := http.NewServeMux()
	var firstConn chan net.Conn
	if dropShutdown {
		firstConn = make(chan net.Conn, 1)
		mux.HandleFunc(darajapbconnect.DarajaServiceShutdownProcedure, func(_ http.ResponseWriter, r *http.Request) {
			select {
			case conn := <-firstConn:
				_ = conn.Close() // fail the in-flight RPC before the host executes it
			case <-r.Context().Done():
			}
		})
	}
	mux.Handle(path, handler)
	relay.firstRelay, relay.firstPeer = mux, make(chan relaunchTestPeer, 1)
	disconnected := make(chan struct{}, 1)
	relay.pool.OnDisconnect(func(string) {
		select {
		case disconnected <- struct{}{}:
		default:
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := ctrl.Resume(ctx, id, "")
	ck.NoError(err)
	peer := <-relay.firstPeer
	if firstConn != nil {
		firstConn <- peer.conn
	}
	ck.NotEq("", peer.credential)
	ck.NoError(host.WriteStdin([]byte("exit naturally\n")))
	ck.True(waitForChildRemoval(ctrl.cm, id, 3*time.Second), "daemon must finish recording the subprocess exit")
	snap, ok := ctrl.st.Get(id)
	ck.True(ok)
	ck.Eq(protocol.StatusExited, snap.Status)
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal("first relay did not disconnect")
	}
	if !dropShutdown {
		select {
		case <-server.ShutdownRequested():
			ck.False(host.Running(), "healthy exit cleanup must shut down any respawned subprocess")
		default:
			t.Fatal("wrapper did not send Shutdown on natural exit")
		}
		return
	}
	_, err = relay.pool.ClientFor(id)
	ck.True(err != nil, "the old relay must actually leave before reconnect")
	// A real Bearer upgrade consumes the old credential and returns a new one.
	reconnected, err := relay.connectRelay(ctx, id, upgradeconn.SchemeBearer, peer.credential, mux)
	ck.NoError(err)
	ck.True(reconnected.credential != "" && reconnected.credential != peer.credential, "reconnect must rotate the credential")
	cli, err := relay.pool.ClientFor(id)
	ck.NoError(err)
	ck.Eventually(time.Second, "old daraja must be hosting a different Claude subprocess", func() error {
		health, err := cli.Health(ctx, connect.NewRequest(&darajapb.HealthRequest{}))
		if err != nil {
			return err
		}
		if !health.Msg.GetRunning() || health.Msg.GetPid() == int32(firstPID) {
			return fmt.Errorf("replacement Claude is not running: %v", health.Msg)
		}
		return nil
	})

	for range 2 {
		_, err := ctrl.Resume(ctx, id, "")
		ck.Error(err)
		ck.StrContains(err.Error(), "already hosted here", "live old relay must hit the AlreadyExists refusal")
	}
	status, err := relay.Status(ctx, connect.NewRequest(&adminpb.StatusRequest{ChildId: id}))
	ck.NoError(err)
	ck.True(status.Msg.GetRunning(), "refusing resume must not signal the predecessor")
}
