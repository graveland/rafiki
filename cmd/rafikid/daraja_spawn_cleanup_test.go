// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestDarajaSpawnCancellationReapsLaunchedProcess(t *testing.T) {
	for _, mode := range []string{"committed", "persistence-refused", "commit-and-cleanup-failed", "lost-ack"} {
		t.Run(mode, func(t *testing.T) { testDarajaSpawnIntent(t, mode) })
	}
}

func testDarajaSpawnIntent(t *testing.T, mode string) {
	blocked := mode == "persistence-refused" || mode == "commit-and-cleanup-failed"
	ck := assert.NewAborting(t)
	f := newForkFixture(t)
	ctrl := f.ctrl
	parent := spawnTestChild(t, ctrl, nil)
	ck.NoError(ctrl.st.Update(parent, func(s *childstore.Session) {
		s.ExecutorSet = []string{childstore.ExecutorSetAll}
		s.Labels["owner"] = "spawn-test"
	}))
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
	relayHTTP := httptest.NewServer(remote.UpgradeHandler())
	t.Cleanup(relayHTTP.Close)
	addr := strings.TrimPrefix(relayHTTP.URL, "http://")
	ctrl.WireDaraja(remote, reg, addr)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan string, 1)
	var launchCalls atomic.Int32
	hooks := &relaunchTestAdmin{AdminServer: admin, pool: remote, addr: addr, afterFirst: cancel, started: started, lostAck: mode == "lost-ack",
		beforeLaunch: func(ctx context.Context, id string) error {
			launchCalls.Add(1)
			rows, err := f.store.List(ctx)
			if err != nil {
				return err
			}
			for _, row := range rows {
				if row.ChildID == id && row.Labels[darajaNoticeLaunchLabel] != "" && row.Labels[childstore.DarajaIntentLabel] == "true" {
					return nil
				}
			}
			return errors.New("launch RPC ran before intent committed")
		}}
	defer hooks.wg.Wait()
	defer hooks.conns.Range(func(k, _ any) bool { _ = k.(net.Conn).Close(); return true })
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

	var failure *freshDarajaReservationFault
	if blocked {
		failure = &freshDarajaReservationFault{Store: f.store, loseCleanup: mode == "commit-and-cleanup-failed"}
		ctrl.children = failure
	}
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: root, NoSession: true, ParentChildID: parent, Name: "remote-worker"}
	_, err = ctrl.Spawn(ctx, req, users.Identity{Username: "spawn-test"})
	if blocked {
		ce := controllerError(t, err)
		ck.Eq(protocol.ErrSpawnFailed, ce.Code)
		ck.StrContains(ce.Message, "no launch RPC was sent")
		ck.False(strings.Contains(ce.Message, "may have started"))
		ck.False(strings.Contains(ce.Message, "synthetic database"), "storage details must not reach callers")
		ck.Eq(int32(0), launchCalls.Load(), "pre-RPC refusal reached actual Admin.Launch handler")
		id := failure.id
		ck.NotEq("", id)
		ck.True(failure.cleanupCalled)
		_, visible := ctrl.st.Get(id)
		ck.False(visible, "unconfirmed reservation is not a live placeholder")
		_, bound := ctrl.darajaNoticeBindings.Load(id)
		ck.False(bound)
		pending, err := inboxdb.New(f.pool).Pending(t.Context(), parent)
		ck.NoError(err)
		ck.Empty(pending, "pre-RPC refusal is not a remote execution observation")
		holder, _, found, err := f.store.NameHolder(t.Context(), "", parent, req.Name)
		ck.NoError(err)
		if !failure.loseCleanup {
			ck.StrContains(ce.Message, "commit remote launch intent failed")
			ck.False(strings.Contains(ce.Message, "reservation status uncertain"))
			ck.False(found, "definite refusal cannot hold the name")
			return
		}
		ck.StrContains(ce.Message, id)
		ck.StrContains(ce.Message, "reservation status uncertain")
		ck.StrContains(ce.Message, "may not appear until daemon recovery")
		ck.True(found)
		ck.Eq(id, holder, "durable row still holds the name")
		// Boot reloads the actual row, but never auto-launches an unresolved intent.
		recovered := newTestController(t)
		recovered.children = f.store
		recovered.daemonID = ctrl.daemonID
		recovered.loadChildren(t.Context())
		snap, ok := recovered.st.Get(id)
		ck.True(ok)
		ck.Eq(protocol.StatusExited, snap.Status)
		_, running := recovered.cm.Get(id)
		ck.False(running, "recovery must not relaunch the unresolved reservation")
		ck.Eq(int32(0), launchCalls.Load())
		ck.NoError(recovered.Close(id))
		_, _, found, err = f.store.NameHolder(t.Context(), "", parent, req.Name)
		ck.NoError(err)
		ck.False(found)
		return
	}
	ck.StrContains(controllerError(t, err).Message, "remote launch may have started")
	select {
	case id := <-started:
		status, err := admin.Status(t.Context(), connect.NewRequest(&adminpb.StatusRequest{ChildId: id}))
		ck.NoError(err)
		ck.True(status.Msg.GetKnown(), "real admin server must have registered the process")
		ck.False(status.Msg.GetRunning(), "best-effort exact reap should stop the fixture; it is not remote stop proof")
		snap, ok := ctrl.st.Get(id)
		ck.True(ok, "failed fresh attempt must be listed")
		ck.Eq(protocol.StatusExited, snap.Status)
		ck.Eq("true", snap.Labels[childstore.DarajaIntentLabel])
		_, live := ctrl.cm.Get(id)
		ck.False(live)
		_, bound := ctrl.darajaNoticeBindings.Load(id)
		ck.False(bound)
		_, stashed := ctrl.takeWorkspaceLabels(id)
		ck.False(stashed)
		ctrl.mcpTokensMu.RLock()
		token := ctrl.mcpTokensByChild[id]
		ctrl.mcpTokensMu.RUnlock()
		ck.Eq("", token)
		pending, err := inboxdb.New(f.pool).Pending(t.Context(), parent)
		ck.NoError(err)
		ck.Len(pending, 1)
		ck.StrContains(pending[0].Text, "may still be live")
		ck.NoError(ctrl.Close(id))
		closed, err := f.store.IsClosed(t.Context(), id)
		ck.NoError(err)
		ck.True(closed)
		// Same name, different id: ensure the sibling unique index is released.
		_, err = ctrl.Spawn(t.Context(), req, users.Identity{Username: "spawn-test"})
		ck.NoError(err)
	default:
		t.Fatal("real Admin.Launch was not reached")
	}
}

// Simulate both a definite rejection and a committed reservation whose
// acknowledgement and subsequent cleanup are lost, without a real outage.
type freshDarajaReservationFault struct {
	*childstoredb.Store
	loseCleanup   bool
	id            string
	cleanupCalled bool
}

func (f *freshDarajaReservationFault) CommitDarajaIntent(ctx context.Context, rec childstore.ChildRecord, prior string, fresh bool) error {
	f.id = rec.ChildID
	if f.loseCleanup {
		if err := f.Store.CommitDarajaIntent(ctx, rec, prior, fresh); err != nil {
			return err
		}
	}
	return errors.New("synthetic database rejected or lost the acknowledgement")
}

func (f *freshDarajaReservationFault) CancelUnsentDarajaIntent(ctx context.Context, rec childstore.ChildRecord) error {
	f.cleanupCalled = true
	if f.loseCleanup {
		return errors.New("synthetic database cleanup acknowledgement failure")
	}
	return f.Store.CancelUnsentDarajaIntent(ctx, rec)
}

func TestDarajaRelaunchCancellationReapsLaunchedProcess(t *testing.T) {
	for _, mode := range []string{"resume", "respawn", "resume-successor", "respawn-successor", "lost-ack", "older-executor"} {
		t.Run(mode, func(t *testing.T) { testDarajaRelaunchCleanup(t, mode) })
	}
}

func testDarajaRelaunchCleanup(t *testing.T, mode string) {
	ck := assert.NewAborting(t)
	ctrl := newForkFixture(t).ctrl
	root := t.TempDir()
	bin := filepath.Join(root, "test-daraja")
	ck.NoError(os.WriteFile(bin, []byte("#!/bin/sh\nexec /bin/sleep 60\n"), 0700))
	admin := executor.NewAdminServer(executor.AdminOptions{SelfBinary: bin, LaunchKinds: []string{"claude"}, SocketDir: root})
	defer admin.Close()
	execServer := executor.NewServer(executor.Options{Root: root, LaunchKinds: []string{"claude"}, NoLSP: true})
	defer execServer.Close()
	reg := darajapool.NewRegistry()
	remote := darajapool.New(reg)
	relayHTTP := httptest.NewServer(remote.UpgradeHandler())
	defer relayHTTP.Close()
	addr := strings.TrimPrefix(relayHTTP.URL, "http://")
	ctrl.WireDaraja(remote, reg, addr)
	reqCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	relay := &relaunchTestAdmin{AdminServer: admin, pool: remote, addr: addr, afterFirst: cancel, lostAck: mode == "lost-ack"}
	defer relay.wg.Wait()
	defer relay.conns.Range(func(k, _ any) bool { _ = k.(net.Conn).Close(); return true })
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
	const id = "c_retry_daraja"
	ctrl.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: root, Status: protocol.StatusExited, SessionID: "old-session", Labels: map[string]string{"rafiki/executor": execID, "owner": "relaunch-test"}, ExecutorSet: []string{execID}})
	ck.NoError(ctrl.writeRecord(id))
	queued, err := ctrl.inboxStore.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "preserved queued work"})
	ck.NoError(err)
	spawnCtx := reqCtx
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

// Use a real executor and real reverse relay upgrade. The process itself is a
// sleep, so the fixture serves the relay in-process and forwards Shutdown to
// the real executor to stop the process on each successful retry.
type relaunchTestAdmin struct {
	*executor.AdminServer
	pool         *darajapool.Pool
	addr         string
	afterFirst   func()
	beforeLaunch func(context.Context, string) error
	started      chan<- string
	lostAck      bool
	once         sync.Once
	conns        sync.Map
	wg           sync.WaitGroup
}

func (a *relaunchTestAdmin) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	if a.beforeLaunch != nil {
		if err := a.beforeLaunch(ctx, req.Msg.GetChildId()); err != nil {
			return nil, err
		}
	}
	resp, err := a.AdminServer.Launch(ctx, req)
	if err != nil {
		return nil, err
	}
	id := req.Msg.GetChildId()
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
		return nil, err
	}
	hdr := http.Header{"Authorization": {"Ticket " + req.Msg.GetTicket()}}
	hdr.Set(upgradeconn.HeaderChildID, id)
	up, _, err := upgradeconn.Dial(conn, upgradeconn.Daraja, a.addr, hdr)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	p, h := darajapbconnect.NewDarajaServiceHandler(relaunchTestRelay{admin: a.AdminServer, id: id})
	mux := http.NewServeMux()
	mux.Handle(p, h)
	a.conns.Store(conn, struct{}{})
	a.wg.Go(func() { defer a.conns.Delete(conn); defer conn.Close(); _ = daraja.ServeInverted(up, mux) })
	select {
	case <-ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(5 * time.Second):
		return nil, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
	a.once.Do(func() {
		if a.started != nil {
			a.started <- id
		}
		a.afterFirst()
		if a.lostAck {
			resp = nil
			err = connect.NewError(connect.CodeUnavailable, nil)
		}
	})
	return resp, err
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
