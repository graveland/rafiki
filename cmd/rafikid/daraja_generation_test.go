// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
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
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
)

const u1ExecutorID = "test-daraja-executor"

func setupDarajaRelaunchTest(t *testing.T) (*Controller, *generationTestAdmin, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ctrl := newForkFixture(t).ctrl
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
	relay := &generationTestAdmin{AdminServer: admin, pool: remote, addr: addr}
	t.Cleanup(func() {
		relay.conns.Range(func(k, _ any) bool { _ = k.(net.Conn).Close(); return true })
		relay.wg.Wait()
	})
	mux := http.NewServeMux()
	mux.Handle(adminpbconnect.NewAdminServiceHandler(relay))
	mux.Handle(executorpbconnect.NewExecutorServiceHandler(execServer))
	pool := execpool.New(nil)
	ctrl.execPool, ctrl.execPoolConn = pool, pool
	live := make(chan struct{}, 1)
	pool.SetOnConnect(func(string) { live <- struct{}{} })
	ticket, err := pool.Tickets().Mint(execpool.TicketGrant{ExecutorID: u1ExecutorID, Owner: "relaunch-test"})
	ck.NoError(err)
	host, guest := net.Pipe()
	var executorPeers sync.WaitGroup
	t.Cleanup(func() { _ = host.Close(); _ = guest.Close(); executorPeers.Wait() })
	executorPeers.Go(func() { _ = pool.ServeConn(t.Context(), host) })
	executorPeers.Go(func() {
		_ = execpool.Connect(t.Context(), execpool.ConnectOptions{Conn: guest, Ticket: ticket, Handler: mux})
	})
	select {
	case <-live:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not connect")
	}
	const id = "c_retry_daraja"
	ctrl.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: root, Status: protocol.StatusExited, SessionID: "old-session", Labels: map[string]string{"rafiki/executor": u1ExecutorID, "owner": "relaunch-test"}, ExecutorSet: []string{u1ExecutorID}})
	assert.NewAborting(t).NoError(ctrl.writeRecord(id))
	return ctrl, relay, root, id
}

// Run the real Admin.Launch, then serve the fixture's real Host/Server in
// process over the same Ticket bootstrap the standalone daraja would use.
type generationTestAdmin struct {
	*executor.AdminServer
	pool       *darajapool.Pool
	addr       string
	firstRelay http.Handler
	firstPeer  chan relaunchTestPeer
	conns      sync.Map
	wg         sync.WaitGroup
}

func (a *generationTestAdmin) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	resp, err := a.AdminServer.Launch(ctx, req)
	if err != nil {
		return nil, err
	}
	peer, err := a.connectRelay(ctx, req.Msg.GetChildId(), upgradeconn.SchemeTicket, req.Msg.GetTicket(), a.firstRelay)
	if err != nil {
		return nil, err
	}
	select {
	case a.firstPeer <- peer:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return resp, nil
}

type relaunchTestPeer struct {
	conn       net.Conn
	credential string
	relayDone  <-chan struct{}
}

func (a *generationTestAdmin) connectRelay(ctx context.Context, id string, scheme upgradeconn.Scheme, secret string, handler http.Handler) (relaunchTestPeer, error) {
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
	relayStarted, relayDone := make(chan struct{}), make(chan struct{})
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == darajapbconnect.DarajaServiceRelayProcedure {
			close(relayStarted)
			defer close(relayDone)
		}
		handler.ServeHTTP(w, r)
	})
	a.wg.Go(func() {
		defer a.conns.Delete(conn)
		defer conn.Close()
		_ = daraja.ServeInverted(up, wrapped)
	})
	select {
	case <-ready:
		select {
		case <-relayStarted:
			return relaunchTestPeer{conn, headers.Get(upgradeconn.HeaderCredential), relayDone}, nil
		case <-ctx.Done():
			_ = conn.Close()
			return relaunchTestPeer{}, ctx.Err()
		}
	case <-ctx.Done():
		_ = conn.Close()
		return relaunchTestPeer{}, ctx.Err()
	case <-time.After(5 * time.Second):
		_ = conn.Close()
		return relaunchTestPeer{}, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
}

// Use a real Admin launch and real Host subprocesses. The executor tracks a
// stand-in process; the fixture's Host and inverted HTTP/2 server run here.
func TestDarajaLaunchGenerationLifecycle(t *testing.T) {
	for _, name := range []string{"healthy-shutdown", "lost-shutdown", "failed-shutdown-on-open-relay"} {
		t.Run(name, func(t *testing.T) { testDarajaNaturalExit(t, name) })
	}
}

func testDarajaNaturalExit(t *testing.T, shutdown string) {
	ck := assert.NewAborting(t)
	ctrl, relay, root, id := setupDarajaRelaunchTest(t)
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
	dropped := make(chan struct{}, 1)
	if shutdown != "healthy-shutdown" {
		firstConn = make(chan net.Conn, 1)
		mux.HandleFunc(darajapbconnect.DarajaServiceShutdownProcedure, func(w http.ResponseWriter, r *http.Request) {
			select {
			case conn := <-firstConn:
				// Fail the RPC before the host executes it. Only one
				// variant drops the transport itself.
				if shutdown == "lost-shutdown" {
					_ = conn.Close()
				} else {
					http.Error(w, "shutdown not delivered", http.StatusServiceUnavailable)
				}
				dropped <- struct{}{}
			case <-r.Context().Done():
			}
		})
	}
	if shutdown == "healthy-shutdown" {
		// Let the real relay flush its final frames but keep the stream/socket
		// open even after Shutdown replies. The old executor slot therefore
		// survives until the daemon detaches the relay and Resume can reap it.
		mux.HandleFunc(darajapbconnect.DarajaServiceRelayProcedure, func(w http.ResponseWriter, r *http.Request) {
			handler.ServeHTTP(w, r)
			<-r.Context().Done()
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
	res, err := ctrl.Resume(ctx, id, "")
	ck.NoError(err)
	ck.Eq(id, res.ChildID)
	peer := <-relay.firstPeer
	t.Log("initial pinned Controller.Resume succeeded; relay connected via Ticket")
	ck.NotEq("", peer.credential)
	// Exercise a live generation's in-grace reconnect before it has a
	// successor. Then retire the rotated credential, not the original one.
	ck.NoError(peer.conn.Close())
	waitDarajaTestDisconnect(t, ctx, disconnected, peer)
	peer = checkDarajaTestReconnect(t, ctx, relay, id, peer, mux, firstPID)
	if firstConn != nil {
		firstConn <- peer.conn
	}
	ck.NoError(host.WriteStdin([]byte("exit naturally\n")))
	ck.True(waitForChildRemoval(ctrl.cm, id, 3*time.Second), "daemon must finish recording the subprocess exit")
	snap, ok := ctrl.st.Get(id)
	ck.True(ok)
	ck.Eq(protocol.StatusExited, snap.Status)
	var refused *upgradeconn.Refused
	if shutdown == "healthy-shutdown" {
		select {
		case <-server.ShutdownRequested():
			ck.False(host.Running(), "healthy exit cleanup must shut down any respawned subprocess")
		default:
			t.Fatal("wrapper did not send Shutdown on natural exit")
		}
		// Do not wait for the socket to close before invoking Resume.
	} else {
		waitDarajaTestDisconnect(t, ctx, disconnected, peer)
		select {
		case <-dropped:
			t.Log("Shutdown failed before the real handler ran; relay disconnected")
		default:
			t.Fatal("Shutdown did not reach the drop seam")
		}
		_, err = relay.pool.ClientFor(id)
		ck.Error(err, "the old relay must actually leave before reconnect")
		ck.Eventually(time.Second, "predecessor really respawned Claude", func() error {
			if !host.Running() || host.PID() == firstPID {
				return fmt.Errorf("predecessor did not respawn")
			}
			return nil
		})
		_, err = relay.connectRelay(ctx, id, upgradeconn.SchemeBearer, peer.credential, mux)
		ck.True(errors.As(err, &refused), "expected plain HTTP refusal before hijack, got %v", err)
		ck.Eq(http.StatusUnauthorized, refused.Status)
	}

	successor := daraja.NewHost(daraja.HostOptions{Binary: fakeClaude, Cwd: root,
		Spec: daraja.ChildSpec{Kind: daraja.KindClaude}})
	ck.NoError(successor.Start())
	t.Cleanup(func() { _, _, _ = successor.Shutdown(0) })
	_, relay.firstRelay = daraja.NewServer(successor).Routes()
	res, err = ctrl.Resume(ctx, id, "")
	ck.NoError(err, "same-executor Resume must succeed immediately after terminal Shutdown")
	if shutdown == "healthy-shutdown" {
		waitDarajaTestDisconnect(t, ctx, disconnected, peer)
	}
	ck.Eq(id, res.ChildID)
	next := <-relay.firstPeer
	before := successor.PID()
	pid, err := relay.pool.Restart(ctx, id, nil, time.Second)
	ck.NoError(err, "Restart must work on the live successor")
	ck.NotEq(int32(before), pid)
	ck.Eq(int32(successor.PID()), pid)
	_, live := ctrl.cm.Get(id)
	ck.True(live, "Restart must leave the wrapper live")
	ck.NoError(next.conn.Close())
	waitDarajaTestDisconnect(t, ctx, disconnected, next)
	checkDarajaTestReconnect(t, ctx, relay, id, next, relay.firstRelay, int(pid))
	// A successor admission must not bring the old credential back.
	_, err = relay.connectRelay(ctx, id, upgradeconn.SchemeBearer, peer.credential, mux)
	ck.True(errors.As(err, &refused), "old generation reconnected after Resume: %v", err)
	ck.Eq(http.StatusUnauthorized, refused.Status)
}

func waitDarajaTestDisconnect(t *testing.T, ctx context.Context, disconnected <-chan struct{}, peer relaunchTestPeer) {
	t.Helper()
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal("daemon did not disconnect the relay")
	}
	select {
	case <-peer.relayDone:
	case <-ctx.Done():
		t.Fatal("inverted server did not release the relay handler")
	}
}

func checkDarajaTestReconnect(t *testing.T, ctx context.Context, relay *generationTestAdmin, id string, peer relaunchTestPeer, handler http.Handler, pid int) relaunchTestPeer {
	t.Helper()
	ck := assert.NewAborting(t)
	reconnected, err := relay.connectRelay(ctx, id, upgradeconn.SchemeBearer, peer.credential, handler)
	ck.NoError(err, "reconnect upgrade and relay install")
	ck.NotEq("", reconnected.credential)
	ck.NotEq(peer.credential, reconnected.credential)
	cli, err := relay.pool.ClientFor(id)
	ck.NoError(err, "client lookup after successful reconnect")
	health, err := cli.Health(ctx, connect.NewRequest(&darajapb.HealthRequest{}))
	ck.NoError(err, "Health on the reconnected relay, before testing Shutdown")
	ck.True(health.Msg.GetRunning())
	ck.Eq(int32(pid), health.Msg.GetPid())
	return reconnected
}
