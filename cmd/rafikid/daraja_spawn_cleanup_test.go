// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/protocol"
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
