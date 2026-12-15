// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type exactStopAdmin struct {
	adminpbconnect.UnimplementedAdminServiceHandler
	executorpbconnect.UnimplementedExecutorServiceHandler
	query func(*adminpb.QueryLaunchRequest) *adminpb.QueryLaunchResponse
}

func (a exactStopAdmin) QueryLaunch(_ context.Context, req *connect.Request[adminpb.QueryLaunchRequest]) (*connect.Response[adminpb.QueryLaunchResponse], error) {
	return connect.NewResponse(a.query(req.Msg)), nil
}

func (a exactStopAdmin) Describe(context.Context, *connect.Request[executorpb.DescribeRequest]) (*connect.Response[executorpb.DescribeResponse], error) {
	return connect.NewResponse(&executorpb.DescribeResponse{}), nil
}

func mountExactStopAdmin(t *testing.T, pool *execpool.Pool, id string, admin exactStopAdmin) {
	t.Helper()
	mountExactStopPeer(t, pool, id, "", admin, admin)
}

func mountExactStopPeer(t *testing.T, pool *execpool.Pool, id, owner string, admin adminpbconnect.AdminServiceHandler, ex executorpbconnect.ExecutorServiceHandler) {
	t.Helper()
	ck := assert.NewAborting(t)
	mux := http.NewServeMux()
	mux.Handle(adminpbconnect.NewAdminServiceHandler(admin))
	mux.Handle(executorpbconnect.NewExecutorServiceHandler(ex))
	ticket, err := pool.Tickets().Mint(execpool.TicketGrant{ExecutorID: id, Owner: owner, OwnerUserID: owner})
	ck.NoError(err)
	ready := make(chan struct{}, 1)
	pool.SetOnConnect(func(string) { ready <- struct{}{} })
	host, guest := net.Pipe()
	var peers sync.WaitGroup
	t.Cleanup(func() { _ = host.Close(); _ = guest.Close(); peers.Wait() })
	peers.Go(func() { _ = pool.ServeConn(t.Context(), host) })
	peers.Go(func() {
		_ = execpool.Connect(t.Context(), execpool.ConnectOptions{Conn: guest, Ticket: ticket, Handler: mux})
	})
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not connect")
	}
}

func TestDarajaExactQueryMatchesBothKeysOnPinnedExecutor(t *testing.T) {
	for _, mode := range []string{"exact", "stale-response", "wrong-child", "wrong-executor", "missing-binding"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			pool := execpool.New(nil)
			c := &Controller{execPoolConn: pool}
			b := claudeLaunchBinding{executor: "pin", launch: uuid.NewString()}
			const childID = "c_query_test"
			var calls atomic.Int32
			admin := exactStopAdmin{query: func(req *adminpb.QueryLaunchRequest) *adminpb.QueryLaunchResponse {
				calls.Add(1)
				resp := &adminpb.QueryLaunchResponse{ChildId: req.GetChildId(), LaunchId: req.GetLaunchId(), Outcome: adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED}
				if mode == "wrong-child" {
					resp.ChildId = "c_other"
				}
				if mode == "stale-response" {
					resp.LaunchId = uuid.NewString()
				}
				return resp
			}}
			mountExactStopAdmin(t, pool, "pin", admin)
			if mode == "wrong-executor" {
				b.executor = "not-connected"
			}
			if mode == "missing-binding" {
				b.launch = ""
			}
			reaped, err := c.queryDarajaReaped(t.Context(), childID, b)
			ck.Eq(mode == "exact", reaped)
			ck.Eq(mode != "exact", err != nil)
			want := int32(1)
			if mode == "wrong-executor" || mode == "missing-binding" {
				want = 0
			}
			ck.Eq(want, calls.Load())
		})
	}
}

func TestVaultLifecycleDarajaModelUnknownEndsUse(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	c := f.c
	c.pool = f.pool
	c.children = childstoredb.New(f.pool)
	c.execPoolConn = execpool.New(nil)
	c.darajaPool = darajapool.New(darajapool.NewRegistry())
	id := seedExitedClaudeChild(t, f, t.TempDir())
	ck.NoError(c.st.Update(id, func(s *childstore.Session) {
		// Vault's fixture owner is a secret namespace, not a child-store user FK.
		// Seed the durable record unowned (same daemon), then use normal Vault
		// end-of-use keyed on child ID and the persisted token owner.
		s.OwnerUserID = ""
		s.Labels = map[string]string{"rafiki/executor": "unavailable", childstore.DarajaLaunchLabel: uuid.NewString()}
	}))
	ck.NoError(c.writeRecord(id))
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id=$1`, id)
	})
	before, _ := c.st.Get(id)
	err := c.switchClaudeModel(t.Context(), before, "claude-new")
	ck.Require().True(err != nil)
	ck.StrContains(err.Error(), "UNKNOWN")
	after, _ := c.st.Get(id)
	ck.Eq(before.Model, after.Model)
	ck.Eq(protocol.StatusExited, after.Status)
	until := time.Now().Add(5 * time.Second)
	for !f.revoked(t, id) && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
	ck.True(f.revoked(t, id), "refused model did not end Vault use after releasing its claim")
}

func TestDarajaKillForeignExitedRemainsTypedWithoutQuery(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := execpool.New(nil)
	var calls atomic.Int32
	mountExactStopAdmin(t, pool, "pin", exactStopAdmin{query: func(*adminpb.QueryLaunchRequest) *adminpb.QueryLaunchResponse {
		calls.Add(1)
		return &adminpb.QueryLaunchResponse{}
	}})
	c := newTestController(t)
	c.execPoolConn, c.daemonID = pool, "ours"
	c.st.Insert(&childstore.Session{ChildID: "foreign", Kind: protocol.KindClaude,
		Status: protocol.StatusExited, Labels: map[string]string{"rafiki/daemon": "theirs", "rafiki/executor": "pin", childstore.DarajaLaunchLabel: uuid.NewString()}})
	_, err := c.Kill(t.Context(), "foreign", 0, 0)
	ck.Eq(protocol.ErrChildExited, controllerError(t, err).Code)
	ck.Eq(int32(0), calls.Load())
}
