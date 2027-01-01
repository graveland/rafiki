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
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type closeResumeBarrier struct {
	*childstoredb.Store
	entered     chan error
	release     chan struct{}
	afterCommit bool
}

func (b *closeResumeBarrier) Delete(ctx context.Context, id string) error {
	var err error
	if b.afterCommit {
		err = b.Store.Delete(ctx, id)
	}
	b.entered <- err
	select {
	case <-b.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	if b.afterCommit {
		return err
	}
	return b.Store.Delete(ctx, id)
}

func TestCloseExcludesResumeAtTombstone(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		for _, managed := range []bool{false, true} {
			t.Run(fmt.Sprintf("bulk=%t/managed=%t", bulk, managed), func(t *testing.T) {
				ck := assert.NewAborting(t)
				c := newTestController(t)
				c.pool = scratchPool(t)
				store := childstoredb.New(c.pool)
				// Local launch can pass even after the commit; managed launch must enter
				// before the commit, while its durable generation reservation can win.
				barrier := &closeResumeBarrier{Store: store, entered: make(chan error, 1), release: make(chan struct{}), afterCommit: !managed}
				c.children = barrier
				root := t.TempDir()
				id := newChildID()
				snap := &childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: root, Status: protocol.StatusExited, SessionID: "old-session", StartedAt: time.Now()}
				var admin *executor.AdminServer
				if managed {
					const execID = "close-resume-executor"
					admin = wireCloseResumeExecutor(t, c, root, execID, "", nil)
					snap.Labels = map[string]string{"rafiki/executor": execID, "owner": "close-test", childstore.DarajaLaunchLabel: "prior-" + id}
					snap.ExecutorSet = []string{execID}
				} else {
					t.Setenv("CLAUDE_BINARY", fakePiBin(t))
				}
				c.st.Insert(snap)
				ck.NoError(c.writeRecord(id))
				closeDone := make(chan error, 1)
				go func() {
					if bulk {
						_, _, err := c.CloseAllExited(0, nil)
						closeDone <- err
					} else {
						closeDone <- c.Close(id)
					}
				}()
				released := false
				defer func() {
					if !released {
						close(barrier.release)
						if err := <-closeDone; err != nil {
							t.Errorf("close after barrier release: %v", err)
						}
					}
				}()
				select {
				case err := <-barrier.entered:
					ck.NoError(err)
				case err := <-closeDone:
					released = true
					t.Fatal("close returned before reaching Delete:", err)
				case <-time.After(5 * time.Second):
					t.Fatal("close missed Delete barrier")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				_, err := c.Resume(ctx, id, "")
				if err == nil {
					close(barrier.release)
					released = true
					closeErr := <-closeDone
					closed, dbErr := store.IsClosed(ctx, id)
					ch, inCM := c.cm.Get(id)
					_, inStore := c.st.Get(id)
					running := false
					if ch != nil {
						select {
						case <-ch.Done():
						default:
							running = true
						}
					}
					if admin != nil {
						status, statusErr := admin.Status(ctx, connect.NewRequest(&adminpb.StatusRequest{ChildId: id}))
						ck.NoError(statusErr)
						running = status.Msg.GetRunning()
					}
					t.Fatalf("Resume won during Delete: closeErr=%v dbErr=%v tombstone=%t live=%t installed=%t listed=%t", closeErr, dbErr, closed, running, inCM, inStore)
				}
				// Local is already tombstoned, so the code alone would pass even
				// without exclusion. Managed is not yet tombstoned and could launch.
				busy := "child lifecycle operation already in progress: " + id
				ce := controllerError(t, err)
				ck.Eq(protocol.ErrNotResumable, ce.Code)
				ck.Eq(busy, ce.Message)
				_, err = c.RespawnChild(ctx, id, "")
				ce = controllerError(t, err)
				ck.Eq(protocol.ErrNotResumable, ce.Code)
				ck.Eq(busy, ce.Message)
				ce = controllerError(t, c.Close(id))
				ck.Eq(protocol.ErrNotExited, ce.Code)
				ck.Eq(busy, ce.Message)
				ck.Eq(protocol.ErrChildExited, controllerError(t, c.validateSendTarget(id)).Code)
				close(barrier.release)
				released = true
				ck.NoError(<-closeDone)
				closed, err := store.IsClosed(ctx, id)
				ck.NoError(err)
				ck.True(closed)
				_, exists := c.st.Get(id)
				ck.False(exists)
				_, exists = c.cm.Get(id)
				ck.False(exists)
				if admin != nil {
					status, err := admin.Status(ctx, connect.NewRequest(&adminpb.StatusRequest{ChildId: id}))
					ck.NoError(err)
					ck.False(status.Msg.GetKnown(), "executor must never have received Launch")
				}
			})
		}
	}
}

// A close retry keeps its snapshot even when Delete committed. Neither
// manual relaunch path may treat that snapshot as permission to launch.
func TestCloseLostAcknowledgementRefusesRelaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	c := newTestController(t)
	store := childstoredb.New(pool)
	c.children = store
	id := newChildID()
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: t.TempDir(), Status: protocol.StatusExited, SessionID: "old-session", StartedAt: time.Now()})
	ck.NoError(c.writeRecord(id))
	ck.NoError(store.Delete(t.Context(), id)) // commit without in-memory cleanup
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	_, err := c.Resume(t.Context(), id, "")
	ck.Eq("child has been closed: "+id, controllerError(t, err).Message)
	_, err = c.RespawnChild(t.Context(), id, "")
	ck.Eq("child has been closed: "+id, controllerError(t, err).Message)
	_, tracked := c.cm.Get(id)
	ck.False(tracked)
	ck.NoError(c.Close(id), "both refused relaunches release their claims for the close retry")
}

func TestCloseAllExitedRechecksSelectionAfterResume(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	c := newTestController(t)
	store := childstoredb.New(pool)
	c.children = store
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	id := newChildID()
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: t.TempDir(), Status: protocol.StatusExited, SessionID: "old-session", StartedAt: time.Now()})
	ck.NoError(c.writeRecord(id))

	// The owner predicate runs after FindByStatus. Finish a real Resume here
	// so the claim is again free while the bulk sweep holds a stale candidate.
	closed, _, err := c.CloseAllExited(0, func(candidate string) bool {
		ck.Eq(id, candidate)
		_, err := c.Resume(t.Context(), id, "")
		ck.NoError(err)
		return true
	})
	ck.NoError(err)
	ck.Empty(closed)
	snap, listed := c.st.Get(id)
	ck.True(listed)
	ck.Eq(protocol.StatusIdle, snap.Status)
	ck.Eq(protocol.ErrNotExited, controllerError(t, c.Close(id)).Code)
	tombstone, err := store.IsClosed(t.Context(), id)
	ck.NoError(err)
	ck.False(tombstone)
}

func wireCloseResumeExecutor(t *testing.T, c *Controller, root, id, ownerID string, observe func(*http.Request)) *executor.AdminServer {
	t.Helper()
	ck := assert.NewAborting(t)
	bin := filepath.Join(root, "test-daraja")
	ck.NoError(os.WriteFile(bin, []byte("#!/bin/sh\nexec /bin/sleep 60\n"), 0700))
	admin := executor.NewAdminServer(executor.AdminOptions{SelfBinary: bin, LaunchKinds: []string{"claude"}, SocketDir: root})
	t.Cleanup(admin.Close)
	srv := executor.NewServer(executor.Options{Root: root, LaunchKinds: []string{"claude"}, NoLSP: true})
	t.Cleanup(func() { _ = srv.Close() })
	reg := darajapool.NewRegistry()
	relay := darajapool.New(reg)
	httpSrv := httptest.NewServer(relay.UpgradeHandler())
	t.Cleanup(httpSrv.Close)
	addr := strings.TrimPrefix(httpSrv.URL, "http://")
	c.WireDaraja(relay, reg, addr)
	a := &relaunchTestAdmin{AdminServer: admin, pool: relay, addr: addr, afterFirst: func() {}}
	t.Cleanup(func() { a.conns.Range(func(k, _ any) bool { _ = k.(net.Conn).Close(); return true }); a.wg.Wait() })
	mux := http.NewServeMux()
	mux.Handle(adminpbconnect.NewAdminServiceHandler(a))
	mux.Handle(executorpbconnect.NewExecutorServiceHandler(srv))
	pool := execpool.New(nil)
	c.execPool, c.execPoolConn = pool, pool
	var handler http.Handler = mux
	if observe != nil {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			observe(r)
			mux.ServeHTTP(w, r)
		})
	}
	live := make(chan struct{}, 1)
	pool.SetOnConnect(func(string) { live <- struct{}{} })
	ticket, err := pool.Tickets().Mint(execpool.TicketGrant{ExecutorID: id, Owner: "close-test", OwnerUserID: ownerID})
	ck.NoError(err)
	host, guest := net.Pipe()
	t.Cleanup(func() { _ = host.Close(); _ = guest.Close() })
	go func() { _ = pool.ServeConn(t.Context(), host) }()
	go func() {
		_ = execpool.Connect(t.Context(), execpool.ConnectOptions{Conn: guest, Ticket: ticket, Handler: handler})
	}()
	select {
	case <-live:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not connect")
	}
	return admin
}
