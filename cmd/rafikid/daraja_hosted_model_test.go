// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

// Match the bounded relay tail in cmd/rafiki.
const hostedModelRelayTailGrace = 5 * time.Second

// Re-exec the test binary via real Admin.Launch, with its real proof pipe.
// Only the transport fault and the fixture's CLI/env plumbing are synthetic;
// the Host latches, signals and waits for a real OS subprocess, and Admin
// consumes the byte only after reaping this Host and retiring the slot.
func TestDarajaHostedModelPeer(t *testing.T) {
	dir := os.Getenv("RAFIKI_TEST_HOSTED_MODEL")
	if dir == "" {
		return
	}
	ck := assert.NewAborting(t)
	arg := func(name string) string {
		i := slices.Index(os.Args, name)
		if i < 0 || i+1 >= len(os.Args) {
			return ""
		}
		return os.Args[i+1]
	}
	key := launchevidence.Key{ChildID: arg("--child-id"), LaunchID: os.Getenv(launchevidence.IDEnv)}
	ck.True(key.Valid())
	ck.Eq("3,4", os.Getenv(launchevidence.ControlEnv))
	life, proof := os.NewFile(3, "lifeline"), os.NewFile(4, "proof")
	defer life.Close()
	defer proof.Close()
	var appendix string
	if path := arg("--append-system-prompt-file"); path != "" {
		b, err := os.ReadFile(path)
		ck.NoError(err)
		appendix = string(b)
	}
	host := daraja.NewHost(daraja.HostOptions{Binary: arg("--binary"), Cwd: dir,
		LaunchKey: key, LaunchDir: os.Getenv(launchevidence.DirEnv),
		Env: []string{"PATH=/usr/bin:/bin", "HOME=" + dir}, EnvOverride: true,
		Spec: daraja.ChildSpec{Kind: daraja.KindClaude, Model: arg("--model"), ResumeSession: arg("--resume"), AppendSystemPrompt: appendix}})
	defer func() { _, _, _ = host.Shutdown(0) }()
	ck.NoError(host.Start())
	srv := daraja.NewServer(host)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, life); cancel() }()
	_, handler := srv.Routes()
	lost := filepath.Join(dir, key.LaunchID+".lost")
	_, shutdown := darajapbconnect.NewDarajaServiceHandler(hostedShutdownFault{Server: srv, faultFile: lost})
	mux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != darajapbconnect.DarajaServiceShutdownProcedure {
			handler.ServeHTTP(w, r)
			return
		}
		_ = os.WriteFile(filepath.Join(dir, key.LaunchID+".stopping"), nil, 0600)
		time.Sleep(500 * time.Millisecond) // spend part of stop budget before first exact query
		shutdown.ServeHTTP(w, r)
	})
	connected := make(chan error, 1)
	go func() {
		connected <- daraja.Connect(ctx, daraja.ConnectOptions{SocketPath: arg("--connect-socket"), ChildID: key.ChildID,
			Ticket: os.Getenv("RAFIKI_DARAJA_TICKET"), Handler: mux})
	}()
	var connectErr error
	select {
	case <-srv.ShutdownRequested():
		// Like serveDarajaConnection, stop reconnects without closing the
		// active inverted server. ShutdownRequested precedes the reply;
		// even ServeHTTP returning doesn't guarantee the bytes were flushed.
		cancel()
		tail := time.NewTimer(hostedModelRelayTailGrace)
		defer tail.Stop()
		select {
		case connectErr = <-connected: // daemon closed the relay
		case <-tail.C:
		}
	case <-ctx.Done():
	case connectErr = <-connected:
		// The busy-slot fixture models a detached but live Host. Let the
		// executor, not the disconnected relay, own its remaining lifetime.
		if hostedFileExists(filepath.Join(dir, key.LaunchID+".detached")) {
			<-ctx.Done()
		}
	}
	cancel()
	if connectErr != nil && !errors.Is(connectErr, context.Canceled) && !errors.Is(connectErr, daraja.ErrRejected) {
		t.Errorf("hosted Daraja connection: %v", connectErr)
	}
	if hostedFileExists(lost) {
		until := time.Now().Add(8 * time.Second)
		for !hostedFileExists(lost+".release") && time.Now().Before(until) {
			time.Sleep(5 * time.Millisecond)
		}
	}
	_, _, err := host.Shutdown(time.Second)
	ck.NoError(err)
	if host.TerminalLaunchID() == key.LaunchID {
		_, err = proof.Write([]byte{1})
		ck.NoError(err)
	}
}

func hostedFileExists(path string) bool { _, err := os.Stat(path); return err == nil }

type hostedShutdownFault struct {
	*daraja.Server
	faultFile string
}

func (f hostedShutdownFault) Shutdown(ctx context.Context, req *connect.Request[darajapb.ShutdownRequest]) (*connect.Response[darajapb.ShutdownResponse], error) {
	out, err := f.Server.Shutdown(ctx, req)
	if err == nil && hostedFileExists(f.faultFile) {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("fixture lost Shutdown acknowledgement"))
	}
	return out, err
}

type hostedQueryHook func(context.Context, *adminpb.QueryLaunchRequest, *adminpb.QueryLaunchResponse) error

type hostedModelAdmin struct {
	*executor.AdminServer
	launches, reaps atomic.Int32
	queryHook       atomic.Pointer[hostedQueryHook]
}

func (a *hostedModelAdmin) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	a.launches.Add(1)
	return a.AdminServer.Launch(ctx, req)
}

func (a *hostedModelAdmin) Reap(ctx context.Context, req *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error) {
	a.reaps.Add(1)
	return a.AdminServer.Reap(ctx, req)
}

func (a *hostedModelAdmin) QueryLaunch(ctx context.Context, req *connect.Request[adminpb.QueryLaunchRequest]) (*connect.Response[adminpb.QueryLaunchResponse], error) {
	out, err := a.AdminServer.QueryLaunch(ctx, req)
	if hook := a.queryHook.Load(); err == nil && hook != nil {
		err = (*hook)(ctx, req.Msg, out.Msg)
	}
	return out, err
}

type hostedModelFixture struct {
	c       *Controller
	vault   *vaultLifecycleFixture
	admin   *hostedModelAdmin
	client  rafikiv1connect.ControlClient
	dir, id string
}

func newHostedModelFixture(t *testing.T) *hostedModelFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	c := f.c
	c.pool, c.children = f.pool, childstoredb.New(f.pool)
	c.daemonID = "hosted-model-" + uuid.NewString()
	u, _, err := usersdb.NewPostgresStore(f.pool).Create(t.Context(), users.NewUser{Username: uniqueForkName("hosted")})
	ck.NoError(err)
	owner := u.ID
	dir, a := wireHostedModelPeer(t, c, owner, "#!/bin/sh\nprintf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"hosted-session\"}'\nwhile read -r line; do :; done\n")
	srv := connectapi.NewServer(nil)
	srv.SetChildLifecycle(connectLifecycle{c: c})
	srv.SetInbox(connectAccepter{c: c})
	id := "c_hosted_" + uuid.NewString()
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: dir, Model: "claude-opus-4-6", Provider: "anthropic",
		Status: protocol.StatusExited, SessionID: "hosted-session", OwnerUserID: owner, ExecutorSet: []string{u1ExecutorID},
		Labels: map[string]string{"rafiki/executor": u1ExecutorID, "rafiki/daemon": c.daemonID, "owner": owner}})
	ck.NoError(c.writeRecord(id))
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id=$1`, id)
	})
	_, err = c.Resume(t.Context(), id, "")
	ck.NoError(err)
	return &hostedModelFixture{c, f, a, mountPathSyncRoute(t, srv), dir, id}
}

func wireHostedModelPeer(t *testing.T, c *Controller, owner, script string) (string, *hostedModelAdmin) {
	t.Helper()
	ck := assert.NewAborting(t)
	dir := t.TempDir()
	stub, self := filepath.Join(dir, "claude"), filepath.Join(dir, "host")
	ck.NoError(os.WriteFile(stub, []byte(script), 0700))
	ck.NoError(os.WriteFile(self, []byte("#!/bin/sh\nexec "+strconv.Quote(os.Args[0])+` -test.run='^TestDarajaHostedModelPeer$' -- "$@"`+"\n"), 0700))
	reg := darajapool.NewRegistry()
	remote := darajapool.New(reg)
	socket := filepath.Join(testSocketDir(t), "relay.sock")
	ln, err := net.Listen("unix", socket)
	ck.NoError(err)
	relay := &http.Server{Handler: remote.UpgradeHandler(), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = relay.Serve(ln) }()
	t.Cleanup(func() { _ = relay.Close() })
	c.WireDaraja(remote, reg, socket)
	a := &hostedModelAdmin{AdminServer: executor.NewAdminServer(executor.AdminOptions{
		SelfBinary: self, ChildBinary: stub, SocketDir: dir, ConnectSocket: socket,
		LaunchDir: filepath.Join(dir, "launches"), LaunchKinds: []string{"claude"},
		Env: []string{"HOME=" + dir, "PATH=/usr/bin:/bin", "RAFIKI_TEST_HOSTED_MODEL=" + dir, "GORACE=atexit_sleep_ms=0"},
	})}
	t.Cleanup(a.Close)
	ex := executor.NewServer(executor.Options{Root: dir, LaunchKinds: []string{"claude"}, NoLSP: true})
	t.Cleanup(func() { _ = ex.Close() })
	pool := execpool.New(nil)
	c.execPool, c.execPoolConn = pool, pool
	mountExactStopPeer(t, pool, u1ExecutorID, owner, a, ex)
	return dir, a
}

func (f *hostedModelFixture) model(ctx context.Context) error {
	_, err := f.client.Send(ctx, connect.NewRequest(&pb.SendRequest{ChildId: f.id, Mode: pb.SendMode_SEND_MODE_PROMPT,
		Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "/model claude-sonnet-5"}}}}}))
	return err
}

func (f *hostedModelFixture) snapshot() childstore.Snapshot { s, _ := f.c.st.Get(f.id); return s }

func TestDarajaHostedModelLostAckGetsFullQueryWindow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	old := bindingOf(f.snapshot())
	wrapper, live := f.c.cm.Get(f.id)
	ck.True(live)
	lost := filepath.Join(f.dir, old.launch+".lost")
	ck.NoError(os.WriteFile(lost, nil, 0600))
	var queried, proved atomic.Bool
	hook := hostedQueryHook(func(ctx context.Context, req *adminpb.QueryLaunchRequest, out *adminpb.QueryLaunchResponse) error {
		if req.GetLaunchId() != old.launch || req.GetChildId() != f.id {
			return errors.New("query not pinned to predecessor")
		}
		if !queried.Swap(true) {
			if out.GetOutcome() == adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED {
				return errors.New("fixture did not hold the old Admin slot")
			}
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) < exactStopWindow-250*time.Millisecond {
				t.Errorf("reconciliation did not receive its own full deadline: %s", time.Until(deadline))
			}
			return os.WriteFile(lost+".release", nil, 0600)
		}
		if out.GetOutcome() == adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED {
			proved.Store(true)
		}
		return nil
	})
	f.admin.queryHook.Store(&hook)
	ck.NoError(f.model(t.Context()))
	_, terminal := wrapper.ManagedLaunch()
	ck.Eq("", terminal, "old live wrapper never received a proof ACK")
	ck.Error(wrapper.StopRunner(), "old wrapper retained its failed Shutdown result")
	ck.True(proved.Load(), "mounted /model required exact REAPED from real Admin")
	ck.NotEq(old.launch, bindingOf(f.snapshot()).launch)
	ck.Eq("claude-sonnet-5", f.snapshot().Model)
}

func TestDarajaHostedModelConcurrentKillStopsReplacement(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	old := bindingOf(f.snapshot())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	model := make(chan error, 1)
	go func() { model <- f.model(ctx) }()
	waitForVaultLifecycle(t, "live hosted Shutdown admission", func() bool {
		return hostedFileExists(filepath.Join(f.dir, old.launch+".stopping"))
	})
	ck.True(f.c.spawnClaims.relaunching(f.id))
	_, err := f.client.Kill(ctx, connect.NewRequest(&pb.KillRequest{ChildId: f.id}))
	ck.NoError(err)
	ck.NoError(<-model)
	ck.Eq(int32(2), f.admin.launches.Load())
	ck.Eq(protocol.StatusExited, f.snapshot().Status)
	ck.Eq("claude-sonnet-5", f.snapshot().Model)
	ck.True(hostedFileExists(filepath.Join(f.dir, bindingOf(f.snapshot()).launch+".stopping")), "Kill must actually reach the replacement Host")
}

func TestDarajaHostedModelLiveMismatchDoesNotStopOrFinishKill(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	old := bindingOf(f.snapshot())
	ch, _ := f.c.cm.Get(f.id)
	mismatch := uuid.NewString()
	ck.NoError(f.c.st.Update(f.id, func(s *childstore.Session) { s.Labels[childstore.DarajaLaunchLabel] = mismatch }))
	_, err := f.vault.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=jsonb_set(labels,ARRAY[$2],to_jsonb($3::text)) WHERE child_id=$1`, f.id, childstore.DarajaLaunchLabel, mismatch)
	ck.NoError(err)
	compactions := &noOpenCompaction{}
	f.c.compactions = compactions
	err = f.model(t.Context())
	ck.Error(err)
	ck.StrContains(err.Error(), "nothing was stopped")
	ck.Eq(int32(2), compactions.opens.Load(), "only slash and switch admission read compaction state, no finish-kill read")
	after, _ := f.c.cm.Get(f.id)
	ck.True(ch == after)
	ck.False(hostedFileExists(filepath.Join(f.dir, old.launch+".stopping")))
	ck.Eq(int32(1), f.admin.launches.Load())
}

func TestDarajaHostedModelRechecksDurableBeforeLaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	old := f.snapshot()
	var changed atomic.Bool
	hook := hostedQueryHook(func(ctx context.Context, _ *adminpb.QueryLaunchRequest, out *adminpb.QueryLaunchResponse) error {
		if out.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED || changed.Swap(true) {
			return nil
		}
		// The exact proof just arrived, but before BeforeLaunch the durable
		// binding changes without changing the daemon's cached snapshot.
		_, err := f.vault.pool.Exec(ctx, `UPDATE conversations.child SET labels=jsonb_set(labels,ARRAY['rafiki/executor'],to_jsonb('different-pin'::text)) WHERE child_id=$1`, f.id)
		return err
	})
	f.admin.queryHook.Store(&hook)
	err := f.model(t.Context())
	ck.Error(err)
	ck.StrContains(err.Error(), "cannot verify current owned Claude launch binding")
	ck.True(changed.Load())
	ck.Eq(int32(1), f.admin.launches.Load())
	ck.Eq(old.Model, f.snapshot().Model)
}

func TestDarajaHostedModelBusySlotLeavesSuccessorLive(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	old := f.snapshot()
	id := uuid.NewString()
	var occupied atomic.Bool
	hook := hostedQueryHook(func(ctx context.Context, _ *adminpb.QueryLaunchRequest, out *adminpb.QueryLaunchResponse) error {
		if out.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED || occupied.Swap(true) {
			return nil
		}
		_, err := darajapool.Launch(ctx, darajapool.LaunchParams{ExecPool: f.c.execPoolConn, Pool: f.c.darajaPool,
			Registry: f.c.darajaReg, DialAddr: f.c.darajaDialAddr, ExecutorID: u1ExecutorID, ChildID: f.id,
			LaunchID: id, Cwd: f.dir, Spec: &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE, Claude: &darajapb.ClaudeParams{}}})
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(f.dir, id+".detached"), nil, 0600); err != nil {
			return err
		}
		f.c.darajaReg.Forget(f.id) // prevent relay reconnection after eviction
		f.c.darajaPool.Evict(f.id)
		if _, err := f.c.darajaPool.ClientFor(f.id); err == nil {
			return errors.New("successor still registered in the daemon pool")
		}
		return nil
	})
	f.admin.queryHook.Store(&hook)
	err := f.model(t.Context())
	ck.True(occupied.Load())
	ck.Eq(int32(0), f.admin.reaps.Load(), "must not reap by child ID")
	ck.Error(err)
	ck.StrContains(err.Error(), "already hosted")
	ck.Eq(int32(3), f.admin.launches.Load(), "only initial, competing, and guarded (refused) launches")
	waitForVaultLifecycle(t, "successor process evidence", func() bool {
		r, err := launchevidence.Read((launchevidence.Key{ChildID: f.id, LaunchID: id}).Path(filepath.Join(f.dir, "launches")))
		if err != nil {
			return false
		}
		start, gone, err := launchevidence.Process(r.PID)
		return err == nil && !gone && start == r.Start
	})
	ck.Eq(old.Model, f.snapshot().Model)
}

func TestVaultLifecycleDarajaHostedModel(t *testing.T) {
	for _, mode := range []string{"live-end-after-claim", "running-job", "reopen", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := newHostedModelFixture(t)
			v := f.vault
			v.putToken(t, f.id, v.now.Add(time.Hour))
			var lease string
			if mode == "reopen" || mode == "rollback" {
				ck.NoError(v.rt.store.MarkTokenRevoked(t.Context(), f.id))
			} else {
				lease = v.putLease(t, f.id, "live-hosted-"+uuid.NewString(), v.now.Add(time.Hour))
			}
			if mode == "running-job" || mode == "rollback" {
				f.c.jobRunning = map[string]map[string]jobRef{u1ExecutorID: {"job": {owner: f.id, command: "sleep 60"}}}
			}
			if mode == "rollback" {
				// Admin uses its valid executor cwd; make the daemon's later
				// child.Spawn (after reopening the Vault row) reject the cwd.
				ck.NoError(f.c.st.Update(f.id, func(s *childstore.Session) { s.Cwd = "relative" }))
			}
			if lease != "" {
				// Retire the actual Host, but fail proof delivery while /model
				// still owns the claim. Nothing else may end Vault in that gap.
				hook := hostedQueryHook(func(ctx context.Context, _ *adminpb.QueryLaunchRequest, out *adminpb.QueryLaunchResponse) error {
					if out.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED {
						return nil
					}
					f.c.maybeEndVault(f.id)
					if mode == "live-end-after-claim" && !slices.Contains(v.life.pendingEndList(), f.id) {
						t.Error("end of use did not defer to the live /model claim")
					}
					return connect.NewError(connect.CodeUnavailable, errors.New("withhold exact proof after real stop"))
				})
				f.admin.queryHook.Store(&hook)
			}
			err := f.model(t.Context())
			switch mode {
			case "reopen":
				ck.NoError(err)
				expires, revoked := v.tokenExpiry(t, f.id)
				ck.False(revoked)
				ck.True(expires.Before(time.Now().Add(time.Second)))
				ck.Eq("claude-sonnet-5", f.snapshot().Model)
			case "rollback":
				ck.Error(err)
				ck.StrContains(err.Error(), "cwd must be absolute")
				ck.Eq(int32(2), f.admin.launches.Load())
				ck.True(v.revoked(t, f.id), "failed guarded activation must restore tombstone")
				ck.Eq("claude-opus-4-6", f.snapshot().Model)
			default:
				ck.Error(err)
				ck.StrContains(err.Error(), "UNKNOWN")
				ck.Eq(protocol.StatusExited, f.snapshot().Status)
				ck.Eq(int32(1), f.admin.launches.Load())
				if mode == "running-job" {
					f.c.maybeEndVault(f.id)
					ck.False(v.revoked(t, f.id))
					ck.False(v.resolutionEnded(t, lease))
					f.c.handleJobEvent(execpool.JobEvent{ExecutorID: u1ExecutorID, Kind: execpool.JobEventExited, Handle: "job", Owner: f.id, Command: "sleep 60"})
				}
				waitForVaultLifecycle(t, "end Vault use after claim/job", func() bool { return v.revoked(t, f.id) && v.resolutionEnded(t, lease) })
			}
		})
	}
}

func TestDarajaKillCascadeReportsUnconfirmedExitedChild(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	id := f.id + "_exited"
	f.c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited,
		OwnerUserID: f.snapshot().OwnerUserID, Labels: map[string]string{childstore.LabelParent: f.id, childstore.LabelRoot: f.id,
			"rafiki/executor": u1ExecutorID, childstore.DarajaLaunchLabel: uuid.NewString()}})
	_, err := f.client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
	ck.Eq(protocol.ErrExitedStopUnconfirmed, rpcreason.Reason(err))
	ck.StrContains(err.Error(), "stop was not confirmed")
	res, err := f.client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: f.id, Scope: pb.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS}))
	ck.NoError(err)
	ck.EqDeep([]string{id}, res.Msg.GetStopUnconfirmedIds())
	ck.Empty(res.Msg.GetDescendantIds())
	ck.Eq(protocol.StatusExited, f.snapshot().Status)
	closed, err := f.client.Close(t.Context(), connect.NewRequest(&pb.CloseRequest{ChildId: f.id, Scope: pb.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS}))
	ck.NoError(err)
	ck.EqDeep([]string{id}, closed.Msg.GetDescendantIds())
}

func TestDarajaKillCascadeReportsUnconfirmedRoot(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	root := f.id + "_root"
	f.c.st.Insert(&childstore.Session{ChildID: root, Kind: protocol.KindClaude, Status: protocol.StatusExited,
		OwnerUserID: f.snapshot().OwnerUserID, Labels: map[string]string{"rafiki/daemon": f.c.daemonID,
			"rafiki/executor": u1ExecutorID, childstore.DarajaLaunchLabel: uuid.NewString()}})
	_, err := f.c.st.SetLabels(f.id, map[string]string{childstore.LabelParent: root, childstore.LabelRoot: root}, nil)
	ck.NoError(err)
	res, err := f.client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: root, Scope: pb.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS}))
	ck.NoError(err)
	ck.Eq(root, res.Msg.GetChildId())
	ck.EqDeep([]string{root}, res.Msg.GetStopUnconfirmedIds())
	ck.EqDeep([]string{f.id}, res.Msg.GetDescendantIds())
	ck.Nil(res.Msg.ExitCode, "no exit code for an unconfirmed target")
	ck.Empty(res.Msg.GetSignal(), "no stop signal for an unconfirmed target")
	ck.Eq(protocol.StatusExited, f.snapshot().Status)
}

func TestDarajaKillCascadeReportsForeignExitedWithoutContact(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newHostedModelFixture(t)
	id, launch := f.id+"_foreign", uuid.NewString()
	// Give the foreign row a real, reachable Host, but no local runner.
	_, err := darajapool.Launch(t.Context(), darajapool.LaunchParams{ExecPool: f.c.execPoolConn, Pool: f.c.darajaPool,
		Registry: f.c.darajaReg, DialAddr: f.c.darajaDialAddr, ExecutorID: u1ExecutorID, ChildID: id, LaunchID: launch,
		Cwd: f.dir, Spec: &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE, Claude: &darajapb.ClaudeParams{}}})
	ck.NoError(err)
	f.c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited,
		OwnerUserID: f.snapshot().OwnerUserID, Labels: map[string]string{childstore.LabelParent: f.id, childstore.LabelRoot: f.id,
			"rafiki/daemon": "another-daemon", "rafiki/executor": u1ExecutorID, childstore.DarajaLaunchLabel: launch}})
	var queries atomic.Int32
	hook := hostedQueryHook(func(_ context.Context, req *adminpb.QueryLaunchRequest, _ *adminpb.QueryLaunchResponse) error {
		if req.GetChildId() == id {
			queries.Add(1)
		}
		return nil
	})
	f.admin.queryHook.Store(&hook)
	res, err := f.client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: f.id, Scope: pb.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS}))
	ck.NoError(err)
	ck.EqDeep([]string{id}, res.Msg.GetStopUnconfirmedIds())
	ck.Empty(res.Msg.GetDescendantIds())
	ck.Eq(protocol.StatusExited, f.snapshot().Status)
	ck.Eq(int32(0), queries.Load(), "sweep must not query the foreign Host")
	ck.False(hostedFileExists(filepath.Join(f.dir, launch+".stopping")), "sweep must not stop the foreign Host")
	_, err = f.client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
	ck.Eq(int32(0), queries.Load(), "direct Kill must not query the foreign Host")
	ck.False(hostedFileExists(filepath.Join(f.dir, launch+".stopping")), "direct Kill must not stop the foreign Host")
	ck.Eq(protocol.ErrExitedStopUnconfirmed, rpcreason.Reason(err))
	ck.ErrorContains(err, "stop was not confirmed; child is owned by another daemon")
}
