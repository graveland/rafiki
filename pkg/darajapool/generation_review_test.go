// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
)

func TestDarajaLaunchGenerationTimeoutFencesLateRelayAndAllowsRetry(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	var late relayIdentity
	var starts, reaps int
	admin := &fakeAdminClient{
		launchFn: func(_ context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
			starts++
			switch starts {
			case 1:
				// Run the real authorize step, but pause the relay before
				// installation until Launch's real timer has fired.
				r := httptest.NewRequest(http.MethodGet, "/daraja/connect", nil)
				r.Header.Set("Authorization", "Ticket "+req.Msg.GetTicket())
				var err error
				late, _, err = pool.authorize(r)
				ck.NoError(err)
				ck.True(late.childID == id, "ticket must already be redeemed")
			case 2:
				return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("child is already hosted here"))
			case 3:
				installTestLaunch(t, pool, req.Msg.GetTicket())
			default:
				t.Fatalf("unexpected launch #%d", starts)
			}
			return connect.NewResponse(&adminpb.LaunchResponse{Pid: int32(starts), Pgid: int32(starts)}), nil
		},
		reapFn: func(_ context.Context, req *connect.Request[adminpb.ReapRequest]) (*connect.Response[adminpb.ReapResponse], error) {
			ck.Eq(id, req.Msg.GetChildId())
			reaps++
			return connect.NewResponse(&adminpb.ReapResponse{Reaped: true}), nil
		},
	}
	params := LaunchParams{ExecPool: &fakeExecPool{client: admin}, Pool: pool, Registry: pool.Reg(),
		DialAddr: "/tmp/test.sock", ExecutorID: "exec-1", ChildID: id, Spec: validSpec(), Timeout: 20 * time.Millisecond}
	_, err := Launch(t.Context(), params)
	ck.Error(err)
	ck.StrContains(err.Error(), "did not connect within")
	lc := &liveConn{childID: id, digest: late.digest, done: make(chan struct{}), httpCli: &http.Client{}, daraja: &shutdownProbeClient{}}
	installed := pool.installLive(late, lc, newRelayHolder(id, lc.daraja, nil))
	result, err := Launch(t.Context(), params)
	ck.NoError(err, "retry must reap and launch despite a late relay")
	ck.False(installed, "late relay for timed-out launch was published")
	ck.Eq(1, reaps)
	ck.Eq(int32(3), result.Pid)
}

func TestDarajaLaunchGenerationFailedLaunchDisconnectsPublishedRelay(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	var lc *liveConn
	admin := &fakeAdminClient{launchFn: func(_ context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
		// The relay can beat the admin reply. Simulate a lost admin reply
		// after publication and observe that cleanup removes/closes it.
		installTestLaunch(t, pool, req.Msg.GetTicket())
		lc = pool.conns[id]
		lc.httpCli = &http.Client{}
		lc.daraja = &shutdownProbeClient{}
		_, err := pool.ClientFor(id)
		ck.NoError(err, "relay must be reachable before Launch fails")
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("admin reply lost"))
	}}
	_, err := Launch(t.Context(), LaunchParams{ExecPool: &fakeExecPool{client: admin}, Pool: pool, Registry: pool.Reg(),
		DialAddr: "/tmp/test.sock", ExecutorID: "exec-1", ChildID: id, Spec: validSpec()})
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	_, err = pool.ClientFor(id)
	ck.ErrorIs(err, ErrDarajaLost, "failed launch left its published relay live")
	select {
	case <-lc.done:
	default:
		t.Fatal("failed launch did not close its published relay")
	}
}

func TestDarajaLaunchGenerationRetiredFramesNeverReachSuccessorWatch(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	old := newReplayGeneration(t, pool, id)
	holder := newRelayHolder(id, nil, pool)
	defer holder.cancel()
	holder.reconnectCredential = old.credential
	holder.broadcast(fanEvent{resp: stdout([]byte("before retirement"))})
	ck.Eq(1, len(pool.replay[id]), "live predecessor must belt the frame")
	pool.retire(id, old.digest)
	ck.Eq(0, len(pool.replay[id]), "retirement must drop the belt before any subsequent Ticket")
	// Retirement already cleared the belt; this output arrives afterward.
	holder.broadcast(fanEvent{resp: stdout([]byte("retired"))})
	next := newReplayGeneration(t, pool, id)
	holder.broadcast(fanEvent{resp: exited(3, "")})
	successor := newRelayHolder(id, nil, pool)
	defer successor.cancel()
	successor.reconnectCredential = next.credential
	successor.broadcast(fanEvent{resp: exited(7, "")})
	_, _, err := pool.watchLaunch(id, &old.digest)
	ck.ErrorIs(err, ErrDarajaLost, "retired runner must not drain the successor belt")
	frames, unsub, err := pool.watchLaunch(id, &next.digest)
	ck.NoError(err)
	defer unsub()
	frame, ok := <-frames
	ck.True(ok)
	ck.Eq(int32(7), frame.Response().GetExited().GetExitCode(), "successor Watch saw a retired frame first")
	_, ok = <-frames
	ck.False(ok, "successor got extra replay frames")
}

func newReplayGeneration(t *testing.T, pool *Pool, childID string) relayIdentity {
	t.Helper()
	ck := assert.NewAborting(t)
	ticket, err := pool.reg.MintTicket(childID)
	ck.NoError(err)
	r := httptest.NewRequest(http.MethodGet, "/daraja/connect", nil)
	r.Header = ticketHeader(childID, ticket)
	identity, _, err := pool.authorize(r)
	ck.NoError(err)
	return identity
}

func TestDarajaLaunchGenerationKillRetiresBeforeSuccessfulShutdown(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	auth := newReplayGeneration(t, pool, id)
	called := false
	cli := &shutdownProbeClient{probe: func() {
		called = true
		// This is inside the Shutdown RPC, before reportExit has a chance
		// to retire again. Killing must already fence this Bearer.
		r := httptest.NewRequest(http.MethodGet, "/daraja/connect", nil)
		r.Header.Set("Authorization", "Bearer "+auth.credential)
		r.Header.Set(upgradeconn.HeaderChildID, id)
		_, _, err := pool.authorize(r)
		var refused *upgradeconn.Refusal
		ck.True(errors.As(err, &refused), "Kill left Bearer usable during Shutdown: %v", err)
		ck.Eq(http.StatusUnauthorized, refused.Status)
	}}
	lc := &liveConn{childID: id, digest: auth.digest, done: make(chan struct{}), daraja: cli}
	ck.True(pool.installLive(auth, lc, nil))
	r := newRunner(pool, id, auth.digest)
	ck.NoError(r.Kill())
	ck.True(called)
	code, _ := r.Wait()
	ck.Eq(7, code, "Kill must preserve the successful Shutdown outcome")
}

type shutdownProbeClient struct {
	darajapbconnect.DarajaServiceClient
	probe func()
}

func (c *shutdownProbeClient) Shutdown(context.Context, *connect.Request[darajapb.ShutdownRequest]) (*connect.Response[darajapb.ShutdownResponse], error) {
	c.probe()
	return connect.NewResponse(&darajapb.ShutdownResponse{ExitCode: 7}), nil
}

func TestDarajaLaunchGenerationRelayLookupNeverReopensMissingHolder(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	// Real installs publish both objects atomically. If a future caller
	// supplies only a connection, do not manufacture a generation-less
	// holder. The fixture client cannot open a second Relay.
	pool.conns["c1"] = &liveConn{httpCli: &http.Client{}, daraja: &shutdownProbeClient{}}
	_, err := pool.RelayFor("c1")
	ck.ErrorIs(err, ErrDarajaLost)
}

func TestDarajaLaunchGenerationRetirementFencesInFlightInstall(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	first := newReplayGeneration(t, pool, id)
	inFlight, _, err := pool.reg.rotate(upgradeconn.SchemeBearer, first.credential, id)
	ck.NoError(err)
	ck.Eq(first.digest, inFlight.digest)
	newRunner(pool, id, first.digest).reportExit(0, "")
	ck.False(pool.installLive(inFlight, &liveConn{digest: first.digest}, nil))
	ck.False(pool.reg.CheckCredential(inFlight.credential, id))
}

func TestDarajaLaunchGenerationLateExitDoesNotTouchSuccessor(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	first := newReplayGeneration(t, pool, id)
	old := newRunner(pool, id, first.digest)
	next := newReplayGeneration(t, pool, id)
	cli := &shutdownProbeClient{probe: func() { t.Error("old Shutdown reached successor") }}
	lc := &liveConn{digest: next.digest, done: make(chan struct{}), daraja: cli}
	ck.True(pool.installLive(next, lc, nil))
	old.reportExit(0, "")
	ck.True(pool.reg.CheckCredential(next.credential, id), "old exit revoked successor")
	ck.ErrorIs(old.Terminate(), ErrDarajaLost)
	ck.ErrorIs(old.Kill(), ErrDarajaLost)
	ck.Eq("", old.TerminalLaunchID())
	ck.True(pool.reg.CheckCredential(next.credential, id), "old shutdown revoked successor")
	ck.Eq(lc, pool.connectionForLaunch(id, next.digest), "old exit displaced successor")
}

func TestDarajaLaunchGenerationTicketAdmissionResetsReplay(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	old := newReplayGeneration(t, pool, id)
	pool.stashReplayFor(id, old.credential, fanEvent{resp: exited(3, "")})
	ck.Eq(1, len(pool.replay[id]), "predecessor must have a buffered frame")
	// No retirement: the Ticket itself must clear the predecessor's backlog.
	next := newReplayGeneration(t, pool, id)
	ck.NotEq(old.digest, next.digest)
	ck.Eq(0, len(pool.replay[id]), "new Ticket must reset the belt at admission")
}

func TestDarajaLaunchGenerationDisplacedHolderCannotTakeReplay(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := New(NewRegistry())
	const id = "c1"
	old := newReplayGeneration(t, pool, id)
	holder := newRelayHolder(id, nil, pool)
	defer holder.cancel()
	holder.reconnectCredential = old.credential
	// RelayFor returned the old holder, but a Bearer reconnect rotates its
	// credential before the subscriber takes the holder lock.
	r := httptest.NewRequest(http.MethodGet, "/daraja/connect", nil)
	r.Header = bearerHeader(id, old.credential)
	next, _, err := pool.authorize(r)
	ck.NoError(err)
	ck.Eq(old.digest, next.digest)
	want := stdout([]byte("current holder's replay"))
	pool.stashReplayFor(id, next.credential, fanEvent{resp: want})
	stale, unsub := holder.subscribe()
	defer unsub()
	ck.Eq(0, len(stale), "displaced holder stole replay")
	frames := pool.takeReplayFor(id, next.credential)
	ck.Eq(1, len(frames), "current credential must still be able to take its replay")
	ck.Eq(want, frames[0].Response())
}
