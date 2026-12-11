package execpool

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

// callEnvFakeExecutor answers Execute and StartJob, recording the environment
// each request carried. sent counts the requests that reached it, so a test can
// tell a refusal from a call.
type callEnvFakeExecutor struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	env  map[string]string
	sent int
}

func (f *callEnvFakeExecutor) Execute(_ context.Context, req *connect.Request[executorpb.ExecuteRequest], stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
	f.sent++
	f.env = req.Msg.GetEnv()
	if req.Msg.GetBackground() {
		return stream.Send(&executorpb.ExecuteResponse{Event: &executorpb.ExecuteResponse_Handle{Handle: "job-1"}})
	}
	return stream.Send(textResult("ok"))
}

// callEnvClient builds an executorClient over a real Connect transport with the
// given call_env capability and owner, so the request the fake receives is the
// one the daemon built.
func callEnvClient(t *testing.T, callEnv bool, owner string, fake *callEnvFakeExecutor) *executorClient {
	t.Helper()
	_, handler := executorpbconnect.NewExecutorServiceHandler(fake)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return &executorClient{
		inner:       executorpbconnect.NewExecutorServiceClient(srv.Client(), srv.URL),
		inflight:    &inFlight{},
		callEnv:     callEnv,
		executorID:  "e-1",
		ownerUserID: owner,
	}
}

// secretCtx is a call carrying granted values for owner.
func secretCtx(owner string) context.Context {
	return tools.WithCallEnvOwner(
		tools.WithCallEnv(context.Background(), map[string]string{"GH_TOKEN": "ghp_secret_value"}), owner)
}

// TestCallEnvReachesTheExecuteRequest pins the wire: a call carrying an
// environment sends it as ExecuteRequest.env.
func TestCallEnvReachesTheExecuteRequest(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, true, "u-1", fake)

	_, err := ec.Execute(secretCtx("u-1"), "bash", json.RawMessage(`{"command":"echo $GH_TOKEN"}`))
	c.NoError(err)
	c.Eq(1, fake.sent, "the call reached the executor")
	c.EqDiff(map[string]string{"GH_TOKEN": "ghp_secret_value"}, fake.env, "the environment rides the request")
}

// TestCallEnvAbsentForAnOrdinaryCall pins that an ordinary call sends no
// environment at all: the field is absent unless a secret was used.
func TestCallEnvAbsentForAnOrdinaryCall(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, true, "u-1", fake)

	_, err := ec.Execute(context.Background(), "bash", json.RawMessage(`{"command":"true"}`))
	c.NoError(err)
	c.Empty(fake.env, "no environment without a grant")
}

// TestCallEnvRefusedWithoutTheCapability pins the fail-closed rule at the
// sender: an executor whose Describe did not report call_env would silently
// drop the field and run the command with whatever ambient credential the
// machine has, so the daemon refuses to send at all.
func TestCallEnvRefusedWithoutTheCapability(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, false, "u-1", fake)

	ctx := secretCtx("u-1")
	_, err := ec.Execute(ctx, "bash", json.RawMessage(`{"command":"true"}`))
	c.Error(err, "an executor without call_env must be refused")
	c.StrContains(err.Error(), "does not support secrets; upgrade it", "the refusal names the fix")
	c.Eq(0, fake.sent, "nothing was sent")

	_, err = ec.StartJob(ctx, "sleep 1")
	c.Error(err, "the background path is refused the same way")
	c.Eq(0, fake.sent, "no job was started")
}

// TestCallEnvReachesTheStartJob pins the background path: a job keeps the
// environment it starts with, so the values travel on the request that starts
// it.
func TestCallEnvReachesTheStartJob(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, true, "u-1", fake)

	handle, err := ec.StartJob(secretCtx("u-1"), "sleep 1")
	c.NoError(err)
	c.Eq("job-1", handle)
	c.EqDiff(map[string]string{"GH_TOKEN": "ghp_secret_value"}, fake.env, "the job's environment travels with its start request")
}

// TestCallEnvReachesTheWorkspaceExecuteRequest pins the workspace-scoped client,
// which is the one a bound executor actually calls: it builds its own request
// and must carry the environment too.
func TestCallEnvReachesTheWorkspaceExecuteRequest(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, true, "u-1", fake)
	wc := &workspaceClient{executorClient: ec, workspaceID: "ws-1"}

	ctx := secretCtx("u-1")
	_, err := wc.Execute(ctx, "bash", json.RawMessage(`{"command":"true"}`))
	c.NoError(err)
	c.EqDiff(map[string]string{"GH_TOKEN": "ghp_secret_value"}, fake.env)

	fake.env = nil
	_, err = wc.StartJob(ctx, "sleep 1")
	c.NoError(err)
	c.EqDiff(map[string]string{"GH_TOKEN": "ghp_secret_value"}, fake.env, "the workspace job carries it too")
}

// TestCallEnvRefusedOnTheWorkspaceClient pins the same refusal on the client a
// bound executor uses.
func TestCallEnvRefusedOnTheWorkspaceClient(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	wc := &workspaceClient{executorClient: callEnvClient(t, false, "u-1", fake), workspaceID: "ws-1"}

	_, err := wc.Execute(secretCtx("u-1"), "bash", json.RawMessage(`{"command":"true"}`))
	c.Error(err)
	c.Eq(0, fake.sent, "nothing was sent")
}

// TestCallEnvPoolCapabilities pins the two answers the resolver reads from the
// pool: who an executor serves, and whether it advertised call_env.
func TestCallEnvPoolCapabilities(t *testing.T) {
	c := assert.NewAborting(t)
	p := New(nil)
	p.live["e-1"] = &liveConn{
		executor: executors.Executor{ID: "e-1", OwnerUserID: "u1"},
		describe: &executorpb.DescribeResponse{CallEnv: true},
	}
	p.live["e-2"] = &liveConn{
		executor: executors.Executor{ID: "e-2", OwnerUserID: "u1"},
		describe: &executorpb.DescribeResponse{},
	}

	c.True(p.SupportsCallEnv("e-1"), "e-1 reported call_env")
	c.False(p.SupportsCallEnv("e-2"), "e-2 did not report call_env")
	c.False(p.SupportsCallEnv("unknown"), "an executor with no live connection cannot take an environment")
	c.Eq("u1", p.OwnerOf("e-1"))
	c.Eq("", p.OwnerOf("unknown"), "an unknown executor has no owner")
}

// TestCallEnvFailureMessageNamesTheExecutor pins that the refusal is actionable:
// it names the machine whose binary needs upgrading.
func TestCallEnvFailureMessageNamesTheExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	ec := callEnvClient(t, false, "u-1", &callEnvFakeExecutor{})
	_, err := ec.Execute(secretCtx("u-1"), "bash", nil)
	c.Error(err)
	c.True(strings.HasPrefix(err.Error(), "executor e-1 does not support secrets"),
		"got %q", err.Error())
}

// TestCallEnvRefusedForAnotherOwnersExecutor pins the send-time ownership check.
// The resolver verified the executor it resolved, but the binding can choose a
// different one before the call is dispatched; the values must never land on a
// machine another user owns, so the connection that actually carries them
// compares its own owner with the one the call recorded.
func TestCallEnvRefusedForAnotherOwnersExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, true, "u-somebody-else", fake)

	_, err := ec.Execute(secretCtx("u-1"), "bash", json.RawMessage(`{"command":"true"}`))
	c.Error(err, "values for u-1 must not be sent to an executor of another owner")
	c.StrContains(err.Error(), "executor e-1", "the refusal names the executor")
	c.StrContains(err.Error(), "not owned by the owner", "the refusal says what is wrong")
	c.Eq(0, fake.sent, "nothing was sent")

	_, err = ec.StartJob(secretCtx("u-1"), "sleep 1")
	c.Error(err, "the background path is refused the same way")
	c.Eq(0, fake.sent, "no job was started")

	wc := &workspaceClient{executorClient: ec, workspaceID: "ws-1"}
	_, err = wc.Execute(secretCtx("u-1"), "bash", json.RawMessage(`{"command":"true"}`))
	c.Error(err, "the workspace client is refused the same way")
	c.Eq(0, fake.sent, "nothing was sent")
}

// TestCallEnvRefusedWithoutARecordedOwner pins the other half: a call carrying
// values with no owner cannot be verified against the connection, so it is
// refused rather than sent on trust.
func TestCallEnvRefusedWithoutARecordedOwner(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &callEnvFakeExecutor{}
	ec := callEnvClient(t, true, "u-1", fake)

	ctx := tools.WithCallEnv(context.Background(), map[string]string{"GH_TOKEN": "ghp_secret_value"})
	_, err := ec.Execute(ctx, "bash", json.RawMessage(`{"command":"true"}`))
	c.Error(err, "values with no owner must not be sent")
	c.StrContains(err.Error(), "no owner to verify", "the refusal says why")
	c.Eq(0, fake.sent, "nothing was sent")
}
