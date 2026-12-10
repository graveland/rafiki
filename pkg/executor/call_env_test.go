package executor_test

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"

	"github.com/multigres/testkit/assert"
)

// executeWithEnv runs one tool call in a workspace under a per-call env and
// returns its result text, failing the test on a failure event. The env map is
// the wire's ExecuteRequest.env: the executor's per-call environment.
func executeWithEnv(t *testing.T, client executorpbconnect.ExecutorServiceClient, ctx context.Context, wsID, tool, input string, env map[string]string) string {
	t.Helper()
	stream, err := client.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:        tool,
		InputJson:   []byte(input),
		WorkspaceId: wsID,
		Env:         env,
	}))
	assert.NewAborting(t).NoError(err, "%s", tool)
	for stream.Receive() {
		switch ev := stream.Msg().Event.(type) {
		case *executorpb.ExecuteResponse_Result:
			var sb strings.Builder
			for _, c := range ev.Result.Content {
				sb.WriteString(c.GetText())
			}
			return sb.String()
		case *executorpb.ExecuteResponse_Failed:
			t.Fatalf("%s failed: %s", tool, ev.Failed.Message)
		}
	}
	t.Fatalf("%s returned no result: %v", tool, stream.Err())
	return ""
}

// TestDescribeReportsCallEnv: the daemon refuses to send ExecuteRequest.env to
// an executor that does not report call_env, because an old executor would
// silently drop the unknown field and run the command with whatever ambient
// credential it has. This executor applies it, so it must say so.
func TestDescribeReportsCallEnv(t *testing.T) {
	c := assert.NewAborting(t)
	srv := executor.NewServer(executor.Options{Root: t.TempDir(), Version: "test"})
	client := newTestClient(t, srv)

	resp, err := client.Describe(context.Background(), connect.NewRequest(&executorpb.DescribeRequest{}))
	c.NoError(err, "Describe")
	c.True(resp.Msg.CallEnv, "Describe must advertise call_env")
}

// TestCallEnvReachesBashAfterTheAgentEnvFilter is the ordering the whole path
// exists for: the workspace environment has been through AgentEnv, which strips
// the DAEMON's database credentials, and a granted PGPASSWORD must still reach
// the shell. It also pins that the call's value wins over a workspace value of
// the same name, and that a call carrying no env sees exactly the workspace
// environment.
func TestCallEnvReachesBashAfterTheAgentEnvFilter(t *testing.T) {
	c := assert.NewAborting(t)
	root := t.TempDir()
	srv := executor.NewServer(executor.Options{
		Root: root, Version: "test",
		Env: []string{"PATH=" + os.Getenv("PATH"), "PGPASSWORD=daemon-credential", "GH_TOKEN=workspace-token"},
	})
	client := newTestClient(t, srv)
	ctx := context.Background()

	prov, err := client.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_env"}))
	c.Require().NoError(err, "Provision")
	wsID := prov.Msg.WorkspaceId
	show := `{"command":"printf %s \"$PGPASSWORD|$GH_TOKEN\""}`

	c.Eq("|workspace-token", strings.TrimSpace(executeWithEnv(t, client, ctx, wsID, "bash", show, nil)),
		"without a call env the workspace env is exactly what it always was: the daemon's PGPASSWORD stripped, its own values present")

	c.Eq("granted-password|granted-token", strings.TrimSpace(executeWithEnv(t, client, ctx, wsID, "bash", show,
		map[string]string{"PGPASSWORD": "granted-password", "GH_TOKEN": "granted-token"})),
		"the call env must be applied after AgentEnv's filter, and win over the workspace's own value")
}

// TestCallEnvReachesAPromotedCall: an auto-background bash call that promotes
// still runs under the call's environment. The promotion happens inside the
// bash tool, so this pins that the env the executor attached to ctx is what the
// promoted job was started with.
func TestCallEnvReachesAPromotedCall(t *testing.T) {
	c := assert.NewAborting(t)
	srv := executor.NewServer(executor.Options{
		Root:             t.TempDir(),
		Version:          "test",
		BashPromoteAfter: 50 * time.Millisecond,
	})
	client := newTestClient(t, srv)
	ctx := context.Background()

	prov, err := client.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_promoted"}))
	c.Require().NoError(err, "Provision")

	stream, err := client.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:           "bash",
		InputJson:      []byte(`{"command":"printf %s \"$GH_TOKEN\"; sleep 30","timeout":20000}`),
		AutoBackground: true,
		Owner:          "owner-1",
		WorkspaceId:    prov.Msg.WorkspaceId,
		Env:            map[string]string{"GH_TOKEN": "granted-token"},
	}))
	c.NoError(err, "Execute")
	var handoff string
	var handle string
	for stream.Receive() {
		switch ev := stream.Msg().Event.(type) {
		case *executorpb.ExecuteResponse_Result:
			for _, block := range ev.Result.Content {
				handoff += block.GetText()
			}
			handle = ev.Result.PromotedJob
		case *executorpb.ExecuteResponse_Failed:
			t.Fatalf("bash failed: %s", ev.Failed.Message)
		}
	}
	c.NoError(stream.Err(), "Execute stream")
	c.NotEq("", handle, "the call must promote; result was %q", handoff)

	deadline := time.Now().Add(10 * time.Second)
	for {
		out, err := client.JobOutput(ctx, connect.NewRequest(&executorpb.JobOutputRequest{Handle: handle}))
		c.NoError(err, "JobOutput")
		c.True(out.Msg.Found, "promoted job output not found")
		if strings.Contains(string(out.Msg.Data), "granted-token") {
			return
		}
		c.False(time.Now().After(deadline), "the promoted job never printed its env; output so far %q", string(out.Msg.Data))
		time.Sleep(50 * time.Millisecond)
	}
}

// TestCallEnvReachesAnExplicitBackgroundJob: a job started with background=true
// runs under the call's environment. The job keeps what it started with, so the
// values have to be resolved at start rather than read when the job exits.
func TestCallEnvReachesAnExplicitBackgroundJob(t *testing.T) {
	c := assert.NewAborting(t)
	srv := executor.NewServer(executor.Options{Root: t.TempDir(), Version: "test"})
	client := newTestClient(t, srv)
	ctx := context.Background()

	prov, err := client.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_bg_env"}))
	c.Require().NoError(err, "Provision")

	stream, err := client.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:        "bash",
		InputJson:   []byte(`{"command":"printf %s \"$GH_TOKEN\""}`),
		Background:  true,
		WorkspaceId: prov.Msg.WorkspaceId,
		Env:         map[string]string{"GH_TOKEN": "granted-token"},
	}))
	c.NoError(err, "Execute")
	var handle string
	for stream.Receive() {
		if h := stream.Msg().GetHandle(); h != "" {
			handle = h
		}
	}
	c.NoError(stream.Err(), "Execute stream")
	c.NotEq("", handle, "background start returned no handle")

	deadline := time.Now().Add(10 * time.Second)
	for {
		out, err := client.JobOutput(ctx, connect.NewRequest(&executorpb.JobOutputRequest{Handle: handle}))
		c.NoError(err, "JobOutput")
		c.True(out.Msg.Found, "job output not found")
		if out.Msg.Exited {
			c.Eq("granted-token", strings.TrimSpace(string(out.Msg.Data)), "the background job's environment")
			return
		}
		c.False(time.Now().After(deadline), "background job never exited")
		time.Sleep(50 * time.Millisecond)
	}
}

// TestCallEnvIsNeverLogged: ExecuteRequest.env carries granted secret values, so
// no executor log line may render the request. The RPC log interceptor is the
// one site that touches the request message, and it is installed here exactly as
// serve installs it; the log level is DEBUG so a debug line would be caught too.
func TestCallEnvIsNeverLogged(t *testing.T) {
	c := assert.NewAborting(t)

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	srv := executor.NewServer(executor.Options{Root: t.TempDir(), Version: "test"})
	client := newTestClientWithOptions(t, srv, connect.WithInterceptors(executor.NewRPCInterceptor()))
	ctx := context.Background()

	prov, err := client.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_log"}))
	c.Require().NoError(err, "Provision")

	const secret = "value-should-not-log-1234"
	env := map[string]string{"X_SECRET": secret}
	wsID := prov.Msg.WorkspaceId

	executeWithEnv(t, client, ctx, wsID, "bash", `{"command":"printf %s \"$X_SECRET\""}`, env)

	// The explicit background path logs its own RPC line, so cover it too.
	stream, err := client.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:        "bash",
		InputJson:   []byte(`{"command":"printf %s \"$X_SECRET\""}`),
		Background:  true,
		WorkspaceId: wsID,
		Env:         env,
	}))
	c.NoError(err, "Execute background")
	for stream.Receive() {
	}
	c.NoError(stream.Err(), "Execute background stream")

	logged := buf.String()
	c.True(strings.Contains(logged, "executor rpc"), "fixture: the RPC log line must have been written, so the assertion below is not vacuous; got %q", logged)
	c.NotStrContains(logged, secret, "a call's secret env value reached the log: %s", logged)
}
