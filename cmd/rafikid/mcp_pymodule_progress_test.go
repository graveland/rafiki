// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpserver"
)

const pyProgressInterval = 40 * time.Millisecond

// delayedExecuteHandler answers Execute with one result after delay, or ends
// early when the call's context is canceled, recording that it saw the cancel.
type delayedExecuteHandler struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	delay    time.Duration
	text     string
	canceled chan struct{}
}

func (h *delayedExecuteHandler) Execute(
	ctx context.Context,
	_ *connect.Request[executorpb.ExecuteRequest],
	stream *connect.ServerStream[executorpb.ExecuteResponse],
) error {
	select {
	case <-time.After(h.delay):
	case <-ctx.Done():
		close(h.canceled)
		return ctx.Err()
	}
	return stream.Send(&executorpb.ExecuteResponse{
		Event: &executorpb.ExecuteResponse_Result{Result: &executorpb.Result{
			Content: []*executorpb.ContentBlock{{Block: &executorpb.ContentBlock_Text{Text: h.text}}},
		}},
	})
}

// pyRunProgressFixture serves a face-shaped MCP endpoint exposing only the MCP
// pymodule_run tool, backed by a fake executor that takes delay to answer, with
// the same per-POST middleware the face installs.
func pyRunProgressFixture(t *testing.T, delay time.Duration) (*httptest.Server, *delayedExecuteHandler) {
	t.Helper()
	h := &delayedExecuteHandler{delay: delay, text: "ran ok", canceled: make(chan struct{})}
	mux := http.NewServeMux()
	path, handler := executorpbconnect.NewExecutorServiceHandler(h)
	mux.Handle(path, handler)
	execSrv := httptest.NewServer(mux)
	t.Cleanup(execSrv.Close)

	tool := &mcpPyModuleRunTool{exec: &mcpPyModuleRunExecutor{
		client: executorpbconnect.NewExecutorServiceClient(execSrv.Client(), execSrv.URL),
	}}
	mcpSrv := mcpserver.New(mcpserver.Options{Tools: []tools.Tool{tool}})
	var posts mcpBashPosts
	mcpSrv.AddReceivingMiddleware(posts.middleware("c-child", pyProgressInterval, func(string, string, string) {}))
	sdk := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			posts.serve(sdk, w, r, "c-child", time.Now(), false)
			return
		}
		sdk.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	return front, h
}

func pyRunParams() *mcp.CallToolParams {
	return &mcp.CallToolParams{Name: mcpPyModuleRunToolName, Arguments: map[string]any{"repo": "local", "script": "slow"}}
}

func TestMCPPyModuleRunSendsProgressWhileRunning(t *testing.T) {
	ck := assert.NewAborting(t)
	h, _ := pyRunProgressFixture(t, 8*pyProgressInterval)
	var got atomic.Int32
	cs := connectBashMCP(t, h, &mcp.ClientOptions{ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
		if req.Params.ProgressToken == "py-progress" && req.Params.Progress > 0 {
			got.Add(1)
		}
	}})
	p := pyRunParams()
	p.SetProgressToken("py-progress")
	res, err := cs.CallTool(t.Context(), p)
	ck.Require().NoError(err)
	ck.False(res.IsError, "%v", res.Content)
	ck.Eq("ran ok", mcpErrorText(t, res))
	ck.True(got.Load() >= 1, "no progress notification during a run of 8 intervals")
}

func TestMCPPyModuleRunNoProgressTokenSendsNoProgress(t *testing.T) {
	ck := assert.NewAborting(t)
	h, _ := pyRunProgressFixture(t, 8*pyProgressInterval)
	var got atomic.Int32
	cs := connectBashMCP(t, h, &mcp.ClientOptions{ProgressNotificationHandler: func(context.Context, *mcp.ProgressNotificationClientRequest) {
		got.Add(1)
	}})
	res, err := cs.CallTool(t.Context(), pyRunParams())
	ck.Require().NoError(err)
	ck.Eq("ran ok", mcpErrorText(t, res))
	ck.Eq(int32(0), got.Load())
}

func TestMCPPyModuleRunClientCancelStopsTheExecutorRun(t *testing.T) {
	ck := assert.NewAborting(t)
	h, exec := pyRunProgressFixture(t, time.Minute)
	cs := connectBashMCP(t, h, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := cs.CallTool(ctx, pyRunParams()); done <- err }()
	time.Sleep(3 * pyProgressInterval)
	cancel()
	ck.Error(takeBashTest(t, done))
	select {
	case <-exec.canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("executor run was not canceled when the client went away")
	}
}

func TestMCPProgressStopsWhenContextIsCanceled(t *testing.T) {
	ck := assert.NewAborting(t)
	var got atomic.Int32
	client := mcp.NewClient(&mcp.Implementation{Name: "t", Version: "t"}, &mcp.ClientOptions{
		ProgressNotificationHandler: func(context.Context, *mcp.ProgressNotificationClientRequest) { got.Add(1) },
	})
	srv := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "t"}, nil)
	st, ct := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(t.Context(), st, nil)
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := client.Connect(t.Context(), ct, nil)
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = cs.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		mcpProgress(ctx, ss, "tok", 10*time.Millisecond, "waiting")
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for got.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	ck.True(got.Load() > 0, "no notification before cancel")
	cancel()
	takeBashTest(t, done)
	time.Sleep(50 * time.Millisecond) // let in-flight notifications drain
	settled := got.Load()
	time.Sleep(100 * time.Millisecond)
	ck.Eq(settled, got.Load(), "notifications continued after cancel")
}
