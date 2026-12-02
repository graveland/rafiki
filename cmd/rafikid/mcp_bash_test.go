package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

const bashTestExecutorID = "e-1"

type mcpBashExecutor struct {
	*executor.Server
	requests   chan *executorpb.ExecuteRequest
	forceDelay time.Duration
}

func (s mcpBashExecutor) Execute(ctx context.Context, req *connect.Request[executorpb.ExecuteRequest], stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
	if s.requests != nil {
		s.requests <- req.Msg
	}
	if s.forceDelay == 0 {
		return s.Server.Execute(ctx, req, stream)
	}
	return s.Server.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool: req.Msg.Tool, InputJson: req.Msg.InputJson, Owner: req.Msg.Owner,
		WorkspaceId: req.Msg.WorkspaceId, AutoBackground: req.Msg.AutoBackground,
		PromoteAfter: durationpb.New(s.forceDelay),
	}), stream)
}

func mcpBashFixture(t *testing.T, ctrl *Controller, spy mcpBashExecutor, wrap func(tools.ExecutorClient) tools.ExecutorClient) (*httptest.Server, tools.ExecutorClient, *fakeBinder) {
	t.Helper()
	ck := assert.NewAborting(t)
	spy.Server = executor.NewServer(executor.Options{Root: t.TempDir(), SpillDir: t.TempDir(), Concurrency: 4, RTK: tools.RTKOff})
	_, h := executorpbconnect.NewExecutorServiceHandler(spy)
	pool := joinRelayWithHandler(t, executors.Executor{ID: bashTestExecutorID}, h)
	ws, err := pool.Provision(t.Context(), bashTestExecutorID, &executorpb.ProvisionRequest{ChildId: "c-child"})
	ck.Require().NoError(err)
	cl, err := pool.ClientForWorkspace(bashTestExecutorID, ws.WorkspaceId)
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = pool.Release(context.Background(), bashTestExecutorID, ws.WorkspaceId) })
	face, _ := mcpFaceFixture(t)
	if ctrl != nil {
		face.SetController(ctrl)
	}
	binder := newFakeBinder(&fakeExec{id: bashTestExecutorID})
	binder.clientOverride = cl
	if wrap != nil {
		binder.clientOverride = wrap(cl)
	}
	identity := mcpWorkspaceChildRequest(t, face, "rafiki", binder)
	_, handler := face.Routes()
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Mirror the authenticated face while keeping the live HTTP context.
		ctx := server.WithIdentity(r.Context(), server.IdentityFromContext(identity.Context()))
		handler.ServeHTTP(w, r.WithContext(ctx))
	}))
	t.Cleanup(httpServer.Close)
	return httpServer, cl, binder
}

func connectBashMCP(t *testing.T, h *httptest.Server, opts *mcp.ClientOptions) *mcp.ClientSession {
	t.Helper()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "bash-test", Version: "test"}, opts).Connect(t.Context(),
		&mcp.StreamableClientTransport{Endpoint: h.URL, DisableStandaloneSSE: true}, nil)
	assert.NewAborting(t).Require().NoError(err)
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func bashMCPParams(command string) *mcp.CallToolParams {
	return &mcp.CallToolParams{Name: "Bash", Arguments: map[string]any{"command": command}}
}

func takeBashTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Bash fixture")
		var zero T
		return zero
	}
}

func TestMCPBashPromoteBudgetDoesNotReachFundi(t *testing.T) {
	ck := assert.NewAborting(t)
	requests := make(chan *executorpb.ExecuteRequest, 2)
	h, cl, _ := mcpBashFixture(t, nil, mcpBashExecutor{requests: requests}, nil)
	cs := connectBashMCP(t, h, nil)
	result, err := cs.CallTool(t.Context(), bashMCPParams("echo mcp"))
	ck.Require().NoError(err)
	ck.False(result.IsError, "%v", result.Content)
	req := takeBashTest(t, requests)
	d := req.PromoteAfter.AsDuration()
	ck.True(d > 45*time.Second && d <= 50*time.Second, "MCP promote budget: %s", d)

	// Materialize the native Fundi workspace tools against the same client.
	reg := tools.NewRegistry()
	native, ok := tools.BindToExecutor(tools.BashBlueprint{}, tools.ToolOpts{Executor: cl})
	ck.Require().True(ok)
	reg.Register(native)
	_, err = reg.Execute(t.Context(), "bash", json.RawMessage(`{"command":"echo fundi"}`))
	ck.Require().NoError(err)
	req = takeBashTest(t, requests)
	ck.True(req.AutoBackground)
	ck.Nil(req.PromoteAfter)
}

type bashInboxRecorder struct{ rows chan inbox.Inbound }

func (r bashInboxRecorder) Accept(_ context.Context, row inbox.Inbound) (string, error) {
	r.rows <- row
	return row.Key, nil
}

type pauseBashHandoff struct {
	tools.ExecutorClient
	observed chan toolmeta.Result
}

func (c pauseBashHandoff) Execute(ctx context.Context, tool string, input json.RawMessage) (toolmeta.Result, error) {
	res, err := c.ExecutorClient.Execute(ctx, tool, input)
	c.observed <- res
	if err != nil {
		return res, err
	}
	<-ctx.Done()
	return res, fmt.Errorf("%w: %w", execpool.ErrStreamBroken, ctx.Err())
}

func TestMCPBashHandoffInboxOnlyOnCancellation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{{"delivered", false}, {"canceled", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl, _, _ := settleFixture(t)
			rows := make(chan inbox.Inbound, 4)
			ctrl.evbuf.SetAccepter(bashInboxRecorder{rows: rows})
			observed := make(chan toolmeta.Result, 1)
			h, _, binder := mcpBashFixture(t, ctrl, mcpBashExecutor{forceDelay: 50 * time.Millisecond}, func(cl tools.ExecutorClient) tools.ExecutorClient {
				if tc.cancel {
					return pauseBashHandoff{ExecutorClient: cl, observed: observed}
				}
				return cl
			})
			cs := connectBashMCP(t, h, nil)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				r, err := cs.CallTool(ctx, bashMCPParams("sleep 60; echo late"))
				if err == nil && (r.IsError || !strings.Contains(mcpErrorText(t, r), "moved to the background as job")) {
					err = fmt.Errorf("unexpected handoff: %v", r)
				}
				done <- err
			}()
			if tc.cancel {
				reply := takeBashTest(t, observed)
				cancel()
				ck.Require().Error(takeBashTest(t, done))
				row := takeBashTest(t, rows)
				ck.Eq("c-child", row.ChildID)
				ck.Eq(string(inject.KindJobHandoff), row.Source)
				ck.NotEq("", row.Key)
				ck.Eq(reply.Text, row.Text)
				ck.StrContains(row.Text, row.Key)
				ck.Eq(1, binder.provisionsOn(bashTestExecutorID), "cancel must not re-provision")
				ck.Eq(0, len(binder.releasedWorkspaces()), "cancel must not release the job workspace")
			} else {
				ck.NoError(takeBashTest(t, done))
			}
			ck.Eq(0, len(rows), "no duplicate or unnecessary handoff")
		})
	}
}

func TestMCPBashCancellationKillsExecutorProcess(t *testing.T) {
	for _, protocolCancel := range []bool{false, true} {
		t.Run(fmt.Sprintf("protocol=%t", protocolCancel), func(t *testing.T) {
			ck := assert.NewAborting(t)
			h, _, _ := mcpBashFixture(t, nil, mcpBashExecutor{}, nil)
			cs := connectBashMCP(t, h, nil)
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			pidPath := filepath.Join(t.TempDir(), "pid")
			body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 9001, "method": "tools/call", "params": bashMCPParams(fmt.Sprintf("echo $$ > %q; exec sleep 120", pidPath))})
			ck.Require().NoError(err)
			done := make(chan error, 1)
			go func() { done <- bashRawPost(ctx, h, cs.ID(), string(body)) }()
			var pid int
			ck.Require().True(waitBashCondition(ctx, func() bool {
				b, _ := os.ReadFile(pidPath)
				pid, _ = strconv.Atoi(strings.TrimSpace(string(b)))
				return pid > 1
			}), "executor process never started")
			t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
			if protocolCancel {
				err = bashRawPost(ctx, h, cs.ID(), `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9001}}`)
				ck.Require().NoError(err)
			} else {
				cancel()
				ck.Require().Error(takeBashTest(t, done))
			}
			waitCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			ck.True(waitBashCondition(waitCtx, func() bool {
				return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
			}), "executor left foreground process %d alive", pid)
		})
	}
}

func waitBashCondition(ctx context.Context, ready func() bool) bool {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return false
		}
	}
	return true
}

func bashRawPost(ctx context.Context, h *httptest.Server, sid, body string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(mcpSessionHeader, sid)
	resp, err := h.Client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("MCP POST returned %s", resp.Status)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func TestMCPBashSendsProgressWhileRunning(t *testing.T) {
	ck := assert.NewAborting(t)
	h, _, _ := mcpBashFixture(t, nil, mcpBashExecutor{}, nil)
	progress := make(chan *mcp.ProgressNotificationParams, 2)
	cs := connectBashMCP(t, h, &mcp.ClientOptions{ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
		progress <- req.Params
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 22*time.Second)
	defer cancel()
	p := bashMCPParams("exec sleep 120")
	p.SetProgressToken("bash-progress")
	done := make(chan error, 1)
	go func() { _, err := cs.CallTool(ctx, p); done <- err }()
	select {
	case v := <-progress:
		ck.Eq("bash-progress", v.ProgressToken)
		ck.True(v.Progress > 0)
	case err := <-done:
		t.Fatalf("Bash ended before sending progress: %v", err)
	case <-ctx.Done():
		t.Fatal("Bash sent no progress")
	}
	cancel()
	ck.Error(takeBashTest(t, done))
}
