// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/secrets"

	"github.com/multigres/testkit/assert"
)

// writeMCPConfig writes a fixture mcp.json and returns its path.
func writeMCPConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mcp.json")
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(body), 0o600), "write config")
	return path
}

// allScope is a scope that allows every name and reads one central file.
func allScope(path, owner string) mcpScope {
	return mcpScope{
		Identity:   secrets.ChildIdentity{ChildID: "c_mcp", Owner: owner},
		Chain:      [][]string{{secrets.LiteralPattern}},
		ConfigPath: path,
	}
}

// centralDial resolves one server from a central config and returns its Dial.
func centralDial(t *testing.T, path, owner string, pool *execpool.Pool) (func(context.Context) error, []string) {
	t.Helper()
	c := newTestController(t)
	c.execPoolConn = pool
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	servers, warnings := c.mcpServersFor(ctx, allScope(path, owner), nil)
	if len(servers) != 1 {
		return nil, append(warnings, "expected one server")
	}
	srv := servers[0]
	return func(dctx context.Context) error {
		tr, err := srv.Dial(dctx)
		if err != nil {
			return err
		}
		if tr == nil {
			return errors.New("dial returned a nil transport")
		}
		return nil
	}, warnings
}

// A via_executor server with no executor pool fails at DIAL, naming the knobs.
func TestMCPDialViaExecutorRefusesWithoutAPool(t *testing.T) {
	c := assert.NewCollecting(t)
	path := writeMCPConfig(t, `{"mcpServers":{"hesabu":{"via_executor":{"selector":"name=greyshift","command":"hesabu"}}}}`)
	dial, _ := centralDial(t, path, "", nil)
	c.Require().NotNil(dial, "no server was resolved")
	err := dial(context.Background())
	c.Require().Error(err, "resolved a via_executor server with no executor plane")
	c.StrContains(err.Error(), `mcp server "hesabu"`, "error names the server")
	c.StrContains(err.Error(), "via_executor requires the executor plane", "error")
}

// No live executor advertising the name says how to declare it: the laptop has
// not been updated, and that is the operator's actual problem.
func TestMCPDialViaExecutorNoExecutorDeclaresTheName(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := newMCPPool(t, fakeMCPExec{
		token:       "t_one",
		exec:        executors.Executor{ID: "exec-1", Enabled: true, Labels: map[string]string{"name": "greyshift"}},
		mcpCommands: nil,
	})
	path := writeMCPConfig(t, `{"mcpServers":{"hesabu":{"via_executor":{"selector":"name=greyshift","command":"hesabu"}}}}`)
	dial, _ := centralDial(t, path, "", pool)
	c.Require().NotNil(dial, "no server was resolved")
	err := dial(context.Background())
	c.Require().Error(err, "dialed a server no executor declares")
	c.StrContains(err.Error(), "declares MCP command", "error")
	c.StrContains(err.Error(), "--mcp-command hesabu=", "error names the flag")
}

// An executor DOES declare the name but none matching the selector says THAT.
func TestMCPDialViaExecutorNamesAMismatchedSelector(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := newMCPPool(t, fakeMCPExec{
		token:       "t_one",
		exec:        executors.Executor{ID: "exec-1", Enabled: true, Labels: map[string]string{"name": "other-machine"}},
		mcpCommands: []string{"hesabu"},
	})
	path := writeMCPConfig(t, `{"mcpServers":{"hesabu":{"via_executor":{"selector":"name=greyshift","command":"hesabu"}}}}`)
	dial, _ := centralDial(t, path, "", pool)
	c.Require().NotNil(dial, "no server was resolved")
	err := dial(context.Background())
	c.Require().Error(err, "dialed a server on a non-matching executor")
	c.StrContains(err.Error(), "no executor matching selector", "error")
	c.StrContains(err.Error(), "name=greyshift", "error names the selector")
	c.False(strings.Contains(err.Error(), "--mcp-command"), "error blames the wrong thing: %v", err)
}

// A PROXY server names --proxy rather than --mcp-command.
func TestMCPDialViaExecutorProxyNamesTheProxyFlag(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := newMCPPool(t, fakeMCPExec{
		token: "t_one",
		exec:  executors.Executor{ID: "exec-1", Enabled: true, Labels: map[string]string{"name": "greyshift"}},
	})
	path := writeMCPConfig(t, `{"mcpServers":{"codescan":{"via_executor":{"selector":"name=greyshift","proxy":"codescan"}}}}`)
	dial, _ := centralDial(t, path, "", pool)
	c.Require().NotNil(dial, "no server was resolved")
	err := dial(context.Background())
	c.Require().Error(err, "dialed a proxy server no executor advertises")
	c.StrContains(err.Error(), "advertises proxy", "error")
	c.StrContains(err.Error(), "--proxy codescan=", "error names the flag")
}

// A malformed selector EXCLUDES rather than admits, and says so by name.
func TestMCPDialViaExecutorRefusesABadSelector(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := newMCPPool(t, fakeMCPExec{
		token:       "t_one",
		exec:        executors.Executor{ID: "exec-1", Enabled: true, Labels: map[string]string{"name": "greyshift"}},
		mcpCommands: []string{"hesabu"},
	})
	path := writeMCPConfig(t, `{"mcpServers":{"hesabu":{"via_executor":{"selector":"=bad","command":"hesabu"}}}}`)
	dial, _ := centralDial(t, path, "", pool)
	c.Require().NotNil(dial, "no server was resolved")
	err := dial(context.Background())
	c.Require().Error(err, "dialed a server through a malformed selector")
	c.StrContains(err.Error(), `mcp server "hesabu"`, "error names the server")
	c.StrContains(err.Error(), "via_executor.selector", "error names the field")
}

// When several executors match, the LOWEST ID wins.
func TestMCPDialViaExecutorPicksTheLowestExecutorID(t *testing.T) {
	c := assert.NewAborting(t)
	pool := newMCPPool(t,
		fakeMCPExec{
			token:       "t_b",
			exec:        executors.Executor{ID: "exec-b", Enabled: true, Labels: map[string]string{"name": "greyshift"}},
			mcpCommands: []string{"hesabu"},
		},
		fakeMCPExec{
			token:       "t_a",
			exec:        executors.Executor{ID: "exec-a", Enabled: true, Labels: map[string]string{"name": "greyshift"}},
			mcpCommands: []string{"hesabu"},
		},
	)
	got, err := resolveMCPExecutor("hesabu", viaCommandSel("name=greyshift", "hesabu"), "", pool)
	c.NoError(err, "resolveMCPExecutor")
	c.Eq("exec-a", got, "resolved executor")
}

// An entry the chain does not allow is never kept, and never dialled.
func TestMCPServersForSkipsEntriesOutsideTheChain(t *testing.T) {
	c := assert.NewAborting(t)
	path := writeMCPConfig(t, `{"mcpServers":{
		"hesabu":{"via_executor":{"selector":"name=greyshift","command":"hesabu"}},
		"codescan":{"via_executor":{"selector":"name=greyshift","proxy":"codescan"}}
	}}`)
	ctrl := newTestController(t)
	scope := allScope(path, "")
	scope.Chain = [][]string{{"localonly"}}
	servers, _ := ctrl.mcpServersFor(context.Background(), scope, nil)
	c.Len(servers, 0, "servers outside the chain")
}

// ─── helpers ────────────────────────────────────────────────────────────────

func viaCommandSel(selector, command string) *tools.MCPViaExecutor {
	return &tools.MCPViaExecutor{Selector: selector, Command: command}
}

// fakeMCPExec is one fake executor to admit into a test pool.
type fakeMCPExec struct {
	token       string
	exec        executors.Executor
	mcpCommands []string
	proxies     []string
}

// mcpTokenStore enrolls by TOKEN, so one pool can hold several executors with
// different rows.
type mcpTokenStore struct {
	relayFakeStore
	byToken map[string]executors.Executor
}

func (s mcpTokenStore) Enroll(_ context.Context, token string, _ map[string]string) (executors.Executor, string, error) {
	exec, ok := s.byToken[token]
	if !ok {
		return executors.Executor{}, "", errors.New("unknown enrollment token")
	}
	return exec, "cred", nil
}

// mcpDescribeHandler answers Describe with the self-reported facts a
// via_executor entry is resolved against.
type mcpDescribeHandler struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	executorID  string
	mcpCommands []string
	proxies     []string
}

func (h *mcpDescribeHandler) Describe(
	context.Context, *connect.Request[executorpb.DescribeRequest],
) (*connect.Response[executorpb.DescribeResponse], error) {
	return connect.NewResponse(&executorpb.DescribeResponse{
		ExecutorId:  h.executorID,
		McpCommands: h.mcpCommands,
		Proxies:     h.proxies,
	}), nil
}

func (h *mcpDescribeHandler) Health(
	context.Context, *connect.Request[executorpb.HealthRequest],
) (*connect.Response[executorpb.HealthResponse], error) {
	return connect.NewResponse(&executorpb.HealthResponse{}), nil
}

// newMCPPool admits every given fake executor over a real unix-socket
// reverse-dial (the same path a local executor uses) and waits until they are
// all live.
func newMCPPool(t *testing.T, execs ...fakeMCPExec) *execpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)

	byToken := make(map[string]executors.Executor, len(execs))
	for _, e := range execs {
		byToken[e.token] = e.exec
	}
	pool := execpool.New(mcpTokenStore{byToken: byToken})

	for _, e := range execs {
		// macOS TempDir paths often exceed the unix-socket path length limit;
		// /tmp directly with a short name avoids it.
		dir, err := os.MkdirTemp("/tmp", "mcppool-")
		c.NoError(err, "mktemp")
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		sock := filepath.Join(dir, "s")
		ln, err := net.Listen("unix", sock)
		c.NoError(err, "listen")
		t.Cleanup(func() { _ = ln.Close() })
		go func() { _ = pool.Serve(ln) }()

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		_, h := executorpbconnect.NewExecutorServiceHandler(&mcpDescribeHandler{
			executorID:  e.exec.ID,
			mcpCommands: e.mcpCommands,
			proxies:     e.proxies,
		})
		go func() {
			_ = execpool.Connect(ctx, execpool.ConnectOptions{
				SocketPath:  sock,
				EnrollToken: e.token,
				Handler:     h,
			})
		}()
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(pool.Live()) == len(execs) {
			return pool
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("fake executors never joined the pool: %d of %d live", len(pool.Live()), len(execs))
	return nil
}
