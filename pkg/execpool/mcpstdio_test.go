// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"

	"github.com/multigres/testkit/assert"
)

// mcpPoolFixture stands up a real pkg/executor.Server hosting the given MCP
// commands, joins it to a fresh Pool, and returns the pool and its executor ID.
// Both halves of the relay are the real thing, so what is exercised here is the
// wire between them.
func mcpPoolFixture(t *testing.T, commands map[string][]string) (*Pool, string) {
	t.Helper()
	const executorID = "exec-mcp"

	p := New(newFakeStore(executorID))
	p.healthInterval = time.Hour // no health polling noise in this test

	srv := executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true, MCPCommands: commands})
	assert.NewAborting(t).NoError(joinViaUpgrade(t, p, srv))

	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })
	return p, executorID
}

// A whole MCP session runs through the relay: the handshake, tools/list and a
// call, with the executor relaying BYTES and never parsing the protocol.
func TestMCPStdioTransportRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpPoolFixture(t, map[string][]string{"fixture": mcpFixtureArgv("-mcpstdio")})

	tr := NewMCPStdioTransport(p, executorID, "fixture")
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
	dialCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session, err := client.Connect(dialCtx, tr, nil)
	c.Require().NoError(err, "Connect")
	defer session.Close()
	cancel() // The established session must outlive the dial context.

	tools, err := session.ListTools(context.Background(), nil)
	c.Require().NoError(err, "ListTools")
	c.Eq(len(tools.Tools), 1, "tool count")
	c.Eq(tools.Tools[0].Name, "echo", "tool name")

	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "echo",
		Arguments: map[string]any{"message": "hello"},
	})
	c.Require().NoError(err, "CallTool")
	c.Require().True(len(res.Content) == 1, "content blocks: %d", len(res.Content))
	text, ok := res.Content[0].(*mcp.TextContent)
	c.Require().True(ok, "content is not text")
	c.Eq(text.Text, "echo: hello", "tool result")

	_, _, exited := tr.Exited()
	c.False(exited, "the transport recorded an exit while the process is alive")
}

// An observed process exit becomes a TAIL-BEARING error, and is recorded on the
// transport — the two facts D9's no-retry rule is built on.
func TestMCPStdioTransportExitCarriesTheStderrTail(t *testing.T) {
	c := assert.NewCollecting(t)
	p, executorID := mcpPoolFixture(t, map[string][]string{"flapper": mcpFixtureArgv("-mcpstdio-crash")})

	tr := NewMCPStdioTransport(p, executorID, "flapper")
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
	_, err := client.Connect(context.Background(), tr, nil)
	c.Require().Error(err, "connected to a server that dies on startup")

	status, tail, exited := tr.Exited()
	c.True(exited, "the transport did not record the observed exit")
	c.Eq(status, "exit code 3", "status")
	c.StrContains(tail, "fatal: credentials expired", "tail")
}

// An UNDECLARED command fails the dial synchronously, naming what the executor
// does declare: the caller learns before it begins its handshake.
func TestMCPStdioTransportUndeclaredNameFailsTheDial(t *testing.T) {
	c := assert.NewCollecting(t)
	p, executorID := mcpPoolFixture(t, map[string][]string{"declared": mcpFixtureArgv("-mcpstdio")})

	tr := NewMCPStdioTransport(p, executorID, "hesabu")
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
	_, err := client.Connect(context.Background(), tr, nil)
	c.Require().Error(err, "connected to an undeclared command")
	c.StrContains(err.Error(), `"hesabu"`, "error names the server")
	c.StrContains(err.Error(), "declared", "error names what the executor declares")
}

// A nil pool is a closed door, never a silent local spawn.
func TestMCPStdioTransportNilPoolFailsClosed(t *testing.T) {
	c := assert.NewCollecting(t)
	tr := NewMCPStdioTransport(nil, "exec-mcp", "hesabu")
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
	_, err := client.Connect(context.Background(), tr, nil)
	c.Require().Error(err, "connected with no pool")
	c.StrContains(err.Error(), "no executor pool", "error")
}

// An executor too old to implement MCPStdio is a VERSION GAP, named as such:
// chasing a "broken MCP server" config is the wrong repair for a machine that
// predates the RPC.
func TestMCPStdioTransportReportsAVersionGap(t *testing.T) {
	c := assert.NewCollecting(t)
	const executorID = "exec-old"
	p := New(newFakeStore(executorID))
	p.healthInterval = time.Hour
	// stubHandler embeds UnimplementedExecutorServiceHandler, so MCPStdio
	// answers CodeUnimplemented — exactly what an older binary does.
	c.NoError(joinViaUpgrade(t, p, &stubHandler{executorID: executorID}), "join")
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })

	tr := NewMCPStdioTransport(p, executorID, "hesabu")
	_, err := tr.Connect(context.Background())
	c.Require().Error(err, "connected to an executor without MCPStdio")
	c.StrContains(err.Error(), "does not implement MCPStdio", "error")
	c.StrContains(err.Error(), "older than this daemon", "error names the cause")
	c.StrContains(err.Error(), executorID, "error names the executor")
}

type mcpStartStub struct {
	send func(*executorpb.MCPStdioRequest) error
	recv func() (*executorpb.MCPStdioResponse, error)
}

func (s mcpStartStub) Send(req *executorpb.MCPStdioRequest) error     { return s.send(req) }
func (s mcpStartStub) Receive() (*executorpb.MCPStdioResponse, error) { return s.recv() }

// Force Connect's documented error sequence without relying on HTTP/2 timing.
func TestMCPStdioStartRecoversStatusAfterWrappedSendEOF(t *testing.T) {
	c := assert.NewAborting(t)
	tr := NewMCPStdioTransport(nil, "exec-old", "fixture")
	status := connect.NewError(connect.CodeUnimplemented, errors.New("method missing"))
	calls := 0
	stream := mcpStartStub{
		send: func(req *executorpb.MCPStdioRequest) error {
			calls++
			c.Eq("fixture", req.GetStart().GetName())
			return connect.NewError(connect.CodeUnknown, fmt.Errorf("write envelope: %w", io.EOF))
		},
		recv: func() (*executorpb.MCPStdioResponse, error) { return nil, status },
	}
	_, err := tr.start(t.Context(), stream, time.Second)
	c.True(errors.Is(err, status), "Receive status must win over Send EOF: %v", err)
	c.Eq(1, calls, "must not resend Start")
	c.StrContains(tr.dialError(err).Error(), "executor exec-old does not implement MCPStdio")
}

func TestMCPStdioStartPreservesTransportAndTimeout(t *testing.T) {
	for _, kind := range []string{"eof", "cancel", "timeout", "non-EOF send"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := assert.NewAborting(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				tr := NewMCPStdioTransport(nil, "exec-mcp", "fixture")
				sendErr := fmt.Errorf("write envelope: %w", io.EOF)
				if kind == "non-EOF send" {
					sendErr = net.ErrClosed
				}
				release := make(chan struct{})
				defer close(release)
				receives := 0
				stream := mcpStartStub{
					send: func(*executorpb.MCPStdioRequest) error { return sendErr },
					recv: func() (*executorpb.MCPStdioResponse, error) {
						receives++
						switch kind {
						case "cancel":
							cancel()
							<-release
						case "timeout":
							<-release
						}
						return nil, io.EOF
					},
				}
				start := time.Now()
				_, err := tr.start(ctx, stream, time.Second)
				synctest.Wait()
				c.True(errors.Is(err, sendErr), "lost send failure: %v", err)
				c.False(strings.Contains(tr.dialError(err).Error(), "does not implement MCPStdio"), "transport failure mislabeled: %v", err)
				switch kind {
				case "cancel":
					c.True(errors.Is(err, context.Canceled), "lost cancellation: %v", err)
					c.Eq(time.Duration(0), time.Since(start))
				case "timeout":
					c.True(errors.Is(err, context.DeadlineExceeded), "lost timeout: %v", err)
					c.Eq(time.Second, time.Since(start))
				case "eof":
					c.Eq(1, receives)
				case "non-EOF send":
					c.Eq(0, receives)
				}
			})
		})
	}
}

type mcpStartHandler struct {
	*stubHandler
	run func(context.Context, *connect.BidiStream[executorpb.MCPStdioRequest, executorpb.MCPStdioResponse]) error
}

func (h *mcpStartHandler) MCPStdio(ctx context.Context, stream *connect.BidiStream[executorpb.MCPStdioRequest, executorpb.MCPStdioResponse]) error {
	return h.run(ctx, stream)
}

func TestMCPStdioTransportRejectsCancelAtStartedHandoff(t *testing.T) {
	c := assert.NewAborting(t)
	const executorID = "exec-canceled"
	p := New(newFakeStore(executorID))
	p.healthInterval = time.Hour
	closed := make(chan struct{})
	handler := &mcpStartHandler{
		stubHandler: &stubHandler{executorID: executorID},
		run: func(ctx context.Context, stream *connect.BidiStream[executorpb.MCPStdioRequest, executorpb.MCPStdioResponse]) error {
			if _, err := stream.Receive(); err != nil {
				return err
			}
			if err := stream.Send(&executorpb.MCPStdioResponse{
				Msg: &executorpb.MCPStdioResponse_Started{Started: &executorpb.MCPStdioStarted{Pid: 42}},
			}); err != nil {
				return err
			}
			<-ctx.Done()
			close(closed)
			return ctx.Err()
		},
	}
	c.NoError(joinViaUpgrade(t, p, handler), "join")
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })
	watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(watchdog)
	defer cancel()
	tr := NewMCPStdioTransport(p, executorID, "fixture")
	atHandoff := false
	conn, err := tr.connect(ctx, func(streamCtx context.Context) {
		atHandoff = true
		// The real Started was read, but Connect hasn't disarmed AfterFunc.
		cancel()
		select {
		case <-streamCtx.Done(): // proves the callback fired before handoff
		case <-watchdog.Done():
			t.Fatal("dial cancellation did not reach the detached stream context")
		}
	})
	if conn != nil {
		_ = conn.Close()
		t.Fatal("Connect returned a live connection for a canceled startup stream")
	}
	c.True(atHandoff, "startup must have received the real Started response")
	c.True(errors.Is(err, context.Canceled), "Connect must report caller cancellation: %v", err)
	select {
	case <-closed:
	case <-watchdog.Done():
		t.Fatal("executor stream did not close after dial cancellation")
	}
}

func TestMCPStdioTransportDoesNotMislabelLinkFailures(t *testing.T) {
	for _, disconnect := range []bool{false, true} {
		name := "unavailable"
		if disconnect {
			name = "disconnected"
		}
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			const executorID = "exec-failing"
			p := New(newFakeStore(executorID))
			p.healthInterval = time.Hour
			linked := make(chan net.Conn, 1)
			handler := &mcpStartHandler{
				stubHandler: &stubHandler{executorID: executorID},
				run: func(context.Context, *connect.BidiStream[executorpb.MCPStdioRequest, executorpb.MCPStdioResponse]) error {
					if disconnect {
						_ = (<-linked).Close() // Drop the link before a status can be sent.
					}
					return connect.NewError(connect.CodeUnavailable, errors.New("executor unavailable"))
				},
			}
			conn, err := joinViaUpgradeConn(t, p, handler)
			c.NoError(err, "join")
			linked <- conn
			waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			tr := NewMCPStdioTransport(p, executorID, "fixture")
			_, err = tr.Connect(ctx)
			c.Error(err, "connected despite failed startup")
			c.False(strings.Contains(err.Error(), "older than this daemon"), "link failure mislabeled: %v", err)
			if disconnect {
				c.False(errors.Is(err, context.DeadlineExceeded), "disconnect should fail without waiting for timeout: %v", err)
				c.False(strings.Contains(err.Error(), "executor unavailable"), "received server status after link closed: %v", err)
			} else {
				c.Eq(connect.CodeUnavailable, connect.CodeOf(err))
				c.StrContains(err.Error(), "executor unavailable")
			}
		})
	}
}
