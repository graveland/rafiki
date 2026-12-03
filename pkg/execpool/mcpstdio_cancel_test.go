// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"errors"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
)

// The real executor has received Start and spawned the child, but the
// interceptor withholds Started. It flushes just headers so the cancellation
// happens after HTTP/2 RoundTrip has returned: canceling before headers could
// tear down the stream without exercising CloseRequest at all.
func TestMCPStdioTransportCancelsBeforeStarted(t *testing.T) {
	c := assert.NewAborting(t)
	watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(watchdog)
	defer cancel()

	peer := &holdMCPStarted{exited: make(chan int32, 1)}
	srv := executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true,
		MCPCommands: map[string][]string{"fixture": mcpFixtureArgv("-mcpstdio")}})
	_, handler := executorpbconnect.NewExecutorServiceHandler(srv, connect.WithInterceptors(peer))
	daemon, remote := net.Pipe()
	defer daemon.Close()
	defer remote.Close()
	// The watchdog bounds assertions, not the link. A peer observing watchdog
	// cancellation would not prove that the client closed this stream.
	go func() { _ = ServeInverted(t.Context(), remote, handler) }()
	httpClient, err := ClientForConn(daemon)
	c.NoError(err)
	gotHeaders := make(chan struct{})
	cl := executorpbconnect.NewExecutorServiceClient(mcpHeadersClient{httpClient, gotHeaders}, "http://executor")
	// Only the admission bookkeeping is a fixture; RPC, transport and process
	// lifetime all run through the production client and executor.
	const executorID = "exec-cancel-before-started"
	p := New(newFakeStore(executorID))
	p.live[executorID] = &liveConn{client: &executorClient{inner: cl}}
	tr := NewMCPStdioTransport(p, executorID, "fixture")

	returned := make(chan error, 1)
	go func() {
		conn, err := tr.Connect(ctx)
		if conn != nil {
			_ = conn.Close()
			err = errors.New("Connect returned a session without Started")
		}
		returned <- err
	}()
	select {
	case <-gotHeaders:
		cancel()
	case err := <-returned:
		t.Fatalf("Connect returned before the executor flushed headers: %v", err)
	case <-watchdog.Done():
		t.Fatal("executor did not reach the gated Started response")
	}
	select {
	case err := <-returned:
		c.True(errors.Is(err, context.Canceled), "Connect must return caller cancellation and no session: %v", err)
	case <-watchdog.Done():
		t.Fatal("Connect did not return on caller cancellation")
	}
	select {
	case pid := <-peer.exited:
		// The real handler's failed-first-send path waits for and reaps the
		// process before it returns. Confirm it is gone, not just signaled.
		c.True(errors.Is(syscall.Kill(int(pid), 0), syscall.ESRCH), "fixture subprocess %d survived failed startup", pid)
	case <-watchdog.Done():
		t.Fatal("executor did not observe stream closure and reap the subprocess")
	}
}

type mcpHeadersClient struct {
	*http.Client
	ready chan struct{}
}

func (c mcpHeadersClient) Do(req *http.Request) (*http.Response, error) {
	res, err := c.Client.Do(req)
	if err == nil && res.StatusCode == http.StatusOK {
		close(c.ready)
	}
	return res, err
}

type holdMCPStarted struct {
	exited chan int32
}

func (*holdMCPStarted) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc { return next }

func (*holdMCPStarted) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i *holdMCPStarted) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		gate := &holdMCPStartedConn{StreamingHandlerConn: conn, ctx: ctx}
		err := next(ctx, gate)
		if gate.pid != 0 && errors.Is(ctx.Err(), context.Canceled) {
			i.exited <- gate.pid
		}
		return err
	}
}

type holdMCPStartedConn struct {
	connect.StreamingHandlerConn
	ctx context.Context
	pid int32
}

func (c *holdMCPStartedConn) Send(msg any) error {
	res, ok := msg.(*executorpb.MCPStdioResponse)
	if !ok || res.GetStarted() == nil {
		return c.StreamingHandlerConn.Send(msg)
	}
	c.pid = res.GetStarted().GetPid()
	if err := c.StreamingHandlerConn.Send(nil); err != nil { // headers only
		return err
	}
	<-c.ctx.Done()
	return c.ctx.Err()
}
