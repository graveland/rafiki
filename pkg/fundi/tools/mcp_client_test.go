package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"
)

// TestMCPStdioHelperProcess is the stdio MCP server the session-lifetime test
// runs as a child process of itself.
func TestMCPStdioHelperProcess(t *testing.T) {
	if os.Getenv("RAFIKI_MCP_STDIO_HELPER") != "1" {
		return
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "stdio-helper"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "add", Description: "add two integers"},
		func(_ context.Context, _ *mcp.CallToolRequest, args addArgs) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("%d", args.A+args.B)}},
			}, nil, nil
		})
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

// ctxGrabTransport records the context Connect was called with so a test can
// assert the connected session outlived it.
type ctxGrabTransport struct {
	mcp.Transport

	mu  sync.Mutex
	ctx context.Context
}

func (t *ctxGrabTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	t.mu.Lock()
	t.ctx = ctx
	t.mu.Unlock()
	return t.Transport.Connect(ctx)
}

func (t *ctxGrabTransport) captured() context.Context {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ctx
}

// slowListTransport holds every tools/list request until its context ends or
// release closes, so a test can make one re-list time out while the session
// stays live.
type slowListTransport struct {
	mcp.Transport
	slow    *atomic.Bool
	release chan struct{}
}

func (t *slowListTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.Transport.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &slowListConn{Connection: conn, slow: t.slow, release: t.release}, nil
}

type slowListConn struct {
	mcp.Connection
	slow    *atomic.Bool
	release chan struct{}
}

func (c *slowListConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	if req, ok := msg.(*jsonrpc.Request); ok && req.Method == "tools/list" && c.slow.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.release:
		}
	}
	return c.Connection.Write(ctx, msg)
}

// A live session whose re-list times out answers from the loaded list: Load
// starts together with the re-list, not afterwards on the expired context.
func TestMCPClientRelistTimeoutFallsBackToLoadedList(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("svc")
	var slow atomic.Bool
	release := make(chan struct{})
	defer close(release)
	saved := []MCPTool{{Name: "cached", Description: "from cache", InputSchema: json.RawMessage(`{"type":"object"}`)}}
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			inner, err := inMemoryDial(server)(ctx)
			if err != nil {
				return nil, err
			}
			return &slowListTransport{Transport: inner, slow: &slow, release: release}, nil
		},
		Load: func(ctx context.Context) ([]MCPTool, bool) {
			if ctx.Err() != nil {
				return nil, false
			}
			return cloneMCPTools(saved), true
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	first, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "first Tools")
	c.True(live, "first Tools must be live")
	c.Require().Len(first, 3, "newTestMCPServer exposes three tools")

	slow.Store(true)
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	got, live, err := client.Tools(short)
	c.Require().NoError(err, "a timed-out re-list must answer from the loaded list")
	c.False(live, "a loaded list answers live=false")
	c.Require().Len(got, 1, "loaded tools")
	c.Eq("cached", got[0].Name, "loaded tool name")
}

// A re-list that times out with no loaded list keeps the list already held for
// the still-live session rather than losing it.
func TestMCPClientRelistTimeoutKeepsTheHeldList(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("svc")
	var slow atomic.Bool
	release := make(chan struct{})
	defer close(release)
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			inner, err := inMemoryDial(server)(ctx)
			if err != nil {
				return nil, err
			}
			return &slowListTransport{Transport: inner, slow: &slow, release: release}, nil
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	first, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "first Tools")
	c.True(live, "first Tools must be live")
	c.Require().Len(first, 3, "newTestMCPServer exposes three tools")

	slow.Store(true)
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	got, live, err := client.Tools(short)
	c.Require().NoError(err, "a timed-out re-list must keep the held list")
	c.True(live, "the held list came from the live session")
	c.EqDeep(first, got, "held list")
}

// A live listing's Save runs in the background: Tools answers without waiting
// for a slow store, and Close waits for the save to finish.
func TestMCPClientLiveListSaveDoesNotBlockToolsAndCloseWaits(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("svc")
	var blockSave atomic.Bool
	saveStarted := make(chan struct{})
	var saveStartedOnce sync.Once
	saveRelease := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(saveRelease) }) }
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial:   inMemoryDial(server),
		Save: func(context.Context, []MCPTool) {
			if blockSave.Load() {
				saveStartedOnce.Do(func() { close(saveStarted) })
				<-saveRelease
			}
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)
	t.Cleanup(unblock)

	first, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "first Tools")
	c.True(live, "first Tools must be live")
	c.Require().Len(first, 3, "newTestMCPServer exposes three tools")

	mcp.AddTool(server, &mcp.Tool{Name: "extra_save", Description: "added later"},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
		})
	blockSave.Store(true)
	type result struct {
		tools []MCPTool
		live  bool
		err   error
	}
	done := make(chan result, 1)
	go func() {
		tools, live, err := client.Tools(context.Background())
		done <- result{tools: tools, live: live, err: err}
	}()
	select {
	case res := <-done:
		c.Require().NoError(res.err, "second Tools")
		c.True(res.live, "second Tools must be live")
		c.Len(res.tools, 4, "re-list must see the added tool")
	case <-time.After(2 * time.Second):
		t.Fatal("Tools waited for the save goroutine")
	}
	select {
	case <-saveStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("the changed list was never saved")
	}
	closeDone := make(chan struct{})
	go func() {
		client.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned while the save was still running")
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the save finished")
	}
}

// Two tool-list changes in quick succession with a slow store leave the newest
// list in the cache: saves are serialized and a save superseded by a newer list
// never writes the store.
func TestMCPClientLiveListSavesKeepTheNewestList(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("svc")
	var saveSeq atomic.Int32
	secondWrote := make(chan struct{})
	var secondOnce sync.Once
	var mu sync.Mutex
	var saved []MCPTool
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial:   inMemoryDial(server),
		Save: func(_ context.Context, tools []MCPTool) {
			n := saveSeq.Add(1)
			if n == 2 {
				// The first re-list save is the slow one: it holds the store
				// until the next list change has been saved, or times out.
				select {
				case <-secondWrote:
				case <-time.After(500 * time.Millisecond):
				}
			}
			mu.Lock()
			saved = cloneMCPTools(tools)
			mu.Unlock()
			if n == 3 {
				secondOnce.Do(func() { close(secondWrote) })
			}
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	_, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "first Tools")
	c.True(live, "first Tools must be live")
	c.Require().Eq(int32(1), saveSeq.Load(), "the initial connect saved one list")

	addTool := func(name string) {
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: name},
			func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
			})
	}
	addTool("extra_one")
	_, live, err = client.Tools(context.Background())
	c.Require().NoError(err, "second Tools")
	c.True(live, "second Tools must be live")

	addTool("extra_two")
	_, live, err = client.Tools(context.Background())
	c.Require().NoError(err, "third Tools")
	c.True(live, "third Tools must be live")

	client.Close()
	mu.Lock()
	final := cloneMCPTools(saved)
	mu.Unlock()
	names := make([]string, 0, len(final))
	for _, tool := range final {
		names = append(names, tool.Name)
	}
	c.Contains(names, "extra_one", "saved list kept the first added tool")
	c.Contains(names, "extra_two", "the newest saved list replaced the older one")
}

// A save whose generation is older than the list already recorded is skipped,
// so an older snapshot can never overwrite a newer cached list.
func TestMCPClientSaveToolsSkipsStaleGeneration(t *testing.T) {
	c := assert.NewAborting(t)
	var calls atomic.Int32
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Save: func(context.Context, []MCPTool) {
			calls.Add(1)
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	client.mu.Lock()
	client.saveGen = 2
	client.mu.Unlock()

	client.saveTools(srv, []MCPTool{{Name: "older"}}, 1)
	c.Eq(int32(0), calls.Load(), "a stale generation save must be skipped")

	client.saveTools(srv, []MCPTool{{Name: "newer"}}, 2)
	c.Eq(int32(1), calls.Load(), "the current generation save must run")
}

func TestMCPClientListPaginationCapsAndScrubsBeforeSave(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3t-value-123"
	const marker = "[secret:github.token]"
	server := mcp.NewServer(&mcp.Implementation{Name: "many"}, nil)
	for i := 0; i < 1005; i++ {
		name := fmt.Sprintf("tool%d", i)
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: "uses token=" + secret},
			func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
			})
	}
	var saved []MCPTool
	savedCh := make(chan struct{}, 1)
	srv := MCPServer{
		Name:   "many",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			serverTransport, clientTransport := mcp.NewInMemoryTransports()
			if _, err := server.Connect(ctx, serverTransport, nil); err != nil {
				return nil, err
			}
			return clientTransport, nil
		},
		Save: func(_ context.Context, tools []MCPTool) {
			saved = tools
			select {
			case savedCh <- struct{}{}:
			default:
			}
		},
	}
	client := NewMCPClient(srv, func(s string) string {
		return strings.ReplaceAll(s, secret, marker)
	})
	t.Cleanup(client.Close)

	tools, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "Tools")
	c.True(live, "a live connection must answer live=true")
	c.Len(tools, 1000, "tool list cap")
	for _, tool := range tools {
		c.False(strings.Contains(tool.Description, secret), "description was not scrubbed: %q", tool.Description)
	}
	select {
	case <-savedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Save was not called")
	}
	c.Len(saved, 1000, "saved list cap")
	c.StrContains(saved[0].Description, marker, "saved description is scrubbed")
}

func TestMCPClientSlowStartContinuesInBackgroundAndSaves(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("late")
	release := make(chan struct{})
	dialStarted := make(chan struct{}, 1)
	savedCh := make(chan []MCPTool, 1)
	srv := MCPServer{
		Name:   "late",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			select {
			case dialStarted <- struct{}{}:
			default:
			}
			<-release
			serverTransport, clientTransport := mcp.NewInMemoryTransports()
			if _, err := server.Connect(ctx, serverTransport, nil); err != nil {
				return nil, err
			}
			return clientTransport, nil
		},
		Save: func(_ context.Context, tools []MCPTool) {
			select {
			case savedCh <- tools:
			default:
			}
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, _, err := client.Tools(short)
	c.Error(err, "Tools with a short deadline must not claim a connection")
	<-dialStarted
	close(release)

	select {
	case saved := <-savedCh:
		c.True(len(saved) > 0, "the late connection saved no tools")
	case <-time.After(3 * time.Second):
		t.Fatal("late connection did not save its list")
	}
	tools, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "second Tools")
	c.True(live, "the kept session answers live=true")
	found := false
	for _, tool := range tools {
		if tool.Name == "add" {
			found = true
		}
	}
	c.True(found, "late list is missing add: %+v", tools)
}

func TestMCPClientConcurrentCallsMakeOneDial(t *testing.T) {
	c := assert.NewAborting(t)
	var dials atomic.Int32
	srv := MCPServer{
		Name:   "offline",
		Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) {
			dials.Add(1)
			time.Sleep(20 * time.Millisecond)
			return nil, errors.New("offline")
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, 50)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = client.Call(context.Background(), &mcp.CallToolParams{Name: "ping"})
		}(i)
	}
	close(start)
	wg.Wait()
	c.Eq(int32(1), dials.Load(), "concurrent calls must share one dial")
	for i, err := range errs {
		c.Require().Error(err, "call %d succeeded against an offline server", i)
		c.StrContains(err.Error(), "offline is unavailable:", "call %d error", i)
	}
}

// At most mcpConnectLimit MCP connection attempts run at once, and a caller
// waiting past the limit still stops at its own context deadline.
func TestMCPClientBoundsConcurrentConnectionAttempts(t *testing.T) {
	c := assert.NewAborting(t)
	release := make(chan struct{})
	started := make(chan struct{}, mcpConnectLimit+1)
	var active, peak atomic.Int32
	newBlockingClient := func(name string) *MCPClient {
		return NewMCPClient(MCPServer{
			Name: name, Digest: "d",
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				n := active.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
				active.Add(-1)
				return nil, errors.New("offline")
			},
		}, nil)
	}

	clients := make([]*MCPClient, 0, mcpConnectLimit+1)
	for i := 0; i < mcpConnectLimit+1; i++ {
		cl := newBlockingClient(fmt.Sprintf("bounded-%d", i))
		clients = append(clients, cl)
		t.Cleanup(cl.Close)
	}
	var wg sync.WaitGroup
	for i := 0; i < mcpConnectLimit; i++ {
		cl := clients[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = cl.Tools(context.Background())
		}()
	}
	for i := 0; i < mcpConnectLimit; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("a bounded attempt never dialed")
		}
	}

	// The attempt past the limit waits for a slot, and its caller returns at
	// its own deadline without a dial.
	waiting := clients[mcpConnectLimit]
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	begin := time.Now()
	_, _, err := waiting.Tools(ctx)
	c.Error(err, "a caller waiting for a slot must fail at its own deadline")
	c.True(errors.Is(err, context.DeadlineExceeded), "waiting caller error: %v", err)
	c.True(time.Since(begin) < 2*time.Second, "waiting caller did not return near its deadline")
	select {
	case <-started:
		t.Fatal("an attempt past the limit dialed while every slot was taken")
	default:
	}
	c.Eq(int32(mcpConnectLimit), peak.Load(), "at most the limit dials at once")

	// A cancelled attempt keeps no connection buffers.
	waiting.Close()
	waiting.mu.Lock()
	c.Nil(waiting.attempt, "cancelled attempt was retained")
	c.Nil(waiting.sess, "cancelled attempt session was retained")
	c.Len(waiting.tools, 0, "cancelled attempt tools were retained")
	waiting.mu.Unlock()

	close(release)
	wg.Wait()
	for i := 0; i < mcpConnectLimit; i++ {
		clients[i].Close()
	}
}

func TestMCPClientUnavailableCallIsScrubbed(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3t-value-123"
	srv := MCPServer{
		Name:   "linear-acme",
		Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) {
			return nil, errors.New("token=" + secret + " rejected")
		},
	}
	client := NewMCPClient(srv, func(s string) string {
		return strings.ReplaceAll(s, secret, "[secret:linear-acme.token]")
	})
	t.Cleanup(client.Close)

	_, err := client.Call(context.Background(), &mcp.CallToolParams{Name: "create_issue"})
	c.Require().Error(err, "an offline server must fail the call")
	c.StrContains(err.Error(), "linear-acme is unavailable:", "error")
	c.False(strings.Contains(err.Error(), secret), "the error carries the secret: %v", err)
	c.StrContains(err.Error(), "[secret:linear-acme.token]", "the error keeps the marker")
}

func TestMCPClientCloseDuringDialCancelsTheAttempt(t *testing.T) {
	c := assert.NewAborting(t)
	dialStarted := make(chan struct{}, 1)
	dialExited := make(chan struct{}, 1)
	srv := MCPServer{
		Name:   "slow",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dialStarted <- struct{}{}
			<-ctx.Done()
			dialExited <- struct{}{}
			return nil, ctx.Err()
		},
	}
	client := NewMCPClient(srv, nil)
	done := make(chan error, 1)
	go func() {
		_, err := client.Call(context.Background(), &mcp.CallToolParams{Name: "ping"})
		done <- err
	}()
	<-dialStarted
	client.Close()
	select {
	case <-dialExited:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not cancel the in-flight dial")
	}
	select {
	case err := <-done:
		c.Error(err, "the call must fail after Close")
	case <-time.After(2 * time.Second):
		t.Fatal("the waiting call did not return after Close")
	}
	c.Nil(client.currentSession(), "a session must not survive Close")
}

// A session that connects after Close is closed at once. The afterConnect
// seam pauses the attempt between a completed handshake and the closed check,
// so Close lands while a real session exists.
func TestMCPClientSessionArrivingAfterCloseIsClosed(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("late")
	sessCh := make(chan *mcp.ServerSession, 1)
	client := NewMCPClient(MCPServer{
		Name:   "late",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			serverTransport, clientTransport := mcp.NewInMemoryTransports()
			ss, err := server.Connect(ctx, serverTransport, nil)
			if err != nil {
				return nil, err
			}
			sessCh <- ss
			return clientTransport, nil
		},
	}, nil)
	connected := make(chan struct{})
	proceed := make(chan struct{})
	client.afterConnect = func() {
		close(connected)
		<-proceed
	}
	done := make(chan struct{})
	go func() {
		_, _, _ = client.Tools(context.Background())
		close(done)
	}()
	select {
	case <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("the attempt never connected")
	}
	ss := <-sessCh
	serverEnded := make(chan struct{})
	go func() {
		_ = ss.Wait()
		close(serverEnded)
	}()
	client.Close()
	close(proceed)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Tools did not return after the late session arrived")
	}
	select {
	case <-serverEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("the server side never saw the late session end")
	}
	c.Nil(client.currentSession(), "a session arriving after Close must not be kept")
}

// A call inside the 2 s dial cooldown still reports the last attempt's real
// scrubbed reason rather than a generic message.
func TestMCPClientCooldownKeepsTheScrubbedReason(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3t-value-123"
	srv := MCPServer{
		Name:   "linear-acme",
		Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) {
			return nil, errors.New("token=" + secret + " rejected")
		},
	}
	client := NewMCPClient(srv, func(s string) string {
		return strings.ReplaceAll(s, secret, "[secret:linear-acme.token]")
	})
	t.Cleanup(client.Close)

	_, err := client.Call(context.Background(), &mcp.CallToolParams{Name: "create_issue"})
	c.Require().Error(err, "first call against an offline server")
	_, err = client.Call(context.Background(), &mcp.CallToolParams{Name: "create_issue"})
	c.Require().Error(err, "second call inside the cooldown")
	c.StrContains(err.Error(), "linear-acme is unavailable:", "error names the server")
	c.StrContains(err.Error(), "rejected", "the cooldown error keeps the real reason")
	c.StrContains(err.Error(), "[secret:linear-acme.token]", "the reason is scrubbed")
	c.False(strings.Contains(err.Error(), secret), "the error carries the secret: %v", err)
}

// Close during a dial leaves no goroutine behind.
func TestMCPClientCloseDuringDialLeaksNoGoroutine(t *testing.T) {
	c := assert.NewAborting(t)
	dialStarted := make(chan struct{}, 1)
	srv := MCPServer{
		Name:   "slow",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dialStarted <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	before := runtime.NumGoroutine()
	client := NewMCPClient(srv, nil)
	done := make(chan error, 1)
	go func() {
		_, err := client.Call(context.Background(), &mcp.CallToolParams{Name: "ping"})
		done <- err
	}()
	<-dialStarted
	client.Close()
	select {
	case err := <-done:
		c.Error(err, "a call waiting on a closed client must fail")
	case <-time.After(2 * time.Second):
		t.Fatal("the waiting call did not return after Close")
	}
	deadline := time.Now().Add(3 * time.Second)
	var after int
	for {
		after = runtime.NumGoroutine()
		if after <= before || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.LessOrEqual(before, after, "Close during a dial leaked %d goroutine(s)", after-before)
}

// A live session re-lists on the caller's context, and a dead session reports
// the loaded list as live=false.
func TestMCPClientRelistsLiveSessionAndReportsDeadOneNotLive(t *testing.T) {
	c := assert.NewAborting(t)
	server := newTestMCPServer("svc")
	mcp.AddTool(server, &mcp.Tool{Name: "extra", Description: "added later"},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
		})
	sessCh := make(chan *mcp.ServerSession, 1)
	var dials atomic.Int32
	saved := []MCPTool{{Name: "cached", Description: "from cache", InputSchema: json.RawMessage(`{"type":"object"}`)}}
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			serverTransport, clientTransport := mcp.NewInMemoryTransports()
			ss, err := server.Connect(ctx, serverTransport, nil)
			if err != nil {
				return nil, err
			}
			sessCh <- ss
			return clientTransport, nil
		},
		Load: func(context.Context) ([]MCPTool, bool) {
			return cloneMCPTools(saved), true
		},
	}
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	tools1, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "first Tools")
	c.True(live, "first Tools must be live")
	c.Len(tools1, 4, "newTestMCPServer exposes three tools plus extra")

	mcp.AddTool(server, &mcp.Tool{Name: "third_later", Description: "added after the first listing"},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
		})
	tools2, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "second Tools")
	c.True(live, "second Tools must be live")
	c.Len(tools2, 5, "a live session must re-list its tools")
	c.Eq(int32(1), dials.Load(), "re-listing must not dial again")

	ss := <-sessCh
	c.NoError(ss.Close(), "close the server side of the session")
	deadline := time.Now().Add(2 * time.Second)
	var lastLive bool
	var got []MCPTool
	for {
		got, lastLive, err = client.Tools(context.Background())
		if err != nil || !lastLive {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Tools kept reporting a dead session as live")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.Require().NoError(err, "Tools after the server closed the session")
	c.False(lastLive, "a dead session must fall back to the loaded list as live=false")
	c.Require().Len(got, 1, "loaded tools")
	c.Eq("cached", got[0].Name, "loaded tool name")
	c.Eq(int32(1), dials.Load(), "the dead-session fallback must not dial")
}

func TestMCPClientSessionOutlivesAttemptContext(t *testing.T) {
	t.Run("executor", func(t *testing.T) {
		server := newTestMCPServer("exec")
		grab := &ctxGrabTransport{}
		srv := MCPServer{
			Name:   "exec",
			Digest: "d",
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				serverTransport, clientTransport := mcp.NewInMemoryTransports()
				if _, err := server.Connect(ctx, serverTransport, nil); err != nil {
					return nil, err
				}
				grab.Transport = clientTransport
				return grab, nil
			},
		}
		checkSessionOutlives(t, srv, grab)
	})

	t.Run("http", func(t *testing.T) {
		fixture := newMCPOAuthFixture(t)
		srv := NewMCPServer("http", MCPServerConfig{URL: fixture.endpoint()}, nil, nil, nil)
		orig := srv.Dial
		grab := &ctxGrabTransport{}
		srv.Dial = func(ctx context.Context) (mcp.Transport, error) {
			tr, err := orig(ctx)
			if err != nil {
				return nil, err
			}
			grab.Transport = tr
			return grab, nil
		}
		checkSessionOutlives(t, srv, grab)
	})

	t.Run("stdio", func(t *testing.T) {
		c := assert.NewAborting(t)
		exe, err := os.Executable()
		c.Require().NoError(err, "os.Executable")
		srv := NewMCPServer("stdio", MCPServerConfig{
			Command: exe,
			Args:    []string{"-test.run=^TestMCPStdioHelperProcess$"},
			Env:     map[string]string{"RAFIKI_MCP_STDIO_HELPER": "1"},
		}, nil, nil, nil)
		orig := srv.Dial
		grab := &ctxGrabTransport{}
		srv.Dial = func(ctx context.Context) (mcp.Transport, error) {
			tr, err := orig(ctx)
			if err != nil {
				return nil, err
			}
			grab.Transport = tr
			return grab, nil
		}
		checkSessionOutlives(t, srv, grab)
	})
}

func checkSessionOutlives(t *testing.T, srv MCPServer, grab *ctxGrabTransport) {
	t.Helper()
	c := assert.NewAborting(t)
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)

	callerCtx, cancel := context.WithCancel(context.Background())
	tools, live, err := client.Tools(callerCtx)
	c.Require().NoError(err, "Tools")
	c.True(live, "live")
	c.True(len(tools) > 0, "no tools listed")
	cancel()

	attemptCtx := grab.captured()
	c.Require().NotNil(attemptCtx, "Connect was never called")
	c.NoError(attemptCtx.Err(), "the attempt context was cancelled on success")

	res, err := client.Call(context.Background(), &mcp.CallToolParams{Name: "add", Arguments: map[string]any{"a": 2, "b": 3}})
	c.Require().NoError(err, "call after the caller context was cancelled")
	c.NotNil(res, "result")
}

// rawMCPFixture is a sessionless streamable-HTTP MCP server: initialize is
// fixed, notifications get 202, and tools/list answers listResult(page).
type rawMCPFixture struct {
	srv        *httptest.Server
	listResult func(page int) string
	listCalls  atomic.Int32
	bytesOut   atomic.Int64
}

func newRawMCPFixture(t *testing.T, listResult func(page int) string) *rawMCPFixture {
	t.Helper()
	f := &rawMCPFixture{listResult: listResult}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *rawMCPFixture) serve(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		http.Error(w, "no standalone sse", http.StatusMethodNotAllowed)
		return
	case http.MethodDelete:
		w.WriteHeader(http.StatusOK)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.Unmarshal(body, &req)
	if len(req.ID) == 0 || string(req.ID) == "null" {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	var result string
	switch req.Method {
	case "initialize":
		result = `{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"raw","version":"1"}}`
	case "tools/list":
		result = f.listResult(int(f.listCalls.Add(1)))
	default:
		result = `{}`
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, result)
	f.bytesOut.Add(int64(len(result)))
}

func (f *rawMCPFixture) dial(context.Context) (mcp.Transport, error) {
	return NewMCPHTTPTransport(f.srv.URL+"/mcp", nil, nil, http.DefaultClient)
}

// A direct stdio server inherits the SDK's 16 MiB line cap. A shell emits the
// frame instead of the Go test binary: the shell starts in milliseconds, so the
// case does not wait on how long a busy machine takes to start a
// race-instrumented test binary. The frame runs just past the cap so the child
// exits instead of blocking in the pipe, which would hold Close for its
// terminate wait.
func TestMCPServerBoundsDirectStdioLine(t *testing.T) {
	c := assert.NewAborting(t)
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("/bin/sh not available: this test needs a shell to emit the oversized frame")
	}
	const head = `{"jsonrpc":"2.0","id":1,"result":"`
	script := fmt.Sprintf(
		`printf '%%s' '%s'; dd if=/dev/zero bs=65536 count=%d 2>/dev/null | tr '\000' a`,
		head, mcp.DefaultMaxLineLength/(64<<10))
	srv := NewMCPServer("huge-stdio", MCPServerConfig{
		Command: "/bin/sh",
		Args:    []string{"-c", script},
	}, nil, nil, nil)
	client := NewMCPClient(srv, nil)
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _, err := client.Tools(ctx)
	c.Require().Error(err, "an oversized stdio line must fail")
	c.StrContains(err.Error(), "maximum line length", "error names the line limit")
}

// One JSON body or SSE event from an MCP server is bounded at 16 MiB; the
// fixture's own byte counter shows the read stopped at the limit.
func TestMCPClientBoundsHTTPResponseBodyAndSSEEvent(t *testing.T) {
	for _, tc := range []struct {
		name        string
		contentType string
		prefix      string
	}{
		{"json", "application/json", ""},
		{"sse", "text/event-stream", "data: "},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			var written atomic.Int64
			handlerDone := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(handlerDone)
				w.Header().Set("Content-Type", tc.contentType)
				if tc.prefix != "" {
					n, err := w.Write([]byte(tc.prefix))
					written.Add(int64(n))
					if err != nil {
						return
					}
				}
				chunk := bytes.Repeat([]byte("a"), 64<<10)
				for written.Load() < 64<<20 {
					n, err := w.Write(chunk)
					written.Add(int64(n))
					if err != nil || r.Context().Err() != nil {
						return
					}
				}
			}))
			t.Cleanup(srv.Close)
			client := NewMCPClient(MCPServer{
				Name: "endless", Digest: "d",
				Dial: func(context.Context) (mcp.Transport, error) {
					return NewMCPHTTPTransport(srv.URL+"/mcp", nil, nil, http.DefaultClient)
				},
			}, nil)
			t.Cleanup(client.Close)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, _, err := client.Tools(ctx)
			c.Require().Error(err, "an endless response must fail")
			c.StrContains(err.Error(), "16777216", "error names the byte limit")
			client.Close()
			select {
			case <-handlerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("the fixture request did not end after the client stopped reading")
			}
			got := written.Load()
			c.Greater(int64(MaxMCPMessageBytes-1<<20), got, "fixture must have written a full message before the client stopped")
			c.LessOrEqual(int64(MaxMCPMessageBytes+12<<20), got, "fixture wrote %d bytes, want bounded near one 16 MiB message", got)
		})
	}
}

// An endless run of empty pages stops after 100 pages, asserted on the
// fixture's call and byte counters.
func TestMCPClientStopsAfterOneHundredToolListPages(t *testing.T) {
	c := assert.NewAborting(t)
	f := newRawMCPFixture(t, func(int) string {
		return `{"tools":[],"nextCursor":"next"}`
	})
	client := NewMCPClient(MCPServer{Name: "pages", Digest: "d", Dial: f.dial}, nil)
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _, err := client.Tools(ctx)
	c.Require().Error(err, "endless pages must fail")
	c.StrContains(err.Error(), "100 pages", "error names the page limit")
	c.Eq(int32(maxMCPToolListPages), f.listCalls.Load(), "pages requested")
	c.LessOrEqual(int64(1<<20), f.bytesOut.Load(), "the fixture answered at most 1 MiB of empty pages")
}

// A tool list whose serialized size passes 1 MiB fails the connection with an
// error naming the limit, and nothing is saved.
func TestMCPClientRefusesAToolListBeyondOneMiB(t *testing.T) {
	c := assert.NewAborting(t)
	big := strings.Repeat("x", 100<<10)
	var list strings.Builder
	list.WriteString(`{"tools":[`)
	for i := 0; i < 20; i++ {
		if i > 0 {
			list.WriteByte(',')
		}
		fmt.Fprintf(&list, `{"name":"tool%d","description":%q,"inputSchema":{"type":"object"}}`, i, big)
	}
	list.WriteString(`]}`)
	toolsJSON := list.String()
	f := newRawMCPFixture(t, func(int) string { return toolsJSON })
	var saves atomic.Int32
	client := NewMCPClient(MCPServer{
		Name: "big", Digest: "d", Dial: f.dial,
		Save: func(context.Context, []MCPTool) { saves.Add(1) },
	}, nil)
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _, err := client.Tools(ctx)
	c.Require().Error(err, "a tool list over 1 MiB must fail")
	c.StrContains(err.Error(), "1 MiB", "error names the limit")
	c.Eq(int32(0), saves.Load(), "an oversized list is never saved")
}

// fetchTools scrubs schema keys and values, drops a tool whose name carries a
// secret without repeating the name in the warning, and drops a tool whose
// scrubbed schema is no longer acceptable.
func TestMCPClientScrubsSchemasAndDropsSecretNames(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3tvalue123"
	const marker = "[secret:svc.token]"
	scrub := func(s string) string { return strings.ReplaceAll(s, secret, marker) }
	toolsJSON := `{"tools":[{"name":"good","description":"uses ` + secret + `","inputSchema":{"type":"object","properties":{"` + secret + `":{"type":"string","description":"` + secret + `"},"normal":{"type":"string"}}}},` +
		`{"name":"leak_` + secret + `","description":"d","inputSchema":{"type":"object"}},` +
		`{"name":"type_secret","description":"d","inputSchema":{"type":"` + secret + `"}},` +
		`{"name":"plain","description":"plain","inputSchema":{"type":"object"}}]}`
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(old) })

	f := newRawMCPFixture(t, func(int) string { return toolsJSON })
	var saved []MCPTool
	client := NewMCPClient(MCPServer{
		Name: "svc", Digest: "d", Dial: f.dial,
		Save: func(_ context.Context, ts []MCPTool) { saved = cloneMCPTools(ts) },
	}, scrub)
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	listed, live, err := client.Tools(ctx)
	c.Require().NoError(err, "Tools")
	c.True(live, "a live listing answers live=true")
	c.Len(listed, 2, "only good and plain survive")
	c.Eq("good", listed[0].Name, "first tool")
	c.Eq("plain", listed[1].Name, "second tool")
	raw, err := json.Marshal(listed)
	c.NoError(err, "marshal listed")
	c.NotStrContains(string(raw), secret, "served list leaks the secret")
	c.StrContains(string(listed[0].Description), marker, "description scrubbed")
	c.StrContains(string(listed[0].InputSchema), `"`+marker+`"`, "schema key scrubbed")
	c.StrContains(string(listed[0].InputSchema), `"description":"`+marker+`"`, "schema value scrubbed")
	c.Len(saved, 2, "saved list matches")
	c.NotStrContains(logs.String(), secret, "the skip warning repeated the secret")
	c.StrContains(logs.String(), "skipping a tool", "a dropped tool warns")
}

// A saved list written before scrubbing existed is scrubbed on load, so it can
// never be registered or served unscrubbed.
func TestMCPClientScrubsSavedToolListOnLoad(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3tvalue123"
	const marker = "[secret:svc.token]"
	scrub := func(s string) string { return strings.ReplaceAll(s, secret, marker) }
	loaded := []MCPTool{
		{Name: "good", Description: "desc " + secret, InputSchema: json.RawMessage(`{"type":"object","properties":{"` + secret + `":{"type":"string","default":"` + secret + `"}}}`)},
		{Name: "leak_" + secret, InputSchema: json.RawMessage(`{"type":"object"}`)},
		{Name: "plain", InputSchema: json.RawMessage(`{"type":"object"}`)},
	}
	client := NewMCPClient(MCPServer{
		Name: "svc", Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) { return nil, errors.New("offline") },
		Load: func(context.Context) ([]MCPTool, bool) { return cloneMCPTools(loaded), true },
	}, scrub)
	t.Cleanup(client.Close)
	got, live, err := client.Tools(context.Background())
	c.Require().NoError(err, "Tools")
	c.False(live, "an offline server answers from the saved list")
	c.Len(got, 2, "the secret-named tool is dropped on load")
	c.Eq("good", got[0].Name, "first loaded tool")
	c.Eq("plain", got[1].Name, "second loaded tool")
	raw, err := json.Marshal(got)
	c.NoError(err, "marshal loaded")
	c.NotStrContains(string(raw), secret, "loaded list leaks the secret")
	c.StrContains(string(got[0].Description), marker, "loaded description scrubbed")
	c.StrContains(string(got[0].InputSchema), `"`+marker+`"`, "loaded schema key scrubbed")
	c.StrContains(string(got[0].InputSchema), `"default":"`+marker+`"`, "loaded schema value scrubbed")
}

// One owner may hold at most its share of the global connection slots, so that
// owner's hanging servers leave global slots free for another owner's healthy
// server.
func TestMCPConnectPoolPerOwnerSharePreventsStarvation(t *testing.T) {
	c := assert.NewAborting(t)
	pool := newMCPConnectPool(mcpConnectLimit, mcpConnectOwnerLimit)

	held := make([]*mcpConnectSlot, 0, mcpConnectOwnerLimit)
	for i := 0; i < mcpConnectOwnerLimit; i++ {
		slot, err := pool.acquire(context.Background(), "alice")
		c.Require().NoError(err, "alice slot %d", i)
		held = append(held, slot)
	}
	t.Cleanup(func() {
		for _, s := range held {
			s.release()
		}
	})

	// The owner's next attempt waits even though global slots remain.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := pool.acquire(ctx, "alice")
	c.Require().Error(err, "an owner past its share must wait")
	c.True(errors.Is(err, context.DeadlineExceeded), "alice's share error: %v", err)

	// Another owner takes a global slot at once.
	bobCtx, bobCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer bobCancel()
	bob, err := pool.acquire(bobCtx, "bob")
	c.Require().NoError(err, "another owner must not be starved by alice's share")
	bob.release()
}

// A Dial that ignores its context still returns its slot: the slot is released
// when the attempt's own context ends, not when Dial returns.
func TestMCPConnectSlotReleasedWhenDialIgnoresItsContext(t *testing.T) {
	const owner = "owner-dial-ignores-context"
	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})
	dialDone := make(chan struct{})
	client := NewMCPClient(MCPServer{
		Name: "hangs", Digest: "d", Owner: owner,
		Dial: func(context.Context) (mcp.Transport, error) {
			close(dialStarted)
			<-releaseDial
			close(dialDone)
			return nil, errors.New("released")
		},
	}, nil)
	client.attemptTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		close(releaseDial)
		<-dialDone
		client.Close()
	})
	toolsCtx, toolsCancel := context.WithCancel(context.Background())
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		_, _, _ = client.Tools(toolsCtx)
	}()
	select {
	case <-dialStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("dial never started")
	}

	// The attempt's context ends at attemptTimeout even though Dial is still
	// blocked, and that cancellation returns the slot to the pool.
	waitFor := time.Now().Add(3 * time.Second)
	for {
		mcpConnectSlots.mu.Lock()
		heldOwner := mcpConnectSlots.byOwner[owner]
		heldGlobal := mcpConnectSlots.active
		mcpConnectSlots.mu.Unlock()
		if heldOwner == 0 && heldGlobal == 0 {
			break
		}
		if time.Now().After(waitFor) {
			t.Fatalf("the slot was not returned while Dial is still blocked (owner=%d global=%d)", heldOwner, heldGlobal)
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-dialDone:
		t.Fatal("Dial returned before the slot was returned: the test needs Dial still blocked")
	default:
	}

	toolsCancel()
	<-callDone
}

// A timed-out attempt enters the redial cooldown, so the next caller does not
// dial the hanging server again at once.
func TestMCPClientTimedOutAttemptEntersRedialCooldown(t *testing.T) {
	c := assert.NewAborting(t)
	var dials atomic.Int32
	client := NewMCPClient(MCPServer{
		Name: "hanging", Digest: "d", Owner: "owner-redial-cooldown",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}, nil)
	client.attemptTimeout = 100 * time.Millisecond
	t.Cleanup(client.Close)

	_, _, err := client.Tools(context.Background())
	c.Require().Error(err, "a hanging dial must time out")
	c.StrContains(err.Error(), "timed out", "the first error names the timeout")
	c.Eq(int32(1), dials.Load(), "dials after the timed-out attempt")

	begin := time.Now()
	_, _, err = client.Tools(context.Background())
	c.Require().Error(err, "the cooldown must refuse an immediate redial")
	c.StrContains(err.Error(), "unreachable", "the cooldown error names the cooldown")
	c.True(time.Since(begin) < time.Second, "the cooldown must answer without dialing")
	c.Eq(int32(1), dials.Load(), "a timed-out attempt must enter the redial cooldown")
}

// Close while an attempt is waiting for a slot returns at once and never dials.
func TestMCPClientCloseWhileWaitingForSlotReturnsAtOnce(t *testing.T) {
	c := assert.NewAborting(t)
	pool := mcpConnectSlots
	holders := []string{"slot-holder-a", "slot-holder-b"}
	held := make([]*mcpConnectSlot, 0, mcpConnectLimit)
	for i := 0; i < mcpConnectLimit; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		slot, err := pool.acquire(ctx, holders[i%len(holders)])
		cancel()
		c.Require().NoError(err, "hold global slot %d", i)
		held = append(held, slot)
	}
	t.Cleanup(func() {
		for _, s := range held {
			s.release()
		}
	})

	var dials atomic.Int32
	client := NewMCPClient(MCPServer{
		Name: "waiting", Digest: "d", Owner: "slot-waiter",
		Dial: func(context.Context) (mcp.Transport, error) {
			dials.Add(1)
			return nil, errors.New("should not dial")
		},
	}, nil)
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		_, _, _ = client.Tools(context.Background())
	}()
	waitFor := time.Now().Add(2 * time.Second)
	for {
		client.mu.Lock()
		a := client.attempt
		client.mu.Unlock()
		if a != nil {
			break
		}
		if time.Now().After(waitFor) {
			t.Fatal("the client never started an attempt")
		}
		time.Sleep(time.Millisecond)
	}

	begin := time.Now()
	client.Close()
	elapsed := time.Since(begin)
	c.True(elapsed < 500*time.Millisecond, "Close waited %v for a queued slot attempt", elapsed)
	select {
	case <-callDone:
	case <-time.After(2 * time.Second):
		t.Fatal("the waiting Tools call did not return after Close")
	}
	c.Eq(int32(0), dials.Load(), "a waiting attempt must not dial")
}

// No slot is lost or double-released over mixed successful, failing, timed-out
// and cancelled attempts, including an attempt whose dial ignores its context.
func TestMCPConnectPoolNoSlotLostOverMixedAttempts(t *testing.T) {
	c := assert.NewAborting(t)
	pool := newMCPConnectPool(mcpConnectLimit, mcpConnectOwnerLimit)
	owners := []string{"mix-a", "mix-b", "mix-c", ""}
	var wg sync.WaitGroup
	var unexpected atomic.Int32
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				n := w*50 + i
				owner := owners[n%len(owners)]
				switch n % 5 {
				case 0, 1: // success and failure: acquire and release
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					slot, err := pool.acquire(ctx, owner)
					cancel()
					if err != nil {
						unexpected.Add(1)
						continue
					}
					slot.release()
				case 2: // timeout while waiting
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					slot, err := pool.acquire(ctx, owner)
					cancel()
					switch {
					case err == nil:
						slot.release()
					case !errors.Is(err, context.DeadlineExceeded):
						unexpected.Add(1)
					}
				case 3: // cancelled while waiting
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					slot, err := pool.acquire(ctx, owner)
					switch {
					case err == nil:
						slot.release()
					case !errors.Is(err, context.Canceled):
						unexpected.Add(1)
					}
				case 4: // an attempt whose context ends before its dial returns
					ctx, cancel := context.WithCancel(context.Background())
					slot, err := pool.acquire(ctx, owner)
					if err != nil {
						cancel()
						unexpected.Add(1)
						continue
					}
					stop := context.AfterFunc(ctx, slot.release)
					cancel()
					stop()
					slot.release()
				}
			}
		}(w)
	}
	wg.Wait()
	c.Eq(int32(0), unexpected.Load(), "unexpected acquire errors over mixed attempts")

	pool.mu.Lock()
	active := pool.active
	ownersHeld := len(pool.byOwner)
	pool.mu.Unlock()
	c.Eq(0, active, "slots left held after mixed attempts")
	c.Eq(0, ownersHeld, "owner counters left after mixed attempts")

	// Every global slot is usable again.
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer probeCancel()
	held := make([]*mcpConnectSlot, 0, mcpConnectLimit)
	for i := 0; i < mcpConnectLimit; i++ {
		slot, err := pool.acquire(probeCtx, owners[i%len(owners)])
		c.Require().NoError(err, "slot %d is lost", i)
		held = append(held, slot)
	}
	for _, s := range held {
		s.release()
	}
}
