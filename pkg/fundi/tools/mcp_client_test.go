package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
