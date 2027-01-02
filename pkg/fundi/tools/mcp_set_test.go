package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/msg"
)

type pingArgs struct {
	B string `json:"b,omitempty" jsonschema:"second"`
	A string `json:"a,omitempty" jsonschema:"first"`
}

func mcpServerWithPing(name, description string) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: name}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: description},
		func(_ context.Context, _ *mcp.CallToolRequest, _ pingArgs) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong:" + name}}}, nil, nil
		})
	return server
}

// reorderedSpacedJSON renders v the way jsonb returns it: reordered keys and
// spaces after separators, not the compact sorted form json.Marshal produces.
func reorderedSpacedJSON(raw json.RawMessage) json.RawMessage {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return raw
	}
	var buf bytes.Buffer
	writeReorderedJSON(&buf, v)
	return json.RawMessage(buf.Bytes())
}

func writeReorderedJSON(buf *bytes.Buffer, v any) {
	switch val := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i := len(keys) - 1; i >= 0; i-- {
			if i != len(keys)-1 {
				buf.WriteString(", ")
			}
			kb, _ := json.Marshal(keys[i])
			buf.Write(kb)
			buf.WriteString(": ")
			writeReorderedJSON(buf, val[keys[i]])
		}
		buf.WriteByte('}')
	case []any:
		buf.WriteByte('[')
		for i, item := range val {
			if i > 0 {
				buf.WriteString(", ")
			}
			writeReorderedJSON(buf, item)
		}
		buf.WriteByte(']')
	default:
		b, _ := json.Marshal(val)
		buf.Write(b)
	}
}

func inMemoryDial(server *mcp.Server) func(context.Context) (mcp.Transport, error) {
	return func(ctx context.Context) (mcp.Transport, error) {
		serverTransport, clientTransport := mcp.NewInMemoryTransports()
		if _, err := server.Connect(ctx, serverTransport, nil); err != nil {
			return nil, err
		}
		return clientTransport, nil
	}
}

func toolNamesOf(defs []msg.ToolDef) []string {
	out := make([]string, 0, len(defs))
	for _, d := range defs {
		out = append(out, d.Name)
	}
	return out
}

// Offline with a saved list, then online: the registered list is byte-identical
// and a call works once the server comes back.
func TestMCPSetOfflineWithSavedListThenOnline(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping the service")
	var online atomic.Bool
	online.Store(true)

	var mu sync.Mutex
	var saved []MCPTool
	savedCh := make(chan struct{}, 1)
	makeServer := func() MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: "d1",
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				if !online.Load() {
					return nil, errors.New("executor greyshift is offline")
				}
				return inMemoryDial(server)(ctx)
			},
			Load: func(context.Context) ([]MCPTool, bool) {
				mu.Lock()
				defer mu.Unlock()
				if saved == nil {
					return nil, false
				}
				return cloneMCPTools(saved), true
			},
			Save: func(_ context.Context, tools []MCPTool) {
				stored := cloneMCPTools(tools)
				for i := range stored {
					stored[i].InputSchema = reorderedSpacedJSON(stored[i].InputSchema)
				}
				mu.Lock()
				saved = stored
				mu.Unlock()
				select {
				case savedCh <- struct{}{}:
				default:
				}
			},
		}
	}

	r1 := NewRegistry()
	set1 := NewMCPSet(r1, OutputPolicy{}, nil)
	c.Empty(set1.Reload(context.Background(), []MCPServer{makeServer()}), "warnings online")
	select {
	case <-savedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("the live list was never saved")
	}
	defsOnline := r1.Definitions()
	mu.Lock()
	storedSchema := append(json.RawMessage(nil), saved[0].InputSchema...)
	mu.Unlock()
	c.Require().Len(defsOnline, 1, "live definitions")
	c.False(bytes.Equal(storedSchema, defsOnline[0].InputSchema), "the fixture Load must return a reformatted schema, not the live bytes")
	c.StrContains(string(storedSchema), ": ", "the stored schema must be reformatted")
	set1.Close()

	online.Store(false)
	r2 := NewRegistry()
	set2 := NewMCPSet(r2, OutputPolicy{}, nil)
	t.Cleanup(set2.Close)
	c.Empty(set2.Reload(context.Background(), []MCPServer{makeServer()}), "warnings offline with a saved list")
	defsOffline := r2.Definitions()
	c.EqDeep(defsOnline, defsOffline, "offline Definitions must match the live list")

	online.Store(true)
	time.Sleep(mcpRedialCooldown + 100*time.Millisecond)
	c.Empty(set2.Reload(context.Background(), []MCPServer{makeServer()}), "warnings after reconnect")
	c.EqDeep(defsOnline, r2.Definitions(), "reconnected Definitions must stay byte-identical")
	res, err := r2.Execute(context.Background(), "mcp__svc__ping", json.RawMessage(`{}`))
	c.Require().NoError(err, "calling a saved tool once the server is online")
	c.Eq("pong:svc", res.Text, "tool result")
}

func TestMCPSetKeepsRegisteredToolsForTheSameDigestWhenUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3t-value-123"
	saved := []MCPTool{{
		Name:        "ping",
		Description: "uses token=" + secret,
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}}
	var loadOn atomic.Bool
	loadOn.Store(true)
	srv := MCPServer{
		Name:   "cached",
		Digest: "d1",
		Dial: func(context.Context) (mcp.Transport, error) {
			return nil, errors.New("offline")
		},
		Load: func(context.Context) ([]MCPTool, bool) {
			if !loadOn.Load() {
				return nil, false
			}
			return cloneMCPTools(saved), true
		},
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, func(s string) string {
		return strings.ReplaceAll(s, secret, "[secret:github.token]")
	})
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "warnings from a saved list")
	defs1 := r.Definitions()
	c.Require().Len(defs1, 1, "registered tools")
	c.False(strings.Contains(defs1[0].Description, secret), "registration did not scrub the description")
	c.StrContains(defs1[0].Description, "[secret:github.token]", "scrubbed marker")

	loadOn.Store(false)
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "warnings while keeping the previous digest")
	c.EqDeep(defs1, r.Definitions(), "previous tools must stay for the same digest")

	changed := srv
	changed.Digest = "d2"
	warnings := set.Reload(context.Background(), []MCPServer{changed})
	c.Require().Len(warnings, 1, "warnings for a changed digest with no saved list")
	c.StrContains(warnings[0], `MCP server "cached" is not available and has no saved tool list`, "warning text")
	c.Empty(r.Definitions(), "tools from an old digest must not be offered")
}

func TestMCPSetWarnsAndOmitsUnavailableServerWithNoSavedList(t *testing.T) {
	c := assert.NewAborting(t)
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	warnings := set.Reload(context.Background(), []MCPServer{{
		Name:   "missing",
		Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) {
			return nil, errors.New("no such server")
		},
	}})
	c.Require().Len(warnings, 1, "warnings")
	c.Eq(`MCP server "missing" is not available and has no saved tool list; its tools appear after /clear or a compaction once it connects`, warnings[0], "warning text")
	c.Empty(r.Definitions(), "tools from an unavailable server")
}

func TestMCPSetReloadAsksAllServersInParallelWithinSixSeconds(t *testing.T) {
	c := assert.NewAborting(t)
	good := mcpServerWithPing("good", "good ping")
	servers := make([]MCPServer, 0, 6)
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("hang%d", i)
		servers = append(servers, MCPServer{
			Name:   name,
			Digest: "d",
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
	}
	servers = append(servers, MCPServer{
		Name:   "good",
		Digest: "d",
		Dial:   inMemoryDial(good),
	})
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	start := time.Now()
	warnings := set.Reload(context.Background(), servers)
	elapsed := time.Since(start)
	c.LessOrEqual(6*time.Second, elapsed, "Reload with hanging servers took %v", elapsed)
	c.Len(warnings, 5, "warnings for the hanging servers")
	defs := r.Definitions()
	c.True(len(defs) == 1, "the good server's tool must be registered: %v", toolNamesOf(defs))
}

func TestMCPSetReusesClientForSameNameAndDigestAndClosesChanged(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	var dials atomic.Int32
	mk := func(digest string) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: digest,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				dials.Add(1)
				return inMemoryDial(server)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk("d1")}), "first reload")
	c.Eq(int32(1), dials.Load(), "first reload dial count")
	c.Empty(set.Reload(context.Background(), []MCPServer{mk("d1")}), "same digest reload")
	c.Eq(int32(1), dials.Load(), "same name and digest must reuse the client")
	c.Empty(set.Reload(context.Background(), []MCPServer{mk("d2")}), "changed digest reload")
	c.Eq(int32(2), dials.Load(), "a changed digest must dial a new client")
	c.Require().Len(r.Definitions(), 1, "one registered tool after digest change")
}

func TestMCPSetCollisionOrderFollowsServerName(t *testing.T) {
	c := assert.NewAborting(t)
	hyphen := mcpServerWithPing("hyphen", "from hyphen")
	underscore := mcpServerWithPing("underscore", "from underscore")
	mk := func(name string, server *mcp.Server) MCPServer {
		return MCPServer{Name: name, Digest: "d", Dial: inMemoryDial(server)}
	}
	for _, order := range [][]MCPServer{
		{mk("a_b", underscore), mk("a-b", hyphen)},
		{mk("a-b", hyphen), mk("a_b", underscore)},
	} {
		r := NewRegistry()
		set := NewMCPSet(r, OutputPolicy{}, nil)
		c.Empty(set.Reload(context.Background(), order), "warnings")
		defs := r.Definitions()
		c.Require().Len(defs, 1, "colliding tools registered")
		c.Eq("from hyphen", defs[0].Description, "which colliding server wins must follow name order")
		set.Close()
	}
}

// Between reloads the registered list never changes even when a server
// connects late with a different one; the next reload sees the new list.
func TestMCPSetRegisteredListStableBetweenReloads(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3t-value-123"
	live := mcpServerWithPing("svc", "from live token="+secret)
	saved := []MCPTool{{
		Name:        "ping",
		Description: "from cache token=" + secret,
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}}
	var online atomic.Bool
	var loadOnce atomic.Bool
	loadOnce.Store(true)
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			if !online.Load() {
				return nil, errors.New("offline")
			}
			return inMemoryDial(live)(ctx)
		},
		Load: func(context.Context) ([]MCPTool, bool) {
			if loadOnce.Swap(false) {
				return cloneMCPTools(saved), true
			}
			return nil, false
		},
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, func(s string) string {
		return strings.ReplaceAll(s, secret, "[secret:x]")
	})
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "warnings")
	before := r.Definitions()
	c.Require().Len(before, 1, "registered from cache")
	c.StrContains(before[0].Description, "from cache", "description")

	online.Store(true)
	time.Sleep(mcpRedialCooldown + 100*time.Millisecond)
	res, err := r.Execute(context.Background(), "mcp__svc__ping", json.RawMessage(`{}`))
	c.Require().NoError(err, "call that connects the server late")
	c.Eq("pong:svc", res.Text, "result")
	c.EqDeep(before, r.Definitions(), "a late connection must not change the registered list")

	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "reload warnings")
	after := r.Definitions()
	c.Require().Len(after, 1, "registered after reload")
	c.StrContains(after[0].Description, "from live", "the next reload registers the live list")
}

// A server with no saved list that connects LATE is not registered before the
// next reload, and its tools appear on that reload.
func TestMCPSetOmittedServerConnectsLateAndAppearsOnNextReload(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("late", "late ping")
	release := make(chan struct{})
	savedCh := make(chan struct{}, 1)
	srv := MCPServer{
		Name:   "late",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			<-release
			return inMemoryDial(server)(ctx)
		},
		Save: func(context.Context, []MCPTool) {
			select {
			case savedCh <- struct{}{}:
			default:
			}
		},
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)

	short, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	warnings := set.Reload(short, []MCPServer{srv})
	cancel()
	c.Require().Len(warnings, 1, "an omitted server warns")
	c.StrContains(warnings[0], "is not available and has no saved tool list", "warning text")
	c.Empty(r.Definitions(), "nothing registered before the late connection")

	close(release)
	select {
	case <-savedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("the late connection never saved its list")
	}
	c.Empty(r.Definitions(), "a late connection must not change the registered list by itself")
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "reload after the late connection")
	names := toolNamesOf(r.Definitions())
	c.Require().Len(names, 1, "the late server's tools appear on the next reload: %v", names)
	c.Eq("mcp__late__ping", names[0], "registered tool name")
}

// A connected session is re-listed on Reload, so a changed tool list reaches
// the registry and the cache without dialling again.
func TestMCPSetReloadRelistsALiveSession(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "first ping")
	var dials atomic.Int32
	var savedMu sync.Mutex
	var saved []MCPTool
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			return inMemoryDial(server)(ctx)
		},
		Save: func(_ context.Context, tools []MCPTool) {
			savedMu.Lock()
			saved = cloneMCPTools(tools)
			savedMu.Unlock()
		},
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "first reload")
	c.Eq(int32(1), dials.Load(), "first dial")
	c.Require().Len(r.Definitions(), 1, "first registered list")

	mcp.AddTool(server, &mcp.Tool{Name: "second_tool", Description: "added later"},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
		})
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "second reload")
	c.Eq(int32(1), dials.Load(), "the live session must not be dialled again")
	names := toolNamesOf(r.Definitions())
	c.Len(names, 2, "the second reload must pick up the new tool: %v", names)
	// The live listing's Save runs in the background, so wait for it.
	deadline := time.Now().Add(2 * time.Second)
	for {
		savedMu.Lock()
		savedCount := len(saved)
		savedMu.Unlock()
		if savedCount == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cache was not updated to two tools, got %d", savedCount)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Reload after Close dials nothing and registers nothing.
func TestMCPSetReloadAfterCloseDoesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	var dials atomic.Int32
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			return inMemoryDial(mcpServerWithPing("svc", "ping"))(ctx)
		},
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	set.Close()
	c.Empty(set.Reload(context.Background(), []MCPServer{srv}), "reload after close")
	c.Eq(int32(0), dials.Load(), "Reload after Close must not dial")
	c.Empty(r.Definitions(), "Reload after Close must not register")
}

// blockingCloseConn delays the connection's Close so a test can observe
// whether Reload waits for a hung session shutdown.
type blockingCloseConn struct {
	mcp.Connection
	closed  chan struct{}
	release chan struct{}
}

func (c *blockingCloseConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	<-c.release
	return c.Connection.Close()
}

type blockingCloseTransport struct {
	inner   mcp.Transport
	closed  chan struct{}
	release chan struct{}
}

func (t *blockingCloseTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &blockingCloseConn{Connection: conn, closed: t.closed, release: t.release}, nil
}

// Close waits for every session close the set starts, so a stdio server that
// ignores stdin EOF is not orphaned when the process exits.
func TestMCPSetCloseWaitsForSessionClose(t *testing.T) {
	newBlockingServer := func(digest string, closed, release chan struct{}) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: digest,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				serverTransport, clientTransport := mcp.NewInMemoryTransports()
				if _, err := mcpServerWithPing("svc", "ping").Connect(ctx, serverTransport, nil); err != nil {
					return nil, err
				}
				return &blockingCloseTransport{inner: clientTransport, closed: closed, release: release}, nil
			},
		}
	}

	t.Run("current session", func(t *testing.T) {
		c := assert.NewAborting(t)
		closed := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		r := NewRegistry()
		set := NewMCPSet(r, OutputPolicy{}, nil)
		t.Cleanup(func() { set.Close() })
		t.Cleanup(unblock)
		c.Empty(set.Reload(context.Background(), []MCPServer{newBlockingServer("d1", closed, release)}), "reload")
		closeDone := make(chan struct{})
		go func() {
			set.Close()
			close(closeDone)
		}()
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("the session was never closed")
		}
		select {
		case <-closeDone:
			t.Fatal("Close returned before the session close finished")
		case <-time.After(50 * time.Millisecond):
		}
		unblock()
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not return after the session close finished")
		}
	})

	t.Run("evicted client", func(t *testing.T) {
		c := assert.NewAborting(t)
		closed := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		r := NewRegistry()
		set := NewMCPSet(r, OutputPolicy{}, nil)
		t.Cleanup(func() { set.Close() })
		t.Cleanup(unblock)
		c.Empty(set.Reload(context.Background(), []MCPServer{newBlockingServer("d1", closed, release)}), "first reload")
		c.Empty(set.Reload(context.Background(), []MCPServer{{
			Name:   "svc",
			Digest: "d2",
			Dial:   inMemoryDial(mcpServerWithPing("svc", "ping")),
		}}), "second reload evicts the first client")
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("the evicted client's session was never closed")
		}
		closeDone := make(chan struct{})
		go func() {
			set.Close()
			close(closeDone)
		}()
		select {
		case <-closeDone:
			t.Fatal("Close returned while an evicted client's session close was still running")
		case <-time.After(50 * time.Millisecond):
		}
		unblock()
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not return after the evicted session close finished")
		}
	})
}

// Reload does not wait for an evicted client's session shutdown; a hung
// server cannot stall the reload.
func TestMCPSetReloadDoesNotWaitForEvictedSessionClose(t *testing.T) {
	c := assert.NewAborting(t)
	closed := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	srv := func(digest string) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: digest,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				serverTransport, clientTransport := mcp.NewInMemoryTransports()
				if _, err := mcpServerWithPing("svc", "ping").Connect(ctx, serverTransport, nil); err != nil {
					return nil, err
				}
				return &blockingCloseTransport{inner: clientTransport, closed: closed, release: release}, nil
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{srv("d1")}), "first reload")

	done := make(chan []string, 1)
	go func() { done <- set.Reload(context.Background(), []MCPServer{srv("d2")}) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Reload waited for the evicted client's blocked Close")
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the evicted client's session was never closed")
	}
}

// addMCPTool adds another tool to an in-memory server, so one server can offer
// more than the ping fixture's single tool.
func addMCPTool(server *mcp.Server, name string) {
	mcp.AddTool(server, &mcp.Tool{Name: name, Description: "tool " + name},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok:" + name}}}, nil, nil
		})
}

// closeObservingTransport records the close of the connection its Connect
// returned, so a test can tell which client a reload closed.
type closeObservingTransport struct {
	inner  mcp.Transport
	closed chan struct{}
	once   sync.Once
}

func (t *closeObservingTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &closeObservingConn{Connection: conn, closed: t.closed, once: &t.once}, nil
}

type closeObservingConn struct {
	mcp.Connection
	closed chan struct{}
	once   *sync.Once
}

func (c *closeObservingConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Connection.Close()
}

// observingDial returns a Dial over the in-memory server whose connection
// close closes closed.
func observingDial(server *mcp.Server, closed chan struct{}) func(context.Context) (mcp.Transport, error) {
	return func(ctx context.Context) (mcp.Transport, error) {
		inner, err := inMemoryDial(server)(ctx)
		if err != nil {
			return nil, err
		}
		return &closeObservingTransport{inner: inner, closed: closed}, nil
	}
}

func waitForClose(t *testing.T, closed <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s was never closed", what)
	}
}

func assertStillOpen(t *testing.T, closed <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-closed:
		t.Fatalf("%s was closed when it should have stayed open", what)
	case <-time.After(50 * time.Millisecond):
	}
}

// setClient returns the set's live client for the normalized server name.
func setClient(t *testing.T, s *MCPSet, normalized string) *MCPClient {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.clients {
		if e.normalized == normalized {
			return e.client
		}
	}
	t.Fatalf("the set holds no client for %q", normalized)
	return nil
}

// Prepare resolves a new set without touching the registry, and leaves a live
// client's own server record alone until Commit installs it.
func TestMCPSetPrepareLeavesRegistryAndDefinitionsUnchanged(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	var dials atomic.Int32
	mk := func(allow func(string) bool) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: "d1",
			Allow:  allow,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				dials.Add(1)
				return inMemoryDial(server)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk(nil)}), "first reload")
	before := r.Definitions()
	c.Require().Len(before, 1, "registered tool")
	c.Require().True(setClient(t, set, "svc").serverSnapshot().Allow == nil, "the reloaded client carries the server it was installed with")

	refuse := func(string) bool { return false }
	reload, warnings := set.Prepare(context.Background(), []MCPServer{mk(refuse)})
	c.Empty(warnings, "warnings")
	c.Eq(int32(1), dials.Load(), "Prepare must reuse the live client")
	c.EqDeep(before, r.Definitions(), "Prepare must leave the registered definitions unchanged")
	c.Empty(reload.Tools(), "the prepared tools are the narrowed ones")
	c.True(setClient(t, set, "svc").serverSnapshot().Allow == nil, "Prepare must not change a live client's server record")
	res, err := r.Execute(context.Background(), "mcp__svc__ping", json.RawMessage(`{}`))
	c.Require().NoError(err, "the old client still runs its tool after Prepare")
	c.Eq("pong:svc", res.Text, "result after Prepare")

	reload.Commit()
	c.Empty(r.Definitions(), "Commit installs the narrowed list")
	c.True(setClient(t, set, "svc").serverSnapshot().Allow != nil, "Commit records the reused client's server")
}

// Discard closes only the clients Prepare created; the set's own client stays
// registered and usable.
func TestMCPSetDiscardClosesOnlyTheNewClient(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	closedOld := make(chan struct{})
	closedNew := make(chan struct{})
	var dials atomic.Int32
	mk := func(digest string, closed chan struct{}) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: digest,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				dials.Add(1)
				return observingDial(server, closed)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk("d1", closedOld)}), "first reload")
	before := r.Definitions()
	c.Require().Len(before, 1, "registered tool")

	reload, warnings := set.Prepare(context.Background(), []MCPServer{mk("d2", closedNew)})
	c.Empty(warnings, "warnings")
	c.Eq(int32(2), dials.Load(), "Prepare dials the new server")
	c.EqDeep(before, r.Definitions(), "Prepare must not change the registry")
	c.Len(reload.Tools(), 1, "prepared tools")

	reload.Discard()
	waitForClose(t, closedNew, "the discarded client")
	assertStillOpen(t, closedOld, "the set's own client")
	c.EqDeep(before, r.Definitions(), "Discard must not change the registry")

	res, err := r.Execute(context.Background(), "mcp__svc__ping", json.RawMessage(`{}`))
	c.Require().NoError(err, "the old client stays usable after Discard")
	c.Eq("pong:svc", res.Text, "result after Discard")
	c.Eq("d1", setClient(t, set, "svc").serverSnapshot().Digest, "the set keeps its own client")

	reload.Commit()
	c.EqDeep(before, r.Definitions(), "Commit after Discard must register nothing")
	c.Eq(int32(2), dials.Load(), "Commit after Discard must not dial")
	assertStillOpen(t, closedOld, "the set's own client")
}

// A commit whose server keeps its digest reuses the live connection, so a
// wider Allow adds tools without a second dial.
func TestMCPSetCommitWideningAllowOpensNoSecondConnection(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	addMCPTool(server, "extra")
	var dials atomic.Int32
	mk := func(allow func(string) bool) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: "d1",
			Allow:  allow,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				dials.Add(1)
				return inMemoryDial(server)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk(func(tool string) bool { return tool == "ping" })}), "first reload")
	c.Eq(int32(1), dials.Load(), "first dial")
	c.EqDeep([]string{"mcp__svc__ping"}, toolNamesOf(r.Definitions()), "only the allowed tool is registered")

	reload, warnings := set.Prepare(context.Background(), []MCPServer{mk(nil)})
	c.Empty(warnings, "warnings")
	c.Eq(int32(1), dials.Load(), "Prepare must reuse the live client")
	prepared := make([]string, 0, len(reload.Tools()))
	for _, tool := range reload.Tools() {
		prepared = append(prepared, tool.Name())
	}
	c.ElementsMatch([]string{"mcp__svc__extra", "mcp__svc__ping"}, prepared, "prepared tools")

	reload.Commit()
	c.Eq(int32(1), dials.Load(), "a wider Allow must reuse the live connection")
	c.EqDeep([]string{"mcp__svc__extra", "mcp__svc__ping"}, toolNamesOf(r.Definitions()), "both tools after Commit")
}

// A server that stops answering keeps its full list, so a wider Allow reaches
// a tool the set had filtered out before.
func TestMCPSetKeptListOffersANewlyAllowedToolWhenUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	saved := []MCPTool{
		{Name: "ping", Description: "ping", InputSchema: json.RawMessage(`{"type":"object"}`)},
		{Name: "extra", Description: "extra", InputSchema: json.RawMessage(`{"type":"object"}`)},
	}
	var loadOn atomic.Bool
	loadOn.Store(true)
	mk := func(allow func(string) bool) MCPServer {
		return MCPServer{
			Name:   "cached",
			Digest: "d1",
			Allow:  allow,
			Dial: func(context.Context) (mcp.Transport, error) {
				return nil, errors.New("offline")
			},
			Load: func(context.Context) ([]MCPTool, bool) {
				if !loadOn.Load() {
					return nil, false
				}
				return cloneMCPTools(saved), true
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk(func(tool string) bool { return tool == "ping" })}), "warnings from a saved list")
	c.EqDeep([]string{"mcp__cached__ping"}, toolNamesOf(r.Definitions()), "only the allowed tool is registered")

	loadOn.Store(false)
	reload, warnings := set.Prepare(context.Background(), []MCPServer{mk(nil)})
	c.Empty(warnings, "warnings while the kept list answers")
	reload.Commit()
	c.EqDeep([]string{"mcp__cached__extra", "mcp__cached__ping"}, toolNamesOf(r.Definitions()), "the kept list is filtered again")
}

// A commit on a set closed after Prepare registers nothing and closes the
// clients Prepare created, which the set never owned.
func TestMCPSetCommitAfterCloseRegistersNothingAndClosesNewClients(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	closedOld := make(chan struct{})
	closedNew := make(chan struct{})
	var dials atomic.Int32
	mk := func(digest string, closed chan struct{}) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: digest,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				dials.Add(1)
				return observingDial(server, closed)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk("d1", closedOld)}), "first reload")
	before := r.Definitions()
	c.Require().Len(before, 1, "registered tool")

	reload, warnings := set.Prepare(context.Background(), []MCPServer{mk("d2", closedNew)})
	c.Empty(warnings, "warnings")
	c.Len(reload.Tools(), 1, "prepared tools")

	set.Close()
	waitForClose(t, closedOld, "the client the set owned")
	assertStillOpen(t, closedNew, "the client Prepare created")

	reload.Commit()
	waitForClose(t, closedNew, "the client Prepare created")
	c.EqDeep(before, r.Definitions(), "Commit after Close must register nothing")
	c.Eq(int32(2), dials.Load(), "Commit after Close must not dial")
}

func TestMCPSetPrepareAfterCloseDoesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	var dials atomic.Int32
	srv := MCPServer{
		Name:   "svc",
		Digest: "d",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			return inMemoryDial(mcpServerWithPing("svc", "ping"))(ctx)
		},
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	set.Close()

	reload, warnings := set.Prepare(context.Background(), []MCPServer{srv})
	c.Empty(warnings, "warnings")
	c.Empty(reload.Tools(), "a Prepare after Close resolves no tool")
	c.Eq(int32(0), dials.Load(), "Prepare after Close must not dial")

	reload.Commit()
	reload.Discard()
	c.Empty(r.Definitions(), "a Prepare after Close registers nothing")
	c.Eq(int32(0), dials.Load(), "the reload never dials")
}

// Commit takes effect and a later Discard does nothing, so the new client
// stays with the set.
func TestMCPSetCommitThenDiscardKeepsTheNewClient(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	closedOld := make(chan struct{})
	closedNew := make(chan struct{})
	mk := func(digest string, closed chan struct{}) MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: digest,
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				return observingDial(server, closed)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk("d1", closedOld)}), "first reload")

	reload, warnings := set.Prepare(context.Background(), []MCPServer{mk("d2", closedNew)})
	c.Empty(warnings, "warnings")
	reload.Commit()
	waitForClose(t, closedOld, "the evicted client")
	c.Eq("d2", setClient(t, set, "svc").serverSnapshot().Digest, "Commit installs the new client")

	reload.Discard()
	assertStillOpen(t, closedNew, "the committed client")
	c.Eq("d2", setClient(t, set, "svc").serverSnapshot().Digest, "Discard after Commit keeps the installed client")
	res, err := r.Execute(context.Background(), "mcp__svc__ping", json.RawMessage(`{}`))
	c.Require().NoError(err, "the committed client runs its tool")
	c.Eq("pong:svc", res.Text, "result after Commit")
}

// A reused client with no live session dials the server record it was created
// with, so a reload whose working Dial keeps the same digest replaces it.
func TestMCPSetReloadReplacesAClientThatNeverConnected(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	var online atomic.Bool
	var dials atomic.Int32
	mk := func() MCPServer {
		return MCPServer{
			Name:   "svc",
			Digest: "d1",
			Dial: func(ctx context.Context) (mcp.Transport, error) {
				dials.Add(1)
				if !online.Load() {
					return nil, errors.New("stale credential")
				}
				return inMemoryDial(server)(ctx)
			},
		}
	}
	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)

	warnings := set.Reload(context.Background(), []MCPServer{mk()})
	c.Require().Len(warnings, 1, "a server that never connected warns")
	c.Empty(r.Definitions(), "no tools while the dial fails")
	c.Eq(int32(1), dials.Load(), "the first reload dials once")

	online.Store(true)
	c.Empty(set.Reload(context.Background(), []MCPServer{mk()}), "warnings once the working dial is used")
	c.Eq(int32(2), dials.Load(), "the reload must dial the new record, not the failed client's cooldown")
	c.EqDeep([]string{"mcp__svc__ping"}, toolNamesOf(r.Definitions()), "the tools appear on the reload with the working dial")
}

// Close waits for a Prepare that is still listing and closes the clients it
// created, so no session outlives the set when the reload is never committed.
func TestMCPSetCloseWaitsForAPrepareThatIsListing(t *testing.T) {
	c := assert.NewAborting(t)
	server := mcpServerWithPing("svc", "ping")
	oldClosed := make(chan struct{})
	newClosed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	dialStarted := make(chan struct{})
	var dials atomic.Int32

	r := NewRegistry()
	set := NewMCPSet(r, OutputPolicy{}, nil)
	t.Cleanup(set.Close)
	t.Cleanup(unblock)
	c.Empty(set.Reload(context.Background(), []MCPServer{{
		Name:   "svc",
		Digest: "d1",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			return observingDial(server, oldClosed)(ctx)
		},
	}}), "first reload")
	before := r.Definitions()
	c.Require().Len(before, 1, "registered tool")

	blocking := MCPServer{
		Name:   "svc",
		Digest: "d2",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			dials.Add(1)
			close(dialStarted)
			<-release
			return observingDial(server, newClosed)(ctx)
		},
	}
	type prepared struct {
		reload   *MCPReload
		warnings []string
	}
	preparedCh := make(chan prepared, 1)
	go func() {
		reload, warnings := set.Prepare(context.Background(), []MCPServer{blocking})
		preparedCh <- prepared{reload: reload, warnings: warnings}
	}()

	select {
	case <-dialStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("Prepare never dialled the new server")
	}

	closeDone := make(chan struct{})
	go func() {
		set.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned while a Prepare was still listing")
	case <-time.After(100 * time.Millisecond):
	}

	unblock()
	var prep prepared
	select {
	case prep = <-preparedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Prepare never returned after the dial was released")
	}
	waitForClose(t, closeDone, "Close")
	waitForClose(t, newClosed, "the client Prepare created")
	waitForClose(t, oldClosed, "the client the set owned")

	c.Empty(prep.warnings, "warnings")
	c.Len(prep.reload.Tools(), 1, "the reload resolved its tools before Close landed")
	prep.reload.Commit()
	c.EqDeep(before, r.Definitions(), "a Commit after Close registers nothing")
	c.Eq(int32(2), dials.Load(), "nothing dials after Close")
}
