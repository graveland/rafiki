package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/msg"
)

func mcpServerWithPing(name, description string) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: name}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: description},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong:" + name}}}, nil, nil
		})
	return server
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
				mu.Lock()
				saved = cloneMCPTools(tools)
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
