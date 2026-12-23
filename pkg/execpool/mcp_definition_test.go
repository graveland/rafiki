// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

// mcpDefinitionPoolFixture joins a real pkg/executor.Server to a fresh Pool
// whose executor row is named greyshift, so capability refusals can name it.
func mcpDefinitionPoolFixture(t *testing.T, opts executor.Options) (*Pool, string) {
	t.Helper()
	const executorID = "exec-mcpdef"
	store := newFakeStore(executorID)
	store.update(func(e *executors.Executor) {
		e.Labels = map[string]string{"machine": "greyshift"}
	})
	p := New(store)
	p.healthInterval = time.Hour
	if opts.Root == "" {
		opts.Root = t.TempDir()
	}
	opts.NoLSP = true
	srv := executor.NewServer(opts)
	assert.NewAborting(t).NoError(joinViaUpgrade(t, p, srv))
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })
	return p, executorID
}

func mcpSession(t *testing.T, tr mcp.Transport) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
	session, err := client.Connect(t.Context(), tr, nil)
	assert.NewAborting(t).NoError(err, "Connect")
	t.Cleanup(func() { _ = session.Close() })
	return session
}

// The two forms run side by side on one executor: a declared name and a
// definition's argv, each seeing its own process.
func TestMCPDefinitionAndDeclaredFormSideBySide(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{
		MCPCommands: map[string][]string{"fixture": mcpFixtureArgv("-mcpstdio")},
	})
	declared := mcpSession(t, NewMCPStdioTransport(p, executorID, "fixture"))
	definition := mcpSession(t, NewMCPProcessTransport(p, executorID, MCPProcess{
		Label:     "fixture-definition",
		Argv:      mcpFixtureArgv("-mcpstdio"),
		Env:       map[string]string{"DEF_MCP_VAR": "present"},
		BudgetKey: "fixture-definition-v1",
	}))
	for name, session := range map[string]*mcp.ClientSession{"declared": declared, "definition": definition} {
		tools, err := session.ListTools(context.Background(), nil)
		c.Require().NoError(err, "%s ListTools", name)
		c.Eq(len(tools.Tools), 1, "%s tool count", name)
		res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
			Name:      "echo",
			Arguments: map[string]any{"message": "hello"},
		})
		c.Require().NoError(err, "%s CallTool", name)
		c.Require().True(len(res.Content) == 1, "%s content blocks", name)
		text, ok := res.Content[0].(*mcp.TextContent)
		c.True(ok, "%s content is not text", name)
		c.Eq(text.Text, "echo: hello", "%s tool result", name)
	}
}

func TestMCPProcessTransportRefusedByDeclaredOnly(t *testing.T) {
	c := assert.NewAborting(t)
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
	}))
	defer upstream.Close()
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{
		MCPDeclaredOnly: true,
		MCPCommands:     map[string][]string{"fixture": mcpFixtureArgv("-mcpstdio")},
	})
	c.False(p.SupportsMCPDefinitions(executorID), "declared-only executor reported definitions")
	c.True(p.SupportsMCPChildServers(executorID), "mcp_child_servers is always true")

	tr := NewMCPProcessTransport(p, executorID, MCPProcess{
		Label:     "refused-definition",
		Argv:      mcpFixtureArgv("-mcpstdio"),
		BudgetKey: "refused-v1",
	})
	_, err := tr.Connect(t.Context())
	c.Require().Error(err, "definition accepted on a declared-only executor")
	c.Eq("executor greyshift does not accept MCP definitions: upgrade it, or remove --mcp-declared-only", err.Error(), "message")

	target := NewMCPTargetTransport(p, executorID, upstream.URL+"/mcp")
	_, err = (&http.Client{Transport: target}).Get(upstream.URL + "/mcp")
	c.Require().Error(err, "target_url accepted on a declared-only executor")
	c.StrContains(err.Error(), "executor greyshift does not accept MCP definitions: upgrade it, or remove --mcp-declared-only", "message")
	c.Eq(int32(0), upstreamCalls.Load(), "the refused target reached the upstream")

	// The declared form still works on a declared-only executor.
	declared := mcpSession(t, NewMCPStdioTransport(p, executorID, "fixture"))
	tools, err := declared.ListTools(context.Background(), nil)
	c.NoError(err, "declared ListTools")
	c.Eq(len(tools.Tools), 1, "declared tool count")
}

// legacyMCPDefinitionsPeer is an executor binary that predates mcp_definitions:
// its Describe omits the field, and it counts every stream it is asked for.
type legacyMCPDefinitionsPeer struct {
	*executor.Server
	mcpCalls   atomic.Int32
	proxyCalls atomic.Int32
}

func (p *legacyMCPDefinitionsPeer) Describe(ctx context.Context, req *connect.Request[executorpb.DescribeRequest]) (*connect.Response[executorpb.DescribeResponse], error) {
	resp, err := p.Server.Describe(ctx, req)
	if err == nil {
		resp.Msg.McpDefinitions = false
		resp.Msg.McpChildServers = false
	}
	return resp, err
}

func (p *legacyMCPDefinitionsPeer) MCPStdio(ctx context.Context, stream *connect.BidiStream[executorpb.MCPStdioRequest, executorpb.MCPStdioResponse]) error {
	p.mcpCalls.Add(1)
	return p.Server.MCPStdio(ctx, stream)
}

func (p *legacyMCPDefinitionsPeer) Proxy(ctx context.Context, stream *connect.BidiStream[executorpb.ProxyRequest, executorpb.ProxyResponse]) error {
	p.proxyCalls.Add(1)
	return p.Server.Proxy(ctx, stream)
}

func TestMCPDefinitionsRefusedOnAnOldExecutorBeforeAnyStream(t *testing.T) {
	c := assert.NewAborting(t)
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
	}))
	defer upstream.Close()
	const executorID = "exec-old-defs"
	store := newFakeStore(executorID)
	store.update(func(e *executors.Executor) { e.Labels = map[string]string{"machine": "greyshift"} })
	p := New(store)
	p.healthInterval = time.Hour
	peer := &legacyMCPDefinitionsPeer{Server: executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true})}
	c.NoError(joinViaUpgrade(t, p, peer), "join")
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })
	c.False(p.SupportsMCPDefinitions(executorID), "old executor reported definitions")
	c.False(p.SupportsMCPChildServers(executorID), "old executor reported child servers")

	tr := NewMCPProcessTransport(p, executorID, MCPProcess{
		Label:     "old-peer-definition",
		Argv:      mcpFixtureArgv("-mcpstdio"),
		BudgetKey: "old-peer-v1",
	})
	_, err := tr.Connect(t.Context())
	c.Require().Error(err, "a definition was sent to an old executor")
	c.Eq("executor greyshift does not accept MCP definitions: upgrade it, or remove --mcp-declared-only", err.Error(), "message")
	c.Eq(int32(0), peer.mcpCalls.Load(), "an old executor received an MCPStdio stream")

	target := NewMCPTargetTransport(p, executorID, upstream.URL+"/mcp")
	_, err = (&http.Client{Transport: target}).Get(upstream.URL + "/mcp")
	c.Require().Error(err, "a target_url was sent to an old executor")
	c.StrContains(err.Error(), "executor greyshift does not accept MCP definitions: upgrade it, or remove --mcp-declared-only", "target message")
	c.Eq(int32(0), peer.proxyCalls.Load(), "an old executor received a Proxy stream")
	c.Eq(int32(0), upstreamCalls.Load(), "the refused target reached its upstream")
}

func TestMCPTargetTransportRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	var gotMethod, gotPath, gotQuery, gotHeader, gotBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotHeader = r.Header.Get("Authorization")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("X-Reply", "yes")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("world"))
	}))
	defer upstream.Close()
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	c.True(p.SupportsMCPDefinitions(executorID), "real executor reported no definitions support")
	target := upstream.URL + "/mcp?x=1"
	rt := NewMCPTargetTransport(p, executorID, target)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader("hello"))
	c.Require().NoError(err, "NewRequest")
	req.Header.Set("Authorization", "Bearer synthetic-token")
	resp, err := (&http.Client{Transport: rt}).Do(req)
	c.Require().NoError(err, "RoundTrip")
	defer resp.Body.Close()
	c.Eq(http.StatusCreated, resp.StatusCode, "status")
	c.Eq("yes", resp.Header.Get("X-Reply"), "response header")
	body, err := io.ReadAll(resp.Body)
	c.Require().NoError(err, "read body")
	c.Eq("world", string(body), "response body")
	c.Eq(http.MethodPost, gotMethod, "upstream method")
	c.Eq("/mcp", gotPath, "upstream path")
	c.Eq("x=1", gotQuery, "upstream query")
	c.Eq("Bearer synthetic-token", gotHeader, "upstream header")
	c.Eq("hello", gotBody, "upstream body")
}

func TestMCPTargetTransportRefusesADifferentURL(t *testing.T) {
	c := assert.NewAborting(t)
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
	}))
	defer upstream.Close()
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	target := upstream.URL + "/mcp"
	rt := NewMCPTargetTransport(p, executorID, target)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, upstream.URL+"/other?token=secret-query", nil)
	c.Require().NoError(err, "NewRequest")
	_, err = rt.RoundTrip(req)
	c.Require().Error(err, "a request for another URL was relayed")
	c.StrContains(err.Error(), "request URL is not the configured target", "error")
	c.NotStrContains(err.Error(), "secret-query", "query string leaked")
	c.Eq(int32(0), upstreamCalls.Load(), "the mismatched URL reached the upstream")
}

func TestMCPTargetTransportRefusesCrossOriginRedirect(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		method := http.MethodGet
		if status == http.StatusTemporaryRedirect {
			method = http.MethodPost
		}
		t.Run(fmt.Sprintf("%s/%s", method, http.StatusText(status)), func(t *testing.T) {
			c := assert.NewAborting(t)
			var originCalls, foreignCalls atomic.Int32
			foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				foreignCalls.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer foreign.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originCalls.Add(1)
				w.Header().Set("Location", foreign.URL+"/stolen?token=secret-location")
				w.WriteHeader(status)
			}))
			defer origin.Close()
			p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
			target := origin.URL + "/start"
			rt := NewMCPTargetTransport(p, executorID, target)
			var body io.Reader
			if method == http.MethodPost {
				body = strings.NewReader("payload")
			}
			req, err := http.NewRequestWithContext(t.Context(), method, target, body)
			c.Require().NoError(err, "NewRequest")
			resp, err := (&http.Client{Transport: rt}).Do(req)
			if resp != nil {
				resp.Body.Close()
			}
			c.Require().Error(err, "a cross-origin redirect was followed")
			c.True(errors.Is(err, providerhttp.ErrUnsafeRedirect), "error does not name the unsafe redirect: %v", err)
			c.NotStrContains(err.Error(), "secret-location", "redirect query leaked")
			c.Eq(int32(1), originCalls.Load(), "origin requests")
			c.Eq(int32(0), foreignCalls.Load(), "the second host received a request")
		})
	}
}

// nonLoopbackIPv4 returns a non-loopback IPv4 address of this machine, so a
// test target is a host Go's ProxyFromEnvironment would actually proxy.
func nonLoopbackIPv4(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		ipnet, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		if ip := ipnet.IP.To4(); ip != nil && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
			return ip.String()
		}
	}
	return ""
}

func TestMCPTargetTransportIgnoresEnvironmentProxy(t *testing.T) {
	c := assert.NewAborting(t)
	if nonLoopbackIPv4(t) == "" {
		t.Skip("no non-loopback IPv4 address on this machine")
	}
	if os.Getenv("RAFIKI_TEST_ENV_PROXY_CHILD") == "" {
		// Go caches the environment proxy once per process, and this package's
		// fixture already dials loopback, so the real check runs in a fresh
		// child process whose environment names the proxy from the start.
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
		}))
		defer proxySrv.Close()
		cmd := exec.Command(os.Args[0], "-test.run=^TestMCPTargetTransportIgnoresEnvironmentProxy$")
		cmd.Env = append(os.Environ(),
			"RAFIKI_TEST_ENV_PROXY_CHILD=1",
			"HTTP_PROXY="+proxySrv.URL,
			"http_proxy="+proxySrv.URL,
			"NO_PROXY=",
			"no_proxy=",
		)
		out, err := cmd.CombinedOutput()
		c.Require().NoError(err, "child target test failed:\n%s", out)
		return
	}

	ip := nonLoopbackIPv4(t)
	var upstreamCalls atomic.Int32
	ln, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
	if err != nil {
		t.Skipf("cannot listen on %s: %v", ip, err)
	}
	upstream := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})}
	t.Cleanup(func() { _ = upstream.Close() })
	go func() { _ = upstream.Serve(ln) }()
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	target := "http://" + ln.Addr().String() + "/mcp"
	rt := NewMCPTargetTransport(p, executorID, target)
	resp, err := (&http.Client{Transport: rt}).Get(target)
	c.NoError(err, "target request with HTTP_PROXY set")
	if resp != nil {
		resp.Body.Close()
		c.Eq(http.StatusNoContent, resp.StatusCode, "status")
	}
	c.Eq(int32(1), upstreamCalls.Load(), "target received the request")
}

// The target is compared against the parsed URL's spelling: url.URL.String
// lower-cases the scheme, so a definition such as HTTP://host/mcp is accepted.
func TestMCPTargetTransportAcceptsANormalizedTargetURL(t *testing.T) {
	c := assert.NewAborting(t)
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	target := "HTTP://" + strings.TrimPrefix(upstream.URL, "http://") + "/mcp"
	rt := NewMCPTargetTransport(p, executorID, target)
	resp, err := (&http.Client{Transport: rt}).Get(target)
	c.NoError(err, "uppercase scheme target")
	if resp != nil {
		resp.Body.Close()
		c.Eq(http.StatusNoContent, resp.StatusCode, "status")
	}
	c.Eq(int32(1), upstreamCalls.Load(), "upstream received the request")
}

// A target with no parseable host falls back to a fixed placeholder, never the
// raw URL whose query may carry a secret.
func TestMCPTargetTransportErrorNamesAFixedPlaceholderNotTheURL(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	rt := NewMCPTargetTransport(p, executorID, "http://?token=synthetic-target-secret")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:1/mcp", nil)
	c.Require().NoError(err, "NewRequest")
	_, err = rt.RoundTrip(req)
	c.Require().Error(err, "an unparseable target was accepted")
	c.StrContains(err.Error(), invalidTargetHost, "error names the placeholder")
	c.NotStrContains(err.Error(), "synthetic-target-secret", "target query leaked")
}

// A JSON-RPC frame larger than the SDK's 16 MiB stdio line cap fails the
// connection, for a declared command and for a definition process alike.
func TestMCPStdioRejectsAFrameBeyondSixteenMiB(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{
		MCPCommands: map[string][]string{"huge": mcpFixtureArgv("-mcpstdio-huge")},
	})
	cases := map[string]mcp.Transport{
		"declared": NewMCPStdioTransport(p, executorID, "huge"),
		"definition": NewMCPProcessTransport(p, executorID, MCPProcess{
			Label: "huge-definition", Argv: mcpFixtureArgv("-mcpstdio-huge"), BudgetKey: "huge-v1",
		}),
	}
	for name, tr := range cases {
		client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		_, err := client.Connect(ctx, tr, nil)
		cancel()
		c.Require().Error(err, "%s: an oversized stdio line must fail", name)
		c.StrContains(err.Error(), "maximum line length", "%s: error names the line limit", name)
	}
}

// HTTP through the executor relay keeps the same 16 MiB per-message bound as a
// direct HTTP server.
func TestMCPTargetTransportBoundsResponseThroughExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	var written atomic.Int64
	handlerDone := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		w.Header().Set("Content-Type", "application/json")
		chunk := make([]byte, 64<<10)
		for i := range chunk {
			chunk[i] = 'a'
		}
		for written.Load() < 64<<20 {
			n, err := w.Write(chunk)
			written.Add(int64(n))
			if err != nil || r.Context().Err() != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.Close)

	client := &http.Client{Transport: NewMCPTargetTransport(p, executorID, upstream.URL+"/mcp")}
	mcpTr, err := tools.NewMCPHTTPTransport(upstream.URL+"/mcp", nil, nil, client)
	c.Require().NoError(err, "NewMCPHTTPTransport")
	srv := tools.MCPServer{
		Name: "via-exec", Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) { return mcpTr, nil },
	}
	mc := tools.NewMCPClient(srv, nil)
	t.Cleanup(mc.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _, err = mc.Tools(ctx)
	c.Require().Error(err, "an endless relayed response must fail")
	c.StrContains(err.Error(), "16777216", "error names the byte limit")
	mc.Close()
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the upstream did not stop after the client bounded it")
	}
	got := written.Load()
	c.Greater(int64(tools.MaxMCPMessageBytes-1<<20), got, "upstream must have written a full message")
	c.LessOrEqual(int64(tools.MaxMCPMessageBytes+12<<20), got, "upstream wrote %d bytes, want bounded near one 16 MiB message", got)
}
