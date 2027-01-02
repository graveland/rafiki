// SPDX-License-Identifier: Apache-2.0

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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/mcpoauth"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// TestGatewayStdioHelper is the upstream stdio MCP server the close test runs
// as a child process of itself.
func TestGatewayStdioHelper(t *testing.T) {
	if os.Getenv("RAFIKI_MCP_GATEWAY_STDIO_HELPER") != "1" {
		return
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "gateway-stdio-helper"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "pid", Description: "process id"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strconv.Itoa(os.Getpid())}}}, nil, nil
	})
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

type gatewayUpstream struct {
	srv         *httptest.Server
	mcpSrv      *mcp.Server
	url         string
	initializes atomic.Int32
	calls       atomic.Int32
}

// addLateTool adds a tool after the upstream has started, so a second
// gateway session can tell a fresh listing from the kept first list.
func (u *gatewayUpstream) addLateTool(name string) {
	mcp.AddTool(u.mcpSrv, &mcp.Tool{Name: name, Description: name}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		u.calls.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: name}}}, nil, nil
	})
}

func newGatewayUpstream(t *testing.T) *gatewayUpstream {
	t.Helper()
	u := &gatewayUpstream{}
	srv := mcp.NewServer(&mcp.Implementation{Name: "gateway-upstream", Version: "1"}, &mcp.ServerOptions{
		InitializedHandler: func(context.Context, *mcp.InitializedRequest) { u.initializes.Add(1) },
	})
	add := func(name, desc string, h func(map[string]any) *mcp.CallToolResult) {
		mcp.AddTool(srv, &mcp.Tool{Name: name, Description: desc}, func(_ context.Context, _ *mcp.CallToolRequest, args any) (*mcp.CallToolResult, any, error) {
			u.calls.Add(1)
			m, _ := args.(map[string]any)
			return h(m), nil, nil
		})
	}
	add("echo", "echo text", func(m map[string]any) *mcp.CallToolResult {
		text := "no-args"
		if s, ok := m["message"].(string); ok {
			text = s
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "echo: " + text}}}
	})
	add("structured_only", "structured content only", func(map[string]any) *mcp.CallToolResult {
		return &mcp.CallToolResult{StructuredContent: map[string]any{"answer": 42}}
	})
	add("structured_with_text", "text and structured content", func(map[string]any) *mcp.CallToolResult {
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: "text wins"}},
			StructuredContent: map[string]any{"answer": 42},
		}
	})
	add("error_tool", "returns isError", func(map[string]any) *mcp.CallToolResult {
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "upstream said no"}}}
	})
	add("a.b", "invalid Claude Code tool name", func(map[string]any) *mcp.CallToolResult {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "dot"}}}
	})
	add(strings.Repeat("L", 123), "final name too long", func(map[string]any) *mcp.CallToolResult {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "long"}}}
	})
	u.mcpSrv = srv
	u.srv = httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	u.url = u.srv.URL + "/mcp"
	t.Cleanup(u.srv.Close)
	return u
}

type gatewayFixture struct {
	t      *testing.T
	face   *mcpFace
	ctrl   *Controller
	mux    *http.ServeMux
	ts     *httptest.Server
	tokens map[string]string
	up     *gatewayUpstream
	config string
}

func newGatewayFixture(t *testing.T) *gatewayFixture {
	t.Helper()
	up := newGatewayUpstream(t)
	config := writeMCPConfig(t, fmt.Sprintf(`{"mcpServers":{
		"a":{"url":%q},
		"b":{"url":%q}
	}}`, up.url, up.url))
	t.Setenv("RAFIKI_MCP_CONFIG", config)

	f := &gatewayFixture{t: t, up: up, config: config, tokens: map[string]string{}}
	f.face, _ = mcpFaceFixture(t)
	f.ctrl = f.face.controller()

	// Children with different stored chains over the same central file.
	f.addChild("c_a", "u_owner", [][]string{{"a"}})
	f.addChild("c_b", "u_owner", [][]string{{"b"}})
	f.addChild("c_all", "u_owner", [][]string{{secrets.LiteralPattern}})
	f.addChild("c_ancestor", "u_owner", [][]string{{secrets.LiteralPattern}, {"a"}})
	f.addFundi("c_fundi", "u_owner", [][]string{{secrets.LiteralPattern}})

	stub := &mcpStubUsers{tokens: map[string]users.Identity{
		"tok-user": {UserID: "u_owner", Username: "owner"},
	}}
	auth := server.NewUserTokenAuth(stub, "boot-secret", time.Second)
	auth.SetChildTokenLookup(f.ctrl.ChildForMCPToken)
	f.mux = http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = f.face.Routes()
	h.MCPServersPath, h.MCPServers = f.face.ServerRoutes()
	h.Mount(f.mux, auth.Middleware)
	f.ts = httptest.NewServer(f.mux)
	t.Cleanup(f.ts.Close)
	t.Cleanup(func() { f.ctrl.closeMCPGatewayOwner("u_owner") })
	return f
}

func (f *gatewayFixture) addChild(id, owner string, chain [][]string) {
	f.insertChild(id, owner, protocol.KindClaude, chain)
}

func (f *gatewayFixture) addFundi(id, owner string, chain [][]string) {
	f.insertChild(id, owner, protocol.KindFundi, chain)
}

func (f *gatewayFixture) insertChild(id, owner, kind string, chain [][]string) {
	f.ctrl.st.Insert(&childstore.Session{
		ChildID: id, OwnerUserID: owner, Kind: kind, Status: protocol.StatusIdle,
		StartedAt: time.Now(), MCPChain: chain,
	})
	f.registerToken(id)
}

func (f *gatewayFixture) registerToken(childID string) {
	tok := f.ctrl.mintMCPToken(childID)
	f.tokens[childID] = tok
}

// gatewayConnect opens an MCP client session to path with token.
func (f *gatewayFixture) connect(path, token string) *mcp.ClientSession {
	f.t.Helper()
	c := assert.NewAborting(f.t)
	tr := &mcp.StreamableClientTransport{
		Endpoint:             f.ts.URL + path,
		HTTPClient:           &http.Client{Transport: gatewayBearerRT{token: token}},
		DisableStandaloneSSE: true,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "gateway-test", Version: "0"}, nil)
	cs, err := client.Connect(context.Background(), tr, nil)
	c.NoError(err, "connect %s", path)
	f.t.Cleanup(func() { _ = cs.Close() })
	return cs
}

type gatewayBearerRT struct {
	token  string
	record *atomic.Value
}

func (r gatewayBearerRT) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+r.token)
	if r.record != nil {
		r.record.Store(clone.Header.Get("Authorization"))
	}
	return http.DefaultTransport.RoundTrip(clone)
}

// rawPost sends one authenticated streamable-HTTP POST and returns status and
// body bytes.
func (f *gatewayFixture) rawPost(path, token, sid, body string) (int, []byte) {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}
	rec := httptest.NewRecorder()
	f.mux.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func gatewayToolNames(t *testing.T, cs *mcp.ClientSession) []string {
	t.Helper()
	res, err := cs.ListTools(context.Background(), nil)
	assert.NewAborting(t).NoError(err, "ListTools")
	out := make([]string, 0, len(res.Tools))
	for _, tl := range res.Tools {
		out = append(out, tl.Name)
	}
	return out
}

func gatewayText(res *mcp.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

// Every refusal on /mcp/s/ answers ONE identical 404 body, before the session
// lookup, so it never reveals which server names exist.
func TestGatewayRefusalsAreOneIdentical404(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)

	cases := []struct {
		name  string
		path  string
		token string
	}{
		{"child A on a server only B has", "/mcp/s/b", f.tokens["c_a"]},
		{"name outside the ancestor's set", "/mcp/s/b", f.tokens["c_ancestor"]},
		{"a name that does not exist", "/mcp/s/does-not-exist", f.tokens["c_a"]},
		{"user token", "/mcp/s/a", "tok-user"},
		{"per-boot token", "/mcp/s/a", "boot-secret"},
		{"a fundi child", "/mcp/s/a", f.tokens["c_fundi"]},
	}
	var want []byte
	for _, tc := range cases {
		code, body := f.rawPost(tc.path, tc.token, "", mcpInitializeBody)
		ck.Eq(http.StatusNotFound, code, "%s: status", tc.name)
		if want == nil {
			want = body
		}
		ck.EqDiff(want, body, "%s: body must be byte-identical", tc.name)
	}
	ck.StrContains(string(want), "mcp server not found", "the one refusal body")
}

// A session opened on /mcp/s/a cannot be used on /mcp/s/b or on /mcp.
func TestGatewaySessionIsBoundToItsServer(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	tok := f.tokens["c_all"]

	// Initialize over raw HTTP to capture the session id the gateway bound.
	code, hdr := func() (int, http.Header) {
		req := httptest.NewRequest(http.MethodPost, "/mcp/s/a", strings.NewReader(mcpInitializeBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		f.mux.ServeHTTP(rec, req)
		return rec.Code, rec.Header()
	}()
	ck.Eq(http.StatusOK, code, "initialize on /mcp/s/a")
	sid := hdr.Get(mcpSessionHeader)
	ck.NotEq("", sid, "session id")

	code, body := f.rawPost("/mcp/s/b", tok, sid, mcpListToolsBody)
	ck.Eq(http.StatusForbidden, code, "session on another server: %s", body)
	code, body = f.rawPost(mcpFacePath, tok, sid, mcpListToolsBody)
	ck.Eq(http.StatusForbidden, code, "session on /mcp: %s", body)
	code, _ = f.rawPost("/mcp/s/a", tok, sid, mcpListToolsBody)
	ck.Eq(http.StatusOK, code, "session on its own server")
}

func TestGatewayListsFilteredToolsAndFirstListSticks(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	cs := f.connect("/mcp/s/a", f.tokens["c_a"])
	init := cs.InitializeResult()
	ck.Require().True(init != nil && init.Capabilities != nil, "initialize result capabilities")
	ck.True(init.Capabilities.Tools != nil, "the gateway must advertise the tools capability, got %+v", init.Capabilities)
	names := gatewayToolNames(t, cs)
	ck.Contains(names, "echo", "listed")
	ck.Contains(names, "structured_only", "listed")
	ck.Contains(names, "error_tool", "listed")
	ck.NotContains(names, "a.b", "tool name with a dot breaks ^[a-zA-Z0-9_-]+$")
	ck.NotContains(names, strings.Repeat("L", 123), "final mcp__a__<tool> name exceeds 128 chars")

	// The first non-empty list is repeated to a reconnecting client even after
	// the upstream starts advertising another tool.
	f.up.addLateTool("late_tool")
	cs2 := f.connect("/mcp/s/a", f.tokens["c_a"])
	second := gatewayToolNames(t, cs2)
	ck.EqDiff(names, second, "second session sees the kept first list")
	ck.NotContains(second, "late_tool", "a reconnecting client must not see a re-listed upstream")
}

// A <server>/<tool> chain lists only the tools it allows, and a call to another
// tool of the server is answered like an unknown tool without reaching the
// upstream.
func TestGatewaySingleToolChainListsAndRefuses(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	f.addChild("c_a_echo", "u_owner", [][]string{{"a/echo"}})
	cs := f.connect("/mcp/s/a", f.tokens["c_a_echo"])
	ck.EqDiff([]string{"echo"}, gatewayToolNames(t, cs), "only the tool the chain allows is listed")

	before := f.up.calls.Load()
	_, refused := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "structured_only"})
	ck.Error(refused, "a call to a refused tool")
	_, unknown := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "no_such_tool"})
	ck.Error(unknown, "a call to an unknown tool")
	ck.Eq(strings.Replace(unknown.Error(), "no_such_tool", "structured_only", 1), refused.Error(),
		"a refused tool answers like an unknown tool")
	ck.Eq(before, f.up.calls.Load(), "the refused call never reached the upstream")

	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"message": "hi"}})
	ck.NoError(err, "the allowed tool call")
	ck.False(res.IsError, "the allowed tool is not an error result")
	ck.Eq("echo: hi", gatewayText(res), "the allowed tool's text")
	ck.Eq(before+1, f.up.calls.Load(), "the allowed call reached the upstream once")
}

// The gateway keeps the whole upstream list before Allow narrows it, so a
// wider Allow reaches a tool the first filter hid without a second listing.
func TestGatewayListCachesTheFullUpstreamList(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	f.addChild("c_a_echo", "u_owner", [][]string{{"a/echo"}})
	cs := f.connect("/mcp/s/a", f.tokens["c_a_echo"])
	ck.EqDiff([]string{"echo"}, gatewayToolNames(t, cs), "narrow view first")

	snap, ok := f.ctrl.st.Get("c_a_echo")
	ck.Require().True(ok, "stored child")
	child, err := f.ctrl.gatewayChildFor(context.Background(), snap)
	ck.NoError(err, "gateway child")
	gs, ok := child.server("a")
	ck.Require().True(ok, "gateway server")
	ck.Require().True(gs.server.Allow != nil, "the resolution carries the chain's filter")

	inits := f.up.initializes.Load()
	gs.server.Allow = nil
	full := gs.listTools(context.Background(), nil)
	names := make([]string, 0, len(full))
	for _, t := range full {
		names = append(names, t.Name)
	}
	ck.Contains(names, "structured_only", "the cached list kept the hidden tool")
	ck.Contains(names, "echo", "the cached list keeps the allowed tool")
	ck.Eq(inits, f.up.initializes.Load(), "the wider filter needs no new upstream listing")
}

// initialize advertises tools and answers without waiting for the upstream:
// the configured server points at a dead listener.
func TestGatewayInitializeAdvertisesToolsWithoutWaitingUpstream(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{"a":{"url":"http://127.0.0.1:1/mcp"}}}`))
	start := time.Now()
	code, body := f.rawPost("/mcp/s/a", f.tokens["c_a"], "", mcpInitializeBody)
	elapsed := time.Since(start)
	ck.Eq(http.StatusOK, code, "initialize status")
	ck.True(elapsed < 2*time.Second, "initialize waited for the upstream: %s", elapsed)
	ck.StrContains(string(body), `"tools":{`, "raw initialize advertises tools: %.400s", body)
}

func TestGatewayToolCallAndResults(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	cs := f.connect("/mcp/s/a", f.tokens["c_a"])

	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo", Arguments: map[string]any{"message": "hello"},
	})
	ck.NoError(err, "echo call")
	ck.False(res.IsError, "echo isError")
	ck.Eq("echo: hello", gatewayText(res), "echo text")

	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "structured_only"})
	ck.NoError(err, "structured_only call")
	ck.StrContains(gatewayText(res), `"answer":42`, "structured content rendered as text")

	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "structured_with_text"})
	ck.NoError(err, "structured_with_text call")
	ck.Eq("text wins", gatewayText(res), "structured content dropped when text is present")

	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "error_tool"})
	ck.NoError(err, "upstream isError must not be a transport error")
	ck.True(res.IsError, "upstream isError preserved")
	ck.Eq("upstream said no", gatewayText(res), "upstream error text")
}

// A call on an existing session after the gateway closed is an isError result
// and starts no new upstream client.
func TestGatewayClosedCallIsErrorAndStartsNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	cs := f.connect("/mcp/s/a", f.tokens["c_a"])
	gatewayToolNames(t, cs)
	beforeInit := f.up.initializes.Load()
	beforeCalls := f.up.calls.Load()

	f.ctrl.closeMCPGateway("c_a")
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "echo"})
	ck.NoError(err, "a closed server is an isError result, never a transport error")
	ck.True(res.IsError, "closed server must set isError")
	ck.StrContains(gatewayText(res), "closed", "closed refusal text")
	ck.Eq(beforeInit, f.up.initializes.Load(), "a closed session must not start a new upstream client")
	ck.Eq(beforeCalls, f.up.calls.Load(), "a closed session must not call the upstream")
}

// An upstream connection failure is an isError result with scrubbed text.
func TestGatewayUpstreamFailureIsAnIsErrorResult(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	gs := &mcpGatewayServer{
		name:  "dead",
		owner: "u",
		server: tools.MCPServer{
			Name: "dead",
			Dial: func(context.Context) (mcp.Transport, error) {
				return nil, errors.New("dial refused")
			},
		},
	}
	res, err := gs.call(context.Background(), ctrl, "c_x", "echo", nil)
	ck.NoError(err, "an upstream failure is an isError result, never a transport error")
	ck.True(res.IsError, "upstream failure must set isError")
	ck.StrContains(gatewayText(res), "dial refused", "upstream failure carries text")
}

func TestGatewayResultRewriteRules(t *testing.T) {
	ck := assert.NewAborting(t)
	scrub := func(s string) string { return strings.ReplaceAll(s, "SECRET", "[secret]") }

	long := strings.Repeat("x", gatewayTextLimit+10)
	out := gatewayCallResult(&mcp.CallToolResult{Content: []mcp.Content{
		&mcp.TextContent{Text: "SECRET " + long},
	}}, scrub)
	ck.Len(out.Content, 1, "one block")
	txt := out.Content[0].(*mcp.TextContent).Text
	ck.True(strings.HasPrefix(txt, "[secret] "), "text scrubbed: %.20q", txt)
	ck.True(strings.HasSuffix(txt, gatewayTruncatedMarker), "truncation marker appended")
	ck.Eq(gatewayTextLimit+len(gatewayTruncatedMarker), len([]rune(txt)), "capped at 100000 characters")

	// The cap is per RESULT: multiple text blocks share one 100000-char budget
	// and carry one truncation marker.
	out = gatewayCallResult(&mcp.CallToolResult{Content: []mcp.Content{
		&mcp.TextContent{Text: strings.Repeat("a", 60_000)},
		&mcp.TextContent{Text: strings.Repeat("b", 60_000)},
		&mcp.TextContent{Text: "ZZZZ-after-cap"},
	}}, nil)
	total := gatewayText(out)
	ck.Eq(1, strings.Count(total, gatewayTruncatedMarker), "one truncation marker per result")
	ck.Eq(gatewayTextLimit+len(gatewayTruncatedMarker), len([]rune(total)), "total text capped at 100000 characters")
	ck.True(strings.HasPrefix(total, strings.Repeat("a", 60_000)), "first block kept")
	ck.StrContains(total, strings.Repeat("b", 40_000), "second block fills the remaining budget")
	ck.NotStrContains(total, "ZZZZ-after-cap", "text past the per-result cap is dropped")

	// Images pass through up to 5 MiB total; the next image is omitted.
	img := make([]byte, 3<<20)
	out = gatewayCallResult(&mcp.CallToolResult{Content: []mcp.Content{
		&mcp.ImageContent{Data: img, MIMEType: "image/png"},
		&mcp.ImageContent{Data: img, MIMEType: "image/png"},
		&mcp.ImageContent{Data: img, MIMEType: "image/png"},
	}}, scrub)
	imgs := 0
	for _, c := range out.Content {
		if _, ok := c.(*mcp.ImageContent); ok {
			imgs++
		}
	}
	ck.Eq(1, imgs, "only images within the 5 MiB total pass through")

	// Any other content type becomes scrubbed JSON text.
	out = gatewayCallResult(&mcp.CallToolResult{Content: []mcp.Content{
		&mcp.ResourceLink{URI: "https://x/SECRET", Name: "SECRET-resource"},
	}}, scrub)
	ck.Len(out.Content, 1, "one block")
	txt = out.Content[0].(*mcp.TextContent).Text
	ck.StrContains(txt, "https://x/", "the original content is rendered as JSON text")
	ck.NotStrContains(txt, "SECRET", "the JSON text is scrubbed")
}

// A secret containing JSON-special characters is scrubbed in its decoded form
// before the JSON text is encoded, so escaping cannot smuggle it past.
func TestGatewayJSONContentScrubsBeforeEncoding(t *testing.T) {
	ck := assert.NewAborting(t)
	const secret = `s3cr&t"value`
	scrub := func(s string) string { return strings.ReplaceAll(s, secret, "[secret]") }

	out := gatewayCallResult(&mcp.CallToolResult{StructuredContent: map[string]any{"echo": secret}}, scrub)
	ck.Len(out.Content, 1, "structured content rendered as one text block")
	txt := out.Content[0].(*mcp.TextContent).Text
	ck.StrContains(txt, "[secret]", "structured secret scrubbed")
	ck.NotStrContains(txt, "s3cr", "secret fragment survived")
	ck.NotStrContains(txt, `\u0026`, "JSON-escaped ampersand survived")

	out = gatewayCallResult(&mcp.CallToolResult{Content: []mcp.Content{
		&mcp.ResourceLink{URI: "https://x/" + secret, Name: secret},
	}}, scrub)
	txt = out.Content[0].(*mcp.TextContent).Text
	ck.StrContains(txt, "[secret]", "non-text content secret scrubbed before encoding")
	ck.NotStrContains(txt, "s3cr", "secret fragment survived in non-text content")
	ck.NotStrContains(txt, `\u0026`, "JSON-escaped ampersand survived in non-text content")

	// Object keys are scrubbed too.
	scrubKey := func(s string) string { return strings.ReplaceAll(s, "SECRETKEY", "[key]") }
	out = gatewayCallResult(&mcp.CallToolResult{StructuredContent: map[string]any{"SECRETKEY": 1}}, scrubKey)
	txt = out.Content[0].(*mcp.TextContent).Text
	ck.StrContains(txt, "[key]", "object key scrubbed")
	ck.NotStrContains(txt, "SECRETKEY", "raw secret key survived")

	// A secret carried as a JSON number is serialized and scrubbed; the
	// scrubbed text replaces the number.
	const numericSecret = "998877665544"
	scrubNum := func(s string) string { return strings.ReplaceAll(s, numericSecret, "[secret]") }
	out = gatewayCallResult(&mcp.CallToolResult{StructuredContent: map[string]any{"n": 998877665544}}, scrubNum)
	txt = out.Content[0].(*mcp.TextContent).Text
	ck.StrContains(txt, `"n":"[secret]"`, "numeric secret scrubbed")
	ck.NotStrContains(txt, numericSecret, "numeric secret survived")

	// Numeric values beyond 2^53 arrive from the MCP SDK already decoded into
	// float64, so exact digits of such a number never reach the scrubber and a
	// match there is not possible; in-range numeric secrets are covered above.
	// gatewayScrubJSONValue still handles json.Number inputs exactly.
}

// A halted child's call never reaches the upstream.
func TestGatewayHaltedChildNeverReachesUpstream(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	cs := f.connect("/mcp/s/a", f.tokens["c_a"])
	gatewayToolNames(t, cs)
	before := f.up.calls.Load()
	f.ctrl.breaches.mark("c_a")
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "echo"})
	ck.NoError(err, "call")
	ck.True(res.IsError, "halted call is an isError result")
	ck.StrContains(gatewayText(res), "budget exhausted on c_a", "refusal names the breached root")
	ck.Eq(before, f.up.calls.Load(), "a halted child's call reached the upstream")
}

// 20 parallel calls from 20 sessions share one upstream session.
func TestGatewayTwentyParallelCallsShareOneUpstreamSession(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	tok := f.tokens["c_a"]

	const n = 20
	sessions := make([]*mcp.ClientSession, 0, n)
	for i := 0; i < n; i++ {
		sessions = append(sessions, f.connect("/mcp/s/a", tok))
	}
	// Warm the tool list once so the parallel calls do not race the first
	// listing; the sharing claim is about the upstream session.
	gatewayToolNames(t, sessions[0])

	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(cs *mcp.ClientSession) {
			defer wg.Done()
			res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
				Name: "echo", Arguments: map[string]any{"message": "parallel"},
			})
			if err == nil && (res.IsError || gatewayText(res) != "echo: parallel") {
				err = fmt.Errorf("unexpected result: %+v", res)
			}
			if err != nil {
				errs <- err
			}
		}(sessions[i])
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("parallel call failed: %v", err)
	}
	ck.Eq(int32(n), f.up.calls.Load(), "every call reached the upstream")
	ck.Eq(int32(1), f.up.initializes.Load(), "20 parallel calls share one upstream session")
}

// Closing the child ends the upstream stdio process.
func TestGatewayClosingChildEndsUpstreamProcess(t *testing.T) {
	ck := assert.NewAborting(t)
	exe, err := os.Executable()
	ck.NoError(err, "os.Executable")
	config := writeMCPConfig(t, fmt.Sprintf(`{"mcpServers":{"stdio":{
		"command":%q,
		"args":["-test.run=^TestGatewayStdioHelper$"],
		"env":{"RAFIKI_MCP_GATEWAY_STDIO_HELPER":"1"}
	}}}`, exe))
	t.Setenv("RAFIKI_MCP_CONFIG", config)

	face, _ := mcpFaceFixture(t)
	ctrl := face.controller()
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_stdio", OwnerUserID: "u_owner", Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := ctrl.mintMCPToken("c_stdio")

	auth := server.NewUserTokenAuth(&mcpStubUsers{}, "boot-secret", time.Second)
	auth.SetChildTokenLookup(ctrl.ChildForMCPToken)
	mux := http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = face.Routes()
	h.MCPServersPath, h.MCPServers = face.ServerRoutes()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	tr := &mcp.StreamableClientTransport{
		Endpoint:             ts.URL + "/mcp/s/stdio",
		HTTPClient:           &http.Client{Transport: gatewayBearerRT{token: tok}},
		DisableStandaloneSSE: true,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "gateway-stdio-test"}, nil)
	cs, err := client.Connect(context.Background(), tr, nil)
	ck.NoError(err, "connect to stdio server")
	t.Cleanup(func() { _ = cs.Close() })
	gatewayToolNames(t, cs)
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "pid"})
	ck.NoError(err, "pid call")
	pid, err := strconv.Atoi(strings.TrimSpace(gatewayText(res)))
	ck.NoError(err, "pid %q", gatewayText(res))
	ck.True(pid > 0, "pid")

	ctrl.forgetMCPToken("c_stdio")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("upstream process %d still alive after the child closed", pid)
}

// gatewayToolNameAllowed and gatewayAcceptableSchema pin the two skip rules.
func TestGatewayToolFilters(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.True(gatewayToolNameAllowed("a", "create_issue"), "valid name")
	ck.False(gatewayToolNameAllowed("a", "a.b"), "dot is outside ^[a-zA-Z0-9_-]+$")
	ck.False(gatewayToolNameAllowed("a", strings.Repeat("x", 122)), "mcp__a__ + 122 > 128")
	ck.False(gatewayToolNameAllowed("a", ""), "empty tool name")
	_, ok := gatewayAcceptableSchema(json.RawMessage(`{"type":"object"}`))
	ck.True(ok, "object schema accepted")
	_, ok = gatewayAcceptableSchema(json.RawMessage(`{"type":"string"}`))
	ck.False(ok, "non-object schema skipped")
	_, ok = gatewayAcceptableSchema(json.RawMessage(`{"Type":"object"}`))
	ck.False(ok, "capitalized Type key must not match")
	_, ok = gatewayAcceptableSchema(json.RawMessage(`not json`))
	ck.False(ok, "undecodable schema skipped")
	// A panic from the SDK's AddTool is contained so one bad tool cannot kill
	// the process.
	srv := mcp.NewServer(&mcp.Implementation{Name: "panic-test", Version: "0"}, nil)
	ck.False(gatewayAddTool(srv, &mcp.Tool{Name: "bad", InputSchema: json.RawMessage(`{"type":"string"}`)}, nil), "a panicking AddTool is contained")
	ck.True(gatewayAddTool(srv, &mcp.Tool{Name: "good", InputSchema: json.RawMessage(`{"type":"object"}`)}, nil), "a valid AddTool succeeds")
}

// gatewayOAuthStore is a fake MCP OAuth store with one stored binding and a
// usable access token, so a claude child's gateway dial spends the grant.
type gatewayOAuthStore struct {
	*fakeMcpStore
	binding  mcpoauth.Binding
	grant    mcpoauth.Grant
	acquired atomic.Int32
}

func (s *gatewayOAuthStore) LookupBinding(context.Context, string, string) (mcpoauth.Binding, error) {
	return s.binding, nil
}

func (s *gatewayOAuthStore) Acquire(context.Context, string, string, int64, mcpoauth.RefreshFunc) (mcpoauth.Grant, error) {
	s.acquired.Add(1)
	return s.grant, nil
}

// An OAuth grant is spent for a claude child: the definition has no
// Authorization header, and the upstream receives the stored grant's bearer.
func TestGatewayClaudeChildSpendsOAuthGrant(t *testing.T) {
	ck := assert.NewAborting(t)
	var gotAuth atomic.Value
	upSrv := mcp.NewServer(&mcp.Implementation{Name: "oauth-up"}, nil)
	mcp.AddTool(upSrv, &mcp.Tool{Name: "ping", Description: "ping"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
	})
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upSrv }, nil)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		mcpHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(up.Close)

	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	url := up.URL + "/mcp"
	resource, err := mcpoauth.Canonicalize(url)
	ck.NoError(err, "canonicalize")
	store := &gatewayOAuthStore{
		fakeMcpStore: &fakeMcpStore{},
		binding: mcpoauth.Binding{
			OwnerUserID: "u", Resource: resource, Issuer: "https://auth.example.invalid", GrantGeneration: 1,
		},
		grant: mcpoauth.Grant{
			Resource: resource, Issuer: "https://auth.example.invalid", Generation: 1,
			Token: mcpoauth.Token{AccessToken: "grant-token", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		},
	}
	engine, err := mcpoauth.NewEngine(context.Background(), mcpoauth.EngineOptions{Store: store, Policy: policy, Logger: discardLogger()})
	ck.NoError(err, "engine")
	t.Cleanup(func() { _ = engine.Close() })

	f := newMCPFixture(t)
	f.c.mcpOAuth = &mcpOAuth{engine: engine, store: store, policy: policy, log: discardLogger()}
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{}}`))
	f.putDefinition(t, mcpdefs.Definition{Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: url})
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_oauth", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := f.c.mintMCPToken("c_oauth")

	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	auth := server.NewUserTokenAuth(&mcpStubUsers{}, "boot-secret", time.Second)
	auth.SetChildTokenLookup(f.c.ChildForMCPToken)
	mux := http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = face.Routes()
	h.MCPServersPath, h.MCPServers = face.ServerRoutes()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { f.c.closeMCPGatewayOwner(f.owner) })

	tr := &mcp.StreamableClientTransport{
		Endpoint:             ts.URL + "/mcp/s/linear_acme",
		HTTPClient:           &http.Client{Transport: gatewayBearerRT{token: tok}},
		DisableStandaloneSSE: true,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "gateway-oauth-test"}, nil)
	cs, err := client.Connect(context.Background(), tr, nil)
	ck.NoError(err, "connect")
	t.Cleanup(func() { _ = cs.Close() })
	names := gatewayToolNames(t, cs)
	ck.Contains(names, "ping", "definition tool listed")
	ck.True(store.acquired.Load() > 0, "the OAuth grant was acquired")
	if v, ok := gotAuth.Load().(string); ok {
		ck.Eq("Bearer grant-token", v, "upstream Authorization from the stored grant")
	}
}

// gatewayStdioConfig points the central config at the helper MCP server.
func gatewayStdioConfig(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	assert.NewAborting(t).NoError(err, "os.Executable")
	return writeMCPConfig(t, fmt.Sprintf(`{"mcpServers":{"stdio":{
		"command":%q,
		"args":["-test.run=^TestGatewayStdioHelper$"],
		"env":{"RAFIKI_MCP_GATEWAY_STDIO_HELPER":"1"}
	}}}`, exe))
}

// mountGatewayFace mounts the face with the standard token middleware.
func mountGatewayFace(t *testing.T, face *mcpFace, ctrl *Controller) *httptest.Server {
	t.Helper()
	auth := server.NewUserTokenAuth(&mcpStubUsers{}, "boot-secret", time.Second)
	auth.SetChildTokenLookup(ctrl.ChildForMCPToken)
	mux := http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = face.Routes()
	h.MCPServersPath, h.MCPServers = face.ServerRoutes()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts
}

func connectGatewayPath(t *testing.T, ts *httptest.Server, path, token string) *mcp.ClientSession {
	t.Helper()
	tr := &mcp.StreamableClientTransport{
		Endpoint:             ts.URL + path,
		HTTPClient:           &http.Client{Transport: gatewayBearerRT{token: token}},
		DisableStandaloneSSE: true,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "gateway-stdio-test"}, nil)
	cs, err := client.Connect(context.Background(), tr, nil)
	assert.NewAborting(t).NoError(err, "connect %s", path)
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func gatewayCallPID(t *testing.T, cs *mcp.ClientSession) int {
	t.Helper()
	ck := assert.NewAborting(t)
	gatewayToolNames(t, cs)
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "pid"})
	ck.NoError(err, "pid call")
	ck.False(res.IsError, "pid isError: %s", gatewayText(res))
	pid, err := strconv.Atoi(strings.TrimSpace(gatewayText(res)))
	ck.NoError(err, "pid %q", gatewayText(res))
	ck.True(pid > 0, "pid")
	return pid
}

func waitGatewayProcessDead(t *testing.T, pid int, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s: upstream process %d still alive", what, pid)
}

// A relaunch closes the child's gateway state: the upstream process ends and a
// call on an existing session is an isError result that starts nothing.
func TestGatewayRelaunchCloseEndsUpstreamAndRefusesExistingCall(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_MCP_CONFIG", gatewayStdioConfig(t))
	face, _ := mcpFaceFixture(t)
	ctrl := face.controller()
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_relaunch", OwnerUserID: "u_owner", Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := ctrl.mintMCPToken("c_relaunch")
	ts := mountGatewayFace(t, face, ctrl)
	cs := connectGatewayPath(t, ts, "/mcp/s/stdio", tok)
	pid := gatewayCallPID(t, cs)

	ctrl.closeMCPGateway("c_relaunch")
	waitGatewayProcessDead(t, pid, "relaunch close")

	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "pid"})
	ck.NoError(err, "a call after close is an isError result, never a transport error")
	ck.True(res.IsError, "a closed session must return isError")
	ck.StrContains(gatewayText(res), "closed", "closed refusal text")
}

// UserRm closes the gateway; the upstream process ends and the removed
// owner's child is no longer served.
func TestGatewayUserRmEndsUpstreamAndRefusesChild(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_MCP_CONFIG", gatewayStdioConfig(t))
	f := newMCPFixture(t)
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_userrm", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := f.c.mintMCPToken("c_userrm")
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	ts := mountGatewayFace(t, face, f.c)
	cs := connectGatewayPath(t, ts, "/mcp/s/stdio", tok)
	pid := gatewayCallPID(t, cs)

	ck.NoError(f.c.UserRm(context.Background(), f.ownerName), "UserRm")
	waitGatewayProcessDead(t, pid, "UserRm")
	ck.False(gatewayAllowed(context.Background(), f.c,
		&server.Identity{UserID: f.owner, ChildID: "c_userrm", Via: server.ProvenanceChildToken}, "stdio"),
		"a removed owner's child must not be served at /mcp/s/")
}

// The gateway answers from the gateway server list the running claude process
// was LAUNCHED with, never the stored edit: the old process keeps reaching its
// servers until the relaunch, and the relaunched one is refused a removed
// server with the ordinary 404 and resolves an added one.
func TestGatewayAnswersFromTheLaunchedGatewayList(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	// A third central entry, so one edit removes a server and adds another.
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q},"b":{"url":%q},"c":{"url":%q}}}`,
		f.up.url, f.up.url, f.up.url)))
	f.ctrl.st.Insert(&childstore.Session{
		ChildID: "c_edit", OwnerUserID: "u_owner", Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		// The operator's edit has been stored: b removed, c added.
		MCPServerSet: []string{"a", "c"},
	})
	f.registerToken("c_edit")
	// The running process was launched before that edit.
	f.ctrl.noteLaunchedClaudeSelection("c_edit", claudeLaunchSelection{gateway: []string{"a", "b"}})

	f.connect("/mcp/s/b", f.tokens["c_edit"])
	code, body := f.rawPost("/mcp/s/c", f.tokens["c_edit"], "", mcpInitializeBody)
	ck.Eq(http.StatusNotFound, code, "an added server is not served before the relaunch: %s", body)

	// The relaunch closes the gateway and records the list it launched with.
	f.ctrl.closeMCPGateway("c_edit")
	f.ctrl.noteLaunchedClaudeSelection("c_edit", claudeLaunchSelection{gateway: []string{"a", "c"}})
	code, body = f.rawPost("/mcp/s/b", f.tokens["c_edit"], "", mcpInitializeBody)
	ck.Eq(http.StatusNotFound, code, "a server the relaunched process was not launched with")
	ck.StrContains(string(body), mcpServerNotFoundText, "the ordinary 404 body")
	f.connect("/mcp/s/c", f.tokens["c_edit"])
	f.connect("/mcp/s/a", f.tokens["c_edit"])

	// A process launched from a never-edited row recorded no gateway list, so
	// the row's chain applies and not the edit stored since the launch: the
	// server that edit removed stays reachable until the relaunch.
	f.ctrl.st.Insert(&childstore.Session{
		ChildID: "c_chain", OwnerUserID: "u_owner", Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain:     [][]string{{secrets.LiteralPattern}},
		MCPServerSet: []string{"a", "c"},
	})
	f.registerToken("c_chain")
	f.ctrl.noteLaunchedClaudeSelection("c_chain", claudeLaunchSelection{})
	code, body = f.rawPost("/mcp/s/b", f.tokens["c_chain"], "", mcpInitializeBody)
	ck.Eq(http.StatusOK, code, "a never-edited launch keeps the chain it launched with: %s", body)
}

// A degraded resolution keeps the live state and retries on the next request;
// a successful retry clears the degraded mark without replacing an unchanged
// server object.
func TestGatewayDegradedResolutionIsRetriedWithoutReplacingLiveState(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{"a":{"url":"http://127.0.0.1:1/mcp"}}}`))
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_degraded", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	snap, ok := f.c.st.Get("c_degraded")
	ck.Require().True(ok, "child row")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ch1, err := f.c.gatewayChildFor(ctx, snap)
	ck.NoError(err, "first degraded resolution")
	a1, ok := ch1.server("a")
	ck.Require().True(ok, "central server present in degraded state")

	ch2, err := f.c.gatewayChildFor(context.Background(), snap)
	ck.NoError(err, "successful retry")
	ck.True(ch1 == ch2, "the live child state is kept across the retry")
	a2, ok := ch2.server("a")
	ck.Require().True(ok, "central server still present")
	ck.True(a1 == a2, "an unchanged server keeps its object across recovery")
	f.c.mcpGateway.mu.Lock()
	degraded := ch2.degraded
	f.c.mcpGateway.mu.Unlock()
	ck.False(degraded, "a successful retry clears the degraded mark")
}

// tools/list waits at most 5 s for the upstream, then uses the saved list.
func TestGatewayToolsListWaitsFiveSecondsThenUsesSavedList(t *testing.T) {
	ck := assert.NewAborting(t)
	saved := []tools.MCPTool{{Name: "saved", InputSchema: json.RawMessage(`{"type":"object"}`)}}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	srv := tools.MCPServer{
		Name: "slow",
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil, errors.New("dial ended")
		},
		Load: func(context.Context) ([]tools.MCPTool, bool) { return saved, true },
	}
	gs := &mcpGatewayServer{name: "slow", server: srv, owner: "u"}
	start := time.Now()
	got := gs.listTools(context.Background(), nil)
	elapsed := time.Since(start)
	ck.EqDiff(saved, got, "saved list returned after the wait")
	ck.True(elapsed >= 4*time.Second, "waited for the upstream: %s", elapsed)
	ck.True(elapsed < 7*time.Second, "bounded at 5s: %s", elapsed)
	gs.close()
}

// An exited child gets no new gateway state, and a close while live forces the
// next resolution to build fresh state.
func TestGatewayRefusesExitedChildAndRebuildsAfterClose(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	snap, ok := f.ctrl.st.Get("c_a")
	ck.Require().True(ok, "child row")
	ch1, err := f.ctrl.gatewayChildFor(context.Background(), snap)
	ck.NoError(err, "live resolution")
	f.ctrl.closeMCPGateway("c_a")
	ch2, err := f.ctrl.gatewayChildFor(context.Background(), snap)
	ck.NoError(err, "resolution after a live close")
	ck.False(ch1 == ch2, "a close discards the child's gateway state")

	ck.NoError(f.ctrl.st.Update("c_a", func(s *childstore.Session) { s.Status = protocol.StatusExited }), "mark exited")
	snap, _ = f.ctrl.st.Get("c_a")
	_, err = f.ctrl.gatewayChildFor(context.Background(), snap)
	ck.Error(err, "an exited child must not be given gateway state")
	ck.True(errors.Is(err, errGatewayClosed), "exited refusal: %v", err)
}

// A degraded resolution retries without closing the live state sessions are
// bound to: a central server keeps its tools and calls work during and after
// the definitions outage.
func TestGatewaySurvivesDefinitionsOutageOnSameSession(t *testing.T) {
	ck := assert.NewAborting(t)
	up := newGatewayUpstream(t)
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q}}}`, up.url)))

	badPool, err := pgxpool.New(context.Background(),
		"postgres://postgres@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1")
	ck.NoError(err, "bad pool")
	t.Cleanup(badPool.Close)

	f := newMCPFixture(t)
	t.Cleanup(func() { f.c.closeMCPGatewayOwner(f.owner) })
	liveDefs := f.c.mcpDefs
	f.c.mcpDefs = &mcpDefinitions{store: mcpdefsdb.New(badPool), c: f.c}
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_outage", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := f.c.mintMCPToken("c_outage")
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	ts := mountGatewayFace(t, face, f.c)
	cs := connectGatewayPath(t, ts, "/mcp/s/a", tok)

	names := gatewayToolNames(t, cs)
	ck.Contains(names, "echo", "tools listed during the definitions outage")
	ck.Contains(gatewayToolNames(t, cs), "echo", "a second list on the same session still works during the outage")
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo", Arguments: map[string]any{"message": "outage"},
	})
	ck.NoError(err, "call during outage")
	ck.False(res.IsError, "call during outage isError: %s", gatewayText(res))
	ck.Eq("echo: outage", gatewayText(res), "call during outage text")

	// Recover the definitions store. The same session keeps its tools and its
	// upstream client.
	f.c.mcpDefs = liveDefs
	ck.Contains(gatewayToolNames(t, cs), "echo", "tools listed after recovery on the same session")
	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo", Arguments: map[string]any{"message": "recovered"},
	})
	ck.NoError(err, "call after recovery")
	ck.False(res.IsError, "call after recovery isError: %s", gatewayText(res))
	ck.Eq("echo: recovered", gatewayText(res), "call after recovery text")
	ck.Eq(int32(1), up.initializes.Load(), "the live upstream client was kept across recovery")
}

// A session opened during a definitions outage on the central fallback keeps
// working after recovery replaces that name with the owner's definition: the
// session's tools route to the object now serving the name.
func TestGatewayReplacedServerRecoversOnExistingSession(t *testing.T) {
	ck := assert.NewAborting(t)
	oldUp := newGatewayUpstream(t)
	newUp := newGatewayUpstream(t)
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q}}}`, oldUp.url)))

	badPool, err := pgxpool.New(context.Background(),
		"postgres://postgres@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1")
	ck.NoError(err, "bad pool")
	t.Cleanup(badPool.Close)

	f := newMCPFixture(t)
	t.Cleanup(func() { f.c.closeMCPGatewayOwner(f.owner) })
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy, log: discardLogger()}
	liveDefs := f.c.mcpDefs
	f.c.mcpDefs = &mcpDefinitions{store: mcpdefsdb.New(badPool), c: f.c}
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_swap", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	_, err = liveDefs.store.Put(context.Background(), f.owner, mcpdefs.Definition{
		Name: "a", Method: mcpdefs.MethodHTTP, URL: newUp.url,
	})
	ck.NoError(err, "put definition")
	tok := f.c.mintMCPToken("c_swap")
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	ts := mountGatewayFace(t, face, f.c)
	cs := connectGatewayPath(t, ts, "/mcp/s/a", tok)

	ck.Contains(gatewayToolNames(t, cs), "echo", "tools listed during the definitions outage")
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo", Arguments: map[string]any{"message": "before"},
	})
	ck.NoError(err, "call during outage")
	ck.False(res.IsError, "call during outage isError: %s", gatewayText(res))
	ck.Eq("echo: before", gatewayText(res), "call during outage text")
	ck.True(oldUp.calls.Load() > 0, "the central fallback served the outage call")

	// Recover the definitions store: the owner's definition replaces the
	// central server, and the same session routes onward to the replacement.
	f.c.mcpDefs = liveDefs
	oldCalls := oldUp.calls.Load()
	newCalls := newUp.calls.Load()
	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo", Arguments: map[string]any{"message": "after"},
	})
	ck.NoError(err, "call after replacement")
	ck.False(res.IsError, "call after replacement isError: %s", gatewayText(res))
	ck.Eq("echo: after", gatewayText(res), "call after replacement text")
	ck.Eq(oldCalls, oldUp.calls.Load(), "the replaced upstream must not be called")
	ck.Eq(newCalls+1, newUp.calls.Load(), "the replacement upstream served the call")
	ck.Contains(gatewayToolNames(t, cs), "echo", "tools listed after replacement on the same session")
}

// A replaced server's CHANGED tool list does not reach a session that already
// listed the old one: the successor keeps the first list until the child is
// relaunched, while calls route to the new upstream.
func TestGatewayReplacementKeepsTheFirstListUntilRelaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	oldUp := newGatewayUpstream(t)
	newUp := newGatewayUpstream(t)
	newUp.addLateTool("only_on_new")
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q}}}`, oldUp.url)))

	badPool, err := pgxpool.New(context.Background(),
		"postgres://postgres@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1")
	ck.NoError(err, "bad pool")
	t.Cleanup(badPool.Close)

	f := newMCPFixture(t)
	t.Cleanup(func() { f.c.closeMCPGatewayOwner(f.owner) })
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy, log: discardLogger()}
	liveDefs := f.c.mcpDefs
	f.c.mcpDefs = &mcpDefinitions{store: mcpdefsdb.New(badPool), c: f.c}
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_changed", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	_, err = liveDefs.store.Put(context.Background(), f.owner, mcpdefs.Definition{
		Name: "a", Method: mcpdefs.MethodHTTP, URL: newUp.url,
	})
	ck.NoError(err, "put definition")
	tok := f.c.mintMCPToken("c_changed")
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	ts := mountGatewayFace(t, face, f.c)
	cs := connectGatewayPath(t, ts, "/mcp/s/a", tok)

	original := gatewayToolNames(t, cs)
	ck.Contains(original, "echo", "tools listed before the replacement")
	ck.NotContains(original, "only_on_new", "the old server has no only_on_new")

	f.c.mcpDefs = liveDefs
	ck.EqDiff(original, gatewayToolNames(t, cs), "a changed tool list must not reach an existing session")
	ck.NotContains(gatewayToolNames(t, cs), "only_on_new", "the replacement's new tool waits for relaunch")
	newCalls := newUp.calls.Load()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo", Arguments: map[string]any{"message": "after"},
	})
	ck.NoError(err, "call after replacement")
	ck.False(res.IsError, "call after replacement isError: %s", gatewayText(res))
	ck.Eq("echo: after", gatewayText(res), "call after replacement text")
	ck.Eq(newCalls+1, newUp.calls.Load(), "the replacement upstream served the call")

	// A relaunch resolves the new server afresh and picks up its list.
	f.c.closeMCPGateway("c_changed")
	cs2 := connectGatewayPath(t, ts, "/mcp/s/a", tok)
	ck.Contains(gatewayToolNames(t, cs2), "only_on_new", "a relaunched child sees the new server's tool list")
}

// A server removed by a successful resolution is refused with the same 404 on
// an existing session, so the client starts a new session.
func TestGatewayRemovedServerAnswersTheSame404OnExistingSession(t *testing.T) {
	ck := assert.NewAborting(t)
	up := newGatewayUpstream(t)
	cfgPath := writeMCPConfig(t, fmt.Sprintf(`{"mcpServers":{"a":{"url":%q}}}`, up.url))
	t.Setenv("RAFIKI_MCP_CONFIG", cfgPath)

	badPool, err := pgxpool.New(context.Background(),
		"postgres://postgres@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1")
	ck.NoError(err, "bad pool")
	t.Cleanup(badPool.Close)

	f := newMCPFixture(t)
	t.Cleanup(func() { f.c.closeMCPGatewayOwner(f.owner) })
	liveDefs := f.c.mcpDefs
	f.c.mcpDefs = &mcpDefinitions{store: mcpdefsdb.New(badPool), c: f.c}
	f.c.st.Insert(&childstore.Session{
		ChildID: "c_gone", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := f.c.mintMCPToken("c_gone")
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	ts := mountGatewayFace(t, face, f.c)
	cs := connectGatewayPath(t, ts, "/mcp/s/a", tok)
	ck.Contains(gatewayToolNames(t, cs), "echo", "tools listed during the definitions outage")
	sid := cs.ID()
	ck.Require().NotEq("", sid, "session id")

	// Recover with the server name gone from the central config.
	f.c.mcpDefs = liveDefs
	ck.NoError(os.WriteFile(cfgPath, []byte(`{"mcpServers":{}}`), 0o600), "rewrite config")
	code, body := postGatewaySession(t, ts.URL+"/mcp/s/a", tok, sid, mcpListToolsBody)
	ck.Eq(http.StatusNotFound, code, "a removed server is refused on the existing session")
	ck.StrContains(string(body), mcpServerNotFoundText, "the same refusal body")
}

// postGatewaySession sends one authenticated streamable-HTTP POST with a
// session id and returns the status and body.
func postGatewaySession(t *testing.T, url, token, sid, body string) (int, []byte) {
	t.Helper()
	ck := assert.NewAborting(t)
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	ck.NoError(err, "new request")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(mcpSessionHeader, sid)
	resp, err := http.DefaultClient.Do(req)
	ck.NoError(err, "post")
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	ck.NoError(err, "read body")
	return resp.StatusCode, data
}

// A degraded retry keeps the existing servers, and a successful resolution
// closes only removed or digest-changed servers.
func TestGatewayChildMergeKeepsUnchangedClosesChangedOrRemoved(t *testing.T) {
	ck := assert.NewAborting(t)
	ch := newGatewayChild(childstore.Snapshot{ChildID: "c_m", OwnerUserID: "u"}, []tools.MCPServer{
		{Name: "a", Digest: "d1"},
		{Name: "b", Digest: "d2"},
	}, false)
	a1, _ := ch.server("a")
	b1, _ := ch.server("b")

	closing := ch.merge([]tools.MCPServer{{Name: "a", Digest: "d1"}})
	ck.Eq(1, len(closing), "only the removed server closes")
	ck.True(closing[0] == b1, "removed server b")
	a2, _ := ch.server("a")
	ck.True(a1 == a2, "unchanged server keeps its object")
	_, ok := ch.server("b")
	ck.False(ok, "b removed")

	closing = ch.merge([]tools.MCPServer{{Name: "a", Digest: "d9"}})
	ck.Eq(1, len(closing), "the digest-changed server closes")
	ck.True(closing[0] == a1, "changed server a")
	a3, _ := ch.server("a")
	ck.False(a1 == a3, "changed server is replaced")
}

// An exited child is served while a relaunch claim is active (the window
// between exit and activateLiveChild's row update), and refused without one.
func TestGatewayAllowsExitedChildDuringRelaunchClaim(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newGatewayFixture(t)
	ck.NoError(f.ctrl.st.Update("c_a", func(s *childstore.Session) { s.Status = protocol.StatusExited }), "mark exited")
	snap, ok := f.ctrl.st.Get("c_a")
	ck.Require().True(ok, "child row")

	_, err := f.ctrl.gatewayChildFor(context.Background(), snap)
	ck.True(errors.Is(err, errGatewayClosed), "exited child without a claim is refused: %v", err)

	ck.True(f.ctrl.spawnClaims.tryClaim("c_a"), "take a relaunch claim")
	defer f.ctrl.spawnClaims.release("c_a")
	ch, err := f.ctrl.gatewayChildFor(context.Background(), snap)
	ck.NoError(err, "an exited child with an active relaunch claim is served")
	_, ok = ch.server("a")
	ck.True(ok, "server present during relaunch")
}

// rawGatewayMCPUpstream is a sessionless streamable-HTTP MCP server whose
// tools/list returns toolsJSON and whose tools/call answers ok:<name>. refuse
// makes initialize fail, forcing the saved list path.
func rawGatewayMCPUpstream(toolsJSON string, refuse *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.Unmarshal(body, &req)
		if refuse != nil && refuse.Load() && req.Method == "initialize" {
			http.Error(w, "upstream down", http.StatusInternalServerError)
			return
		}
		if len(req.ID) == 0 || string(req.ID) == "null" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		var result string
		switch req.Method {
		case "initialize":
			result = `{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"raw","version":"1"}}`
		case "tools/list":
			result = `{"tools":` + toolsJSON + `}`
		case "tools/call":
			result = `{"content":[{"type":"text","text":"ok:` + req.Params.Name + `"}]}`
		default:
			result = `{}`
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, result)
	}
}

// A tool whose inputSchema carries {"Type":"object"} (wrong case) must be
// skipped through the mounted gateway, live and from a saved list that already
// holds it, without panicking the process; other tools of the server still work.
func TestGatewaySkipsWrongCaseSchemaLiveAndFromSavedList(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	var refuse atomic.Bool
	toolsJSON := `[{"name":"good","description":"good tool","inputSchema":{"type":"object"}},` +
		`{"name":"bad_case","description":"bad","inputSchema":{"Type":"object"}}]`
	upstream := httptest.NewServer(rawGatewayMCPUpstream(toolsJSON, &refuse))
	t.Cleanup(upstream.Close)
	path := writeMCPConfig(t, fmt.Sprintf(`{"mcpServers":{"raw":{"url":%q}}}`, upstream.URL+"/mcp"))
	t.Setenv("RAFIKI_MCP_CONFIG", path)

	f.c.st.Insert(&childstore.Session{
		ChildID: "c_raw", OwnerUserID: f.owner, Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		MCPChain: [][]string{{secrets.LiteralPattern}},
	})
	tok := f.c.mintMCPToken("c_raw")
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.c)
	ts := mountGatewayFace(t, face, f.c)

	// Live: the bad tool is skipped and the good one is listed and callable.
	cs := connectGatewayPath(t, ts, "/mcp/s/raw", tok)
	ck.EqDiff([]string{"good"}, gatewayToolNames(t, cs), "live listing")
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "good"})
	ck.NoError(err, "call good")
	ck.False(res.IsError, "call good isError")
	ck.Eq("ok:good", gatewayText(res), "call good result")

	// The saved list kept the bad schema, so the restart path exercises it.
	cached, err := f.defs.store.ListTools(ctx, f.owner)
	ck.NoError(err, "ListTools cache")
	entry, ok := cached["raw"]
	ck.Require().True(ok, "raw server was saved to mcp_tool_cache")
	ck.StrContains(string(entry.Tools), `"Type": "object"`, "saved list holds the wrong-case schema")

	// Restart: the upstream fails to initialize, so the gateway serves the
	// saved list; the bad tool must still be skipped, never panic.
	refuse.Store(true)
	f.c.closeMCPGateway("c_raw")
	cs2 := connectGatewayPath(t, ts, "/mcp/s/raw", tok)
	ck.EqDiff([]string{"good"}, gatewayToolNames(t, cs2), "saved-list listing")

	// The remaining tool still works once the upstream comes back.
	refuse.Store(false)
	time.Sleep(2200 * time.Millisecond) // past the failed-dial redial cooldown
	res, err = cs2.CallTool(ctx, &mcp.CallToolParams{Name: "good"})
	ck.NoError(err, "call good after restart")
	ck.False(res.IsError, "call good after restart isError: %s", gatewayText(res))
	ck.Eq("ok:good", gatewayText(res), "call good after restart result")
}
