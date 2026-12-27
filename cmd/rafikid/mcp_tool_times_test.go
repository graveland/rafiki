// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

// The agent-control MCP face records a child's tools/call times from the tool
// use id Claude Code puts in _meta; a call with no id records nothing.
func TestMCPFaceRecordsMCPToolCallTimes(t *testing.T) {
	c := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	ctrl := face.controller()
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_face_tt", OwnerUserID: "u_owner", Kind: protocol.KindFundi,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	token := ctrl.mintMCPToken("c_face_tt")
	tokenAuth := server.NewUserTokenAuth(&mcpStubUsers{}, "child-secret", time.Second)
	tokenAuth.SetChildTokenLookup(ctrl.ChildForMCPToken)
	mux := http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = face.Routes()
	h.Mount(mux, func(next http.Handler) http.Handler {
		return tokenAuth.Middleware(traceMiddleware(next))
	})

	sid := mcpHandshake(t, mux, token)
	body := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"task_add","arguments":{"items":[{"content":"from-mcp","active_form":"adding from mcp"}]},"_meta":{"claudecode/toolUseId":"toolu_face_1"}}}`
	code, _, _ := mcpPost(t, mux, sid, token, body)
	c.Eq(http.StatusOK, code, "tools/call status")
	got := ctrl.toolTimes.lookup("c_face_tt", []string{"toolu_face_1"})
	c.Require().Len(got, 1, "the face recorded the call's times")
	tt := got["toolu_face_1"]
	c.False(tt.StartedAt.IsZero() || tt.EndedAt.IsZero(), "both times recorded: %+v", tt)
	c.False(tt.EndedAt.Before(tt.StartedAt), "end %v precedes start %v", tt.EndedAt, tt.StartedAt)

	// A call with no tool use id in its _meta records nothing.
	before := toolTimesEntryCount(&ctrl.toolTimes, "c_face_tt")
	noID := `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"task_add","arguments":{"items":[{"content":"no id","active_form":"adding from mcp"}]}}}`
	code, _, _ = mcpPost(t, mux, sid, token, noID)
	c.Eq(http.StatusOK, code, "tools/call without _meta status")
	c.Eq(before, toolTimesEntryCount(&ctrl.toolTimes, "c_face_tt"), "a call with no id records nothing")
}

// The per-server gateway records a child's MCP tools/call times from _meta,
// bracketing the whole call; a call with no id records nothing.
func TestGatewayRecordsMCPToolCallTimes(t *testing.T) {
	c := assert.NewAborting(t)
	f := newGatewayFixture(t)
	cs := f.connect("/mcp/s/a", f.tokens["c_a"])

	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "echo",
		Arguments: map[string]any{"message": "hello"},
		Meta:      mcp.Meta{mcpToolUseIDMetaKey: "toolu_gw_1"},
	})
	c.NoError(err, "echo call")
	c.False(res.IsError, "echo isError")
	got := f.ctrl.toolTimes.lookup("c_a", []string{"toolu_gw_1"})
	c.Require().Len(got, 1, "the gateway recorded the call's times")
	tt := got["toolu_gw_1"]
	c.False(tt.StartedAt.IsZero() || tt.EndedAt.IsZero(), "both times recorded: %+v", tt)
	c.False(tt.EndedAt.Before(tt.StartedAt), "end %v precedes start %v", tt.EndedAt, tt.StartedAt)

	before := toolTimesEntryCount(&f.ctrl.toolTimes, "c_a")
	_, err = cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "echo",
		Arguments: map[string]any{"message": "no id"},
	})
	c.NoError(err, "echo call without _meta")
	c.Eq(before, toolTimesEntryCount(&f.ctrl.toolTimes, "c_a"), "a call with no id records nothing")

	// The budget gate is inside the measured window: a refused call still
	// records its arrival and return.
	f.ctrl.breaches.mark("c_a")
	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "echo",
		Meta: mcp.Meta{mcpToolUseIDMetaKey: "toolu_gw_halted"},
	})
	c.NoError(err, "halted call")
	c.True(res.IsError, "halted call is an isError result")
	halted := f.ctrl.toolTimes.lookup("c_a", []string{"toolu_gw_halted"})
	c.Require().Len(halted, 1, "the budget refusal is inside the measured window")
	c.False(halted["toolu_gw_halted"].StartedAt.IsZero() || halted["toolu_gw_halted"].EndedAt.IsZero(),
		"both times recorded: %+v", halted["toolu_gw_halted"])
}

// The gateway lists a server's tools before it dispatches the first call. That
// wait is part of the call, so its start is recorded before the list is asked for.
func TestGatewayCallTimeIncludesTheFirstToolList(t *testing.T) {
	c := assert.NewAborting(t)
	f := newGatewayFixture(t)
	target, err := url.Parse(f.up.url)
	c.NoError(err, "upstream url")
	upstream := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.Out.URL.Scheme, r.Out.URL.Host, r.Out.URL.Path, r.Out.Host = target.Scheme, target.Host, target.Path, target.Host
	}}
	var lists, startedBefore atomic.Int32
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"tools/list"`)) {
			lists.Add(1)
			startedBefore.Add(int32(len(f.ctrl.toolTimes.lookup("c_a", []string{"toolu_first"}))))
		}
		upstream.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		// The gateway's client holds a stream open, which Close would wait for.
		f.ctrl.closeMCPGatewayOwner("u_owner")
		front.CloseClientConnections()
		front.Close()
	})
	c.NoError(os.WriteFile(f.config, fmt.Appendf(nil, `{"mcpServers":{"a":{"url":%q}}}`, front.URL), 0o600), "config")

	_, err = f.connect("/mcp/s/a", f.tokens["c_a"]).CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "echo",
		Arguments: map[string]any{"message": "hello"},
		Meta:      mcp.Meta{mcpToolUseIDMetaKey: "toolu_first"},
	})
	c.NoError(err, "echo call")
	c.Eq(int32(1), lists.Load(), "upstream tool lists")
	c.Eq(int32(1), startedBefore.Load(), "the call had started when its tool list was asked for")
}
