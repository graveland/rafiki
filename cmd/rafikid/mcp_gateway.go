// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

const (
	// gatewayToolsTimeout bounds how long tools/list waits for the upstream
	// server before falling back to a saved list or an empty answer.
	gatewayToolsTimeout = 5 * time.Second
	// gatewayTextLimit is the character cap on one text result when the child
	// has no output policy of its own.
	gatewayTextLimit = 100_000
	// gatewayImageLimit is the total base64 image payload a result may carry.
	gatewayImageLimit = 5 << 20
	// gatewayTruncatedMarker appends to text cut at gatewayTextLimit.
	gatewayTruncatedMarker = "[truncated]"
	// mcpServerNotFoundText is the ONE body every /mcp/s/ refusal answers, so
	// the response never reveals which server names exist.
	mcpServerNotFoundText = "mcp server not found"
)

// gatewayToolNameRE is the shape a tool name exposed to Claude Code must have;
// Claude Code prefixes each tool as mcp__<server>__<tool>.
var gatewayToolNameRE = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// mcpGateway keeps one MCPClient per (child, server) for the child's life,
// shared by every session that connects to that server. The first non-empty
// tool list given to a child is kept in memory and repeated until the child is
// relaunched.
type mcpGateway struct {
	mu       sync.Mutex
	children map[string]*mcpGatewayChild
}

type mcpGatewayChild struct {
	childID string
	owner   string
	servers map[string]*mcpGatewayServer
}

type mcpGatewayServer struct {
	name   string
	server tools.MCPServer
	owner  string

	mu        sync.Mutex
	client    *tools.MCPClient
	listed    []tools.MCPTool
	listedSet bool
}

// mcpServerNameFromPath returns the server name of a /mcp/s/<name> request.
func mcpServerNameFromPath(path string) (string, bool) {
	if !strings.HasPrefix(path, mcpServerFacePath) {
		return "", false
	}
	name := strings.TrimPrefix(path, mcpServerFacePath)
	if name == "" || strings.Contains(name, "/") {
		return "", false
	}
	return name, true
}

// gatewayAllowed reports whether this credential and server name are served at
// /mcp/s/<name>: only a per-child token of a claude child whose resolved server
// set contains name. Every refusal is the same 404 answered by route.
func gatewayAllowed(ctx context.Context, ctrl *Controller, id *server.Identity, name string) bool {
	if id == nil || id.Via != server.ProvenanceChildToken || id.ChildID == "" {
		return false
	}
	if ctrl == nil || ctrl.st == nil {
		return false
	}
	snap, ok := ctrl.st.Get(id.ChildID)
	if !ok || snap.Kind != protocol.KindClaude {
		return false
	}
	child, err := ctrl.gatewayChildFor(ctx, snap)
	if err != nil {
		return false
	}
	_, ok = child.servers[name]
	return ok
}

// gatewayChildFor returns the child's gateway state, resolving its servers on
// first use and caching them for the child's life.
func (c *Controller) gatewayChildFor(ctx context.Context, snap childstore.Snapshot) (*mcpGatewayChild, error) {
	c.mcpGateway.mu.Lock()
	if ch := c.mcpGateway.children[snap.ChildID]; ch != nil && ch.owner == snap.OwnerUserID {
		c.mcpGateway.mu.Unlock()
		return ch, nil
	}
	c.mcpGateway.mu.Unlock()

	scope := c.mcpScopeForRow(snap)
	scope = c.mcpScopeWithModelDefault(scope, snap.Model)
	servers, warnings := c.mcpServersFor(ctx, scope, nil)
	if len(warnings) > 0 {
		slog.Warn("mcp gateway: server resolution warnings", "child", snap.ChildID, "warnings", warnings)
	}
	ch := &mcpGatewayChild{
		childID: snap.ChildID,
		owner:   snap.OwnerUserID,
		servers: make(map[string]*mcpGatewayServer, len(servers)),
	}
	for _, s := range servers {
		norm := tools.NormalizeMCPName(s.Name)
		ch.servers[norm] = &mcpGatewayServer{name: norm, server: s, owner: snap.OwnerUserID}
	}

	c.mcpGateway.mu.Lock()
	if c.mcpGateway.children == nil {
		c.mcpGateway.children = make(map[string]*mcpGatewayChild)
	}
	if existing := c.mcpGateway.children[snap.ChildID]; existing != nil && existing.owner == snap.OwnerUserID {
		c.mcpGateway.mu.Unlock()
		return existing, nil
	}
	c.mcpGateway.children[snap.ChildID] = ch
	c.mcpGateway.mu.Unlock()
	return ch, nil
}

// closeMCPGateway closes and forgets every gateway client childID holds.
func (c *Controller) closeMCPGateway(childID string) {
	if childID == "" {
		return
	}
	c.mcpGateway.mu.Lock()
	ch := c.mcpGateway.children[childID]
	delete(c.mcpGateway.children, childID)
	c.mcpGateway.mu.Unlock()
	if ch != nil {
		ch.close()
	}
}

// closeMCPGatewayOwner closes every gateway client owned by owner, called when
// the user is removed.
func (c *Controller) closeMCPGatewayOwner(owner string) {
	if owner == "" {
		return
	}
	c.mcpGateway.mu.Lock()
	var closing []*mcpGatewayChild
	for id, ch := range c.mcpGateway.children {
		if ch.owner == owner {
			closing = append(closing, ch)
			delete(c.mcpGateway.children, id)
		}
	}
	c.mcpGateway.mu.Unlock()
	for _, ch := range closing {
		ch.close()
	}
}

func (ch *mcpGatewayChild) close() {
	for _, s := range ch.servers {
		s.close()
	}
}

func (s *mcpGatewayServer) close() {
	s.mu.Lock()
	client := s.client
	s.client = nil
	s.listed = nil
	s.listedSet = false
	s.mu.Unlock()
	if client != nil {
		client.Close()
	}
}

func (s *mcpGatewayServer) withClient(scrub func(string) string) *tools.MCPClient {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == nil {
		s.client = tools.NewMCPClient(s.server, scrub)
	}
	return s.client
}

// listTools returns the tool list this child sees for the server. The first
// non-empty list is kept for the child's life; an empty answer is not kept so a
// later request can try again.
func (s *mcpGatewayServer) listTools(ctx context.Context, scrub func(string) string) []tools.MCPTool {
	s.mu.Lock()
	if s.listedSet {
		ts := append([]tools.MCPTool(nil), s.listed...)
		s.mu.Unlock()
		return ts
	}
	client := s.client
	if client == nil {
		client = tools.NewMCPClient(s.server, scrub)
		s.client = client
	}
	s.mu.Unlock()

	lctx, cancel := context.WithTimeout(ctx, gatewayToolsTimeout)
	defer cancel()
	ts, _, err := client.Tools(lctx)
	if err != nil || len(ts) == 0 {
		return nil
	}
	s.mu.Lock()
	if !s.listedSet {
		s.listed = append([]tools.MCPTool(nil), ts...)
		s.listedSet = true
	}
	ts = append([]tools.MCPTool(nil), s.listed...)
	s.mu.Unlock()
	return ts
}

// gatewayBudgetProbe is a tools.Tool that does nothing; gateToolsOnBudget's
// wrapper enforces the child's budget when it runs.
type gatewayBudgetProbe struct{}

func (gatewayBudgetProbe) Name() string        { return "mcp_gateway_call" }
func (gatewayBudgetProbe) Description() string { return "" }
func (gatewayBudgetProbe) InputSchema() tools.Schema {
	return tools.SchemaFromRaw(json.RawMessage(`{"type":"object"}`))
}
func (gatewayBudgetProbe) Execute(context.Context, tools.ToolInput) (tools.ToolResult, error) {
	return tools.ToolResult{}, nil
}

// gatewayBudgetCheck runs the same gate gateToolsOnBudget applies to a rafiki
// tool, so a halted child's call never reaches the upstream.
func gatewayBudgetCheck(ctx context.Context, ctrl *Controller, childID string) error {
	gated := gateToolsOnBudget([]tools.Tool{gatewayBudgetProbe{}}, func() (string, bool) {
		return ctrl.budgetHalted(childID)
	})
	_, err := gated[0].Execute(ctx, nil)
	return err
}

// call performs one upstream tool call and rewrites the result for the child.
func (s *mcpGatewayServer) call(ctx context.Context, ctrl *Controller, childID string, toolName string, args json.RawMessage) (*mcp.CallToolResult, error) {
	scrub := ctrl.scrubOwnerFunc(s.owner)
	if err := gatewayBudgetCheck(ctx, ctrl, childID); err != nil {
		return gatewayErrorResult(err.Error(), scrub), nil
	}
	client := s.withClient(scrub)
	params := &mcp.CallToolParams{Name: toolName}
	if len(args) > 0 {
		params.Arguments = args
	}
	res, err := client.Call(ctx, params)
	if err != nil {
		return gatewayErrorResult(err.Error(), scrub), nil
	}
	if res == nil {
		return gatewayErrorResult(fmt.Sprintf("mcp: tool %q returned no result", toolName), scrub), nil
	}
	return gatewayCallResult(res, scrub), nil
}

func gatewayErrorResult(text string, scrub func(string) string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: gatewayLimitText(scrubText(scrub, text))}},
	}
}

// gatewayCallResult scrubs and limits upstream content: text is scrubbed and
// capped, images pass up to 5 MiB total, every other content type becomes
// scrubbed JSON text, and structured content is dropped when text is present or
// rendered as scrubbed JSON text otherwise.
func gatewayCallResult(res *mcp.CallToolResult, scrub func(string) string) *mcp.CallToolResult {
	out := &mcp.CallToolResult{IsError: res.IsError}
	imageBytes := 0
	hasText := false
	for _, c := range res.Content {
		switch v := c.(type) {
		case *mcp.TextContent:
			hasText = true
			out.Content = append(out.Content, &mcp.TextContent{
				Text: gatewayLimitText(scrubText(scrub, v.Text)),
			})
		case *mcp.ImageContent:
			if imageBytes+len(v.Data) > gatewayImageLimit {
				out.Content = append(out.Content, &mcp.TextContent{
					Text: "[image omitted: total image size exceeds 5 MiB]",
				})
				continue
			}
			imageBytes += len(v.Data)
			out.Content = append(out.Content, &mcp.ImageContent{
				Data:     append([]byte(nil), v.Data...),
				MIMEType: v.MIMEType,
			})
		default:
			text := gatewayJSONText(c)
			out.Content = append(out.Content, &mcp.TextContent{
				Text: gatewayLimitText(scrubText(scrub, text)),
			})
			hasText = true
		}
	}
	if res.StructuredContent != nil && !hasText {
		text := gatewayJSONText(res.StructuredContent)
		out.Content = append(out.Content, &mcp.TextContent{
			Text: gatewayLimitText(scrubText(scrub, text)),
		})
	}
	return out
}

func gatewayJSONText(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}

func scrubText(scrub func(string) string, s string) string {
	if scrub == nil {
		return s
	}
	return scrub(s)
}

// gatewayLimitText caps s at gatewayTextLimit characters and appends the
// truncation marker to a cut value.
func gatewayLimitText(s string) string {
	r := []rune(s)
	if len(r) <= gatewayTextLimit {
		return s
	}
	return string(r[:gatewayTextLimit]) + gatewayTruncatedMarker
}

// gatewayAcceptableSchema mirrors pkg/mcpserver's acceptableSchema: the SDK's
// AddTool panics on a non-object input schema.
func gatewayAcceptableSchema(raw json.RawMessage) (json.RawMessage, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	var shape struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &shape); err != nil || shape.Type != "object" {
		return nil, false
	}
	return raw, true
}

// gatewayToolNameAllowed reports whether the tool's final Claude Code name
// (mcp__<server>__<tool>) fits the Anthropic tool-name grammar.
func gatewayToolNameAllowed(serverName, toolName string) bool {
	if toolName == "" {
		return false
	}
	name := "mcp__" + serverName + "__" + toolName
	if len(name) > 128 {
		return false
	}
	return gatewayToolNameRE.MatchString(name)
}

// getGatewayServer builds the per-server MCP server for a /mcp/s/<name>
// request. initialize returns without waiting for the upstream: the tools are
// registered lazily on the first tools/list or tools/call.
func (f *mcpFace) getGatewayServer(r *http.Request, ctrl *Controller, name string) *mcp.Server {
	id := server.IdentityFromContext(r.Context())
	if !gatewayAllowed(r.Context(), ctrl, id, name) {
		return nil
	}
	if r.Header.Get(mcpSessionHeader) != "" {
		return f.versionProbe
	}
	snap, ok := ctrl.st.Get(id.ChildID)
	if !ok {
		return nil
	}
	child, err := ctrl.gatewayChildFor(r.Context(), snap)
	if err != nil {
		return nil
	}
	gs, ok := child.servers[name]
	if !ok {
		return nil
	}
	return f.newGatewayServer(ctrl, principal{UserID: id.UserID, ChildID: id.ChildID, Server: name}, gs, name)
}

func (f *mcpFace) newGatewayServer(ctrl *Controller, p principal, gs *mcpGatewayServer, serverName string) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "rafiki",
		Title:   "rafiki MCP server " + serverName,
		Version: f.version,
	}, nil)

	var (
		regMu      sync.Mutex
		registered = make(map[string]bool)
	)
	ensureTools := func(ctx context.Context) {
		scrub := ctrl.scrubOwnerFunc(gs.owner)
		listed := gs.listTools(ctx, scrub)
		regMu.Lock()
		defer regMu.Unlock()
		for _, t := range listed {
			if registered[t.Name] {
				continue
			}
			if !gatewayToolNameAllowed(serverName, t.Name) {
				continue
			}
			schema, ok := gatewayAcceptableSchema(t.InputSchema)
			if !ok {
				continue
			}
			toolName := t.Name
			registered[toolName] = true
			srv.AddTool(&mcp.Tool{
				Name:        toolName,
				Description: scrubText(scrub, t.Description),
				InputSchema: schema,
			}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				args := json.RawMessage(nil)
				if req != nil && req.Params != nil && len(req.Params.Arguments) > 0 {
					args = req.Params.Arguments
				}
				return gs.call(ctx, ctrl, p.ChildID, toolName, args)
			})
		}
	}

	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "tools/list", "tools/call":
				ensureTools(ctx)
			}
			result, err := next(ctx, method, req)
			if init, ok := req.(*mcp.ServerRequest[*mcp.InitializeParams]); ok && err == nil {
				if init.Session != nil {
					if sid := init.Session.ID(); sid != "" {
						f.bindSession(sid, p)
						f.trackChildSession(p.ChildID, init.Session)
					}
				}
			}
			return result, err
		}
	})
	return srv
}
