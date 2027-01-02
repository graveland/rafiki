// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	// gen bumps on every close of a child, so a resolution that began
	// before the close cannot be re-inserted after it.
	gen map[string]uint64
	// removedOwners remembers owners removed by UserRm; their children are
	// never served again by this daemon.
	removedOwners map[string]struct{}
}

// errGatewayClosed refuses gateway state for a child that exited, is closed,
// or belongs to a removed owner.
var errGatewayClosed = errors.New("mcp gateway is closed for this child")

type mcpGatewayChild struct {
	childID string
	owner   string
	// mu guards servers. degraded is guarded by Controller.mcpGateway.mu.
	mu      sync.RWMutex
	servers map[string]*mcpGatewayServer
	// degraded marks a resolution that reported the definitions store
	// unavailable; a later request resolves again instead of reusing it.
	degraded bool
}

func (ch *mcpGatewayChild) server(name string) (*mcpGatewayServer, bool) {
	ch.mu.RLock()
	defer ch.mu.RUnlock()
	s, ok := ch.servers[name]
	return s, ok
}

func newGatewayChild(snap childstore.Snapshot, servers []tools.MCPServer, degraded bool) *mcpGatewayChild {
	ch := &mcpGatewayChild{
		childID:  snap.ChildID,
		owner:    snap.OwnerUserID,
		servers:  make(map[string]*mcpGatewayServer, len(servers)),
		degraded: degraded,
	}
	for _, s := range servers {
		norm := tools.NormalizeMCPName(s.Name)
		if norm == "" {
			continue
		}
		ch.servers[norm] = &mcpGatewayServer{name: norm, server: s, owner: snap.OwnerUserID}
	}
	return ch
}

// merge replaces ch's servers with a successful resolution: an unchanged
// server (same digest) keeps its existing object and client, while a removed
// or changed server is returned for closing by the caller.
func (ch *mcpGatewayChild) merge(servers []tools.MCPServer) []*mcpGatewayServer {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	var closing []*mcpGatewayServer
	keep := make(map[string]bool, len(servers))
	for _, s := range servers {
		norm := tools.NormalizeMCPName(s.Name)
		if norm == "" {
			continue
		}
		keep[norm] = true
		next := &mcpGatewayServer{name: norm, server: s, owner: ch.owner}
		if old, ok := ch.servers[norm]; ok {
			if old.server.Digest == s.Digest {
				continue
			}
			next.adoptListed(old)
			old.setReplacement(next)
			closing = append(closing, old)
		}
		ch.servers[norm] = next
	}
	for norm, old := range ch.servers {
		if !keep[norm] {
			closing = append(closing, old)
			delete(ch.servers, norm)
		}
	}
	return closing
}

type mcpGatewayServer struct {
	name   string
	server tools.MCPServer
	owner  string

	mu        sync.Mutex
	closed    bool
	client    *tools.MCPClient
	listed    []tools.MCPTool
	listedSet bool
	// replacement points at the server object installed in this object's
	// place when a merge replaced it with a different digest. A session
	// opened on this object follows the link so its calls reach the current
	// server instead of answering "is closed".
	replacement *mcpGatewayServer
}

// setReplacement records next as the object now serving this server's name.
func (s *mcpGatewayServer) setReplacement(next *mcpGatewayServer) {
	s.mu.Lock()
	s.replacement = next
	s.mu.Unlock()
}

// adoptListed hands old's kept first tool list to its successor, so a server
// replaced during a recovery keeps serving the child the list it first saw
// until the child is relaunched. Calls still route to the successor through
// current.
func (s *mcpGatewayServer) adoptListed(old *mcpGatewayServer) {
	old.mu.Lock()
	listed := append([]tools.MCPTool(nil), old.listed...)
	listedSet := old.listedSet
	old.mu.Unlock()
	if listedSet {
		s.seedListed(listed)
	}
}

// seedListed installs ts as the server's first list if it has none yet.
func (s *mcpGatewayServer) seedListed(ts []tools.MCPTool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listedSet || s.closed {
		return
	}
	s.listed = append([]tools.MCPTool(nil), ts...)
	s.listedSet = true
}

// current follows replacement links to the server object now serving this
// name. A server closed without a replacement is itself.
func (s *mcpGatewayServer) current() *mcpGatewayServer {
	cur := s
	for {
		cur.mu.Lock()
		next := cur.replacement
		cur.mu.Unlock()
		if next == nil {
			return cur
		}
		cur = next
	}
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
	_, ok = child.server(name)
	return ok
}

// gatewayScopeForClaude builds the resolution scope a claude child's gateway
// answers from: the operator's gateway server list the running process was
// LAUNCHED with, never the stored one. A recorded launch pins that list, nil
// included, so a process launched before an edit is still served the servers
// it launched with (a never-edited launch keeps the row's chain, not the edit
// stored since); the gateway state is closed on the relaunch and then resolved
// again from the new launch's list, which is what makes a removed server answer
// the ordinary 404 and an added one resolve. A child with no launch record
// reads the stored row.
func (c *Controller) gatewayScopeForClaude(snap childstore.Snapshot) mcpScope {
	if launched, ok := c.launchedClaudeSelection(snap.ChildID); ok {
		// Setting the field to the launched list (nil included) is how
		// mcpScopeForLaunch pins a rebuild to the selection it applied: the
		// row's stored edit must not reach the running process's gateway.
		snap.MCPServerSet = copySetList(launched.gateway)
	}
	return c.mcpScopeForRow(snap)
}

// gatewayChildFor returns the child's gateway state, resolving its servers on
// first use. An existing successful state is reused as is. A state resolved
// while the definitions store was unavailable retries on the next request, but
// a failed retry leaves the live state untouched; a successful one keeps every
// server whose digest is unchanged and closes only removed or changed ones.
func (c *Controller) gatewayChildFor(ctx context.Context, snap childstore.Snapshot) (*mcpGatewayChild, error) {
	c.mcpGateway.mu.Lock()
	if _, removed := c.mcpGateway.removedOwners[snap.OwnerUserID]; removed && snap.OwnerUserID != "" {
		c.mcpGateway.mu.Unlock()
		return nil, errGatewayClosed
	}
	if snap.Status == protocol.StatusExited && !c.spawnClaims.relaunching(snap.ChildID) {
		c.mcpGateway.mu.Unlock()
		return nil, errGatewayClosed
	}
	gen := c.mcpGateway.gen[snap.ChildID]
	if ch := c.mcpGateway.children[snap.ChildID]; ch != nil && ch.owner == snap.OwnerUserID && !ch.degraded {
		c.mcpGateway.mu.Unlock()
		return ch, nil
	}
	c.mcpGateway.mu.Unlock()

	scope := c.gatewayScopeForClaude(snap)
	scope = c.mcpScopeWithModelDefault(scope, snap.Model)
	servers, warnings := c.mcpServersFor(ctx, scope, nil)
	if len(warnings) > 0 {
		slog.Warn("mcp gateway: server resolution warnings", "child", snap.ChildID, "warnings", warnings)
	}
	degraded := mcpResolutionDefinitionsUnavailable(warnings)

	c.mcpGateway.mu.Lock()
	if _, removed := c.mcpGateway.removedOwners[snap.OwnerUserID]; removed && snap.OwnerUserID != "" {
		c.mcpGateway.mu.Unlock()
		return nil, errGatewayClosed
	}
	if c.mcpGateway.gen[snap.ChildID] != gen {
		c.mcpGateway.mu.Unlock()
		return nil, errGatewayClosed
	}
	if cur, ok := c.st.Get(snap.ChildID); !ok || (cur.Status == protocol.StatusExited && !c.spawnClaims.relaunching(snap.ChildID)) {
		c.mcpGateway.mu.Unlock()
		return nil, errGatewayClosed
	}
	existing := c.mcpGateway.children[snap.ChildID]
	if existing != nil && existing.owner != snap.OwnerUserID {
		existing = nil
	}
	if existing != nil && !existing.degraded {
		c.mcpGateway.mu.Unlock()
		return existing, nil
	}
	if degraded {
		if existing != nil {
			// A failed retry must not replace or close the live state.
			c.mcpGateway.mu.Unlock()
			return existing, nil
		}
		ch := newGatewayChild(snap, servers, true)
		if c.mcpGateway.children == nil {
			c.mcpGateway.children = make(map[string]*mcpGatewayChild)
		}
		c.mcpGateway.children[snap.ChildID] = ch
		c.mcpGateway.mu.Unlock()
		return ch, nil
	}
	if existing != nil {
		closing := existing.merge(servers)
		existing.degraded = false
		c.mcpGateway.mu.Unlock()
		for _, s := range closing {
			s.close()
		}
		return existing, nil
	}
	ch := newGatewayChild(snap, servers, false)
	if c.mcpGateway.children == nil {
		c.mcpGateway.children = make(map[string]*mcpGatewayChild)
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
	if c.mcpGateway.gen == nil {
		c.mcpGateway.gen = make(map[string]uint64)
	}
	c.mcpGateway.gen[childID]++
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
	if c.mcpGateway.removedOwners == nil {
		c.mcpGateway.removedOwners = make(map[string]struct{})
	}
	c.mcpGateway.removedOwners[owner] = struct{}{}
	if c.mcpGateway.gen == nil {
		c.mcpGateway.gen = make(map[string]uint64)
	}
	var closing []*mcpGatewayChild
	for id, ch := range c.mcpGateway.children {
		if ch.owner == owner {
			closing = append(closing, ch)
			delete(c.mcpGateway.children, id)
			c.mcpGateway.gen[id]++
		}
	}
	c.mcpGateway.mu.Unlock()
	for _, ch := range closing {
		ch.close()
	}
}

func (ch *mcpGatewayChild) close() {
	ch.mu.RLock()
	servers := make([]*mcpGatewayServer, 0, len(ch.servers))
	for _, s := range ch.servers {
		servers = append(servers, s)
	}
	ch.mu.RUnlock()
	for _, s := range servers {
		s.close()
	}
}

func (s *mcpGatewayServer) close() {
	s.mu.Lock()
	s.closed = true
	client := s.client
	s.client = nil
	s.listed = nil
	s.listedSet = false
	s.mu.Unlock()
	if client != nil {
		client.Close()
	}
}

func (s *mcpGatewayServer) withClient(scrub func(string) string) (*tools.MCPClient, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false
	}
	if s.client == nil {
		s.client = tools.NewMCPClient(s.server, scrub)
	}
	return s.client, true
}

// listTools returns the tools this child may see: the server's kept full list
// narrowed by Allow. A tool Allow refuses is not registered, so a call to it
// answers like any unknown tool and never reaches the upstream.
func (s *mcpGatewayServer) listTools(ctx context.Context, scrub func(string) string) []tools.MCPTool {
	ts := s.listedTools(ctx, scrub)
	if s.server.Allow == nil || len(ts) == 0 {
		return ts
	}
	kept := make([]tools.MCPTool, 0, len(ts))
	for _, t := range ts {
		if s.server.Allow(t.Name) {
			kept = append(kept, t)
		}
	}
	return kept
}

// listedTools returns the server's cached tool list, the whole upstream list
// before Allow filters it, so a later Allow can reach a tool already listed.
// The first non-empty list is kept for the child's life; an empty answer is
// not kept so a later request can try again.
func (s *mcpGatewayServer) listedTools(ctx context.Context, scrub func(string) string) []tools.MCPTool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.listedSet {
		ts := append([]tools.MCPTool(nil), s.listed...)
		replacement := s.replacement
		s.mu.Unlock()
		if replacement != nil {
			replacement.current().seedListed(ts)
		}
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
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if !s.listedSet {
		s.listed = append([]tools.MCPTool(nil), ts...)
		s.listedSet = true
	}
	ts = append([]tools.MCPTool(nil), s.listed...)
	replacement := s.replacement
	s.mu.Unlock()
	if replacement != nil {
		replacement.current().seedListed(ts)
	}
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
	client, ok := s.withClient(scrub)
	if !ok {
		return gatewayErrorResult(fmt.Sprintf("mcp server %q is closed", s.name), scrub), nil
	}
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
// capped at gatewayTextLimit characters across the whole result, images pass
// up to 5 MiB total, every other content type becomes scrubbed JSON text, and
// structured content is dropped when text is present or rendered as scrubbed
// JSON text otherwise.
func gatewayCallResult(res *mcp.CallToolResult, scrub func(string) string) *mcp.CallToolResult {
	out := &mcp.CallToolResult{IsError: res.IsError}
	imageBytes := 0
	hasText := false
	remaining := gatewayTextLimit
	truncated := false
	takeText := func(s string) (string, bool) {
		if s == "" {
			return "", false
		}
		if remaining <= 0 {
			if !truncated {
				truncated = true
				return gatewayTruncatedMarker, true
			}
			return "", false
		}
		r := []rune(s)
		if len(r) <= remaining {
			remaining -= len(r)
			return s, true
		}
		kept := string(r[:remaining]) + gatewayTruncatedMarker
		remaining = 0
		truncated = true
		return kept, true
	}
	addText := func(s string) {
		if kept, ok := takeText(s); ok {
			out.Content = append(out.Content, &mcp.TextContent{Text: kept})
		}
	}
	for _, c := range res.Content {
		switch v := c.(type) {
		case *mcp.TextContent:
			hasText = true
			addText(scrubText(scrub, v.Text))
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
			hasText = true
			addText(gatewayJSONText(c, scrub))
		}
	}
	if res.StructuredContent != nil && !hasText {
		addText(gatewayJSONText(res.StructuredContent, scrub))
	}
	return out
}

// gatewayJSONText renders v as JSON text after scrubbing the decoded string
// values. Scrubbing the decoded value, not the encoded text, keeps a secret
// that JSON escapes (a quote, backslash, newline or HTML character) redacted.
func gatewayJSONText(v any, scrub func(string) string) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return scrubText(scrub, fmt.Sprintf("%v", v))
	}
	if scrub == nil {
		return string(raw)
	}
	var generic any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return scrubText(scrub, string(raw))
	}
	out, err := json.Marshal(gatewayScrubJSONValue(generic, scrub))
	if err != nil {
		return scrubText(scrub, string(raw))
	}
	return string(out)
}

func gatewayScrubJSONValue(v any, scrub func(string) string) any {
	switch x := v.(type) {
	case string:
		return scrub(x)
	case float64, json.Number, bool:
		raw, err := json.Marshal(x)
		if err != nil {
			return x
		}
		if scrubbed := scrub(string(raw)); scrubbed != string(raw) {
			return scrubbed
		}
		return x
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = gatewayScrubJSONValue(e, scrub)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[scrub(k)] = gatewayScrubJSONValue(e, scrub)
		}
		return out
	default:
		return v
	}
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
// AddTool panics on a non-object input schema. The check decodes into a map so
// the "type" key matches exactly as the SDK's own remarshal does; a struct would
// match {"Type":"object"} case-insensitively and let AddTool panic.
func gatewayAcceptableSchema(raw json.RawMessage) (json.RawMessage, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	var shape map[string]any
	if err := json.Unmarshal(raw, &shape); err != nil || shape == nil {
		return nil, false
	}
	if typ, ok := shape["type"].(string); !ok || typ != "object" {
		return nil, false
	}
	return raw, true
}

// gatewayAddTool registers one tool, recovering a panic so an SDK rejection of
// an unexpected schema skips that tool instead of killing the process. It
// reports whether the tool was registered.
func gatewayAddTool(srv *mcp.Server, tool *mcp.Tool, h mcp.ToolHandler) (added bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Warn("mcp gateway: skipping tool the SDK refused", "tool", tool.Name, "panic", r)
			added = false
		}
	}()
	srv.AddTool(tool, h)
	return true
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
	gs, ok := child.server(name)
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
	}, &mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{
		Tools: &mcp.ToolCapabilities{ListChanged: true},
	}})

	var (
		regMu      sync.Mutex
		registered = make(map[string]bool)
	)
	ensureTools := func(ctx context.Context) {
		scrub := ctrl.scrubOwnerFunc(gs.owner)
		listed := gs.current().listTools(ctx, scrub)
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
			gatewayAddTool(srv, &mcp.Tool{
				Name:        toolName,
				Description: scrubText(scrub, t.Description),
				InputSchema: schema,
			}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				args := json.RawMessage(nil)
				if req != nil && req.Params != nil && len(req.Params.Arguments) > 0 {
					args = req.Params.Arguments
				}
				return gs.current().call(ctx, ctrl, p.ChildID, toolName, args)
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
	// Added last, which makes it the outermost: a call's measured window is its
	// arrival to its return, the wait for the first tool list included.
	// gatewayAllowed admits only a per-child credential.
	srv.AddReceivingMiddleware(ctrl.mcpToolTimeMiddleware(p.ChildID))
	return srv
}
