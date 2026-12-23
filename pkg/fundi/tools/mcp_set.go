package tools

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// mcpSetReloadTimeout is the budget for asking every server for its tool list
// together during one Reload.
const mcpSetReloadTimeout = 5 * time.Second

type mcpSetClientEntry struct {
	normalized string
	server     MCPServer
	client     *MCPClient
}

type mcpSetTool struct {
	name string
	tool MCPTool
}

type mcpSetServerRegistration struct {
	normalizedName string
	digest         string
	tools          []mcpSetTool
}

// MCPSet owns the MCP clients registered on one Registry. Reload replaces the
// registry's MCP tools in one atomic Swap, so a turn never sees half a set.
type MCPSet struct {
	r     *Registry
	p     OutputPolicy
	scrub func(string) string

	mu         sync.Mutex
	closed     bool
	clients    []*mcpSetClientEntry
	registered []mcpSetServerRegistration

	// closeWG tracks every client close the set starts (evicted by Reload or
	// closed by Close), so Close waits for all of them. Adds happen under mu
	// before Close can Wait, because Close sets closed under the same mutex.
	closeWG   sync.WaitGroup
	closeDone chan struct{}
}

// NewMCPSet builds a set over r. p clips and spills tool output; scrub hides
// the owner's secret values in descriptions before save and registration.
func NewMCPSet(r *Registry, p OutputPolicy, scrub func(string) string) *MCPSet {
	return &MCPSet{r: r, p: p, scrub: scrub, closeDone: make(chan struct{})}
}

// Close closes every client the set owns and waits for every session close the
// set has started, including clients a Reload already evicted, so callers
// (rafikid fundi shutting down) cannot exit while a stdio server is still
// closing. A concurrent or repeated Close waits for the first one. A reload
// after Close does nothing.
func (s *MCPSet) Close() {
	s.mu.Lock()
	if s.closed {
		done := s.closeDone
		s.mu.Unlock()
		<-done
		return
	}
	s.closed = true
	clients := s.clients
	s.clients = nil
	s.registered = nil
	s.closeWG.Add(len(clients))
	s.mu.Unlock()
	for _, e := range clients {
		go func(c *MCPClient) {
			defer s.closeWG.Done()
			c.Close()
		}(e.client)
	}
	s.closeWG.Wait()
	close(s.closeDone)
}

// Reload resolves servers against the set's current clients and replaces the
// registry's MCP tools in one swap. A client whose normalized name and digest
// are unchanged is reused; the others are closed after the swap.
//
// A server with neither a live nor a saved list keeps the tools this set
// already registered for the same digest. With none, it is left out with a
// warning, and the caller presents it on the agent.
func (s *MCPSet) Reload(ctx context.Context, servers []MCPServer) (warnings []string) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}

	sorted := append([]MCPServer(nil), servers...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	prevClients := s.clients
	usedClients := make([]bool, len(prevClients))
	entries := make([]*mcpSetClientEntry, len(sorted))
	for i, srv := range sorted {
		norm := NormalizeMCPName(srv.Name)
		entry := &mcpSetClientEntry{normalized: norm, server: srv}
		for j, old := range prevClients {
			if usedClients[j] || old.normalized != norm || old.server.Digest != srv.Digest {
				continue
			}
			usedClients[j] = true
			entry.client = old.client
			entry.client.updateServer(srv)
			break
		}
		if entry.client == nil {
			entry.client = NewMCPClient(srv, s.scrub)
		}
		entries[i] = entry
	}

	type toolResult struct {
		tools []MCPTool
		err   error
	}
	results := make([]toolResult, len(entries))
	reloadCtx, cancel := context.WithTimeout(ctx, mcpSetReloadTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for i, e := range entries {
		wg.Add(1)
		go func(i int, c *MCPClient) {
			defer wg.Done()
			tools, _, err := c.Tools(reloadCtx)
			results[i] = toolResult{tools: tools, err: err}
		}(i, e.client)
	}
	wg.Wait()

	var removeNames []string
	for _, reg := range s.registered {
		for _, t := range reg.tools {
			removeNames = append(removeNames, t.name)
		}
	}

	prevRegs := append([]mcpSetServerRegistration(nil), s.registered...)
	usedRegs := make([]bool, len(prevRegs))
	newRegs := make([]mcpSetServerRegistration, 0, len(entries))
	registeredNames := make(map[string]string)
	var add []Tool

	for i, e := range entries {
		res := results[i]
		var accepted []mcpSetTool
		if res.err == nil && res.tools != nil {
			normServer := e.normalized
			for _, t := range res.tools {
				name := fmt.Sprintf("mcp__%s__%s", normServer, NormalizeMCPName(t.Name))
				if !anthropicToolNameRE.MatchString(name) {
					slog.Warn("agent/tools: mcp: skipping tool whose normalized name is invalid for the Anthropic API", "server", e.server.Name, "tool", t.Name, "normalized_name", name)
					continue
				}
				if origin, dup := registeredNames[name]; dup {
					slog.Warn("agent/tools: mcp: skipping tool whose normalized name collides with an already-registered tool", "server", e.server.Name, "tool", t.Name, "normalized_name", name, "colliding_with", origin)
					continue
				}
				registeredNames[name] = fmt.Sprintf("server %q, tool %q", e.server.Name, t.Name)
				accepted = append(accepted, mcpSetTool{name: name, tool: t})
			}
		} else {
			var kept []mcpSetTool
			keptOK := false
			for j, reg := range prevRegs {
				if usedRegs[j] || reg.normalizedName != e.normalized || reg.digest != e.server.Digest {
					continue
				}
				usedRegs[j] = true
				kept = reg.tools
				keptOK = true
				break
			}
			if !keptOK {
				warnings = append(warnings, fmt.Sprintf("MCP server %q is not available and has no saved tool list; its tools appear after /clear or a compaction once it connects", e.server.Name))
				continue
			}
			for _, t := range kept {
				if origin, dup := registeredNames[t.name]; dup {
					slog.Warn("agent/tools: mcp: skipping tool whose normalized name collides with an already-registered tool", "server", e.server.Name, "tool", t.tool.Name, "normalized_name", t.name, "colliding_with", origin)
					continue
				}
				registeredNames[t.name] = fmt.Sprintf("server %q, tool %q", e.server.Name, t.tool.Name)
				accepted = append(accepted, t)
			}
		}

		var spillCounter atomic.Int64
		for _, t := range accepted {
			add = append(add, newMCPAdapter(t.name, t.tool, e.client, s.p, &spillCounter, s.scrub))
		}
		newRegs = append(newRegs, mcpSetServerRegistration{
			normalizedName: e.normalized,
			digest:         e.server.Digest,
			tools:          accepted,
		})
	}

	if s.r != nil {
		s.r.Swap(removeNames, add)
	}
	var closing []*MCPClient
	for j, old := range prevClients {
		if !usedClients[j] {
			closing = append(closing, old.client)
		}
	}
	s.clients = entries
	s.registered = newRegs
	if len(closing) > 0 {
		s.closeWG.Add(len(closing))
	}
	s.mu.Unlock()
	for _, client := range closing {
		go func(c *MCPClient) {
			defer s.closeWG.Done()
			c.Close()
		}(client)
	}
	return warnings
}
