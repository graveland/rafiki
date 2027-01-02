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
// together during one Prepare.
const mcpSetReloadTimeout = 5 * time.Second

type mcpSetClientEntry struct {
	normalized string
	server     MCPServer
	client     *MCPClient
	// reused marks a client the set already owned before the reload carrying
	// this entry. A client that is not reused was created by that reload's
	// Prepare, and only that reload closes it when nothing installs it.
	reused bool
}

type mcpSetTool struct {
	name string
	tool MCPTool
}

// mcpSetServerRegistration is one server as the set keeps it. tools is the
// server's full accepted list, before Allow filters it, so a server that stops
// answering still offers a tool a later Allow admits.
type mcpSetServerRegistration struct {
	normalizedName string
	digest         string
	tools          []mcpSetTool
}

// MCPSet owns the MCP clients registered on one Registry. A reload is prepared
// off to the side and then committed in one atomic Swap, so a turn never sees
// half a set.
type MCPSet struct {
	r     *Registry
	p     OutputPolicy
	scrub func(string) string

	mu         sync.Mutex
	closed     bool
	clients    []*mcpSetClientEntry
	registered []mcpSetServerRegistration

	// prepareWG counts the Prepares still listing. Close waits for it before it
	// returns, so a client a Prepare was creating does not outlive the set. Adds
	// happen under mu while !closed, before Close can Wait, and each is released
	// when Prepare returns rather than at Commit, so a Close that lands between
	// Prepare and Commit never waits on the caller's Commit.
	prepareWG sync.WaitGroup

	// closeWG tracks every client close the set starts (evicted by a commit,
	// discarded, or closed by Close), so Close waits for all of them. Adds
	// happen under mu while !closed, before Close can Wait, because Close sets
	// closed under the same mutex.
	closeWG   sync.WaitGroup
	closeDone chan struct{}
}

// NewMCPSet builds a set over r. p clips and spills tool output; scrub hides
// the owner's secret values in descriptions before save and registration.
func NewMCPSet(r *Registry, p OutputPolicy, scrub func(string) string) *MCPSet {
	return &MCPSet{r: r, p: p, scrub: scrub, closeDone: make(chan struct{})}
}

// Close closes every client the set owns and waits for every session close the
// set has started, including clients a reload already evicted and clients a
// Prepare in flight created, so callers (rafikid fundi shutting down) cannot
// exit while a stdio server is still closing. A concurrent or repeated Close
// waits for the first one. A reload prepared before Close registers nothing and
// closes the clients it created.
func (s *MCPSet) Close() {
	s.mu.Lock()
	if s.closed {
		done := s.closeDone
		s.mu.Unlock()
		<-done
		return
	}
	s.closed = true
	s.mu.Unlock()

	// A Prepare still listing may be dialling and creating clients it alone
	// owns. It closes what it created as soon as it sees the set closed, so
	// waiting here covers those sessions too.
	s.prepareWG.Wait()

	s.mu.Lock()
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

// closeLocked starts the closes of clients that left the set, with s.mu held.
// While the set is open each close is tracked by closeWG so Close waits for it;
// once Close has run no Add may race its Wait, so those clients come back for
// the caller to close inline.
func (s *MCPSet) closeLocked(clients []*MCPClient) (inline, tracked []*MCPClient) {
	if len(clients) == 0 {
		return nil, nil
	}
	if s.closed {
		return clients, nil
	}
	s.closeWG.Add(len(clients))
	return nil, clients
}

// closeNow closes what closeLocked handed back: tracked clients in the
// background, inline ones before returning.
func (s *MCPSet) closeNow(inline, tracked []*MCPClient) {
	for _, c := range tracked {
		go func(c *MCPClient) {
			defer s.closeWG.Done()
			c.Close()
		}(c)
	}
	for _, c := range inline {
		c.Close()
	}
}

// MCPReload is a resolved but not yet visible tool set: the registry, the set's
// clients and every live client's server record are unchanged until Commit.
// Exactly one of Commit and Discard takes effect; later calls do nothing.
type MCPReload struct {
	set *MCPSet

	mu      sync.Mutex
	settled bool

	tools       []Tool
	entries     []*mcpSetClientEntry
	created     []*MCPClient
	prevClients []*mcpSetClientEntry
	usedClients []bool
	removeNames []string
	newRegs     []mcpSetServerRegistration
}

// Prepare resolves servers against the set's current clients and lists their
// tools, without changing anything visible: it registers no tool, evicts and
// closes no client, and leaves every live client's server record alone. The
// listing asks all servers at once under mcpSetReloadTimeout.
//
// A client whose normalized name and digest are unchanged and that has a live
// session is reused. Any other client is created here with this reload's server
// record, so a changed credential or executor is dialled at once instead of a
// stale record; such a client is closed by Discard, or by Commit when the set
// has been closed meanwhile, and replaces the one it was created for. A server
// with neither a live nor a saved list keeps the tools this set already
// registered for the same digest. With none, it is left out with a warning,
// and the caller presents it on the agent.
//
// Prepares do not overlap: the engine's worker is the only caller, so at most
// one prepared reload is outstanding at a time.
func (s *MCPSet) Prepare(ctx context.Context, servers []MCPServer) (*MCPReload, []string) {
	r := &MCPReload{set: s}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return r, nil
	}
	s.prepareWG.Add(1)
	prevClients := s.clients
	prevRegs := append([]mcpSetServerRegistration(nil), s.registered...)
	s.mu.Unlock()
	// Released when this listing ends, before any Commit or Discard, so a Close
	// that lands mid-listing waits for the clients created here and one that
	// lands between Prepare and Commit does not wait at all.
	defer s.prepareWG.Done()

	sorted := append([]MCPServer(nil), servers...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	usedClients := make([]bool, len(prevClients))
	entries := make([]*mcpSetClientEntry, len(sorted))
	var created []*MCPClient
	for i, srv := range sorted {
		norm := NormalizeMCPName(srv.Name)
		entry := &mcpSetClientEntry{normalized: norm, server: srv}
		for j, old := range prevClients {
			if usedClients[j] || old.normalized != norm || old.server.Digest != srv.Digest {
				continue
			}
			// A client with no live session dials with the server record it was
			// created with, so reusing it here would keep dialling the record a
			// previous reload installed. Leave it to be evicted and dial this one.
			if old.client.currentSession() == nil {
				continue
			}
			usedClients[j] = true
			entry.client = old.client
			entry.reused = true
			break
		}
		if entry.client == nil {
			entry.client = NewMCPClient(srv, s.scrub)
			created = append(created, entry.client)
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
	for _, reg := range prevRegs {
		for _, t := range reg.tools {
			removeNames = append(removeNames, t.name)
		}
	}

	usedRegs := make([]bool, len(prevRegs))
	newRegs := make([]mcpSetServerRegistration, 0, len(entries))
	registeredNames := make(map[string]string)
	var add []Tool
	var warnings []string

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

		// The registered tools are the accepted list narrowed by Allow; the
		// registration keeps the whole list so a later reload can re-filter it.
		var spillCounter atomic.Int64
		for _, t := range accepted {
			if e.server.Allow != nil && !e.server.Allow(t.tool.Name) {
				continue
			}
			add = append(add, newMCPAdapter(t.name, t.tool, e.client, s.p, &spillCounter, s.scrub))
		}
		newRegs = append(newRegs, mcpSetServerRegistration{
			normalizedName: e.normalized,
			digest:         e.server.Digest,
			tools:          accepted,
		})
	}

	r.tools = add
	r.entries = entries
	r.created = created
	r.prevClients = prevClients
	r.usedClients = usedClients
	r.removeNames = removeNames
	r.newRegs = newRegs

	// Close may have landed while this listing was in flight, when it could not
	// see the clients created here. It waits for prepareWG, so closing them now,
	// before returning, keeps its promise that nothing a reload started outlives
	// it.
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		// closeLocked runs only with s.mu held, and a closed set never reopens:
		// once Close has run it would hand every client back anyway, so the
		// clients created here close inline instead.
		s.closeNow(created, nil)
	}
	return r, warnings
}

// Tools returns the tools the registry holds for MCP after Commit.
func (r *MCPReload) Tools() []Tool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Tool(nil), r.tools...)
}

// Commit registers the prepared tools in one swap, records each reused client's
// server, and closes the clients it replaced. A commit on a set that was closed
// since Prepare registers nothing and closes the clients Prepare created.
func (r *MCPReload) Commit() {
	r.mu.Lock()
	if r.settled {
		r.mu.Unlock()
		return
	}
	r.settled = true
	entries := r.entries
	created := r.created
	prevClients := r.prevClients
	usedClients := r.usedClients
	removeNames := r.removeNames
	tools := r.tools
	newRegs := r.newRegs
	set := r.set
	r.mu.Unlock()

	set.mu.Lock()
	if set.closed {
		inline, tracked := set.closeLocked(created)
		set.mu.Unlock()
		set.closeNow(inline, tracked)
		return
	}
	for _, e := range entries {
		if e.reused {
			e.client.updateServer(e.server)
		}
	}
	if set.r != nil {
		set.r.Swap(removeNames, tools)
	}
	var closing []*MCPClient
	for j, old := range prevClients {
		if !usedClients[j] {
			closing = append(closing, old.client)
		}
	}
	set.clients = entries
	set.registered = newRegs
	inline, tracked := set.closeLocked(closing)
	set.mu.Unlock()
	set.closeNow(inline, tracked)
}

// Discard drops the prepared set without touching the registry. It closes only
// the clients Prepare created; a reused client stays with the set.
func (r *MCPReload) Discard() {
	r.mu.Lock()
	if r.settled {
		r.mu.Unlock()
		return
	}
	r.settled = true
	created := r.created
	set := r.set
	r.mu.Unlock()

	set.mu.Lock()
	inline, tracked := set.closeLocked(created)
	set.mu.Unlock()
	set.closeNow(inline, tracked)
}

// Reload resolves servers against the set's current clients and replaces the
// registry's MCP tools in one swap: Prepare followed by Commit.
func (s *MCPSet) Reload(ctx context.Context, servers []MCPServer) (warnings []string) {
	r, warnings := s.Prepare(ctx, servers)
	r.Commit()
	return warnings
}
