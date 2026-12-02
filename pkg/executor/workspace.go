package executor

import (
	"context"
	"sync"

	"go.graveland.dev/rafiki/pkg/executorpb"

	"go.graveland.dev/rafiki/pkg/fundi/lsp"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
)

// A workspace snapshots its registry and directory at dispatch. A switch
// replaces both together and never changes a call or job already dispatched.
type workspace struct {
	id    string
	roots []string
	opts  Options

	mu       sync.Mutex
	workdir  string
	pending  string
	reg      *tools.Registry
	lsp      *lsp.Manager
	priorLSP *lsp.Manager
	released bool
}

func (s *Server) workspaceTools(ws *workspace) (*tools.Registry, string, *executorpb.WorkdirNotice) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	if ws.released {
		return nil, "", nil
	}
	wanted := ws.pending
	if wanted == "" {
		return ws.reg, ws.workdir, nil
	}
	state := executorpb.WorkdirNotice_FALLBACK
	if dir, err := resolveWorkdir(wanted, s.opts.Root); err == nil {
		ws.priorLSP = ws.lsp // In-flight calls may still hold the old registry.
		ws.reg, ws.lsp = registryFor(ws.opts, dir, s.tracker, &registryBackgrounder{r: s.jobs, workspaceID: ws.id})
		ws.workdir, ws.pending = dir, ""
		state = executorpb.WorkdirNotice_SWITCHED
	}
	return ws.reg, ws.workdir, &executorpb.WorkdirNotice{State: state, Wanted: wanted, Using: ws.workdir}
}

// projectDir never returns the fallback root as the project's directory.
func (ws *workspace) projectDir() string {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	if ws.pending != "" || ws.released {
		return ""
	}
	return ws.workdir
}

func (ws *workspace) shutdown() {
	ws.mu.Lock()
	ws.released = true
	current, prior := ws.lsp, ws.priorLSP
	ws.mu.Unlock()
	for _, manager := range []*lsp.Manager{current, prior} {
		if manager != nil {
			manager.Shutdown(context.Background())
		}
	}
}

// workspaceRegistry holds provisioned workspaces by id.
//
// The mutex is load-bearing, not defensive: Provision, Release and Execute are
// one goroutine per Connect request, and Execute reads the registry before it
// acquires the server's concurrency semaphore, so nothing else serialises them.
// An unguarded map here is a Go fatal error — it takes down the executor
// process and every child running on it, not just the racing call.
type workspaceRegistry struct {
	mu      sync.RWMutex
	entries map[string]*workspace
}

func newWorkspaceRegistry() *workspaceRegistry {
	return &workspaceRegistry{entries: make(map[string]*workspace)}
}

func (r *workspaceRegistry) put(ws *workspace) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[ws.id] = ws
}

func (r *workspaceRegistry) get(id string) (*workspace, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ws, ok := r.entries[id]
	return ws, ok
}

func (r *workspaceRegistry) remove(id string) *workspace {
	r.mu.Lock()
	defer r.mu.Unlock()
	ws := r.entries[id]
	delete(r.entries, id)
	return ws
}
