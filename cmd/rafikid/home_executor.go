package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/skills"
)

// The spawn-time diagnostics this file produces. Each is surfaced to the caller
// in protocol.SpawnResponseData.Warnings (Connect's SpawnResponse.warnings) and
// logged at WARN by Controller.Spawn — which is how a PARENTED spawn's warnings
// become visible, since agent_spawn's tool result deliberately carries none.
const (
	// homeNotConnectedWarning: the child has a home, but its workspace could
	// not be provisioned there, so nothing could read the project tier.
	// Emitted both by the resolver (a RESUMED child whose persisted home is no
	// longer reachable — no home at all, never a different machine) and by the
	// runtime (a home that resolved but would not bind).
	homeNotConnectedWarning = "home executor %s is not connected; project instructions were not loaded"

	// noHomeWarning: no rule named a home and the probe said nothing. The
	// child's workspace tools still work; only its project tier and its
	// "Your machine" block are missing.
	noHomeWarning = "no home executor: project instructions (CLAUDE.md) were not loaded; pass home_executor"

	// unboundWarningPrefix introduces selection's own diagnostic for a spawn
	// that could not reach any executor at all. The text after it is
	// explainNoMatch's per-candidate report, kept verbatim: it is the same
	// message the child's workspace tools will fail with until one connects.
	unboundWarningPrefix = "no executor available yet; the child starts unbound: "
)

// homeProbeTimeout bounds the WHOLE home probe, not each candidate: a spawn
// must not sit for a minute behind a handful of slow executors, and the probe
// exists to place a home, not to prove every machine healthy.
const homeProbeTimeout = 5 * time.Second

// resolveHomeExecutor scans the requested directory independently of home placement.
// Recovery does not re-run fresh spawn admission.
func (c *Controller) resolveHomeExecutor(ctx context.Context, req protocol.SpawnRequest, be *boundExecutor, reach []executors.Executor) (string, []string, error) {
	// Validate an explicit home before contacting executors.
	if req.HomeExecutor != "" {
		if _, _, err := c.chooseWorkspaceHome(req, be, reach, nil); err != nil {
			return "", nil, err
		}
	}
	var hits []workdirHit
	_, resuming := c.st.Get(be.childID)
	if req.Cwd != "" && be.workspaceProject() == nil {
		candidates := reach
		if binder, ok := be.binder.(*controllerBinder); ok {
			candidates = binder.workdirCandidates(be.childID, reach)
		}
		var err error
		candidates = workspaceProjectOrder(candidates, req.Executors)
		hits, err = scanSpawnWorkdir(ctx, be.binder, candidates)
		if !resuming {
			if err != nil {
				return "", nil, err
			}
			if len(hits) == 0 {
				diag := "no eligible executor answered the working directory probe"
				if _, err := be.binder.ChooseFor(be.childID); err != nil {
					diag = err.Error()
				}
				return "", []string{unboundWarningPrefix + diag}, nil
			}
		}
	}
	home, warnings, err := c.chooseWorkspaceHome(req, be, reach, hits)
	// Prefer home for the project tier, otherwise keep the first verified
	// workspace in placement order. Release every other probe workspace.
	keep := ""
	if err == nil && len(hits) > 0 {
		keep = hits[0].execID
		for _, hit := range hits {
			if hit.execID == home {
				keep = home
				break
			}
		}
		for _, hit := range hits {
			if hit.execID == keep {
				err = be.adopt(hit.execID, hit.wsID, hit.cl, keep == home)
				if err == nil {
					be.preferProjectSource(keep, hit.wsID)
				}
				break
			}
		}
	}
	var wg sync.WaitGroup
	for _, hit := range hits {
		if hit.execID == keep {
			continue
		}
		wg.Go(func() {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
			defer cancel()
			be.binder.ReleaseOn(rctx, hit.execID, hit.wsID)
		})
	}
	wg.Wait()
	return home, warnings, err
}

// Finite sets retain their declared order. Implicit all/legacy sets have
// no declared ordering, so use the stable placement order.
func workspaceProjectOrder(candidates []executors.Executor, ids []string) []executors.Executor {
	ordered := slices.Clone(candidates)
	sortCandidates(ordered)
	priority := make(map[string]int, len(ids))
	for i, id := range ids {
		priority[id] = i + 1
	}
	slices.SortStableFunc(ordered, func(a, b executors.Executor) int {
		rank := func(id string) int {
			if n := priority[id]; n != 0 {
				return n
			}
			return len(ids) + 1
		}
		return rank(a.ID) - rank(b.ID)
	})
	return ordered
}

func (c *Controller) chooseWorkspaceHome(req protocol.SpawnRequest, be *boundExecutor, reach []executors.Executor, hits []workdirHit) (string, []string, error) {
	if req.HomeExecutor != "" {
		// The child's OWN persisted home arriving on a resume/respawn — the
		// request is rebuilt from its record, so this is not a caller
		// declaration and must not be able to strand the child.
		persisted := c.persistedHome(be.childID) == req.HomeExecutor
		if match, ok := matchExecutorRef(req.HomeExecutor, reach); ok {
			// An executor installed over ssh is never a home: its lifecycle
			// belongs to the installer, and a relaunch replaces the remote
			// process — and with it every workspace on that machine. A PERSISTED
			// home is exempt: this resolver never names one, so such a label can
			// only come from an older daemon, and refusing it would make the child
			// unresumable.
			if !persisted && c.isInstalledExecutor(match.ID) {
				return "", nil, fmt.Errorf("executor %s was installed over ssh and cannot be a home executor",
					be.binder.DisplayName(match.ID))
			}
			return match.ID, nil, nil
		}
		if persisted {
			return "", []string{fmt.Sprintf(homeNotConnectedWarning, req.HomeExecutor)}, nil
		}
		return "", nil, fmt.Errorf("home executor %q is not in this spawn's reachable executors (%s)",
			req.HomeExecutor, reachNames(be.binder, reach))
	}

	// From here down home is a choice WITHIN this set, and an executor installed
	// over ssh is not in it — so the single-reachable rule and the cwd probe both
	// skip installed rows without each having to remember to.
	reach = c.withoutInstalled(reach)

	// Rules 2 and 3 are CANDIDATES, never authority: an executor outside reach
	// is skipped and resolution carries on, because reach is what confines this
	// child and home can only ever be a member of it.
	if req.ExecutorRef != "" {
		if match, ok := matchExecutorRef(req.ExecutorRef, reach); ok {
			return match.ID, nil, nil
		}
	}
	if req.ParentChildID != "" {
		if parentHome := be.binder.Home(req.ParentChildID); parentHome != "" && reachableID(reach, parentHome) {
			return parentHome, nil, nil
		}
	}

	switch len(reach) {
	case 0:
		// Nothing to choose from. The caller reports why, from selection's own
		// diagnostic; a second, vaguer warning here would only bury it.
		return "", nil, nil
	case 1:
		return reach[0].ID, nil, nil
	}

	if req.Cwd == "" {
		// Nothing to probe: the cwd is the executor's root wherever the child
		// lands, so "where does my cwd exist" has no answer and a probe would
		// only leak one root workspace per machine to learn nothing.
		return "", []string{noHomeWarning}, nil
	}
	var homes []string
	var homeRows []executors.Executor
	for _, hit := range hits {
		if reachableID(reach, hit.execID) {
			homes = append(homes, hit.execID)
			match, _ := matchExecutorRef(hit.execID, reach)
			homeRows = append(homeRows, match)
		}
	}
	if len(homes) == 1 {
		return homes[0], nil, nil
	}
	if len(homes) > 1 {
		return "", []string{fmt.Sprintf("cwd %s exists on %s; pass home_executor to choose a home", req.Cwd, reachNames(be.binder, homeRows))}, nil
	}
	return "", nil, nil
}

// withoutInstalled drops every executor carrying a live install row.
//
// An executor installed over ssh is never a home: its lifecycle belongs to the
// installer (a relaunch replaces the remote process, and with it every workspace
// on that machine), so a child's cwd, project instructions and skills must not
// live on one. Home is a choice WITHIN this set; with it empty and no rule naming
// a home, the child starts with none — which is the direction that fails safely.
//
// Narrowing, so a store that cannot be read leaves the set alone
// (isInstalledExecutor reads an error as "no row"): dropping every executor on a
// hiccup would leave every spawn with no home.
func (c *Controller) withoutInstalled(reach []executors.Executor) []executors.Executor {
	if c.install == nil || c.install.store == nil {
		return reach
	}
	kept := reach[:0:0]
	for _, e := range reach {
		if c.isInstalledExecutor(e.ID) {
			continue
		}
		kept = append(kept, e)
	}
	return kept
}

type workdirHit struct {
	execID, wsID string
	cl           tools.ExecutorClient
}

// Scan through strict provisions so an older executor can still answer. A
// single shared deadline bounds every probe, irrespective of the set size.
func scanSpawnWorkdir(ctx context.Context, binder executorBinder, candidates []executors.Executor) ([]workdirHit, error) {
	ctx, cancel := context.WithTimeout(ctx, homeProbeTimeout)
	defer cancel()
	type answer struct {
		hit workdirHit
		err error
	}
	answers := make([]answer, len(candidates))
	var wg sync.WaitGroup
	for i, e := range candidates {
		if len(candidates) > 1 && isSandboxRow(e) {
			// A sandbox's configured workdir is not evidence about a host cwd.
			continue
		}
		wg.Go(func() {
			ws, _, cl, err := binder.ProbeOn(ctx, e.ID)
			if err == nil && ws == "" {
				err = errors.New("provision returned no workspace")
			}
			answers[i] = answer{workdirHit{e.ID, ws, cl}, err}
		})
	}
	wg.Wait()
	var hits []workdirHit
	var missing error
	for _, a := range answers {
		id := a.hit.execID
		switch {
		case id == "":
		case a.err == nil:
			hits = append(hits, a.hit)
		case connect.CodeOf(a.err) == connect.CodeInvalidArgument:
			if missing == nil {
				missing = fmt.Errorf("workspace on executor %s: %w", binder.DisplayName(id), a.err)
			}
		}
	}
	if len(hits) > 0 {
		return hits, nil
	}
	return nil, missing
}

// persistedHome is the home executor a child's OWN record carries: the
// rafiki/home-executor label, or — for a child that predates that label, or one
// that started unbound and bound lazily — rafiki/executor, which NoteBinding
// writes only for the HOME binding.
//
// It is what tells a RESUMED home from a caller's declaration when a request
// arrives with HomeExecutor set, and it is the durable answer a resume must
// reproduce. The binder's Home is the same first label; this reads the record
// directly because the fallback label is not part of the binder's contract.
func (c *Controller) persistedHome(childID string) string {
	if c == nil || c.st == nil || childID == "" {
		return ""
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return ""
	}
	return persistedHomeLabel(snap.Labels)
}

// persistedHomeLabel is the one reading of a child's own labels for its home:
// rafiki/home-executor, else rafiki/executor. The resume path and the resolver's
// persisted-home check share it, so the value a resume CARRIES cannot disagree
// with the value that tells the resolver it is persisted.
func persistedHomeLabel(labels map[string]string) string {
	if home := labels[homeExecutorLabel]; home != "" {
		return home
	}
	return labels["rafiki/executor"]
}

// bindHome provisions the selected workspace. A missing directory enters
// fallback; invalid inputs are refused, and transport failures leave it unbound.
func (c *Controller) bindHome(ctx context.Context, be *boundExecutor, homeID string) (homeBound bool, cause, refuseErr error) {
	_, err := be.clientFor(ctx, homeID)
	switch {
	case err == nil:
		return true, nil, nil
	case connect.CodeOf(err) == connect.CodeInvalidArgument:
		return false, nil, err
	default:
		return false, err, nil
	}
}

// adopt retains a strict probe workspace as the home or project source.
// Both use the normal publication guard, and only a home writes labels.
func (b *boundExecutor) adopt(execID, wsID string, cl tools.ExecutorClient, home bool) error {
	if execID == "" || wsID == "" {
		return errors.New("adopt: a home binding needs an executor id and a workspace id")
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.releaseAsync(context.Background(), execID, wsID)
		return errChildExited
	}
	if cur := b.bindings[execID]; cur != nil {
		// Another caller already owns this executor — the probe ran while
		// something else was binding. Its workspace wins, and the probed one is
		// redundant. (At spawn this is unreachable: a fresh boundExecutor has no
		// bindings and nothing else runs before the child starts.)
		b.mu.Unlock()
		b.releaseAsync(context.Background(), execID, wsID)
		return nil
	}
	bd := &binding{ready: make(chan struct{})}
	b.bindings[execID] = bd
	b.mu.Unlock()

	if !home {
		perr := b.publishWorkspace(context.Background(), bd, execID, wsID, cl, false)
		if perr != nil {
			b.failFirstProvision(bd, execID, perr)
			return perr
		}
		close(bd.ready)
		return nil
	}
	perr := b.withHomeTransition(context.Background(), homeWaitNone, func(bool) error {
		if perr := b.publishWorkspace(context.Background(), bd, execID, wsID, cl, true); perr != nil {
			return perr
		}
		// The adoption claims the home right after this returns (setHome), so
		// its label write is claim-pending and is never judged against the home.
		b.noteHomeBinding(bd, execID, wsID, true)
		return nil
	})
	if perr != nil {
		b.failFirstProvision(bd, execID, perr)
		return perr
	}

	b.setHome(execID)
	close(bd.ready)
	return nil
}

// noteHomeExecutor records the child's home executor at spawn, where the
// child's record may not exist yet.
//
// It goes through the same store-then-stash path NoteBinding and markUnbound
// use, and it NEVER rewrites a different home: the persisted label is the
// authority a resumed child comes back to, so a resolver that changed its mind
// (or a second resolution racing the first) must not move the child's home on
// disk behind its back.
func (c *Controller) noteHomeExecutor(childID, execID string) {
	if execID == "" {
		return
	}
	if snap, ok := c.st.Get(childID); ok {
		if cur := snap.Labels[homeExecutorLabel]; cur != "" && cur != execID {
			return
		}
	}
	_, err := c.st.SetLabels(childID, map[string]string{homeExecutorLabel: execID}, nil)
	switch {
	case err == nil:
		return
	case !errors.Is(err, childstore.ErrNotFound):
		slog.Warn("could not record the child's home executor",
			"child", childID, "executor", shortID(execID), "error", err)
		return
	}

	// The child record does not exist yet. Stash for Spawn.
	c.wsLabelsMu.Lock()
	defer c.wsLabelsMu.Unlock()
	if c.wsLabels == nil {
		c.wsLabels = make(map[string]workspaceLabels)
	}
	wl := c.wsLabels[childID]
	if wl.homeExecutorID == "" || wl.homeExecutorID == execID {
		wl.homeExecutorID = execID
	}
	c.wsLabels[childID] = wl
}

// homeServedTools returns the tool set homeID serves, or nil when unknown.
//
// A connected home answers for itself and its answer is remembered for the
// child's row. An offline home is answered from the stored set, because nil
// means "do not filter": the child would be offered workspace tools its home
// does not serve, and the changed tools[] would discard its prompt cache. A set
// stored for another executor says nothing about this one.
func (c *Controller) homeServedTools(be *boundExecutor, homeID string) []string {
	if homeID == "" {
		return nil
	}
	live := c.executorToolsFor(homeID)
	be.mu.Lock()
	defer be.mu.Unlock()
	if live != nil {
		be.homeTools = (&childstore.HomeExecutorTools{Executor: homeID, Tools: live}).Copy()
		return live
	}
	if be.homeTools != nil && be.homeTools.Executor == homeID {
		return be.homeTools.Tools
	}
	return nil
}

// launchedHomeTools is the served set to persist with childID's row, or stored
// when this launch made no binding.
func (c *Controller) launchedHomeTools(childID string, stored *childstore.HomeExecutorTools) *childstore.HomeExecutorTools {
	be := c.boundExecutorFor(childID)
	if be == nil {
		return stored
	}
	be.mu.Lock()
	defer be.mu.Unlock()
	if be.homeTools == nil {
		return stored
	}
	return be.homeTools.Copy()
}

// homeInfo reads project context from the verified source, which may differ
// from the home that owns workspace labels and tool capabilities.
func (c *Controller) homeInfo(ctx context.Context, req protocol.SpawnRequest, owner executorOwner, be *boundExecutor, homeID string, homeBound bool, bindErr error, reach []executors.Executor) spawnHomeInfo {
	var info spawnHomeInfo
	switch {
	case homeID != "" && !homeBound:
		w := fmt.Sprintf(homeNotConnectedWarning, be.binder.DisplayName(homeID))
		if bindErr != nil {
			w += fmt.Sprintf(" (bind error: %v)", bindErr)
		}
		info.Warnings = append(info.Warnings, w)
	}
	// The resolver names no home when the persisted one is offline; the request
	// still carries it.
	toolsHome := homeID
	if toolsHome == "" {
		toolsHome = req.HomeExecutor
	}
	info.ExecutorTools = c.homeServedTools(be, toolsHome)
	if be.projectSource() == "" && homeBound {
		be.preferProjectSource(homeID, "")
	}
	if id := be.projectSource(); id != "" {
		project, pcErr := be.loadSpawnProject(ctx)
		if pcErr != nil {
			slog.Warn("project context unavailable", "child", be.childID, "executor", id, "error", pcErr)
			info.Warnings = append(info.Warnings, fmt.Sprintf("project instructions unavailable on %s: %v", be.binder.DisplayName(id), pcErr))
		} else {
			info.Project = project
			if be.hasRestoredProject() {
				remote, err := callProject(ctx, be, func(ctx context.Context, cl tools.ExecutorClient) ([]skills.SkillMeta, error) {
					if pending, ok := cl.(interface{ PendingWorkdir() bool }); ok && pending.PendingWorkdir() {
						return nil, nil
					}
					return fetchProjectSkills(ctx, cl)
				})
				if err != nil {
					slog.Warn("project skills unavailable", "child", be.childID, "executor", id, "error", err)
				}
				be.projectMu.Lock()
				be.projectSkills = remote
				be.projectMu.Unlock()
			}
			info.ProjectSkills, _ = be.ProjectSkills(ctx)
		}
	}

	// The "Your machine" block comes from the executor's ROW, never from the
	// executor's own account of itself.
	//
	// A request that CARRIED a home never falls back to another machine: an
	// unreachable persisted home must leave the child with no block, not a block
	// naming the one executor that happened to still be there — that machine is
	// not where its cwd and CLAUDE.md came from, and the prompt would repeat the
	// lie for the child's whole life.
	//
	// With no carried home, the first reachable candidate is kept only when
	// there is exactly one. A fresh spawn cannot reach that branch (the resolver
	// names a home for every single-reachable set), so it is a guard for a
	// resolver that one day returns no home there.
	var row executors.Executor
	switch {
	case homeID != "":
		row, _ = c.executorRow(homeID)
	case req.HomeExecutor == "" && len(reach) == 1:
		childID := ""
		if be != nil {
			childID = be.childID
		}
		if chosen, cErr := c.chooseExecutorCandidate(req, owner, childID); cErr == nil {
			row = chosen
		}
	}
	if row.ID != "" {
		wsInfo := workspaceInfoFromRow(row)
		wsInfo.ExecutorName = row.Labels["machine"]
		info.Workspace = wsInfo
	}
	return info
}

// spawnHomeInfo is homeInfo's result.
type spawnHomeInfo struct {
	Project       string
	ProjectSkills []skills.SkillMeta
	ExecutorTools []string
	Workspace     *fundi.WorkspaceInfo
	Warnings      []string
}

// unboundWarnings explains a spawn that starts with no bound workspace. With an
// empty reach — or one that could not be read at all — the diagnostic is
// selection's own per-candidate report, which is also what the child's
// workspace tools will fail with until an executor connects. With a non-empty
// reach the resolver has already said why it named no home, and a second
// warning would only repeat it in vaguer words.
func (c *Controller) unboundWarnings(be *boundExecutor, reach []executors.Executor, reachErr error) []string {
	if len(reach) > 0 && reachErr == nil {
		return nil
	}
	diag := ""
	switch {
	case reachErr != nil:
		diag = reachErr.Error()
	default:
		if _, cerr := be.binder.ChooseFor(be.childID); cerr != nil {
			diag = cerr.Error()
		}
	}
	if diag == "" {
		return []string{noHomeWarning}
	}
	return []string{unboundWarningPrefix + diag}
}

// projectFactsOn uses the captured project source. Unlike
// callProject it must not re-provision a lost workspace: a replacement on a
// non-home executor could point at its root rather than at the child's cwd.
func (b *boundExecutor) projectFactsOn(ctx context.Context, id, verifiedWorkspace string) (projectctx.Facts, error) {
	if id == "" {
		return projectctx.Facts{}, errNoProjectExecutor
	}
	// The binding was admitted at spawn; don't do another discovery or
	// sandbox ownership lookup on the facts RPC's deadline.
	b.mu.Lock()
	var cl tools.ExecutorClient
	if bd := b.bindings[id]; bd != nil && (bd.cwd || (verifiedWorkspace != "" && bd.wsID == verifiedWorkspace)) {
		cl = bd.cl
	}
	b.mu.Unlock()
	// Legacy pending bindings point at actual root workspaces. They cannot
	// enforce the executor-side pending guard because no pending cwd was sent.
	if legacy, ok := cl.(interface{ LegacyWorkdir() string }); ok && legacy.LegacyWorkdir() != "" {
		return projectctx.Facts{}, errNoProjectExecutor
	}
	return fetchProjectFacts(ctx, cl)
}
