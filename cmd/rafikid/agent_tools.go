// SPDX-License-Identifier: Apache-2.0

package main

// Answering ListAgentTools: what one agent's built-in tools, MCP servers and
// skills are, and what they could be. The listing reads the agent's stored row
// and the same sources its launch reads, so what it reports active is what the
// launch applies; it starts nothing, wakes nothing and stores nothing, apart
// from a refresh saving the tool lists it read.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/skills"
)

const (
	// agentToolRefreshTimeout bounds one ListAgentTools refresh: every server
	// connects in parallel inside it, and a server that has not answered by
	// then reports an error and keeps its saved list.
	agentToolRefreshTimeout = 10 * time.Second

	// pymodulesSkillDescription is the dynamic python-modules skill's
	// description, the one agent_runtime.go advertises for the same skill.
	pymodulesSkillDescription = "List your saved reusable Python modules (see pymodule_put, pymodule_get, pymodule_run, pymodule_delete)."
)

// ListAgentTools answers what childID's tools, MCP servers and skills could be.
// A fundi agent gets all three sections; a claude agent gets its rafiki MCP
// servers and their chosen list alone, because its own tools are Claude Code's
// and ListClaudeTools answers those. A script or native agent is refused, and
// an exited agent is answered from the row it exited with. No model is called.
func (c *Controller) ListAgentTools(ctx context.Context, childID string, refresh bool) (*rafikiv1.ListAgentToolsResponse, error) {
	snap, ok := c.st.Get(childID)
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound,
			fmt.Errorf("child %s is not a child of this daemon", childID))
	}
	fundiAgent := !snap.Native && isFundiKind(snap.Kind)
	claudeAgent := !snap.Native && snap.Kind == protocol.KindClaude
	if !fundiAgent && !claudeAgent {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("child %s is a %s agent; only a fundi or claude agent has tools to list", childID, agentToolKindName(snap)),
		}
	}

	scrub := c.scrubOwnerFunc(snap.OwnerUserID)
	// Each section's selection in force is read ONCE and decides both the chosen
	// list and which entries are active, so the two cannot disagree. The MCP
	// side resolves every server the owner has regardless of that chain, which
	// decides the active flags and which servers a chosen list may name.
	flags, flagsOK := c.agentToolLaunchFlags(snap)
	chosenTools := agentToolToolsInForce(snap, flags, flagsOK)
	chosenSkills := agentToolSkillsInForce(snap, flags, flagsOK, c.agentToolModelDefaults(snap))
	scope := c.mcpScopeForRow(snap)
	chain := c.mcpScopeWithModelDefault(scope, agentToolModel(snap)).Chain

	servers, warnings := c.agentToolServers(ctx, scope, chain, scrub, refresh)
	if outage, found := agentToolDefinitionsOutage(warnings); found {
		// The owner's definitions are servers the agent may reach and servers the
		// listing must show. Answering without them reports a server set the
		// agent does not have, and a chosen list sent back would remove them.
		return nil, &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: scrub(outage)}
	}
	resp := &rafikiv1.ListAgentToolsResponse{
		Servers:          servers,
		ChosenMcpServers: agentToolChosenMCPServers(snap, chain, servers),
	}
	if !fundiAgent {
		return resp, nil
	}
	resp.Tools = agentToolBuiltins(chosenTools, scrub)
	resp.ChosenTools = agentToolChosenList(chosenTools)
	resp.Skills = c.agentToolSkills(ctx, snap, chosenSkills, scrub)
	resp.ChosenSkills = agentToolChosenList(chosenSkills)
	return resp, nil
}

// agentToolKindName is the kind a refusal names: a native subagent has no kind
// of its own to report, and a legacy empty kind is the fundi default.
func agentToolKindName(snap childstore.Snapshot) string {
	switch {
	case snap.Native:
		return "native"
	case snap.Kind == "":
		return protocol.KindFundi
	default:
		return snap.Kind
	}
}

// agentToolModel is the model string a declaration's defaults are resolved for,
// read the way the child's launch reads it: a fundi child's model id carries
// its provider (resumeRequestFromSnapshot rejoins the two stored halves), while
// a claude child's launch resolves the declaration from the stored model alone.
func agentToolModel(snap childstore.Snapshot) string {
	if !snap.Native && isFundiKind(snap.Kind) {
		return joinModel(snap.Provider, snap.Model)
	}
	return snap.Model
}

// agentToolModelDefaults is the model declaration's defaults for this child. A
// declaration narrows an unedited agent at every launch without being stored on
// its row, so the listing applies it too: an excluded skill or server is not
// active, and the chosen list is the narrowed names rather than ["all"], which
// sent back would replace the default and widen the agent.
func (c *Controller) agentToolModelDefaults(snap childstore.Snapshot) modelDefaults {
	defaults, _ := resolveModelDefaults(providersOrDefault(c.providers), agentToolModel(snap))
	return defaults
}

// agentToolLaunchFlags is the launch's own reading of a fundi child's row: the
// argv buildAgentArgv emits, parsed back with parseAgentFlags, so the flags
// extra_args appends last win here exactly as they do at launch (--tools,
// --no-builtin-tools, --skills, --no-skills). ok is false for a claude child,
// whose launch is an argv of its own, and for a row whose argv does not parse;
// the caller then reads the stored fields alone.
func (c *Controller) agentToolLaunchFlags(snap childstore.Snapshot) (agentFlags, bool) {
	if snap.Native || !isFundiKind(snap.Kind) {
		return agentFlags{}, false
	}
	argv := appendDaemonRef(buildAgentArgv(resumeRequestFromSnapshot(snap, ""), snap.ChildID, c.stateDir), snap.ChildID)
	flags, err := parseAgentFlags(argv[1:])
	if err != nil {
		return agentFlags{}, false
	}
	return flags, true
}

// agentToolToolsInForce is the tools selection in force, in the form the
// operator sees chosen: an operator's edit as stored, else the spawn's own
// allowlist with extra_args applied last. ["all"] is every tool, an empty list
// is none, and any other list is the exact canonical tool names.
func agentToolToolsInForce(snap childstore.Snapshot, flags agentFlags, flagsOK bool) []string {
	if snap.ToolSet != nil {
		return copySetList(snap.ToolSet)
	}
	list := snap.Tools
	off := snap.NoTools || snap.NoBuiltinTools
	if flagsOK {
		list = splitComma(flags.tools)
		off = flags.noBuiltinTools
	}
	if off {
		return nil
	}
	if len(list) == 0 {
		return []string{selectionAll}
	}
	list = agentToolDropAll(list)
	if len(list) == 0 {
		return nil
	}
	return dedupeStrings(tools.CanonicalNames(list))
}

// agentToolDropAll removes a literal "all" entry from an unedited allowlist. The
// runtime matches names only, so a spawn or a declaration that says "all" keeps
// nothing; the listing has to report none rather than everything, which sent
// back would widen the agent. An emptied list stays none.
func agentToolDropAll(list []string) []string {
	out := make([]string, 0, len(list))
	for _, name := range list {
		if name == selectionAll {
			continue
		}
		out = append(out, name)
	}
	return out
}

// agentToolSkillsInForce is the skills selection in force, in the same form as
// agentToolToolsInForce: an edit as stored, else the launch's own list with
// extra_args applied last, and the model declaration's skills default where the
// spawn named none and did not disable them (resolveAllowlistOption, the
// runtime's own rule).
func agentToolSkillsInForce(snap childstore.Snapshot, flags agentFlags, flagsOK bool, defaults modelDefaults) []string {
	if snap.SkillSet != nil {
		return copySetList(snap.SkillSet)
	}
	value, off := "", snap.NoSkills
	if flagsOK {
		value, off = flags.skills, flags.noSkills
	} else if len(snap.Skills) > 0 {
		value = strings.Join(snap.Skills, ",")
	}
	value, off = resolveAllowlistOption(value, off, defaults.Skills)
	if off {
		return nil
	}
	if value == "" || value == "*" {
		return []string{selectionAll}
	}
	list := agentToolDropAll(splitComma(value))
	if len(list) == 0 {
		return nil
	}
	return dedupeStrings(list)
}

// agentToolChosenKeeps reports whether a chosen list keeps a name: the single
// entry "all" keeps every name, an empty list is none, and any other list is
// exactly the names it holds.
func agentToolChosenKeeps(chosen []string, name string) bool {
	return isSelectionAll(chosen) || slices.Contains(chosen, name)
}

// agentToolChosenMCPServers is the MCP server list an operator sees chosen. A
// stored edit is returned exactly as it is, so sending it back changes nothing,
// and names that no longer exist stay. An unedited chain of one set is returned
// as it is. A chain of several sets, which is what a model declaration's default
// makes of one, is collapsed to what they allow together: whole servers by
// name, and one <server>/<tool> per tool of a server the chain keeps only in
// part. A server's tools are the ones the listing holds, so a partial server
// whose tools are not known keeps only the chain's own patterns that every set
// allows: a pattern another set does not cover is omitted, because sending the
// list back would widen the agent.
func agentToolChosenMCPServers(snap childstore.Snapshot, chain [][]string, servers []*rafikiv1.AgentMcpServer) *rafikiv1.StringList {
	if snap.MCPServerSet != nil {
		return agentToolChosenList(snap.MCPServerSet)
	}
	switch len(chain) {
	case 0:
		return agentToolChosenList(nil)
	case 1:
		return agentToolChosenList(chain[0])
	}
	if agentToolChainIsAll(chain) {
		return agentToolChosenList([]string{selectionAll})
	}
	out := make([]string, 0, len(servers))
	for _, srv := range servers {
		name := srv.GetName()
		if !mcpdefs.ChainAllowsServer(chain, name) {
			continue
		}
		filter := mcpdefs.ChainToolFilter(chain, name)
		if filter == nil {
			out = append(out, name)
			continue
		}
		if !srv.GetListed() {
			out = append(out, agentToolPartialPatterns(chain, name)...)
			continue
		}
		for _, t := range srv.GetTools() {
			if filter(t.GetName()) {
				out = append(out, name+"/"+t.GetName())
			}
		}
	}
	return agentToolChosenList(out)
}

// agentToolChainIsAll reports whether every set allows every server whole, which
// is "nothing limits it" written as a chain of several sets.
func agentToolChainIsAll(chain [][]string) bool {
	if len(chain) == 0 {
		return false
	}
	for _, set := range chain {
		// "all" matches every name, so a set holding it allows every server
		// whole. "*" is the legacy spelling of the same thing, and only stands
		// for everything on its own.
		if slices.Contains(set, selectionAll) || (len(set) == 1 && set[0] == "*") {
			continue
		}
		return false
	}
	return true
}

// agentToolPartialPatterns returns the chain's own <server>/<tool> entries for
// one server, deduplicated, for a server whose tools are not known: those
// patterns are the tools a list sent back has to permit. A chain of several
// sets keeps a pattern only when every other set allows every tool it matches:
// a pattern that reaches past another set is omitted rather than reported,
// because sending the list back would widen the agent.
func agentToolPartialPatterns(chain [][]string, server string) []string {
	allowances := make([]agentToolServerAllowance, 0, len(chain))
	for _, set := range chain {
		allowances = append(allowances, agentToolSetAllows(set, server))
	}
	var out []string
	for setIndex, set := range chain {
		for _, p := range set {
			patternServer, toolPattern := mcpdefs.SplitPattern(p)
			if toolPattern == "" || !secrets.Match(patternServer, server) {
				continue
			}
			if !agentToolEveryOtherSetAllows(allowances, setIndex, toolPattern) {
				continue
			}
			entry := server + "/" + toolPattern
			if !slices.Contains(out, entry) {
				out = append(out, entry)
			}
		}
	}
	return out
}

// agentToolServerAllowance is one set's reading of a server: whole when the
// set names the server outright (every tool of it allowed), and otherwise the
// tool patterns of the <server>/<tool> entries naming it.
type agentToolServerAllowance struct {
	whole bool
	tools []string
}

// agentToolSetAllows reads one set the way mcpdefs.ChainToolFilter does: an
// entry that matches the server name outright allows every tool of it, and an
// entry of the <server>/<tool> form allows the tools its tool pattern matches.
func agentToolSetAllows(set []string, server string) agentToolServerAllowance {
	var a agentToolServerAllowance
	for _, p := range set {
		if secrets.Match(p, server) {
			return agentToolServerAllowance{whole: true}
		}
		patternServer, toolPattern := mcpdefs.SplitPattern(p)
		if toolPattern == "" || !secrets.Match(patternServer, server) {
			continue
		}
		a.tools = append(a.tools, toolPattern)
	}
	return a
}

// agentToolEveryOtherSetAllows reports whether every set of the chain except
// the one the pattern came from permits every tool the pattern matches.
func agentToolEveryOtherSetAllows(allowances []agentToolServerAllowance, own int, toolPattern string) bool {
	for i, a := range allowances {
		if i == own || a.whole {
			continue
		}
		if !agentToolAllowanceCovers(a, toolPattern) {
			return false
		}
	}
	return true
}

// agentToolAllowanceCovers reports whether one set's tool patterns cover
// everything toolPattern matches. A set that names the server whole covers
// everything, "all" and "*" cover every pattern, and two equal patterns cover
// each other. A pattern with no wildcard is covered when an entry matches that
// exact name. A wildcard pattern no entry repeats is not provably contained in
// another set, so it is not covered: the listing omits it rather than risk
// widening the agent when the list is sent back.
func agentToolAllowanceCovers(a agentToolServerAllowance, toolPattern string) bool {
	if a.whole {
		return true
	}
	for _, q := range a.tools {
		if q == toolPattern || q == "*" || q == secrets.LiteralPattern {
			return true
		}
		if toolPattern != secrets.LiteralPattern && !strings.ContainsAny(toolPattern, "*?") && secrets.Match(q, toolPattern) {
			return true
		}
	}
	return false
}

// agentToolChosenList wraps a chosen list for the wire. The list is always
// present: an unset nil becomes a present empty list, which is "none".
func agentToolChosenList(list []string) *rafikiv1.StringList {
	return &rafikiv1.StringList{Items: append([]string{}, list...)}
}

// agentToolBuiltins lists every built-in tool a fundi agent could have, in the
// order ListBuiltinTools uses, each marked with whether the tools selection in
// force keeps it.
func agentToolBuiltins(chosenTools []string, scrub func(string) string) []*rafikiv1.AgentTool {
	entries := builtinToolEntries(tools.DefaultBlueprint.All(), scrub)
	out := make([]*rafikiv1.AgentTool, 0, len(entries))
	for _, e := range entries {
		out = append(out, &rafikiv1.AgentTool{
			Name:        e.Name,
			Description: e.Description,
			Bytes:       e.Bytes,
			Active:      agentToolChosenKeeps(chosenTools, e.Name),
		})
	}
	return out
}

// agentToolServerListing is one resolved server on its way into the listing: the
// tool list its cache holds, and what a refresh read.
type agentToolServerListing struct {
	server tools.MCPServer

	saved   []tools.MCPTool
	savedAt time.Time
	savedOK bool

	refreshed  []tools.MCPTool
	refreshAt  time.Time
	refreshOK  bool
	refreshErr string
}

// agentToolServers resolves every MCP server the owner has, whatever the agent's
// chain allows, with the tools each server's saved list holds. Showing a server
// the agent cannot reach yet is the point: it is what an operator adds. The
// resolution's warnings are returned, because a definitions store outage among
// them means this server set is missing the owner's definitions.
func (c *Controller) agentToolServers(ctx context.Context, scope mcpScope, chain [][]string, scrub func(string) string, refresh bool) ([]*rafikiv1.AgentMcpServer, []string) {
	// Resolved as mcpServersFor resolves any launch, but with the chain that
	// allows every server: the chain in force is applied to the active flags
	// only, never to what the listing shows.
	scope.Chain = [][]string{{selectionAll}}
	// mcpServersFor remembers each resolution for the child so a definitions
	// store outage can answer it again. This one resolved with the chain "all",
	// so the child's own remembered resolution is put back as it was found.
	prev, hadPrev := c.lastMCPServers(scope.Identity.ChildID)
	servers, warnings := c.mcpServersFor(ctx, scope, nil)
	if hadPrev {
		c.rememberMCPServers(scope.Identity.ChildID, prev)
	} else {
		c.forgetMCPServers(scope.Identity.ChildID)
	}
	if len(warnings) > 0 {
		slog.Debug("agent tool listing: MCP resolution warnings", "child", scope.Identity.ChildID, "warnings", warnings)
	}

	cached := c.agentToolSavedTools(ctx, scope.Identity.Owner)
	listings := make([]agentToolServerListing, 0, len(servers))
	for _, srv := range servers {
		listing := agentToolServerListing{server: srv}
		listing.saved, listing.savedAt, listing.savedOK = agentToolSavedList(cached[srv.Name], srv.Digest)
		listings = append(listings, listing)
	}
	if refresh {
		c.refreshAgentToolServers(ctx, listings, scrub)
	}
	out := make([]*rafikiv1.AgentMcpServer, 0, len(listings))
	for i := range listings {
		out = append(out, listings[i].response(chain, scrub))
	}
	return out, warnings
}

// agentToolDefinitionsOutage is the warning mcpServersFor adds when the owner's
// MCP definitions could not be read, and whether there is one.
func agentToolDefinitionsOutage(warnings []string) (string, bool) {
	if !mcpResolutionDefinitionsUnavailable(warnings) {
		return "", false
	}
	for _, w := range warnings {
		if strings.HasPrefix(w, mcpDefinitionsUnavailablePrefix) {
			return w, true
		}
	}
	return mcpDefinitionsUnavailablePrefix, true
}

// response renders one server: what its saved list holds, what a refresh read,
// what a refresh failed to read, and which of its tools the chain keeps.
func (l agentToolServerListing) response(chain [][]string, scrub func(string) string) *rafikiv1.AgentMcpServer {
	out := &rafikiv1.AgentMcpServer{Name: l.server.Name}
	listed, listedAt := l.saved, l.savedAt
	switch {
	case l.refreshOK:
		listed, listedAt = l.refreshed, l.refreshAt
	case l.refreshErr != "":
		// A failed refresh keeps the saved list and says why it failed.
		out.Error = scrub(l.refreshErr)
	}
	if l.refreshOK || l.savedOK {
		out.Listed = true
		if !listedAt.IsZero() {
			out.ListedAt = timestamppb.New(listedAt)
		}
		out.Tools = agentToolMCPTools(l.server.Name, listed, chain, scrub)
	}
	if out.Listed {
		// A server whose tools are known is active when the chain keeps at
		// least one of them.
		for _, t := range out.Tools {
			if t.GetActive() {
				out.Active = true
				break
			}
		}
		return out
	}
	// No tools are known, so the whole server is what the chain admits or not.
	out.Active = mcpdefs.ChainAllowsServer(chain, l.server.Name)
	return out
}

// agentToolMCPTools is one server's tools as the listing reports them, named as
// the server spells them and sorted by name.
func agentToolMCPTools(server string, list []tools.MCPTool, chain [][]string, scrub func(string) string) []*rafikiv1.AgentTool {
	allowed := mcpdefs.ChainAllowsServer(chain, server)
	filter := mcpdefs.ChainToolFilter(chain, server)
	out := make([]*rafikiv1.AgentTool, 0, len(list))
	for _, t := range list {
		description := scrub(t.Description)
		out = append(out, &rafikiv1.AgentTool{
			Name:        t.Name,
			Description: description,
			Bytes:       compactDefBytes(t.Name, description, t.InputSchema),
			Active:      allowed && (filter == nil || filter(t.Name)),
		})
	}
	slices.SortFunc(out, func(a, b *rafikiv1.AgentTool) int {
		return strings.Compare(a.GetName(), b.GetName())
	})
	return out
}

// agentToolSavedTools reads the owner's saved tool lists, keyed by server name.
// A daemon with no database, or a store that cannot be read, answers nil: the
// listing then reports the servers with no tools known.
func (c *Controller) agentToolSavedTools(ctx context.Context, ownerKey string) map[string]mcpdefsdb.CachedTools {
	store := c.mcpDefsStore()
	if store == nil {
		return nil
	}
	cached, err := store.ListTools(ctx, ownerKey)
	if err != nil {
		slog.Warn("agent tool listing: saved MCP tool lists unavailable", "error", err)
		return nil
	}
	return cached
}

// agentToolSavedList returns the tools one cache row holds, when the row still
// describes this server: a different digest is a different server, so a row
// saved for another configuration says nothing about this one.
func agentToolSavedList(ct mcpdefsdb.CachedTools, digest string) ([]tools.MCPTool, time.Time, bool) {
	if ct.Digest == "" || ct.Digest != digest {
		return nil, time.Time{}, false
	}
	var list []tools.MCPTool
	if err := json.Unmarshal(ct.Tools, &list); err != nil {
		return nil, time.Time{}, false
	}
	return list, ct.FetchedAt, true
}

// refreshAgentToolServers connects every resolved server in parallel, each within
// agentToolRefreshTimeout, and saves what it read into the owner's cache.
func (c *Controller) refreshAgentToolServers(ctx context.Context, listings []agentToolServerListing, scrub func(string) string) {
	var wg sync.WaitGroup
	for i := range listings {
		wg.Add(1)
		go func(l *agentToolServerListing) {
			defer wg.Done()
			l.refreshed, l.refreshAt, l.refreshOK, l.refreshErr = c.refreshAgentToolServer(ctx, l.server, scrub)
		}(&listings[i])
	}
	wg.Wait()
}

// refreshAgentToolServer lists one server's tools over a connection of its own,
// which is always closed. The client loads nothing: a server that cannot be
// reached has to report why rather than quietly answer with its saved list,
// which the caller keeps either way.
func (c *Controller) refreshAgentToolServer(ctx context.Context, server tools.MCPServer, scrub func(string) string) ([]tools.MCPTool, time.Time, bool, string) {
	rctx, cancel := context.WithTimeout(ctx, agentToolRefreshTimeout)
	defer cancel()
	fresh := server
	fresh.Load = nil
	client := tools.NewMCPClient(fresh, scrub)
	defer client.Close()
	listed, live, err := client.Tools(rctx)
	if err != nil || !live {
		return nil, time.Time{}, false, agentToolRefreshErrorText(scrub, err, rctx)
	}
	return listed, time.Now(), true, ""
}

// agentToolRefreshErrorText is what a failed refresh reports, through the
// owner's scrubber: the connection's own words, or the budget running out.
func agentToolRefreshErrorText(scrub func(string) string, err error, rctx context.Context) string {
	if errors.Is(err, context.DeadlineExceeded) || (err == nil && errors.Is(rctx.Err(), context.DeadlineExceeded)) {
		return fmt.Sprintf("no answer within %s", agentToolRefreshTimeout)
	}
	if err == nil {
		return "no tool list was read"
	}
	return scrub(err.Error())
}

// agentToolSkills lists the skills the agent could have, from the same sources a
// selection's skill names are checked against (availableSkillNames), folded the
// way the runtime folds them so the list is the inventory the agent's prompt
// shows. Each skill is marked with whether the skills selection in force keeps
// it.
func (c *Controller) agentToolSkills(ctx context.Context, snap childstore.Snapshot, chosenSkills []string, scrub func(string) string) []*rafikiv1.AgentSkill {
	metas := c.agentToolSkillMetas(ctx, snap)
	out := make([]*rafikiv1.AgentSkill, 0, len(metas))
	for _, meta := range metas {
		name := meta.QualifiedName()
		out = append(out, &rafikiv1.AgentSkill{
			Name:        name,
			Description: scrub(meta.Description),
			Active:      agentToolChosenKeeps(chosenSkills, name),
		})
	}
	return out
}

// agentToolSkillMetas reads every skill tier the child's launch reads. A tier
// that cannot be read is skipped with a warning rather than refusing the
// listing, the way a selection's skill-name check skips it.
func (c *Controller) agentToolSkillMetas(ctx context.Context, snap childstore.Snapshot) []skills.SkillMeta {
	return fundi.FoldSkills(c.agentToolInlineSkills(ctx, snap), c.agentToolDirSkills(snap), c.agentToolProjectSkills(ctx, snap))
}

// agentToolInlineSkills is the database tier: the owner's stored skills as
// skills.Resolve folds them, plus the dynamic python-modules skill when the
// daemon has a pymodule store.
func (c *Controller) agentToolInlineSkills(ctx context.Context, snap childstore.Snapshot) []skills.SkillMeta {
	var out []skills.SkillMeta
	if c.skillStore != nil {
		sctx, cancel := context.WithTimeout(ctx, skillLookupTimeout)
		rows, err := c.skillStore.List(sctx, false)
		cancel()
		if err != nil {
			slog.Warn("agent tool listing: stored skills unreadable", "child", snap.ChildID, "error", err)
		} else {
			for _, rec := range skills.Resolve(rows, snap.OwnerUserID) {
				out = append(out, rec.Meta())
			}
		}
	}
	if c.pymoduleStore != nil {
		out = append(out, skills.SkillMeta{
			Namespace:   skills.DefaultNamespace,
			Name:        "python-modules",
			Description: pymodulesSkillDescription,
			Dynamic:     true,
		})
	}
	return out
}

// agentToolDirSkills is the on-disk tier: the child's skill directories, the
// same list assembleSkillDirs builds for its launch.
func (c *Controller) agentToolDirSkills(snap childstore.Snapshot) []skills.SkillMeta {
	dirs := assembleSkillDirs(snap.Cwd, c.skillDirsForRow(snap), c.execPool != nil)
	discovered, err := skills.DiscoverSkills(dirs, nil)
	if err != nil {
		slog.Warn("agent tool listing: skill directories unreadable", "child", snap.ChildID, "error", err)
		return nil
	}
	return discovered
}

// agentToolProjectSkills is the workspace tier, read from the child's bound
// executor. An unbound child, or one whose project snapshot this daemon does
// not hold, contributes nothing: the workspace's skills are unknown here.
func (c *Controller) agentToolProjectSkills(ctx context.Context, snap childstore.Snapshot) []skills.SkillMeta {
	if c.execPool == nil {
		return nil
	}
	be := c.boundExecutorFor(snap.ChildID)
	if be == nil || be.workspaceProject() == nil {
		return nil
	}
	remote, err := be.ProjectSkills(ctx)
	if err != nil {
		slog.Warn("agent tool listing: workspace skills unreadable", "child", snap.ChildID, "error", err)
		return nil
	}
	if len(remote) == 0 && be.hasRestoredProject() {
		// A resumed binding carries the stored project snapshot, which has no
		// skill list, so an empty one here means unknown rather than none.
		return nil
	}
	return remote
}

// compactDefBytes is the size in bytes of one tool definition in the shape this
// daemon announces a tool to a model: the compact JSON of calltool.Def, the
// definition an added tool's notice carries, with HTML escaping off. A
// parameters value that is not a JSON object counts as {}, as the notice renders
// it, so the size never fails on a third-party schema.
func compactDefBytes(name, description string, parameters json.RawMessage) int64 {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	def := calltool.Def{Name: name, Description: description, Parameters: agentToolParametersObject(parameters)}
	if err := enc.Encode(def); err != nil {
		return 0
	}
	return int64(buf.Len() - 1) // Encode ends the definition with a newline.
}

// agentToolParametersObject is raw when it is a JSON object, and {} otherwise.
func agentToolParametersObject(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return json.RawMessage(`{}`)
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) != nil {
		return json.RawMessage(`{}`)
	}
	return trimmed
}
