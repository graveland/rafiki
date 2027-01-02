// SPDX-License-Identifier: Apache-2.0

package main

// Answering ListAgentTools: what one agent's built-in tools, MCP servers and
// skills are, and what they could be. The listing reads the agent's stored row
// and the same sources its launch reads; it starts nothing, wakes nothing and
// stores nothing, apart from a refresh saving the tool lists it read.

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
	// The chain in force is the one the child's own selection puts there: an
	// operator edit when one was stored, else the spawn's chain. The listing
	// resolves every server the owner has regardless of it, and only the active
	// flags follow it.
	chain := mcpChainForRow(snap)
	servers := c.agentToolServers(ctx, snap, chain, scrub, refresh)
	resp := &rafikiv1.ListAgentToolsResponse{
		Servers:          servers,
		ChosenMcpServers: agentToolChosenMCPServers(snap, chain, servers),
	}
	if !fundiAgent {
		return resp, nil
	}
	resp.Tools = agentToolBuiltins(snap, scrub)
	resp.ChosenTools = agentToolChosenTools(snap)
	resp.Skills = c.agentToolSkills(ctx, snap, scrub)
	resp.ChosenSkills = agentToolChosenSkills(snap)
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

// agentToolBuiltins lists every built-in tool a fundi agent could have, in the
// order ListBuiltinTools uses, each marked with whether the tools selection in
// force keeps it.
func agentToolBuiltins(snap childstore.Snapshot, scrub func(string) string) []*rafikiv1.AgentTool {
	entries := builtinToolEntries(tools.DefaultBlueprint.All(), scrub)
	out := make([]*rafikiv1.AgentTool, 0, len(entries))
	for _, e := range entries {
		out = append(out, &rafikiv1.AgentTool{
			Name:        e.Name,
			Description: e.Description,
			Bytes:       e.Bytes,
			Active:      agentToolKeepsTool(snap, e.Name),
		})
	}
	return out
}

// agentToolKeepsTool reports whether the tools selection in force keeps name: the
// operator's edit when one was stored, else the spawn's own allowlist.
func agentToolKeepsTool(snap childstore.Snapshot, name string) bool {
	if snap.ToolSet != nil {
		// An edit is the whole choice: ["all"] is every tool, an empty list is
		// none, and a list is exactly those names.
		return isSelectionAll(snap.ToolSet) || agentToolListNames(snap.ToolSet, name)
	}
	if snap.NoTools || snap.NoBuiltinTools {
		return false
	}
	if len(snap.Tools) == 0 {
		// A spawn that named no tools keeps every one of them.
		return true
	}
	return agentToolListNames(snap.Tools, name)
}

// agentToolListNames reports whether a tool list keeps name, reading each entry
// the way the runtime's allowlist does: an exact spelling, or the same tool
// under the fold its canonical blueprint name allows ("glob" keeps "Glob").
func agentToolListNames(list []string, name string) bool {
	for _, entry := range list {
		if entry == name {
			return true
		}
		if canonical, ok := tools.DefaultBlueprint.CanonicalName(entry); ok && canonical == name {
			return true
		}
	}
	return false
}

// agentToolChosenTools is the tools list an operator sees chosen. A stored edit
// is returned exactly as it is, so sending it back changes nothing. An unedited
// spawn is ["all"] when nothing limits it, none when it disabled its tools, and
// otherwise the exact names its allowlist keeps.
func agentToolChosenTools(snap childstore.Snapshot) *rafikiv1.StringList {
	if snap.ToolSet != nil {
		return agentToolChosenList(snap.ToolSet)
	}
	if snap.NoTools || snap.NoBuiltinTools {
		return agentToolChosenList(nil)
	}
	if len(snap.Tools) == 0 {
		return agentToolChosenList([]string{selectionAll})
	}
	return agentToolChosenList(dedupeStrings(tools.CanonicalNames(snap.Tools)))
}

// agentToolChosenSkills is the skills list an operator sees chosen, with the
// same rule as agentToolChosenTools: an edit as stored, else ["all"] unless
// something limits it.
func agentToolChosenSkills(snap childstore.Snapshot) *rafikiv1.StringList {
	if snap.SkillSet != nil {
		return agentToolChosenList(snap.SkillSet)
	}
	if snap.NoSkills {
		return agentToolChosenList(nil)
	}
	if len(snap.Skills) == 0 || (len(snap.Skills) == 1 && snap.Skills[0] == "*") {
		return agentToolChosenList([]string{selectionAll})
	}
	return agentToolChosenList(snap.Skills)
}

// agentToolChosenMCPServers is the MCP server list an operator sees chosen. A
// stored edit is returned exactly as it is, so sending it back changes nothing,
// and names that no longer exist stay. An unedited chain of one set is returned
// as it is. A chain of several sets is collapsed to what they allow together:
// whole servers by name, and one <server>/<tool> per tool of a server the chain
// keeps only in part. A server's tools are the ones the listing holds, so a
// partial server whose tools are not known keeps the chain's own patterns for it.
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
// patterns are the tools a list sent back has to permit.
func agentToolPartialPatterns(chain [][]string, server string) []string {
	var out []string
	for _, set := range chain {
		for _, p := range set {
			patternServer, toolPattern := mcpdefs.SplitPattern(p)
			if toolPattern == "" || !secrets.Match(patternServer, server) {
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

// agentToolChosenList wraps a chosen list for the wire. The list is always
// present: an unset nil becomes a present empty list, which is "none".
func agentToolChosenList(list []string) *rafikiv1.StringList {
	return &rafikiv1.StringList{Items: append([]string{}, list...)}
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
// the agent cannot reach yet is the point: it is what an operator adds.
func (c *Controller) agentToolServers(ctx context.Context, snap childstore.Snapshot, chain [][]string, scrub func(string) string, refresh bool) []*rafikiv1.AgentMcpServer {
	// Resolved as mcpServersFor resolves any launch, but with the chain that
	// allows every server: the chain in force is applied to the active flags
	// only, never to what the listing shows.
	scope := c.mcpScopeForRow(snap)
	scope.Chain = [][]string{{selectionAll}}
	// mcpServersFor remembers each resolution for the child so a definitions
	// store outage can answer it again. This one resolved with the chain "all",
	// so the child's own remembered resolution is put back as it was found.
	prev, hadPrev := c.lastMCPServers(snap.ChildID)
	servers, warnings := c.mcpServersFor(ctx, scope, nil)
	if hadPrev {
		c.rememberMCPServers(snap.ChildID, prev)
	} else {
		c.forgetMCPServers(snap.ChildID)
	}
	if len(warnings) > 0 {
		slog.Debug("agent tool listing: MCP resolution warnings", "child", snap.ChildID, "warnings", warnings)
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
	return out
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
// shows.
func (c *Controller) agentToolSkills(ctx context.Context, snap childstore.Snapshot, scrub func(string) string) []*rafikiv1.AgentSkill {
	metas := c.agentToolSkillMetas(ctx, snap)
	out := make([]*rafikiv1.AgentSkill, 0, len(metas))
	for _, meta := range metas {
		name := meta.QualifiedName()
		out = append(out, &rafikiv1.AgentSkill{
			Name:        name,
			Description: scrub(meta.Description),
			Active:      agentToolKeepsSkill(snap, name),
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

// agentToolKeepsSkill reports whether the skills selection in force keeps a
// qualified skill name: the operator's edit when one was stored, else the
// spawn's own list.
func agentToolKeepsSkill(snap childstore.Snapshot, qualified string) bool {
	if snap.SkillSet != nil {
		return isSelectionAll(snap.SkillSet) || slices.Contains(snap.SkillSet, qualified)
	}
	if snap.NoSkills {
		return false
	}
	if len(snap.Skills) == 0 {
		return true
	}
	if len(snap.Skills) == 1 && snap.Skills[0] == "*" {
		return true
	}
	return slices.Contains(snap.Skills, qualified)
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
