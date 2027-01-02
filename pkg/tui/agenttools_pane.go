// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// agentToolsPane is the modal checklist shown for a rafiki agent's tools: the
// MCP servers it reaches, its built-in tools and its skills. It opens from the
// settings form's Tools row (a fundi agent) and from its Rafiki MCP servers row
// (a claude agent, which reaches rafiki's servers through the gateway and has
// only that section). It shares the rows and the panel drawing with the Claude
// Code tool checklist (claudetools_pane.go).
//
// The listing is read from the daemon and can connect to every server when it
// refreshes, so the pane opens at once with the asking line and esc closes it
// while the call is in flight. Every list is tri-state: "all" is everything,
// an empty list is none, and any other list is the exact entries. The listing's
// chosen lists are what the pane starts from, so sending them back changes
// nothing.

// agentSelectionAll is the single entry that means every tool, MCP server or
// skill, the sentinel SetSettings and the daemon's chosen lists speak.
const agentSelectionAll = "all"

// agentToolsApplyLine is the fundi confirmation shown before a save: an edit
// reaches the running engine when the current turn ends (or at once when the
// agent is idle), and a removed tool's definition keeps using context until the
// next rebuild.
const agentToolsApplyLine = "Applies when this turn ends. Removed tools use context until the next compaction."

// The checklist's sections. A claude agent has the MCP servers section alone.
const (
	agentToolsSectionServers = iota
	agentToolsSectionBuiltins
	agentToolsSectionSkills
)

// agentToolsListMsg is one ListAgentTools answer. origin, childID and seq fence
// it: a closed pane, a reopened pane, another agent's answer and a superseded
// refresh are all dropped.
type agentToolsListMsg struct {
	origin  *agentToolsPane
	childID string
	seq     int
	resp    *rafikiv1.ListAgentToolsResponse
	err     error
}

// agentToolsPane is the checklist modal's state.
type agentToolsPane struct {
	childID   string
	childName string
	// claude is true for a claude agent, whose only editable rafiki selection is
	// the MCP servers it reaches through the gateway. Claude Code's own tools
	// stay the claude tool checklist's business.
	claude bool

	loading bool
	err     string
	resp    *rafikiv1.ListAgentToolsResponse
	seq     int

	sel         agentToolsChoice
	origServers []string
	origTools   []string
	origSkills  []string

	cur       int
	expanded  map[string]bool
	filter    string
	filtering bool
	confirm   bool
	busy      bool
	top       int
}

// fundi reports whether the pane lists all three sections. A claude agent's
// own built-in tools and skills are not rafiki's to choose.
func (p *agentToolsPane) fundi() bool { return !p.claude }

// agentToolsChoice is the checklist's working choice over one listing. Each
// section's All flag is the untouched "everything" state; once the operator
// changes anything it is false and the explicit maps hold the exact choice.
type agentToolsChoice struct {
	resp *rafikiv1.ListAgentToolsResponse

	serversAll bool
	toolsAll   bool
	skillsAll  bool

	// serverWhole is chosen servers by full name; serverTools holds a partial
	// server's chosen tool names. A whole server ignores its tool map.
	serverWhole map[string]bool
	serverTools map[string]map[string]bool
	// notHereServers keeps entries the listing does not have, verbatim, so a
	// save never drops a name the operator chose earlier. A stored pattern
	// resolves to the servers and tools it matches, so it only lands here when
	// it matches nothing.
	notHereServers []string

	builtins      map[string]bool
	notHereTools  []string
	skills        map[string]bool
	notHereSkills []string
}

func newAgentToolsChoice(resp *rafikiv1.ListAgentToolsResponse) agentToolsChoice {
	return agentToolsChoice{
		resp:        resp,
		serverWhole: map[string]bool{},
		serverTools: map[string]map[string]bool{},
		builtins:    map[string]bool{},
		skills:      map[string]bool{},
	}
}

// agentEntriesAll reports whether entries is the everything sentinel.
func agentEntriesAll(entries []string) bool {
	return len(entries) == 1 && entries[0] == agentSelectionAll
}

// agentEntriesFromChosen turns a listing's chosen list into entries: a missing
// list reads as everything, as an unset selection does, and a present list is
// copied verbatim (empty is none).
func agentEntriesFromChosen(list *rafikiv1.StringList) []string {
	if list == nil {
		return []string{agentSelectionAll}
	}
	return append([]string{}, list.GetItems()...)
}

// agentServerEntryWhole reports whether entry names srv as a whole server. It
// mirrors the daemon's own rule (mcpdefs.patternAllows): the whole entry is
// tried first, so a server whose name contains a slash is matched before an
// entry naming one of its tools.
func agentServerEntryWhole(entry string, srv *rafikiv1.AgentMcpServer) bool {
	return secrets.Match(entry, srv.GetName())
}

// agentServerEntryPartial splits a <server>/<tool> entry at its first slash.
// ok is false for an entry with no tool part, which names no tool of any
// server.
func agentServerEntryPartial(entry string) (serverPattern, toolPattern string, ok bool) {
	i := strings.IndexByte(entry, '/')
	if i < 0 {
		return "", "", false
	}
	serverPattern, toolPattern = entry[:i], entry[i+1:]
	if toolPattern == "" {
		return "", "", false
	}
	return serverPattern, toolPattern, true
}

func agentBuiltinExists(resp *rafikiv1.ListAgentToolsResponse, name string) bool {
	for _, t := range resp.GetTools() {
		if t.GetName() == name {
			return true
		}
	}
	return false
}

func agentSkillExists(resp *rafikiv1.ListAgentToolsResponse, name string) bool {
	for _, s := range resp.GetSkills() {
		if s.GetName() == name {
			return true
		}
	}
	return false
}

// reset rebuilds the choice from explicit entries against resp. An entry the
// listing does not have is kept as a not-here entry; a server entry may be a
// name, a pattern or <server>/<tool>, and is resolved to what it matches. A
// partial server whose entries cover every listed tool stays partial, so an
// untouched selection never widens to the whole server.
func (c *agentToolsChoice) reset(serverEntries, toolEntries, skillEntries []string) {
	c.serverWhole = map[string]bool{}
	c.serverTools = map[string]map[string]bool{}
	c.notHereServers = nil
	c.builtins = map[string]bool{}
	c.notHereTools = nil
	c.skills = map[string]bool{}
	c.notHereSkills = nil

	c.serversAll = agentEntriesAll(serverEntries)
	if !c.serversAll {
		for _, entry := range serverEntries {
			matched := false
			for _, srv := range c.resp.GetServers() {
				if agentServerEntryWhole(entry, srv) {
					c.serverWhole[srv.GetName()] = true
					matched = true
				}
			}
			if !matched {
				if serverPattern, toolPattern, ok := agentServerEntryPartial(entry); ok {
					for _, srv := range c.resp.GetServers() {
						if !secrets.Match(serverPattern, srv.GetName()) {
							continue
						}
						for _, t := range srv.GetTools() {
							if !secrets.Match(toolPattern, t.GetName()) {
								continue
							}
							if c.serverTools[srv.GetName()] == nil {
								c.serverTools[srv.GetName()] = map[string]bool{}
							}
							c.serverTools[srv.GetName()][t.GetName()] = true
							matched = true
						}
					}
				}
			}
			if !matched {
				c.notHereServers = append(c.notHereServers, entry)
			}
		}
	}

	c.toolsAll = agentEntriesAll(toolEntries)
	if !c.toolsAll {
		for _, entry := range toolEntries {
			if agentBuiltinExists(c.resp, entry) {
				c.builtins[entry] = true
			} else {
				c.notHereTools = append(c.notHereTools, entry)
			}
		}
	}

	c.skillsAll = agentEntriesAll(skillEntries)
	if !c.skillsAll {
		for _, entry := range skillEntries {
			if agentSkillExists(c.resp, entry) {
				c.skills[entry] = true
			} else {
				c.notHereSkills = append(c.notHereSkills, entry)
			}
		}
	}
}

// materializeServers turns the untouched everything state into explicit
// whole-server choices so one server can then be toggled off.
func (c *agentToolsChoice) materializeServers() {
	if !c.serversAll {
		return
	}
	c.serversAll = false
	for _, srv := range c.resp.GetServers() {
		c.serverWhole[srv.GetName()] = true
	}
}

// materializeTools is materializeServers for the built-in tools section.
func (c *agentToolsChoice) materializeTools() {
	if !c.toolsAll {
		return
	}
	c.toolsAll = false
	for _, t := range c.resp.GetTools() {
		c.builtins[t.GetName()] = true
	}
}

// materializeSkills is materializeServers for the skills section.
func (c *agentToolsChoice) materializeSkills() {
	if !c.skillsAll {
		return
	}
	c.skillsAll = false
	for _, s := range c.resp.GetSkills() {
		c.skills[s.GetName()] = true
	}
}

// selectedToolCount is how many of srv's listed tools are chosen.
func (c *agentToolsChoice) selectedToolCount(srv *rafikiv1.AgentMcpServer) int {
	if c.serversAll || c.serverWhole[srv.GetName()] {
		return len(srv.GetTools())
	}
	selected := c.serverTools[srv.GetName()]
	n := 0
	for _, t := range srv.GetTools() {
		if selected[t.GetName()] {
			n++
		}
	}
	return n
}

func (c *agentToolsChoice) serverState(srv *rafikiv1.AgentMcpServer) boxState {
	if c.serversAll || c.serverWhole[srv.GetName()] {
		return boxOn
	}
	if c.selectedToolCount(srv) > 0 {
		return boxSome
	}
	return boxOff
}

func (c *agentToolsChoice) toolState(srv *rafikiv1.AgentMcpServer, tool string) boxState {
	if c.serversAll || c.serverWhole[srv.GetName()] {
		return boxOn
	}
	if c.serverTools[srv.GetName()][tool] {
		return boxOn
	}
	return boxOff
}

func (c *agentToolsChoice) builtinState(name string) boxState {
	if c.toolsAll || c.builtins[name] {
		return boxOn
	}
	return boxOff
}

func (c *agentToolsChoice) skillState(name string) boxState {
	if c.skillsAll || c.skills[name] {
		return boxOn
	}
	return boxOff
}

// toggleServer switches a whole server row: off becomes on, on becomes off,
// and a partial server becomes all of it.
func (c *agentToolsChoice) toggleServer(srv *rafikiv1.AgentMcpServer) {
	c.materializeServers()
	name := srv.GetName()
	switch c.serverState(srv) {
	case boxOn:
		delete(c.serverWhole, name)
		delete(c.serverTools, name)
	case boxSome:
		c.serverWhole[name] = true
		delete(c.serverTools, name)
	case boxOff:
		c.serverWhole[name] = true
		delete(c.serverTools, name)
	}
}

// toggleTool switches one tool inside a server. Unchecking a tool of a whole
// server leaves the rest selected as a partial server.
func (c *agentToolsChoice) toggleTool(srv *rafikiv1.AgentMcpServer, tool string) {
	c.materializeServers()
	name := srv.GetName()
	if c.serverWhole[name] {
		delete(c.serverWhole, name)
		rest := map[string]bool{}
		for _, t := range srv.GetTools() {
			if t.GetName() != tool {
				rest[t.GetName()] = true
			}
		}
		if len(rest) > 0 {
			c.serverTools[name] = rest
		}
		return
	}
	selected := c.serverTools[name]
	if selected == nil {
		selected = map[string]bool{}
		c.serverTools[name] = selected
	}
	if selected[tool] {
		delete(selected, tool)
	} else {
		selected[tool] = true
	}
	if len(selected) == 0 {
		delete(c.serverTools, name)
		return
	}
	if len(selected) == len(srv.GetTools()) {
		delete(c.serverTools, name)
		c.serverWhole[name] = true
	}
}

func (c *agentToolsChoice) toggleBuiltin(name string) {
	c.materializeTools()
	if c.builtins[name] {
		delete(c.builtins, name)
	} else {
		c.builtins[name] = true
	}
}

func (c *agentToolsChoice) toggleSkill(name string) {
	c.materializeSkills()
	if c.skills[name] {
		delete(c.skills, name)
	} else {
		c.skills[name] = true
	}
}

func (c *agentToolsChoice) selectAllServers() {
	if c.serversAll {
		return
	}
	for _, srv := range c.resp.GetServers() {
		c.serverWhole[srv.GetName()] = true
		delete(c.serverTools, srv.GetName())
	}
}

func (c *agentToolsChoice) selectNoneServers() {
	c.serversAll = false
	c.serverWhole = map[string]bool{}
	c.serverTools = map[string]map[string]bool{}
	c.notHereServers = nil
}

func (c *agentToolsChoice) selectAllBuiltins() {
	if c.toolsAll {
		return
	}
	for _, t := range c.resp.GetTools() {
		c.builtins[t.GetName()] = true
	}
}

func (c *agentToolsChoice) selectNoneBuiltins() {
	c.toolsAll = false
	c.builtins = map[string]bool{}
	c.notHereTools = nil
}

func (c *agentToolsChoice) selectAllSkills() {
	if c.skillsAll {
		return
	}
	for _, s := range c.resp.GetSkills() {
		c.skills[s.GetName()] = true
	}
}

func (c *agentToolsChoice) selectNoneSkills() {
	c.skillsAll = false
	c.skills = map[string]bool{}
	c.notHereSkills = nil
}

// serverEntries is the mcp_servers value the choice means: "all" only while
// the untouched everything state still stands, otherwise the exact entries in
// listing order followed by the not-here entries.
func (c *agentToolsChoice) serverEntries() []string {
	if c.serversAll {
		return []string{agentSelectionAll}
	}
	out := make([]string, 0, len(c.resp.GetServers())+len(c.notHereServers))
	seen := map[string]bool{}
	add := func(entry string) {
		if seen[entry] {
			return
		}
		seen[entry] = true
		out = append(out, entry)
	}
	for _, srv := range c.resp.GetServers() {
		switch c.serverState(srv) {
		case boxOn:
			add(srv.GetName())
		case boxSome:
			selected := c.serverTools[srv.GetName()]
			for _, t := range srv.GetTools() {
				if selected[t.GetName()] {
					add(srv.GetName() + "/" + t.GetName())
				}
			}
		}
	}
	for _, entry := range c.notHereServers {
		add(entry)
	}
	return out
}

// toolEntries is the tools value the choice means.
func (c *agentToolsChoice) toolEntries() []string {
	if c.toolsAll {
		return []string{agentSelectionAll}
	}
	out := make([]string, 0, len(c.resp.GetTools())+len(c.notHereTools))
	seen := map[string]bool{}
	add := func(entry string) {
		if seen[entry] {
			return
		}
		seen[entry] = true
		out = append(out, entry)
	}
	for _, t := range c.resp.GetTools() {
		if c.builtins[t.GetName()] {
			add(t.GetName())
		}
	}
	for _, entry := range c.notHereTools {
		add(entry)
	}
	return out
}

// skillEntries is the skills value the choice means.
func (c *agentToolsChoice) skillEntries() []string {
	if c.skillsAll {
		return []string{agentSelectionAll}
	}
	out := make([]string, 0, len(c.resp.GetSkills())+len(c.notHereSkills))
	seen := map[string]bool{}
	add := func(entry string) {
		if seen[entry] {
			return
		}
		seen[entry] = true
		out = append(out, entry)
	}
	for _, s := range c.resp.GetSkills() {
		if c.skills[s.GetName()] {
			add(s.GetName())
		}
	}
	for _, entry := range c.notHereSkills {
		add(entry)
	}
	return out
}

// totalChosenTools is every listed tool the choice selects, servers' tools and
// built-ins together. Names the listing does not have contribute nothing,
// because their size is not known.
func (c *agentToolsChoice) totalChosenTools() int {
	n := 0
	for _, srv := range c.resp.GetServers() {
		n += c.selectedToolCount(srv)
	}
	if c.toolsAll {
		return n + len(c.resp.GetTools())
	}
	for _, t := range c.resp.GetTools() {
		if c.builtins[t.GetName()] {
			n++
		}
	}
	return n
}

// totalListedTools is every tool the listing holds, chosen or not.
func (c *agentToolsChoice) totalListedTools() int {
	n := len(c.resp.GetTools())
	for _, srv := range c.resp.GetServers() {
		n += len(srv.GetTools())
	}
	return n
}

func (c *agentToolsChoice) totalChosenSkills() int {
	if c.skillsAll {
		return len(c.resp.GetSkills())
	}
	n := 0
	for _, s := range c.resp.GetSkills() {
		if c.skills[s.GetName()] {
			n++
		}
	}
	return n
}

func (c *agentToolsChoice) totalListedSkills() int {
	return len(c.resp.GetSkills())
}

// chosenBytes is the compact schema size of every chosen tool, the number the
// operator is trying to cut when a server is unchecked.
func (c *agentToolsChoice) chosenBytes() int64 {
	var total int64
	for _, srv := range c.resp.GetServers() {
		if c.serversAll || c.serverWhole[srv.GetName()] {
			total += agentServerBytes(srv)
			continue
		}
		selected := c.serverTools[srv.GetName()]
		for _, t := range srv.GetTools() {
			if selected[t.GetName()] {
				total += t.GetBytes()
			}
		}
	}
	if c.toolsAll {
		for _, t := range c.resp.GetTools() {
			total += t.GetBytes()
		}
		return total
	}
	for _, t := range c.resp.GetTools() {
		if c.builtins[t.GetName()] {
			total += t.GetBytes()
		}
	}
	return total
}

// newAgentToolsPane opens a checklist for one agent. claude selects the
// rafiki MCP servers section alone; a fundi agent gets all three sections.
func newAgentToolsPane(childID, childName string, claude bool) *agentToolsPane {
	return &agentToolsPane{
		childID:   childID,
		childName: childName,
		claude:    claude,
		expanded:  map[string]bool{},
	}
}

// agentChosenEntries is a listing's chosen lists as entries: a missing list
// reads as everything, present lists are copied verbatim (empty is none), and a
// claude agent has no chosen tools or skills list because it is not offered
// those sections.
func agentChosenEntries(resp *rafikiv1.ListAgentToolsResponse, fundi bool) (servers, tools, skills []string) {
	servers = agentEntriesFromChosen(resp.GetChosenMcpServers())
	tools = []string{agentSelectionAll}
	skills = []string{agentSelectionAll}
	if fundi {
		tools = agentEntriesFromChosen(resp.GetChosenTools())
		skills = agentEntriesFromChosen(resp.GetChosenSkills())
	}
	return servers, tools, skills
}

// installFirstListing opens the pane at the listing's chosen lists, which the
// daemon fills with what the agent has now, so nothing looks changed until the
// operator changes it.
func (p *agentToolsPane) installFirstListing(resp *rafikiv1.ListAgentToolsResponse) {
	p.resp = resp
	p.err = ""
	p.loading = false
	servers, tools, skills := agentChosenEntries(resp, p.fundi())
	p.sel = newAgentToolsChoice(resp)
	p.sel.reset(servers, tools, skills)
	p.rebuildOriginals()
	p.cur = 0
	p.clampCursor()
}

// installRefresh replaces the listing. A section the operator changed keeps
// their entries; an untouched section takes the new listing's own chosen lists,
// so a pattern that matches a newly listed server is not a change. The
// originals come from the new listing's chosen lists, so an edit made before
// the refresh is still an edit after it. Entries the new listing does not have
// become not-here rows, so nothing the operator picked is silently dropped.
func (p *agentToolsPane) installRefresh(resp *rafikiv1.ListAgentToolsResponse) {
	changedServers := !slices.Equal(p.sel.serverEntries(), p.origServers)
	changedTools := !slices.Equal(p.sel.toolEntries(), p.origTools)
	changedSkills := !slices.Equal(p.sel.skillEntries(), p.origSkills)
	servers, tools, skills := p.sel.serverEntries(), p.sel.toolEntries(), p.sel.skillEntries()
	baseServers, baseTools, baseSkills := agentChosenEntries(resp, p.fundi())
	if !changedServers {
		servers = baseServers
	}
	if !changedTools {
		tools = baseTools
	}
	if !changedSkills {
		skills = baseSkills
	}
	p.resp = resp
	p.err = ""
	p.loading = false
	p.sel = newAgentToolsChoice(resp)
	p.sel.reset(servers, tools, skills)
	p.rebuildOriginals()
	p.clampCursor()
}

// rebuildOriginals canonicalises the listing's own chosen lists against the
// current listing. A refresh replaces the listing (order, membership, tools),
// so the originals changes() compares against must be rebuilt too or an
// untouched selection can look changed, and an edit made before a refresh must
// stay an edit after it.
func (p *agentToolsPane) rebuildOriginals() {
	servers, tools, skills := agentChosenEntries(p.resp, p.fundi())
	orig := newAgentToolsChoice(p.resp)
	orig.reset(servers, tools, skills)
	p.origServers = append([]string{}, orig.serverEntries()...)
	p.origTools = append([]string{}, orig.toolEntries()...)
	p.origSkills = append([]string{}, orig.skillEntries()...)
}

func (p *agentToolsPane) clampCursor() {
	n := len(p.rows())
	if n == 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur, 0), n-1)
}

// fetchAgentToolsCmd asks the daemon for the pane's listing; refresh connects
// to each server instead of answering from its saved tool list.
func (c *Cockpit) fetchAgentToolsCmd(origin *agentToolsPane, seq int, refresh bool) tea.Cmd {
	return func() tea.Msg {
		// A refresh connects to every server inside the daemon, so it gets the
		// same bound the claude listing's machine round trip carries.
		ctx, cancel := context.WithTimeout(context.Background(), claudeToolsListTimeout)
		defer cancel()
		resp, err := c.client.ListAgentTools(ctx, connect.NewRequest(&rafikiv1.ListAgentToolsRequest{
			ChildId: origin.childID,
			Refresh: refresh,
		}))
		if err != nil {
			return agentToolsListMsg{origin: origin, childID: origin.childID, seq: seq, err: err}
		}
		return agentToolsListMsg{origin: origin, childID: origin.childID, seq: seq, resp: resp.Msg}
	}
}

// agentToolsListErrorText is the sentence the checklist shows for a failed
// listing. An old daemon has no ListAgentTools at all; anything else is its own
// error text.
func agentToolsListErrorText(err error) string {
	var ce *connect.Error
	switch connect.CodeOf(err) {
	case connect.CodeUnimplemented:
		return "This daemon cannot list an agent's tools; upgrade it."
	case connect.CodeFailedPrecondition:
		if errors.As(err, &ce) && ce.Message() != "" {
			return ce.Message()
		}
		return trimRPCError(err)
	default:
		return trimRPCError(err)
	}
}

// applyAgentToolsList installs a listing answer only when the pane that asked
// is still the open one for the same target and sequence. A closed pane,
// another agent's answer and a superseded refresh are all dropped.
func (c *Cockpit) applyAgentToolsList(m agentToolsListMsg) {
	p := c.agentTools
	if p == nil || p != m.origin || m.seq != p.seq || m.childID != p.childID {
		return
	}
	if m.err != nil {
		p.loading = false
		p.err = agentToolsListErrorText(m.err)
		return
	}
	if p.resp == nil {
		p.installFirstListing(m.resp)
	} else {
		p.installRefresh(m.resp)
	}
}

// openAgentToolsFromSettings opens the checklist over the settings form for the
// form's child. A claude agent's form opens it on the rafiki MCP servers
// section alone.
func (c *Cockpit) openAgentToolsFromSettings(f *settingsForm) tea.Cmd {
	p := newAgentToolsPane(f.childID, f.childName, f.claude)
	p.loading = true
	p.seq = 1
	c.agentTools = p
	return c.fetchAgentToolsCmd(p, p.seq, false)
}

// ── rows ────────────────────────────────────────────────────────────────────

type agentToolsRowKind int

const (
	agentRowServer agentToolsRowKind = iota
	agentRowMCPTool
	agentRowNotHereServer
	agentRowBuiltin
	agentRowNotHereTool
	agentRowSkill
	agentRowNotHereSkill
)

type agentToolsRow struct {
	kind        agentToolsRowKind
	section     int
	server      *rafikiv1.AgentMcpServer
	tool        string
	builtin     string
	skill       string
	description string
	entry       string
	size        int64
}

// rows is the cursor-addressable list, after the filter. Server rows include
// their matching tools when the server is expanded, or when a filter named one
// of them. Not-here rows follow each section's listed rows.
func (p *agentToolsPane) rows() []agentToolsRow {
	if p.resp == nil {
		return nil
	}
	filter := strings.ToLower(strings.TrimSpace(p.filter))
	matches := func(name string) bool {
		return filter == "" || strings.Contains(strings.ToLower(name), filter)
	}
	var out []agentToolsRow
	for _, srv := range p.resp.GetServers() {
		serverMatches := matches(srv.GetName())
		toolMatches := false
		for _, t := range srv.GetTools() {
			if matches(t.GetName()) {
				toolMatches = true
				break
			}
		}
		if filter != "" && !serverMatches && !toolMatches {
			continue
		}
		out = append(out, agentToolsRow{
			kind:    agentRowServer,
			section: agentToolsSectionServers,
			server:  srv,
			size:    agentServerBytes(srv),
		})
		if p.expanded[srv.GetName()] || (filter != "" && toolMatches) {
			for _, t := range srv.GetTools() {
				if filter != "" && !serverMatches && !matches(t.GetName()) {
					continue
				}
				out = append(out, agentToolsRow{
					kind:    agentRowMCPTool,
					section: agentToolsSectionServers,
					server:  srv,
					tool:    t.GetName(),
					size:    t.GetBytes(),
				})
			}
		}
	}
	for _, entry := range p.sel.notHereServers {
		if !matches(entry) {
			continue
		}
		out = append(out, agentToolsRow{
			kind:    agentRowNotHereServer,
			section: agentToolsSectionServers,
			entry:   entry,
		})
	}
	if !p.fundi() {
		return out
	}
	for _, t := range p.resp.GetTools() {
		if !matches(t.GetName()) {
			continue
		}
		out = append(out, agentToolsRow{
			kind:    agentRowBuiltin,
			section: agentToolsSectionBuiltins,
			builtin: t.GetName(),
			size:    t.GetBytes(),
		})
	}
	for _, entry := range p.sel.notHereTools {
		if !matches(entry) {
			continue
		}
		out = append(out, agentToolsRow{
			kind:    agentRowNotHereTool,
			section: agentToolsSectionBuiltins,
			entry:   entry,
		})
	}
	for _, s := range p.resp.GetSkills() {
		if !matches(s.GetName()) {
			continue
		}
		out = append(out, agentToolsRow{
			kind:        agentRowSkill,
			section:     agentToolsSectionSkills,
			skill:       s.GetName(),
			description: s.GetDescription(),
		})
	}
	for _, entry := range p.sel.notHereSkills {
		if !matches(entry) {
			continue
		}
		out = append(out, agentToolsRow{
			kind:    agentRowNotHereSkill,
			section: agentToolsSectionSkills,
			entry:   entry,
		})
	}
	return out
}

func agentServerBytes(srv *rafikiv1.AgentMcpServer) int64 {
	var total int64
	for _, t := range srv.GetTools() {
		total += t.GetBytes()
	}
	return total
}

// serverDetails is a server row's dim part: its chosen/listed tool count and
// size, or `size not known` when its tools are not known, and the error a
// failed listing reported.
func (p *agentToolsPane) serverDetails(srv *rafikiv1.AgentMcpServer) []string {
	var details []string
	if srv.GetListed() {
		details = append(details,
			fmt.Sprintf("%d/%d tools", p.sel.selectedToolCount(srv), len(srv.GetTools())),
			checklistTokenEstimate(agentServerBytes(srv)))
	} else {
		details = append(details, "size not known")
	}
	if srv.GetError() != "" {
		details = append(details, sanitizeControlChars(srv.GetError()))
	}
	return details
}

func (p *agentToolsPane) rowLine(r agentToolsRow, cursor bool) string {
	switch r.kind {
	case agentRowServer:
		marker := checklistExpandMarker(len(r.server.GetTools()) > 0, p.expanded[r.server.GetName()])
		name := checklistName(cursor, sanitizeControlChars(r.server.GetName()))
		return checklistRow(cursor, marker, p.sel.serverState(r.server), name, p.serverDetails(r.server)...)
	case agentRowMCPTool:
		name := checklistName(cursor, sanitizeControlChars(r.tool))
		return checklistRow(cursor, "    ", p.sel.toolState(r.server, r.tool), name, checklistTokenEstimate(r.size))
	case agentRowBuiltin:
		name := checklistName(cursor, sanitizeControlChars(r.builtin))
		return checklistRow(cursor, "", p.sel.builtinState(r.builtin), name, checklistTokenEstimate(r.size))
	case agentRowSkill:
		name := checklistName(cursor, sanitizeControlChars(r.skill))
		return checklistRow(cursor, "", p.sel.skillState(r.skill), name, sanitizeControlChars(r.description))
	case agentRowNotHereServer, agentRowNotHereTool, agentRowNotHereSkill:
		name := checklistName(cursor, sanitizeControlChars(r.entry))
		return checklistRow(cursor, "", boxOn, name, "not here")
	}
	return ""
}

// ── rendering ───────────────────────────────────────────────────────────────

func (p *agentToolsPane) title() string {
	name := p.childName
	if name == "" {
		name = p.childID
	}
	what := "Tools"
	if p.claude {
		what = "Rafiki MCP servers"
	}
	return what + "  " + sanitizeControlChars(name)
}

// askingLine is the one sentence shown while the listing runs.
func (p *agentToolsPane) askingLine() string {
	return "Asking what this agent could have…"
}

// confirmLine is the sentence a save asks to confirm: a fundi edit applies when
// the turn ends without a restart, while a claude agent's gateway servers ride
// its argv, so a change relaunches it.
func (p *agentToolsPane) confirmLine() string {
	if p.claude {
		return claudeToolsRestartLine
	}
	return agentToolsApplyLine
}

// sections names the checklist's sections and the order they are drawn in. A
// claude agent's checklist has the MCP servers section alone.
func (p *agentToolsPane) sections() (titles map[int]string, order []int) {
	if p.claude {
		return map[int]string{agentToolsSectionServers: "MCP servers"},
			[]int{agentToolsSectionServers}
	}
	return map[int]string{
		agentToolsSectionServers:  "MCP servers",
		agentToolsSectionBuiltins: "Built-in tools",
		agentToolsSectionSkills:   "Skills",
	}, []int{agentToolsSectionServers, agentToolsSectionBuiltins, agentToolsSectionSkills}
}

func (p *agentToolsPane) statusLine() string {
	line := fmt.Sprintf("%d of %d tools chosen, %s tokens estimated",
		p.sel.totalChosenTools(), p.sel.totalListedTools(), checklistTokenEstimate(p.sel.chosenBytes()))
	if p.fundi() {
		line += fmt.Sprintf(" · %d of %d skills chosen",
			p.sel.totalChosenSkills(), p.sel.totalListedSkills())
	}
	return line
}

func (p *agentToolsPane) view(width, height int) string {
	width = max(1, width)
	height = max(1, height)
	var footer []string
	addFooter := func(text string, render func(string) string) {
		checklistFooterRow(&footer, width, text, render)
	}
	switch {
	case p.loading:
		addFooter("esc closes", dim)
	case p.resp == nil:
		addFooter("r lists again · esc closes", dim)
	default:
		if p.confirm {
			addFooter(p.confirmLine(), func(s string) string { return styleWarn.Render(s) })
			addFooter("y or ctrl+s saves · esc cancels", dim)
		} else {
			addFooter("↑/↓ move · space switch · ⏎/→ open · ← close · / filter · r list again · a all · n none · ctrl+s save · esc close", dim)
		}
		addFooter(p.statusLine(), dim)
	}
	titles, order := p.sections()
	body := checklistPanel{
		width:         width,
		height:        max(0, height-1-len(footer)),
		cur:           p.cur,
		top:           &p.top,
		loading:       p.loading,
		noListing:     p.resp == nil,
		asking:        p.askingLine(),
		err:           p.err,
		filter:        p.filter,
		filtering:     p.filtering,
		rows:          p.drawnRows(),
		sectionTitles: titles,
		sectionOrder:  order,
	}.lines()
	return checklistScreen(p.title(), body, footer, width, height)
}

// drawnRows is the pane's rows as the shared panel body draws them, the
// cursor's row already styled.
func (p *agentToolsPane) drawnRows() []checklistPanelRow {
	rows := p.rows()
	out := make([]checklistPanelRow, 0, len(rows))
	for i, r := range rows {
		out = append(out, checklistPanelRow{section: r.section, text: p.rowLine(r, i == p.cur)})
	}
	return out
}

// ── keys ────────────────────────────────────────────────────────────────────

// handleAgentToolsKey routes a keystroke while the checklist owns the screen.
// It carries the same keys as the claude tool checklist and, like the other
// full-screen modals, claims every key, globals included.
func (c *Cockpit) handleAgentToolsKey(msg tea.KeyPressMsg) tea.Cmd {
	p := c.agentTools
	key := msg.String()
	// A save in flight closes the pane on success, so an edit now would be
	// discarded silently: every key waits for the answer, except that esc and
	// ctrl+c still close the pane. A hung SetSettings must never trap the
	// operator behind a modal whose footer says esc closes.
	if p.busy {
		switch key {
		case "esc", "ctrl+c":
			c.closeAgentTools()
		}
		return nil
	}
	if p.confirm {
		switch key {
		case "y", "ctrl+s":
			return c.saveAgentTools(p)
		case "esc", "ctrl+c":
			c.closeAgentTools()
			return nil
		default:
			p.confirm = false
			return nil
		}
	}
	// While the listing is being asked for nothing but closing makes sense:
	// there are no rows to move or switch, and `/` must not start a filter the
	// asking screen cannot show.
	if p.loading {
		switch key {
		case "esc", "ctrl+c":
			c.closeAgentTools()
		}
		return nil
	}
	if p.filtering {
		if checklistFilterKey(msg, &p.filter, &p.filtering, &p.cur) {
			c.closeAgentTools()
		}
		return nil
	}
	switch key {
	case "esc", "ctrl+c":
		c.closeAgentTools()
	case "ctrl+s":
		if p.busy || p.resp == nil {
			return nil
		}
		serversChange, toolsChange, skillsChange := p.changes()
		if serversChange == nil && toolsChange == nil && skillsChange == nil {
			c.closeAgentTools()
			c.setNotice("no tool change for " + p.childName)
			return nil
		}
		p.confirm = true
		p.err = ""
	case "up", "k":
		p.move(-1)
	case "down", "j":
		p.move(+1)
	case "enter", "right", "l":
		p.openRow()
	case "left", "h":
		p.closeRow()
	case "space":
		p.toggleRow()
	case "/":
		p.filtering = true
	case "r":
		if p.busy {
			return nil
		}
		p.loading = true
		p.err = ""
		p.seq++
		return c.fetchAgentToolsCmd(p, p.seq, true)
	case "a":
		p.selectAllInSection()
	case "n":
		p.selectNoneInSection()
	}
	return nil
}

// changes is the three lists the operator changed, nil for a section that
// still matches what the pane opened with. The comparison is on the canonical
// entries, so an untouched "all" or an untouched stored pattern sends nothing.
func (p *agentToolsPane) changes() (servers, tools, skills *[]string) {
	if p.resp == nil {
		return nil, nil, nil
	}
	if cur := p.sel.serverEntries(); !slices.Equal(cur, p.origServers) {
		set := append([]string{}, cur...)
		servers = &set
	}
	if !p.fundi() {
		return servers, nil, nil
	}
	if cur := p.sel.toolEntries(); !slices.Equal(cur, p.origTools) {
		set := append([]string{}, cur...)
		tools = &set
	}
	if cur := p.sel.skillEntries(); !slices.Equal(cur, p.origSkills) {
		set := append([]string{}, cur...)
		skills = &set
	}
	return servers, tools, skills
}

// saveAgentTools confirms a pending save: SetSettings carries only the sections
// that changed.
func (c *Cockpit) saveAgentTools(p *agentToolsPane) tea.Cmd {
	serversChange, toolsChange, skillsChange := p.changes()
	if serversChange == nil && toolsChange == nil && skillsChange == nil {
		p.confirm = false
		c.closeAgentTools()
		c.setNotice("no tool change for " + p.childName)
		return nil
	}
	p.confirm = false
	p.busy = true
	p.err = ""
	return c.setAgentToolsCmd(p, settingsChange{
		agentMCPServers: serversChange,
		agentTools:      toolsChange,
		agentSkills:     skillsChange,
	})
}

// closeAgentTools closes the checklist.
func (c *Cockpit) closeAgentTools() {
	c.agentTools = nil
}

func (p *agentToolsPane) move(delta int) {
	rows := p.rows()
	if len(rows) == 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur+delta, 0), len(rows)-1)
}

func (p *agentToolsPane) currentRow() (agentToolsRow, bool) {
	rows := p.rows()
	if p.cur < 0 || p.cur >= len(rows) {
		return agentToolsRow{}, false
	}
	return rows[p.cur], true
}

func (p *agentToolsPane) openRow() {
	r, ok := p.currentRow()
	if !ok {
		return
	}
	if r.kind == agentRowServer && len(r.server.GetTools()) > 0 {
		p.expanded[r.server.GetName()] = true
	}
}

func (p *agentToolsPane) closeRow() {
	r, ok := p.currentRow()
	if !ok {
		return
	}
	if r.server == nil {
		return
	}
	name := r.server.GetName()
	if p.expanded[name] {
		delete(p.expanded, name)
		p.clampCursor()
	}
}

func (p *agentToolsPane) toggleRow() {
	if p.resp == nil {
		return
	}
	r, ok := p.currentRow()
	if !ok {
		return
	}
	switch r.kind {
	case agentRowServer:
		p.sel.toggleServer(r.server)
	case agentRowMCPTool:
		p.sel.toggleTool(r.server, r.tool)
	case agentRowBuiltin:
		p.sel.toggleBuiltin(r.builtin)
	case agentRowSkill:
		p.sel.toggleSkill(r.skill)
	case agentRowNotHereServer:
		p.sel.notHereServers = dropEntry(p.sel.notHereServers, r.entry)
		p.clampCursor()
	case agentRowNotHereTool:
		p.sel.notHereTools = dropEntry(p.sel.notHereTools, r.entry)
		p.clampCursor()
	case agentRowNotHereSkill:
		p.sel.notHereSkills = dropEntry(p.sel.notHereSkills, r.entry)
		p.clampCursor()
	}
}

func (p *agentToolsPane) currentSection() int {
	r, ok := p.currentRow()
	if !ok {
		return agentToolsSectionServers
	}
	return r.section
}

func (p *agentToolsPane) selectAllInSection() {
	if p.resp == nil {
		return
	}
	switch p.currentSection() {
	case agentToolsSectionBuiltins:
		p.sel.selectAllBuiltins()
	case agentToolsSectionSkills:
		p.sel.selectAllSkills()
	default:
		p.sel.selectAllServers()
	}
}

func (p *agentToolsPane) selectNoneInSection() {
	if p.resp == nil {
		return
	}
	switch p.currentSection() {
	case agentToolsSectionBuiltins:
		p.sel.selectNoneBuiltins()
	case agentToolsSectionSkills:
		p.sel.selectNoneSkills()
	default:
		p.sel.selectNoneServers()
	}
}

// paste delivers a bracketed paste to the filter while it is being edited and
// swallows it otherwise.
func (p *agentToolsPane) paste(content string) tea.Cmd {
	return checklistFilterPaste(content, &p.filter, p.filtering, &p.cur)
}
