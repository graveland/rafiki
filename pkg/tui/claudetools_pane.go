// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/claudetools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui/rail"
)

// claudeToolsPane is the modal checklist shown for a claude agent: which of
// Claude Code's own MCP servers and built-in tools the agent gets. It opens
// from the settings form's summary row, from the create form's Claude's-own-
// tools row for an agent that does not exist yet, and from a Claude tool group
// in the context view.
//
// The listing is asked of the machine the child runs on and can take most of a
// minute, so the pane opens at once with the asking line and esc closes it
// while the call is in flight. The stored selection is tri-state: an absent or
// ["all"] value means everything while nothing was changed, and an explicit
// choice is exact entries once the operator has changed something.

// claudeToolsListTimeout bounds one ListClaudeTools call. It is a variable so a
// test can shorten it when pinning the deadline.
var claudeToolsListTimeout = 60 * time.Second

// claudeToolsRestartLine is the confirmation shown before a save. A claude
// child's argv carries its tool selection, so a change is a relaunch: the
// conversation is read again at full price.
const claudeToolsRestartLine = "Claude restarts when this turn ends and reads the conversation again at full price."

// claudeToolsListMsg is one ListClaudeTools answer. origin, childID and seq
// fence it: a closed pane, a reopened pane, another agent's answer and a
// superseded refresh are all dropped.
type claudeToolsListMsg struct {
	origin  *claudeToolsPane
	childID string
	seq     int
	resp    *rafikiv1.ListClaudeToolsResponse
	err     error
}

// claudeToolsOwner is the form a planned checklist belongs to: the new-agent
// form or the edit form of a preset. The checklist keeps the operator's
// choice in it (ctrl+s), resets both lists to the default (d), and returns to
// it when closed (esc).
type claudeToolsOwner interface {
	// keepClaudeTools stores the lists the operator changed (nil is a list
	// left untouched) and closes the checklist.
	keepClaudeTools(c *Cockpit, servers, tools *[]string) tea.Cmd
	// resetClaudeTools makes both lists unset again and closes the checklist.
	resetClaudeTools(c *Cockpit) tea.Cmd
	// claudeToolsClosed reports that the checklist closed without keeping.
	claudeToolsClosed(c *Cockpit)
}

// claudeToolsPane is the checklist modal's state.
type claudeToolsPane struct {
	childID   string
	childName string
	machine   string

	// planned is the SpawnRequest of an agent that does not exist yet: the
	// checklist lists for the machine, directory and preset it would use
	// instead of for an existing child, and childID is empty for that target.
	planned *rafikiv1.SpawnRequest
	// owner is the form whose checklist this is when planned is set: ctrl+s
	// keeps the choice there, d goes back to the daemon's choice and closing
	// returns to the form.
	owner claudeToolsOwner

	// storedServers and storedTools are the selection the checklist STARTS
	// from, tri-state through their Known flags: the child's stored row, or
	// for a planned spawn the operator's kept choice when there is one and the
	// daemon's baseline otherwise. They are folded into sel once the listing
	// arrives.
	storedServers      []string
	storedServersKnown bool
	storedTools        []string
	storedToolsKnown   bool

	// baseServers and baseTools are the daemon's own choice, tri-state through
	// their Known flags. changes() compares against them, so a list returned to
	// the daemon's choice is not kept: the spawn then sends nothing for it. For
	// a child they are its stored selection.
	baseServers      []string
	baseServersKnown bool
	baseTools        []string
	baseToolsKnown   bool
	// adoptServers and adoptTools record that the form had no baseline answer
	// when the checklist opened and no kept list either: the listing's chosen
	// lists are then the daemon's own choice, so the first listing fills that
	// side's start state and comparison baseline from them instead of leaving
	// it reading as everything.
	adoptServers bool
	adoptTools   bool

	loading bool
	err     string
	resp    *rafikiv1.ListClaudeToolsResponse
	seq     int

	// carryServers and carryTools are the current entries a refresh must
	// re-apply to the new listing. A refresh replaces the listing, not the
	// operator's choice.
	carryServers []string
	carryTools   []string
	carryValid   bool

	// startServer opens the cursor on that server's row, expanded. It is how
	// the context view's `t` opens the checklist at the group it was on.
	startServer string

	sel         claudeToolsChoice
	origServers []string
	origTools   []string

	cur       int
	expanded  map[string]bool
	filter    string
	filtering bool
	confirm   bool
	busy      bool
	top       int
	now       func() time.Time
}

// boxState is a checklist box's three states.
type boxState int

const (
	boxOff boxState = iota
	boxSome
	boxOn
)

// boxGlyph draws one box state.
func boxGlyph(s boxState) string {
	switch s {
	case boxOn:
		return "[x]"
	case boxSome:
		return "[-]"
	default:
		return "[ ]"
	}
}

// ── shared checklist drawing and input ──────────────────────────────────────
//
// Both checklists (Claude Code's own tools and a rafiki agent's tools, servers
// and skills) draw the same panel: a badge title, a wrapped footer and a
// windowed body of rows. The rows share a cursor edge, an optional expand
// marker, a box state, a name and dim details. These helpers are that code;
// each pane owns only its rows, its choice and its keys.

// checklistName styles a row's name when the cursor rests on that row.
func checklistName(cursor bool, name string) string {
	if cursor {
		return styleRailFocused.Render(name)
	}
	return name
}

// checklistRow draws one checklist row from its parts: the cursor edge, the
// prefix (a server's expand marker, or indentation under one), the box state,
// the name and any dim details after it.
func checklistRow(cursor bool, prefix string, state boxState, name string, details ...string) string {
	lead := "  "
	if cursor {
		lead = styleFocusEdge.Render("▌ ")
	}
	line := lead + prefix + boxGlyph(state) + " " + name
	for _, d := range details {
		if d == "" {
			continue
		}
		line += "  " + dim(d)
	}
	return line
}

// checklistExpandMarker is a server row's expand marker: a triangle when the
// server's tools are listed, blank otherwise.
func checklistExpandMarker(hasTools, expanded bool) string {
	if !hasTools {
		return "  "
	}
	if expanded {
		return "▾ "
	}
	return "▸ "
}

// checklistTokenEstimate is the size as an estimated token count: four bytes to
// one token.
func checklistTokenEstimate(bytes int64) string {
	return "~" + fmtTok(bytes/4)
}

// checklistPanelRow is one already-drawn body row and the section it is in.
type checklistPanelRow struct {
	section int
	text    string
}

// checklistPanel is a checklist modal's body: the state it is in (loading, no
// listing, or rows), its filter, its rows and the window it scrolls in.
type checklistPanel struct {
	width     int
	height    int
	cur       int
	top       *int
	loading   bool
	noListing bool
	asking    string
	err       string
	filter    string
	filtering bool
	rows      []checklistPanelRow
	// sectionTitles names the sections that draw a heading, and sectionOrder
	// is the order those headings appear in. A titled section with no rows
	// still draws its heading below the rows, as the claude checklist has
	// always drawn Built-in tools.
	sectionTitles map[int]string
	sectionOrder  []int
}

// lines draws the body: the asking line while a listing runs, the error or
// asking line with no listing, or the error, filter line and rows with their
// section headings.
func (o checklistPanel) lines() []string {
	switch {
	case o.loading:
		var rows []string
		for _, row := range foldToWidth(sanitizeControlChars(o.asking), o.width) {
			rows = append(rows, dim(row))
		}
		return rows
	case o.noListing:
		if o.err != "" {
			var rows []string
			for _, row := range foldToWidth(sanitizeControlChars("✗ "+o.err), o.width) {
				rows = append(rows, styleError.Render(row))
			}
			return rows
		}
		return []string{dim(clip(o.asking, o.width))}
	}
	if o.height <= 0 {
		return nil
	}
	var all []string
	var rowLines []int
	add := func(s string) {
		all = append(all, s)
	}
	if o.err != "" {
		add(styleError.Render(clip("✗ "+o.err, o.width)))
		add("")
	}
	if o.filtering || o.filter != "" {
		shown := sanitizeControlChars(o.filter)
		if o.filtering {
			shown += "▏"
		}
		add(clip(dim("Filter: ")+shown, o.width))
	}
	if len(o.rows) == 0 {
		add(dim("  no rows"))
	}
	titled := map[int]bool{}
	for _, r := range o.rows {
		if title, ok := o.sectionTitles[r.section]; ok && !titled[r.section] {
			if len(all) > 0 {
				add("")
			}
			add(styleRailFocused.Render(title))
			titled[r.section] = true
		}
		rowLines = append(rowLines, len(all))
		add(clip(r.text, o.width))
	}
	for _, section := range o.sectionOrder {
		if title, ok := o.sectionTitles[section]; ok && !titled[section] {
			if len(all) > 0 {
				add("")
			}
			add(styleRailFocused.Render(title))
		}
	}
	return checklistWindowLines(all, rowLines, o.cur, o.height, o.top)
}

// checklistWindowLines returns the visible slice of all, following the cursor
// row the same way the context pane and the rail do.
func checklistWindowLines(all []string, rowLines []int, cur, bodyHeight int, top *int) []string {
	cursorLine := -1
	if cur >= 0 && cur < len(rowLines) {
		cursorLine = rowLines[cur]
	}
	if bodyHeight <= 0 {
		return nil
	}
	if len(all) <= bodyHeight {
		*top = 0
		return all
	}
	newTop, vis := railWindow(len(all), cursorLine, *top, bodyHeight)
	*top = newTop
	end := min(len(all), newTop+vis)
	out := make([]string, 0, vis+2)
	out = append(out, contextScrollMarker("↑", newTop))
	out = append(out, all[newTop:end]...)
	out = append(out, contextScrollMarker("↓", len(all)-end))
	return out
}

// checklistFooterRow wraps one footer sentence to the panel's width and styles
// each row, so a narrow terminal still shows the whole sentence instead of
// clipping the keys or the cost line away.
func checklistFooterRow(footer *[]string, width int, text string, render func(string) string) {
	for _, row := range foldToWidth(sanitizeControlChars(text), width) {
		*footer = append(*footer, render(row))
	}
}

// checklistScreen assembles a checklist modal's badge title, body and footer
// into one screen, padding the body so the footer sits at the bottom.
func checklistScreen(title string, body, footer []string, width, height int) string {
	lines := []string{styleFocusBadge.Render(clip(sanitizeControlChars(title), width))}
	lines = append(lines, body...)
	for len(lines) < height-len(footer) {
		lines = append(lines, "")
	}
	lines = append(lines, footer[:min(len(footer), max(0, height-1))]...)
	return strings.Join(lines, "\n")
}

// checklistFilterKey applies one keystroke to a checklist's filter line while
// it is being edited. It reports esc on an empty filter, which closes the
// pane; every other key is consumed by the filter.
func checklistFilterKey(msg tea.KeyPressMsg, filter *string, filtering *bool, cur *int) (closed bool) {
	switch msg.String() {
	case "esc":
		if *filter != "" {
			*filter = ""
			*filtering = false
			*cur = 0
			return false
		}
		return true
	case "enter":
		*filtering = false
		return false
	case "backspace":
		runes := []rune(*filter)
		if len(runes) > 0 {
			*filter = string(runes[:len(runes)-1])
			*cur = 0
		}
		return false
	case "space":
		*filter += " "
		*cur = 0
		return false
	}
	if msg.Mod&(tea.ModCtrl|tea.ModAlt) != 0 {
		return false
	}
	if text := msg.Text; text != "" {
		*filter += text
		*cur = 0
	}
	return false
}

// checklistFilterPaste adds a bracketed paste to a checklist's filter line
// while it is being edited and swallows it otherwise.
func checklistFilterPaste(content string, filter *string, filtering bool, cur *int) tea.Cmd {
	if !filtering {
		return nil
	}
	*filter += strings.ReplaceAll(normalizeNewlines(content), "\n", " ")
	*cur = 0
	return nil
}

// claudeToolsChoice is the checklist's working choice over one listing. The
// All flags are the untouched "everything" state (stored absent or ["all"]);
// once the operator changes anything they are false and the explicit maps hold
// the exact choice.
type claudeToolsChoice struct {
	resp *rafikiv1.ListClaudeToolsResponse

	serversAll bool
	toolsAll   bool

	// serverWhole is chosen servers by full name; serverTools holds a partial
	// server's chosen tool names. A whole server ignores its tool map.
	serverWhole map[string]bool
	serverTools map[string]map[string]bool
	// notHereServers keeps stored entries the listing does not have, verbatim,
	// so a save never drops a name the operator chose earlier.
	notHereServers []string

	builtins     map[string]bool
	notHereTools []string
}

func newClaudeToolsChoice(resp *rafikiv1.ListClaudeToolsResponse) claudeToolsChoice {
	return claudeToolsChoice{
		resp:        resp,
		serverWhole: map[string]bool{},
		serverTools: map[string]map[string]bool{},
		builtins:    map[string]bool{},
	}
}

// claudeServerShortName is the name a selection may call a server.
func claudeServerShortName(srv *rafikiv1.ClaudeMcpServer) string {
	if short := srv.GetShortName(); short != "" {
		return short
	}
	return claudetools.ShortName(srv.GetName())
}

// claudeServerMatches reports whether an entry's server part names srv. It
// mirrors the daemon's own matching rule (claudetools.serverMatches): an exact
// server name in the listing wins over a short name, else the short name is
// matched ignoring case. So what the checklist draws is what the launch sees.
func claudeServerMatches(resp *rafikiv1.ListClaudeToolsResponse, entry string, srv *rafikiv1.ClaudeMcpServer) bool {
	if claudeExactServerName(resp, entry) {
		return entry == srv.GetName()
	}
	return entry == srv.GetName() || strings.EqualFold(entry, claudeServerShortName(srv))
}

// claudeExactServerName reports whether any listed server is named exactly
// entry.
func claudeExactServerName(resp *rafikiv1.ListClaudeToolsResponse, entry string) bool {
	for _, srv := range resp.GetServers() {
		if srv.GetName() == entry {
			return true
		}
	}
	return false
}

func claudeServerHasTool(srv *rafikiv1.ClaudeMcpServer, tool string) bool {
	for _, t := range srv.GetTools() {
		if t.GetName() == tool {
			return true
		}
	}
	return false
}

func claudeBuiltinExists(resp *rafikiv1.ListClaudeToolsResponse, name string) bool {
	for _, t := range resp.GetBuiltins() {
		if t.GetName() == name {
			return true
		}
	}
	return false
}

// claudeEntriesAll reports whether entries is the everything sentinel.
func claudeEntriesAll(entries []string) bool {
	return len(entries) == 1 && entries[0] == claudetools.All
}

// claudeEntriesFromStored turns a stored selection into entries: absent or
// ["all"] is the everything sentinel, anything else is copied verbatim.
func claudeEntriesFromStored(list []string, known bool) []string {
	if !known || claudeEntriesAll(list) {
		return []string{claudetools.All}
	}
	return append([]string{}, list...)
}

// reset rebuilds the choice from explicit entries against resp. An entry the
// listing does not have is kept as a not-here entry.
func (c *claudeToolsChoice) reset(serversEntries, toolsEntries []string) {
	c.serverWhole = map[string]bool{}
	c.serverTools = map[string]map[string]bool{}
	c.notHereServers = nil
	c.builtins = map[string]bool{}
	c.notHereTools = nil
	c.serversAll = claudeEntriesAll(serversEntries)
	c.toolsAll = claudeEntriesAll(toolsEntries)

	if !c.serversAll {
		for _, entry := range serversEntries {
			server, tool, hasTool := strings.Cut(entry, "/")
			matched := false
			if !hasTool {
				for _, srv := range c.resp.GetServers() {
					if claudeServerMatches(c.resp, entry, srv) {
						c.serverWhole[srv.GetName()] = true
						matched = true
					}
				}
			} else {
				for _, srv := range c.resp.GetServers() {
					if !claudeServerMatches(c.resp, server, srv) {
						continue
					}
					if claudeServerHasTool(srv, tool) {
						if c.serverTools[srv.GetName()] == nil {
							c.serverTools[srv.GetName()] = map[string]bool{}
						}
						c.serverTools[srv.GetName()][tool] = true
						matched = true
					}
				}
			}
			if !matched {
				c.notHereServers = append(c.notHereServers, entry)
			}
		}
		// A partial entry set that covers every tool of its server is that
		// server chosen, so the same selection always serializes the same way.
		for _, srv := range c.resp.GetServers() {
			if c.serverWhole[srv.GetName()] {
				continue
			}
			selected := c.serverTools[srv.GetName()]
			if len(selected) == 0 || len(selected) != len(srv.GetTools()) {
				continue
			}
			all := true
			for _, t := range srv.GetTools() {
				if !selected[t.GetName()] {
					all = false
					break
				}
			}
			if all {
				delete(c.serverTools, srv.GetName())
				c.serverWhole[srv.GetName()] = true
			}
		}
	}

	if !c.toolsAll {
		for _, entry := range toolsEntries {
			if claudeBuiltinExists(c.resp, entry) {
				c.builtins[entry] = true
			} else {
				c.notHereTools = append(c.notHereTools, entry)
			}
		}
	}
}

// materializeServers turns the untouched everything state into explicit
// whole-server choices so one server can then be toggled off.
func (c *claudeToolsChoice) materializeServers() {
	if !c.serversAll {
		return
	}
	c.serversAll = false
	for _, srv := range c.resp.GetServers() {
		c.serverWhole[srv.GetName()] = true
	}
}

// materializeTools is materializeServers for the built-in section.
func (c *claudeToolsChoice) materializeTools() {
	if !c.toolsAll {
		return
	}
	c.toolsAll = false
	for _, t := range c.resp.GetBuiltins() {
		c.builtins[t.GetName()] = true
	}
}

// selectedToolCount is how many of srv's listed tools are chosen.
func (c *claudeToolsChoice) selectedToolCount(srv *rafikiv1.ClaudeMcpServer) int {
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

func (c *claudeToolsChoice) serverState(srv *rafikiv1.ClaudeMcpServer) boxState {
	if c.serversAll || c.serverWhole[srv.GetName()] {
		return boxOn
	}
	if c.selectedToolCount(srv) > 0 {
		return boxSome
	}
	return boxOff
}

func (c *claudeToolsChoice) toolState(srv *rafikiv1.ClaudeMcpServer, tool string) boxState {
	if c.serversAll || c.serverWhole[srv.GetName()] {
		return boxOn
	}
	if c.serverTools[srv.GetName()][tool] {
		return boxOn
	}
	return boxOff
}

func (c *claudeToolsChoice) builtinState(name string) boxState {
	if c.toolsAll || c.builtins[name] {
		return boxOn
	}
	return boxOff
}

// toggleServer switches a whole server row: off becomes on, on becomes off,
// and a partial server becomes all of it.
func (c *claudeToolsChoice) toggleServer(srv *rafikiv1.ClaudeMcpServer) {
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
func (c *claudeToolsChoice) toggleTool(srv *rafikiv1.ClaudeMcpServer, tool string) {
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

func (c *claudeToolsChoice) toggleBuiltin(name string) {
	c.materializeTools()
	if c.builtins[name] {
		delete(c.builtins, name)
	} else {
		c.builtins[name] = true
	}
}

func (c *claudeToolsChoice) selectAllServers() {
	if c.serversAll {
		return
	}
	for _, srv := range c.resp.GetServers() {
		c.serverWhole[srv.GetName()] = true
		delete(c.serverTools, srv.GetName())
	}
}

func (c *claudeToolsChoice) selectNoneServers() {
	c.serversAll = false
	c.serverWhole = map[string]bool{}
	c.serverTools = map[string]map[string]bool{}
	c.notHereServers = nil
}

func (c *claudeToolsChoice) selectAllBuiltins() {
	if c.toolsAll {
		return
	}
	for _, t := range c.resp.GetBuiltins() {
		c.builtins[t.GetName()] = true
	}
}

func (c *claudeToolsChoice) selectNoneBuiltins() {
	c.toolsAll = false
	c.builtins = map[string]bool{}
	c.notHereTools = nil
}

// wholeServerEntry is the entry for a whole server: its short name, or its
// full name when another listed server shares the short name and choosing the
// short one would select that other server too.
func (c *claudeToolsChoice) wholeServerEntry(srv *rafikiv1.ClaudeMcpServer) string {
	short := claudeServerShortName(srv)
	// A listed server whose exact name IS the short name makes a short entry
	// select only it, so every other whole server needs its full name even
	// when all sharing servers are chosen.
	if claudeExactServerName(c.resp, short) {
		return srv.GetName()
	}
	sharing := 0
	allWhole := true
	for _, other := range c.resp.GetServers() {
		if claudeServerShortName(other) != short {
			continue
		}
		sharing++
		if !c.serverWhole[other.GetName()] {
			allWhole = false
		}
	}
	if sharing > 1 && !allWhole {
		return srv.GetName()
	}
	return short
}

// partialServerName is the server part of a partial server's tool entries:
// its short name, unless another listed server shares that short name and is
// not wholly chosen, in which case the short name would also select the twin
// and the full name is needed. It mirrors wholeServerEntry's collision rule.
func (c *claudeToolsChoice) partialServerName(srv *rafikiv1.ClaudeMcpServer) string {
	short := claudeServerShortName(srv)
	// An exact server name equal to the short name takes the short entry
	// alone, so any partial server needs its full name to be selected.
	if claudeExactServerName(c.resp, short) {
		return srv.GetName()
	}
	for _, other := range c.resp.GetServers() {
		if other.GetName() == srv.GetName() {
			continue
		}
		if claudeServerShortName(other) == short && !c.serverWhole[other.GetName()] {
			return srv.GetName()
		}
	}
	return short
}

// serverEntries is the claude_mcp_servers value the choice means: "all" only
// while the untouched everything state still stands, otherwise the exact
// entries in listing order followed by the not-here entries.
func (c *claudeToolsChoice) serverEntries() []string {
	if c.serversAll {
		return []string{claudetools.All}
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
			add(c.wholeServerEntry(srv))
		case boxSome:
			prefix := c.partialServerName(srv)
			selected := c.serverTools[srv.GetName()]
			for _, t := range srv.GetTools() {
				if selected[t.GetName()] {
					add(prefix + "/" + t.GetName())
				}
			}
		}
	}
	for _, entry := range c.notHereServers {
		add(entry)
	}
	return out
}

// toolEntries is the claude_tools value the choice means.
func (c *claudeToolsChoice) toolEntries() []string {
	if c.toolsAll {
		return []string{claudetools.All}
	}
	out := make([]string, 0, len(c.resp.GetBuiltins())+len(c.notHereTools))
	seen := map[string]bool{}
	add := func(entry string) {
		if seen[entry] {
			return
		}
		seen[entry] = true
		out = append(out, entry)
	}
	for _, t := range c.resp.GetBuiltins() {
		if c.builtins[t.GetName()] {
			add(t.GetName())
		}
	}
	for _, entry := range c.notHereTools {
		add(entry)
	}
	return out
}

// totalChosen is every listed tool the choice selects, servers and built-ins
// together. Names the listing does not have contribute nothing, because their
// size is not known.
func (c *claudeToolsChoice) totalChosen() int {
	n := 0
	for _, srv := range c.resp.GetServers() {
		n += c.selectedToolCount(srv)
	}
	if c.toolsAll {
		return n + len(c.resp.GetBuiltins())
	}
	for _, t := range c.resp.GetBuiltins() {
		if c.builtins[t.GetName()] {
			n++
		}
	}
	return n
}

// totalListed is every tool the listing holds, chosen or not.
func (c *claudeToolsChoice) totalListed() int {
	n := len(c.resp.GetBuiltins())
	for _, srv := range c.resp.GetServers() {
		n += len(srv.GetTools())
	}
	return n
}

// chosenBytes is the compact schema size of every chosen tool, the number the
// operator is trying to cut when a server is unchecked.
func (c *claudeToolsChoice) chosenBytes() int64 {
	var total int64
	for _, srv := range c.resp.GetServers() {
		if c.serversAll || c.serverWhole[srv.GetName()] {
			total += claudeServerBytes(srv)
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
		for _, t := range c.resp.GetBuiltins() {
			total += t.GetBytes()
		}
		return total
	}
	for _, t := range c.resp.GetBuiltins() {
		if c.builtins[t.GetName()] {
			total += t.GetBytes()
		}
	}
	return total
}

// newClaudeToolsPane opens a checklist for one child. storedServers and
// storedTools are the stored selection; known reports whether each was present
// at all (absent means the daemon's default, drawn as everything).
func newClaudeToolsPane(childID, childName, machine string, storedServers []string, storedServersKnown bool, storedTools []string, storedToolsKnown bool) *claudeToolsPane {
	return &claudeToolsPane{
		childID:            childID,
		childName:          childName,
		machine:            machine,
		storedServers:      append([]string{}, storedServers...),
		storedServersKnown: storedServersKnown,
		storedTools:        append([]string{}, storedTools...),
		storedToolsKnown:   storedToolsKnown,
		baseServers:        append([]string{}, storedServers...),
		baseServersKnown:   storedServersKnown,
		baseTools:          append([]string{}, storedTools...),
		baseToolsKnown:     storedToolsKnown,
		expanded:           map[string]bool{},
	}
}

// newPlannedClaudeToolsPane opens a checklist over an agent that does not
// exist yet. The checklist starts from the operator's kept lists when there are
// any, else from the daemon's baseline answer, and changes are compared
// against the baseline either way. base may be nil before the baseline answer
// arrives, which reads as everything, as an unlisted old row does.
func newPlannedClaudeToolsPane(name string, owner claudeToolsOwner, planned *rafikiv1.SpawnRequest, keptServers, keptTools *[]string, base *rafikiv1.ListClaudeToolsResponse) *claudeToolsPane {
	p := &claudeToolsPane{
		childName: name,
		planned:   planned,
		owner:     owner,
		expanded:  map[string]bool{},
	}
	p.baseServers = append([]string{}, base.GetChosenMcpServers().GetItems()...)
	p.baseServersKnown = base.GetChosenMcpServers() != nil
	p.baseTools = append([]string{}, base.GetChosenTools().GetItems()...)
	p.baseToolsKnown = base.GetChosenTools() != nil
	// Without a baseline answer (it is still pending or it failed) and without
	// a kept list, the listing's chosen lists are the only statement of what
	// the daemon would give.
	p.adoptServers = base == nil && keptServers == nil
	p.adoptTools = base == nil && keptTools == nil
	if keptServers != nil {
		p.storedServers, p.storedServersKnown = append([]string{}, (*keptServers)...), true
	} else {
		p.storedServers, p.storedServersKnown = append([]string{}, p.baseServers...), p.baseServersKnown
	}
	if keptTools != nil {
		p.storedTools, p.storedToolsKnown = append([]string{}, (*keptTools)...), true
	} else {
		p.storedTools, p.storedToolsKnown = append([]string{}, p.baseTools...), p.baseToolsKnown
	}
	return p
}

// newPresetClaudeToolsPane opens a checklist for a preset's edit form. Each
// list starts from the preset's stored list, and for an unset list from the
// daemon's default (base), ticked; changes are compared with that start, so a
// changed list is kept also when it equals the default and an untouched stored
// list stays byte for byte. The planned spawn never names the preset: the row
// being edited is not the stored one.
func newPresetClaudeToolsPane(presetName string, owner claudeToolsOwner, planned *rafikiv1.SpawnRequest, storedServers, storedTools *rafikiv1.StringList, base *rafikiv1.ListClaudeToolsResponse) *claudeToolsPane {
	p := &claudeToolsPane{
		childName: "preset " + presetName,
		planned:   planned,
		owner:     owner,
		expanded:  map[string]bool{},
	}
	servers, serversKnown, adoptServers := presetClaudeListStart(storedServers, base.GetChosenMcpServers(), base != nil)
	p.storedServers, p.storedServersKnown, p.adoptServers = append([]string{}, servers...), serversKnown, adoptServers
	p.baseServers, p.baseServersKnown = append([]string{}, servers...), serversKnown
	tools, toolsKnown, adoptTools := presetClaudeListStart(storedTools, base.GetChosenTools(), base != nil)
	p.storedTools, p.storedToolsKnown, p.adoptTools = append([]string{}, tools...), toolsKnown, adoptTools
	p.baseTools, p.baseToolsKnown = append([]string{}, tools...), toolsKnown
	return p
}

// presetClaudeListStart is the list a preset's checklist starts from: the
// stored list when the preset states it, else the daemon's default (the
// baseline answer's chosen list). With no baseline answer yet, an unset list is
// adopted from the listing's chosen list once it arrives.
func presetClaudeListStart(stored, chosen *rafikiv1.StringList, baseKnown bool) (list []string, known, adopt bool) {
	if stored != nil {
		return append([]string{}, stored.GetItems()...), true, false
	}
	if !baseKnown {
		return nil, false, true
	}
	if chosen == nil {
		return nil, false, false
	}
	return append([]string{}, chosen.GetItems()...), true, false
}

// adoptChosenListing fills a side with no baseline answer and no kept list from
// the listing's chosen lists, so a checklist opened before the baseline arrived
// (or after it failed) starts from and compares against what the daemon would
// give, not from everything.
func (p *claudeToolsPane) adoptChosenListing(resp *rafikiv1.ListClaudeToolsResponse) {
	if p.adoptServers {
		if chosen := resp.GetChosenMcpServers(); chosen != nil {
			p.storedServers = append([]string{}, chosen.GetItems()...)
			p.storedServersKnown = true
			p.baseServers = append([]string{}, chosen.GetItems()...)
			p.baseServersKnown = true
			p.adoptServers = false
		}
	}
	if p.adoptTools {
		if chosen := resp.GetChosenTools(); chosen != nil {
			p.storedTools = append([]string{}, chosen.GetItems()...)
			p.storedToolsKnown = true
			p.baseTools = append([]string{}, chosen.GetItems()...)
			p.baseToolsKnown = true
			p.adoptTools = false
		}
	}
}

func (p *claudeToolsPane) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

// start opens the pane at the stored selection: the cursor lands on the
// requested server or the built-in section when a caller asked for one.
func (p *claudeToolsPane) installFirstListing(resp *rafikiv1.ListClaudeToolsResponse) {
	p.resp = resp
	p.err = ""
	p.loading = false
	if p.planned != nil {
		p.adoptChosenListing(resp)
		p.machine = resp.GetMachine()
	} else if resp.GetMachine() != "" {
		// The child listing names the machine it runs on; the form's own
		// guess at it is only a fallback for a daemon that does not say.
		p.machine = resp.GetMachine()
	}
	p.sel = newClaudeToolsChoice(resp)
	p.sel.reset(claudeEntriesFromStored(p.storedServers, p.storedServersKnown),
		claudeEntriesFromStored(p.storedTools, p.storedToolsKnown))
	p.rebuildOriginals()

	if p.startServer != "" {
		p.expanded[p.startServer] = true
	}
	p.cur = 0
	rows := p.rows()
	for i, r := range rows {
		if p.startServer != "" && r.kind == claudeRowServer && r.server.GetName() == p.startServer {
			p.cur = i
			break
		}
	}
	p.startServer = ""
}

// installRefresh replaces the listing while keeping the current choice. Entries
// the new listing does not have become not-here rows, so nothing the operator
// picked is silently dropped.
func (p *claudeToolsPane) installRefresh(resp *rafikiv1.ListClaudeToolsResponse) {
	servers := p.carryServers
	tools := p.carryTools
	if !p.carryValid {
		servers = p.sel.serverEntries()
		tools = p.sel.toolEntries()
	}
	p.resp = resp
	p.err = ""
	p.loading = false
	if p.planned != nil {
		p.machine = resp.GetMachine()
	} else if resp.GetMachine() != "" {
		p.machine = resp.GetMachine()
	}
	p.carryValid = false
	p.sel = newClaudeToolsChoice(resp)
	p.sel.reset(servers, tools)
	p.rebuildOriginals()
	p.clampCursor()
}

// rebuildOriginals canonicalises the daemon's baseline selection against the
// current listing. A refresh replaces the listing (order, membership, short
// names), so the originals changes() compares against must be rebuilt too or an
// untouched selection can look changed and ask for a pointless Claude restart.
func (p *claudeToolsPane) rebuildOriginals() {
	orig := newClaudeToolsChoice(p.resp)
	orig.reset(claudeEntriesFromStored(p.baseServers, p.baseServersKnown),
		claudeEntriesFromStored(p.baseTools, p.baseToolsKnown))
	p.origServers = append([]string{}, orig.serverEntries()...)
	p.origTools = append([]string{}, orig.toolEntries()...)
}

func (p *claudeToolsPane) clampCursor() {
	n := len(p.rows())
	if n == 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur, 0), n-1)
}

// fetchClaudeToolsCmd asks the daemon for the pane's listing: a child's, or
// for a planned spawn the machine and directory the spawn would use.
func (c *Cockpit) fetchClaudeToolsCmd(origin *claudeToolsPane, seq int, refresh bool) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), claudeToolsListTimeout)
		defer cancel()
		req := &rafikiv1.ListClaudeToolsRequest{Refresh: refresh}
		if origin.planned != nil {
			req.Spawn = origin.planned
		} else {
			req.ChildId = origin.childID
		}
		resp, err := c.client.ListClaudeTools(ctx, connect.NewRequest(req))
		if err != nil {
			return claudeToolsListMsg{origin: origin, childID: origin.childID, seq: seq, err: err}
		}
		return claudeToolsListMsg{origin: origin, childID: origin.childID, seq: seq, resp: resp.Msg}
	}
}

// claudeToolsListErrorText is the sentence the checklist shows for a failed
// listing. An old daemon has no ListClaudeTools at all; anything else is its
// own error text.
func claudeToolsListErrorText(err error) string {
	var ce *connect.Error
	switch connect.CodeOf(err) {
	case connect.CodeUnimplemented:
		return "This daemon cannot list Claude's tools; upgrade it."
	case connect.CodeFailedPrecondition:
		if errors.As(err, &ce) && ce.Message() != "" {
			return ce.Message()
		}
		return trimRPCError(err)
	default:
		return trimRPCError(err)
	}
}

// applyClaudeToolsList installs a listing answer only when the pane that asked
// is still the open one for the same target and sequence. A closed pane,
// another agent's answer and a superseded refresh are all dropped.
func (c *Cockpit) applyClaudeToolsList(m claudeToolsListMsg) {
	p := c.claudeTools
	if p == nil || p != m.origin || m.seq != p.seq {
		return
	}
	if p.planned == nil && m.childID != p.childID {
		return
	}
	if m.err != nil {
		p.loading = false
		p.err = claudeToolsListErrorText(m.err)
		return
	}
	if p.resp == nil {
		p.installFirstListing(m.resp)
	} else {
		p.installRefresh(m.resp)
	}
}

// listingServer finds the server a group name names. The lookup is the exact
// server name: a gateway server that happens to share a short name with a
// Claude Code connector is a different server, and denying it cannot touch the
// connector (claudetools.inGateway's own rule).
func claudeListingServer(resp *rafikiv1.ListClaudeToolsResponse, name string) *rafikiv1.ClaudeMcpServer {
	for _, srv := range resp.GetServers() {
		if srv.GetName() == name {
			return srv
		}
	}
	return nil
}

// openClaudeToolsFromSettings opens the checklist over the settings form for
// the form's child, at its top.
func (c *Cockpit) openClaudeToolsFromSettings(f *settingsForm) tea.Cmd {
	p := newClaudeToolsPane(f.childID, f.childName, f.machine,
		f.origClaudeMCPServers, f.origClaudeMCPServersKnown,
		f.origClaudeTools, f.origClaudeToolsKnown)
	p.loading = true
	p.seq = 1
	c.claudeTools = p
	return c.fetchClaudeToolsCmd(p, p.seq, false)
}

// openClaudeToolsFromForm opens the checklist for the planned spawn the create
// form would send: the same SpawnRequest a submit builds, so the listing is
// for the machine and directory a spawn would use. The checklist starts from
// the operator's kept choice, else from the daemon's baseline answer. A
// baseline answer that failed before is retried here.
func (c *Cockpit) openClaudeToolsFromForm() tea.Cmd {
	f := c.form
	if f == nil || f.kind() != protocol.KindClaude || f.claudeTools.unimplemented {
		return nil
	}
	req := c.plannedSpawnRequest()
	name := strings.TrimSpace(f.inputs[fieldName].Value())
	if name == "" {
		name = "new agent"
	}
	p := newPlannedClaudeToolsPane(name, f, req, f.claudeTools.servers, f.claudeTools.tools, f.claudeTools.answer())
	p.loading = true
	p.seq = 1
	c.claudeTools = p
	return tea.Batch(c.fetchClaudeToolsCmd(p, p.seq, false), c.claudeToolsPlanAsk(true))
}

// openClaudeToolsFromPreset opens the checklist for the planned spawn a
// preset's edit form describes: a claude child in the form's "list tools in"
// directory, with the form's executor rule and workspace tools and never the
// preset's name, because the row being edited is not the stored one. The
// checklist starts from the preset's stored lists or the daemon's default.
func (c *Cockpit) openClaudeToolsFromPreset(f *presetForm) tea.Cmd {
	if f == nil || f.kind() != protocol.KindClaude || f.claudeTools.unimplemented {
		return nil
	}
	req := f.claudeToolsPlannedSpawn()
	servers, tools := f.effectiveClaudeLists()
	p := newPresetClaudeToolsPane(f.claudeToolsDisplayName(), f, req, servers, tools, f.claudeTools.answer())
	p.loading = true
	p.seq = 1
	c.claudeTools = p
	return tea.Batch(c.fetchClaudeToolsCmd(p, p.seq, false), c.presetClaudeToolsPlanAsk(f, true))
}

// presetClaudeToolsPlanTickMsg fires claudeToolsPlanDebounce after a preset
// form value the baseline answer depends on changed. A seq that no longer
// matches the form's means a newer change owns the ask.
type presetClaudeToolsPlanTickMsg struct {
	origin *presetForm
	seq    int
}

// presetClaudeToolsPlanMsg is one choice_only answer for a preset form's
// planned spawn. origin and seq fence it: an answer for a closed form or for
// values the form has since changed is dropped.
type presetClaudeToolsPlanMsg struct {
	origin *presetForm
	seq    int
	resp   *rafikiv1.ListClaudeToolsResponse
	err    error
}

// presetClaudeToolsForm is the open preset form, nil when the presets pane or
// its form is not up.
func (c *Cockpit) presetClaudeToolsForm() *presetForm {
	if c.presets == nil {
		return nil
	}
	return c.presets.form
}

// presetClaudeToolsPlanAsk asks the daemon what a claude agent with the preset
// form's planned spawn would get as its default lists, when those values
// changed since the last ask. The ask leaves both preset lists out, so the
// answer is the daemon's default. Nothing is asked while the kind is not
// claude or the daemon cannot plan.
func (c *Cockpit) presetClaudeToolsPlanAsk(f *presetForm, immediate bool) tea.Cmd {
	if f == nil || c.presetClaudeToolsForm() != f || f.kind() != protocol.KindClaude || f.claudeTools.unimplemented {
		return nil
	}
	req := f.claudeToolsPlannedSpawn()
	key := claudeToolsPlanKey(req)
	if key == f.claudeTools.asked {
		return nil
	}
	f.claudeTools.asked = key
	f.claudeTools.errText = ""
	f.claudeTools.seq++
	seq := f.claudeTools.seq
	first := !f.claudeTools.hasAsked
	f.claudeTools.hasAsked = true
	if immediate || first {
		return c.fetchPresetClaudeToolsPlanCmd(f, seq, req)
	}
	return tea.Tick(claudeToolsPlanDebounce, func(time.Time) tea.Msg {
		return presetClaudeToolsPlanTickMsg{origin: f, seq: seq}
	})
}

// presetClaudeToolsPlanSettle is the debounce firing: the preset form still
// holds the values the tick was armed under, so the ask goes out now.
func (c *Cockpit) presetClaudeToolsPlanSettle(m presetClaudeToolsPlanTickMsg) tea.Cmd {
	f := c.presetClaudeToolsForm()
	if f == nil || f != m.origin || f.claudeTools.seq != m.seq || f.kind() != protocol.KindClaude {
		return nil
	}
	return c.fetchPresetClaudeToolsPlanCmd(f, m.seq, f.claudeToolsPlannedSpawn())
}

// fetchPresetClaudeToolsPlanCmd asks the daemon what the preset form's planned
// spawn would get, without asking any machine: choice_only answers the chosen
// lists and where they came from.
func (c *Cockpit) fetchPresetClaudeToolsPlanCmd(origin *presetForm, seq int, req *rafikiv1.SpawnRequest) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), claudeToolsListTimeout)
		defer cancel()
		resp, err := c.client.ListClaudeTools(ctx, connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
			Spawn:      req,
			ChoiceOnly: true,
		}))
		if err != nil {
			return presetClaudeToolsPlanMsg{origin: origin, seq: seq, err: err}
		}
		return presetClaudeToolsPlanMsg{origin: origin, seq: seq, resp: resp.Msg}
	}
}

// applyPresetClaudeToolsPlan installs a choice_only answer for the preset
// form's planned spawn, dropping one for a closed form or for values the form
// has changed. The lists are NOT normalized against the answer: in a preset a
// chosen list is a decision that survives the default changing, and an unset
// list stays unset.
func (c *Cockpit) applyPresetClaudeToolsPlan(m presetClaudeToolsPlanMsg) {
	f := c.presetClaudeToolsForm()
	if f == nil || f != m.origin || f.claudeTools.seq != m.seq {
		return
	}
	if m.err != nil {
		if cannotPlanClaudeTools(m.err) {
			f.claudeTools.unimplemented = true
			return
		}
		f.claudeTools.asked = ""
		f.claudeTools.answered = ""
		f.claudeTools.errText = claudeToolsListErrorText(m.err)
		return
	}
	f.claudeTools.resp = m.resp
	f.claudeTools.errText = ""
	f.claudeTools.answered = f.claudeTools.asked
}

// openClaudeToolsAt opens the checklist already holding a listing, with the
// cursor on serverName and that server expanded. It is how the context view's
// `t` opens the checklist at the group the operator was reading.
func (c *Cockpit) openClaudeToolsAt(childID, serverName string, listing *rafikiv1.ListClaudeToolsResponse) {
	node, ok := c.rail.Get(childID)
	if !ok {
		return
	}
	name := node.Name
	if name == "" {
		name = childID
	}
	p := newClaudeToolsPane(childID, name, c.claudeToolsMachine(childID),
		node.ClaudeMCPServers, node.ClaudeMCPServersKnown,
		node.ClaudeTools, node.ClaudeToolsKnown)
	p.startServer = serverName
	p.expanded[serverName] = true
	p.installFirstListing(listing)
	c.claudeTools = p
}

// claudeToolsMachine is the machine name the asking line names: the child's
// home executor through the cached executor rows when one names it, else the
// single executor of the child's set.
func (c *Cockpit) claudeToolsMachine(childID string) string {
	node, ok := c.rail.Get(childID)
	if !ok {
		return ""
	}
	names := map[string]string{}
	if rows, loaded := c.executorsFor(node.Kind); loaded {
		for _, r := range rows {
			name := r.GetMachine()
			if name == "" {
				name = r.GetId()
			}
			names[r.GetId()] = name
		}
	}
	return claudeToolsMachineName(node, names)
}

// claudeToolsMachineName resolves the machine a child's listing runs on from
// its executor set and the id-to-machine-name map. The home executor label is
// the most exact source, applied by the caller when it has one.
func claudeToolsMachineName(node rail.Node, names map[string]string) string {
	return claudeToolsMachineFrom(node.ExecutorSet, node.ExecutorSetKnown, names)
}

func claudeToolsMachineFrom(executorSet []string, known bool, names map[string]string) string {
	if known && len(executorSet) == 1 && executorSet[0] != "all" {
		id := executorSet[0]
		if name := names[id]; name != "" {
			return name
		}
		return id
	}
	if len(names) == 1 {
		for _, name := range names {
			if name != "" {
				return name
			}
		}
	}
	return ""
}

// ── rows ────────────────────────────────────────────────────────────────────

const (
	claudeToolsSectionServers = iota
	claudeToolsSectionBuiltins
)

type claudeToolsRowKind int

const (
	claudeRowServer claudeToolsRowKind = iota
	claudeRowTool
	claudeRowBuiltin
	claudeRowNotHereServer
	claudeRowNotHereTool
)

type claudeToolsRow struct {
	kind    claudeToolsRowKind
	section int
	server  *rafikiv1.ClaudeMcpServer
	tool    string
	entry   string
	builtin string
	size    int64
}

// rows is the cursor-addressable list, after the filter. Server rows include
// their matching tools when the server is expanded, or when a filter named one
// of them. Built-in rows and not-here rows follow.
func (p *claudeToolsPane) rows() []claudeToolsRow {
	if p.resp == nil {
		return nil
	}
	filter := strings.ToLower(strings.TrimSpace(p.filter))
	matches := func(name string) bool {
		return filter == "" || strings.Contains(strings.ToLower(name), filter)
	}
	var out []claudeToolsRow
	for _, srv := range p.resp.GetServers() {
		short := claudeServerShortName(srv)
		serverMatches := matches(short) || matches(srv.GetName())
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
		out = append(out, claudeToolsRow{
			kind:    claudeRowServer,
			section: claudeToolsSectionServers,
			server:  srv,
			size:    claudeServerBytes(srv),
		})
		if p.expanded[srv.GetName()] || (filter != "" && toolMatches) {
			for _, t := range srv.GetTools() {
				if filter != "" && !serverMatches && !matches(t.GetName()) {
					continue
				}
				out = append(out, claudeToolsRow{
					kind:    claudeRowTool,
					section: claudeToolsSectionServers,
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
		out = append(out, claudeToolsRow{
			kind:    claudeRowNotHereServer,
			section: claudeToolsSectionServers,
			entry:   entry,
		})
	}
	for _, t := range p.resp.GetBuiltins() {
		if !matches(t.GetName()) {
			continue
		}
		out = append(out, claudeToolsRow{
			kind:    claudeRowBuiltin,
			section: claudeToolsSectionBuiltins,
			builtin: t.GetName(),
			size:    t.GetBytes(),
		})
	}
	for _, entry := range p.sel.notHereTools {
		if !matches(entry) {
			continue
		}
		out = append(out, claudeToolsRow{
			kind:    claudeRowNotHereTool,
			section: claudeToolsSectionBuiltins,
			entry:   entry,
		})
	}
	return out
}

func claudeServerBytes(srv *rafikiv1.ClaudeMcpServer) int64 {
	var total int64
	for _, t := range srv.GetTools() {
		total += t.GetBytes()
	}
	return total
}

func (p *claudeToolsPane) rowLine(r claudeToolsRow, cursor bool) string {
	switch r.kind {
	case claudeRowServer:
		marker := checklistExpandMarker(len(r.server.GetTools()) > 0, p.expanded[r.server.GetName()])
		name := checklistName(cursor, claudeServerShortName(r.server))
		if len(r.server.GetTools()) > 0 {
			counts := fmt.Sprintf("%d/%d tools", p.sel.selectedToolCount(r.server), len(r.server.GetTools()))
			return checklistRow(cursor, marker, p.sel.serverState(r.server), name, counts, checklistTokenEstimate(r.size))
		}
		status := r.server.GetStatus()
		if status == "" {
			status = "no tools"
		}
		return checklistRow(cursor, marker, p.sel.serverState(r.server), name, sanitizeControlChars(status))
	case claudeRowTool:
		return checklistRow(cursor, "    ", p.sel.toolState(r.server, r.tool),
			checklistName(cursor, sanitizeControlChars(r.tool)), checklistTokenEstimate(r.size))
	case claudeRowBuiltin:
		return checklistRow(cursor, "", p.sel.builtinState(r.builtin),
			checklistName(cursor, sanitizeControlChars(r.builtin)), checklistTokenEstimate(r.size))
	case claudeRowNotHereServer, claudeRowNotHereTool:
		return checklistRow(cursor, "", boxOn, checklistName(cursor, sanitizeControlChars(r.entry)), "not here")
	}
	return ""
}

// ── rendering ───────────────────────────────────────────────────────────────

func (p *claudeToolsPane) title() string {
	name := p.childName
	if name == "" {
		name = p.childID
	}
	title := "Claude tools  " + sanitizeControlChars(name)
	if p.planned != nil && (p.resp != nil || p.machine != "") {
		// The machine comes from the daemon's answer: a planned spawn has no
		// row to name one, and an empty answer machine means the daemon's own
		// host runs it.
		title += "  " + sanitizeControlChars(claudeToolsMachineLabel(p.machine))
	}
	return title
}

// claudeToolsMachineLabel is how the checklist names a machine: the name the
// daemon answered, or "this machine" when the daemon's own host runs it.
func claudeToolsMachineLabel(machine string) string {
	if machine == "" {
		return "this machine"
	}
	return machine
}

func (p *claudeToolsPane) askingLine() string {
	return claudeToolsAskingLine(p.machine)
}

// claudeToolsAskingLine is the one sentence shown while a listing runs, both in
// the checklist and in the context pane.
func claudeToolsAskingLine(machine string) string {
	if machine == "" {
		machine = "the machine"
	}
	return "Asking " + machine + " what Claude Code has…"
}

func (p *claudeToolsPane) listedAge() string {
	if p.resp == nil || p.resp.GetListedAt() == nil {
		return ""
	}
	at := p.resp.GetListedAt().AsTime()
	if at.IsZero() {
		return ""
	}
	return claudeAgoLabel(at, p.clock())
}

// claudeAgoLabel is how long ago at was, in the coarsest unit that still tells
// the reader how stale the list is.
func claudeAgoLabel(at, now time.Time) string {
	d := now.Sub(at)
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return itoa(int64(d/time.Second)) + "s ago"
	case d < time.Hour:
		return itoa(int64(d/time.Minute)) + "m ago"
	case d < 24*time.Hour:
		return itoa(int64(d/time.Hour)) + "h ago"
	default:
		return itoa(int64(d/(24*time.Hour))) + "d ago"
	}
}

func (p *claudeToolsPane) statusLine() string {
	line := fmt.Sprintf("%d of %d tools chosen, %s tokens estimated",
		p.sel.totalChosen(), p.sel.totalListed(), checklistTokenEstimate(p.sel.chosenBytes()))
	if age := p.listedAge(); age != "" {
		line += " · listed " + age
	}
	return line
}

func (p *claudeToolsPane) view(width, height int) string {
	width = max(1, width)
	height = max(1, height)
	var footer []string
	// Footer sentences WRAP rather than clip: a narrow terminal must still
	// show ctrl+s and the whole restart cost sentence.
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
			addFooter(claudeToolsRestartLine, func(s string) string { return styleWarn.Render(s) })
			addFooter("y or ctrl+s saves · esc cancels", dim)
		} else if p.planned != nil {
			addFooter("↑/↓ move · space switch · ⏎/→ open · ← close · / filter · r list again · a all · n none · d daemon's choice · ctrl+s keep · esc cancel", dim)
		} else {
			addFooter("↑/↓ move · space switch · ⏎/→ open · ← close · / filter · r list again · a all · n none · ctrl+s save · esc close", dim)
		}
		addFooter(p.statusLine(), dim)
	}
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
		sectionTitles: map[int]string{claudeToolsSectionBuiltins: "Built-in tools"},
		sectionOrder:  []int{claudeToolsSectionServers, claudeToolsSectionBuiltins},
	}.lines()
	return checklistScreen(p.title(), body, footer, width, height)
}

// drawnRows is the pane's rows as the shared panel body draws them, the
// cursor's row already styled.
func (p *claudeToolsPane) drawnRows() []checklistPanelRow {
	rows := p.rows()
	out := make([]checklistPanelRow, 0, len(rows))
	for i, r := range rows {
		out = append(out, checklistPanelRow{section: r.section, text: p.rowLine(r, i == p.cur)})
	}
	return out
}

// ── keys ────────────────────────────────────────────────────────────────────

// handleClaudeToolsKey routes a keystroke while the checklist owns the screen.
// Like the other full-screen modals it claims every key, globals included.
func (c *Cockpit) handleClaudeToolsKey(msg tea.KeyPressMsg) tea.Cmd {
	p := c.claudeTools
	key := msg.String()
	// A save in flight closes the pane on success, so an edit now would be
	// discarded silently: every key waits for the answer, except that esc and
	// ctrl+c still close the pane. A hung SetSettings must never trap the
	// operator behind a modal whose footer says esc closes; applySettingsSet
	// already handles a pane that is gone.
	if p.busy {
		switch key {
		case "esc", "ctrl+c":
			c.closeClaudeTools()
		}
		return nil
	}
	if p.confirm {
		switch key {
		case "y", "ctrl+s":
			return c.saveClaudeTools(p)
		case "esc", "ctrl+c":
			c.closeClaudeTools()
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
			c.closeClaudeTools()
		}
		return nil
	}
	if p.filtering {
		if checklistFilterKey(msg, &p.filter, &p.filtering, &p.cur) {
			c.closeClaudeTools()
		}
		return nil
	}
	switch key {
	case "esc", "ctrl+c":
		c.closeClaudeTools()
	case "ctrl+s":
		if p.busy || p.resp == nil {
			return nil
		}
		serversChange, toolsChange := p.changes()
		if p.planned != nil {
			// A planned spawn saves nothing: the choice stays in the form it
			// belongs to and rides the spawn that is still to come.
			if p.owner == nil {
				c.closeClaudeTools()
				return nil
			}
			return p.owner.keepClaudeTools(c, serversChange, toolsChange)
		}
		if serversChange == nil && toolsChange == nil {
			c.closeClaudeTools()
			c.setNotice("no Claude tool change for " + p.childName)
			return nil
		}
		p.confirm = true
		p.err = ""
	case "d":
		if p.planned == nil || p.owner == nil {
			return nil
		}
		return p.owner.resetClaudeTools(c)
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
		p.carryValid = p.resp != nil
		if p.carryValid {
			p.carryServers = p.sel.serverEntries()
			p.carryTools = p.sel.toolEntries()
		}
		p.loading = true
		p.err = ""
		p.seq++
		return c.fetchClaudeToolsCmd(p, p.seq, true)
	case "a":
		p.selectAllInSection()
	case "n":
		p.selectNoneInSection()
	}
	return nil
}

// changes is the two lists the operator changed, nil for a list that still
// matches what the pane opened with. The comparison is on the canonical entries
// so an untouched "all" sends nothing at all.
func (p *claudeToolsPane) changes() (servers, tools *[]string) {
	if p.resp == nil {
		return nil, nil
	}
	if cur := p.sel.serverEntries(); !slices.Equal(cur, p.origServers) {
		set := append([]string{}, cur...)
		servers = &set
	}
	if cur := p.sel.toolEntries(); !slices.Equal(cur, p.origTools) {
		set := append([]string{}, cur...)
		tools = &set
	}
	return servers, tools
}

// saveClaudeTools confirms a pending save: SetSettings carries only the lists
// that changed.
func (c *Cockpit) saveClaudeTools(p *claudeToolsPane) tea.Cmd {
	serversChange, toolsChange := p.changes()
	if serversChange == nil && toolsChange == nil {
		p.confirm = false
		c.closeClaudeTools()
		c.setNotice("no Claude tool change for " + p.childName)
		return nil
	}
	p.confirm = false
	p.busy = true
	p.err = ""
	return c.setClaudeToolsCmd(p, settingsChange{claudeMCPServers: serversChange, claudeTools: toolsChange})
}

// closeClaudeTools closes the checklist and tells its owner, when it has one.
func (c *Cockpit) closeClaudeTools() {
	p := c.claudeTools
	c.claudeTools = nil
	if p != nil && p.owner != nil {
		p.owner.claudeToolsClosed(c)
	}
}

func (p *claudeToolsPane) move(delta int) {
	rows := p.rows()
	if len(rows) == 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur+delta, 0), len(rows)-1)
}

func (p *claudeToolsPane) currentRow() (claudeToolsRow, bool) {
	rows := p.rows()
	if p.cur < 0 || p.cur >= len(rows) {
		return claudeToolsRow{}, false
	}
	return rows[p.cur], true
}

func (p *claudeToolsPane) openRow() {
	r, ok := p.currentRow()
	if !ok {
		return
	}
	if r.kind == claudeRowServer && len(r.server.GetTools()) > 0 {
		p.expanded[r.server.GetName()] = true
	}
}

func (p *claudeToolsPane) closeRow() {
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

func (p *claudeToolsPane) toggleRow() {
	if p.resp == nil {
		return
	}
	r, ok := p.currentRow()
	if !ok {
		return
	}
	switch r.kind {
	case claudeRowServer:
		p.sel.toggleServer(r.server)
	case claudeRowTool:
		p.sel.toggleTool(r.server, r.tool)
	case claudeRowBuiltin:
		p.sel.toggleBuiltin(r.builtin)
	case claudeRowNotHereServer:
		p.sel.notHereServers = dropEntry(p.sel.notHereServers, r.entry)
		p.clampCursor()
	case claudeRowNotHereTool:
		p.sel.notHereTools = dropEntry(p.sel.notHereTools, r.entry)
		p.clampCursor()
	}
}

func dropEntry(list []string, entry string) []string {
	for i, e := range list {
		if e == entry {
			return append(list[:i], list[i+1:]...)
		}
	}
	return list
}

func (p *claudeToolsPane) currentSection() int {
	r, ok := p.currentRow()
	if !ok {
		return claudeToolsSectionServers
	}
	return r.section
}

func (p *claudeToolsPane) selectAllInSection() {
	if p.resp == nil {
		return
	}
	if p.currentSection() == claudeToolsSectionBuiltins {
		p.sel.selectAllBuiltins()
		return
	}
	p.sel.selectAllServers()
}

func (p *claudeToolsPane) selectNoneInSection() {
	if p.resp == nil {
		return
	}
	if p.currentSection() == claudeToolsSectionBuiltins {
		p.sel.selectNoneBuiltins()
		return
	}
	p.sel.selectNoneServers()
}

// paste delivers a bracketed paste to the filter while it is being edited and
// swallows it otherwise.
func (p *claudeToolsPane) paste(content string) tea.Cmd {
	return checklistFilterPaste(content, &p.filter, p.filtering, &p.cur)
}
