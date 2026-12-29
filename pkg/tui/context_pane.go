// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// The context pane: a read-only breakdown of the last completed request, in
// the shape of the secrets pane. It opens at once with a loading line because
// the RPC can be slow or fail, and it is fenced by the child id it was opened
// for so a late answer cannot paint a different agent's numbers.

// contextPaneTimeout bounds one GetContextBreakdown call. It is a variable so
// a test can shorten it to pin the deadline.
var contextPaneTimeout = 10 * time.Second

// contextPane is the modal shown by `c` on the agents pane.
type contextPane struct {
	childID string
	loading bool
	err     string
	data    *rafikiv1.GetContextBreakdownResponse

	// cur is the selected stop: a group header, one of an expanded group's
	// items, or a largest-block row. Headings and blank lines are static text
	// the window scrolls past, so every actionable line is reachable. expanded
	// holds the group keys whose items are shown, so a reload keeps what the
	// reader opened.
	cur      int
	expanded map[string]bool
	// top is the first visible content line, so a taller breakdown scrolls
	// with the cursor.
	top int
	// claudeListing is the last ListClaudeTools answer `t` fetched to tell
	// Claude Code's own servers from rafiki's and gateway groups. claudePending
	// is the group whose lookup is in flight, claudeAsking the line drawn while
	// it runs, and claudeErr the listing's refusal when it failed.
	claudeListing *rafikiv1.ListClaudeToolsResponse
	claudePending string
	claudeAsking  string
	claudeErr     string
	// claudeKind gates `t`: only a claude agent has Claude Code's own servers.
	claudeKind bool
}

// contextClaudeToolsMsg is one `t` lookup of Claude's own servers.
type contextClaudeToolsMsg struct {
	childID string
	group   string
	resp    *rafikiv1.ListClaudeToolsResponse
	err     error
}

// fetchContextClaudeToolsCmd asks the daemon what Claude Code has, to decide
// whether the tools group the cursor is on is one of Claude's own servers.
func (c *Cockpit) fetchContextClaudeToolsCmd(childID, group string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), claudeToolsListTimeout)
		defer cancel()
		resp, err := c.client.ListClaudeTools(ctx,
			connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: childID}))
		if err != nil {
			return contextClaudeToolsMsg{childID: childID, group: group, err: err}
		}
		return contextClaudeToolsMsg{childID: childID, group: group, resp: resp.Msg}
	}
}

// applyContextClaudeTools caches the listing and, when the group that asked is
// still the one waiting and the listing names it, opens the checklist at that
// server. A gateway or rafiki group is not in the listing and opens nothing.
func (c *Cockpit) applyContextClaudeTools(m contextClaudeToolsMsg) tea.Cmd {
	p := c.context
	if p == nil || m.childID != p.childID {
		return nil
	}
	pending := p.claudePending
	if pending == m.group {
		p.claudePending = ""
		p.claudeAsking = ""
	}
	if m.err != nil {
		if pending == m.group {
			p.claudeErr = claudeToolsListErrorText(m.err)
		}
		return nil
	}
	if pending != m.group {
		return nil
	}
	p.claudeErr = ""
	p.claudeListing = m.resp
	// Open only while the cursor is still on the group that asked: a listing
	// can take most of a minute, and a modal nobody asked for now must not
	// land over whatever the operator moved on to.
	g := p.currentGroup(max(1, c.width))
	if g == nil || g.GetKind() != "tools" || g.GetName() != m.group {
		return nil
	}
	srv := claudeListingServer(m.resp, m.group)
	if srv == nil {
		return nil
	}
	c.openClaudeToolsAt(p.childID, srv.GetName(), m.resp)
	return nil
}

// claudeFooterLines are the context pane's bottom lines, including the asking
// line while `t` waits and the listing's error once it failed. They wrap rather
// than clip for the same reason the checklist footer does.
func (p *contextPane) claudeFooterLines(width int) []string {
	var out []string
	if p.claudePending != "" {
		asking := p.claudeAsking
		if asking == "" {
			asking = claudeToolsAskingLine("")
		}
		for _, row := range foldToWidth(sanitizeControlChars(asking), width) {
			out = append(out, dim(row))
		}
	}
	if p.claudeErr != "" {
		for _, row := range foldToWidth(sanitizeControlChars("✗ "+p.claudeErr), width) {
			out = append(out, styleError.Render(row))
		}
	}
	return out
}

// currentGroup is the tools group the cursor is on, or nil for another stop.
func (p *contextPane) currentGroup(width int) *rafikiv1.ContextGroup {
	if p.data == nil {
		return nil
	}
	_, stops := p.layout(width)
	if p.cur < 0 || p.cur >= len(stops) {
		return nil
	}
	return stops[p.cur].group
}

// contextStop is one content line the cursor can land on.
type contextStop struct {
	line  int
	key   string
	group *rafikiv1.ContextGroup
}

// contextBreakdownMsg is one answer. childID fences it: the pane ignores an
// answer for a child other than the one it was opened for.
type contextBreakdownMsg struct {
	childID string
	resp    *rafikiv1.GetContextBreakdownResponse
	err     error
}

func newContextPane(childID string) *contextPane {
	return &contextPane{childID: childID, loading: true, cur: -1, expanded: map[string]bool{}}
}

// openContextPane opens the pane for childID and issues the fetch. Omitting
// the child is a no-op, the same rule the settings modal follows.
func (c *Cockpit) openContextPane(childID string) tea.Cmd {
	if childID == "" {
		return nil
	}
	p := newContextPane(childID)
	if node, ok := c.rail.Get(childID); ok {
		p.claudeKind = node.Kind == protocol.KindClaude
	}
	c.context = p
	return c.fetchContextBreakdownCmd(childID)
}

func (c *Cockpit) fetchContextBreakdownCmd(childID string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), contextPaneTimeout)
		defer cancel()
		resp, err := c.client.GetContextBreakdown(ctx,
			connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: childID}))
		if err != nil {
			return contextBreakdownMsg{childID: childID, err: err}
		}
		return contextBreakdownMsg{childID: childID, resp: resp.Msg}
	}
}

// applyContextBreakdown installs an answer only when the pane is still open
// for the child that asked. A closed pane and another child's answer are both
// dropped.
func (c *Cockpit) applyContextBreakdown(m contextBreakdownMsg) tea.Cmd {
	p := c.context
	if p == nil || m.childID != p.childID {
		return nil
	}
	p.loading = false
	if m.err != nil {
		p.err = contextBreakdownErrorText(m.err)
		return nil
	}
	p.err = ""
	p.applyData(m.resp, max(1, c.width))
	return nil
}

func (p *contextPane) applyData(resp *rafikiv1.GetContextBreakdownResponse, width int) {
	oldKey := ""
	if _, stops := p.layout(width); p.cur >= 0 && p.cur < len(stops) {
		oldKey = stops[p.cur].key
	}
	p.data = resp
	p.top = 0
	_, stops := p.layout(width)
	if len(stops) == 0 {
		p.cur = -1
		return
	}
	p.cur = -1
	for i, s := range stops {
		if oldKey != "" && s.key == oldKey {
			p.cur = i
			break
		}
	}
	if p.cur < 0 {
		// Start on the first group header when there is one, so enter opens
		// the group the reader is looking at.
		p.cur = 0
		for i, s := range stops {
			if s.group != nil {
				p.cur = i
				break
			}
		}
	}
}

// contextBreakdownErrorText maps the RPC's code to the sentence the pane
// shows. An old daemon has no breakdown at all; a new one says why the child
// has none yet, and that message is the daemon's own.
func contextBreakdownErrorText(err error) string {
	var ce *connect.Error
	switch connect.CodeOf(err) {
	case connect.CodeUnimplemented:
		return "This daemon does not report context details; upgrade it."
	case connect.CodeFailedPrecondition:
		if errors.As(err, &ce) && ce.Message() != "" {
			return ce.Message()
		}
		return trimRPCError(err)
	default:
		return trimRPCError(err)
	}
}

// ── rendering ───────────────────────────────────────────────────────────────

func (p *contextPane) header() string {
	if p.data == nil {
		return "Context"
	}
	prompt := fmtTok(p.data.GetPromptTokens())
	if w := p.data.GetContextWindow(); w > 0 {
		return "Context  " + prompt + " / " + fmtTok(int64(w))
	}
	return "Context  " + prompt
}

func (p *contextPane) view(width, height int) string {
	header := styleFocusBadge.Render(clip(sanitizeControlChars(p.header()), width))
	help := "↑/↓ move · ⏎ expand · r reload · esc close"
	if p.claudeKind {
		help = "↑/↓ move · ⏎ expand · t choose tools · r reload · esc close"
	}
	footer := []string{dim(help)}
	footer = append(footer, p.claudeFooterLines(width)...)
	footer = append(footer, dim("Sizes are estimates, as of the last request."))
	lines := []string{header}
	bodyHeight := max(0, height-len(lines)-len(footer))
	lines = append(lines, p.bodyLines(width, bodyHeight)...)
	for len(lines) < height-len(footer) {
		lines = append(lines, "")
	}
	for _, line := range footer[:min(len(footer), max(0, height-1))] {
		lines = append(lines, clip(line, width))
	}
	return strings.Join(lines, "\n")
}

func (p *contextPane) bodyLines(width, bodyHeight int) []string {
	switch {
	case p.loading:
		return []string{dim("Loading…")}
	case p.err != "":
		return []string{styleError.Render(clip("✗ "+p.err, width))}
	case p.data == nil:
		return []string{dim("Loading…")}
	}
	if bodyHeight <= 0 {
		return nil
	}
	all, stops := p.layout(width)
	cursorLine := -1
	if p.cur >= 0 && p.cur < len(stops) {
		cursorLine = stops[p.cur].line
	}
	if bodyHeight < 3 {
		start := 0
		if cursorLine >= bodyHeight {
			start = cursorLine - bodyHeight + 1
		}
		start = p.snapEnds(start, len(all), len(stops), cursorLine, bodyHeight)
		start = min(max(start, 0), max(0, len(all)-bodyHeight))
		p.top = start
		return all[start:min(len(all), start+bodyHeight)]
	}
	top, vis := railWindow(len(all), cursorLine, p.top, bodyHeight)
	top = p.snapEnds(top, len(all), len(stops), cursorLine, vis)
	p.top = top
	if len(all) <= bodyHeight {
		return all
	}
	end := min(len(all), top+vis)
	out := make([]string, 0, vis+2)
	out = append(out, contextScrollMarker("↑", top))
	out = append(out, all[top:end]...)
	out = append(out, contextScrollMarker("↓", len(all)-end))
	return out
}

// snapEnds keeps the window at the list's extreme when the cursor sits on the
// first or last stop. railWindow only follows the cursor, so scrolling away
// and back left top where it had been and hid the lines before the first stop
// or after the last one.
func (p *contextPane) snapEnds(top, total, stopCount, cursorLine, vis int) int {
	if cursorLine < 0 || stopCount == 0 {
		return top
	}
	if p.cur == 0 {
		if cursorLine < vis {
			return 0
		}
		return top
	}
	if p.cur == stopCount-1 {
		if end := total - vis; end >= 0 && end <= cursorLine {
			return end
		}
	}
	return top
}

func contextScrollMarker(arrow string, n int) string {
	if n <= 0 {
		return ""
	}
	return styleRailDim.Render(arrow + " " + itoa(int64(n)) + " more")
}

// layout draws the breakdown body and reports every cursor stop with the line
// it sits on. Every line the reader can act on is a stop, so the cursor reaches
// the largest items and every item of a long expanded group.
func (p *contextPane) layout(width int) ([]string, []contextStop) {
	d := p.data
	if d == nil {
		return nil, nil
	}
	var lines []string
	var stops []contextStop
	addLine := func(s string) int {
		lines = append(lines, s)
		return len(lines) - 1
	}
	prompt := d.GetPromptTokens()
	if window := int64(d.GetContextWindow()); window > 0 {
		if prompt > 0 {
			free := window - prompt
			if free < 0 {
				free = 0
			}
			addLine(clip(dim("Free")+"  "+"~"+fmtTok(free), width))
		}
		if wt := d.GetContextWarningTokens(); wt > 0 {
			pct := int(math.Round(100 * float64(wt) / float64(window)))
			addLine(clip(dim("Warning at")+" "+fmtTok(wt)+" ("+itoa(int64(pct))+"%)", width))
		}
	}
	if w := d.GetWarning(); w != "" {
		for _, row := range foldToWidth(sanitizeControlChars("⚠ "+w), max(1, width)) {
			addLine(styleWarn.Render(row))
		}
		addLine("")
	}
	overhead, conversation := p.sectionGroups()
	addSection := func(title string, list []*rafikiv1.ContextGroup) {
		addLine(styleRailFocused.Render(title))
		if len(list) == 0 {
			addLine(dim("  none"))
			return
		}
		for _, g := range list {
			key := contextGroupKey(g)
			cursor := len(stops) == p.cur
			line := addLine(clip(p.groupRow(g, cursor, prompt), width))
			stops = append(stops, contextStop{line: line, key: "g\x00" + key, group: g})
			if p.expanded[key] {
				for i, it := range g.GetItems() {
					cursor := len(stops) == p.cur
					line := addLine(clip(contextItemRow(it, cursor), width))
					stops = append(stops, contextStop{
						line: line,
						key:  "i\x00" + key + "\x00" + strconv.Itoa(i),
					})
				}
			}
		}
	}
	addSection("Overhead", overhead)
	addSection("Conversation", conversation)

	addLine("")
	addLine(styleRailFocused.Render("Largest items"))
	largest := d.GetLargest()
	if len(largest) == 0 {
		addLine(dim("  none"))
	}
	for i, l := range largest {
		cursor := len(stops) == p.cur
		line := addLine(clip(contextLargestRow(l, cursor), width))
		stops = append(stops, contextStop{line: line, key: "l\x00" + strconv.Itoa(i)})
	}
	return lines, stops
}

func (p *contextPane) groupRow(g *rafikiv1.ContextGroup, cursor bool, prompt int64) string {
	lead := "  "
	title := contextGroupTitle(g)
	if cursor {
		lead = styleFocusEdge.Render("▌ ")
		title = styleRailFocused.Render(title)
	}
	mark := "  "
	if len(g.GetItems()) > 0 {
		mark = "▸ "
		if p.expanded[contextGroupKey(g)] {
			mark = "▾ "
		}
	}
	count := strconv.Itoa(int(g.GetCount()))
	tokens := "~" + fmtTok(g.GetTokens())
	return lead + mark + padTo(title, 26) + padTo(count, 5) + padTo(tokens, 9) + contextShare(g.GetTokens(), prompt)
}

func contextItemRow(it *rafikiv1.ContextItem, cursor bool) string {
	lead := "    "
	name := sanitizeControlChars(it.GetName())
	if name == "" {
		name = "(unnamed)"
	}
	if cursor {
		lead = "  " + styleFocusEdge.Render("▌ ")
		name = styleRailFocused.Render(name)
	}
	return lead + padTo(name, 30) + padTo(strconv.Itoa(int(it.GetCount())), 5) +
		padTo("~"+fmtTok(it.GetTokens()), 9) + itoa(it.GetBytes()) + " bytes"
}

func contextLargestRow(l *rafikiv1.ContextLargest, cursor bool) string {
	lead := "  "
	label := sanitizeControlChars(l.GetLabel())
	if label == "" {
		label = "(unnamed)"
	}
	if cursor {
		lead = styleFocusEdge.Render("▌ ")
		label = styleRailFocused.Render(label)
	}
	return lead + padTo("#"+itoa(int64(l.GetOrdinal())), 7) + padTo(label, 34) +
		padTo("~"+fmtTok(l.GetTokens()), 9) + itoa(l.GetBytes()) + " bytes"
}

// contextGroupTitle names a group's kind for the reader. A tools group is one
// MCP server (or the built-in set), so its name is the title; an unknown kind
// is shown as it comes from the daemon.
func contextGroupTitle(g *rafikiv1.ContextGroup) string {
	switch g.GetKind() {
	case "tools":
		if name := g.GetName(); name != "" {
			return sanitizeControlChars(name)
		}
		return "tools"
	case "system":
		return "System prompt"
	case "skills":
		return "Skills listing"
	case "instructions":
		return "Instruction files"
	case "agent-types":
		return "Agent types"
	case "mcp-instructions":
		return "MCP instructions"
	case "hooks":
		return "Hooks"
	case "user":
		return "Your messages"
	case "agent":
		return "Agent text"
	case "thinking":
		return "Thinking"
	case "tool-calls":
		return "Tool calls"
	case "tool-results":
		return "Tool results"
	case "images":
		return "Images"
	case "summary":
		return "Compaction summary"
	case "notices":
		return "Notices"
	case "other":
		return "Other"
	}
	return sanitizeControlChars(g.GetKind())
}

func contextShare(tokens, prompt int64) string {
	if prompt <= 0 {
		return ""
	}
	pct := int(math.Round(100 * float64(tokens) / float64(prompt)))
	return itoa(int64(pct)) + "%"
}

func (p *contextPane) sectionGroups() (overhead, conversation []*rafikiv1.ContextGroup) {
	if p.data == nil {
		return nil, nil
	}
	for _, g := range p.data.GetGroups() {
		if g.GetSection() == "overhead" {
			overhead = append(overhead, g)
			continue
		}
		conversation = append(conversation, g)
	}
	return overhead, conversation
}

func contextGroupKey(g *rafikiv1.ContextGroup) string {
	return g.GetSection() + "\x00" + g.GetKind() + "\x00" + g.GetName()
}

// ── keys ────────────────────────────────────────────────────────────────────

func (p *contextPane) move(width, delta int) {
	_, stops := p.layout(width)
	if len(stops) == 0 {
		p.cur = -1
		return
	}
	if p.cur < 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur+delta, 0), len(stops)-1)
}

func (p *contextPane) toggle(width int) {
	_, stops := p.layout(width)
	if p.cur < 0 || p.cur >= len(stops) {
		return
	}
	g := stops[p.cur].group
	if g == nil || len(g.GetItems()) == 0 {
		return
	}
	key := contextGroupKey(g)
	p.expanded[key] = !p.expanded[key]
}

// handleContextKey routes a keystroke while the context pane owns the screen.
// Like the other full-screen modals it claims every key, and the globals are
// only reached by closing it.
func (c *Cockpit) handleContextKey(msg tea.KeyPressMsg) tea.Cmd {
	p := c.context
	width := max(1, c.width)
	switch msg.String() {
	case "esc", "ctrl+c", "q":
		c.context = nil
		return nil
	case "up", "k":
		p.move(width, -1)
	case "down", "j":
		p.move(width, +1)
	case "enter", "space":
		p.toggle(width)
	case "r":
		p.loading = true
		p.err = ""
		return c.fetchContextBreakdownCmd(p.childID)
	case "t":
		if !p.claudeKind || p.claudePending != "" {
			return nil
		}
		g := p.currentGroup(width)
		if g == nil || g.GetKind() != "tools" || g.GetName() == "" {
			return nil
		}
		name := g.GetName()
		if p.claudeListing != nil {
			if srv := claudeListingServer(p.claudeListing, name); srv != nil {
				c.openClaudeToolsAt(p.childID, srv.GetName(), p.claudeListing)
			}
			return nil
		}
		p.claudePending = name
		p.claudeErr = ""
		p.claudeAsking = claudeToolsAskingLine(c.claudeToolsMachine(p.childID))
		return c.fetchContextClaudeToolsCmd(p.childID, name)
	}
	return nil
}
