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
)

// The context pane: a read-only breakdown of the last completed request, in
// the shape of the secrets pane. It opens at once with a loading line because
// the RPC can be slow or fail, and it is fenced by the child id it was opened
// for so a late answer cannot paint a different agent's numbers.

// contextPaneTimeout bounds one GetContextBreakdown call.
const contextPaneTimeout = 10 * time.Second

// contextPane is the modal shown by `c` on the agents pane.
type contextPane struct {
	childID string
	loading bool
	err     string
	data    *rafikiv1.GetContextBreakdownResponse

	// cur is the highlighted group across both sections, -1 when there are
	// no groups. expanded holds the group keys whose items are shown, so a
	// reload of the same groups keeps what the reader opened.
	cur      int
	expanded map[string]bool
	// top is the first visible content line, so a taller breakdown scrolls
	// with the cursor.
	top int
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
	c.context = newContextPane(childID)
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
	p.applyData(m.resp)
	return nil
}

func (p *contextPane) applyData(resp *rafikiv1.GetContextBreakdownResponse) {
	oldKey := ""
	if groups := p.groupList(); p.cur >= 0 && p.cur < len(groups) {
		oldKey = contextGroupKey(groups[p.cur])
	}
	p.data = resp
	p.top = 0
	groups := p.groupList()
	if len(groups) == 0 {
		p.cur = -1
		return
	}
	p.cur = 0
	for i, g := range groups {
		if oldKey != "" && contextGroupKey(g) == oldKey {
			p.cur = i
			break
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
	footer := []string{
		dim("↑/↓ move · ⏎ expand · r reload · esc close"),
		dim("Sizes are estimates, as of the last request."),
	}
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
	all, cursorLine := p.contentLines(width)
	if p.cur < 0 {
		cursorLine = -1
	}
	if bodyHeight < 3 {
		start := 0
		if cursorLine >= bodyHeight {
			start = cursorLine - bodyHeight + 1
		}
		start = min(max(start, 0), max(0, len(all)-bodyHeight))
		p.top = start
		return all[start:min(len(all), start+bodyHeight)]
	}
	top, vis := railWindow(len(all), cursorLine, p.top, bodyHeight)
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

func contextScrollMarker(arrow string, n int) string {
	if n <= 0 {
		return ""
	}
	return styleRailDim.Render(arrow + " " + itoa(int64(n)) + " more")
}

// contentLines draws the breakdown body and reports which line holds the
// cursor, so the scrolling window can keep that group on screen.
func (p *contextPane) contentLines(width int) ([]string, int) {
	d := p.data
	if d == nil {
		return nil, -1
	}
	var out []string
	cursorLine := -1
	if w := d.GetWarning(); w != "" {
		out = append(out, styleWarn.Render(clip(sanitizeControlChars("⚠ "+w), width)))
		out = append(out, "")
	}
	prompt := d.GetPromptTokens()
	overhead, conversation := p.sectionGroups()
	addSection := func(title string, list []*rafikiv1.ContextGroup, base int) {
		out = append(out, styleRailFocused.Render(title))
		if len(list) == 0 {
			out = append(out, dim("  none"))
			return
		}
		for i, g := range list {
			idx := base + i
			cursor := idx == p.cur
			if cursor {
				cursorLine = len(out)
			}
			out = append(out, clip(p.groupRow(g, cursor, prompt), width))
			if p.expanded[contextGroupKey(g)] {
				for _, it := range g.GetItems() {
					out = append(out, clip("    "+contextItemRow(it), width))
				}
			}
		}
	}
	addSection("Overhead", overhead, 0)
	addSection("Conversation", conversation, len(overhead))

	out = append(out, "")
	out = append(out, styleRailFocused.Render("Largest items"))
	if len(d.GetLargest()) == 0 {
		out = append(out, dim("  none"))
	}
	for _, l := range d.GetLargest() {
		out = append(out, clip(contextLargestRow(l), width))
	}
	return out, cursorLine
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

func contextItemRow(it *rafikiv1.ContextItem) string {
	name := sanitizeControlChars(it.GetName())
	if name == "" {
		name = "(unnamed)"
	}
	return padTo(name, 30) + padTo(strconv.Itoa(int(it.GetCount())), 5) +
		padTo("~"+fmtTok(it.GetTokens()), 9) + itoa(it.GetBytes()) + " bytes"
}

func contextLargestRow(l *rafikiv1.ContextLargest) string {
	label := sanitizeControlChars(l.GetLabel())
	if label == "" {
		label = "(unnamed)"
	}
	return "  " + padTo("#"+itoa(int64(l.GetOrdinal())), 7) + padTo(label, 34) +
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

func (p *contextPane) groupList() []*rafikiv1.ContextGroup {
	overhead, conversation := p.sectionGroups()
	return append(append([]*rafikiv1.ContextGroup{}, overhead...), conversation...)
}

func contextGroupKey(g *rafikiv1.ContextGroup) string {
	return g.GetSection() + "\x00" + g.GetKind() + "\x00" + g.GetName()
}

// ── keys ────────────────────────────────────────────────────────────────────

func (p *contextPane) move(delta int) {
	groups := p.groupList()
	if len(groups) == 0 {
		p.cur = -1
		return
	}
	if p.cur < 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur+delta, 0), len(groups)-1)
}

func (p *contextPane) toggle() {
	groups := p.groupList()
	if p.cur < 0 || p.cur >= len(groups) {
		return
	}
	g := groups[p.cur]
	if len(g.GetItems()) == 0 {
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
	switch msg.String() {
	case "esc", "ctrl+c", "q":
		c.context = nil
		return nil
	case "up", "k":
		p.move(-1)
	case "down", "j":
		p.move(+1)
	case "enter", "space":
		p.toggle()
	case "r":
		p.loading = true
		p.err = ""
		return c.fetchContextBreakdownCmd(p.childID)
	}
	return nil
}
