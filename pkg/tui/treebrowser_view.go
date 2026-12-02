// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type treePrompt struct {
	kind    string
	input   textinput.Model
	target  treeLine
	base    *rafikiv1.MemoryRow
	content *textarea.Model
	submit  func(string) tea.Cmd
}

func (p *treePrompt) update(msg tea.Msg) tea.Cmd {
	var cmd tea.Cmd
	if p.content != nil {
		*p.content, cmd = p.content.Update(msg)
	} else {
		p.input, cmd = p.input.Update(msg)
	}
	return cmd
}

func (a *treeAsk) prompt() string {
	if a.one != nil {
		return fmt.Sprintf("delete %s/%s? d or y = yes, any other key cancels", a.one.path, a.one.memory.GetName())
	}
	if a.ids != nil {
		if a.hidden != 0 {
			return fmt.Sprintf("delete %d marked memories (%d not shown)? y/n", len(a.ids), a.hidden)
		}
		return fmt.Sprintf("delete %d marked memories? y/n", len(a.ids))
	}
	return fmt.Sprintf("delete %d memories under %s? y/n", a.count, a.path)
}

func (c *Cockpit) treeView() string {
	width, height := max(1, c.width), max(1, c.height)
	b := c.tree
	if id := b.writerTranscript; id != "" {
		return styleFocusBadge.Render(clip("Last writer transcript | Esc back", width)) + "\n" + c.readonlyTranscript(id, width, max(1, height-1))
	}
	if b.panel != nil {
		return c.memoryPanelView(width, height)
	}
	header := "Memory tree | " + b.pendingBadge()
	if b.nodes[""].level.incomplete(b.mode) {
		header += " | Root listing incomplete"
	}
	header += " | filter: " + b.mode.String()
	if b.meta != "" {
		header += " + metadata"
	}
	if b.filtered != nil {
		header += " | under " + b.filtered.query.path
	}
	if b.query != "" {
		header += " | path: " + b.query
	}
	if len(b.marked) != 0 {
		header += fmt.Sprintf(" | %d marked", len(b.marked))
	}
	footer := c.treeFooter()
	bodyHeight := max(0, height-1-len(footer))
	lines := []string{styleFocusBadge.Render(clip(sanitizeControlChars(header), width))}
	if bodyHeight != 0 {
		railWidth := b.width(width)
		detail := b.detailView(max(1, width-railWidth-1), bodyHeight)
		left := b.railView(railWidth, bodyHeight)
		if railWidth == 0 {
			detail = left
		}
		lines = append(lines, joinColumns(left, detail, railWidth, max(1, width-railWidth-1), bodyHeight, true))
	}
	for _, line := range footer[:min(len(footer), height-1)] {
		lines = append(lines, clip(line, width))
	}
	return strings.Join(lines, "\n")
}

func (c *Cockpit) treeFooter() []string {
	status := c.notice
	if status == "" {
		status = c.treeDraft.failure
	}
	var lines []string
	switch {
	case c.treeDraft.discardAsk:
		lines = []string{styleWarn.Render("Discard the unsaved memory draft? y/n")}
	case c.treeDraft.fresh != nil:
		lines = []string{styleWarn.Render("Memory changed: o overwrite / r reload / e edit again / esc keep draft")}
	case c.treeAsk != nil:
		lines = []string{styleWarn.Render(sanitizeControlChars(c.treeAsk.prompt()))}
	case c.treeRelease != nil:
		lines = []string{styleWarn.Render(sanitizeControlChars(fmt.Sprintf("Release task %s claim held by %s? y/n", c.treeRelease.GetHandle(), c.treeRelease.GetAssignee())))}
	case c.treePrompt != nil:
		if p := c.treePrompt; p.content != nil {
			p.content.SetWidth(max(1, c.width-2))
			p.content.SetHeight(max(1, min(4, c.height-3)))
			label := "Task content"
			if p.submit != nil {
				label = "Replace dirs and remotes (JSON)"
			}
			lines = append([]string{label + " | Ctrl+S save / Esc cancel"}, strings.Split(p.content.View(), "\n")...)
		} else {
			p.input.SetWidth(max(1, c.width-2))
			lines = []string{p.input.View()}
		}
	case c.treeBusy || c.treeDraft.busy:
		lines = []string{styleMeta.Render("Working…  Esc closes the browser")}
	default:
		if edit := c.treeDraft.edit; edit != nil {
			lines = append(lines, styleWarn.Render(sanitizeControlChars("Unsaved draft: e reopen / q discard | "+edit.base.GetPath()+"/"+edit.base.GetName())))
		}
		if c.tree.current().task != nil {
			lines = append(lines, "e content  s status  N name  b blockers  c release  x drop  + child  a show/hide finished")
		} else if c.tree.current().node != nil && c.tree.current().node.taskTotal > 0 {
			lines = append(lines, "a show/hide completed and dropped task subtrees")
		}
		lines = append(lines,
			"Enter open  ← fold  e edit  n new  m move  v verify  d delete  D subtree",
			"u expiry  w writer transcript  F metadata  A root task  T name project ledger",
			"P review  S trash  B render preview  I project identity  M move tree  U reverse move",
			"Space mark  X delete marked  f filter  / path  PgUp/PgDn read  r refresh  esc/"+c.keys.TreeToggle.Help().Key+" close")
	}
	for _, text := range strings.Split(sanitizeControlChars(status), "\n") {
		for _, row := range foldToWidth(text, max(1, c.width)) {
			lines = append(lines, styleMeta.Render(row))
		}
	}
	return lines
}

func (b *treeBrowser) rowText(line treeLine) string {
	indent := strings.Repeat("  ", strings.Count(line.path, "."))
	if t := line.task; t != nil {
		indent += strings.Repeat("  ", 1+strings.Count(t.GetHandle(), "."))
		title := t.GetName()
		if title == "" {
			title = t.GetContent()
		}
		mark := ""
		if line.frontier {
			mark = "* "
		}
		return indent + mark + taskGlyph(t.GetStatus()) + " " + t.GetHandle() + " " + sanitizeControlChars(strings.SplitN(title, "\n", 2)[0])
	}
	if line.memory != nil {
		mark := " "
		if _, marked := b.marked[line.id]; marked {
			mark = "*"
		}
		name := line.memory.GetName()
		if line.filtered {
			indent = strings.Repeat("  ", strings.Count(b.filtered.query.path, "."))
			if line.path != b.filtered.query.path {
				name = strings.TrimPrefix(line.path, b.filtered.query.path+".") + "/" + name
			}
		}
		return indent + "  " + mark + " " + sanitizeControlChars(name)
	}
	label := line.path[strings.LastIndexByte(line.path, '.')+1:]
	fold := "+"
	if line.node.expanded {
		fold = "-"
	}
	if line.node.level.incomplete(b.mode) || line.node.tasks.failed {
		fold = "!" + fold
	}
	text := fmt.Sprintf("%s%s %s (%d)", indent, fold, label, line.node.total)
	if n := line.node.taskTotal; n > 0 {
		text += fmt.Sprintf(" | %d tasks", n)
	}
	if rollup := taskRollup(b.ledgers[line.path]); rollup != "" {
		text += " | " + rollup
	}
	return text
}

func (b *treeBrowser) width(width int) int {
	if width < 5 {
		return 0
	}
	longest := railMin
	for _, line := range b.rows {
		longest = max(longest, 2+ansi.StringWidth(b.rowText(line)))
	}
	return min(longest, max(1, width*railMaxPct/100), width-2)
}

func (b *treeBrowser) railView(width, height int) string {
	if len(b.rows) == 0 {
		switch {
		case b.nodes[""].level.pending != 0:
			return "Loading memories…"
		case b.nodes[""].level.incomplete(b.mode):
			return "Memory listing incomplete; press r to refresh"
		case b.query != "":
			return "No matching paths"
		default:
			return "No memory paths"
		}
	}
	top, visible := railWindow(len(b.rows), b.cursor, b.top, height)
	b.top = top
	var rows []string
	markers := visible < len(b.rows) && height >= 3
	if markers {
		rows = append(rows, treeScrollMarker("↑", top))
	}
	for i, line := range b.rows[top : top+visible] {
		label := b.rowText(line)
		if top+i == b.cursor {
			rows = append(rows, styleFocusBadge.Render(clip("> "+label, max(1, width))))
		} else {
			rows = append(rows, clip("  "+label, max(1, width)))
		}
	}
	if markers {
		rows = append(rows, treeScrollMarker("↓", len(b.rows)-top-visible))
	}
	return strings.Join(rows, "\n")
}

func treeScrollMarker(arrow string, hidden int) string {
	if hidden == 0 {
		return ""
	}
	return styleMeta.Render(arrow)
}

func treeTimestamp(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return "-"
	}
	return ts.AsTime().Format(time.RFC3339)
}

func (b *treeBrowser) detailView(width, height int) string {
	line := b.current()
	m := b.opened
	if m == nil {
		m = line.memory
	}
	var text string
	switch {
	case line.task != nil:
		text = b.taskDetailText(line.task)
	case b.reading && b.opened == nil:
		text = "Loading memory…"
	case m != nil:
		meta := m.GetMetaJson()
		var pretty bytes.Buffer
		if json.Indent(&pretty, []byte(meta), "", "  ") == nil {
			meta = pretty.String()
		}
		writer := strings.TrimSpace(strings.Join([]string{m.GetUpdatedByChildId(), m.GetUpdatedByConversationId()}, " "))
		if writer == "" {
			writer = "-"
		}
		body := m.GetBody()
		if m.GetTruncated() {
			body = "Truncated preview (Enter to read full body)\n" + body
		} else if b.opened == nil {
			body = "Outline preview (Enter to read full body)\n" + body
		}
		text = fmt.Sprintf("%s/%s\nVersion: %d | Size: %d bytes\nCreated: %s\nUpdated: %s\nVerified: %s\nValid until: %s\nRead: %s\nLast writer: %s\nMeta:\n%s\n\n%s",
			m.GetPath(), m.GetName(), m.GetVersion(), m.GetSize(), treeTimestamp(m.GetCreatedAt()),
			treeTimestamp(m.GetUpdatedAt()), treeTimestamp(m.GetVerifiedAt()), treeTimestamp(m.GetValidUntil()),
			treeTimestamp(m.GetReadAt()), writer, meta, body)
	case line.node != nil:
		text = fmt.Sprintf("%s\n%d memories in subtree\nLast update: %s", line.path, line.node.total, treeTimestamp(line.node.updated))
		if n := line.node; n.taskTotal > 0 {
			text += fmt.Sprintf("\n%d tasks in subtree", n.taskTotal)
			if rollup := taskRollup(b.ledgers[line.path]); rollup != "" {
				text += "\nLedger: " + rollup
			}
			if n.tasks.pending != 0 {
				text += "\nLoading tasks…"
			}
			if n.tasks.failed {
				text += "\nTask listing incomplete; reopen or press r to refresh"
			}
		}
		switch {
		case line.node.level.pending != 0 || line.node.level.pathsOnly.pending != 0:
			text += "\nLoading memories…"
		case line.node.level.incomplete(b.mode):
			text += "\nMemory listing incomplete; refresh in All mode"
		}
		if f := b.filtered; f != nil && f.query.path == line.path {
			switch {
			case f.level.pending != 0:
				text += "\nLoading subtree matches…"
			case f.level.failed:
				text += "\nSubtree listing incomplete; press r to refresh"
			case f.level.loaded && f.level.next == "":
				text += fmt.Sprintf("\n%d matching memories in subtree", len(f.level.leaves))
			}
		}
	default:
		text = "Select a path or memory. Press n to create a memory."
	}
	var rows []string
	for _, raw := range strings.Split(sanitizeControlChars(text), "\n") {
		if raw == "" {
			rows = append(rows, "")
		} else {
			rows = append(rows, foldToWidth(raw, width)...)
		}
	}
	b.detailTop = max(0, min(b.detailTop, len(rows)-height))
	rows = rows[b.detailTop:min(b.detailTop+height, len(rows))]
	rows = append(rows, make([]string, height-len(rows))...)
	return strings.Join(rows, "\n")
}

func (b *treeBrowser) taskDetailText(task *rafikiv1.TaskRow) string {
	meta, _ := json.MarshalIndent(task.GetMetadata(), "", "  ")
	text := fmt.Sprintf("Task %s in %s\nName: %s\nStatus: %s\nAssignee: %s\nBlockers: %s\nMetadata: %s\n\n%s",
		task.GetHandle(), b.current().path, task.GetName(), task.GetStatus(), task.GetAssignee(), strings.Join(task.GetBlockedBy(), " "), meta, task.GetContent())
	if reason := task.GetDropReason(); reason != "" {
		text += "\nDrop reason: " + reason
	}
	text += "\n\nTask memories:"
	if b.reading {
		text += " loading…"
	}
	for _, row := range b.taskMemories {
		text += "\n" + row.GetPath() + "/" + row.GetName()
	}
	if b.taskMemoriesNext {
		text += "\nMore outlines in the task's memory subtree"
	}
	return text
}
