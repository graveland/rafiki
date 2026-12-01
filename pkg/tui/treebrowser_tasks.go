// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"strings"

	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

type treeTaskLevel struct {
	treePage
	rows, frontier []*rafikiv1.TaskRow
}

type treeTaskSummary struct {
	browser  *treeBrowser
	gen, seq uint64
	ledgers  []*rafikiv1.LedgerRow
	err      error
}

func (c *Cockpit) readTreeLedgers() tea.Cmd {
	b, client := c.tree, c.client
	if b.ledgerBusy {
		b.ledgerDirty = true
		return nil
	}
	b.ledgerBusy = true
	b.ledgerSeq++
	gen, seq, parent := b.gen, b.ledgerSeq, b.live.ctx
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(parent, treeReadTimeout)
		defer cancel()
		resp, err := client.ListLedgers(ctx, connect.NewRequest(&rafikiv1.ListLedgersRequest{}))
		msg := treeTaskSummary{browser: b, gen: gen, seq: seq, err: err}
		if err == nil {
			msg.ledgers = resp.Msg.GetLedgers()
		}
		return msg
	}
}

func (c *Cockpit) applyTreeLedgers(msg treeTaskSummary) tea.Cmd {
	b := c.tree
	if b == nil || msg.browser != b || msg.gen != b.gen || msg.seq != b.ledgerSeq {
		return nil
	}
	dirty := b.ledgerDirty
	b.ledgerBusy, b.ledgerDirty = false, false
	var cmds []tea.Cmd
	if dirty {
		cmds = append(cmds, c.readTreeLedgers())
	}
	if msg.err != nil {
		c.setNotice(trimRPCError(msg.err))
		return tea.Batch(cmds...)
	}
	b.ledgers = make(map[string]map[string]int32, len(msg.ledgers))
	for _, row := range msg.ledgers {
		b.ledgers[row.GetScope()] = row.GetCounts()
	}
	b.rebuild()
	// An external add can turn an already-expanded directory into a ledger.
	for path, n := range b.nodes {
		if _, ok := b.ledgers[path]; ok && b.expandedPath(path) && !n.tasks.loaded && !n.tasks.failed && n.tasks.pending == 0 {
			cmds = append(cmds, c.treeReadCmd(b.replacePage(&n.tasks.treePage, treeRead{kind: treeTasks, path: path})))
		}
	}
	return tea.Batch(cmds...)
}

func taskRollup(counts map[string]int32) string {
	var parts []string
	for _, status := range []string{"in_progress", "blocked", "completed", "failed", "orphaned", "pending", "dropped"} {
		if count := counts[status]; count != 0 {
			glyph := taskGlyph(status)
			if status == "dropped" {
				glyph = "–"
			}
			parts = append(parts, fmt.Sprintf("%s%d", glyph, count))
		}
	}
	return strings.Join(parts, " ")
}

func (b *treeBrowser) taskLines(path string, n *treeNode) {
	level := &n.tasks
	hidden := make(map[string]bool, len(level.rows))
	known := make(map[string]bool, len(level.rows))
	for _, row := range level.rows {
		handle := row.GetHandle()
		known[handle] = true
		hidden[handle] = !b.showAllTasks && (row.GetStatus() == "completed" || row.GetStatus() == "dropped" || hidden[treeParent(handle)])
	}
	appendRow := func(row *rafikiv1.TaskRow, frontier bool) {
		b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path: path, taskRef: row.GetHandle(), frontier: frontier}, task: row, tasks: level})
	}
	for _, row := range level.frontier {
		// Before its ordinary page arrives, a nested frontier shortcut must not
		// expose a task whose parent might hide the subtree.
		handle := row.GetHandle()
		if hidden[handle] || (!b.showAllTasks && treeParent(handle) != "" && !known[handle]) {
			continue
		}
		appendRow(row, true)
	}
	for _, row := range level.rows {
		if !hidden[row.GetHandle()] {
			appendRow(row, false)
		}
	}
}

func (b *treeBrowser) prefetchTasks(line treeLine) *treeRead {
	level := line.tasks
	if line.node != nil && line.node.expanded {
		level = &line.node.tasks
	}
	if level == nil || !prefetchLevel(level.next, level.pending != 0, b.cursor, len(b.rows), func(i int) bool {
		row := b.rows[i]
		return (row.tasks == level && !row.frontier) || (row.node != nil && &row.node.tasks == level)
	}) {
		return nil
	}
	q := b.requestPage(&level.treePage, treeRead{kind: treeTasks, path: line.path})
	return &q
}

func (b *treeBrowser) applyTasks(r *treeReadResult) bool {
	q := r.request
	n := b.nodes[q.path]
	if n == nil || !b.expandedPath(q.path) || n.tasks.pending != q.seq {
		return false
	}
	level := &n.tasks
	level.finish(r)
	if r.err == nil && r.next != "" && !q.replace && level.seen[r.next] {
		r.err = fmt.Errorf("task listing repeated a page token; press r to refresh")
	}
	if r.err != nil {
		level.next, level.failed = "", true
		return true
	}
	if q.token == "" {
		level.rows, level.frontier, level.seen = nil, r.frontier, make(map[string]bool)
	}
	if r.next != "" {
		level.seen[r.next] = true
	}
	level.rows = append(level.rows, r.tasks...)
	level.loaded, level.failed, level.stale, level.next = true, false, false, r.next
	b.rebuild()
	return true
}

func readTreeTasks(ctx context.Context, client rafikiv1connect.ControlClient, r *treeReadResult) {
	q := r.request
	resp, err := client.ListTasks(ctx, connect.NewRequest(&rafikiv1.ListTasksRequest{
		Ledger: q.path, IncludeDropped: true, Limit: memoryTreePageSize, PageToken: q.token,
	}))
	if err != nil {
		r.err = err
		return
	}
	r.tasks, r.next = resp.Msg.GetTasks(), resp.Msg.GetNextPageToken()
	if q.token == "" {
		frontier, err := client.TaskFrontier(ctx, connect.NewRequest(&rafikiv1.TaskFrontierRequest{Ledger: q.path, Limit: memoryTreePageSize}))
		if err != nil {
			r.err = err
			return
		}
		r.frontier = frontier.Msg.GetTasks()
	}
}

func (b *treeBrowser) taskDetail() *treeRead {
	line := b.current()
	if line.task == nil {
		return nil
	}
	b.clearDetail()
	b.reading = true
	return &treeRead{kind: treeTaskDetail, gen: b.gen, seq: b.detailSeq, path: line.path + ".tasks." + line.taskRef}
}

func (c *Cockpit) handleTreeTaskKey(k string, line treeLine) (tea.Cmd, bool) {
	task := line.task
	switch k {
	case "s":
		if task.GetStatus() == "dropped" {
			return nil, true
		}
		statuses := [...]string{"pending", "in_progress", "blocked", "completed", "failed"}
		next := statuses[0]
		for i, status := range statuses {
			if task.GetStatus() == status {
				next = statuses[(i+1)%len(statuses)]
				break
			}
		}
		return c.mutateTreeTask(line, "task status", next), true
	case "e":
		input := textarea.New()
		input.Prompt = ""
		input.ShowLineNumbers = false
		original := task.GetContent()
		input.SetValue(original)
		if input.Value() != original {
			c.setNotice("task editor cannot preserve the existing content; task unchanged")
			return nil, true
		}
		input.SetHeight(4)
		c.treePrompt = &treePrompt{kind: "task content", target: line, content: &input}
		return input.Focus(), true
	case "N":
		return c.promptTree("task name", "Task name: ", task.GetName()), true
	case "b":
		return c.promptTree("task blockers", "Blocker refs: ", strings.Join(task.GetBlockedBy(), " ")), true
	case "c":
		if task.GetAssignee() != "" {
			c.treeRelease = task
		}
		return nil, true
	case "x":
		return c.promptTree("task drop", "Drop reason: ", ""), true
	case "+":
		return c.promptTree("task add", "Child task content: ", ""), true
	default:
		return nil, false
	}
}

func (c *Cockpit) mutateTreeTask(line treeLine, action, value string) tea.Cmd {
	if action != "task content" {
		value = strings.TrimSpace(value)
	}
	if (action == "task drop" || action == "task add") && value == "" {
		return nil
	}
	ledger, ref, client := line.path, line.taskRef, c.client
	return c.treeMutation(func(ctx context.Context) treeMutationResult {
		var err error
		switch action {
		case "task status":
			_, err = client.UpdateTasks(ctx, connect.NewRequest(&rafikiv1.UpdateTasksRequest{Ledger: ledger, Changes: []*rafikiv1.TaskStatusChange{{Ref: ref, Status: value}}}))
		case "task content":
			_, err = client.SetTaskContent(ctx, connect.NewRequest(&rafikiv1.SetTaskContentRequest{Ledger: ledger, Ref: ref, Content: value}))
		case "task name":
			_, err = client.SetTaskName(ctx, connect.NewRequest(&rafikiv1.SetTaskNameRequest{Ledger: ledger, Ref: ref, Name: value}))
		case "task blockers":
			_, err = client.SetTaskBlockedBy(ctx, connect.NewRequest(&rafikiv1.SetTaskBlockedByRequest{Ledger: ledger, Ref: ref, Blockers: strings.Fields(value)}))
		case "task release":
			_, err = client.ReleaseTask(ctx, connect.NewRequest(&rafikiv1.ReleaseTaskRequest{Ledger: ledger, Ref: ref}))
		case "task drop":
			_, err = client.DropTask(ctx, connect.NewRequest(&rafikiv1.DropTaskRequest{Ledger: ledger, Ref: ref, Reason: value}))
		case "task add":
			_, err = client.AddTasks(ctx, connect.NewRequest(&rafikiv1.AddTasksRequest{Ledger: ledger, Parent: ref, Items: []*rafikiv1.NewTaskItem{{Content: value}}}))
		}
		return treeMutationResult{err: err, taskScope: ledger, notice: "Task ledger updated"}
	})
}

func (c *Cockpit) promptTreeRootTask(scope string) tea.Cmd {
	cmd := c.promptTree("task add", "Root task content: ", "")
	c.treePrompt.target = treeLine{treeSelection: treeSelection{path: scope}}
	return cmd
}
