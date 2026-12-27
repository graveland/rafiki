// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"io"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
)

const (
	treeReadTimeout     = 30 * time.Second
	treeLiveDebounce    = 250 * time.Millisecond
	treeLiveMaxWait     = time.Second
	treeWatchMaxBackoff = 30 * time.Second
)

type treeLive struct {
	ctx                   context.Context
	cancel                context.CancelFunc
	retry                 time.Duration
	paths                 map[string]bool // value is true for a subtree deletion
	tasks                 map[string]bool
	all                   bool
	deadline, maxDeadline time.Time
}

type treeWatchOpened struct {
	browser   *treeBrowser
	stream    *connect.ServerStreamForClient[rafikiv1.TreeChange]
	err       error
	recovered bool
}

type treeWatchEvent struct {
	treeWatchOpened
	change *rafikiv1.TreeChange
}

type treeLiveTick struct{ browser *treeBrowser }

type treeChangeKind int

const (
	treeMemoryChange treeChangeKind = iota
	treeSubtreeDelete
	treeTaskChange
)

// StopTreeWatch also covers program termination without an overlay key.
func (c *Cockpit) StopTreeWatch() {
	if c.tree != nil && c.tree.live.cancel != nil {
		c.tree.live.cancel()
	}
}

func (c *Cockpit) openTreeWatch(delay time.Duration) tea.Cmd {
	b, client := c.tree, c.client
	ctx := b.live.ctx
	return func() tea.Msg {
		if delay != 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return nil
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		stream, err := client.WatchTree(ctx, connect.NewRequest(&rafikiv1.WatchTreeRequest{}))
		recovered := delay != 0 && err == nil && stream.ResponseHeader().Get(protocol.WatchTreeReadyHeader) == "1"
		if ctx.Err() != nil {
			if stream != nil {
				_ = stream.Close()
			}
			return nil
		}
		return treeWatchOpened{browser: b, stream: stream, err: err, recovered: recovered}
	}
}

func waitTreeChange(open treeWatchOpened) tea.Cmd {
	return func() tea.Msg {
		if open.stream.Receive() {
			return treeWatchEvent{treeWatchOpened: open, change: open.stream.Msg()}
		}
		open.err = open.stream.Err()
		if open.err == nil {
			open.err = io.EOF
		}
		_ = open.stream.Close()
		return treeWatchEvent{treeWatchOpened: open}
	}
}

func (c *Cockpit) applyTreeWatchOpen(msg treeWatchOpened) tea.Cmd {
	if c.tree == nil || c.tree != msg.browser || msg.browser.live.ctx.Err() != nil {
		if msg.stream != nil {
			_ = msg.stream.Close()
		}
		return nil
	}
	if msg.err != nil {
		return c.retryTreeWatch(msg.err)
	}
	if msg.recovered {
		return tea.Batch(waitTreeChange(msg), c.treeWatchRecovered(time.Now()))
	}
	return waitTreeChange(msg)
}

func (c *Cockpit) retryTreeWatch(err error) tea.Cmd {
	live := &c.tree.live
	if live.retry == 0 {
		c.setNotice("Tree watch disconnected; retrying: " + trimRPCError(err))
		live.retry = time.Second
	} else {
		live.retry = min(live.retry*2, treeWatchMaxBackoff)
	}
	return c.openTreeWatch(live.retry)
}

func (c *Cockpit) applyTreeWatchEvent(msg treeWatchEvent) tea.Cmd {
	b := c.tree
	if b == nil || b != msg.browser || b.live.ctx.Err() != nil {
		if msg.err == nil && msg.stream != nil {
			_ = msg.stream.Close()
		}
		return nil
	}
	if msg.err != nil {
		return c.retryTreeWatch(msg.err)
	}
	now := time.Now()
	var recovery, refresh tea.Cmd
	if b.live.retry != 0 {
		// A daemon without the ready header can prove recovery by delivering
		// a change. A quiet stream stays open without resetting the backoff.
		recovery = c.treeWatchRecovered(now)
	}
	path := msg.change.GetPath()
	switch msg.change.GetKind() {
	case "memory":
		if msg.change.GetOp() == recall.OpProposal {
			// A review that is open keeps its list until the user reloads it.
			if b.panel == nil || b.panel.mode != "review" {
				refresh = c.refreshMemoryPending(false)
			}
			break
		}
		kind := treeMemoryChange
		if msg.change.GetOp() == "delete_tree" {
			kind = treeSubtreeDelete
		}
		refresh = c.markTreeStale(path, kind, now)
	case "task":
		if i := strings.LastIndex(path, ".tasks."); i > 0 {
			refresh = c.markTreeStale(path[:i], treeTaskChange, now)
		}
	}
	return tea.Batch(waitTreeChange(msg.treeWatchOpened), recovery, refresh)
}

func (c *Cockpit) treeWatchRecovered(now time.Time) tea.Cmd {
	c.tree.live.retry = 0
	c.tree.live.all = true
	return c.markTreeStale("", treeMemoryChange, now)
}

func treeContains(ancestor, path string) bool {
	return ancestor == "" || path == ancestor || strings.HasPrefix(path, ancestor+".")
}

func (b *treeBrowser) expandedPath(path string) bool {
	for {
		if n := b.nodes[path]; n == nil || !n.expanded {
			return false
		}
		if path == "" {
			return true
		}
		path = treeParent(path)
	}
}

// visiblePath reports whether the path row is in the current view, folded or open.
func (b *treeBrowser) visiblePath(path string) bool {
	if path == "" {
		return true
	}
	if b.nodes[path] == nil || !b.expandedPath(treeParent(path)) {
		return false
	}
	if b.query == "" {
		return true
	}
	for _, line := range b.rows {
		if line.node != nil && line.path == path {
			return true
		}
	}
	return false
}

func (c *Cockpit) markTreeStale(path string, kind treeChangeKind, now time.Time) tea.Cmd {
	b := c.tree
	live := &b.live
	if live.paths == nil {
		live.paths, live.tasks = make(map[string]bool), make(map[string]bool)
	}
	live.paths[path] = live.paths[path] || kind == treeSubtreeDelete
	if kind == treeTaskChange {
		live.tasks[path] = true
	}
	armed := !live.deadline.IsZero()
	if !armed {
		live.maxDeadline = now.Add(treeLiveMaxWait)
	}
	live.deadline = now.Add(treeLiveDebounce)
	if live.deadline.After(live.maxDeadline) {
		live.deadline = live.maxDeadline
	}
	if armed {
		return nil
	}
	return treeLiveTimer(b, treeLiveDebounce)
}

func treeLiveTimer(b *treeBrowser, delay time.Duration) tea.Cmd {
	ctx := b.live.ctx
	return func() tea.Msg {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			return treeLiveTick{browser: b}
		}
	}
}

func (c *Cockpit) refreshStaleTree(msg treeLiveTick, now time.Time) tea.Cmd {
	b := c.tree
	if b == nil || b != msg.browser || b.live.deadline.IsZero() {
		return nil
	}
	live := &b.live
	if delay := live.deadline.Sub(now); delay > 0 {
		return treeLiveTimer(b, delay)
	}
	live.deadline, live.maxDeadline = time.Time{}, time.Time{}
	var cmds []tea.Cmd
	for path, n := range b.nodes {
		visible := n.expanded && b.visiblePath(path)
		// Ancestors carry subtree aggregates. A subtree deletion also changes
		// the contents of descendant levels that survive through task ledgers.
		if live.affects(path, true) {
			n.level.stale = true
			if visible {
				cmds = append(cmds, c.refreshTreePage(treeRead{kind: treePaths, path: path}))
			} else {
				n.expanded = false
				n.level.retirePending()
				n.tasks.retirePending()
			}
		}
		if (live.all || live.tasks[path]) && (n.taskTotal > 0 || b.ledgers[path] != nil) {
			n.tasks.stale = true
			if visible && (n.tasks.loaded || n.tasks.pending != 0) {
				cmds = append(cmds, c.refreshTreePage(treeRead{kind: treeTasks, path: path}))
			}
		}
	}
	if f := b.filtered; f != nil && live.affects(f.query.path, true) {
		if b.visiblePath(f.query.path) {
			cmds = append(cmds, c.refreshTreePage(f.query))
		} else {
			b.clearFiltered()
		}
	}
	if live.all || len(live.tasks) != 0 {
		cmds = append(cmds, c.readTreeLedgers())
	}
	line := b.current()
	if line.task != nil && live.affects(line.path+".tasks."+line.taskRef, true) ||
		line.hasMemory() && (b.opened != nil || b.reading) && live.affects(line.path, false) {
		cmds = append(cmds, c.refreshTreeDetail())
	}
	clear(live.paths)
	clear(live.tasks)
	live.all = false
	return tea.Batch(cmds...)
}

func (live *treeLive) affects(path string, subtree bool) bool {
	if live.all {
		return true
	}
	for changed, deleted := range live.paths {
		if changed == path || subtree && treeContains(path, changed) || deleted && treeContains(changed, path) {
			return true
		}
	}
	return false
}

func (c *Cockpit) refreshTreePage(q treeRead) tea.Cmd {
	b := c.tree
	if !b.visiblePath(q.path) {
		return nil
	}
	var p *treePage
	if q.kind == treeFiltered {
		if b.filtered == nil || b.filtered.query.path != q.path {
			return nil
		}
		p = &b.filtered.level.treePage
	} else {
		n := b.nodes[q.path]
		if n == nil || !n.expanded {
			return nil
		}
		p = &n.level.treePage
		if q.kind == treeTasks {
			p = &n.tasks.treePage
		}
	}
	// Keep the in-flight request's sequence so its snapshot can paint.
	// One dirty bit is enough: the follow-up always starts from page one.
	if p.pending != 0 {
		p.dirty = true
		return nil
	}
	return c.treeReadCmd(b.replacePage(p, q))
}

func (c *Cockpit) refreshTreeDetail() tea.Cmd {
	b := c.tree
	if b.reading {
		b.detailDirty = true
		return nil
	}
	line := b.current()
	b.detailSeq++
	b.reading = true
	q := treeRead{kind: treeTaskDetail, gen: b.gen, seq: b.detailSeq}
	if line.task != nil {
		q.path = line.path + ".tasks." + line.taskRef
	} else {
		q.kind, q.path, q.id = treeDetail, line.path, line.id
		if b.opened.GetPath() == line.path {
			q.id = b.opened.GetId()
		}
	}
	return c.treeReadCmd(q)
}

func (b *treeBrowser) replacePage(p *treePage, q treeRead) treeRead {
	p.stale = true
	q = b.requestPage(p, q)
	q.token, q.replace = "", true
	return q
}
