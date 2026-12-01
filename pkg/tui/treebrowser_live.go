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
	paths, tasks          map[string]bool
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
		refresh = c.markTreeStale(path, false, now)
	case "task":
		if i := strings.LastIndex(path, ".tasks."); i > 0 {
			refresh = c.markTreeStale(path[:i], true, now)
		}
	}
	return tea.Batch(waitTreeChange(msg.treeWatchOpened), recovery, refresh)
}

func (c *Cockpit) treeWatchRecovered(now time.Time) tea.Cmd {
	c.tree.live.retry = 0
	c.tree.live.all = true
	return c.markTreeStale("", false, now)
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

func (c *Cockpit) markTreeStale(path string, task bool, now time.Time) tea.Cmd {
	b := c.tree
	live := &b.live
	if live.paths == nil {
		live.paths, live.tasks = make(map[string]bool), make(map[string]bool)
	}
	live.paths[path] = true
	if task {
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
	affected := func(matches func(string) bool) bool {
		if live.all {
			return true
		}
		for changed := range live.paths {
			if matches(changed) {
				return true
			}
		}
		return false
	}
	for path, n := range b.nodes {
		visible := b.expandedPath(path)
		// Refresh one composite page per affected expanded level. Ancestors
		// carry subtree aggregates and may discover a newly created branch.
		if affected(func(changed string) bool { return treeContains(path, changed) }) {
			n.level.stale = true
			if visible {
				n.level.pathsOnly.pending = 0
				cmds = append(cmds, c.treeReadCmd(b.replacePage(&n.level.treePage, treeRead{kind: treePaths, path: path})))
			} else if n.expanded {
				// Ancestor is folded. Keep this page cached, but require an
				// explicit reopen before drawing it again.
				n.expanded = false
			}
		}
		if (live.all || live.tasks[path]) && (n.taskTotal > 0 || b.ledgers[path] != nil) {
			n.tasks.stale = true
			if visible && (n.tasks.loaded || n.tasks.pending != 0) {
				cmds = append(cmds, c.treeReadCmd(b.replacePage(&n.tasks.treePage, treeRead{kind: treeTasks, path: path})))
			}
		}
	}
	if f := b.filtered; f != nil && affected(func(changed string) bool { return treeContains(f.query.path, changed) }) {
		cmds = append(cmds, c.treeReadCmd(b.replacePage(&f.level.treePage, f.query)))
	}
	if live.all || len(live.tasks) != 0 {
		cmds = append(cmds, c.readTreeLedgers())
	}
	line := b.current()
	if line.task != nil {
		detailPath := line.path + ".tasks." + line.taskRef
		if affected(func(changed string) bool { return treeContains(detailPath, changed) }) {
			cmds = append(cmds, c.treeReadCmd(*b.taskDetail()))
		}
	} else if line.memory != nil && b.opened != nil && affected(func(changed string) bool { return changed == line.path }) {
		cmds = append(cmds, c.treeReadCmd(*b.open(false)))
	}
	clear(live.paths)
	clear(live.tasks)
	live.all = false
	return tea.Batch(cmds...)
}

func (b *treeBrowser) replacePage(p *treePage, q treeRead) treeRead {
	p.stale = true
	q = b.requestPage(p, q)
	q.token, q.replace = "", true
	return q
}
