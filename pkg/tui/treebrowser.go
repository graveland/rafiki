// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"strings"
	"time"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type treeFilter int

const (
	treeAll treeFilter = iota
	treeExpired
	treeUnverified
	treeUnread
	treeFilterCount
)

func (f treeFilter) String() string {
	return [...]string{"all", "expired", "unverified", "unread"}[f]
}

const memoryTreePageSize = 200

// treePage owns one token walk. pending identifies the exact outstanding
// request, even if a collapsed level is reopened with the same token.
type treePage struct {
	next    string
	seen    map[string]bool
	pending uint64
	loaded  bool
	failed  bool
	stale   bool
	dirty   bool // a live tick arrived while this request was pending
}

func (p *treePage) retirePending() {
	p.pending, p.dirty = 0, false
}

func (p *treePage) finish(r *treeReadResult) {
	r.dirty = p.dirty
	p.retirePending()
}

type treeLevel struct {
	treePage
	children      []string
	leaves        []*rafikiv1.MemoryRow
	pathsOnly     treePage
	pathsComplete bool
}

func (l *treeLevel) retirePending() {
	l.treePage.retirePending()
	l.pathsOnly.retirePending()
}

func (l *treeLevel) incomplete(mode treeFilter) bool {
	if mode == treeAll {
		return l.failed
	}
	return !l.pathsComplete && (l.pathsOnly.failed || l.failed)
}

type treeNode struct {
	total     int64
	taskTotal int32
	tasks     treeTaskLevel
	updated   *timestamppb.Timestamp
	expanded  bool
	level     treeLevel
}

type treeFilterView struct {
	query treeRead
	level treeLevel
}

type treeSelection struct {
	path, id, taskRef string
	frontier          bool
}

type treeLine struct {
	treeSelection
	task     *rafikiv1.TaskRow
	tasks    *treeTaskLevel
	node     *treeNode
	memory   *rafikiv1.MemoryRow
	level    *treeLevel
	filtered bool
}

type treeReadKind int

const (
	treePaths treeReadKind = iota
	treeFiltered
	treeDetail
	treeTasks
	treeTaskDetail
)

type treeRead struct {
	kind                    treeReadKind
	gen, seq                uint64
	path, name, id          string
	edit, expiry, pathsOnly bool
	meta                    string
	mode                    treeFilter
	cutoff                  time.Time
	token                   string
	replace                 bool
}

type treeReadResult struct {
	request         treeRead
	paths           []*rafikiv1.MemoryPath
	leaves          []*rafikiv1.MemoryRow
	next            string
	memory          *rafikiv1.MemoryRow
	tasks, frontier []*rafikiv1.TaskRow
	err             error
	dirty           bool
}

type treeAsk struct {
	// one is set for a single-memory delete; the other fields describe a
	// subtree or marked-row delete.
	one    *treeLine
	path   string
	count  int64
	ids    []string
	hidden int
	filter *treeFilterView
}

type treeBrowser struct {
	panel                      *memoryPanel
	pending                    []*rafikiv1.PendingMemory
	pendingSeq                 uint64
	pendingBusy, pendingLoaded bool
	pendingNext, pendingError  string
	gen, detailSeq, pageSeq    uint64
	filtered                   *treeFilterView
	nodes                      map[string]*treeNode
	rows                       []treeLine
	cursor, top, detailTop     int
	mode                       treeFilter
	query, meta                string
	writerTranscript           string
	writerSeq                  uint64
	marked                     map[string]treeSelection
	opened                     *rafikiv1.MemoryRow
	reading, detailDirty       bool
	live                       treeLive
	ledgers                    map[string]map[string]int32
	ledgerSeq                  uint64
	ledgerBusy, ledgerDirty    bool
	showAllTasks               bool
	taskMemories               []*rafikiv1.MemoryRow
	taskMemoriesNext           bool
}

func newTreeBrowser() *treeBrowser {
	ctx, cancel := context.WithCancel(context.Background())
	return &treeBrowser{marked: make(map[string]treeSelection), live: treeLive{ctx: ctx, cancel: cancel}}
}

func (b *treeBrowser) refresh() treeRead {
	b.gen++
	b.ledgers, b.ledgerSeq = nil, 0
	b.ledgerBusy, b.ledgerDirty = false, false
	b.clearDetail()
	b.clearFiltered()
	root := &treeNode{expanded: true}
	b.nodes = map[string]*treeNode{"": root}
	b.rows = nil
	b.cursor, b.top = 0, 0
	return b.requestPage(&root.level.treePage, treeRead{kind: treePaths})
}

func treeParent(path string) string {
	if i := strings.LastIndexByte(path, '.'); i >= 0 {
		return path[:i]
	}
	return ""
}

func (b *treeBrowser) requestPage(page *treePage, q treeRead) treeRead {
	b.pageSeq++
	page.pending = b.pageSeq
	q.gen, q.seq, q.token = b.gen, page.pending, page.next
	return q
}

func (b *treeBrowser) applyRead(r *treeReadResult) bool {
	q := r.request
	if q.gen != b.gen {
		return false
	}
	if q.kind == treeTasks {
		return b.applyTasks(r)
	}
	if q.kind == treeDetail || q.kind == treeTaskDetail {
		if q.seq != b.detailSeq {
			return false
		}
		r.dirty = b.detailDirty
		b.reading, b.detailDirty = false, false
		if r.err == nil {
			b.opened = r.memory
			b.taskMemories, b.taskMemoriesNext = r.leaves, r.next != ""
		} else {
			b.opened = nil
			b.taskMemories, b.taskMemoriesNext = nil, false
		}
		return true
	}
	var level *treeLevel
	if q.kind == treeFiltered {
		if f := b.filtered; f != nil && f.query.path == q.path {
			level = &f.level
		}
	} else if n := b.nodes[q.path]; n != nil && n.expanded {
		level = &n.level
	}
	if level == nil {
		return false
	}
	page := &level.treePage
	if q.pathsOnly {
		page = &level.pathsOnly
	}
	if page.pending == 0 || page.pending != q.seq {
		return false
	}
	page.finish(r)
	if r.err == nil && r.next != "" && !q.replace && page.seen[r.next] {
		r.err = errors.New("memory listing repeated a page token; press r to refresh")
	}
	if r.err != nil {
		page.next, page.failed = "", true
		if q.kind == treePaths && q.path != "" && !level.loaded {
			b.nodes[q.path].expanded = false
			b.nodes[q.path].tasks.retirePending()
		}
		b.rebuild()
		return true
	}
	if q.replace {
		*page = treePage{}
		level.leaves = nil
		if q.kind == treePaths {
			keep := make(map[string]bool, len(r.paths))
			for _, row := range r.paths {
				keep[row.GetPath()] = true
			}
			for _, child := range level.children {
				if !keep[child] {
					b.removeBranch(child)
				}
			}
			level.children, level.pathsOnly, level.pathsComplete = nil, treePage{}, false
		}
	}
	if r.next != "" {
		if page.seen == nil {
			page.seen = make(map[string]bool)
		}
		page.seen[r.next] = true
	}
	page.loaded, page.failed, page.next = true, false, r.next
	if q.kind == treePaths && (r.next == "" || (!q.pathsOnly && len(r.leaves) != 0)) {
		level.pathsComplete = true
	}
	for _, p := range r.paths {
		path := p.GetPath()
		if path == "" || treeParent(path) != q.path {
			continue
		}
		n := b.nodes[path]
		if n == nil {
			n = &treeNode{}
			b.nodes[path] = n
		} else if !q.replace {
			continue
		}
		n.total, n.taskTotal, n.updated = int64(p.GetMemories()), p.GetTasks(), p.GetUpdatedAt()
		level.children = append(level.children, path)
	}
	for _, m := range r.leaves {
		if !q.pathsOnly && m.GetId() != "" && (m.GetPath() == q.path || (q.kind == treeFiltered && strings.HasPrefix(m.GetPath(), q.path+"."))) {
			level.leaves = append(level.leaves, m)
		}
	}
	b.rebuild()
	return true
}

func (b *treeBrowser) removeBranch(path string) {
	for _, child := range b.nodes[path].level.children {
		b.removeBranch(child)
	}
	delete(b.nodes, path)
}

// clearFiltered returns a selected result to its scope row before removing
// it. Navigation to a different path keeps the newly selected path instead.
func (b *treeBrowser) clearFiltered() {
	if b.filtered == nil {
		return
	}
	if b.current().filtered {
		b.selectLine(treeSelection{path: b.filtered.query.path})
	}
	b.filtered = nil
	b.rebuild()
}

func (b *treeBrowser) filtering() bool { return b.mode != treeAll || b.meta != "" }

func (b *treeBrowser) cycleFilter(now time.Time) *treeRead {
	b.prepareFilterChange()
	b.mode = (b.mode + 1) % treeFilterCount
	b.rebuild()
	return b.openFilter(now, false)
}

func (b *treeBrowser) prepareFilterChange() {
	// Keep installed path pages for navigation, but retire in-flight pages
	// of the previous view. A pending root open supplies the initial paths.
	for path, n := range b.nodes {
		if path == "" && !n.level.loaded {
			continue
		}
		n.level.retirePending()
		if path != "" && !n.level.loaded {
			n.expanded = false
		}
	}
	if line := b.current(); line.node == nil && !line.filtered {
		b.selectLine(treeSelection{path: line.path})
	}
	b.clearFiltered()
	b.clearDetail()
}

func (b *treeBrowser) openFilter(now time.Time, refresh bool) *treeRead {
	line := b.current()
	f := b.filtered
	if !b.filtering() || line.node == nil || (!refresh && f != nil && f.query.path == line.path && !f.level.failed) {
		return nil
	}
	b.clearFiltered()
	b.clearDetail()
	q := treeRead{kind: treeFiltered, path: line.path, mode: b.mode, meta: b.meta}
	switch b.mode {
	case treeUnverified:
		q.cutoff = now.UTC().AddDate(0, 0, -30)
	case treeUnread:
		q.cutoff = now.UTC().AddDate(0, 0, -90)
	}
	b.filtered = &treeFilterView{query: q}
	q = b.requestPage(&b.filtered.level.treePage, q)
	return &q
}

func (b *treeBrowser) current() treeLine {
	if b.cursor >= 0 && b.cursor < len(b.rows) {
		return b.rows[b.cursor]
	}
	return treeLine{}
}

func (b *treeBrowser) clearDetail() {
	b.detailSeq++
	b.writerSeq++
	b.opened = nil
	b.taskMemories, b.taskMemoriesNext = nil, false
	b.reading, b.detailDirty = false, false
	b.detailTop = 0
}

func (b *treeBrowser) selectLine(sel treeSelection) bool {
	for i, row := range b.rows {
		if row.treeSelection == sel {
			b.cursor = i
			return true
		}
	}
	return false
}

func (b *treeBrowser) rebuild() {
	selected := b.current().treeSelection
	b.rows = b.rows[:0]
	matching := make(map[string]bool)
	if b.query != "" {
		for path := range b.nodes {
			if strings.Contains(strings.ToLower(path), b.query) {
				for p := path; p != "" && !matching[p]; p = treeParent(p) {
					matching[p] = true
				}
			}
		}
	}
	var walk func(*treeLevel)
	walk = func(level *treeLevel) {
		for _, path := range level.children {
			if b.query != "" && !matching[path] {
				continue
			}
			n := b.nodes[path]
			b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path: path}, node: n, level: level})
			if f := b.filtered; f != nil && f.query.path == path {
				for _, m := range f.level.leaves {
					b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path: m.GetPath(), id: m.GetId()}, memory: m, level: &f.level, filtered: true})
				}
			}
			if n.expanded {
				b.taskLines(path, n)
				walk(&n.level)
			}
		}
		if !b.filtering() {
			for _, m := range level.leaves {
				if b.query == "" || strings.Contains(strings.ToLower(m.GetPath()), b.query) {
					b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path: m.GetPath(), id: m.GetId()}, memory: m, level: level})
				}
			}
		}
	}
	if root := b.nodes[""]; root != nil {
		walk(&root.level)
	}
	b.cursor = min(b.cursor, max(0, len(b.rows)-1))
	if !b.selectLine(selected) {
		for p := selected.path; p != ""; p = treeParent(p) {
			if b.selectLine(treeSelection{path: p}) {
				break
			}
		}
	}
	if b.current().treeSelection != selected {
		b.clearDetail()
	}
}

func (b *treeBrowser) open(edit bool) *treeRead {
	line := b.current()
	if line.node != nil && !edit {
		if line.node.expanded || b.mode != treeAll {
			return nil
		}
		n := line.node
		n.expanded = true
		b.rebuild()
		if n.level.stale {
			q := b.replacePage(&n.level.treePage, treeRead{kind: treePaths, path: line.path})
			return &q
		}
		if !n.level.loaded {
			q := b.requestPage(&n.level.treePage, treeRead{kind: treePaths, path: line.path})
			return &q
		}
		return nil
	}
	if line.memory == nil {
		return nil
	}
	b.clearDetail()
	b.reading = true
	return &treeRead{kind: treeDetail, gen: b.gen, seq: b.detailSeq, path: line.path, name: line.memory.GetName(), id: line.id, edit: edit}
}

func (b *treeBrowser) fold() {
	line := b.current()
	if line.node != nil {
		if f := b.filtered; f != nil && (f.query.path == line.path || strings.HasPrefix(f.query.path, line.path+".")) {
			b.clearFiltered()
			if !line.node.expanded {
				return
			}
		}
		if line.node.expanded {
			line.node.expanded = false
			for path, n := range b.nodes {
				if path == line.path || strings.HasPrefix(path, line.path+".") {
					n.level.retirePending()
					n.tasks.retirePending()
					if !n.level.loaded {
						n.expanded = false
					}
				}
			}
			b.rebuild()
			return
		}
	}
	parent := line.path
	if line.task != nil {
		if ref := treeParent(line.taskRef); ref != "" && !line.frontier && b.selectLine(treeSelection{path: parent, taskRef: ref}) {
			b.clearDetail()
			return
		}
	} else if line.memory == nil {
		parent = treeParent(parent)
	} else if line.filtered {
		parent = b.filtered.query.path
	}
	if parent != "" && b.selectLine(treeSelection{path: parent}) {
		b.clearDetail()
	}
}

func (b *treeBrowser) move(delta int) *treeRead {
	cursor := max(0, min(b.cursor+delta, len(b.rows)-1))
	if cursor != b.cursor {
		b.cursor = cursor
		b.clearDetail()
	}
	line := b.current()
	level := line.level
	if level == nil {
		return b.prefetchTasks(line)
	}
	q := treeRead{kind: treePaths, path: line.path}
	page := &level.treePage
	available := page.next
	if line.filtered {
		q = b.filtered.query
	} else if line.node != nil {
		q.path = treeParent(line.path)
		if b.filtering() {
			if level.pathsComplete {
				return b.prefetchTasks(line)
			}
			// Composite tokens are opaque and bound to include_memories. A
			// full path page can hide the transition to previews, so use a
			// separate paths-only cursor and deduplicate the shared prefix.
			q.pathsOnly = true
			page = &level.pathsOnly
			if page.loaded || page.failed {
				available = page.next
			}
		}
	}
	if !prefetchLevel(available, page.pending != 0, b.cursor, len(b.rows), func(i int) bool {
		return b.rows[i].level == level
	}) {
		return b.prefetchTasks(line)
	}
	q = b.requestPage(page, q)
	return &q
}

func (b *treeBrowser) pruneReady() bool {
	f := b.filtered
	return f != nil && f.level.loaded && !f.level.failed && f.level.pending == 0
}

func (b *treeBrowser) filteredMemoryIDs() map[string]bool {
	ids := make(map[string]bool, len(b.filtered.level.leaves))
	for _, row := range b.filtered.level.leaves {
		ids[row.GetId()] = true
	}
	return ids
}
