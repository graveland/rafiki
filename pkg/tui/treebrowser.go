// SPDX-License-Identifier: Apache-2.0

package tui

import (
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

// treeLevel owns one token walk. pending identifies the exact outstanding
// request, even if a collapsed level is reopened with the same token.
type treeLevel struct {
	children []string
	leaves   []*rafikiv1.MemoryRow
	next     string
	seen     map[string]bool
	pending  uint64
	loaded   bool
	failed   bool
}

type treeNode struct {
	total    int64
	updated  *timestamppb.Timestamp
	expanded bool
	level    treeLevel
}

type treeFilterView struct {
	query treeRead
	level treeLevel
}

type treeSelection struct{ path, id string }

type treeLine struct {
	treeSelection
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
)

type treeRead struct {
	kind           treeReadKind
	gen, seq       uint64
	path, name, id string
	edit           bool
	mode           treeFilter
	cutoff         time.Time
	token          string
}

type treeReadResult struct {
	request treeRead
	paths   []*rafikiv1.MemoryPath
	leaves  []*rafikiv1.MemoryRow
	next    string
	memory  *rafikiv1.MemoryRow
	err     error
}

type treeAsk struct {
	path   string
	count  int64
	ids    []string
	hidden int
}

type treeBrowser struct {
	gen, detailSeq, pageSeq uint64
	filtered                *treeFilterView
	nodes                   map[string]*treeNode
	rows                    []treeLine
	cursor, top, detailTop  int
	mode                    treeFilter
	query                   string
	marked                  map[string]treeSelection
	armed                   string
	armedUntil              time.Time
	opened                  *rafikiv1.MemoryRow
	reading                 bool
}

func newTreeBrowser() *treeBrowser {
	return &treeBrowser{marked: make(map[string]treeSelection)}
}

func (b *treeBrowser) refresh() treeRead {
	b.gen++
	b.clearDetail()
	b.clearFiltered()
	root := &treeNode{expanded: true}
	b.nodes = map[string]*treeNode{"": root}
	b.rows = nil
	b.cursor, b.top = 0, 0
	return b.requestPage(&root.level, treeRead{kind: treePaths})
}

func treeParent(path string) string {
	if i := strings.LastIndexByte(path, '.'); i >= 0 {
		return path[:i]
	}
	return ""
}

func (b *treeBrowser) requestPage(level *treeLevel, q treeRead) treeRead {
	b.pageSeq++
	level.pending = b.pageSeq
	q.gen, q.seq, q.token = b.gen, level.pending, level.next
	return q
}

func (b *treeBrowser) applyRead(r *treeReadResult) bool {
	q := r.request
	if q.gen != b.gen {
		return false
	}
	if q.kind == treeDetail {
		if q.seq != b.detailSeq {
			return false
		}
		b.reading = false
		if r.err == nil {
			b.opened = r.memory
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
	if level == nil || level.pending == 0 || level.pending != q.seq {
		return false
	}
	level.pending = 0
	if r.err == nil && r.next != "" && level.seen[r.next] {
		r.err = errors.New("memory listing repeated a page token; press r to refresh")
	}
	if r.err != nil {
		level.next, level.failed = "", true
		if q.kind == treePaths && q.path != "" && !level.loaded {
			b.nodes[q.path].expanded = false
		}
		b.rebuild()
		return true
	}
	if r.next != "" {
		if level.seen == nil {
			level.seen = make(map[string]bool)
		}
		level.seen[r.next] = true
	}
	level.loaded, level.failed, level.next = true, false, r.next
	for _, p := range r.paths {
		path := p.GetPath()
		if path == "" || treeParent(path) != q.path || b.nodes[path] != nil {
			continue
		}
		b.nodes[path] = &treeNode{total: int64(p.GetMemories()), updated: p.GetUpdatedAt()}
		level.children = append(level.children, path)
	}
	for _, m := range r.leaves {
		if m.GetId() != "" && (m.GetPath() == q.path || (q.kind == treeFiltered && strings.HasPrefix(m.GetPath(), q.path+"."))) {
			level.leaves = append(level.leaves, m)
		}
	}
	b.rebuild()
	return true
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

func (b *treeBrowser) cycleFilter(now time.Time) *treeRead {
	// Keep installed path pages for navigation, but retire in-flight pages
	// of the previous view. A pending root open supplies the initial paths.
	for path, n := range b.nodes {
		if path == "" && !n.level.loaded {
			continue
		}
		n.level.pending = 0
		if path != "" && !n.level.loaded {
			n.expanded = false
		}
	}
	if line := b.current(); line.memory != nil && !line.filtered {
		b.selectLine(treeSelection{path: line.path})
	}
	b.clearFiltered()
	b.clearDetail()
	b.mode = (b.mode + 1) % treeFilterCount
	b.rebuild()
	return b.openFilter(now, false)
}

func (b *treeBrowser) openFilter(now time.Time, refresh bool) *treeRead {
	line := b.current()
	f := b.filtered
	if b.mode == treeAll || line.node == nil || (!refresh && f != nil && f.query.path == line.path && !f.level.failed) {
		return nil
	}
	b.clearFiltered()
	b.clearDetail()
	q := treeRead{kind: treeFiltered, path: line.path, mode: b.mode}
	switch b.mode {
	case treeUnverified:
		q.cutoff = now.UTC().AddDate(0, 0, -30)
	case treeUnread:
		q.cutoff = now.UTC().AddDate(0, 0, -90)
	}
	b.filtered = &treeFilterView{query: q}
	q = b.requestPage(&b.filtered.level, q)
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
	b.opened = nil
	b.reading = false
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
					b.rows = append(b.rows, treeLine{treeSelection: treeSelection{m.GetPath(), m.GetId()}, memory: m, level: &f.level, filtered: true})
				}
			}
			if n.expanded {
				walk(&n.level)
			}
		}
		if b.mode == treeAll {
			for _, m := range level.leaves {
				if b.query == "" || strings.Contains(strings.ToLower(m.GetPath()), b.query) {
					b.rows = append(b.rows, treeLine{treeSelection: treeSelection{m.GetPath(), m.GetId()}, memory: m, level: level})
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
		if !n.level.loaded {
			q := b.requestPage(&n.level, treeRead{kind: treePaths, path: line.path})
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
					n.level.pending = 0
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
	if line.memory == nil {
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
	if level == nil || !prefetchLevel(level.next, level.pending != 0, b.cursor, len(b.rows), func(i int) bool {
		return b.rows[i].level == level
	}) {
		return nil
	}
	q := treeRead{kind: treePaths, path: line.path}
	if line.filtered {
		q = b.filtered.query
	} else if line.node != nil {
		q.path = treeParent(line.path)
	}
	q = b.requestPage(level, q)
	return &q
}
