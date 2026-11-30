// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"slices"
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

func (f treeFilter) includes(m *rafikiv1.MemoryRow, now time.Time) bool {
	switch f {
	case treeExpired:
		return m.GetValidUntil() != nil && !m.GetValidUntil().AsTime().After(now)
	case treeUnverified:
		return m.GetVerifiedAt() == nil || m.GetVerifiedAt().AsTime().Before(now.AddDate(0, 0, -30))
	case treeUnread:
		return m.GetReadAt() == nil || m.GetReadAt().AsTime().Before(now.AddDate(0, 0, -90))
	default:
		return true
	}
}

type treeNode struct {
	children                  []string
	direct, total             int64
	updated                   *timestamppb.Timestamp
	expanded, loaded, loading bool
	leaves                    []*rafikiv1.MemoryRow
}

type treeSelection struct{ path, id string }

type treeLine struct {
	treeSelection
	node   *treeNode
	memory *rafikiv1.MemoryRow
}

type treeReadKind int

const (
	treePaths treeReadKind = iota
	treeLeaves
	treeDetail
)

type treeRead struct {
	kind           treeReadKind
	gen, seq       uint64
	path, name, id string
	edit           bool
}

type treeReadResult struct {
	request treeRead
	paths   []*rafikiv1.MemoryPath
	leaves  []*rafikiv1.MemoryRow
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
	gen, detailSeq         uint64
	nodes                  map[string]*treeNode
	rows                   []treeLine
	cursor, top, detailTop int
	mode                   treeFilter
	query                  string
	marked                 map[string]treeSelection
	armed                  string
	armedUntil             time.Time
	loading                bool
	opened                 *rafikiv1.MemoryRow
	reading                bool
}

func newTreeBrowser() *treeBrowser {
	return &treeBrowser{marked: make(map[string]treeSelection)}
}

func (b *treeBrowser) refresh() treeRead {
	b.gen++
	b.loading = true
	b.clearDetail()
	return treeRead{kind: treePaths, gen: b.gen}
}

func treeParent(path string) string {
	if i := strings.LastIndexByte(path, '.'); i >= 0 {
		return path[:i]
	}
	return ""
}

func (b *treeBrowser) applyPaths(paths []*rafikiv1.MemoryPath, now time.Time) []treeRead {
	old := b.nodes
	b.nodes = map[string]*treeNode{"": {expanded: true}}
	var ensure func(string) *treeNode
	ensure = func(path string) *treeNode {
		if n := b.nodes[path]; n != nil {
			return n
		}
		parent := ensure(treeParent(path))
		parent.children = append(parent.children, path)
		n := &treeNode{expanded: old[path] != nil && old[path].expanded}
		b.nodes[path] = n
		return n
	}
	for _, p := range paths {
		if p.GetPath() == "" {
			continue
		}
		n := ensure(p.GetPath())
		n.direct = int64(p.GetMemories())
		for path := p.GetPath(); path != ""; path = treeParent(path) {
			a := b.nodes[path]
			a.total += int64(p.GetMemories())
			if p.GetUpdatedAt() != nil && (a.updated == nil || p.GetUpdatedAt().AsTime().After(a.updated.AsTime())) {
				a.updated = p.GetUpdatedAt()
			}
		}
	}
	for _, n := range b.nodes {
		slices.Sort(n.children)
	}
	for id, marked := range b.marked {
		if b.nodes[marked.path] == nil {
			delete(b.marked, id)
		}
	}
	b.rebuild(now)
	var requests []treeRead
	for path, node := range b.nodes {
		if path != "" && node.expanded {
			if req := b.loadLeaves(path); req != nil {
				requests = append(requests, *req)
			}
		}
	}
	return requests
}

func (b *treeBrowser) applyRead(r treeReadResult, now time.Time) ([]treeRead, bool) {
	q := r.request
	if q.gen != b.gen {
		return nil, false
	}
	switch q.kind {
	case treePaths:
		b.loading = false
		if r.err == nil {
			return b.applyPaths(r.paths, now), true
		}
		// A refresh supersedes previous leaf requests even if the refresh fails.
		for _, n := range b.nodes {
			n.loading = false
		}
	case treeLeaves:
		n := b.nodes[q.path]
		if n == nil || !n.loading {
			return nil, false
		}
		n.loading = false
		if r.err != nil {
			n.expanded = false
		} else {
			n.loaded = true
			live := make(map[string]bool)
			for _, m := range r.leaves {
				if m.GetPath() == q.path {
					n.leaves = append(n.leaves, m)
					live[m.GetId()] = true
				}
			}
			for id, mark := range b.marked {
				if mark.path == q.path && !live[id] {
					delete(b.marked, id)
				}
			}
			slices.SortFunc(n.leaves, func(a, b *rafikiv1.MemoryRow) int { return strings.Compare(a.GetName(), b.GetName()) })
		}
		b.rebuild(now)
	case treeDetail:
		if q.seq != b.detailSeq {
			return nil, false
		}
		b.reading = false
		if r.err == nil {
			b.opened = r.memory
			if n := b.nodes[q.path]; n != nil {
				for i, m := range n.leaves {
					if m.GetId() == q.id {
						n.leaves[i] = r.memory
						break
					}
				}
			}
		}
	}
	return nil, true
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

func (b *treeBrowser) rebuild(now time.Time) {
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
	var walk func(string)
	walk = func(path string) {
		if b.query != "" && !matching[path] {
			return
		}
		n := b.nodes[path]
		b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path: path}, node: n})
		if !n.expanded {
			return
		}
		if b.query == "" || strings.Contains(strings.ToLower(path), b.query) {
			for _, m := range n.leaves {
				if b.mode.includes(m, now) {
					b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path, m.GetId()}, memory: m})
				}
			}
		}
		for _, child := range n.children {
			walk(child)
		}
	}
	if root := b.nodes[""]; root != nil {
		for _, path := range root.children {
			walk(path)
		}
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

func (b *treeBrowser) loadLeaves(path string) *treeRead {
	n := b.nodes[path]
	if n.direct == 0 || n.loaded || n.loading || b.loading {
		return nil
	}
	n.loading = true
	return &treeRead{kind: treeLeaves, gen: b.gen, path: path}
}

func (b *treeBrowser) open(edit bool, now time.Time) *treeRead {
	line := b.current()
	if line.node != nil && !edit {
		line.node.expanded = true
		b.rebuild(now)
		return b.loadLeaves(line.path)
	}
	if line.memory == nil {
		return nil
	}
	b.clearDetail()
	b.reading = true
	return &treeRead{kind: treeDetail, gen: b.gen, seq: b.detailSeq, path: line.path, name: line.memory.GetName(), id: line.id, edit: edit}
}

func (b *treeBrowser) fold(now time.Time) {
	line := b.current()
	if line.node != nil && line.node.expanded {
		line.node.expanded = false
		b.rebuild(now)
		return
	}
	parent := line.path
	if line.memory == nil {
		parent = treeParent(parent)
	}
	if parent != "" && b.selectLine(treeSelection{path: parent}) {
		b.clearDetail()
	}
}

func (b *treeBrowser) move(delta int) {
	cursor := max(0, min(b.cursor+delta, len(b.rows)-1))
	if cursor != b.cursor {
		b.cursor = cursor
		b.clearDetail()
	}
}
