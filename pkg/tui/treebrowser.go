// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"errors"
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

const memoryTreePageSize = 200

type treeWalk struct {
	rows  []*rafikiv1.MemoryRow
	token string
	seen  map[string]bool
}

// advance follows only the opaque token, even when a page contributes no
// displayable rows. No partial listing is published on a failed walk.
func (w *treeWalk) advance(r *treeReadResult, exact bool) []treeRead {
	if r.err != nil {
		return nil
	}
	for _, row := range r.leaves {
		if !exact || row.GetPath() == r.request.path {
			w.rows = append(w.rows, row)
		}
	}
	if r.next == "" {
		return nil
	}
	if w.seen[r.next] {
		r.err = errors.New("memory listing repeated a page token; press r to refresh")
		return nil
	}
	if w.seen == nil {
		w.seen = make(map[string]bool)
	}
	w.seen[r.next] = true
	w.token = r.next
	q := r.request
	q.token = w.token
	return []treeRead{q}
}

type treeNode struct {
	children         []string
	direct, total    int64
	updated          *timestamppb.Timestamp
	expanded, loaded bool
	walk             *treeWalk
	leaves           []*rafikiv1.MemoryRow
}

type treeFilterView struct {
	path     string
	walk     *treeWalk
	rows     []*rafikiv1.MemoryRow
	complete bool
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
	gen, detailSeq, filterSeq uint64
	filtered                  *treeFilterView
	nodes                     map[string]*treeNode
	rows                      []treeLine
	cursor, top, detailTop    int
	mode                      treeFilter
	query                     string
	marked                    map[string]treeSelection
	armed                     string
	armedUntil                time.Time
	loading                   bool
	opened                    *rafikiv1.MemoryRow
	reading                   bool
}

func newTreeBrowser() *treeBrowser {
	return &treeBrowser{marked: make(map[string]treeSelection)}
}

func (b *treeBrowser) refresh() treeRead {
	b.gen++
	b.loading = true
	b.clearDetail()
	b.clearFiltered()
	for _, node := range b.nodes {
		node.walk = nil
	}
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
	b.rebuild()
	return b.loadListings(now)
}

func (b *treeBrowser) loadListings(now time.Time) []treeRead {
	if b.mode != treeAll {
		return b.syncFilter(now)
	}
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

func (b *treeBrowser) applyRead(r *treeReadResult, now time.Time) ([]treeRead, bool) {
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
	case treeLeaves:
		n := b.nodes[q.path]
		if b.mode != treeAll || n == nil || n.walk == nil || n.walk.token != q.token {
			return nil, false
		}
		if next := n.walk.advance(r, true); next != nil {
			return next, true
		}
		if r.err != nil {
			n.expanded = false
		} else {
			n.loaded = true
			n.leaves = n.walk.rows
			b.pruneExactMarks(q.path, n.leaves)
		}
		n.walk = nil
		b.rebuild()
	case treeFiltered:
		f := b.filtered
		if f == nil || q.seq != b.filterSeq || f.walk == nil || f.walk.token != q.token {
			return nil, false
		}
		if next := f.walk.advance(r, false); next != nil {
			return next, true
		}
		if r.err == nil {
			f.rows, f.complete = f.walk.rows, true
		}
		f.walk = nil
		b.rebuild()
	case treeDetail:
		if q.seq != b.detailSeq {
			return nil, false
		}
		b.reading = false
		if r.err == nil {
			b.opened = r.memory
		}
	}
	return nil, true
}

func (b *treeBrowser) pruneExactMarks(path string, rows []*rafikiv1.MemoryRow) {
	if len(b.marked) == 0 {
		return
	}
	live := make(map[string]bool, len(rows))
	for _, row := range rows {
		live[row.GetId()] = true
	}
	for id, mark := range b.marked {
		if mark.path == path && !live[id] {
			delete(b.marked, id)
		}
	}
}

// clearFiltered returns a selected result to its scope row before removing
// it. Navigation to a different path keeps the newly selected path instead.
func (b *treeBrowser) clearFiltered() {
	if b.filtered == nil {
		return
	}
	if b.current().memory != nil {
		b.selectLine(treeSelection{path: b.filtered.path})
	}
	b.filtered = nil
	b.rebuild()
}

func (b *treeBrowser) cycleFilter(now time.Time) []treeRead {
	if b.mode == treeAll {
		if line := b.current(); line.memory != nil {
			b.selectLine(treeSelection{path: line.path})
		}
		for _, node := range b.nodes {
			node.walk = nil
		}
		// Reject an exact-path page even if that path starts loading again
		// after cycling back to all before the old reply arrives.
		if !b.loading {
			b.gen++
		}
	}
	b.clearFiltered()
	b.clearDetail()
	b.mode = (b.mode + 1) % treeFilterCount
	b.rebuild()
	return b.loadListings(now)
}

func (b *treeBrowser) syncFilter(now time.Time) []treeRead {
	if b.mode == treeAll || b.loading {
		return nil
	}
	line := b.current()
	if line.memory != nil || (b.filtered != nil && b.filtered.path == line.path && line.node != nil) {
		return nil
	}
	b.clearFiltered()
	if line.node == nil {
		return nil
	}
	b.filterSeq++
	b.filtered = &treeFilterView{path: line.path, walk: &treeWalk{}}
	var cutoff time.Time
	switch b.mode {
	case treeUnverified:
		cutoff = now.UTC().AddDate(0, 0, -30)
	case treeUnread:
		cutoff = now.UTC().AddDate(0, 0, -90)
	}
	return []treeRead{{kind: treeFiltered, gen: b.gen, seq: b.filterSeq, path: line.path, mode: b.mode, cutoff: cutoff}}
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
	var walk func(string)
	walk = func(path string) {
		if b.query != "" && !matching[path] {
			return
		}
		n := b.nodes[path]
		b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path: path}, node: n})
		if b.filtered != nil && b.filtered.path == path {
			for _, m := range b.filtered.rows {
				b.rows = append(b.rows, treeLine{treeSelection: treeSelection{m.GetPath(), m.GetId()}, memory: m})
			}
		}
		if !n.expanded {
			return
		}
		if b.mode == treeAll && (b.query == "" || strings.Contains(strings.ToLower(path), b.query)) {
			for _, m := range n.leaves {
				b.rows = append(b.rows, treeLine{treeSelection: treeSelection{path, m.GetId()}, memory: m})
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
	if b.mode != treeAll || n.direct == 0 || n.loaded || n.walk != nil || b.loading {
		return nil
	}
	n.walk = &treeWalk{}
	return &treeRead{kind: treeLeaves, gen: b.gen, path: path}
}

func (b *treeBrowser) open(edit bool) *treeRead {
	line := b.current()
	if line.node != nil && !edit {
		line.node.expanded = true
		b.rebuild()
		return b.loadLeaves(line.path)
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
	if line.node != nil && line.node.expanded {
		line.node.expanded = false
		b.rebuild()
		return
	}
	parent := line.path
	if line.memory == nil {
		parent = treeParent(parent)
	} else if b.filtered != nil {
		parent = b.filtered.path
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
