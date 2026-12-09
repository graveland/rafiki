// SPDX-License-Identifier: Apache-2.0

package conv

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.graveland.dev/rafiki/pkg/convtree"
)

const (
	defaultCacheBytes = 256 << 20
	defaultIdleTTL    = 5 * time.Minute
)

// headState is one observation of a conversation's position, stamped with the
// version of the entry it was installed into. A state with cached unset is an
// invalidation: it carries a version so an in-flight install loses to it, but no
// position.
type headState struct {
	version int64
	cached  bool
	id      string
	at      time.Time
}

// ver is the entry's version: 0 until the first install or invalidation.
func (h *headState) ver() int64 {
	if h == nil {
		return 0
	}
	return h.version
}

// forkEdge is a conversation's immutable foreign edge: the node it borrows its
// history from and the conversation that node belongs to. Both empty means the
// conversation has no edge.
type forkEdge struct {
	convID string
	fromID string
}

// has reports whether the conversation borrows a segment at all.
func (e forkEdge) has() bool { return e.fromID != "" }

// entry is the per-conversation cache state.
type entry struct {
	// writeMu serialises Append and RetractHead while this entry is the
	// conversation's.
	writeMu sync.Mutex
	// head is the entry's cached position and its version in one pointer, so an
	// install is a single compare-and-swap against the exact state a refresh
	// started from: there is no window between winning the version and storing
	// the position. nil means nothing was ever installed.
	head atomic.Pointer[headState]
	// edge is the conversation's immutable fork edge, cached at most once from
	// any State observation of this conversation. It is never cleared: the column
	// it comes from cannot change, so it dies with the entry.
	edge atomic.Pointer[forkEdge]
	// lastAccess and dead are guarded by Store.mu.
	lastAccess time.Time
	// dead is set when the sweep drops this entry, and nothing clears it: a
	// swept entry is dead for good, so no path may install it as the
	// conversation's entry again.
	dead bool
}

// Store is a conversation node cache in front of a Backend. It is safe for
// concurrent use: one writer per conversation, many snapshot readers.
type Store struct {
	backend    Backend
	cacheBytes int64
	ttl        time.Duration
	now        func() time.Time

	mu      sync.Mutex
	lru     *list.List // front = hottest, back = coldest; values are *Node
	nodes   map[string]*list.Element
	charged int64
	// decoded is the estimated heap of the cached nodes' decoded messages
	// (msg.Message.ApproxBytes), which charged does not count: the budget
	// charges the stored JSON only, while each cached node also keeps its
	// decoded form.
	decoded int64
	entries map[string]*entry

	counters cacheCounters
}

// cacheCounters are the Store's cumulative event counts. They are atomics so a
// hot-path increment never widens a critical section and a scrape never takes
// Store.mu for them.
type cacheCounters struct {
	nodeHits, nodeMisses atomic.Uint64
	pathHits, pathMisses atomic.Uint64
	evictions            atomic.Uint64
	entrySweeps          atomic.Uint64
	headServed           atomic.Uint64
	headInstalls         atomic.Uint64
	headInstallRetries   atomic.Uint64
	headNotInstalled     atomic.Uint64
	headInvalidations    atomic.Uint64
}

// CacheStats is a point-in-time view of the Store's cache for monitoring.
// Gauges are read under Store.mu; counters are cumulative since construction.
type CacheStats struct {
	// BudgetBytes is the configured node budget; ChargedBytes is what the
	// budget counts (stored JSON); DecodedBytes estimates the decoded
	// messages the same nodes keep alive. ChargedBytes + DecodedBytes is the
	// closer figure for the cache's real heap.
	BudgetBytes  int64
	ChargedBytes int64
	DecodedBytes int64
	Nodes        int
	Entries      int

	NodeHits, NodeMisses uint64
	// PathHits counts walks answered wholly from the cache; PathMisses counts
	// the walks that fell back to the backend.
	PathHits, PathMisses uint64
	Evictions            uint64
	// EntrySweeps counts per-conversation entries dropped for idleness.
	EntrySweeps uint64
	// HeadServed counts owner reads answered from a fresh cached head with no
	// backend call.
	HeadServed uint64
	// HeadInstalls counts refreshes that installed; HeadInstallRetries counts
	// lost installs that were retried; HeadNotInstalled counts refreshes that
	// gave up and answered uncached.
	HeadInstalls       uint64
	HeadInstallRetries uint64
	HeadNotInstalled   uint64
	HeadInvalidations  uint64
}

// CacheStats returns the cache's current gauges and cumulative counters.
func (s *Store) CacheStats() CacheStats {
	s.mu.Lock()
	st := CacheStats{
		BudgetBytes:  s.cacheBytes,
		ChargedBytes: s.charged,
		DecodedBytes: s.decoded,
		Nodes:        len(s.nodes),
		Entries:      len(s.entries),
	}
	s.mu.Unlock()
	c := &s.counters
	st.NodeHits, st.NodeMisses = c.nodeHits.Load(), c.nodeMisses.Load()
	st.PathHits, st.PathMisses = c.pathHits.Load(), c.pathMisses.Load()
	st.Evictions = c.evictions.Load()
	st.EntrySweeps = c.entrySweeps.Load()
	st.HeadServed = c.headServed.Load()
	st.HeadInstalls = c.headInstalls.Load()
	st.HeadInstallRetries = c.headInstallRetries.Load()
	st.HeadNotInstalled = c.headNotInstalled.Load()
	st.HeadInvalidations = c.headInvalidations.Load()
	return st
}

// NewStore returns a Store over b. Every zero option is the documented
// default, including a negative CacheBytes, which cannot mean "cache nothing":
// a nil Now is time.Now.
func NewStore(b Backend, o Options) *Store {
	if o.CacheBytes <= 0 {
		o.CacheBytes = defaultCacheBytes
	}
	if o.IdleTTL == 0 {
		o.IdleTTL = defaultIdleTTL
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Store{
		backend:    b,
		cacheBytes: o.CacheBytes,
		ttl:        o.IdleTTL,
		now:        o.Now,
		lru:        list.New(),
		nodes:      make(map[string]*list.Element),
		entries:    make(map[string]*entry),
	}
}

// openConfig is what OpenOption mutates.
type openConfig struct {
	lease Lease
	owner bool
}

// OpenOption customises a Handle.
type OpenOption func(*openConfig)

// AsOwner marks the handle as this process's writer for the conversation, which
// is what lets its reads serve the cached head: the writer's own commits refresh
// it, so a warm owner read makes no backend call. A handle without it asks the
// backend for the head on every read, because the conversation's writer may be
// another process.
func AsOwner() OpenOption {
	return func(c *openConfig) { c.owner = true }
}

// WithLease fences the handle's writes on l.
func WithLease(l Lease) OpenOption {
	return func(c *openConfig) { c.lease = l }
}

// Handle is a conversation descriptor. It holds no cache state of its own:
// every call resolves (or recreates) the conversation's entry, so a swept entry
// costs a lock, never a stale answer.
type Handle struct {
	store  *Store
	convID string
	lease  Lease
	owner  bool
}

// Open returns a handle on convID. It performs no I/O: the only work it does is
// the lazy sweep of entries that have been idle past the TTL.
func (s *Store) Open(convID string, opts ...OpenOption) *Handle {
	s.mu.Lock()
	s.sweepLocked()
	s.mu.Unlock()
	var cfg openConfig
	for _, o := range opts {
		o(&cfg)
	}
	return &Handle{store: s, convID: convID, lease: cfg.lease, owner: cfg.owner}
}

// Page reads one page of the conversation's transcript.
//
// It selects the page on the path's refs and fetches only the nodes it returns,
// so a page of a long conversation costs the page, not the conversation. The
// selection is the one Snapshot.Page applies.
func (s *Store) Page(ctx context.Context, convID string, q PageQuery) ([]*Node, error) {
	h := s.Open(convID)
	head, err := h.headID(ctx)
	if err != nil {
		return nil, err
	}
	items, err := h.pathItemsFrom(ctx, head, true)
	if err != nil {
		return nil, err
	}
	transcript := make([]pathItem, 0, len(items))
	for _, it := range items {
		if it.ref.Kind != KindCompactionTail {
			transcript = append(transcript, it)
		}
	}
	kept, err := selectPage(transcript, func(it pathItem) Ref { return it.ref }, q)
	if err != nil {
		return nil, err
	}
	return s.fillItems(ctx, kept)
}

// Transcript reads the conversation's whole transcript.
func (s *Store) Transcript(ctx context.Context, convID string) ([]*Node, error) {
	sn, err := s.Open(convID).Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*Node, 0, len(sn.nodes))
	for n := range sn.Transcript() {
		out = append(out, n)
	}
	return out, nil
}

// touch resolves convID's entry, creating it when absent, and marks it live.
// Entries idle past the TTL are swept here and on every Open, which is the whole
// of the expiry mechanism: no goroutines, no timers.
func (s *Store) touch(convID string) *entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweepLocked()
	e := s.entries[convID]
	if e == nil {
		e = &entry{}
		s.entries[convID] = e
	}
	e.lastAccess = s.now()
	return e
}

// lockEntry resolves convID's entry and takes its write lock, re-resolving
// after the lock so a writer never holds the lock of an entry that was swept
// and replaced. Creation happens only under Store.mu, but that does not make the
// lock unique: a held writeMu can still be swept, so two writers may briefly
// hold the locks of two entries of the same conversation. What keeps that safe
// is the commit's compare-and-swap, which refuses the second writer.
func (h *Handle) lockEntry() *entry {
	for {
		e := h.store.touch(h.convID)
		e.writeMu.Lock()
		if h.store.isLive(h.convID, e) {
			return e
		}
		e.writeMu.Unlock()
	}
}

// isLive reports whether e is still the conversation's entry.
func (s *Store) isLive(convID string, e *entry) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !e.dead && s.entries[convID] == e
}

// sweepLocked drops entries that have been idle past the TTL. Dropping one kills
// it: dead is what tells a handle still holding it that its state is no longer
// the conversation's.
func (s *Store) sweepLocked() {
	now := s.now()
	for id, e := range s.entries {
		if now.Sub(e.lastAccess) > s.ttl {
			e.dead = true
			delete(s.entries, id)
			s.counters.entrySweeps.Add(1)
		}
	}
}

// edgeOf returns convID's fork edge: the entry's cached edge, or one State read
// of the conversation, cached on the entry. A conversation with no edge caches
// an empty edge, so the read happens once per entry rather than once per walk.
func (s *Store) edgeOf(ctx context.Context, convID string) (forkEdge, error) {
	e := s.touch(convID)
	if edge := e.edge.Load(); edge != nil {
		return *edge, nil
	}
	st, err := s.backend.State(ctx, convID)
	if err != nil {
		return forkEdge{}, err
	}
	return s.cacheEdge(e, st), nil
}

// cacheEdge records the edge a State observation carried, and answers the edge
// the entry holds: a first observation wins, because the column is immutable and
// every observation of it agrees.
func (s *Store) cacheEdge(e *entry, st State) forkEdge {
	observed := forkEdge{convID: st.ForkFromConversationID, fromID: st.ForkFromID}
	e.edge.CompareAndSwap(nil, &observed)
	if edge := e.edge.Load(); edge != nil {
		return *edge
	}
	return observed
}

// lookupLocked returns a cached node of THIS conversation. A node id from
// another conversation is a miss, never a hit: the id space is global but a
// conversation's tree is not.
func (s *Store) lookupLocked(convID, id string) (*Node, bool) {
	el, ok := s.nodes[id]
	if !ok {
		return nil, false
	}
	n := el.Value.(*Node)
	if n.ConversationID != convID {
		return nil, false
	}
	return n, true
}

// touchLocked marks a cached node hot.
func (s *Store) touchLocked(id string) {
	if el, ok := s.nodes[id]; ok {
		s.lru.MoveToFront(el)
	}
}

// putLocked inserts a node, charging its stored content, and evicts from the
// cold end past the budget.
func (s *Store) putLocked(n *Node) {
	if _, ok := s.nodes[n.ID]; ok {
		return
	}
	s.nodes[n.ID] = s.lru.PushFront(n)
	s.charged += int64(len(n.Content))
	s.decoded += n.Msg.ApproxBytes()
	for s.charged > s.cacheBytes && s.lru.Len() > 0 {
		s.evictLocked()
	}
}

// evictLocked drops the coldest node. Eviction costs no reader anything:
// snapshots hold node references, so a reader mid-iteration is unaffected, and
// an evicted node is re-fetched through Walk + Fetch.
func (s *Store) evictLocked() {
	el := s.lru.Back()
	if el == nil {
		return
	}
	n := el.Value.(*Node)
	s.lru.Remove(el)
	delete(s.nodes, n.ID)
	s.charged -= int64(len(n.Content))
	s.decoded -= n.Msg.ApproxBytes()
	s.counters.evictions.Add(1)
}

// putNodes caches nodes of convID and keeps the entry warm. A node belonging to
// another conversation is never adopted.
func (s *Store) putNodes(convID string, nodes ...*Node) {
	if len(nodes) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for _, n := range nodes {
		if n == nil || n.ConversationID != convID {
			continue
		}
		s.putLocked(n)
		if e := s.entries[convID]; e != nil {
			e.lastAccess = now
		}
	}
}

// cachedNode returns one cached node of convID.
func (s *Store) cachedNode(convID, id string) (*Node, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.lookupLocked(convID, id)
	if ok {
		s.touchLocked(id)
		s.counters.nodeHits.Add(1)
	} else {
		s.counters.nodeMisses.Add(1)
	}
	return n, ok
}

// cachedPath walks from toward the root entirely out of the cache. ok is false
// on the first miss, which is what sends the caller to the backend. A walk that
// reaches stopAt — a fork's declared foreign node — ends there successfully: the
// borrowed segment is another conversation's, and the cache is keyed by
// conversation.
//
// Recency is applied afterwards, root first and head last, so the head — the
// node every read starts at — ends hottest and eviction drops the oldest part
// of the history rather than the part a reader needs next.
func (s *Store) cachedPath(convID, from string, crossRoots bool, stopAt string) ([]*Node, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rev []*Node
	for id := from; id != "" && id != stopAt; {
		n, ok := s.lookupLocked(convID, id)
		if !ok {
			s.counters.pathMisses.Add(1)
			return nil, false
		}
		rev = append(rev, n)
		switch {
		case n.ParentID != "":
			id = n.ParentID
		case crossRoots && n.DerivedFromID != "":
			id = n.DerivedFromID
		default:
			id = ""
		}
	}
	for i := len(rev) - 1; i >= 0; i-- {
		s.touchLocked(rev[i].ID)
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	s.counters.pathHits.Add(1)
	return rev, true
}

// maxForkSegments bounds how many conversations one walk may cross. It is a
// guard against an edge chain that loops, not a limit anything legitimate
// approaches: a fork of a fork of a fork is three.
const maxForkSegments = 64

// pathFrom returns the chain from fromID toward the root, chronological,
// crossing the conversation's fork edge — and any edge beyond it — one segment
// at a time. A cached walk answers a segment with no backend call; the first
// miss falls back to one Walk and one Fetch of the ids the cache lacks.
//
// An empty from is a fork's empty head, which is its borrowed segment; a from
// naming the fork-from node is the same segment, which is the head RequestAt is
// handed on a fork's first turn.
func (h *Handle) pathFrom(ctx context.Context, from string, crossRoots bool) ([]*Node, error) {
	items, err := h.pathItemsFrom(ctx, from, crossRoots)
	if err != nil {
		return nil, err
	}
	return h.store.fillItems(ctx, items)
}

// pathItem is one node of a path as the walk saw it: always its Ref, and the
// node itself only where the cache already held it. A reader that wants a
// subset of a long path selects on the refs and fetches just those nodes.
type pathItem struct {
	conv string
	ref  Ref
	node *Node
}

// pathItemsFrom is pathFrom without the content fetch: it returns the path's
// items, chronological, with a node attached only where the cache supplied one.
func (h *Handle) pathItemsFrom(ctx context.Context, from string, crossRoots bool) ([]pathItem, error) {
	edge, err := h.store.edgeOf(ctx, h.convID)
	if err != nil {
		return nil, err
	}
	segConv, segFrom := h.convID, from
	if from == "" || from == edge.fromID {
		if !edge.has() {
			return nil, nil
		}
		segConv, segFrom = edge.convID, edge.fromID
	}

	var out []pathItem
	for segment := 0; ; segment++ {
		if segment >= maxForkSegments {
			return nil, fmt.Errorf("conv: walk: more than %d fork segments from conversation %s",
				maxForkSegments, h.convID)
		}
		segEdge, err := h.store.edgeOf(ctx, segConv)
		if err != nil {
			return nil, err
		}
		stopAt := segEdge.fromID

		var items []pathItem
		if path, ok := h.store.cachedPath(segConv, segFrom, crossRoots, stopAt); ok {
			items = make([]pathItem, len(path))
			for i, n := range path {
				items[i] = pathItem{conv: segConv, ref: n.Ref, node: n}
			}
		} else {
			refs, err := h.store.backend.Walk(ctx, segConv, segFrom, crossRoots)
			if err != nil {
				return nil, err
			}
			if len(refs) == 0 {
				return nil, fmt.Errorf("conv: walk: node %s not in conversation %s", segFrom, segConv)
			}
			// Walk answers head-first; the path is chronological.
			items = make([]pathItem, len(refs))
			for i, r := range refs {
				items[len(refs)-1-i] = pathItem{conv: segConv, ref: r}
			}
		}
		if len(items) == 0 {
			// UNREACHABLE under the model, kept as a defensive no-progress step:
			// an empty segment means segFrom == segEdge.fromID, i.e. a
			// conversation whose fork_from names one of its OWN nodes. A
			// fork_from is always a node of another conversation
			// (checkAddForkFromRow, and capture's insert only ever crosses an
			// edge), so the walk below always has at least the borrowed
			// segment's rows to prepend. Crossing is still bounded by
			// maxForkSegments, so a backend that broke the invariant loops no
			// further than any other chain.
			segConv, segFrom = segEdge.convID, segEdge.fromID
			continue
		}
		out = append(items, out...)

		first := items[0].ref
		next := first.ParentID
		if next == "" && crossRoots {
			next = first.DerivedFromID
		}
		if next == "" {
			return out, nil
		}
		if next != stopAt {
			return nil, fmt.Errorf("conv: walk: node %s leaves conversation %s by an undeclared edge",
				first.ID, segConv)
		}
		segConv, segFrom = segEdge.convID, segEdge.fromID
	}
}

// fillItems resolves every item to a node, keeping the nodes the walk already
// had and fetching the rest, one conversation at a time. Each conversation's
// refs go to nodesFor head-first, which is the order it applies recency in.
func (s *Store) fillItems(ctx context.Context, items []pathItem) ([]*Node, error) {
	out := make([]*Node, len(items))
	type group struct {
		refs []Ref
		at   []int
	}
	groups := make(map[string]*group)
	var order []string
	for i := len(items) - 1; i >= 0; i-- {
		it := items[i]
		if it.node != nil {
			out[i] = it.node
			continue
		}
		g := groups[it.conv]
		if g == nil {
			g = &group{}
			groups[it.conv] = g
			order = append(order, it.conv)
		}
		g.refs = append(g.refs, it.ref)
		g.at = append(g.at, i)
	}
	for _, conv := range order {
		g := groups[conv]
		nodes, err := s.nodesFor(ctx, conv, g.refs)
		if err != nil {
			return nil, err
		}
		for k, n := range nodes {
			out[g.at[k]] = n
		}
	}
	return out, nil
}

// nodesFor resolves refs, head-first, to nodes, fetching the ones the cache
// does not hold in one call.
func (s *Store) nodesFor(ctx context.Context, convID string, refs []Ref) ([]*Node, error) {
	out := make([]*Node, len(refs))
	var missing []string
	s.mu.Lock()
	for i, r := range refs {
		if n, ok := s.lookupLocked(convID, r.ID); ok {
			out[i] = n
			s.counters.nodeHits.Add(1)
			continue
		}
		s.counters.nodeMisses.Add(1)
		missing = append(missing, r.ID)
	}
	for i := len(refs) - 1; i >= 0; i-- {
		if out[i] != nil {
			s.touchLocked(refs[i].ID)
		}
	}
	s.mu.Unlock()
	if len(missing) == 0 {
		return out, nil
	}
	fetched, err := s.backend.Fetch(ctx, convID, missing)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*Node, len(fetched))
	for _, n := range fetched {
		if n.ConversationID == convID {
			byID[n.ID] = n
		}
	}
	s.putNodes(convID, fetched...)
	for i, r := range refs {
		if out[i] != nil {
			continue
		}
		n, ok := byID[r.ID]
		if !ok {
			return nil, fmt.Errorf("conv: fetch: node %s not in conversation %s", r.ID, convID)
		}
		out[i] = n
	}
	return out, nil
}

// nodeRef returns one node's ref, from the cache or the backend.
func (s *Store) nodeRef(ctx context.Context, convID, id string) (Ref, error) {
	if n, ok := s.cachedNode(convID, id); ok {
		return n.Ref, nil
	}
	fetched, err := s.backend.Fetch(ctx, convID, []string{id})
	if err != nil {
		return Ref{}, fmt.Errorf("read node %s: %w", id, err)
	}
	for _, n := range fetched {
		if n.ID == id && n.ConversationID == convID {
			s.putNodes(convID, n)
			return n.Ref, nil
		}
	}
	return Ref{}, fmt.Errorf("node %s not in conversation %s", id, convID)
}

// node returns one node of convID, from the cache or the backend, and nil when
// the conversation does not hold it.
func (s *Store) node(ctx context.Context, convID, id string) (*Node, error) {
	if n, ok := s.cachedNode(convID, id); ok {
		return n, nil
	}
	n, err := s.FetchNode(ctx, convID, id)
	if n != nil {
		s.putNodes(convID, n)
	}
	return n, err
}

// FetchNode reads a node by its owning conversation and ID, independent of the
// current head, fork ancestry and cache. It returns nil if the node is absent.
func (s *Store) FetchNode(ctx context.Context, convID, id string) (*Node, error) {
	fetched, failures, err := s.FetchNodes(ctx, convID, []string{id})
	if err != nil {
		return nil, err
	}
	return fetched[id], failures[id]
}

// FetchNodes reads exact nodes owned by convID in one backend call, bypassing
// the cache and head. Absent nodes are omitted; decode failures are keyed by ID.
func (s *Store) FetchNodes(ctx context.Context, convID string, ids []string) (map[string]*Node, FetchRowErrors, error) {
	fetched, err := s.backend.Fetch(ctx, convID, ids)
	var failures FetchRowErrors
	if err != nil && !errors.As(err, &failures) {
		return nil, nil, fmt.Errorf("read nodes in %s: %w", convID, err)
	}
	out := make(map[string]*Node, len(fetched))
	for _, n := range fetched {
		if n.ConversationID == convID {
			out[n.ID] = n
		}
	}
	return out, failures, nil
}

// State returns the conversation's position, always from the backend and never
// through the cached head: it carries ClearPending, which is not cached. The
// read also caches the conversation's fork edge, which is immutable.
func (h *Handle) State(ctx context.Context) (State, error) {
	e := h.store.touch(h.convID)
	st, err := h.store.backend.State(ctx, h.convID)
	if err != nil {
		return State{}, err
	}
	h.store.cacheEdge(e, st)
	return st, nil
}

// headID returns the conversation's head: for an owner, the entry's cached head
// while it is fresh; otherwise the answer of one refresh, which also leaves the
// entry holding what it read.
func (h *Handle) headID(ctx context.Context) (string, error) {
	e := h.store.touch(h.convID)
	if hs := e.head.Load(); h.owner && hs != nil && hs.cached && h.store.now().Sub(hs.at) <= h.store.ttl {
		h.store.counters.headServed.Add(1)
		return hs.id, nil
	}
	st, _, err := h.store.refresh(ctx, h.convID)
	if err != nil {
		return "", err
	}
	return st.HeadID, nil
}

// maxRefreshAttempts bounds how many times refresh retries a lost install
// before it answers without installing.
const maxRefreshAttempts = 4

// refreshAfterCommit is what a write does once its commit is durable. The write
// has happened whether or not the backend can answer now or the cache accepted
// what was read, so a refresh that failed or did not install is absorbed by
// invalidating the cached head: the next read asks the backend.
func (s *Store) refreshAfterCommit(ctx context.Context, convID string) {
	if _, installed, err := s.refresh(ctx, convID); err != nil || !installed {
		s.invalidate(convID)
	}
}

// refresh is the only place a cached head is installed. It reads the backend's
// State once per iteration and installs it with one compare-and-swap against the
// entry state the iteration began from; a lost swap or a dead entry restarts the
// loop with a fresh read, so nothing but a backend read in the same iteration is
// ever installed. A future caller that needs a computed state rather than the
// backend's can add a parameter then.
//
// Installing is an optimisation, not a requirement, for a non-owner read: after
// maxRefreshAttempts lost installs the state last read is returned with
// installed false, a correct answer that was just not cached. That bounds the
// loop under concurrent installers, which would otherwise be able to starve a
// reader. A write whose refresh did not install invalidates instead.
//
// A write never installs its own commit result. It calls refresh after its
// commit, so "is my commit newer than yours" is never asked: the cache only ever
// holds a state some refresh read from the backend and won the swap for.
//
// How each stale-read finding is impossible:
//
//	F1/R1  a delayed publication installs an older head: a write refreshes
//	       (reads the backend) instead of publishing its commit result.
//	R3     an empty entry never learns, an in-flight read installs the
//	       pre-commit head: the install is a swap against the state the read
//	       began from, every install and invalidation replaces that state, so a
//	       read that began before the commit's refresh loses.
//	R4     a writer's stale State observation overwrites a newer commit: writers
//	       install nothing but through refresh's swap.
//	R5/R6  a delayed commit outranks a newer one; active reads keep the stale
//	       entry warm: no commit result is ever installed, and a head installed
//	       more than the idle TTL ago is refreshed whatever touched the entry
//	       since. The TTL runs from the install, which follows the State read, so
//	       a cached head lags a commit by at most one TTL.
//
// The version orders this process's observations only. Another daemon's commits
// are not seen until the cached head is older than the TTL.
func (s *Store) refresh(ctx context.Context, convID string) (st State, installed bool, err error) {
	for attempt := 0; ; attempt++ {
		e := s.touch(convID)
		old := e.head.Load()
		st, err = s.backend.State(ctx, convID)
		if err != nil {
			return State{}, false, err
		}
		s.cacheEdge(e, st)
		if s.install(convID, e, old, st) {
			s.counters.headInstalls.Add(1)
			return st, true, nil
		}
		if attempt+1 >= maxRefreshAttempts {
			s.counters.headNotInstalled.Add(1)
			return st, false, nil
		}
		s.counters.headInstallRetries.Add(1)
	}
}

// install swaps e's head from old to next, and fails when e is no longer the
// conversation's entry or its head is no longer old. The identity check and the
// swap share Store.mu with the sweep, so a dead entry can never win.
func (s *Store) install(convID string, e *entry, old *headState, next State) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.dead || s.entries[convID] != e {
		return false
	}
	return e.head.CompareAndSwap(old, &headState{
		version: old.ver() + 1,
		cached:  true,
		id:      next.HeadID,
		at:      s.now(),
	})
}

// invalidate drops the conversation's cached position without installing one:
// the replacement state carries a newer version, so a refresh that began before
// it loses its swap.
func (s *Store) invalidate(convID string) {
	s.mu.Lock()
	e := s.entries[convID]
	s.mu.Unlock()
	if e == nil {
		return
	}
	for {
		old := e.head.Load()
		if e.head.CompareAndSwap(old, &headState{version: old.ver() + 1}) {
			s.counters.headInvalidations.Add(1)
			return
		}
	}
}

// Working returns the working path: the chain from the head to the nearest
// root, chronological.
func (h *Handle) Working(ctx context.Context) ([]*Node, error) {
	head, err := h.headID(ctx)
	if err != nil {
		return nil, err
	}
	return h.pathFrom(ctx, head, false)
}

// Snapshot returns the conversation's whole tree, crossing every root.
func (h *Handle) Snapshot(ctx context.Context) (*Snapshot, error) {
	head, err := h.headID(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := h.pathFrom(ctx, head, true)
	if err != nil {
		return nil, err
	}
	return &Snapshot{nodes: nodes}, nil
}

// RequestAt returns the working path ending at headID, minus working positions
// [trimFrom, trimTo) when both are set. It reads no conversation state: the
// caller names the head it is replaying, which must belong to this
// conversation.
func (h *Handle) RequestAt(ctx context.Context, headID string, trimFrom, trimTo *int) ([]*Node, error) {
	h.store.touch(h.convID)
	nodes, err := h.pathFrom(ctx, headID, false)
	if err != nil {
		return nil, err
	}
	if trimFrom == nil || trimTo == nil {
		return nodes, nil
	}
	lo, hi := *trimFrom, *trimTo
	if lo < 0 {
		lo = 0
	}
	if hi > len(nodes) {
		hi = len(nodes)
	}
	if lo >= hi {
		return nodes, nil
	}
	kept := make([]*Node, 0, len(nodes)-(hi-lo))
	kept = append(kept, nodes[:lo]...)
	kept = append(kept, nodes[hi:]...)
	return kept, nil
}

// NodeByProviderMessageID returns the newest node an upstream message id names,
// always from the backend.
//
// A provider message id is not unique — `ConvBackend.ByProviderMessageID` orders
// `ordinal DESC LIMIT 1` — and the cache cannot know which duplicates exist, so
// it answers nothing from memory: a cached node is only the newest among the
// nodes this process happens to hold. Capture uses this node as
// `previous_message_id`, so a cheaper answer is not worth a wrong attachment.
func (h *Handle) NodeByProviderMessageID(ctx context.Context, providerMessageID string) (*Node, bool, error) {
	h.store.touch(h.convID)
	n, ok, err := h.store.backend.ByProviderMessageID(ctx, h.convID, providerMessageID)
	if err != nil || !ok {
		return nil, ok, err
	}
	h.store.putNodes(h.convID, n)
	return n, true, nil
}

// Roots returns the conversation's parent-less nodes, newest ordinal first.
func (h *Handle) Roots(ctx context.Context) ([]*Node, error) {
	h.store.touch(h.convID)
	roots, err := h.store.backend.Roots(ctx, h.convID)
	if err != nil {
		return nil, err
	}
	h.store.putNodes(h.convID, roots...)
	return roots, nil
}

// NodesByHash returns the refs of the nodes the conversation holds under
// hashes.
func (h *Handle) NodesByHash(ctx context.Context, hashes []convtree.Hash) (map[convtree.Hash]Ref, error) {
	h.store.touch(h.convID)
	return h.store.backend.Lookup(ctx, h.convID, hashes)
}
