// SPDX-License-Identifier: Apache-2.0

// Package rail is the cockpit's tree: which children exist, how they are
// related, what each is doing, and which of them need you.
//
// Like package session it is a pure state machine over events -- no bubbletea,
// no network, no clock beyond the cursor floor. That is what lets the attention
// arithmetic in attention.go be tested exactly, which matters because a wrong
// badge is a wrong number rather than a crash and will not announce itself.
package rail

import (
	"sort"
	"strings"
	"sync"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// ParentLabel is the daemon-written label carrying a child's parent id. The
// daemon also writes rafiki/root; the rail does not need it, because it
// reconstructs the tree from parent edges.
const ParentLabel = "rafiki/parent"

// NativeSubagentLabel marks a child summary as a Claude Code Task subagent the
// proxy synthesized from a captured thread, rather than a child rafiki spawned.
const NativeSubagentLabel = "rafiki/native-subagent"

// LiveStatuses is every protocol.Status except "exited". "running" is a
// script child's steady state between spawn and exit.
// The rail seeds from an unfiltered ListChildren (exited rows included); this
// list is the set of states a row can be in while its child is up.
func LiveStatuses() []string {
	return []string{
		"spawning", "idle", "streaming", "running", "tool_running",
		"compacting", "maintenance", "batch_wait", "blocked_ui", "shutting_down",
	}
}

// Working reports whether a child is mid-flight: streaming a reply, executing
// a tool, compacting its context, or — for a script child — its whole run.
// "running" is a script's steady state between spawn and exit (a script never
// streams; its whole life is one run) and IS working: the daemon set it once
// at spawn and nothing moves it until the process ends, so the spinners and
// every "is it working" predicate must treat it as one.
// batch_wait is deliberately absent: a child
// parked on a provider Batch API is waiting on hours-scale work that has
// already been submitted, so it must not spin.
func Working(status string) bool {
	switch status {
	case "streaming", "running", "tool_running", "compacting", "maintenance":
		return true
	}
	return false
}

// Node is one child's row.
type Node struct {
	ChildID  string
	Name     string
	ParentID string
	Depth    int

	// Status is the last known agent state, one of protocol.Status's ten
	// values.
	Status string
	Kind   string // protocol kind: "claude" | "fundi". "pi" is retired; an old row still renders. Empty until seeded.

	// Native marks a Claude Code Task subagent the proxy synthesized from a
	// captured thread. It is a bounded sidebar returning one tool_result into
	// its parent's context, not a budgeted cross-process agent, and the tree
	// must not imply otherwise.
	Native bool
	// CloseProtected marks a child that close must not touch.
	CloseProtected bool
	Exited         bool
	ExitCode       *int32
	Retrying       bool

	// DisplayState/WaitingOn/DisplayMsg are the operator-facing display state
	// from ChildSummary (protocol.DisplayState), seeded by Seed and updated by
	// the operator_state event fold. They are DISTINCT from Status: Status is
	// recovery's resume signal and the machine's own view, while these say what
	// a human should see. WaitingOn is non-empty exactly when DisplayState is
	// "waiting"; DisplayMsg is the one-line human sentence, "" otherwise.
	DisplayState string
	WaitingOn    string
	DisplayMsg   string

	// StatusThrough is the highest ordinal already folded into Status/Exited/
	// ExitCode/Retrying, a SEPARATE watermark for the same reason CostThrough
	// and CtxThrough are: the rail and focus subscriptions overlap on the
	// durable tier, so the same agent_status/child_exited/retry can arrive
	// twice, out of order relative to each other's delivery. Without this gate
	// an older delivery landing after a newer one flips the glyph backwards
	// until the correct state re-arrives -- the rail's own spinner/checkmark
	// visibly flickering out of sync with reality. HasStatusFloor admits the
	// first status-bearing event even at ordinal 0.
	StatusThrough  int32
	HasStatusFloor bool

	// SessionID is the child's session id as ListChildren reports it: a
	// conversation UUID for a fundi child, the backend's own session id for a
	// claude child. Nothing addresses the ledger by it -- the ledger belongs to
	// the child that owns it.
	SessionID string

	// Cwd is the child's working directory, from ListChildren. It has no
	// event-stream source -- ChildSpawned carries no cwd -- so a freshly
	// spawned child shows it only once the cockpit's reseed-on-unknown-child
	// path re-seeds from ListChildren.
	Cwd string

	// Model is the child's model id as the daemon reports it ("provider/model"),
	// from ListChildren. Empty until seeded.
	Model string

	// WorkspaceTools is the workspace tools mode the daemon RESOLVED AT SPAWN for
	// a claude child, from ListChildren: "" (Claude Code's built-ins) or
	// "rafiki". A rail row is the snapshot a spawn is reconstructed from, so a
	// model switch reads it here to RE-DECLARE the source's mode — "" is the
	// built-ins and is sent as the native pin, because the daemon's default would
	// otherwise decide again and change the child's tools mid-conversation.
	WorkspaceTools string

	// Result is the child's stored verdict (ChildSummary.result) as ListChildren
	// reports it: a top-level agent's latest agent_result, cleared by the
	// daemon when its next turn starts. It seeds the transcript's result block
	// when the client attached after the verdict was recorded: the verdict
	// event is live on the event log only for a session already watching, so
	// the summary is the backfill for a fresh pane.
	Result string

	// Latest is the highest ordinal known to exist for this child; it drives the
	// activity indicator. RailCursor is the highest ordinal RECEIVED on the rail
	// stream and is the reconnect resume point. Seen is the highest delivered to
	// the focus session while focused, and is the attention watermark.
	// CountedThrough is the highest ordinal already counted into Attention.
	//
	// Conflating any of these is how a badge double-counts across a reconnect.
	Latest         int32
	RailCursor     int32
	Seen           int32
	CountedThrough int32
	HasSeen        bool

	// Cost is this child's spend in USD, summed from turn_end. CostThrough is
	// the highest ordinal already added, and is a SEPARATE watermark from
	// Latest/RailCursor/Seen/CountedThrough for the same reason those are
	// separate from each other: the rail and focus subscriptions overlap on
	// the durable tier, so the same turn_end arrives twice and a sum with no
	// watermark doubles the bill.
	Cost         float64
	CostThrough  int32
	HasCostFloor bool

	// CostLive is the RUNNING total for the turn currently in flight, from
	// the latest AssistantMessage.cost_usd -- reset to 0 the instant a
	// TurnEnd for this child lands and folds its final value into Cost. A
	// human watching the cockpit sees TotalCost() move on every LLM reply
	// instead of only at the end of a whole exchange.
	//
	// This only ever moves for whichever child is currently FOCUSED: the
	// rail-wide subscription (Types(), wired into the rail stream by
	// pkg/tui/streams) deliberately excludes assistant_message -- see
	// Types()'s doc -- so it never reaches this field for an unfocused row.
	// Only the focused child's own dedicated event stream carries
	// AssistantMessage. Every other row's Cost only advances at TurnEnd,
	// same as before this field existed. Do not read CostLive on an
	// unfocused row as "the fleet's live spend" -- it is simply never
	// updated there.
	CostLive float64

	// MaxCost is this child's spend cap in USD, or 0 when it has none --
	// mirroring childstore.Session.MaxCost's own zero-means-unlimited
	// convention rather than protocol.ChildSummary's pointer, since a rail
	// row is a plain snapshot with nothing to distinguish nil from unset.
	MaxCost float64

	// MaxChildren is this child's live-descendant cap, copied from
	// ChildSummary.max_children. Unlike MaxCost it is a plain int rather than
	// a pointer: there is no "unset" to tell apart, because 0 is a real value
	// meaning the child may not spawn at all.
	MaxChildren int

	// ExecutorSet is the child's stored executor set (ids, or the literal
	// "all") and ExecutorSetKnown tells an empty set apart from a legacy
	// selector row whose reach ChildSummary.executor_set does not describe.
	ExecutorSet      []string
	ExecutorSetKnown bool

	// SecretSet is the child's stored secret patterns; an empty set is none.
	SecretSet []string

	// ClaudeMCPServers and ClaudeTools are a claude child's stored selection of
	// Claude Code's own MCP servers and built-in tools. TRI-STATE: the Known
	// flag says the summary carried the list at all, a known empty list means
	// none, and an unknown one is absent (the daemon's default). Both are kept
	// so a settings checklist can open with the stored choice and a model
	// switch can re-declare it.
	ClaudeMCPServers      []string
	ClaudeMCPServersKnown bool
	ClaudeTools           []string
	ClaudeToolsKnown      bool

	// Notify is the child's stored wake policy: "" or "result" ("all" is
	// normalized to "" by the daemon).
	Notify string

	// ContextWarning is the child's stored warning level: "" is the adaptive
	// default, otherwise a fraction of the window.
	ContextWarning string

	// Routing is the child's stored routing spec in canonical form, empty
	// when none. It is a READ-ONLY hint for the settings modal: SetRouting
	// merges a delta and does not return the updated rail row.
	Routing string

	// CtxOverhead is the estimate of what every request carries before any
	// conversation, from ChildSummary.context_overhead_tokens. HasCtxOverhead
	// keeps an unmeasured agent distinct from a measured zero.
	CtxOverhead    int64
	HasCtxOverhead bool
	// OverheadWarning says why the overhead needs attention, empty when it
	// does not.
	OverheadWarning string

	// CtxTokens is the context size implied by the last completed turn --
	// InputTokens + CacheReadTokens + CacheWriteTokens, the prompt size the
	// NEXT call will carry, same semantics as the compaction boundary's
	// PreTokens.
	//
	// Unlike Cost, this is a READING, not a running total: a replayed turn_end
	// converges on the same value rather than adding to it, so CtxThrough only
	// needs to stop a REGRESSION, never a double-count. HasCtx exists for the
	// same reason HasCostFloor does -- ordinal 0 is both a legal ordinal and
	// the zero value of CtxThrough, so "ord > CtxThrough" alone would silently
	// drop a child's very first turn_end. ContextWindow is the child's model
	// context window, seeded from ListChildren -- the daemon is authoritative
	// for it, there is no event-stream source.
	CtxTokens     int64
	CtxThrough    int32
	HasCtx        bool
	ContextWindow int

	Attention int

	// Folded is set only by Fold: the row is collapsed over hidden descendants,
	// and Attention then carries the whole subtree's count.
	Folded bool

	// Kids is the number of direct children this row has in the rail, set by
	// Fold whether or not the row is collapsed, so the count is visible in
	// both states.
	Kids int
}

// TotalCost is what should be DISPLAYED: settled cost from completed turns
// plus whatever the currently in-flight turn has cost so far.
func (n Node) TotalCost() float64 {
	return n.Cost + n.CostLive
}

// Rail is the tree.
//
// It is mutex-guarded because its Cursor method is handed to the rail stream as
// a callback and is therefore invoked from the stream's goroutine, while Apply
// and the render path run on the bubbletea goroutine. The lock costs nothing at
// UI rates and removes the whole class of bug; "pure state machine" here means
// no I/O and no clock, not single-threaded by assumption.
//
// Every exported method takes the lock, and the accessors return COPIES
// (Node values, a fresh slice) so a caller can never hold a pointer into the
// map after the lock is released.
type Rail struct {
	mu      sync.Mutex
	nodes   map[string]*Node
	focused string
}

// New returns an empty rail.
func New() *Rail { return &Rail{nodes: make(map[string]*Node)} }

// Len is the number of rows.
func (r *Rail) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.nodes)
}

// Get returns one node by id.
func (r *Rail) Get(childID string) (Node, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[childID]
	if !ok {
		return Node{}, false
	}
	return *n, true
}

// NamePath is the child's display path: its ancestors' names and its own,
// joined by "/" from the top-level agent down (Sentinel/reviewer/worker). A
// child whose parent the rail does not hold starts its own path, so a foreign
// or just-reattached child still reads as a name rather than an id. A node with
// no name falls back to its id at that position, and the walk is bounded by the
// row count so a malformed parent cycle terminates.
func (r *Rail) NamePath(childID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if childID == "" {
		return ""
	}
	cur, ok := r.nodes[childID]
	if !ok {
		return ""
	}
	names := make([]string, 0, 4)
	for i := 0; ok && i <= len(r.nodes); i++ {
		name := cur.Name
		if name == "" {
			name = cur.ChildID
		}
		names = append(names, name)
		parent, found := r.nodes[cur.ParentID]
		if !found {
			break
		}
		cur = parent
	}
	// Collected leaf first, so reverse for the display order.
	for i, j := 0, len(names)-1; i < j; i, j = i+1, j-1 {
		names[i], names[j] = names[j], names[i]
	}
	return strings.Join(names, "/")
}

// Remove drops one node and reparents nothing: a closed child's descendants
// are closed with it or already gone, and re-seeding is what repairs the tree
// if that turns out to be wrong.
//
// This exists for CLOSE specifically, and close is the only caller that needs
// it. Every other way a child leaves the rail is driven by an event -- an exit
// marks the row rather than dropping it, because the exit code is worth seeing.
// A closed child publishes nothing ever again (it is gone from the daemon's
// store), so if this did not drop the row, nothing would until the next reseed.
func (r *Rail) Remove(childID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[childID]; !ok {
		return
	}
	delete(r.nodes, childID)
	if r.focused == childID {
		r.focused = ""
	}
	r.recomputeDepths()
}

// Seed installs or refreshes membership from ListChildren.
//
// Callers pass every summary, exited ones included: the rail shows what
// `rafiki list` shows, so a killed child stays on screen (dimmed) where it can
// be resumed or closed. It is idempotent and safe to call again on reconnect: a child already
// in the rail keeps its watermark and badge, so re-seeding to discover children
// spawned during a disconnect does not silently mark everything read.
//
// MEMBERSHIP IS AUTHORITATIVE, so this retires as well as installs: every row
// the daemon did not report is dropped and returned to the caller (so it can
// release the session, pane and selection the cockpit held for it), which is
// what lets a child closed by ANOTHER client leave this rail. A close publishes
// nothing -- the child is gone from the daemon's store, so nothing will ever
// speak for it again -- which leaves ListChildren as the only thing that can
// report it gone. An exited row is kept while the daemon still lists it: that is
// the resume/close affordance, not a tombstone.
//
// The one row this can retire wrongly is a child that spawned after
// ListChildren was computed but before its reply was applied. That is
// self-healing rather than lossy: the child's next event is traffic from an
// unknown id, which is exactly the cockpit's re-seed signal, so the row comes
// straight back.
//
// A POLL calls Reconcile instead: same membership, no status overwrite.
func (r *Rail) Seed(summaries []*rafikiv1.ChildSummary) []Node {
	return r.seed(summaries, true)
}

// Reconcile is Seed for the periodic membership poll: the same install and
// retire, but it NEVER overwrites the status family (Status/Exited/ExitCode and
// the display fields).
//
// That exclusion is the whole point of having a second entry point. A poll's
// ListChildren snapshot is a few milliseconds old by the time it lands, so a
// status or exit event that arrived in between is NEWER than the snapshot -- and
// letting the snapshot win would flip a working row back to idle, or worse,
// un-exit a child that died in the window, which nothing would ever correct
// because a dead child publishes no further events. Status belongs to the event
// stream; a poll's job is membership.
func (r *Rail) Reconcile(summaries []*rafikiv1.ChildSummary) []Node {
	return r.seed(summaries, false)
}

func (r *Rail) seed(summaries []*rafikiv1.ChildSummary, refreshStatus bool) []Node {
	r.mu.Lock()
	defer r.mu.Unlock()
	reported := make(map[string]bool, len(summaries))
	for _, s := range summaries {
		reported[s.GetChildId()] = true
		exited := s.GetStatus() == "exited"
		if existing, ok := r.nodes[s.GetChildId()]; ok {
			// Refresh only what the daemon is authoritative for. Never touch
			// Seen/CountedThrough/Attention -- those are this client's reading
			// history and a re-seed is not a read.
			existing.Name = s.GetName()
			if p := s.GetLabels()[ParentLabel]; p != "" {
				existing.ParentID = p
			}
			existing.Native = s.GetLabels()[NativeSubagentLabel] == "1"
			existing.SessionID = s.GetSessionId()
			existing.Cwd = s.GetCwd()
			existing.Model = s.GetModel()
			existing.Kind = s.GetKind()
			existing.Result = s.GetResult()
			existing.WorkspaceTools = s.GetWorkspaceTools()
			existing.MaxCost = s.GetMaxCost()
			existing.MaxChildren = int(s.GetMaxChildren())
			existing.ContextWindow = int(s.GetContextWindow())
			applySummarySettings(existing, s)
			if refreshStatus {
				existing.Status = s.GetStatus()
				existing.Exited = exited
				existing.ExitCode = s.ExitCode
				existing.DisplayState = s.GetDisplayState()
				existing.WaitingOn = s.GetWaitingOn()
				existing.DisplayMsg = s.GetDisplayMsg()
			}
			continue
		}
		n := &Node{
			ChildID:   s.GetChildId(),
			Name:      s.GetName(),
			ParentID:  s.GetLabels()[ParentLabel],
			Status:    s.GetStatus(),
			Exited:    exited,
			ExitCode:  s.ExitCode,
			Kind:      s.GetKind(),
			Native:    s.GetLabels()[NativeSubagentLabel] == "1",
			SessionID: s.GetSessionId(),
			Cwd:       s.GetCwd(),
			Model:     s.GetModel(),
			Result:    s.GetResult(),
			// The spawn-resolved workspace tools mode: the row is what a switch
			// reconstructs a spawn from, so it must survive seeding.
			WorkspaceTools: s.GetWorkspaceTools(),
			MaxCost:        s.GetMaxCost(),
			MaxChildren:    int(s.GetMaxChildren()),
			ContextWindow:  int(s.GetContextWindow()),
			DisplayState:   s.GetDisplayState(),
			WaitingOn:      s.GetWaitingOn(),
			DisplayMsg:     s.GetDisplayMsg(),
		}
		applySummarySettings(n, s)
		// Seeding is a CLEAN BOARD: everything that happened before you attached
		// counts as read. Attaching is not a claim to have read anything; it is
		// a claim to be watching from now. Seeding at 0 instead opens every
		// child with a badge and makes the next-attention key walk a backlog
		// nobody intends to read.
		if s.LatestOrdinal != nil {
			n.Latest = s.GetLatestOrdinal()
			n.RailCursor = n.Latest
			n.Seen = n.Latest
			n.CountedThrough = n.Latest
			n.HasSeen = true
		}
		r.nodes[n.ChildID] = n
	}

	var retired []Node
	for id, n := range r.nodes {
		if !reported[id] {
			retired = append(retired, *n)
		}
	}
	sort.Slice(retired, func(i, j int) bool { return retired[i].ChildID < retired[j].ChildID })
	for _, n := range retired {
		delete(r.nodes, n.ChildID)
		if r.focused == n.ChildID {
			r.focused = ""
		}
	}
	r.recomputeDepths()
	return retired
}

// statusOrdinalAdmits reports whether ev is new enough to update n's
// Status/Exited/ExitCode/Retrying fields AND its display fields (DisplayState/
// WaitingOn/DisplayMsg): both families ride the same per-child ordinal order, so
// one watermark keeps a stale delivery of either from folding over a newer one.
// It advances StatusThrough when it admits.
// An ordinal-less event is ephemeral and always admitted, matching how the
// rest of Apply treats a missing ordinal (see TurnEnd's Usage reading below).
func statusOrdinalAdmits(n *Node, ev *rafikiv1.Event) bool {
	if ev.Ordinal == nil {
		return true
	}
	ord := ev.GetOrdinal()
	if n.HasStatusFloor && ord <= n.StatusThrough {
		return false
	}
	n.StatusThrough = ord
	n.HasStatusFloor = true
	return true
}

// Apply folds one rail-stream event into the tree.
func (r *Rail) Apply(ev *rafikiv1.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ev == nil {
		return
	}
	cid := ev.GetChildId()
	if cid == "" {
		return
	}

	// child_spawned is the ONLY event that may introduce a row. It is published
	// on the NEW child's own bus at its own ordinal 0, so the envelope's child
	// id is already the new child -- there is no parent-side special case.
	//
	// A child that spawned while this client was disconnected is therefore NOT
	// discoverable from the live stream, because its child_spawned is in the
	// past and the server replays only children named in the cursor. The
	// cockpit closes that by re-seeding when it sees an event for a child it
	// does not know; see Cockpit.applyEvent.
	if cs := ev.GetChildSpawned(); cs != nil {
		if n, exists := r.nodes[cid]; !exists {
			r.nodes[cid] = &Node{
				ChildID:  cid,
				Name:     cs.GetName(),
				ParentID: cs.GetParentId(),
				Status:   "spawning",
				// The kind is immutable, so the event that introduces the row
				// can carry it (a resume re-announces with the same one). Empty
				// from a daemon that predates the field: unknown, not an answer,
				// and the next Seed fills it.
				Kind: cs.GetKind(),
			}
			r.recomputeDepths()
		} else if n.Kind == "" && cs.GetKind() != "" {
			// A row that predates the field's arrival (or a resume of a child
			// this client first saw from a Kind-less source) takes it here.
			// Only an EMPTY kind is overwritten: the kind never changes, so a
			// non-empty one is already right, and this can never fight a Seed.
			n.Kind = cs.GetKind()
		}
		if len(cs.GetAdoptedChildIds()) != 0 {
			for _, id := range cs.GetAdoptedChildIds() {
				if child := r.nodes[id]; child != nil {
					child.ParentID = cid
				}
			}
			r.recomputeDepths()
		}
	}

	n, ok := r.nodes[cid]
	if !ok {
		return
	}

	if ev.Ordinal != nil {
		ord := ev.GetOrdinal()
		if ord > n.Latest {
			n.Latest = ord
		}
		if ord > n.RailCursor {
			n.RailCursor = ord
		}
	}

	switch p := ev.Payload.(type) {
	case *rafikiv1.Event_AgentStatus:
		if statusOrdinalAdmits(n, ev) {
			n.Status = p.AgentStatus.GetState()
			if n.Exited && n.Status != "exited" && ev.Ordinal != nil {
				// A status newer than the exit means the child was resumed.
				n.Exited = false
				n.ExitCode = nil
			}
			// Any status transition means the retry resolved one way or the other.
			n.Retrying = false
		}
	case *rafikiv1.Event_OperatorState:
		// operator_state is the display twin of agent_status and rides the same
		// durable, per-child ordinal order; statusOrdinalAdmits is what keeps a
		// replayed or out-of-order delivery from flipping the rails back.
		if statusOrdinalAdmits(n, ev) {
			n.DisplayState = p.OperatorState.GetDisplayState()
			n.WaitingOn = p.OperatorState.GetWaitingOn()
			n.DisplayMsg = p.OperatorState.GetMsg()
		}
	case *rafikiv1.Event_ChildRenamed:
		if statusOrdinalAdmits(n, ev) {
			n.Name = p.ChildRenamed.GetName()
		}
	case *rafikiv1.Event_ScriptReport:
		// A top-level agent's recorded verdict (protocol.ResultKind) keeps
		// Node.Result current on the rail tier, so the summary backfill a
		// later focus fetch uses is not stale when the rail stream saw the
		// event but the focus stream (resuming past it) never delivered it.
		if p.ScriptReport.GetKind() == protocol.ResultKind {
			n.Result = p.ScriptReport.GetDataJson()
		}
	case *rafikiv1.Event_Retry:
		if statusOrdinalAdmits(n, ev) {
			// will_retry=false is the resolution half (fired, cleared by a
			// success, or abandoned): it must CLEAR the flag, not hold it — a
			// retry that ends without a status transition would otherwise spin
			// its ⟳ forever.
			n.Retrying = p.Retry.GetWillRetry()
		}
	case *rafikiv1.Event_ChildExited:
		if statusOrdinalAdmits(n, ev) {
			n.Exited = true
			n.Status = "exited"
			n.ExitCode = p.ChildExited.ExitCode
			n.Retrying = false
		}
	case *rafikiv1.Event_AssistantMessage:
		// The running total for the in-flight turn ONLY -- not accumulated,
		// just the latest reading, matching how Engine.events() computes it
		// (this turn's cost so far, deliberately excluding every completed
		// PRIOR turn -- see AssistantMessage.cost_usd's proto doc). Adding
		// this directly to n.Cost (the settled total from completed turns)
		// in TotalCost() is what makes the number correct; publishing a
		// conversation-lifetime figure here instead would double-count every
		// prior turn on every in-flight reply.
		if c := p.AssistantMessage.CostUsd; c != nil {
			n.CostLive = *c
		}
	case *rafikiv1.Event_TurnEnd:
		// turn_end carries ONE turn's cost -- Emitter.AgentEnd resets its
		// usage accumulator -- so these sum. The ordinal guard is what stops
		// the overlapping rail and focus streams billing twice.
		if c := p.TurnEnd.CostUsd; c != nil && ev.Ordinal != nil {
			if ord := ev.GetOrdinal(); !n.HasCostFloor || ord > n.CostThrough {
				n.Cost += *c
				n.CostThrough = ord
				n.HasCostFloor = true
			}
		}
		// The turn this was tracking has ended either way -- even a
		// duplicate/rejected-by-ordinal-guard TurnEnd means live tracking
		// for it is done.
		n.CostLive = 0

		// The prompt size the NEXT call will carry.
		//
		// Unlike Cost, this is a LATEST READING, not a running total, so the
		// watermark only needs to stop a REGRESSION, never a double-count.
		// An ordinal-less turn_end is an unreproducible event -- it can never
		// be deduped by ordinal, but taking it is safe precisely because it
		// is a reading rather than a sum. !n.HasCtx admits a child's very
		// first turn_end even when it lands at ordinal 0, the same reason
		// HasCostFloor exists for Cost.
		if u := p.TurnEnd.Usage; u != nil {
			ord, hasOrd := int32(0), false
			if ev.Ordinal != nil {
				ord, hasOrd = ev.GetOrdinal(), true
			}
			if !hasOrd || !n.HasCtx || ord > n.CtxThrough {
				n.CtxTokens = u.GetInputTokens() + u.GetCacheReadTokens() + u.GetCacheWriteTokens()
				if hasOrd {
					n.CtxThrough = ord
				}
				n.HasCtx = true
			}
		}
	}

	r.countAttention(n, ev)
}

// Nodes returns every row in display order: depth-first from each root.
//
// The TOP level sorts by name then id -- it is the operator's own set of
// agents, and reordering it by state would move rows under the cursor every
// time one started or stopped a turn. Siblings BELOW the top level sort by
// display state, then name, then id: a subagent family is read to find the
// live ones, and name alone buries them among the killed ones. Exited rows
// sort last within a family.
//
// The sort is recomputed on every read, so a child row moves the moment its
// state does -- the selection is tracked by child id, never by index, which is
// what keeps the cursor on its agent while the rows around it reorder.
func (r *Rail) Nodes() []Node {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodesLocked()
}

// TopLevelDisplay is one top-level child's display state, the shape the OSC
// 7501 emitter consumes: only top-level children reach the terminal, workers
// roll up into their coordinator and never emit a record of their own.
type TopLevelDisplay struct {
	ChildID      string
	Name         string
	DisplayState string
	WaitingOn    string
	DisplayMsg   string
}

// TopLevelDisplays returns every top-level (parentless) node in display order.
func (r *Rail) TopLevelDisplays() []TopLevelDisplay {
	r.mu.Lock()
	defer r.mu.Unlock()
	nodes := r.nodesLocked()
	out := make([]TopLevelDisplay, 0, len(nodes))
	for _, n := range nodes {
		if n.ParentID != "" {
			continue
		}
		out = append(out, TopLevelDisplay{
			ChildID:      n.ChildID,
			Name:         n.Name,
			DisplayState: n.DisplayState,
			WaitingOn:    n.WaitingOn,
			DisplayMsg:   n.DisplayMsg,
		})
	}
	return out
}

// SetCost seeds a child's spend from ListChildren.
//
// It ASSIGNS rather than adds: the rail resumes from the log head, so turns
// that happened before this client attached are never replayed, and the seed
// is the only source for them. Calling it twice must not double the number.
func (r *Rail) SetCost(childID string, cost float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[childID]
	if !ok {
		return
	}
	// The MAXIMUM, not an assignment. conversation_turn rows land after the
	// turn_end event that reported them, so a re-seed can carry a rollup
	// computed before the newest turns were visible. Assigning it would drop
	// cost this rail had already counted -- permanently, because those
	// ordinals are below CostThrough and Apply will never re-add them.
	//
	// Taking the max is safe in the other direction too: the seed is
	// authoritative for turns that predate this client's attachment, which the
	// stream never replays, and those only ever make the number bigger.
	if cost > n.Cost {
		n.Cost = cost
	}
}

// applySummarySettings copies the operator-set fields ChildSummary carries
// directly so both the create and the update path of seed read them the same
// way. ExecutorSetKnown records whether the summary carried executor_set at
// all: a legacy selector row has none, and an absent set must not be read as
// the empty set.
func applySummarySettings(n *Node, s *rafikiv1.ChildSummary) {
	n.CloseProtected = protocol.CloseProtected(s.GetLabels())
	if set := s.GetExecutorSet(); set != nil {
		n.ExecutorSetKnown = true
		n.ExecutorSet = append([]string{}, set.GetItems()...)
	} else {
		n.ExecutorSetKnown = false
		n.ExecutorSet = nil
	}
	n.SecretSet = append([]string(nil), s.GetSecretSet()...)
	if set := s.GetClaudeMcpServers(); set != nil {
		n.ClaudeMCPServersKnown = true
		n.ClaudeMCPServers = append([]string{}, set.GetItems()...)
	} else {
		n.ClaudeMCPServersKnown = false
		n.ClaudeMCPServers = nil
	}
	if set := s.GetClaudeTools(); set != nil {
		n.ClaudeToolsKnown = true
		n.ClaudeTools = append([]string{}, set.GetItems()...)
	} else {
		n.ClaudeToolsKnown = false
		n.ClaudeTools = nil
	}
	n.Notify = s.GetNotify()
	n.ContextWarning = s.GetContextWarning()
	n.Routing = s.GetRouting()
	if s.ContextOverheadTokens != nil {
		n.CtxOverhead = s.GetContextOverheadTokens()
		n.HasCtxOverhead = true
	} else {
		n.CtxOverhead = 0
		n.HasCtxOverhead = false
	}
	n.OverheadWarning = s.GetContextOverheadWarning()
}

// SetSettings assigns childID's displayed operator-set fields directly from a
// SetSettings response. Each nil argument means that field was not part of the
// write and is left as stored; executors also marks the row's set known. An
// echoed "default" context warning is stored as "", the same convention the
// summary path uses for the adaptive default.
func (r *Rail) SetSettings(childID string, executors *[]string, secrets *[]string, notify *string, contextWarning *string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[childID]
	if !ok {
		return
	}
	if executors != nil {
		n.ExecutorSet = append([]string{}, (*executors)...)
		n.ExecutorSetKnown = true
	}
	if secrets != nil {
		n.SecretSet = append([]string(nil), (*secrets)...)
	}
	if notify != nil {
		n.Notify = *notify
	}
	if contextWarning != nil {
		if *contextWarning == protocol.ContextWarningDefault {
			n.ContextWarning = ""
		} else {
			n.ContextWarning = *contextWarning
		}
	}
}

// SetClaudeTools assigns childID's stored claude tool selection from a
// SetSettings response. A nil argument was not part of the write and leaves
// that list as stored; a non-nil one replaces it and marks it known, so an
// empty slice is an explicit none.
func (r *Rail) SetClaudeTools(childID string, servers *[]string, tools *[]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[childID]
	if !ok {
		return
	}
	if servers != nil {
		n.ClaudeMCPServers = append([]string{}, (*servers)...)
		n.ClaudeMCPServersKnown = true
	}
	if tools != nil {
		n.ClaudeTools = append([]string{}, (*tools)...)
		n.ClaudeToolsKnown = true
	}
}

// SetMaxCost assigns childID's displayed budget cap directly. Unlike
// SetCost (which takes the max of existing and new, because that reseeds a
// lossy historical rollup), this is a PLAIN assignment: it reflects an
// authoritative operator write, and a lower must be able to actually lower
// what is displayed.
func (r *Rail) SetMaxCost(childID string, maxCost float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[childID]
	if !ok {
		return
	}
	n.MaxCost = maxCost
}

// SetCloseProtected records whether childID is protected from close, after the
// daemon took the change.
func (r *Rail) SetCloseProtected(childID string, on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n, ok := r.nodes[childID]; ok {
		n.CloseProtected = on
	}
}

// SetMaxChildren assigns childID's displayed live-agent cap directly. It is a
// plain assignment for the same reason SetMaxCost is: it reflects an
// authoritative operator write, and a lower must be able to actually lower
// what is displayed.
func (r *Rail) SetMaxChildren(childID string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	node, ok := r.nodes[childID]
	if !ok {
		return
	}
	node.MaxChildren = n
}

// SetName replaces a child's displayed name after an operator rename.
func (r *Rail) SetName(childID, name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[childID]
	if !ok {
		return
	}
	n.Name = name
}

// SubtreeCost sums childID and every descendant.
//
// Computed here rather than fetched, because the rail already holds the tree.
// Summing PER CHILD also sidesteps the correlation hazard a server-side
// rollup carries: a fundi child's conversation is found by UUID and a proxy
// child's by external_ref, and a subtree routinely mixes them.
func (r *Rail) SubtreeCost(childID string) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	children := make(map[string][]string, len(r.nodes))
	for id, n := range r.nodes {
		if n.ParentID != "" {
			children[n.ParentID] = append(children[n.ParentID], id)
		}
	}
	var walk func(string) float64
	seen := make(map[string]bool, len(r.nodes))
	walk = func(id string) float64 {
		if seen[id] {
			return 0
		}
		seen[id] = true
		n, ok := r.nodes[id]
		if !ok {
			return 0
		}
		// A script node's cost IS its subtree's spend — the daemon prices the
		// whole subtree in one rollup (mirroring output.go's subtreeCosts, the
		// CLI half of the same rule) — so the walk stops there: recursing past
		// it would add every descendant a second time. The tradeoff is
		// liveness, not correctness: a script's number updates on re-seed, not
		// on each descendant's turn_end.
		if n.Kind == "script" {
			return n.TotalCost()
		}
		total := n.TotalCost()
		for _, kid := range children[id] {
			total += walk(kid)
		}
		return total
	}
	return walk(childID)
}

// The state buckets a family's siblings sort into, most-wanted first. A
// subagent family is read top-down to find what is running, so the LIVE buckets
// come before the dead one and a killed row can never sit between two live
// ones. (The TOP level does not use these at all -- it sorts by name; see
// nodesLocked.) Within the live buckets the order is the daemon's own display
// precedence (see computeDisplayState in cmd/rafikid/display_state.go): a child
// doing something, then one blocked on a human, then one whose last turn
// failed, then one parked on something rafiki handles itself, then a quiet one.
const (
	rankWorking = iota
	rankWaitingOperator
	rankFailed
	rankWaiting
	rankIdle
	rankExited
)

// displayRank is the state bucket a row sorts into among its siblings below
// the top level: its position in that family's order.
//
// DisplayState is the authority when it is known. A row introduced by
// child_spawned has none until the daemon publishes one, so the fallback is
// the machine status under computeDisplayState's own rule: anything but idle
// means the child is doing something, and a new status can never silently
// read as idle. Exited wins over everything, whichever field says so, and an
// unrecognised display state falls back to the quiet bucket so a newer
// daemon's state can never jump the queue.
func displayRank(n *Node) int {
	if n.Exited || n.Status == "exited" {
		return rankExited
	}
	state := n.DisplayState
	if state == "" {
		if n.Status == "" || n.Status == "idle" {
			state = "idle"
		} else {
			state = "working"
		}
	}
	switch state {
	case "working":
		return rankWorking
	case "waiting":
		if n.WaitingOn == "operator" {
			return rankWaitingOperator
		}
		return rankWaiting
	case "failed":
		return rankFailed
	case "exited":
		return rankExited
	}
	return rankIdle
}

// nodesLocked is Nodes without the lock, for callers that already hold it.
// sync.Mutex is NOT reentrant: NextAttention calling the exported Nodes would
// deadlock the render loop on the first keypress.
func (r *Rail) nodesLocked() []Node {
	children := make(map[string][]*Node, len(r.nodes))
	var roots []*Node
	for _, n := range r.nodes {
		if _, ok := r.nodes[n.ParentID]; n.ParentID == "" || !ok {
			roots = append(roots, n)
			continue
		}
		children[n.ParentID] = append(children[n.ParentID], n)
	}
	// The TOP level is by NAME, never by state: it is the operator's own set of
	// agents, and a top-level row that jumped to the top of the rail the moment
	// it started a turn (and back down when it stopped) would move under the
	// cursor all day. A row's state is already on its glyph, so the order has
	// nothing to add there. Below it, a subagent family IS read to find the live
	// ones, so those siblings sort by state first and an exited row sits last.
	byName := func(s []*Node) {
		sort.Slice(s, func(i, j int) bool {
			if s[i].Name != s[j].Name {
				return s[i].Name < s[j].Name
			}
			return s[i].ChildID < s[j].ChildID
		})
	}
	byState := func(s []*Node) {
		sort.Slice(s, func(i, j int) bool {
			if ri, rj := displayRank(s[i]), displayRank(s[j]); ri != rj {
				return ri < rj
			}
			if s[i].Name != s[j].Name {
				return s[i].Name < s[j].Name
			}
			return s[i].ChildID < s[j].ChildID
		})
	}
	byName(roots)
	for k := range children {
		byState(children[k])
	}

	out := make([]Node, 0, len(r.nodes))
	var walk func(n *Node)
	walk = func(n *Node) {
		out = append(out, *n)
		for _, c := range children[n.ChildID] {
			walk(c)
		}
	}
	for _, root := range roots {
		walk(root)
	}
	return out
}

// recomputeDepths refreshes every node's Depth from its parent chain. The walk
// is bounded by len(nodes) so a cycle -- which the daemon's lineage rules make
// impossible, but which a malformed label could still express -- terminates
// rather than hanging the render loop.
func (r *Rail) recomputeDepths() {
	for _, n := range r.nodes {
		depth, cur := 0, n
		for i := 0; i < len(r.nodes); i++ {
			parent, ok := r.nodes[cur.ParentID]
			if !ok {
				break
			}
			depth++
			cur = parent
		}
		n.Depth = depth
	}
}
