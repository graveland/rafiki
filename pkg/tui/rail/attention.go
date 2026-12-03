// SPDX-License-Identifier: Apache-2.0

package rail

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// replayFloor bounds how far back a reconnect will replay. It is a safety cap
// on volume, not a correctness mechanism: the per-child ordinals in the cursor
// already bound replay exactly.
const replayFloor = 24 * time.Hour

// Types is the rail stream's type filter: the small status-shaped messages.
//
// The exclusions are the design. assistant_message and user_message are out
// because the rail needs to know a turn HAPPENED, not what it said -- carrying
// them ships every child's full content, tool results included, to a pane a few
// glyphs wide. turn_start and tool_execution_* are out because agent_status
// already carries streaming / tool_running / idle, which is the entire glyph
// vocabulary. content_block_delta needs no exclusion here: it is ephemeral and
// the rail subscribes at tier=DURABLE.
//
// operator_state joins agent_status as the small message that moves a row's
// glyph and badge: the daemon publishes it, durable, when a child's display
// state changes, and every byte of it is a display value, not content.
//
// This is what answers "the rail's filter set is a guess until measured" by
// construction: what remains is bounded by turns and status transitions, not by
// tokens.
func Types() []string {
	return []string{
		"turn_end",
		"agent_status",
		"operator_state",
		"child_renamed",
		"error",
		"retry",
		"child_spawned",
		"child_exited",
		// child_closed is the only notice that MEMBERSHIP shrank, and it is a
		// signal rather than a row patch: the cockpit answers it with a
		// ListChildren reconcile (see Cockpit.membershipChanged).
		"child_closed",
		// message_delivered is a UI acceptance receipt, not content: it says
		// the child's harness took an inbox row into a turn, and its whole
		// payload is that row's id. It rides the rail so an UNFOCUSED child's
		// optimistic row can advance from pending to sent — the focus stream
		// only covers the viewed child, so without it a send to another agent
		// would stay a ghost until it was focused again. The rail never feeds
		// it into a session.
		"message_delivered",
	}
}

// Notable reports whether an event should increment a child's attention badge.
//
// Notable means "a human should look", not "something happened" -- everything
// on the rail stream is something happening.
func Notable(ev *rafikiv1.Event) bool {
	switch p := ev.GetPayload().(type) {
	case *rafikiv1.Event_TurnEnd:
		return true // the agent finished a turn; there is something to read
	case *rafikiv1.Event_Error:
		return true
	case *rafikiv1.Event_ChildExited:
		return true
	case *rafikiv1.Event_AgentStatus:
		// blocked_ui is retired as a notable status: the daemon no longer sets
		// it, and a child blocked on a human now says so through operator_state
		// (below), which is the one signal that means "come back to me".
		return p.AgentStatus.GetState() == "idle"
	case *rafikiv1.Event_OperatorState:
		// Only a human-blocked wait or a failure is "a human should look":
		// waiting on a job, a schedule, children or queued events is progress
		// this client did not ask to be interrupted by.
		return p.OperatorState.GetDisplayState() == "failed" ||
			(p.OperatorState.GetDisplayState() == "waiting" && p.OperatorState.GetWaitingOn() == "operator")
	}
	// Retry is deliberately NOT notable: transient-error retry exists so that a
	// recoverable stream error is not a human's problem. child_spawned is not
	// notable either -- it already announces itself by adding a row.
	return false
}

// SetFocus records which child the user is looking at. Events for the focused
// child never accumulate attention.
func (r *Rail) SetFocus(childID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.focused = childID
}

// Focus returns the focused child id, or "".
func (r *Rail) Focus() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.focused
}

// countAttention decides whether one event already folded into n earns a badge.
func (r *Rail) countAttention(n *Node, ev *rafikiv1.Event) {
	if !Notable(ev) {
		return
	}
	if n.ChildID == r.focused {
		return
	}
	// An ordinal-less notable event cannot be deduplicated across a reconnect,
	// and this is a REACHABLE state rather than a defensive hypothetical:
	// Controller.publishEvent stamps the ordinal from a log append that is
	// deliberately best-effort, and on failure it warns and publishes anyway.
	// Not counting it under-reports by one; counting it re-badges on every
	// replay, forever.
	if ev.Ordinal == nil {
		return
	}
	ord := ev.GetOrdinal()
	if n.HasSeen && ord <= n.Seen {
		return
	}
	if ord <= n.CountedThrough {
		return // already counted; this is a replay
	}
	n.CountedThrough = ord
	n.Attention++
}

// MarkRead advances a child's watermark and clears its badge.
//
// upTo is the highest ordinal actually DELIVERED to the focus session, not the
// highest that exists and not the scroll position: you are looking at it, and
// scrolling back to reread is not unreading.
func (r *Rail) MarkRead(childID string, upTo int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n, ok := r.nodes[childID]; ok {
		r.markReadLocked(n, upTo)
	}
}

// MarkReadSubtree clears the attention badge on childID and every descendant.
//
// This is the manual form of MarkRead, and it deliberately differs in what
// "read" means: upTo is the highest ordinal the rail knows exists (Node.Latest),
// not one actually delivered to a focus session, because the user is saying "I
// know, stop telling me" without opening anything. A later event still badges
// as usual; a replay at or below the new watermark cannot re-badge.
//
// Every underlying node is cleared, not the row Fold returns: Fold sums a
// collapsed row's descendants' Attention into a COPY, so clearing only the
// selected row would leave the hidden children's badges to reappear the moment
// the row is unfolded.
func (r *Rail) MarkReadSubtree(childID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	root, ok := r.nodes[childID]
	if !ok {
		return
	}
	children := make(map[string][]*Node, len(r.nodes))
	for _, n := range r.nodes {
		if n.ParentID != "" {
			children[n.ParentID] = append(children[n.ParentID], n)
		}
	}
	// The visited set bounds the walk even if a malformed parent chain ever
	// expressed a cycle; the daemon's lineage rules make one impossible.
	seen := map[string]bool{root.ChildID: true}
	stack := []*Node{root}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		r.markReadLocked(n, n.Latest)
		for _, c := range children[n.ChildID] {
			if !seen[c.ChildID] {
				seen[c.ChildID] = true
				stack = append(stack, c)
			}
		}
	}
}

// MarkAllRead clears every row's badge: the fleet-wide form of
// MarkReadSubtree, for when the whole rail is noise rather than one family.
func (r *Rail) MarkAllRead() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, n := range r.nodes {
		r.markReadLocked(n, n.Latest)
	}
}

// markReadLocked is the one read-acknowledgement rule: advance the seen
// watermark, never backwards, and clear the badge. Callers already hold r.mu.
func (r *Rail) markReadLocked(n *Node, upTo int32) {
	if n.HasSeen && upTo < n.Seen {
		return
	}
	n.Seen = upTo
	n.HasSeen = true
	if upTo > n.CountedThrough {
		n.CountedThrough = upTo
	}
	n.Attention = 0
}

// NextAttention returns the next child needing you, in display order, starting
// after the focused row and wrapping. "" means nothing needs you.
func (r *Rail) NextAttention() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	nodes := r.nodesLocked()
	if len(nodes) == 0 {
		return ""
	}
	start := 0
	for i, n := range nodes {
		if n.ChildID == r.focused {
			start = i + 1
			break
		}
	}
	for i := 0; i < len(nodes); i++ {
		n := nodes[(start+i)%len(nodes)]
		if n.Attention > 0 {
			return n.ChildID
		}
	}
	return ""
}

// PrevAttention returns the previous child needing attention, scanning
// backwards from the focused row and wrapping.
//
// The backwards mirror of NextAttention. Both exist so ^N and ^P are a
// real pair: with attention on both sides of where you are, "next" and "prev"
// must land on different children or the second binding is decoration.
func (r *Rail) PrevAttention() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	nodes := r.nodesLocked()
	if len(nodes) == 0 {
		return ""
	}
	start := 0
	for i, n := range nodes {
		if n.ChildID == r.focused {
			start = i
			break
		}
	}
	// Go's % keeps the sign of the dividend, so a bare (start-i)%len is
	// negative and panics on index. Normalise before indexing.
	for i := 1; i <= len(nodes); i++ {
		idx := ((start-i)%len(nodes) + len(nodes)) % len(nodes)
		if nodes[idx].Attention > 0 {
			return nodes[idx].ChildID
		}
	}
	return ""
}

// Cursor builds the rail stream's resume point.
//
// It uses RailCursor, never Seen. Seen is the READ watermark and is far behind
// on any child you have not opened; resuming from it re-delivers events the
// rail already folded in, and only CountedThrough stops that from doubling
// every badge on every reconnect.
//
// Floor is not optional. Without it a child that spawned AND exited
// entirely inside a disconnect is indistinguishable from a brand new one -- the
// EventCursor proto says so, and the cockpit is the first consumer that can
// observe the difference.
func (r *Rail) Cursor() *rafikiv1.EventCursor {
	r.mu.Lock()
	defer r.mu.Unlock()
	ords := make(map[string]int32, len(r.nodes))
	for id, n := range r.nodes {
		ords[id] = n.RailCursor
	}
	return &rafikiv1.EventCursor{
		Ordinals: ords,
		Floor:    timestamppb.New(time.Now().Add(-replayFloor)),
	}
}
