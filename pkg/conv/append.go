// SPDX-License-Identifier: Apache-2.0

package conv

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"go.graveland.dev/rafiki/pkg/convtree"
	"go.graveland.dev/rafiki/pkg/msg"
	msganthropic "go.graveland.dev/rafiki/pkg/msg/anthropic"
)

// maxAppendAttempts bounds how many times a write re-resolves and retries
// after the head moved underneath it. A wrong declaration costs a retry, never
// corruption.
const maxAppendAttempts = 5

// ErrFinalizeNotRun reports a backend that committed an Append carrying a
// Finalize hook without running it. The rows are stored but the hook's writes
// are not, so the caller must treat the append as failed.
var ErrFinalizeNotRun = errors.New("conv: backend committed without running Finalize")

// finalizeError wraps an error returned by an Append's Finalize hook so
// Handle.Append can tell it from a conflict: a hook error is never retried,
// even when it wraps ErrConflict.
type finalizeError struct{ err error }

func (e *finalizeError) Error() string { return "conv: finalize: " + e.err.Error() }
func (e *finalizeError) Unwrap() error { return e.err }

// chainParent is the resolved parent slot a chain hangs from.
type chainParent struct {
	// id is the parent ROW, empty for a root.
	id string
	// slot is the hash the first node chains from: the parent's path hash, or
	// a RootSeed for a root.
	slot convtree.Hash
	// depth is the depth Nodes[0] gets.
	depth int
}

// Append appends a chain of messages, inserting only the suffix the
// conversation does not already hold, and returns the identity of every node of
// the chain in order.
//
// Existing nodes of a chain must form a PREFIX of it. A gap means the tree
// disagrees with the chain being appended, which is reported rather than
// repaired — silently rewriting history is the failure this whole scheme exists
// to prevent.
func (h *Handle) Append(ctx context.Context, a Append) (Result, error) {
	if err := a.validate(); err != nil {
		return Result{}, err
	}
	e := h.lockEntry()
	defer e.writeMu.Unlock()

	for attempt := 0; attempt < maxAppendAttempts; attempt++ {
		st, err := h.store.backend.State(ctx, h.convID)
		if err != nil {
			return Result{}, err
		}
		h.store.cacheEdge(e, st)
		res, err := h.appendAttempt(ctx, a, st)
		if err == nil {
			h.store.refreshAfterCommit(ctx, h.convID)
			return res, nil
		}
		var fe *finalizeError
		if errors.As(err, &fe) {
			return Result{}, err
		}
		if errors.Is(err, ErrLeaseLost) || !errors.Is(err, ErrConflict) {
			return Result{}, err
		}
	}
	return Result{}, fmt.Errorf("conv: append: %w after 5 attempts", ErrConflict)
}

// appendAttempt resolves, hashes and commits one append against st. It has no
// side effect until Commit succeeds; a Commit error leaves the cache untouched
// and is retried by the caller. It never touches the cached head: the caller
// refreshes it after a successful attempt.
func (h *Handle) appendAttempt(ctx context.Context, a Append, st State) (Result, error) {
	parent, isRoot, rootKind, derivedFromID, err := h.resolveParent(ctx, a, st)
	if err != nil {
		return Result{}, err
	}

	msgs := make([]convtree.Msg, len(a.Nodes))
	decoded := make([]msg.Message, len(a.Nodes))
	contents := make([][]byte, len(a.Nodes))
	for i, n := range a.Nodes {
		content, err := nodeContent(n)
		if err != nil {
			return Result{}, err
		}
		role := n.Msg.Role.String()
		message, err := msganthropic.Decode(role, content)
		if err != nil {
			return Result{}, fmt.Errorf("conv: append: decode node %d: %w", i, err)
		}
		contents[i] = content
		msgs[i] = convtree.Msg{Role: role, Content: content}
		decoded[i] = message
	}
	hashes, err := convtree.Chain(parent.slot, msgs)
	if err != nil {
		return Result{}, fmt.Errorf("conv: append: hash chain: %w", err)
	}

	existing, err := h.store.backend.Lookup(ctx, h.convID, hashes)
	if err != nil {
		return Result{}, fmt.Errorf("conv: append: read existing chain: %w", err)
	}

	// m is the first node the conversation does not already hold; everything
	// before it must be present and everything from it on must be absent.
	m := len(hashes)
	for i, hash := range hashes {
		if _, ok := existing[hash]; !ok {
			m = i
			break
		}
	}
	for i := m; i < len(hashes); i++ {
		if _, ok := existing[hashes[i]]; ok {
			return Result{}, fmt.Errorf("conv: append: tree invariant broken: node %d exists but node %d does not", i, m)
		}
	}

	forks := 0
	if m < len(hashes) {
		forkParent := parent.id
		if m > 0 {
			forkParent = existing[hashes[m-1]].ID
		}
		if forkParent != "" {
			has, err := h.store.backend.HasChild(ctx, h.convID, forkParent)
			if err != nil {
				return Result{}, fmt.Errorf("conv: append: fork check: %w", err)
			}
			if has {
				forks = 1
			}
		}
	}

	// The chain's existing prefix is resolved before the commit: a read that
	// failed afterwards would report a failure for a write that happened.
	var held []*Node
	if m > 0 {
		refs := make([]Ref, m)
		for i := 0; i < m; i++ {
			refs[i] = existing[hashes[i]]
		}
		held, err = h.store.nodesFor(ctx, h.convID, refs)
		if err != nil {
			return Result{}, err
		}
	}

	ids := make([]string, len(hashes))
	for i := range hashes {
		if ref, ok := existing[hashes[i]]; ok {
			ids[i] = ref.ID
		}
	}
	rows := make([]*Node, 0, len(hashes)-m)
	for i := m; i < len(hashes); i++ {
		ids[i] = uuid.Must(uuid.NewV7()).String()

		nodeParent := parent.id
		if i > 0 {
			nodeParent = ids[i-1]
		}
		var derivedFrom string
		if isRoot && i == 0 {
			derivedFrom = derivedFromID
		}
		kind := a.Nodes[i].Kind
		if isRoot && i == 0 {
			kind = ""
			if rootKind == convtree.RootKindCompaction || rootKind == convtree.RootKindClear {
				kind = rootKind
			}
		}
		// A published node owns its slices and pointed-to values: the caller's
		// NewNode must not be able to mutate a node through aliasing.
		toolUseIDs := a.Nodes[i].ToolUseIDs
		if toolUseIDs == nil {
			toolUseIDs = msg.ToolUseIDs(decoded[i])
		}
		rows = append(rows, &Node{
			Ref: Ref{
				ID:             ids[i],
				ConversationID: h.convID,
				ParentID:       nodeParent,
				DerivedFromID:  derivedFrom,
				Ordinal:        st.NextOrdinal + (i - m),
				Depth:          parent.depth + i,
				Kind:           kind,
				PathHash:       hashes[i],
			},
			Msg:               decoded[i],
			Content:           append([]byte(nil), contents[i]...),
			ToolUseIDs:        append([]string(nil), toolUseIDs...),
			StopReason:        a.Nodes[i].StopReason,
			InputTokens:       copyInt64(a.Nodes[i].InputTokens),
			OutputTokens:      copyInt64(a.Nodes[i].OutputTokens),
			ProviderMessageID: a.Nodes[i].ProviderMessageID,
			Origin:            a.Nodes[i].Origin,
			ToolTimes:         copyToolTimes(a.Nodes[i].ToolTimes),
		})
	}

	headID := a.ParentID
	if len(ids) > 0 {
		headID = ids[len(ids)-1]
	}

	// The backend sees copies: the value it committed and the value the cache
	// publishes must not be the same memory, or stamping CreatedAt on the
	// published node would reach into a row the backend already holds.
	committed := make([]*Node, len(rows))
	for i, n := range rows {
		committed[i] = copyNode(n)
	}

	// The chain the hook is told about is the whole one, held nodes first, each
	// with the id and ordinal its commit gave it. Only the inserted suffix is
	// unstamped: created_at is stamped once the transaction is over, so a held
	// node keeps the one its own commit already wrote.
	var ran bool
	var finalize func(ctx context.Context, x TxExec) error
	if a.Finalize != nil {
		chain := make([]*Node, 0, len(held)+len(rows))
		chain = append(chain, held...)
		chain = append(chain, rows...)
		res := Result{Nodes: chain, Inserted: len(rows)}
		finalize = func(ctx context.Context, x TxExec) error {
			ran = true
			if err := a.Finalize(ctx, x, res); err != nil {
				return &finalizeError{err: err}
			}
			return nil
		}
	}

	created, err := h.store.backend.Commit(ctx, Commit{
		ConversationID:      h.convID,
		ExpectHead:          st.HeadID,
		ExpectNextOrdinal:   st.NextOrdinal,
		Rows:                committed,
		NewHead:             headID,
		Forks:               forks,
		Fallback:            a.Fallback,
		ConsumeClearPending: a.ConsumeClearPending,
		Lease:               h.lease,
		Finalize:            finalize,
	})
	if err != nil {
		return Result{}, err
	}
	if a.Finalize != nil && !ran {
		// The rows landed even though the hook did not run, so the cache must not
		// keep the head this attempt read.
		h.store.refreshAfterCommit(ctx, h.convID)
		return Result{}, ErrFinalizeNotRun
	}
	for _, n := range rows {
		n.CreatedAt = created
	}
	h.store.putNodes(h.convID, rows...)

	nodes := make([]*Node, 0, len(hashes))
	nodes = append(nodes, held...)
	nodes = append(nodes, rows...)
	return Result{Nodes: nodes, Inserted: len(rows)}, nil
}

// resolveParent finds the slot the chain starts from. isRoot reports whether
// Nodes[0] is a root (an explicit Root, or a FromHead append on a conversation
// with no head and no fork edge), rootKind the resolved root kind, and
// derivedFromID the node a root is derived from ("" when none).
//
// A fork's empty head is not nothing to append under: the chain hangs from the
// borrowed fork-from node, which lives in another conversation and is resolved
// there.
func (h *Handle) resolveParent(ctx context.Context, a Append, st State) (parent chainParent, isRoot bool, rootKind, derivedFromID string, err error) {
	ref := func(id string) (Ref, error) {
		if st.ForkFromID != "" && id == st.ForkFromID {
			return h.store.nodeRef(ctx, st.ForkFromConversationID, id)
		}
		return h.store.nodeRef(ctx, h.convID, id)
	}

	parentID := a.ParentID
	if parentID == "" && a.FromHead {
		switch {
		case st.HeadID != "":
			parentID = st.HeadID
		case st.ForkFromID != "":
			parentID = st.ForkFromID
		}
	}
	if parentID != "" {
		r, err := ref(parentID)
		if err != nil {
			return chainParent{}, false, "", "", fmt.Errorf("conv: append: %w", err)
		}
		return chainParent{id: parentID, slot: r.PathHash, depth: r.Depth + 1}, false, "", "", nil
	}

	rootKind = a.Root
	if rootKind == "" {
		rootKind = convtree.RootKindRoot
	}
	derivedFromID = a.DerivedFromID
	if derivedFromID == "" && a.DerivedFromHead {
		derivedFromID = st.HeadID
		if derivedFromID == "" {
			derivedFromID = st.ForkFromID
		}
	}
	if derivedFromID == "" {
		return chainParent{slot: convtree.RootSeed(rootKind, nil)}, true, rootKind, "", nil
	}
	r, err := ref(derivedFromID)
	if err != nil {
		return chainParent{}, false, "", "", fmt.Errorf("conv: append: derived-from: %w", err)
	}
	return chainParent{slot: convtree.RootSeed(rootKind, &r.PathHash)}, true, rootKind, derivedFromID, nil
}

// nodeContent returns the stored bytes a node is hashed and published as.
func nodeContent(n NewNode) ([]byte, error) {
	if n.Content == nil {
		encoded, err := msganthropic.EncodeContent(n.Msg)
		if err != nil {
			return nil, fmt.Errorf("conv: append: encode node content: %w", err)
		}
		return append([]byte(nil), StorableJSON(encoded)...), nil
	}
	return append([]byte(nil), StorableJSON(n.Content)...), nil
}

// validate refuses a request that does not describe exactly one well-formed
// append, before any I/O.
func (a Append) validate() error {
	modes := 0
	if a.ParentID != "" {
		modes++
	}
	if a.FromHead {
		modes++
	}
	if a.Root != "" {
		modes++
	}
	if modes != 1 {
		return fmt.Errorf("conv: append: exactly one of ParentID, FromHead or Root is required")
	}
	if len(a.Nodes) == 0 && a.ParentID == "" {
		return fmt.Errorf("conv: append: no nodes to append")
	}
	switch a.Root {
	case "", convtree.RootKindRoot, convtree.RootKindCompaction, convtree.RootKindClear:
	default:
		return fmt.Errorf("conv: append: unknown root kind %q", a.Root)
	}
	if a.Root == "" && (a.DerivedFromID != "" || a.DerivedFromHead) {
		return fmt.Errorf("conv: append: derived-from requires a root")
	}
	if a.DerivedFromID != "" && a.DerivedFromHead {
		return fmt.Errorf("conv: append: derived-from is DerivedFromID or DerivedFromHead, not both")
	}
	return nil
}

// RetractHead moves the conversation's head back to the parent of id, which
// must be the head and a user row. It is a head move, never a delete: the
// retracted row survives, unreachable from the working path, so a retry can
// append a different node at the same position.
//
// The head and role checks are pre-checks: a refusal still fences the lease
// first, because a writer that has lost the conversation must learn that rather
// than that its head is wrong. The fence is a commit that moves the head onto
// itself and writes no row, which is the only fence this interface offers.
func (h *Handle) RetractHead(ctx context.Context, id string) error {
	e := h.lockEntry()
	defer e.writeMu.Unlock()

	refusal := fmt.Errorf("conv: retract head: %s is not the head user row", id)
	for attempt := 0; attempt < maxAppendAttempts; attempt++ {
		st, err := h.store.backend.State(ctx, h.convID)
		if err != nil {
			return err
		}

		newHead, refused, err := h.retractTarget(ctx, id, st)
		if err != nil {
			return err
		}
		if refused {
			_, err := h.store.backend.Commit(ctx, Commit{
				ConversationID:    h.convID,
				ExpectHead:        st.HeadID,
				ExpectNextOrdinal: st.NextOrdinal,
				NewHead:           st.HeadID,
				Lease:             h.lease,
			})
			switch {
			case err == nil:
				return refusal
			case errors.Is(err, ErrLeaseLost):
				return err
			case errors.Is(err, ErrConflict):
				continue
			default:
				return err
			}
		}

		_, err = h.store.backend.Commit(ctx, Commit{
			ConversationID:    h.convID,
			ExpectHead:        st.HeadID,
			ExpectNextOrdinal: st.NextOrdinal,
			NewHead:           newHead,
			Lease:             h.lease,
		})
		if err == nil {
			h.store.refreshAfterCommit(ctx, h.convID)
			return nil
		}
		if errors.Is(err, ErrLeaseLost) || !errors.Is(err, ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("conv: retract head: %w after 5 attempts", ErrConflict)
}

// retractTarget reports the head a retract of id would leave, or that id is not
// retractable at all. Retracting the first row of a fork leaves no head rather
// than the borrowed node it hung from: an empty head reads the borrowed segment.
func (h *Handle) retractTarget(ctx context.Context, id string, st State) (newHead string, refused bool, err error) {
	if st.HeadID != id {
		return "", true, nil
	}
	node, err := h.store.node(ctx, h.convID, id)
	if err != nil {
		return "", false, fmt.Errorf("conv: retract head: %w", err)
	}
	if node == nil || node.Msg.Role != msg.User {
		return "", true, nil
	}
	if st.ForkFromID != "" && node.ParentID == st.ForkFromID {
		return "", false, nil
	}
	return node.ParentID, false, nil
}

// copyNode returns a node whose stored content, tool-use ids, tool times and
// token values are its own. Msg is shared: a decoded message is never written
// to after it is published.
func copyNode(n *Node) *Node {
	cp := *n
	cp.Content = append([]byte(nil), n.Content...)
	cp.ToolUseIDs = append([]string(nil), n.ToolUseIDs...)
	cp.InputTokens = copyInt64(n.InputTokens)
	cp.OutputTokens = copyInt64(n.OutputTokens)
	cp.ToolTimes = copyToolTimes(n.ToolTimes)
	return &cp
}

// copyToolTimes returns a fresh map holding v's entries, or nil for an empty
// map, so no two nodes ever share one.
func copyToolTimes(v map[string]ToolTime) map[string]ToolTime {
	if len(v) == 0 {
		return nil
	}
	out := make(map[string]ToolTime, len(v))
	for id, t := range v {
		if id == "" || t.Empty() {
			continue
		}
		out[id] = t
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// copyInt64 returns a fresh pointer to v's value.
func copyInt64(v *int64) *int64 {
	if v == nil {
		return nil
	}
	out := *v
	return &out
}
