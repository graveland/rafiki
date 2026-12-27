// SPDX-License-Identifier: Apache-2.0

// Package conv is rafiki's conversation: an immutable, content-addressed tree
// of message nodes, the views over one conversation's tree, the chain-append
// rules that decide where a new chain attaches, and a node cache in front of a
// storage Backend.
//
// A node is identified by where it sits, not by its row id: its PathHash covers
// its parent's hash and its own canonical content (pkg/convtree), so appending
// a chain the conversation already holds inserts only the missing suffix and
// two histories that agree on every message converge on the same tree.
//
// Nodes are never mutated after they are published. A write commits through the
// Backend, inserts the committed nodes into the cache, and then refreshes the
// cached head from the Backend: a write never publishes its own commit result,
// so the cache only ever holds a position some refresh read from the Backend. A
// reader that sees a head before its nodes are cached falls back to Walk and
// Fetch. The cached head is ordered by an in-process version, so it is bounded
// by the idle TTL against another process's commits. One writer per
// conversation, many snapshot readers.
//
// The package is storage-agnostic and pgx-free: it may import the standard
// library, github.com/google/uuid, pkg/convtree, pkg/msg, pkg/msg/anthropic and
// pkg/slashcmd, and nothing else.
package conv

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/convtree"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/slashcmd"
)

// The Kind values a node can carry. KindCompactionSummary and KindClear are
// root kinds; KindCompactionTail tags a post-compaction copy of an earlier row,
// which every full-history reader drops.
const (
	KindCompactionSummary = "compaction_summary"
	KindCompactionTail    = "compaction_tail"
	KindClear             = "clear"
)

// Ref is a node's identity and its place in the tree, without its content.
type Ref struct {
	ID, ConversationID string
	ParentID           string // "" for a root
	DerivedFromID      string // "" unless a root derived from another node
	Ordinal, Depth     int
	Kind               string // "" for an ordinary row
	CreatedAt          time.Time
	PathHash           convtree.Hash
}

// Origin is the harness that wrote a node. It is stored beside the node,
// outside its content hash: an identical node at the same path position is
// only re-written by a replay of that same history, so the first writer is
// the author and dedup is unaffected. The zero value is unclassified.
type Origin string

// ToolTime is when one tool call ran: its start and its end. A zero time is
// unknown and is left out of what is stored. The zero ToolTime records
// nothing.
type ToolTime struct {
	StartedAt time.Time
	EndedAt   time.Time
}

// Empty reports whether neither time is known.
func (t ToolTime) Empty() bool { return t.StartedAt.IsZero() && t.EndedAt.IsZero() }

const (
	OriginUnclassified Origin = ""
	OriginClaudeCode   Origin = "claude-code"
	OriginFundi        Origin = "fundi"
)

// Node is one message of a conversation tree. It is immutable once published:
// every field is set before the node enters the cache, and no code path writes
// to a node the cache can hand out.
type Node struct {
	Ref
	Msg               msg.Message // always msganthropic.Decode(role, Content)
	Content           []byte      // stored JSON: authoritative for hashing and re-storage
	ToolUseIDs        []string
	StopReason        string
	InputTokens       *int64
	OutputTokens      *int64
	ProviderMessageID string
	Origin            Origin
	// ToolTimes holds the execution times of the tool calls this node's
	// tool_result blocks answer, keyed by tool_use id. It is stored beside
	// the node, outside its content hash, exactly like Origin: identity must
	// not change when a time is known.
	ToolTimes map[string]ToolTime
}

// State is a conversation's mutable position: where its head is and which
// ordinal the next inserted node takes. ClearPending reports that a /clear is
// waiting for its boundary row.
type State struct {
	HeadID       string
	NextOrdinal  int
	ClearPending bool
	// ForkFromID is the node this conversation was forked from, "" for none.
	// It is set when the conversation is created and never changes.
	ForkFromID string
	// ForkFromConversationID is the conversation ForkFromID belongs to.
	ForkFromConversationID string
}

// Lease is a write fence on one conversation. A zero Lease is unfenced.
type Lease struct {
	ConversationID, Holder, Token string
	ExpiresAt                     time.Time
}

// Held reports whether l fences anything.
func (l Lease) Held() bool { return l.ConversationID != "" && l.Token != "" }

// ErrNotFound reports a conversation the backend does not hold.
var ErrNotFound = errors.New("conv: conversation not found")

// ErrConflict reports that a write's expectation about the conversation no
// longer holds: the head or next ordinal moved, or the path hash it would
// insert is already there. It is retried by Append, never surfaced.
var ErrConflict = errors.New("conv: conversation head moved")

// ErrLeaseLost reports that another holder took the conversation over. It is
// returned as-is, never retried: the caller must stop writing AND stop acting.
var ErrLeaseLost = errors.New("store: conversation lease lost") // text kept: store.ErrLeaseLost aliases it

// TxExec runs one statement on the transaction a Commit is part of. It is the
// only door a Finalize hook has to the database, so pkg/conv stays free of any
// driver import.
type TxExec interface {
	Exec(ctx context.Context, sql string, args ...any) (rowsAffected int64, err error)
}

// Commit is one atomic tree write: the rows to insert and the head they leave
// behind.
type Commit struct {
	ConversationID      string
	ExpectHead          string
	ExpectNextOrdinal   int
	Rows                []*Node // new rows; ordinals ExpectNextOrdinal.., ids minted by the core
	NewHead             string  // "" only when the conversation ends with no head (retract of a lone root)
	Forks               int
	Fallback            bool
	ConsumeClearPending bool
	Lease               Lease // zero = unfenced
	// Finalize, when non-nil, runs inside the commit's transaction after every
	// insert and the conversation counters, and before the transaction commits.
	// An error rolls the whole commit back, and the backend must return that error
	// unchanged: a backend that swallowed it would commit the rows and lose the
	// hook's writes. A backend that commits without running a non-nil Finalize
	// breaks the contract; Handle.Append reports it as ErrFinalizeNotRun.
	Finalize func(ctx context.Context, x TxExec) error
}

// FetchRowErrors reports individual rows that could not be decoded. Fetch
// may return the remaining nodes with this error; other errors invalidate the
// whole query. Exact replay can use the valid rows before the failing ordinal.
// Keys are node IDs. The diagnostic is internal: do not send it to replay clients.
type FetchRowErrors map[string]error

func (e FetchRowErrors) Error() string {
	var text strings.Builder
	fmt.Fprintf(&text, "conv: could not decode %d fetched node(s)", len(e))
	for _, id := range slices.Sorted(maps.Keys(e)) {
		fmt.Fprintf(&text, "; node %s: %v", id, e[id])
	}
	return text.String()
}

// Unwrap returns the underlying row errors in node-ID order.
func (e FetchRowErrors) Unwrap() []error {
	var causes []error
	for _, id := range slices.Sorted(maps.Keys(e)) {
		if cause := e[id]; cause != nil {
			causes = append(causes, cause)
		}
	}
	return causes
}

// Backend is the storage a Store sits in front of. Every method is
// conversation-scoped, with one exception: the conversation's ForkFromID is a
// legal foreign parent of its rows and a legal foreign DerivedFromID of its
// roots. Walk stops at it (the foreign node is not returned); any other foreign
// id is ErrNotFound from Walk and from Commit.
type Backend interface {
	State(ctx context.Context, convID string) (State, error)
	// Walk returns refs from fromID toward the root, head-first. crossRoots follows a
	// root's DerivedFromID; false stops at the first root. An id the conversation
	// does not hold — including a node of another conversation — is ErrNotFound,
	// never an empty chain: an empty walk would hide a head pointing out of its
	// conversation. The conversation's ForkFromID is the one legal foreign
	// reference: a walk reaching it ends there and does not return it, and any
	// other id outside the conversation is ErrNotFound rather than a truncated
	// chain.
	Walk(ctx context.Context, convID, fromID string, crossRoots bool) ([]Ref, error)
	// Fetch may return successful rows alongside a FetchRowErrors. Callers
	// that need a complete read must discard the rows on any error.
	Fetch(ctx context.Context, convID string, ids []string) ([]*Node, error)
	Lookup(ctx context.Context, convID string, hashes []convtree.Hash) (map[convtree.Hash]Ref, error)
	Roots(ctx context.Context, convID string) ([]*Node, error)                                      // parent-less placed nodes, ordinal DESC
	ByProviderMessageID(ctx context.Context, convID, providerMessageID string) (*Node, bool, error) // placed rows only, newest ordinal
	HasChild(ctx context.Context, convID, parentID string) (bool, error)
	// Commit is atomic. A head/next_ordinal mismatch or a path_hash insert conflict is
	// ErrConflict; a fence failure is ErrLeaseLost. The fence is checked first, so a
	// taken-over writer always sees ErrLeaseLost, even when the head moved too — a
	// conflict is retried and a lost lease is not. A row whose ParentID or
	// DerivedFromID names a node the conversation does not hold is ErrNotFound,
	// never ErrConflict, so a caller does not retry a write that cannot land. The
	// conversation's ForkFromID is that one legal foreign reference: it may be
	// any row's ParentID and a root row's DerivedFromID, and every other foreign
	// id is still ErrNotFound.
	// Returns the rows' created_at.
	Commit(ctx context.Context, c Commit) (time.Time, error)
}

// Options configures a Store. Every zero value is the documented default, not
// an off switch: CacheBytes 0 is 256 MiB and IdleTTL 0 is five minutes.
type Options struct {
	CacheBytes int64         // 0 = 256 MiB
	IdleTTL    time.Duration // 0 = 5 minutes
	Now        func() time.Time
}

// PageQuery bounds a Page read. Every field is optional; the zero value reads
// the whole transcript.
type PageQuery struct {
	// AfterOrdinal keeps nodes whose ordinal is strictly greater.
	AfterOrdinal *int
	// Before keeps nodes whose CreatedAt is strictly earlier.
	Before *time.Time
	// Limit keeps only the newest N nodes left after the other bounds, widened
	// backwards so the page never splits nodes that share a CreatedAt: a client
	// pages with the oldest time it received as the next Before, and a split
	// group's older half would carry that same time and be skipped for good. A
	// page can therefore hold more than Limit nodes. Limit must be positive.
	Limit *int
}

// Append describes one append onto the conversation tree: where the chain
// starts and the nodes to append under it. Exactly one parent mode is set.
type Append struct {
	// Parent: exactly one of ParentID, FromHead, Root.
	ParentID string
	FromHead bool   // parent = current head; no head makes Nodes[0] a RootKindRoot root
	Root     string // convtree.RootKind*
	// Root only: at most one of DerivedFromID, DerivedFromHead.
	DerivedFromID       string
	DerivedFromHead     bool
	Nodes               []NewNode // empty only with ParentID: then only the head moves
	Fallback            bool
	ConsumeClearPending bool
	// Finalize, when non-nil, writes to the database in the same transaction as
	// the append. res is the whole chain with the identities the commit gives it:
	// ids and ordinals set, in append order, held nodes included. Only the nodes
	// this commit inserts have a zero CreatedAt; a node the conversation already
	// held keeps the one its own commit wrote. The nodes belong to the store, so
	// the hook reads them and never mutates or retains them.
	//
	// A caller may re-issue the append after an ambiguous commit (the server
	// committed, the client saw a network error) and the hook then runs again
	// against nodes that already exist, so every statement must be a constant of
	// the call: no increments, no now(). An error from the hook rolls the append
	// back and is never retried.
	Finalize func(ctx context.Context, x TxExec, res Result) error
}

// NewNode is one message to append, before the core assigns its identity.
type NewNode struct {
	Msg               msg.Message // Role always read from here
	Content           []byte      // optional stored bytes; nil = msganthropic.EncodeContent(Msg)
	ToolUseIDs        []string    // nil = derived from Msg (tool_use ids and tool_result ids)
	StopReason        string
	InputTokens       *int64
	OutputTokens      *int64
	Kind              string // non-root rows only (KindCompactionTail)
	ProviderMessageID string
	Origin            Origin // "" = unclassified
	// ToolTimes is the execution times of the tool calls this node's
	// tool_result blocks answer, keyed by tool_use id. A call with neither
	// time known has no entry. Not part of the node's path hash.
	ToolTimes map[string]ToolTime
}

// Result is what an append did: the identity of every input node, in order,
// inserted or already present, and how many of them this call inserted.
type Result struct {
	Nodes    []*Node
	Inserted int
}

// IsClearBoundary reports whether n is the synthetic user row a /clear writes.
func IsClearBoundary(n *Node) bool {
	if n == nil || n.Kind != KindClear || n.Msg.Role != msg.User || len(n.Msg.Content) != 1 {
		return false
	}
	text, ok := n.Msg.Content[0].(msg.Text)
	return ok && text.Text == slashcmd.ClearBoundaryText
}

// Snapshot is one conversation's whole tree as it stood when the snapshot was
// taken: every node the walk reached, chronological (root first). Its views
// iterate the slice with no lock, and the nodes it holds stay readable after
// the cache has evicted them.
type Snapshot struct {
	nodes []*Node
}

// Head returns the newest node of the tree, or nil for an empty conversation.
func (sn *Snapshot) Head() *Node {
	if len(sn.nodes) == 0 {
		return nil
	}
	return sn.nodes[len(sn.nodes)-1]
}

// History yields every node of the tree, chronological, crossing compaction
// and clear boundaries.
func (sn *Snapshot) History() iter.Seq[*Node] {
	return func(yield func(*Node) bool) {
		for _, n := range sn.nodes {
			if !yield(n) {
				return
			}
		}
	}
}

// Working yields the suffix from the nearest root: the path a new request
// replays.
func (sn *Snapshot) Working() iter.Seq[*Node] {
	start := 0
	for i, n := range sn.nodes {
		if n.ParentID == "" {
			start = i
		}
	}
	return func(yield func(*Node) bool) {
		for _, n := range sn.nodes[start:] {
			if !yield(n) {
				return
			}
		}
	}
}

// Transcript yields History minus KindCompactionTail: the rows a reader renders
// as the conversation.
func (sn *Snapshot) Transcript() iter.Seq[*Node] {
	return func(yield func(*Node) bool) {
		for _, n := range sn.nodes {
			if n.Kind == KindCompactionTail {
				continue
			}
			if !yield(n) {
				return
			}
		}
	}
}
