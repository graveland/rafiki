// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/convtree"
	msganthropic "go.graveland.dev/rafiki/pkg/msg/anthropic"
)

// ConvBackend is conv.Backend over Postgres: one conversation's node tree in
// conversations.conversation_message, its position on
// conversations.conversation.
//
// It writes one atomic tree write in the transaction shape conv's Append
// expects — the conversation row locked FOR UPDATE, the lease re-checked under
// FOR SHARE, the nodes inserted with ON CONFLICT (conversation_id, path_hash)
// DO NOTHING, and the conversation's counters moved in one UPDATE — so the
// commit cannot disagree with the tree the core hashed.
type ConvBackend struct{ pool *pgxpool.Pool }

// NewConvBackend returns a conv.Backend backed by pool.
func NewConvBackend(pool *pgxpool.Pool) *ConvBackend { return &ConvBackend{pool: pool} }

var _ conv.Backend = (*ConvBackend)(nil)

// refColumns is the light column list Walk reads: a node's place in the tree
// without its content.
const refColumns = `
	id::text, coalesce(parent_id::text, ''), coalesce(derived_from_id::text, ''),
	ordinal, coalesce(depth, 0), coalesce(kind, ''), created_at, path_hash`

// nodeColumns is refColumns plus the stored message: what Fetch, Roots and
// ByProviderMessageID hand back. content is read through its own rendering —
// jsonb's text output — because that is the stored JSON a node is re-stored
// from, not whatever bytes the writer happened to hand the append.
const nodeColumns = refColumns + `,
	role, content::text, coalesce(tool_use_ids, '{}'), coalesce(stop_reason, ''),
	input_tokens, output_tokens, coalesce(provider_message_id, ''), coalesce(origin, ''),
	coalesce(tool_times::text, '')`

// rowScanner is the half of pgx.Row and pgx.Rows a scan helper needs.
type rowScanner interface {
	Scan(dest ...any) error
}

// State returns the conversation's head, next ordinal, pending-clear flag and
// its immutable fork edge.
func (b *ConvBackend) State(ctx context.Context, convID string) (conv.State, error) {
	var st conv.State
	err := b.pool.QueryRow(ctx, `
		SELECT coalesce(c.head_id::text, ''), c.next_ordinal, c.clear_pending,
		       coalesce(c.fork_from::text, ''), coalesce(f.conversation_id::text, '')
		  FROM conversations.conversation c
		  LEFT JOIN conversations.conversation_message f ON f.id = c.fork_from
		 WHERE c.id = $1::uuid`, convID).
		Scan(&st.HeadID, &st.NextOrdinal, &st.ClearPending, &st.ForkFromID, &st.ForkFromConversationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return conv.State{}, fmt.Errorf("%w: %s", conv.ErrNotFound, convID)
	}
	if err != nil {
		return conv.State{}, fmt.Errorf("conv backend: state %s: %w", convID, err)
	}
	return st, nil
}

// Walk returns the chain from fromID toward the root, head-first, in one
// recursive CTE. Every step is scoped to the conversation, so a parent id from
// another conversation cannot walk into it; a root's DerivedFromID is followed
// only when crossRoots is set, which is what stops the working path at a
// compaction or clear boundary. An id the conversation does not hold is
// conv.ErrNotFound, never an empty chain: an empty answer would hide a head
// pointing out of its conversation.
//
// The CTE truncates silently at a foreign parent, so the last ref it reached is
// checked against the conversation's fork edge: stopping there is the borrowed
// segment, and any other id outside the conversation is conv.ErrNotFound rather
// than a chain that quietly ends early.
func (b *ConvBackend) Walk(ctx context.Context, convID, fromID string, crossRoots bool) ([]conv.Ref, error) {
	if fromID == "" {
		return nil, fmt.Errorf("%w: no node to walk from in conversation %s", conv.ErrNotFound, convID)
	}
	rows, err := b.pool.Query(ctx, `
		WITH RECURSIVE walk AS (
		  SELECT m.id, m.parent_id, m.derived_from_id, m.ordinal, coalesce(m.depth, 0) AS depth,
		         coalesce(m.kind, '') AS kind, m.created_at, m.path_hash, 0 AS step
		    FROM conversations.conversation_message m
		   WHERE m.conversation_id = $1::uuid AND m.id = $2::uuid
		  UNION ALL
		  SELECT p.id, p.parent_id, p.derived_from_id, p.ordinal, coalesce(p.depth, 0),
		         coalesce(p.kind, ''), p.created_at, p.path_hash, walk.step + 1
		    FROM conversations.conversation_message p
		    JOIN walk ON p.id = CASE
		                         WHEN walk.parent_id IS NOT NULL THEN walk.parent_id
		                         WHEN $3::boolean AND walk.derived_from_id IS NOT NULL
		                           THEN walk.derived_from_id
		                       END
		   WHERE p.conversation_id = $1::uuid
		)
		SELECT `+refColumns+`
		  FROM walk ORDER BY step`, convID, fromID, crossRoots)
	if err != nil {
		return nil, fmt.Errorf("conv backend: walk %s from %s: %w", convID, fromID, err)
	}
	defer rows.Close()

	var out []conv.Ref
	for rows.Next() {
		ref, err := scanRef(convID, rows)
		if err != nil {
			return nil, fmt.Errorf("conv backend: walk %s: %w", convID, err)
		}
		out = append(out, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conv backend: walk %s: %w", convID, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: node %s is not in conversation %s", conv.ErrNotFound, fromID, convID)
	}
	last := out[len(out)-1]
	next := last.ParentID
	if next == "" && crossRoots {
		next = last.DerivedFromID
	}
	if next != "" {
		forkFrom, err := b.forkFromOf(ctx, convID)
		if err != nil {
			return nil, err
		}
		if next != forkFrom {
			return nil, fmt.Errorf("%w: node %s's parent %s is not in conversation %s",
				conv.ErrNotFound, last.ID, next, convID)
		}
	}
	return out, nil
}

// forkFromOf reads the conversation's one declared foreign edge.
func (b *ConvBackend) forkFromOf(ctx context.Context, convID string) (string, error) {
	var forkFrom string
	err := b.pool.QueryRow(ctx,
		`SELECT coalesce(fork_from::text, '') FROM conversations.conversation WHERE id = $1::uuid`,
		convID).Scan(&forkFrom)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: %s", conv.ErrNotFound, convID)
	}
	if err != nil {
		return "", fmt.Errorf("conv backend: read fork edge of %s: %w", convID, err)
	}
	return forkFrom, nil
}

// Fetch returns the nodes of ids the conversation holds, in the order asked
// for. An id it does not hold is omitted, as an IN query would.
func (b *ConvBackend) Fetch(ctx context.Context, convID string, ids []string) ([]*conv.Node, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := b.pool.Query(ctx, `
		SELECT `+nodeColumns+`
		  FROM conversations.conversation_message
		 WHERE conversation_id = $1::uuid AND id = ANY($2::uuid[])`, convID, ids)
	if err != nil {
		return nil, fmt.Errorf("conv backend: fetch %s: %w", convID, err)
	}
	defer rows.Close()

	byID := make(map[string]*conv.Node, len(ids))
	var failures conv.FetchRowErrors
	for rows.Next() {
		n, err := scanNode(convID, rows)
		if err != nil {
			if n == nil {
				return nil, fmt.Errorf("conv backend: fetch %s: %w", convID, err)
			}
			if failures == nil {
				failures = make(conv.FetchRowErrors)
			}
			failures[n.ID] = err
			continue
		}
		byID[n.ID] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conv backend: fetch %s: %w", convID, err)
	}
	out := make([]*conv.Node, 0, len(byID))
	for _, id := range ids {
		if n, ok := byID[id]; ok {
			out = append(out, n)
		}
	}
	if failures != nil {
		return out, failures
	}
	return out, nil
}

// Lookup returns the refs of the nodes the conversation holds under hashes.
func (b *ConvBackend) Lookup(ctx context.Context, convID string, hashes []convtree.Hash) (map[convtree.Hash]conv.Ref, error) {
	out := make(map[convtree.Hash]conv.Ref, len(hashes))
	if len(hashes) == 0 {
		return out, nil
	}
	raw := make([][]byte, len(hashes))
	for i, h := range hashes {
		raw[i] = h[:]
	}
	rows, err := b.pool.Query(ctx, `
		SELECT `+refColumns+`
		  FROM conversations.conversation_message
		 WHERE conversation_id = $1::uuid AND path_hash = ANY($2::bytea[])`, convID, raw)
	if err != nil {
		return nil, fmt.Errorf("conv backend: lookup %s: %w", convID, err)
	}
	defer rows.Close()

	for rows.Next() {
		ref, err := scanRef(convID, rows)
		if err != nil {
			return nil, fmt.Errorf("conv backend: lookup %s: %w", convID, err)
		}
		out[ref.PathHash] = ref
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conv backend: lookup %s: %w", convID, err)
	}
	return out, nil
}

// Roots returns the conversation's parent-less placed nodes, newest ordinal
// first.
func (b *ConvBackend) Roots(ctx context.Context, convID string) ([]*conv.Node, error) {
	return b.queryNodes(ctx, convID, `
		SELECT `+nodeColumns+`
		  FROM conversations.conversation_message
		 WHERE conversation_id = $1::uuid AND parent_id IS NULL AND path_hash IS NOT NULL
		 ORDER BY ordinal DESC`, convID)
}

// ByProviderMessageID returns the newest placed node carrying the upstream
// message id.
func (b *ConvBackend) ByProviderMessageID(ctx context.Context, convID, providerMessageID string) (*conv.Node, bool, error) {
	nodes, err := b.queryNodes(ctx, convID, `
		SELECT `+nodeColumns+`
		  FROM conversations.conversation_message
		 WHERE conversation_id = $1::uuid AND provider_message_id = $2 AND path_hash IS NOT NULL
		 ORDER BY ordinal DESC LIMIT 1`, convID, providerMessageID)
	if err != nil {
		return nil, false, err
	}
	if len(nodes) == 0 {
		return nil, false, nil
	}
	return nodes[0], true, nil
}

// HasChild reports whether parentID has a child in the conversation. It reads
// parent_id only, which is the edge Append's fork check counts.
func (b *ConvBackend) HasChild(ctx context.Context, convID, parentID string) (bool, error) {
	var exists bool
	err := b.pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM conversations.conversation_message
		               WHERE conversation_id = $1::uuid AND parent_id = $2::uuid)`,
		convID, parentID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("conv backend: has child %s of %s: %w", parentID, convID, err)
	}
	return exists, nil
}

// Commit applies one atomic tree write: the conversation row is locked FOR
// UPDATE (which is what makes the head comparison meaningful and the head move
// atomic with the insert), a held lease is re-checked under FOR SHARE (a
// takeover's UPDATE blocks until this transaction ends, so a writer that wakes
// after a takeover writes nothing), the nodes are inserted with ON CONFLICT
// (conversation_id, path_hash) DO NOTHING, and the conversation's counters move
// in one UPDATE.
//
// The fence is checked before the head comparison, so a taken-over writer always
// hears conv.ErrLeaseLost rather than a conflict its caller would retry. A stale
// head or next_ordinal under a live lease is conv.ErrConflict, an insert that
// returns no row is conv.ErrConflict (the path hash is already stored), and a
// row hanging off a node the conversation does not hold is conv.ErrNotFound.
// The created_at it returns is the transaction's, shared by every row inserted
// here; a commit with no rows returns the zero time, since nothing was stamped.
func (b *ConvBackend) Commit(ctx context.Context, c conv.Commit) (time.Time, error) {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("conv commit: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		head        string
		nextOrdinal int
		forkFrom    string
	)
	err = tx.QueryRow(ctx, `
		SELECT coalesce(head_id::text, ''), next_ordinal, coalesce(fork_from::text, '')
		  FROM conversations.conversation WHERE id = $1::uuid FOR UPDATE`, c.ConversationID).
		Scan(&head, &nextOrdinal, &forkFrom)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, fmt.Errorf("%w: %s", conv.ErrNotFound, c.ConversationID)
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("conv commit: lock conversation: %w", err)
	}

	// The fence comes before the comparison on purpose. A writer that has been
	// taken over usually has a stale head too, and a conflict would be retried
	// by the caller's CAS loop until it gave up reporting "the head moved" for
	// "you lost the lease". The lease is the answer that ends the writer.
	if err := fenceLease(ctx, tx, c.ConversationID, c.Lease); err != nil {
		return time.Time{}, fmt.Errorf("conv commit: %w", err)
	}

	if head != c.ExpectHead || nextOrdinal != c.ExpectNextOrdinal {
		return time.Time{}, fmt.Errorf("%w: conversation %s is at head %q ordinal %d, not head %q ordinal %d",
			conv.ErrConflict, c.ConversationID, head, nextOrdinal, c.ExpectHead, c.ExpectNextOrdinal)
	}

	if err := checkCommitParents(ctx, tx, c, forkFrom); err != nil {
		return time.Time{}, fmt.Errorf("conv commit: %w", err)
	}

	inserted := make([]string, 0, len(c.Rows))
	var created time.Time
	for i, row := range c.Rows {
		toolTimes, err := encodeToolTimes(row.ToolTimes)
		if err != nil {
			return time.Time{}, fmt.Errorf("conv commit: node %d: %w", i, err)
		}
		var at time.Time
		err = tx.QueryRow(ctx, `
			INSERT INTO conversations.conversation_message
				(id, conversation_id, ordinal, role, content, tool_use_ids, input_tokens,
				 output_tokens, stop_reason, kind, parent_id, derived_from_id, path_hash,
				 hash_version, depth, provider_message_id, origin, tool_times)
			VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8, $9, $10, $11::uuid, $12::uuid,
			        $13, $14, $15, $16, $17, $18)
			ON CONFLICT (conversation_id, path_hash) DO NOTHING
			RETURNING created_at`,
			row.ID, c.ConversationID, row.Ordinal, row.Msg.Role.String(), row.Content,
			row.ToolUseIDs, row.InputTokens, row.OutputTokens, nullString(row.StopReason),
			nullString(row.Kind), nullString(row.ParentID), nullString(row.DerivedFromID),
			row.PathHash[:], convtree.HashVersion, row.Depth, nullString(row.ProviderMessageID),
			nullString(string(row.Origin)), toolTimes,
		).Scan(&at)
		if errors.Is(err, pgx.ErrNoRows) {
			return time.Time{}, fmt.Errorf("%w: node %d's path hash is already stored", conv.ErrConflict, i)
		}
		if err != nil {
			return time.Time{}, fmt.Errorf("conv commit: insert node %d: %w", i, err)
		}
		inserted = append(inserted, row.ID)
		if i == 0 {
			created = at
		}
	}

	var newHead any
	if c.NewHead != "" {
		newHead = c.NewHead
	}
	// updated_at doubles as the conversation's last activity; ListConversations sorts by it.
	// It moves only when this commit stored a message ($2 is the stored count): a head retract
	// or any zero-row commit moves the head without adding activity.
	if _, err := tx.Exec(ctx, `
		UPDATE conversations.conversation SET
			updated_at     = CASE WHEN $2 > 0 THEN now() ELSE updated_at END,
			next_ordinal   = next_ordinal + $2,
			head_id        = $3::uuid,
			node_count     = node_count + $2,
			fork_count     = fork_count + $4,
			fallback_count = fallback_count + $5,
			payload_bytes  = payload_bytes + coalesce((
				SELECT sum(octet_length(content::text)) FROM conversations.conversation_message
				 WHERE id = ANY($6::uuid[])), 0),
			clear_pending  = CASE WHEN $7 THEN false ELSE clear_pending END
		 WHERE id = $1::uuid`,
		c.ConversationID, len(inserted), newHead, c.Forks, boolInt(c.Fallback),
		inserted, c.ConsumeClearPending); err != nil {
		return time.Time{}, fmt.Errorf("conv commit: update conversation: %w", err)
	}

	if c.Finalize != nil {
		if err := c.Finalize(ctx, pgxTxExec{tx: tx}); err != nil {
			return time.Time{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return time.Time{}, fmt.Errorf("conv commit: commit: %w", err)
	}
	if len(inserted) > 0 {
		if fn := messageCommitObserver.Load(); fn != nil {
			(*fn)(c.ConversationID)
		}
	}
	return created, nil
}

// pgxTxExec exposes the commit's transaction to a Finalize hook as a conv.TxExec.
type pgxTxExec struct{ tx pgx.Tx }

func (e pgxTxExec) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := e.tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// messageCommitObserver is told, after every commit that stored at least one
// message, which conversation received it. The daemon's recall indexer
// registers here so new messages schedule their own indexing. It is process
// wide because conversations are written through several stores that share no
// owner (the daemon's, the capture path's, the LLM client's), and all of them
// commit through ConvBackend.
var messageCommitObserver atomic.Pointer[func(conversationID string)]

// ObserveMessageCommits registers fn as the message-commit observer, replacing
// any earlier one, and returns a function that unregisters it if it is still
// the current one. fn runs on the committing goroutine after the commit, so it
// must not block.
func ObserveMessageCommits(fn func(conversationID string)) (stop func()) {
	messageCommitObserver.Store(&fn)
	return func() { messageCommitObserver.CompareAndSwap(&fn, nil) }
}

// checkCommitParents refuses a commit whose rows hang off nodes the
// conversation does not hold, before anything is inserted. A row id is globally
// unique, so parent_id's foreign key accepts a node of ANOTHER conversation;
// this check is what keeps one conversation's tree out of another's. Ids minted
// by this same commit are known, so a chain inserted in one transaction passes.
// forkFrom is the conversation's one declared foreign edge — a legal parent of
// any row and a legal derived-from of a root — and the only foreign id this
// check lets through.
func checkCommitParents(ctx context.Context, tx pgx.Tx, c conv.Commit, forkFrom string) error {
	known := make(map[string]bool, len(c.Rows))
	for _, row := range c.Rows {
		known[row.ID] = true
	}
	var refs []string
	for _, row := range c.Rows {
		for _, id := range [2]string{row.ParentID, row.DerivedFromID} {
			if id == "" || known[id] || (forkFrom != "" && id == forkFrom) {
				continue
			}
			known[id] = true
			refs = append(refs, id)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	rows, err := tx.Query(ctx, `
		SELECT id::text FROM conversations.conversation_message
		 WHERE conversation_id = $1::uuid AND id = ANY($2::uuid[])`, c.ConversationID, refs)
	if err != nil {
		return fmt.Errorf("check row parents: %w", err)
	}
	defer rows.Close()

	found := make(map[string]bool, len(refs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return fmt.Errorf("check row parents: %w", err)
		}
		found[id] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("check row parents: %w", err)
	}
	for _, id := range refs {
		if !found[id] {
			return fmt.Errorf("%w: node %s is not in conversation %s", conv.ErrNotFound, id, c.ConversationID)
		}
	}
	return nil
}

// queryNodes runs a node-columns query and scans every row.
func (b *ConvBackend) queryNodes(ctx context.Context, convID, sql string, args ...any) ([]*conv.Node, error) {
	rows, err := b.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("conv backend: read %s: %w", convID, err)
	}
	defer rows.Close()

	var out []*conv.Node
	for rows.Next() {
		n, err := scanNode(convID, rows)
		if err != nil {
			return nil, fmt.Errorf("conv backend: read %s: %w", convID, err)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conv backend: read %s: %w", convID, err)
	}
	return out, nil
}

// scanRef reads the light columns of one row. A legacy row written before the
// tree existed has no path hash; its ref carries the zero hash, which no
// Lookup can match and no append can reuse.
func scanRef(convID string, r rowScanner) (conv.Ref, error) {
	var (
		ref  conv.Ref
		hash []byte
	)
	if err := r.Scan(&ref.ID, &ref.ParentID, &ref.DerivedFromID, &ref.Ordinal, &ref.Depth,
		&ref.Kind, &ref.CreatedAt, &hash); err != nil {
		return conv.Ref{}, err
	}
	ref.ConversationID = convID
	h, err := decodeHash(ref.ID, hash)
	if err != nil {
		return conv.Ref{}, err
	}
	ref.PathHash = h
	return ref, nil
}

// scanNode reads a node row: a ref plus the stored message. Content is the
// column's own rendering — jsonb's text output — and not a re-encode of the
// decoded message, because Content is authoritative for re-storage: a
// compaction tail copies it verbatim, so a codec bug must surface as content
// that no longer matches rather than be silently normalised away here. The
// consequence is that Content is not byte-identical to what the append handed
// in (jsonb sorts object keys and normalises whitespace); its identity is its
// path hash, which is computed from the canonical form and is unaffected.
func scanNode(convID string, r rowScanner) (*conv.Node, error) {
	var (
		n        conv.Node
		hash     []byte
		role     string
		content  []byte
		origin   string
		toolTime string
		err      error
	)
	if err := r.Scan(&n.ID, &n.ParentID, &n.DerivedFromID, &n.Ordinal, &n.Depth, &n.Kind,
		&n.CreatedAt, &hash, &role, &content, &n.ToolUseIDs, &n.StopReason,
		&n.InputTokens, &n.OutputTokens, &n.ProviderMessageID, &origin, &toolTime); err != nil {
		return nil, err
	}
	n.ConversationID = convID
	n.Origin = conv.Origin(origin)
	if n.ToolTimes, err = decodeToolTimes([]byte(toolTime)); err != nil {
		return &n, fmt.Errorf("node %s: %w", n.ID, err)
	}
	h, err := decodeHash(n.ID, hash)
	if err != nil {
		return &n, err
	}
	n.PathHash = h
	message, err := msganthropic.Decode(role, content)
	if err != nil {
		return &n, fmt.Errorf("decode node %s: %w", n.ID, err)
	}
	n.Msg = message
	n.Content = content
	return &n, nil
}

// decodeHash turns a stored path hash into a convtree.Hash.
func decodeHash(id string, raw []byte) (convtree.Hash, error) {
	var h convtree.Hash
	if raw == nil {
		return h, nil
	}
	if len(raw) != len(h) {
		return h, fmt.Errorf("node %s has a malformed path hash", id)
	}
	copy(h[:], raw)
	return h, nil
}

// toolTimeJSON is the stored shape of one tool call's times: each member that
// is known, as RFC3339Nano UTC.
type toolTimeJSON struct {
	StartedAt string `json:"started_at,omitempty"`
	EndedAt   string `json:"ended_at,omitempty"`
}

// encodeToolTimes renders a node's tool times as the JSON the tool_times
// column holds, or nil for a message with no timed call (SQL NULL). A call
// with neither time known is left out, and an unknown member is omitted.
func encodeToolTimes(v map[string]conv.ToolTime) ([]byte, error) {
	if len(v) == 0 {
		return nil, nil
	}
	out := make(map[string]toolTimeJSON, len(v))
	for id, t := range v {
		if id == "" || t.Empty() {
			continue
		}
		entry := toolTimeJSON{}
		if !t.StartedAt.IsZero() {
			entry.StartedAt = t.StartedAt.UTC().Format(time.RFC3339Nano)
		}
		if !t.EndedAt.IsZero() {
			entry.EndedAt = t.EndedAt.UTC().Format(time.RFC3339Nano)
		}
		out[id] = entry
	}
	if len(out) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("encode tool times: %w", err)
	}
	return raw, nil
}

// decodeToolTimes reads the tool_times column's text output back. Empty text
// (NULL) is no times. A malformed document or time is an error on that row,
// like a malformed path hash.
func decodeToolTimes(raw []byte) (map[string]conv.ToolTime, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	var stored map[string]toolTimeJSON
	if err := json.Unmarshal(raw, &stored); err != nil {
		return nil, fmt.Errorf("tool_times: %w", err)
	}
	out := make(map[string]conv.ToolTime, len(stored))
	for id, entry := range stored {
		var t conv.ToolTime
		if entry.StartedAt != "" {
			at, err := time.Parse(time.RFC3339Nano, entry.StartedAt)
			if err != nil {
				return nil, fmt.Errorf("tool_times %s started_at: %w", id, err)
			}
			t.StartedAt = at
		}
		if entry.EndedAt != "" {
			at, err := time.Parse(time.RFC3339Nano, entry.EndedAt)
			if err != nil {
				return nil, fmt.Errorf("tool_times %s ended_at: %w", id, err)
			}
			t.EndedAt = at
		}
		if t.Empty() {
			continue
		}
		out[id] = t
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}
