// SPDX-License-Identifier: Apache-2.0

// Package inboxdb is the Postgres implementation of inbox.Store.
//
// It is a separate package for the same reason tasksdb and eventlogdb are:
// Go imports whole packages, so while this lived in pkg/inbox every binary
// touching an inbox type would link pgx -- including cmd/rafiki, a socket
// client that must never open a database. The Store INTERFACE and every data
// type stay in pkg/inbox.
package inboxdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/inbox"
)

const acceptSQL = `
INSERT INTO conversations.agent_inbox (id, child_id, mode, source, coalesce_key, body, attachments)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING accepted_at`

// Lock the live destination against Close/Forget or a foreign takeover in
// the same statement that inserts. An AFTER-insert check could not unaccept
// a committed row. A local active recovery claim may still present exited.
const acceptPeerSQL = `
INSERT INTO conversations.agent_inbox (id, child_id, mode, source, coalesce_key, body, attachments, peer_payload_bytes, accepted_at)
SELECT $1, c.child_id, $3, $4, $5, $6, $7, $9,
       GREATEST(clock_timestamp(), (
         SELECT i.accepted_at + interval '1 microsecond' FROM conversations.agent_inbox i
         WHERE i.child_id = c.child_id AND i.state = 'pending'
         ORDER BY i.accepted_at DESC, i.id DESC LIMIT 1
       ))
FROM conversations.child c
WHERE c.child_id = $2 AND c.closed_at IS NULL
 AND COALESCE(NULLIF(c.labels->>'rafiki/daemon',''),$8) = $8
 AND COALESCE(NULLIF(c.daemon_id,''),$8) = $8
FOR SHARE OF c
RETURNING accepted_at`

// ErrPeerTargetChanged means the durable acceptance guard admitted no row.
var ErrPeerTargetChanged = errors.New("inbox: peer target no longer belongs to this daemon")

const pendingSQL = `
SELECT id, child_id, mode, source, coalesce_key, body, attachments, accepted_at
  FROM conversations.agent_inbox
 WHERE child_id = $1 AND state = 'pending'
 ORDER BY accepted_at ASC, id ASC`

const pendingOrdinarySQL = `
SELECT id, child_id, mode, source, coalesce_key, body, attachments, accepted_at
  FROM conversations.agent_inbox
 WHERE child_id = $1 AND state = 'pending' AND source <> '!agent-message'`

const pendingPeerWhere = `child_id = $1 AND state = 'pending' AND source = '!agent-message'`

// Limit before detoasting payloads. With exhausted senders, seek from one
// distinct sender key to the next using the sender index, then take bounded
// prefixes from eligible senders only. An arbitrarily deep held sender does
// not hide a later row from another sender behind its payloads or index range.
const peerCandidatesSQL = `
 SELECT id, accepted_at FROM conversations.agent_inbox
 WHERE ` + pendingPeerWhere + ` AND id <> ALL($2::text[]) AND (accepted_at, id) > ($3::timestamptz, $4::text)
 ORDER BY accepted_at, id LIMIT $5`

const peerSenderCandidatesSQL = `
 WITH RECURSIVE senders(key) AS (
   (SELECT coalesce_key FROM conversations.agent_inbox WHERE ` + pendingPeerWhere + ` ORDER BY coalesce_key LIMIT 1)
   UNION ALL
   SELECT n.coalesce_key FROM senders s CROSS JOIN LATERAL (
     SELECT coalesce_key FROM conversations.agent_inbox WHERE ` + pendingPeerWhere + ` AND coalesce_key > s.key ORDER BY coalesce_key LIMIT 1
   ) n
 )
 SELECT r.id, r.accepted_at FROM (SELECT key FROM senders WHERE key <> ALL($7::text[])) s
 CROSS JOIN LATERAL (
   SELECT id, accepted_at FROM conversations.agent_inbox
   WHERE ` + pendingPeerWhere + ` AND coalesce_key = s.key AND id <> ALL($2::text[]) AND (accepted_at, id) > ($3::timestamptz, $4::text)
   ORDER BY accepted_at, id LIMIT $5
 ) r
 ORDER BY r.accepted_at, r.id LIMIT $5`

func peerPageSQL(candidates, budget string) string {
	return `WITH candidates AS MATERIALIZED (` + candidates + `),
 sizes AS (
   SELECT c.id, row_number() OVER w AS n,
          sum(coalesce(i.peer_payload_bytes::bigint, (` + budget + `::bigint + 1))) OVER w AS bytes
   FROM candidates c JOIN conversations.agent_inbox i USING (id)
   WINDOW w AS (ORDER BY c.accepted_at, c.id)
 ), page AS MATERIALIZED (SELECT id, n FROM sizes WHERE n = 1 OR bytes <= ` + budget + `)
 SELECT i.id, child_id, mode, source, coalesce_key, body, attachments, accepted_at
 FROM page JOIN conversations.agent_inbox i USING (id) ORDER BY page.n`
}

// markSentSQL refuses to move anything that is not pending. A row already
// consumed must never go back to sent: the ack has landed, the message is in
// a turn, and re-sending it would duplicate work the model has already done.
const markSentSQL = `
UPDATE conversations.agent_inbox
   SET state = 'sent', updated_at = now()
 WHERE id = ANY($1) AND state = 'pending'`

const markConsumedSQL = `
UPDATE conversations.agent_inbox
   SET state = 'consumed', updated_at = now()
 WHERE id = ANY($1) AND state IN ('pending', 'sent')`

// resetSentSQL is scoped to ONE child on purpose. See the table comment: an
// unscoped version reaches into another live daemon's in-flight messages.
const resetSentSQL = `
UPDATE conversations.agent_inbox
   SET state = 'pending', updated_at = now()
 WHERE child_id = $1 AND state = 'sent'`

const dropSQL = `
UPDATE conversations.agent_inbox
   SET state = 'dropped', drop_reason = $2, updated_at = now()
 WHERE child_id = $1 AND state IN ('pending', 'sent')`

// rejectSQL is dropSQL scoped to the named rows rather than the whole child:
// one undeliverable batch retires, and everything queued behind it still goes.
const rejectSQL = `
UPDATE conversations.agent_inbox
   SET state = 'dropped', drop_reason = $2, updated_at = now()
 WHERE id = ANY($1) AND state IN ('pending', 'sent')`

// An ownerless legacy row is eligible, but neither owner marker may name a
// different daemon. Lock the child in the update so even a concurrent child
// row replacement must preserve the closed/owned predicate to be eligible.
const ownedClosedSQL = `c.closed_at IS NOT NULL
 AND COALESCE(NULLIF(c.labels->>'rafiki/daemon', ''), $1) = $1
 AND COALESCE(NULLIF(c.daemon_id, ''), $1) = $1`

const closedWithUndeliveredSQL = `
SELECT DISTINCT i.child_id FROM conversations.agent_inbox i
 JOIN conversations.child c ON c.child_id = i.child_id
 WHERE i.state IN ('pending', 'sent') AND ` + ownedClosedSQL + ` ORDER BY i.child_id`

const dropClosedSQL = `
WITH closed AS MATERIALIZED (
 SELECT c.child_id FROM conversations.child c
  WHERE c.child_id = $2 AND ` + ownedClosedSQL + ` FOR SHARE SKIP LOCKED
), ready AS MATERIALIZED (
 SELECT i.id FROM closed JOIN conversations.agent_inbox i USING (child_id)
  WHERE i.state IN ('pending', 'sent') FOR UPDATE OF i SKIP LOCKED
)
UPDATE conversations.agent_inbox i
   SET state = 'dropped', drop_reason = $3, updated_at = now()
  FROM ready WHERE i.id = ready.id AND i.state IN ('pending', 'sent')`

const sweepSQL = `
DELETE FROM conversations.agent_inbox
 WHERE state IN ('consumed', 'dropped') AND accepted_at < $1`

// Store is a PostgreSQL-backed inbox.Store.
type Store struct {
	pool *pgxpool.Pool
}

// New returns an inbox.Store backed by pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) Accept(ctx context.Context, in inbox.Inbound) (inbox.Inbound, error) {
	return s.accept(ctx, in, acceptSQL, nil)
}

// AcceptPeer is the durable target-bound admission path for a peer message.
func (s *Store) AcceptPeer(ctx context.Context, in inbox.Inbound, daemonID string) (inbox.Inbound, error) {
	return s.accept(ctx, in, acceptPeerSQL, []any{daemonID})
}

func (s *Store) accept(ctx context.Context, in inbox.Inbound, sql string, extra []any) (inbox.Inbound, error) {
	if in.ChildID == "" {
		return inbox.Inbound{}, errors.New("inbox: ChildID is required")
	}
	id, err := inbox.NewID()
	if err != nil {
		return inbox.Inbound{}, err
	}
	in.ID = id
	var acceptedAt time.Time
	atts := attachmentsJSON(in.Attachments)
	args := append([]any{in.ID, in.ChildID, in.Mode.String(), in.Source, in.Key, in.Text, atts}, extra...)
	if sql == acceptPeerSQL {
		encoded, _ := atts.([]byte)
		// jsonb output can add whitespace to the compact JSON from Go. A
		// small per-attachment allowance bounds that fixed schema overhead.
		args = append(args, len(in.Text)+len(encoded)+16*len(in.Attachments))
	}
	if err := s.pool.QueryRow(ctx, sql, args...).Scan(&acceptedAt); err != nil {
		if sql == acceptPeerSQL && errors.Is(err, pgx.ErrNoRows) {
			return inbox.Inbound{}, ErrPeerTargetChanged
		}
		return inbox.Inbound{}, fmt.Errorf("inbox: accept: %w", err)
	}
	in.AcceptedAt = acceptedAt.UTC()
	return in, nil
}

func (s *Store) Pending(ctx context.Context, childID string) ([]inbox.Inbound, error) {
	return s.pending(ctx, pendingSQL, childID)
}

func (s *Store) PendingOrdinary(ctx context.Context, childID string, source *string) ([]inbox.Inbound, error) {
	const order = ` ORDER BY accepted_at, id`
	if source == nil {
		return s.pending(ctx, pendingOrdinarySQL+order, childID)
	}
	return s.pending(ctx, pendingOrdinarySQL+` AND source = $2`+order, childID, *source)
}

func (s *Store) PendingPeers(ctx context.Context, childID string, quietIDs, heldSenders []string, after inbox.PeerCursor) ([]inbox.Inbound, error) {
	if quietIDs == nil {
		quietIDs = []string{}
	}
	args := []any{childID, quietIDs, after.AcceptedAt, after.ID, inbox.PeerPageRows, inbox.PeerPageBytes}
	if len(heldSenders) == 0 {
		return s.pending(ctx, peerPageSQL(peerCandidatesSQL, "$6"), args...)
	}
	return s.pending(ctx, peerPageSQL(peerSenderCandidatesSQL, "$6"), append(args, heldSenders)...)
}

func (s *Store) pending(ctx context.Context, sql string, args ...any) ([]inbox.Inbound, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("inbox: pending: %w", err)
	}
	defer rows.Close()

	var out []inbox.Inbound
	for rows.Next() {
		var r inbox.Inbound
		var mode string
		var raw []byte
		if err := rows.Scan(&r.ID, &r.ChildID, &mode, &r.Source, &r.Key, &r.Text,
			&raw, &r.AcceptedAt); err != nil {
			return nil, fmt.Errorf("inbox: scan: %w", err)
		}
		atts, err := parseAttachments(raw)
		if err != nil {
			// A row whose attachments will not decode still has its text, and
			// delivering the text beats stranding the row forever. Loud, not
			// fatal.
			slog.Warn("inbox: dropping undecodable attachments",
				"id", r.ID, "childId", r.ChildID, "error", err)
		}
		r.Attachments = atts
		r.Mode = inbox.ParseMode(mode)
		r.AcceptedAt = r.AcceptedAt.UTC()
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("inbox: iterate: %w", err)
	}
	return out, nil
}

func (s *Store) MarkSent(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx, markSentSQL, ids); err != nil {
		return fmt.Errorf("inbox: mark sent: %w", err)
	}
	return nil
}

func (s *Store) MarkConsumed(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx, markConsumedSQL, ids); err != nil {
		return fmt.Errorf("inbox: mark consumed: %w", err)
	}
	return nil
}

func (s *Store) ResetSent(ctx context.Context, childID string) (int, error) {
	if childID == "" {
		return 0, errors.New("inbox: ResetSent requires a child id")
	}
	tag, err := s.pool.Exec(ctx, resetSentSQL, childID)
	if err != nil {
		return 0, fmt.Errorf("inbox: reset sent: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func (s *Store) Drop(ctx context.Context, childID, reason string) (int, error) {
	if childID == "" {
		return 0, errors.New("inbox: Drop requires a child id")
	}
	tag, err := s.pool.Exec(ctx, dropSQL, childID, reason)
	if err != nil {
		return 0, fmt.Errorf("inbox: drop: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func (s *Store) Reject(ctx context.Context, ids []string, reason string) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, rejectSQL, ids, reason)
	if err != nil {
		return 0, fmt.Errorf("inbox: reject: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// ClosedWithUndelivered returns owned tombstones with remaining work. The
// caller must skip children still registered locally so normal close can
// announce closure first. DropClosed rechecks the durable predicates.
func (s *Store) ClosedWithUndelivered(ctx context.Context, daemonID string) ([]string, error) {
	rows, err := s.pool.Query(ctx, closedWithUndeliveredSQL, daemonID)
	if err != nil {
		return nil, fmt.Errorf("inbox: list closed queues: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("inbox: scan closed queue: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("inbox: list closed queues: %w", err)
	}
	return ids, nil
}

// DropClosed terminalizes only unlocked undelivered rows of a still-owned
// tombstone. A contended child or inbox row is retried on a later sweep.
func (s *Store) DropClosed(ctx context.Context, daemonID, childID, reason string) (int, error) {
	tag, err := s.pool.Exec(ctx, dropClosedSQL, daemonID, childID, reason)
	if err != nil {
		return 0, fmt.Errorf("inbox: drop closed queue: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func (s *Store) Sweep(ctx context.Context, before time.Time) (int, error) {
	tag, err := s.pool.Exec(ctx, sweepSQL, before)
	if err != nil {
		return 0, fmt.Errorf("inbox: sweep: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

var _ inbox.Store = (*Store)(nil)

// attachmentsJSON renders attachments for the JSONB column. No attachments is
// written as SQL NULL rather than "[]", so a row from before the column existed
// and a row with none are byte-identical on disk.
func attachmentsJSON(a []inbox.Attachment) any {
	if len(a) == 0 {
		return nil
	}
	b, err := json.Marshal(a)
	if err != nil {
		// Attachment is two plain fields; a marshal failure is not reachable
		// without a corrupted value, and losing the row is worse than losing
		// the attachment.
		slog.Warn("inbox: attachments not marshalable; storing none", "error", err)
		return nil
	}
	return b
}

// parseAttachments decodes the JSONB column. NULL and [] both mean none.
func parseAttachments(raw []byte) ([]inbox.Attachment, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var out []inbox.Attachment
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
