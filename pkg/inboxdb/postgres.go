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

// acceptPeerSQL inserts only while the target row is live and owned by this
// daemon, checked and locked in the same statement: a check after the insert
// could not unaccept a committed row. The accepted_at floor keeps a target's
// peer rows in acceptance order even when the clock steps back.
const acceptPeerSQL = `
INSERT INTO conversations.agent_inbox (id, child_id, mode, source, coalesce_key, body, attachments, accepted_at)
SELECT $1, c.child_id, $3, $4, $5, $6, $7,
       GREATEST(clock_timestamp(), (
         SELECT i.accepted_at + interval '1 microsecond' FROM conversations.agent_inbox i
          WHERE i.child_id = c.child_id AND i.state = 'pending'
          ORDER BY i.accepted_at DESC, i.id DESC LIMIT 1
       ))
  FROM conversations.child c
 WHERE c.child_id = $2 AND c.closed_at IS NULL
   AND COALESCE(NULLIF(c.labels->>'rafiki/daemon', ''), $8) = $8
   AND COALESCE(NULLIF(c.daemon_id, ''), $8) = $8
   FOR SHARE OF c
RETURNING accepted_at`

// ErrPeerTargetChanged means the target was closed, or owned by another
// daemon, when the peer row was to be inserted; nothing was accepted.
var ErrPeerTargetChanged = errors.New("inbox: peer target no longer belongs to this daemon")

// pendingSQL leaves peer rows out: their bodies are read only through the
// bounded peer reads below.
const pendingSQL = `
SELECT id, child_id, mode, source, coalesce_key, body, attachments, accepted_at
  FROM conversations.agent_inbox
 WHERE child_id = $1 AND state = 'pending' AND source <> '` + inbox.PeerSource + `'
 ORDER BY accepted_at ASC, id ASC`

const pendingPeerMetaSQL = `
SELECT id, coalesce_key,
       octet_length(body) + COALESCE(octet_length(attachments::text), 0), accepted_at
  FROM conversations.agent_inbox
 WHERE child_id = $1 AND state = 'pending' AND source = '` + inbox.PeerSource + `'
   AND ($2::timestamptz IS NULL OR (accepted_at, id) > ($2::timestamptz, $3::text))
 ORDER BY accepted_at ASC, id ASC
 LIMIT $4`

const peerRowsSQL = `
SELECT id, child_id, mode, source, coalesce_key, body, attachments, accepted_at
  FROM conversations.agent_inbox
 WHERE child_id = $1 AND id = ANY($2) AND state = 'pending' AND source = '` + inbox.PeerSource + `'
 ORDER BY accepted_at ASC, id ASC`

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

// A live Claude cut still owns its reserved row even if an older delivery
// path dropped it. Keep it until reconciliation clears the association (or
// the child closes); recovery must settle that same row, not mint another.
const sweepSQL = `
DELETE FROM conversations.agent_inbox i
 WHERE state IN ('consumed', 'dropped') AND accepted_at < $1
 AND (i.source IS DISTINCT FROM 'handover' OR NOT EXISTS (
  SELECT 1 FROM conversations.child c WHERE c.child_id=i.child_id AND c.closed_at IS NULL
  AND c.labels->>'rafiki/compaction-op'=i.id))`

// Store is a PostgreSQL-backed inbox.Store.
type Store struct {
	pool *pgxpool.Pool
}

// New returns an inbox.Store backed by pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) Accept(ctx context.Context, in inbox.Inbound) (inbox.Inbound, error) {
	return s.accept(ctx, in, acceptSQL)
}

// AcceptPeer persists a peer row for a target this daemon owns and that is not
// closed, atomically with that check. It returns ErrPeerTargetChanged when the
// check fails.
func (s *Store) AcceptPeer(ctx context.Context, in inbox.Inbound, daemonID string) (inbox.Inbound, error) {
	return s.accept(ctx, in, acceptPeerSQL, daemonID)
}

// AcceptQuestionTx inserts a question's notification row on the caller's
// transaction, under the same predicate as AcceptPeer: the target child is not
// closed and belongs to this daemon, checked and locked in the insert itself.
//
// It returns ok=false with no error when the predicate excludes the child,
// which is not a failure: a question written for a closed asker, or one owned
// by another daemon, commits its record alone. Because the row and the record
// share the caller's transaction, everything commits or nothing does.
func (s *Store) AcceptQuestionTx(ctx context.Context, tx pgx.Tx, in inbox.Inbound, daemonID string) (inbox.Inbound, bool, error) {
	if in.ChildID == "" {
		return inbox.Inbound{}, false, errors.New("inbox: ChildID is required")
	}
	id, err := inbox.NewID()
	if err != nil {
		return inbox.Inbound{}, false, err
	}
	in.ID = id
	var acceptedAt time.Time
	err = tx.QueryRow(ctx, acceptPeerSQL, in.ID, in.ChildID, in.Mode.String(), in.Source, in.Key,
		in.Text, attachmentsJSON(in.Attachments), daemonID).Scan(&acceptedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return inbox.Inbound{}, false, nil
	}
	if err != nil {
		// The insert may have succeeded with only its reply lost; the caller
		// must roll back either way, so the offered id is all it needs.
		return inbox.Inbound{ID: in.ID}, false, fmt.Errorf("inbox: accept question: %w", err)
	}
	in.AcceptedAt = acceptedAt.UTC()
	return in, true, nil
}

func (s *Store) accept(ctx context.Context, in inbox.Inbound, sql string, extra ...any) (inbox.Inbound, error) {
	if in.ChildID == "" {
		return inbox.Inbound{}, errors.New("inbox: ChildID is required")
	}
	id, err := inbox.NewID()
	if err != nil {
		return inbox.Inbound{}, err
	}
	in.ID = id
	var acceptedAt time.Time
	args := append([]any{in.ID, in.ChildID, in.Mode.String(), in.Source, in.Key, in.Text,
		attachmentsJSON(in.Attachments)}, extra...)
	if err := s.pool.QueryRow(ctx, sql, args...).Scan(&acceptedAt); err != nil {
		if sql == acceptPeerSQL && errors.Is(err, pgx.ErrNoRows) {
			return inbox.Inbound{}, ErrPeerTargetChanged
		}
		// The insert may have committed with only its reply lost, so the
		// caller is told which row it would be.
		return inbox.Inbound{ID: in.ID}, fmt.Errorf("inbox: accept: %w", err)
	}
	in.AcceptedAt = acceptedAt.UTC()
	return in, nil
}

func (s *Store) Pending(ctx context.Context, childID string) ([]inbox.Inbound, error) {
	rows, err := s.pool.Query(ctx, pendingSQL, childID)
	if err != nil {
		return nil, fmt.Errorf("inbox: pending: %w", err)
	}
	return scanRows(rows)
}

func (s *Store) PendingPeerMeta(ctx context.Context, childID string, afterAt time.Time, afterID string, limit int) ([]inbox.PeerMeta, error) {
	var after any
	if !afterAt.IsZero() {
		after = afterAt
	}
	rows, err := s.pool.Query(ctx, pendingPeerMetaSQL, childID, after, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("inbox: pending peer rows: %w", err)
	}
	defer rows.Close()
	var out []inbox.PeerMeta
	for rows.Next() {
		var m inbox.PeerMeta
		if err := rows.Scan(&m.ID, &m.Key, &m.Size, &m.AcceptedAt); err != nil {
			return nil, fmt.Errorf("inbox: scan peer row: %w", err)
		}
		m.AcceptedAt = m.AcceptedAt.UTC()
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("inbox: pending peer rows: %w", err)
	}
	return out, nil
}

func (s *Store) PeerRows(ctx context.Context, childID string, ids []string) ([]inbox.Inbound, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, peerRowsSQL, childID, ids)
	if err != nil {
		return nil, fmt.Errorf("inbox: peer rows: %w", err)
	}
	return scanRows(rows)
}

func scanRows(rows pgx.Rows) ([]inbox.Inbound, error) {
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

var (
	_ inbox.Store     = (*Store)(nil)
	_ inbox.PeerStore = (*Store)(nil)
)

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
