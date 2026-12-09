// SPDX-License-Identifier: Apache-2.0

package eventlogdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// The caller supplies candidate rows as eligible, with child_id, ordinal,
// type and tid. Compute each needed anchor once per child, not once per row.
// All probes and candidates share the delete statement's MVCC snapshot, so
// concurrent appends cannot make the statement delete an unseen head.
const retentionAnchorsSQL = `,
anchors AS MATERIALIZED (
 SELECT g.child_id,
        (SELECT ordinal FROM conversations.event_log WHERE child_id = g.child_id
           ORDER BY ordinal DESC LIMIT 1) AS head,
        CASE WHEN g.has_witness THEN (
           SELECT ordinal FROM conversations.event_log WHERE child_id = g.child_id
             AND type IN ('turn_end', 'compaction_boundary') ORDER BY ordinal DESC LIMIT 1) END AS witness,
        CASE WHEN g.has_close THEN (
           SELECT ordinal FROM conversations.event_log WHERE child_id = g.child_id
             AND type = 'child_closed' ORDER BY ordinal DESC LIMIT 1) END AS last_close
   FROM (SELECT child_id,
                bool_or(type IN ('turn_end', 'compaction_boundary')) AS has_witness,
                bool_or(type = 'child_closed') AS has_close
           FROM eligible WHERE NOT orphan GROUP BY child_id) g
)`

const deletableTIDsSQL = `
 SELECT e.tid FROM eligible e LEFT JOIN anchors a USING (child_id)
  WHERE e.orphan OR (e.ordinal < a.head AND e.ordinal IS DISTINCT FROM a.witness
                                        AND e.ordinal IS DISTINCT FROM a.last_close)`

// ClosePruneBatch is the maximum number of event rows sampled on close.
const ClosePruneBatch = 1000

// Keep the page-local anchors: a global anchor inside the page must also
// be a page anchor, and anything outside the page is untouched. This avoids
// scanning the rest of the child's log for sparse witnesses or close events.
// Use a TID scan for deletion, as the sweep does, to lock rows in the same order.
const pruneClosedChildSQL = `
WITH page AS MATERIALIZED (
 SELECT ordinal, type, ctid AS tid
   FROM conversations.event_log
  WHERE child_id = $1 AND EXISTS (
        SELECT 1 FROM conversations.child c
         WHERE c.child_id = $1 AND c.kind <> 'script' AND c.closed_at IS NOT NULL)
  ORDER BY ordinal LIMIT $2
), anchors AS (
 SELECT max(ordinal) AS head,
        max(ordinal) FILTER (WHERE type IN ('turn_end', 'compaction_boundary')) AS witness,
        max(ordinal) FILTER (WHERE type = 'child_closed') AS last_close
   FROM page
)
DELETE FROM conversations.event_log WHERE ctid = ANY (ARRAY (
 SELECT p.tid FROM page p CROSS JOIN anchors a
  WHERE p.ordinal < a.head AND p.ordinal IS DISTINCT FROM a.witness
                           AND p.ordinal IS DISTINCT FROM a.last_close))`

// PruneClosedChild trims one page of a non-script child's replay buffer in
// its tombstone transaction. The sweep handles the remainder and removes
// any page anchors that are no longer global anchors.
func PruneClosedChild(ctx context.Context, tx pgx.Tx, childID string) error {
	_, err := tx.Exec(ctx, pruneClosedChildSQL, childID, ClosePruneBatch)
	return err
}

// Advance by the last EXAMINED key even when no row was deleted. All batches
// seek into the primary key, so survivors and dead tuples from earlier pages
// cannot force repeated scans of the same prefix. TIDs select delete targets
// directly rather than letting a semi-join rescan the table for every batch.
// One child per page. The ordinal ceiling is frozen at entry to the child,
// so inserts at its tail cannot keep the scan from reaching the next child.
// The time fence is delete eligibility only: later rows inside the cap still
// advance the cursor, a bounded raw page at a time.
const sweepSQL = `
WITH page AS MATERIALIZED (
 SELECT child_id, ordinal, type, created_at, ctid AS tid
   FROM conversations.event_log
  WHERE child_id = $1 AND ordinal > $2 AND ordinal <= $7
  ORDER BY ordinal LIMIT $4
), children AS MATERIALIZED (
 SELECT keys.child_id, found.kind, found.closed_at
   FROM (SELECT DISTINCT child_id FROM page) keys
   LEFT JOIN LATERAL (
       SELECT kind, closed_at FROM conversations.child WHERE child_id = keys.child_id LIMIT 1
   ) found ON true
), eligible AS MATERIALIZED (
 SELECT p.child_id, p.ordinal, p.type, p.tid, c.kind IS NULL AS orphan
   FROM page p JOIN children c USING (child_id)
  WHERE p.created_at <= $3 AND c.kind IS DISTINCT FROM 'script'
    AND (c.closed_at IS NOT NULL OR (p.created_at < $5 AND (c.kind IS NULL OR $6)))
)` + retentionAnchorsSQL + `,
deleted AS (
 DELETE FROM conversations.event_log WHERE ctid = ANY (ARRAY (` + deletableTIDsSQL + `)) RETURNING 1
)
SELECT COALESCE((SELECT max(ordinal) FROM page), -1), (SELECT count(*) FROM deleted)`

const lockCursorSQL = `
SELECT generation, started_at, last_child_id, last_ordinal, end_child_id, end_ordinal, child_ceiling
  FROM conversations.event_retention_cursor WHERE singleton FOR UPDATE`

const startPassSQL = `
UPDATE conversations.event_retention_cursor
   SET generation = generation + 1, started_at = statement_timestamp(),
       last_child_id = '', last_ordinal = -1, child_ceiling = NULL,
       (end_child_id, end_ordinal) = (
         SELECT COALESCE(head.child_id, ''), COALESCE(head.ordinal, -1)
           FROM (SELECT 1) seed LEFT JOIN LATERAL (
             SELECT child_id, ordinal FROM conversations.event_log
              ORDER BY child_id DESC, ordinal DESC LIMIT 1) head ON true)
 WHERE singleton
 RETURNING generation, started_at, last_child_id, last_ordinal, end_child_id, end_ordinal, child_ceiling`

// A leading-key seek skips the whole previous child's suffix without reading
// it. At the first step the empty ID is a sentinel; include it on that step
// so even a legacy empty key would be examined.
const nextChildSQL = `SELECT child_id FROM conversations.event_log
 WHERE child_id > $1 AND child_id <= $2 ORDER BY child_id LIMIT 1`
const firstChildSQL = `SELECT child_id FROM conversations.event_log
 WHERE child_id <= $1 ORDER BY child_id, ordinal LIMIT 1`
const childCeilingSQL = `SELECT ordinal FROM conversations.event_log
 WHERE child_id = $1 AND ordinal <= $2 ORDER BY ordinal DESC LIMIT 1`

// Sweep prunes closed non-script children, expires old orphans and, unless
// cutoff is zero, expires old events for unclosed non-script children. It
// preserves known scripts' complete history and other known children's head,
// latest fork-fit witness and latest close. With a zero cutoff orphan expiry
// uses DefaultRetention. Each page commits its deletions and checkpoint
// together. A new invocation resumes an interrupted pass; reaching EOF
// makes the following invocation wrap to the beginning.
func (s *Store) Sweep(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 {
		return 0, errors.New("eventlog: sweep batch must be positive")
	}
	var generation, deleted int64
	for {
		n, done, err := s.sweepPage(ctx, cutoff, batch, &generation)
		if err != nil {
			return deleted, fmt.Errorf("eventlog: sweep page: %w", err)
		}
		deleted += n
		if done {
			return deleted, nil
		}
	}
}

func (s *Store) sweepPage(ctx context.Context, cutoff time.Time, batch int, pass *int64) (int64, bool, error) {
	var deleted int64
	var done bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var generation int64
		var started pgtype.Timestamptz
		var childID, endChildID string
		var ordinal, endOrdinal int32
		var ceiling pgtype.Int4
		dest := []any{&generation, &started, &childID, &ordinal, &endChildID, &endOrdinal, &ceiling}
		if err := tx.QueryRow(ctx, lockCursorSQL).Scan(dest...); err != nil {
			return err
		}
		// Another sweeper can finish this pass between our pages. Do not start or
		// join the next pass in the same invocation.
		if *pass != 0 && (*pass != generation || !started.Valid) {
			done = true
			return nil
		}
		if !started.Valid {
			if err := tx.QueryRow(ctx, startPassSQL).Scan(dest...); err != nil {
				return err
			}
		}
		*pass = generation
		// Default orphan expiry uses the database clock at the pass start.
		sweepLive := !cutoff.IsZero()
		if !sweepLive {
			cutoff = started.Time.Add(-DefaultRetention)
		}
		// A 0090 checkpoint has no child ceiling. Freeze its remaining slice
		// without rewinding progress or changing its original time fence.
		if !ceiling.Valid && ordinal >= 0 {
			var err error
			ceiling, err = retentionChildCeiling(ctx, tx, childID, endChildID, endOrdinal)
			if err != nil {
				return err
			}
		}
		page := func() (int32, error) {
			var tail int32
			err := tx.QueryRow(ctx, sweepSQL, childID, ordinal, started.Time, batch, cutoff, sweepLive,
				ceiling.Int32).Scan(&tail, &deleted)
			return tail, err
		}
		checkpoint := func(tail int32) error {
			_, err := tx.Exec(ctx, `UPDATE conversations.event_retention_cursor
     SET last_child_id = $1, last_ordinal = $2, child_ceiling = $3 WHERE singleton`, childID, tail, ceiling.Int32)
			return err
		}
		if ceiling.Valid && ordinal < ceiling.Int32 {
			tail, err := page()
			if err != nil {
				return err
			}
			if tail >= 0 {
				return checkpoint(tail)
			}
		}
		var err error
		if ordinal < 0 {
			err = tx.QueryRow(ctx, firstChildSQL, endChildID).Scan(&childID)
		} else {
			err = tx.QueryRow(ctx, nextChildSQL, childID, endChildID).Scan(&childID)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			done = true
			_, err = tx.Exec(ctx, `UPDATE conversations.event_retention_cursor
     SET started_at = NULL, child_ceiling = NULL WHERE singleton`)
			return err
		}
		if err != nil {
			return err
		}
		ceiling, err = retentionChildCeiling(ctx, tx, childID, endChildID, endOrdinal)
		if err != nil {
			return err
		}
		// If the discovered child disappeared between statements, persist a
		// seek past it anyway. No rows were examined or deleted for it.
		if !ceiling.Valid {
			_, err = tx.Exec(ctx, `UPDATE conversations.event_retention_cursor
     SET last_child_id = $1, last_ordinal = 0, child_ceiling = NULL WHERE singleton`, childID)
			return err
		}
		ordinal = -1
		tail, err := page()
		if err != nil {
			return err
		}
		if tail < 0 {
			tail = ceiling.Int32
		}
		return checkpoint(tail)
	})
	return deleted, done, err
}

func retentionChildCeiling(ctx context.Context, tx pgx.Tx, childID, endChildID string, endOrdinal int32) (pgtype.Int4, error) {
	limit := int32(math.MaxInt32)
	if childID == endChildID {
		limit = endOrdinal
	}
	var ceiling pgtype.Int4
	err := tx.QueryRow(ctx, childCeilingSQL, childID, limit).Scan(&ceiling)
	if errors.Is(err, pgx.ErrNoRows) {
		return ceiling, nil
	}
	return ceiling, err
}
