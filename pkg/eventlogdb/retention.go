// SPDX-License-Identifier: Apache-2.0

package eventlogdb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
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
// The page fence excludes appends that start after the sweep begins.
const sweepSQL = `
WITH page AS MATERIALIZED (
 SELECT child_id, ordinal, type, created_at, ctid AS tid
   FROM conversations.event_log
  WHERE (child_id, ordinal) > ($1, $2) AND created_at <= $3
  ORDER BY child_id, ordinal LIMIT $4
), children AS MATERIALIZED (
 SELECT keys.child_id, found.kind, found.closed_at
   FROM (SELECT DISTINCT child_id FROM page) keys
   LEFT JOIN LATERAL (
       SELECT kind, closed_at FROM conversations.child WHERE child_id = keys.child_id LIMIT 1
   ) found ON true
), eligible AS MATERIALIZED (
 SELECT p.child_id, p.ordinal, p.type, p.tid, c.kind IS NULL AS orphan
   FROM page p JOIN children c USING (child_id)
  WHERE c.kind IS DISTINCT FROM 'script'
    AND (c.closed_at IS NOT NULL OR (p.created_at < $5 AND (c.kind IS NULL OR $6)))
)` + retentionAnchorsSQL + `,
deleted AS (
 DELETE FROM conversations.event_log WHERE ctid = ANY (ARRAY (` + deletableTIDsSQL + `)) RETURNING 1
)
SELECT COALESCE(tail.child_id, ''), COALESCE(tail.ordinal, -1), (SELECT count(*) FROM deleted)
  FROM (SELECT 1) seed LEFT JOIN LATERAL (
        SELECT child_id, ordinal FROM page ORDER BY child_id DESC, ordinal DESC LIMIT 1) tail ON true`

// Sweep prunes closed non-script children, expires old orphans and, unless
// cutoff is zero, expires old events for unclosed non-script children. It
// preserves known scripts' complete history and other known children's head,
// latest fork-fit witness and latest close. With a zero cutoff orphan expiry
// uses DefaultRetention. Each page commits separately, and a failure returns
// the count from successful pages.
func (s *Store) Sweep(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 {
		return 0, errors.New("eventlog: sweep batch must be positive")
	}
	var started time.Time
	if err := s.pool.QueryRow(ctx, `SELECT statement_timestamp()`).Scan(&started); err != nil {
		return 0, fmt.Errorf("eventlog: start sweep: %w", err)
	}
	sweepLive := !cutoff.IsZero()
	if !sweepLive {
		cutoff = started.Add(-DefaultRetention)
	}
	var deleted int64
	childID, ordinal := "", int32(-1)
	for {
		var n int64
		err := s.pool.QueryRow(ctx, sweepSQL, childID, ordinal, started, batch, cutoff, sweepLive).Scan(&childID, &ordinal, &n)
		if err != nil {
			return deleted, fmt.Errorf("eventlog: sweep page: %w", err)
		}
		deleted += n
		if ordinal == -1 {
			return deleted, nil
		}
	}
}
