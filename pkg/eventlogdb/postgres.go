// SPDX-License-Identifier: Apache-2.0

package eventlogdb

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"

	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

const defaultReadLimit = 1000

const appendSQL = `
INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
SELECT $1, COALESCE(MAX(ordinal) + 1, 0), $2, $3
  FROM conversations.event_log WHERE child_id = $1
RETURNING ordinal`

const readSQL = `
SELECT child_id, ordinal, type, payload, created_at
  FROM conversations.event_log
 WHERE child_id = $1 AND ordinal > $2
 ORDER BY ordinal ASC
 LIMIT $3`

// childrenSinceSQL rides the event_log_created_at index: the range is the
// records since the bound, not the whole log.
const childrenSinceSQL = `
SELECT child_id, MIN(ordinal)
  FROM conversations.event_log
 WHERE created_at >= $1
 GROUP BY child_id`

const latestSQL = `
SELECT MAX(ordinal)
  FROM conversations.event_log
 WHERE child_id = $1`

// Store is a PostgreSQL-backed eventlog.Store.
type Store struct {
	pool *pgxpool.Pool
}

// New returns an eventlog.Store backed by pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

const (
	maxAppendAttempts = 64
	maxAppendBackoff  = 64 * time.Millisecond
)

// Append assigns the next per-child ordinal to ev and returns it.
//
// The ordinal is computed inside the INSERT (MAX + 1) and the append is that
// single statement: one round trip and one commit, with no explicit
// transaction. Two concurrent appends for one child can both compute the same
// MAX+1; (child_id, ordinal) is unique, so the loser gets a 23505 and retries.
//
// Retry only a confirmed ordinal collision, which aborted the INSERT. Never
// replay a transport failure: the server may already have committed the row.
// Jitter spreads competing writers over fresh snapshots without changing the
// uncontended path. The budget mitigates contention, not arbitrary starvation.
func (s *Store) Append(ctx context.Context, childID string, ev *rafikiv1.Event) (int32, error) {
	if eventlog.TierOf(ev) != eventlog.TierDurable {
		return 0, fmt.Errorf("eventlog: refusing to append ephemeral event %q", eventlog.TypeName(ev))
	}
	if childID == "" {
		return 0, errors.New("eventlog: empty child id")
	}
	payload, err := protojson.Marshal(ev)
	if err != nil {
		return 0, fmt.Errorf("eventlog: marshal: %w", err)
	}
	typeName := eventlog.TypeName(ev)
	return appendWithRetry(ctx, func() (int32, error) {
		return s.appendOnce(ctx, childID, typeName, payload)
	})
}

func appendWithRetry(ctx context.Context, attempt func() (int32, error)) (int32, error) {
	backoff := time.Millisecond
	for n := 1; ; n++ {
		if err := ctx.Err(); err != nil {
			return 0, fmt.Errorf("eventlog: append: %w", err)
		}
		ord, err := attempt()
		if err == nil {
			return ord, nil
		}
		if !isOrdinalCollision(err) {
			return 0, fmt.Errorf("eventlog: append: %w", err)
		}
		if n == maxAppendAttempts {
			return 0, fmt.Errorf("eventlog: append: contention after %d attempts: %w", n, err)
		}
		// Independent jitter in [backoff/2, backoff) avoids lockstep retries.
		timer := time.NewTimer(backoff/2 + rand.N(backoff/2))
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, fmt.Errorf("eventlog: append: %w", ctx.Err())
		case <-timer.C:
		}
		backoff = min(2*backoff, maxAppendBackoff)
	}
}

func isOrdinalCollision(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" &&
		pgErr.SchemaName == "conversations" && pgErr.TableName == "event_log" &&
		pgErr.ConstraintName == "event_log_pkey"
}

// appendOnce performs one insert attempt: a single statement, atomic on its own.
func (s *Store) appendOnce(ctx context.Context, childID, typeName string, payload []byte) (int32, error) {
	var ord int32
	if err := s.pool.QueryRow(ctx, appendSQL, childID, typeName, payload).Scan(&ord); err != nil {
		return 0, err
	}
	return ord, nil
}

// Read returns records for childID with Ordinal > afterOrdinal in ascending order.
func (s *Store) Read(ctx context.Context, childID string, afterOrdinal int32, limit int) ([]eventlog.Record, error) {
	if limit <= 0 {
		limit = defaultReadLimit
	}
	rows, err := s.pool.Query(ctx, readSQL, childID, afterOrdinal, limit)
	if err != nil {
		return nil, fmt.Errorf("eventlog: read: %w", err)
	}
	defer rows.Close()

	var out []eventlog.Record
	for rows.Next() {
		var r eventlog.Record
		if err := rows.Scan(&r.ChildID, &r.Ordinal, &r.Type, &r.Payload, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("eventlog: scan: %w", err)
		}
		r.CreatedAt = r.CreatedAt.UTC()
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("eventlog: iterate: %w", err)
	}
	return out, nil
}

// Latest returns the highest ordinal for childID, or ErrNotFound if no events exist.
func (s *Store) Latest(ctx context.Context, childID string) (int32, error) {
	var maxOrd *int32
	err := s.pool.QueryRow(ctx, latestSQL, childID).Scan(&maxOrd)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, eventlog.ErrNotFound
		}
		return 0, fmt.Errorf("eventlog: latest: %w", err)
	}
	if maxOrd == nil {
		return 0, eventlog.ErrNotFound
	}
	return *maxOrd, nil
}

// ChildrenSince maps each child with a record created at or after since to the
// lowest such ordinal.
func (s *Store) ChildrenSince(ctx context.Context, since time.Time) (map[string]int32, error) {
	rows, err := s.pool.Query(ctx, childrenSinceSQL, since)
	if err != nil {
		return nil, fmt.Errorf("eventlog: children since: %w", err)
	}
	defer rows.Close()

	out := make(map[string]int32)
	for rows.Next() {
		var (
			childID string
			first   int32
		)
		if err := rows.Scan(&childID, &first); err != nil {
			return nil, fmt.Errorf("eventlog: children since: scan: %w", err)
		}
		out[childID] = first
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("eventlog: children since: %w", err)
	}
	return out, nil
}

// DefaultRetention is the default age for sweeping child event rows and the
// orphan age when retention for live children is disabled.
const DefaultRetention = 24 * time.Hour

// Only a witness row can equal the latest witness ordinal. The type guard
// avoids the witness index scan for other candidate rows.
const sweepSQL = `
DELETE FROM conversations.event_log
 WHERE (child_id, ordinal) IN (
       SELECT e.child_id, e.ordinal FROM conversations.event_log e
        WHERE EXISTS (SELECT 1 FROM conversations.child c WHERE c.child_id = e.child_id AND c.closed_at IS NOT NULL)
           OR (e.created_at < $1 AND (
               NOT EXISTS (SELECT 1 FROM conversations.child c WHERE c.child_id = e.child_id)
               OR ($2 AND e.ordinal < (SELECT max(m.ordinal) FROM conversations.event_log m WHERE m.child_id = e.child_id)
                   AND (e.type NOT IN ('turn_end', 'compaction_boundary') OR e.ordinal IS DISTINCT FROM (
                       SELECT max(k.ordinal) FROM conversations.event_log k WHERE k.child_id = e.child_id
                        AND k.type IN ('turn_end', 'compaction_boundary'))))))
        LIMIT $3)`

// Sweep deletes closed-child rows and expired orphan rows. For live children
// it deletes expired rows except the ordinal head and the latest fork-fit
// witness (turn_end or compaction_boundary). A zero cutoff disables live
// retention and uses DefaultRetention for orphans. Each batch commits on
// its own; deleted counts successful batches even if a subsequent one fails.
func (s *Store) Sweep(ctx context.Context, cutoff time.Time, batch int) (deleted int64, err error) {
	if batch <= 0 {
		return 0, errors.New("eventlog: sweep batch must be positive")
	}
	sweepLive := !cutoff.IsZero()
	if !sweepLive {
		cutoff = time.Now().Add(-DefaultRetention)
	}
	for {
		tag, err := s.pool.Exec(ctx, sweepSQL, cutoff, sweepLive, batch)
		if err != nil {
			return deleted, fmt.Errorf("eventlog: sweep: %w", err)
		}
		n := tag.RowsAffected()
		deleted += n
		if n < int64(batch) {
			return deleted, nil
		}
	}
}
