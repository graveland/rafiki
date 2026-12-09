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
INSERT INTO conversations.event_log (child_id, ordinal, type, payload, ref_conversation_id, ref_node_id, ref_ts_seconds, ref_ts_nanos)
SELECT $1, COALESCE(MAX(ordinal) + 1, 0), $2, $3, $4::uuid, $5::uuid, $6, $7
  FROM conversations.event_log WHERE child_id = $1
RETURNING ordinal`

const readSQL = `
SELECT child_id, ordinal, type, payload, created_at, ref_conversation_id::text, ref_node_id::text, ref_ts_seconds, ref_ts_nanos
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
	return s.append(ctx, childID, eventlog.TypeName(ev), payload, nil, time.Time{})
}

// AppendRef uses the same allocation and retry as an inline append.
func (s *Store) AppendRef(ctx context.Context, childID, typ string, ts time.Time, ref eventlog.MessageRef) (int32, error) {
	if childID == "" {
		return 0, errors.New("eventlog: empty child id")
	}
	if err := ref.Validate(typ, ts); err != nil {
		return 0, err
	}
	return s.append(ctx, childID, typ, nil, &ref, ts)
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

func (s *Store) append(ctx context.Context, childID, typeName string, payload []byte, ref *eventlog.MessageRef, ts time.Time) (int32, error) {
	var convID, nodeID, seconds, nanos any
	if ref != nil {
		convID, nodeID = ref.ConversationID, ref.NodeID
		seconds, nanos = ts.Unix(), int32(ts.Nanosecond())
	}
	return appendWithRetry(ctx, func() (int32, error) {
		var ord int32
		err := s.pool.QueryRow(ctx, appendSQL, childID, typeName, payload, convID, nodeID, seconds, nanos).Scan(&ord)
		return ord, err
	})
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
		var convID, nodeID *string
		var seconds *int64
		var nanos *int32
		if err := rows.Scan(&r.ChildID, &r.Ordinal, &r.Type, &r.Payload, &r.CreatedAt, &convID, &nodeID, &seconds, &nanos); err != nil {
			return nil, fmt.Errorf("eventlog: scan: %w", err)
		}
		if convID != nil {
			if nodeID == nil || seconds == nil || nanos == nil {
				return nil, fmt.Errorf("eventlog: incomplete reference for %s:%d", r.ChildID, r.Ordinal)
			}
			r.RefTimestamp = time.Unix(*seconds, int64(*nanos)).UTC()
			r.Ref = &eventlog.MessageRef{ConversationID: *convID, NodeID: *nodeID}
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
