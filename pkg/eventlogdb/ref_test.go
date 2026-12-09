// SPDX-License-Identifier: Apache-2.0

package eventlogdb_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
)

func TestAppendRefRoundTrip(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	child := "c_" + ulid.Make().String()
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.event_log WHERE child_id = $1`, child)
		ck.NoError(err)
	})
	s := eventlogdb.New(pool)
	ref := eventlog.MessageRef{ConversationID: uuid.NewString(), NodeID: uuid.NewString()}
	ts := time.Unix(123, 987654321).UTC()
	first, err := s.Append(ctx, child, statusEvent(child, "idle"))
	ck.NoError(err)
	ck.Eq(int32(0), first)
	_, err = pool.Exec(ctx, `UPDATE conversations.event_log SET created_at = now() - interval '1h' WHERE child_id = $1`, child)
	ck.NoError(err)
	var floor time.Time
	ck.NoError(pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&floor))
	ord, err := s.AppendRef(ctx, child, "user_message", ts, ref)
	ck.NoError(err)
	ck.Eq(int32(1), ord)
	last, err := s.Append(ctx, child, statusEvent(child, "working"))
	ck.NoError(err)
	ck.Eq(int32(2), last)
	rows, err := s.Read(ctx, child, -1, 10)
	ck.NoError(err)
	ck.Len(rows, 3)
	ck.Nil(rows[0].Ref)
	ck.Nil(rows[2].Ref)
	ck.NotNil(rows[1].Ref)
	ck.True(rows[1].Payload == nil)
	ck.Eq(ref, *rows[1].Ref)
	ck.Eq(ts, rows[1].RefTimestamp)
	ck.True(!rows[1].CreatedAt.Before(floor), "the old message was appended after the replay floor")
	starts, err := s.ChildrenSince(ctx, floor)
	ck.NoError(err)
	start, ok := starts[child]
	ck.True(ok)
	ck.Eq(ord, start)
	ck.Eq("user_message", rows[1].Type)
}

func TestSweepUsesAppendTimeForOldMessageRef(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newRetentionFixture(t)
	ctx := t.Context()
	old := time.Unix(123, 987654321).UTC()
	id := f.seed("open", old, 1, -1, -1)
	ref := eventlog.MessageRef{ConversationID: uuid.NewString(), NodeID: uuid.NewString()}
	ord, err := f.log.AppendRef(ctx, id, "user_message", old, ref)
	ck.NoError(err)
	ck.Eq(int32(1), ord)
	// Give the log a newer head so the reference survives only if its
	// append time, not its old message timestamp, governs retention.
	last, err := f.log.Append(ctx, id, statusEvent(id, "idle"))
	ck.NoError(err)
	ck.Eq(int32(2), last)
	f.sweep(20)
	f.checkOrdinals(id, -1, 1, 2)
	rows, err := f.log.Read(ctx, id, 0, 1)
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Eq(ord, rows[0].Ordinal)
	ck.NotNil(rows[0].Ref)
	ck.Eq(ref, *rows[0].Ref)
	ck.Eq(old.Unix(), rows[0].RefTimestamp.Unix())
	ck.Eq(987654321, rows[0].RefTimestamp.Nanosecond())
}

func TestPayloadOrRefConstraint(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := testPool(t)
	child := "c_" + ulid.Make().String()
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.event_log WHERE child_id = $1`, child)
		ck.NoError(err)
	})
	q := `INSERT INTO conversations.event_log (child_id, ordinal, type, payload, ref_conversation_id, ref_node_id, ref_ts_seconds, ref_ts_nanos)
		VALUES ($1, 0, $2, $3::jsonb, $4::text::uuid, $5::text::uuid, $6, $7)`
	for _, tc := range []struct {
		typ                                     string
		payload, convID, nodeID, seconds, nanos any
	}{
		{"user_message", "{}", uuid.NewString(), uuid.NewString(), int64(0), int32(0)},
		{"user_message", nil, nil, nil, nil, nil},
		{"user_message", nil, uuid.NewString(), nil, int64(0), int32(0)},
		{"turn_end", nil, uuid.NewString(), uuid.NewString(), int64(0), int32(0)},
		{"user_message", nil, uuid.NewString(), uuid.NewString(), nil, int32(0)},
		{"user_message", nil, uuid.NewString(), uuid.NewString(), int64(0), nil},
		{"user_message", nil, uuid.NewString(), uuid.NewString(), int64(-62135596801), int32(0)},
		{"user_message", nil, uuid.NewString(), uuid.NewString(), int64(253402300800), int32(0)},
		{"user_message", nil, uuid.NewString(), uuid.NewString(), int64(0), int32(-1)},
		{"user_message", nil, uuid.NewString(), uuid.NewString(), int64(0), int32(1000000000)},
		{"user_message", "{}", nil, nil, int64(0), int32(0)},
	} {
		_, err := pool.Exec(t.Context(), q, child, tc.typ, tc.payload, tc.convID, tc.nodeID, tc.seconds, tc.nanos)
		var pgErr *pgconn.PgError
		ck.True(errors.As(err, &pgErr), "got %v", err)
		ck.Eq("23514", pgErr.Code)
		ck.Eq("event_log_payload_or_ref", pgErr.ConstraintName)
	}
}
