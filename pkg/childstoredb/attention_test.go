// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// attentionRec builds a minimal live record for a per-run-unique child id. The
// caller registers the t.Cleanup that tombstones it; the shared pg-test
// database is not reset between runs, so ids must be unique per run.
func attentionRec(id string) childstore.ChildRecord {
	return childstore.ChildRecord{
		ChildID:   id,
		Kind:      protocol.KindFundi,
		Status:    string(protocol.StatusIdle),
		SpawnedAt: time.Now(),
	}
}

func attentionID(prefix string) string {
	return prefix + "_" + time.Now().Format("150405.000000000")
}

// TestLastTurnErrorRoundTrips writes the operator-attention column that is
// still stored and reads it back through Upsert + List; the SELECT list and the
// scan are in the statement if this passes.
//
// pending_question is GONE (migration 0095): a question is a record in
// conversations.question, so this file round-trips the one column that remains
// on the child row and nothing else.
func TestLastTurnErrorRoundTrips(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := attentionID("c_attention_rt")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	const want = "context deadline exceeded"
	rec := attentionRec(id)
	rec.LastTurnError = want

	c.Require().NoError(s.Upsert(ctx, rec), "Upsert")
	c.Eq(want, findRecord(t, s, id).LastTurnError, "round trip")
}

// TestLastTurnErrorEmptyStoresNull writes the empty string and asserts the
// column is SQL NULL (not ""), and that it reads back as the empty string: the
// NULL <-> "" contract shared with result.
func TestLastTurnErrorEmptyStoresNull(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := attentionID("c_attention_null")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	rec := attentionRec(id)
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert empty")

	var lteNull bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT last_turn_error IS NULL FROM conversations.child WHERE child_id = $1`, id).Scan(&lteNull),
		"read NULLness")
	c.True(lteNull, "last_turn_error is not SQL NULL for an empty value")

	c.Eq("", findRecord(t, s, id).LastTurnError, "empty reads back as empty")
}

// TestLastTurnErrorClearedByUpsert writes a set value, then writes empty, and
// asserts the column is cleared. This is the write side of "cleared when the
// next turn starts": a plain assignment, no COALESCE.
func TestLastTurnErrorClearedByUpsert(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := attentionID("c_attention_clear")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	rec := attentionRec(id)
	rec.LastTurnError = "boom"
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert set")
	c.Eq("boom", findRecord(t, s, id).LastTurnError, "after set")

	// Same record, cleared. An unrelated field also changes, so this is an
	// ordinary later write rather than a targeted clear.
	rec.LastTurnError = ""
	rec.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert cleared")
	c.Eq("", findRecord(t, s, id).LastTurnError, "after clear")

	var lteNull bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT last_turn_error IS NULL FROM conversations.child WHERE child_id = $1`, id).Scan(&lteNull),
		"read NULLness after clear")
	c.True(lteNull, "last_turn_error not NULL after clear")
}
