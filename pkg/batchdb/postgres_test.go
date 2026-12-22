// SPDX-License-Identifier: Apache-2.0

package batchdb_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/batch/batchtest"
	"go.graveland.dev/rafiki/pkg/batchdb"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	c.NoError(err, "connect")
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(context.Background(), pool), "migrate")
	return pool
}

// freshStore wipes conversations.batch_call before and after the subtest: the
// conformance suite starts every subtest from a fresh store, and subtests run
// sequentially, so a truncate around each is the per-subtest reset.
func freshStore(t *testing.T, pool *pgxpool.Pool) batch.Store {
	t.Helper()
	ctx := context.Background()
	clear := func() { _, _ = pool.Exec(ctx, `DELETE FROM conversations.batch_call`) }
	clear()
	t.Cleanup(clear)
	return batchdb.New(pool)
}

func TestPostgresConformance(t *testing.T) {
	pool := testPool(t)
	batchtest.Run(t, func(t *testing.T) batch.Store {
		return freshStore(t, pool)
	})
}

// TestStaleClobberNoOps pins the adopt-boundary no-op contract from task 1.3
// review minor 4: every transition is conditional on the row being live in its
// source state, so a stale sweep writing after an outcome landed (or a Fail
// after a Complete) must not clobber it. MemStore already behaves this way;
// these pin the same semantics on the Postgres store.
func TestStaleClobberNoOps(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := context.Background()
	s := freshStore(t, pool)

	row, err := s.Insert(ctx, batch.Row{CustomID: "conv-1", Model: "vendor/m:batch", Key: batch.CentralKey, State: batch.StateQueued})
	c.NoError(err, "Insert")
	c.NoError(s.MarkSubmitting(ctx, []int64{row.ID}), "MarkSubmitting")
	c.NoError(s.MarkSubmitted(ctx, []int64{row.ID}, "batch-9"), "MarkSubmitted")
	c.NoError(s.Complete(ctx, row.ID, json.RawMessage(`{"id":"msg_1"}`)), "Complete")
	got, ok, err := s.Live(ctx, "conv-1")
	c.False(err != nil || !ok, "Live: %v %v", got, err)

	// Every late write from the stale paths is a silent no-op.
	c.NoError(s.Fail(ctx, row.ID, "late failure"), "Fail after Complete")
	c.NoError(s.Requeue(ctx, []int64{row.ID}), "Requeue after Complete")
	c.NoError(s.MarkSubmitting(ctx, []int64{row.ID}), "MarkSubmitting after Complete")
	c.NoError(s.MarkSubmitted(ctx, []int64{row.ID}, "batch-late"), "MarkSubmitted after Complete")
	c.NoError(s.Complete(ctx, row.ID, json.RawMessage(`{"id":"late"}`)), "Complete again")

	got, ok, err = s.Live(ctx, "conv-1")
	c.False(err != nil || !ok, "Live after stale writes: %v %v", got, err)
	c.False(got.State != batch.StateCompleted || got.ProviderBatchID != "batch-9" ||
		string(got.Response) != `{"id":"msg_1"}` || got.Error != "", "stale writes clobbered the completed row: %+v", got)

	// Tombstone is idempotent: the second one is also a no-op.
	c.NoError(s.Tombstone(ctx, row.ID), "Tombstone")
	c.NoError(s.Tombstone(ctx, row.ID), "second Tombstone")
	c.NoError(s.Fail(ctx, row.ID, "after tombstone"), "Fail after Tombstone")
	if _, ok, _ := s.Live(ctx, "conv-1"); ok {
		t.Fatal("Live after Tombstone: row visible")
	}
	var n int
	c.NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.batch_call WHERE custom_id = 'conv-1'`).Scan(&n), "count")
	c.Eq(1, n, "expected exactly one tombstoned row, found")
}

// TestProviderRoundTrip pins the parked call's only-list persistence: the
// production store is this one, and a provider dropped on the first
// round-trip silently submitted every batch unrouted. An insert with a
// provider keeps it (through Live, InState and after the transitions the
// submitter makes); an insert without one reads back nil.
func TestProviderRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := context.Background()
	s := freshStore(t, pool)

	pinned, err := s.Insert(ctx, batch.Row{
		CustomID: "conv-pin", Model: "vendor/m:batch", Key: batch.CentralKey, State: batch.StateQueued,
		Request:  json.RawMessage(`{"max_tokens":16}`),
		Provider: json.RawMessage(`{"only": ["gmicloud"]}`),
	})
	c.NoError(err, "Insert with provider")
	c.Eq(`{"only": ["gmicloud"]}`, string(pinned.Provider), "Insert returns the provider")

	unpinned, err := s.Insert(ctx, batch.Row{
		CustomID: "conv-bare", Model: "vendor/m:batch", Key: batch.CentralKey, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`),
	})
	c.NoError(err, "Insert without provider")
	c.Nil(unpinned.Provider, "a nil provider reads back nil, not JSON null")

	for _, id := range []string{"conv-pin", "conv-bare"} {
		row, ok, err := s.Live(ctx, id)
		c.Require().False(err != nil || !ok, "Live %s: %v", id, err)
		if id == "conv-pin" {
			c.Eq(`{"only": ["gmicloud"]}`, string(row.Provider), "Live keeps the only-list")
		} else {
			c.Nil(row.Provider, "Live: unpinned stays nil")
		}
	}

	queued, err := s.InState(ctx, batch.StateQueued)
	c.Require().NoError(err, "InState (what flushQueued submits from)")
	c.Require().Len(queued, 2, "queued rows")
	for _, row := range queued {
		if row.CustomID == "conv-pin" {
			c.Eq(`{"only": ["gmicloud"]}`, string(row.Provider), "InState keeps the only-list")
		} else {
			c.Nil(row.Provider, "InState: unpinned stays nil")
		}
	}

	// The submitter's transitions and the delivery outcome must not disturb
	// the column while the row is live.
	c.NoError(s.MarkSubmitting(ctx, []int64{pinned.ID}), "MarkSubmitting")
	c.NoError(s.MarkSubmitted(ctx, []int64{pinned.ID}, "batch-1"), "MarkSubmitted")
	c.NoError(s.Complete(ctx, pinned.ID, json.RawMessage(`{"id":"msg_1"}`)), "Complete")
	row, ok, err := s.Live(ctx, "conv-pin")
	c.Require().False(err != nil || !ok, "Live after outcome: %v", err)
	c.Eq(`{"only": ["gmicloud"]}`, string(row.Provider), "the only-list survives a completed round-trip")
}
