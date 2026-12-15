// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestChildRowWritePostgresFirstInsertRace(t *testing.T) {
	pool := scratchPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ck := assert.NewAborting(t)

	// Actual migrated table, predicates and Store.Upsert (RefuseIfClosed,
	// therefore upsertLiveSQL). Move only the arbiter behind a test-only
	// nonunique expression index, then restore the sibling index from its
	// catalog definition so the arbiter still precedes the sibling index.
	var nameIndex string
	ck.NoError(pool.QueryRow(ctx, `SELECT pg_get_indexdef('conversations.child_sibling_name_live'::regclass)`).Scan(&nameIndex))
	_, err := pool.Exec(ctx, `
CREATE FUNCTION conversations.child_upsert_gate(model text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    -- "Immutable" solely so Postgres allows it in a test index. The
    -- value never changes; the advisory lock gates when it is returned.
    IF model IN ('gate-a', 'gate-b') THEN
        PERFORM pg_advisory_xact_lock(5149, CASE model WHEN 'gate-a' THEN 1 ELSE 2 END);
    END IF;
    RETURN model;
END $$;
CREATE INDEX child_upsert_gate ON conversations.child (conversations.child_upsert_gate(model));
ALTER TABLE conversations.child DROP CONSTRAINT child_pkey;
ALTER TABLE conversations.child ADD CONSTRAINT child_pkey PRIMARY KEY (child_id);
DROP INDEX conversations.child_sibling_name_live;
`+nameIndex)
	ck.NoError(err)
	var ordered bool
	ck.NoError(pool.QueryRow(ctx, `SELECT
    'conversations.child_upsert_gate'::regclass::oid < 'conversations.child_pkey'::regclass::oid
    AND 'conversations.child_pkey'::regclass::oid < 'conversations.child_sibling_name_live'::regclass::oid`).Scan(&ordered))
	ck.Eq(true, ordered, "gate before arbiter before sibling-name index")

	s := childstoredb.New(pool)
	for _, tc := range []struct {
		label, idA, idB, name string
		wantNameTaken         bool
	}{
		{"same_child_named", "c_named", "c_named", "same-child", true},
		{"same_child_unnamed", "c_unnamed", "c_unnamed", "", false},
		{"different_named_siblings", "c_sibling_1", "c_sibling_2", "siblings", true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			gate, err := pool.Begin(ctx)
			ck.NoError(err)
			defer func() { _ = gate.Rollback(context.Background()) }()
			_, err = gate.Exec(ctx, `SELECT pg_advisory_lock(5149, 1), pg_advisory_xact_lock(5149, 2)`)
			ck.NoError(err)
			// Releasing a pooled connection does not release its session locks.
			// Ensure key 1 is released even when an assertion aborts the test.
			defer func() { _, _ = gate.Exec(context.Background(), `SELECT pg_advisory_unlock(5149, 1)`) }()
			write := func(id, model string) <-chan error {
				done := make(chan error, 1)
				go func() {
					done <- s.Upsert(ctx, childstore.ChildRecord{
						ChildID: id, Name: tc.name, Model: model, Kind: protocol.KindFundi,
						Status: string(protocol.StatusIdle), SpawnedAt: time.Now(), RefuseIfClosed: true,
					})
				}()
				return done
			}
			a := write(tc.idA, "gate-a")
			waitForChildUpsertGate(t, ctx, pool, 1, a)
			b := write(tc.idB, "gate-b")
			waitForChildUpsertGate(t, ctx, pool, 2, b)

			// Both statements passed the arbiter pre-check while the row was
			// absent. Commit A first, then let B insert its index entries.
			var unlocked bool
			ck.NoError(gate.QueryRow(ctx, `SELECT pg_advisory_unlock(5149, 1)`).Scan(&unlocked))
			ck.Eq(true, unlocked)
			ck.NoError(<-a, "first upsert")
			ck.NoError(gate.Commit(ctx))
			err = <-b
			wantModel := "gate-b"
			if tc.wantNameTaken {
				// Store maps only 23505 on child_sibling_name_live to this sentinel.
				ck.Eq(true, errors.Is(err, childstore.ErrNameTaken), "second upsert: %v", err)
				wantModel = "gate-a"
			} else {
				ck.NoError(err, "unnamed row takes the normal arbiter retry")
			}
			var model string
			ck.NoError(pool.QueryRow(ctx, `SELECT model FROM conversations.child WHERE child_id=$1`, tc.idA).Scan(&model))
			ck.Eq(wantModel, model)
		})
	}

	t.Run("controller_writes_same_named_child", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := &Controller{st: childstore.New(), children: s, daemonID: "test-daemon"}
		insertChildRowFixture(c, "c_controller", "controller", "first")
		ck.NoError(c.writeRecord("c_controller"))
		ck.NoError(c.st.Update("c_controller", func(s *childstore.Session) { s.Model = "latest" }))
		ck.NoError(c.writeRecord("c_controller"))
		var model string
		ck.NoError(pool.QueryRow(ctx, `SELECT model FROM conversations.child WHERE child_id='c_controller'`).Scan(&model))
		ck.Eq("latest", model)
		insertChildRowFixture(c, "c_controller_sibling", "controller", "first")
		ck.Eq(true, errors.Is(c.writeRecord("c_controller_sibling"), childstore.ErrNameTaken))
	})
}

// Poll for an observed backend barrier, not a guessed scheduling delay. A
// writer that exits before reaching the barrier fails immediately with its error.
func waitForChildUpsertGate(t *testing.T, ctx context.Context, pool *pgxpool.Pool, key int, done <-chan error) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks
WHERE locktype='advisory' AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
  AND classid=5149 AND objid=$1 AND objsubid=2 AND NOT granted)`, key).Scan(&waiting)
		if err != nil {
			t.Fatalf("observe writer at gate %d: %v", key, err)
		}
		if waiting {
			return
		}
		select {
		case err := <-done:
			t.Fatalf("writer returned before gate %d: %v", key, err)
		case <-ctx.Done():
			t.Fatalf("writer did not reach gate %d: %v", key, ctx.Err())
		case <-tick.C:
		}
	}
}
