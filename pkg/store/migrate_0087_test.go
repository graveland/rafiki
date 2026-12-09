// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

func TestMigrate0087GuardsDowngrade(t *testing.T) {
	ctx := t.Context()
	pool := testPool(t)
	c := assert.NewAborting(t)
	c.NoError(migrateTo(ctx, pool, 87))
	down, err := os.ReadFile("migrations/0087_prefix_parts.down.sql")
	c.NoError(err)
	raw := []byte(`{"system":{"$part":"` + uuid.NewString() + `"}}`)
	key, err := prefixpart.Key(raw)
	c.NoError(err)
	envelope, parts, err := prefixpart.Split(raw)
	c.NoError(err)
	c.Eq(1, len(parts))
	c.NoError(prefixpart.StoreParts(ctx, pool, parts))
	var convID, turnID string
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation (origin_entrypoint, driven_by) VALUES ('claude', 'client') RETURNING id`).Scan(&convID))
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation_turn (conversation_id, ordinal, prefix_key, prefix_content)
		VALUES ($1, 0, $2, $3::jsonb) RETURNING id`, convID, key, envelope).Scan(&turnID))

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	c.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, string(down))
	c.ErrorContains(err, "requires READ COMMITTED isolation")
	c.NoError(tx.Rollback(ctx))

	_, err = pool.Exec(ctx, string(down))
	c.ErrorContains(err, "cannot downgrade 0087 while keyed prefix content exists")
	testDowngradeCompactorDeadlock(t, pool, string(down), turnID)

	var storedKey string
	var stored []byte
	c.NoError(pool.QueryRow(ctx, `SELECT prefix_key, prefix_content FROM conversations.conversation_turn WHERE id=$1`, turnID).Scan(&storedKey, &stored))
	c.Eq(key, storedKey)
	got, err := prefixpart.ExpandPrefix(ctx, pool, stored, true)
	c.NoError(err)
	c.Eq(string(raw), string(got))

	// No keyed content remains. A raw legacy row and a keyed intent without
	// content are safe: neither needs the split marker or parts to stay readable.
	_, err = pool.Exec(ctx, `DELETE FROM conversations.conversation_turn WHERE id=$1`, turnID)
	c.NoError(err)
	_, err = pool.Exec(ctx, `INSERT INTO conversations.conversation_turn (conversation_id, ordinal, prefix_key, prefix_content)
		VALUES ($1, 0, NULL, $3::jsonb), ($1, 1, $2, NULL)`, convID, key, raw)
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	var removed bool
	c.NoError(pool.QueryRow(ctx, `SELECT to_regclass('conversations.prefix_part') IS NULL
		AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='conversations'
		AND table_name='conversation_turn' AND column_name='prefix_key')`).Scan(&removed))
	c.True(removed)
	c.NoError(pool.QueryRow(ctx, `SELECT prefix_content FROM conversations.conversation_turn WHERE conversation_id=$1 AND ordinal=0`, convID).Scan(&stored))
	got, err = prefixpart.Canonical(stored)
	c.NoError(err)
	c.Eq(string(raw), string(got))
}

// Drive the compactor's SELECT-then-StoreParts lock order against the actual
// down script. Make the compactor check for the cycle first, then verify that
// the downgrade, once unblocked, still refuses to drop the committed data.
func testDowngradeCompactorDeadlock(t *testing.T, pool *pgxpool.Pool, down, turnID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c := assert.NewAborting(t)
	compact, err := pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = compact.Rollback(context.WithoutCancel(ctx)) }()
	_, err = compact.Exec(ctx, `SET LOCAL deadlock_timeout = '50ms'`)
	c.NoError(err)
	var compactPID int32
	c.NoError(compact.QueryRow(ctx, `SELECT pg_backend_pid() FROM conversations.conversation_turn WHERE id=$1`, turnID).Scan(&compactPID))

	downgrade, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	c.NoError(err)
	defer func() { _ = downgrade.Rollback(context.WithoutCancel(ctx)) }()
	_, err = downgrade.Exec(ctx, `SET LOCAL deadlock_timeout = '30s'`)
	c.NoError(err)
	var downPID int32
	c.NoError(downgrade.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&downPID))
	done := make(chan struct{})
	var downErr error
	go func() {
		defer close(done)
		_, downErr = downgrade.Exec(ctx, down)
	}()
	defer func() { cancel(); <-done }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		c.NoError(pool.QueryRow(ctx, `SELECT $1 = ANY(pg_blocking_pids($2))`, compactPID, downPID).Scan(&blocked))
		if blocked {
			break
		}
		select {
		case <-done:
			t.Fatalf("downgrade did not wait for the compactor's turn lock: %v", downErr)
		case <-ctx.Done():
			t.Fatal("waiting for downgrade to block:", ctx.Err())
		case <-ticker.C:
		}
	}

	_, parts, err := prefixpart.Split([]byte(`{"system":{"$part":"` + uuid.NewString() + `"}}`))
	c.NoError(err)
	c.Eq(1, len(parts))
	err = prefixpart.StoreParts(ctx, compact, parts)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "40P01" {
		t.Fatalf("compactor part insert = %v, want 40P01 deadlock_detected", err)
	}
	<-done
	c.ErrorContains(downErr, "cannot downgrade 0087 while keyed prefix content exists")
	c.NoError(downgrade.Rollback(ctx))
	c.NoError(compact.Rollback(ctx))
	var exists bool
	c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.prefix_part WHERE hash=$1)`, parts[0].Hash[:]).Scan(&exists))
	c.False(exists, "aborted compactor must not publish its part")
}
