// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

func TestMigrate0087GuardsDowngrade(t *testing.T) {
	ctx := t.Context()
	pool := testPool(t)
	c := assert.NewAborting(t)
	c.NoError(Migrate(ctx, pool))
	down, err := os.ReadFile("migrations/0087_prefix_parts.down.sql")
	c.NoError(err)
	const index = "conversations.conversation_turn_prefix_content_idx"
	var predicate string
	c.NoError(pool.QueryRow(ctx, `SELECT pg_get_expr(indpred, indrelid) FROM pg_index WHERE indexrelid = $1::regclass`, index).Scan(&predicate))
	c.StrContains(predicate, "prefix_content IS NOT NULL")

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
	c.NoError(pool.QueryRow(ctx, `SELECT to_regclass('conversations.prefix_part') IS NULL AND to_regclass($1) IS NULL
		AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='conversations'
		AND table_name='conversation_turn' AND column_name='prefix_key')`, index).Scan(&removed))
	c.True(removed)
	c.NoError(pool.QueryRow(ctx, `SELECT prefix_content FROM conversations.conversation_turn WHERE conversation_id=$1 AND ordinal=0`, convID).Scan(&stored))
	got, err = prefixpart.Canonical(stored)
	c.NoError(err)
	c.Eq(string(raw), string(got))
}
