// SPDX-License-Identifier: Apache-2.0

package prefixpart_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
	"go.graveland.dev/rafiki/pkg/store"
)

func partTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_REQUIRE_DB requires RAFIKI_TEST_DSN")
		t.Skip("RAFIKI_TEST_DSN not set; skipping integration test")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	c.NoError(err)
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(t.Context(), pool))
	return pool
}

func partFixture(t *testing.T, pool *pgxpool.Pool) (envelope, rewritten []byte, parts []prefixpart.Part) {
	t.Helper()
	c := assert.NewAborting(t)
	id := uuid.NewString()
	envelope = fmt.Appendf(nil, `{"tools":[{"name":"read","description":%q}],"metadata":{"$part":%q},"model":"claude-sonnet"}`,
		id+strings.Repeat("x", 1500), id)
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(2, len(parts))
	hashes := make([][]byte, len(parts))
	for i := range parts {
		hashes[i] = parts[i].Hash[:]
	}
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.prefix_part WHERE hash = ANY($1)`, hashes)
		c.NoError(err)
	})
	return envelope, rewritten, parts
}

func TestStorePartsIdempotent(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := partTestPool(t)
	_, _, parts := partFixture(t, pool)
	c.NoError(prefixpart.StoreParts(ctx, pool, parts))
	c.NoError(prefixpart.StoreParts(ctx, pool, parts))
	for _, p := range parts {
		var count, size int
		c.NoError(pool.QueryRow(ctx, `SELECT count(*), max(bytes) FROM conversations.prefix_part WHERE hash = $1`, p.Hash[:]).Scan(&count, &size))
		c.Eq(1, count)
		c.Eq(len(p.Content), size)
	}
}

func TestExpandPrefixReadsStoredParts(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := partTestPool(t)
	envelope, rewritten, parts := partFixture(t, pool)
	tx, err := pool.Begin(ctx)
	c.NoError(err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	exec := prefixpart.RowsExec(func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := tx.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	})
	c.NoError(prefixpart.StoreParts(ctx, exec, parts))
	c.NoError(tx.Commit(ctx))
	expanded, err := prefixpart.ExpandPrefix(ctx, pool, rewritten)
	c.NoError(err)
	canonical, err := prefixpart.Canonical(envelope)
	c.NoError(err)
	c.Eq(string(canonical), string(expanded))
}

func TestNoPartsNeedsNoDatabase(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	c.NoError(prefixpart.StoreParts(ctx, nil, nil))
	expanded, err := prefixpart.ExpandPrefix(ctx, nil, []byte(`{ "z": 2, "a": 1 }`))
	c.NoError(err)
	c.Eq(`{"a":1,"z":2}`, string(expanded))
}
