// SPDX-License-Identifier: Apache-2.0

package prefixpart_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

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

func TestStorePartsOrdersHashesAndSQL(t *testing.T) {
	c := assert.NewAborting(t)
	low := prefixpart.Part{Hash: [32]byte{0x01}, Content: []byte(`1`)}
	high := prefixpart.Part{Hash: [32]byte{0xff}, Content: []byte(`"high"`)}
	parts := []prefixpart.Part{high, low}
	calls := 0
	exec := prefixpart.RowsExec(func(_ context.Context, sql string, args ...any) (int64, error) {
		calls++
		c.Eq(`INSERT INTO conversations.prefix_part (hash, content, bytes) SELECT * FROM unnest($1::bytea[], $2::jsonb[], $3::int[]) ORDER BY 1 ON CONFLICT (hash) DO NOTHING`,
			strings.Join(strings.Fields(sql), " "))
		c.EqDeep([]any{
			[][]byte{low.Hash[:], high.Hash[:]},
			[]json.RawMessage{low.Content, high.Content},
			[]int32{1, 6},
		}, args)
		return 2, nil
	})
	c.NoError(prefixpart.StoreParts(t.Context(), exec, parts))
	c.Eq(1, calls)
	c.Eq(high.Hash, parts[0].Hash, "sorting must not mutate the caller's batch")
}

func TestStorePartsConcurrentReverseOrder(t *testing.T) {
	c := assert.NewAborting(t)
	pool := partTestPool(t)
	_, _, parts := partFixture(t, pool)
	reversed := slices.Clone(parts)
	slices.Reverse(reversed)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, batch := range [][]prefixpart.Part{parts, reversed} {
		go func() {
			results <- func() error {
				tx, err := pool.Begin(ctx)
				ready <- struct{}{}
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback(context.Background()) }()
				<-start
				if err := prefixpart.StoreParts(ctx, tx, batch); err != nil {
					return err
				}
				return tx.Commit(ctx)
			}()
		}()
	}
	<-ready
	<-ready
	close(start)
	first, second := <-results, <-results
	c.NoError(first)
	c.NoError(second)
}

func TestStorePartsIdempotent(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := partTestPool(t)
	_, _, parts := partFixture(t, pool)
	var inserted int64
	exec := prefixpart.RowsExec(func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := pool.Exec(ctx, sql, args...)
		inserted = tag.RowsAffected()
		return inserted, err
	})
	c.NoError(prefixpart.StoreParts(ctx, exec, parts))
	c.Eq(int64(len(parts)), inserted)
	c.NoError(prefixpart.StoreParts(ctx, exec, parts))
	c.Eq(int64(0), inserted)
	for _, p := range parts {
		var size int
		c.NoError(pool.QueryRow(ctx, `SELECT bytes FROM conversations.prefix_part WHERE hash = $1`, p.Hash[:]).Scan(&size))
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
	legacy := fmt.Appendf(nil, ` { "tools": [{"$part":"%x"}], "model":"legacy" } `, parts[0].Hash)
	literal, err := prefixpart.ExpandPrefix(ctx, pool, legacy, false)
	c.NoError(err)
	c.Eq(fmt.Sprintf(`{"model":"legacy","tools":[{"$part":"%x"}]}`, parts[0].Hash), string(literal))

	expanded, err := prefixpart.ExpandPrefix(ctx, pool, rewritten, true)
	c.NoError(err)
	canonical, err := prefixpart.Canonical(envelope)
	c.NoError(err)
	c.Eq(string(canonical), string(expanded))
}

func TestJSONBNumericNormalizationKeepsReferencesAndBackfillBytes(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := partTestPool(t)
	tx, err := pool.Begin(ctx)
	c.NoError(err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })

	// Test an inline number and numbers inside a part, including a value
	// larger than float64 can represent exactly.
	wire := fmt.Appendf(nil, `{"inline":-0,"tool":{"description":%q,"exact":12345678901234567890,"n":1e3}}`,
		uuid.NewString()+strings.Repeat("x", 1500))
	readJSONB := func(value []byte) []byte {
		var stored []byte
		c.NoError(tx.QueryRow(ctx, `SELECT $1::jsonb`, value).Scan(&stored))
		return stored
	}
	storeAndExpand := func(input []byte) ([]byte, [32]byte) {
		rewritten, parts, err := prefixpart.Split(input)
		c.NoError(err)
		c.Eq(1, len(parts))
		c.NoError(prefixpart.StoreParts(ctx, tx, parts))
		stored := readJSONB(rewritten)
		refs, err := prefixpart.Refs(stored)
		c.NoError(err)
		c.EqDeep([][32]byte{parts[0].Hash}, refs, "JSONB preserves reference strings")
		expanded, err := prefixpart.ExpandPrefix(ctx, tx, stored, true)
		c.NoError(err)
		return expanded, parts[0].Hash
	}

	live, liveHash := storeAndExpand(wire)
	var sameValue bool
	c.NoError(tx.QueryRow(ctx, `SELECT $1::jsonb = $2::jsonb`, wire, live).Scan(&sameValue))
	c.Eq(true, sameValue)

	// The backfill starts with values already read from JSONB. Its byte
	// self-check compares against these bytes canonicalized, not the wire.
	legacy := readJSONB(wire)
	legacyCanonical, err := prefixpart.Canonical(legacy)
	c.NoError(err)
	backfilled, legacyHash := storeAndExpand(legacy)
	c.Eq(string(legacyCanonical), string(backfilled))
	// Report possible address duplication and comparison-key drift without
	// requiring either difference as part of numeric value fidelity.
	wireKey, err := prefixpart.Key(wire)
	c.NoError(err)
	legacyKey, err := prefixpart.Key(legacy)
	c.NoError(err)
	t.Logf("JSONB-equivalent inputs: same part address=%t, same comparison key=%t", liveHash == legacyHash, wireKey == legacyKey)
}

func TestNoPartsNeedsNoDatabase(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	c.NoError(prefixpart.StoreParts(ctx, nil, nil))
	expanded, err := prefixpart.ExpandPrefix(ctx, nil, []byte(`{ "z": 2, "a": 1 }`), true)
	c.NoError(err)
	c.Eq(`{"a":1,"z":2}`, string(expanded))
}
