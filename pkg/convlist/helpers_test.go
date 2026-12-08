// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// Integration tests need a real PostgreSQL 18 (for uuidv7()). Set
// RAFIKI_TEST_DSN to run them, e.g.:
//
//	RAFIKI_TEST_DSN="postgres://postgres@localhost:5432/postgres?sslmode=disable" go test ./pkg/convlist/...
//
// Each call to newTestPool runs in its own scratch database, migrated to head.

var scratchSeq atomic.Uint64

func newTestPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is; the integration job must provide it")
		t.Skip("RAFIKI_TEST_DSN not set; skipping integration test")
	}
	ctx := context.Background()

	admin, err := pgxpool.New(ctx, dsn)
	c.NoError(err, "connect admin")
	t.Cleanup(admin.Close)

	name := fmt.Sprintf("rafiki_convlist_%d_%d", time.Now().UnixNano(), scratchSeq.Add(1))
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create scratch db: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	c.NoError(err, "parse dsn")
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	c.NoError(err, "connect scratch db")
	t.Cleanup(pool.Close)

	c.NoError(store.Migrate(ctx, pool), "migrate scratch db")
	return pool
}

// ensureUser returns the id of the ACTIVE user named username, creating one on
// first use. Lookups filter deleted_at because the unique index does: a
// tombstoned row may share the name and is not the user a test means.
func ensureUser(t testing.TB, pool *pgxpool.Pool, username string) string {
	t.Helper()
	ctx := context.Background()
	var id string
	err := pool.QueryRow(ctx,
		`SELECT id::text FROM conversations.users WHERE username = $1 AND deleted_at IS NULL`,
		username).Scan(&id)
	if err == nil {
		return id
	}
	// token_sha256 is globally unique and tombstones keep their row, so a
	// recreated username needs a fresh digest; reusing the name would collide
	// with the removed user's row.
	assert.NewAborting(t).NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256)
		 VALUES ($1, $1 || ':' || gen_random_uuid()::text) RETURNING id::text`,
		username).Scan(&id), "insert user %q", username)
	return id
}

// seedTurn is a fully-specified conversation_turn for tests.
type seedTurn struct {
	ordinal         int
	status          string // defaults to "complete"
	model           string
	source          string
	upstream        string
	inTok           int64
	outTok          int64
	cacheRead       int64
	cacheCreate     int64
	latencyMS       int
	servedProvider  string
	prefixHash      string
	prefixContent   string // JSON; stored NULL when empty
	responseOrdinal *int
	createdAt       time.Time // defaults to now() when zero
}

func insertTurn(t testing.TB, pool *pgxpool.Pool, convID string, st seedTurn) string {
	t.Helper()
	status := st.status
	if status == "" {
		status = "complete"
	}
	createdAt := st.createdAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	nullStr := func(s string) any {
		if s == "" {
			return nil
		}
		return s
	}
	nullJSON := func(s string) any {
		if s == "" {
			return nil
		}
		return []byte(s)
	}
	var id string
	err := pool.QueryRow(context.Background(),
		`INSERT INTO conversations.conversation_turn
		   (conversation_id, ordinal, status, model, response, stop_reason,
		    input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
		    upstream, latency_ms, source, prefix_hash, response_ordinal, prefix_content, created_at,
		    served_provider)
		 VALUES ($1, $2, $3, $4, NULL, 'end_turn',
		         $5, $6, $7, $8,
		         $9, $10, $11, $12, $13, $14, $15, $16)
		 RETURNING id::text`,
		convID, st.ordinal, status, nullStr(st.model),
		st.inTok, st.outTok, st.cacheRead, st.cacheCreate,
		nullStr(st.upstream), st.latencyMS, nullStr(st.source), nullStr(st.prefixHash),
		st.responseOrdinal, nullJSON(st.prefixContent), createdAt, nullStr(st.servedProvider)).Scan(&id)
	assert.NewAborting(t).NoError(err, "insert turn")
	return id
}
func insertMessage(t *testing.T, pool *pgxpool.Pool, convID string, ordinal int, role, contentJSON string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO conversations.conversation_message (conversation_id, ordinal, role, content)
		 VALUES ($1, $2, $3, $4)`,
		convID, ordinal, role, []byte(contentJSON))
	assert.NewAborting(t).NoError(err, "insert message")
}
