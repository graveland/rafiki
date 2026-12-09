// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
)

const (
	prefixLookupIndex = "conversations.conversation_turn_prefix_content_idx"
	createPrefixIndex = `CREATE INDEX conversation_turn_prefix_content_idx ON conversations.conversation_turn `
	prefixLookupKeys  = `(conversation_id, prefix_key, created_at DESC, id DESC)`
	broadPrefixWhere  = ` WHERE prefix_content IS NOT NULL`
	narrowPrefixWhere = broadPrefixWhere + ` AND prefix_key IS NOT NULL`
	broadPrefixIndex  = createPrefixIndex + prefixLookupKeys + broadPrefixWhere
	narrowPrefixIndex = createPrefixIndex + prefixLookupKeys + narrowPrefixWhere
)

func TestMigrate0088PrefixLookupIndex(t *testing.T) {
	for _, start := range []struct{ name, existing string }{
		{name: "fresh"},
		{name: "stamped_0087"},
		{name: "stamped_0087_with_broad_index", existing: broadPrefixIndex},
		{name: "stamped_0087_with_narrow_index", existing: narrowPrefixIndex},
	} {
		t.Run(start.name, func(t *testing.T) {
			ctx := t.Context()
			c := assert.NewAborting(t)
			pool := testPool(t)
			var before uint32
			if start.name != "fresh" {
				c.NoError(migrateTo(ctx, pool, 87))
				c.Eq(uint32(0), prefixIndexOID(t, pool), "0087 must not create the index")
				if start.existing != "" {
					_, err := pool.Exec(ctx, start.existing)
					c.NoError(err)
					before = prefixIndexOID(t, pool)
				}
			}
			c.NoError(Migrate(ctx, pool))
			var name, predicate, def string
			c.NoError(pool.QueryRow(ctx, `SELECT name FROM `+migrationsTable+` WHERE version=88`).Scan(&name))
			c.Eq("prefix_lookup_index", name)
			oid := prefixIndexOID(t, pool)
			c.NoError(pool.QueryRow(ctx, `SELECT pg_get_expr(indpred, indrelid), pg_get_indexdef(indexrelid)
				FROM pg_index WHERE indexrelid=$1`, oid).Scan(&predicate, &def))
			c.Eq("((prefix_content IS NOT NULL) AND (prefix_key IS NOT NULL))", predicate)
			c.StrContains(def, prefixLookupKeys)
			switch start.existing {
			case narrowPrefixIndex:
				c.Eq(before, oid, "keep the existing narrow index")
			case broadPrefixIndex:
				c.True(before != oid, "replace the broad index")
			}

			// Run the actual SQL again with different deparser settings.
			up, err := os.ReadFile("migrations/0088_prefix_lookup_index.up.sql")
			c.NoError(err)
			tx, err := pool.Begin(ctx)
			c.NoError(err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, `SET LOCAL search_path = conversations, public; SET LOCAL quote_all_identifiers = on;`+string(up))
			c.NoError(err)
			var path, quotes string
			c.NoError(tx.QueryRow(ctx, `SELECT current_setting('search_path'), current_setting('quote_all_identifiers')`).Scan(&path, &quotes))
			c.Eq("conversations, public", path)
			c.Eq("on", quotes)
			c.NoError(tx.Commit(ctx))
			c.Eq(oid, prefixIndexOID(t, pool), "a second application must not rebuild the index")

			if start.name == "fresh" {
				checkPrefixIndexPlans(t, pool)
			}
			assertData := seedPrefixMigrationData(t, pool)
			down, err := os.ReadFile("migrations/0088_prefix_lookup_index.down.sql")
			c.NoError(err)
			for range 2 {
				_, err = pool.Exec(ctx, string(down))
				c.NoError(err)
			}
			c.Eq(uint32(0), prefixIndexOID(t, pool), "0088 down removes the index")
			assertData()
		})
	}
}

func TestMigrate0088RejectsIncompatiblePrefixLookupIndex(t *testing.T) {
	for _, bad := range []struct{ name, ddl string }{
		{"wrong_table", `CREATE TABLE conversations.other_turn (LIKE conversations.conversation_turn);
			CREATE INDEX conversation_turn_prefix_content_idx ON conversations.other_turn ` + prefixLookupKeys + broadPrefixWhere},
		{"wrong_keys", createPrefixIndex + `(conversation_id, created_at DESC, id DESC)` + broadPrefixWhere},
		{"wrong_access_method", createPrefixIndex + `USING brin (conversation_id, prefix_key, created_at, id)` + broadPrefixWhere},
		{"wrong_order", createPrefixIndex + `(conversation_id, prefix_key, created_at, id DESC)` + broadPrefixWhere},
		{"wrong_null_order", createPrefixIndex + `(conversation_id, prefix_key, created_at DESC NULLS LAST, id DESC)` + narrowPrefixWhere},
		{"unique", `CREATE UNIQUE INDEX conversation_turn_prefix_content_idx ON conversations.conversation_turn ` + prefixLookupKeys + narrowPrefixWhere},
		{"wrong_predicate", createPrefixIndex + prefixLookupKeys + ` WHERE prefix_key IS NOT NULL`},
		{"included_column", createPrefixIndex + prefixLookupKeys + ` INCLUDE (ordinal)` + narrowPrefixWhere},
		{"storage_options", createPrefixIndex + prefixLookupKeys + ` WITH (fillfactor=80)` + broadPrefixWhere},
		{"exclusion", `ALTER TABLE conversations.conversation_turn ADD CONSTRAINT conversation_turn_prefix_content_idx
			EXCLUDE USING btree (conversation_id WITH =, prefix_key WITH =, created_at DESC WITH =, id DESC WITH =)
			WHERE (prefix_content IS NOT NULL)`},
		{"wrong_collation", createPrefixIndex + `(conversation_id, prefix_key COLLATE "C", created_at DESC, id DESC)` + narrowPrefixWhere},
		{"wrong_opclass", createPrefixIndex + `(conversation_id, prefix_key text_pattern_ops, created_at DESC, id DESC)` + narrowPrefixWhere},
		{"not_an_index", `CREATE TABLE conversations.conversation_turn_prefix_content_idx ()`},
	} {
		t.Run(bad.name, func(t *testing.T) {
			ctx := t.Context()
			c := assert.NewAborting(t)
			pool := testPool(t)
			c.NoError(migrateTo(ctx, pool, 87))
			assertData := seedPrefixMigrationData(t, pool)
			_, err := pool.Exec(ctx, bad.ddl)
			c.NoError(err)
			before := prefixIndexOID(t, pool)
			c.True(before != 0)
			refusal := requirePrefixIndexRefusal(t, pool)
			switch bad.name {
			case "not_an_index":
				c.Eq("The existing relation is not an index.", refusal.Detail)
			case "exclusion":
				c.True(strings.HasSuffix(refusal.Detail, " [indisvalid=true, indisready=true, indislive=true, indisexclusion=true]"),
					"exclusion must be visible in DETAIL: %q", refusal.Detail)
			default:
				c.True(strings.HasSuffix(refusal.Detail, " [indisvalid=true, indisready=true, indislive=true, indisexclusion=false]"),
					"expected index flags in DETAIL: %q", refusal.Detail)
			}
			c.Eq(before, prefixIndexOID(t, pool), "refusal preserves the existing relation")
			assertVersion87(t, pool)
			assertData()
		})
	}
}

func TestMigrate0088ReportsInvalidPrefixLookupIndex(t *testing.T) {
	ctx := t.Context()
	c := assert.NewAborting(t)
	pool := testPool(t)
	c.NoError(migrateTo(ctx, pool, 87))
	assertData := seedPrefixMigrationData(t, pool)

	// The builder can acquire its table lock alongside ROW EXCLUSIVE and
	// commit the catalog entry, then times out waiting for the writer before
	// building the index. Hold that lock until CREATE returns, without sleeps
	// or catalog writes. A separate session keeps lock_timeout off the pool.
	writer, err := pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = writer.Rollback(ctx) }()
	_, err = writer.Exec(ctx, `LOCK TABLE conversations.conversation_turn IN ROW EXCLUSIVE MODE`)
	c.NoError(err)
	cfg := pool.Config().ConnConfig
	cfg.RuntimeParams["lock_timeout"] = "1s"
	builder, err := pgx.ConnectConfig(ctx, cfg)
	c.NoError(err)
	defer func() { _ = builder.Close(ctx) }()
	// Fail promptly even if the server never applies lock_timeout.
	buildCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	_, err = builder.Exec(buildCtx, strings.Replace(narrowPrefixIndex, "CREATE INDEX", "CREATE INDEX CONCURRENTLY", 1))
	cancel()
	var buildErr *pgconn.PgError
	c.True(errors.As(err, &buildErr), "expected CREATE INDEX CONCURRENTLY to fail with a PostgreSQL error, got %v", err)
	c.Eq("55P03", buildErr.Code, "the concurrent build must hit lock_timeout")
	c.NoError(writer.Rollback(ctx))

	before := prefixIndexOID(t, pool)
	c.True(before != 0, "the failed build must leave its catalog entry")
	var valid, ready, live bool
	c.NoError(pool.QueryRow(ctx, `SELECT indisvalid, indisready, indislive FROM pg_index WHERE indexrelid=$1`, before).
		Scan(&valid, &ready, &live))
	c.False(valid)
	c.False(ready)
	c.True(live)

	refusal := requirePrefixIndexRefusal(t, pool)
	c.StrContains(refusal.Detail, createPrefixIndex+"USING btree "+prefixLookupKeys+
		" WHERE ((prefix_content IS NOT NULL) AND (prefix_key IS NOT NULL))")
	c.StrContains(refusal.Detail, "indisvalid=false")
	c.StrContains(refusal.Detail, "indisready=false")
	c.StrContains(refusal.Detail, "indislive=true")
	c.Eq(before, prefixIndexOID(t, pool), "refusal preserves the invalid index")
	assertVersion87(t, pool)
	assertData()
}

func TestMigrate0088ReportsReadyButInvalidPrefixLookupIndex(t *testing.T) {
	ctx := t.Context()
	c := assert.NewAborting(t)
	pool := testPool(t)
	c.NoError(migrateTo(ctx, pool, 87))
	assertData := seedPrefixMigrationData(t, pool)
	_, err := pool.Exec(ctx, narrowPrefixIndex)
	c.NoError(err)
	before := prefixIndexOID(t, pool)
	c.True(before != 0)

	// Model a failure in concurrent validation without racing concurrent DDL.
	// testPool creates a private disposable database, dropped after this cleanup.
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := pool.Exec(cleanupCtx, `UPDATE pg_catalog.pg_index SET indisvalid=true WHERE indexrelid=$1`, before)
		if err != nil {
			t.Errorf("restore scratch index validity: %v", err)
		}
	})
	var valid, ready, live bool
	c.NoError(pool.QueryRow(ctx, `UPDATE pg_catalog.pg_index SET indisvalid=false WHERE indexrelid=$1
		RETURNING indisvalid, indisready, indislive`, before).Scan(&valid, &ready, &live))
	c.False(valid)
	c.True(ready)
	c.True(live)

	refusal := requirePrefixIndexRefusal(t, pool)
	c.True(strings.HasSuffix(refusal.Detail, " [indisvalid=false, indisready=true, indislive=true, indisexclusion=false]"),
		"validity and readiness must report their own values: %q", refusal.Detail)
	c.Eq(before, prefixIndexOID(t, pool), "refusal preserves the invalid index")
	assertVersion87(t, pool)
	assertData()
}

func requirePrefixIndexRefusal(t *testing.T, pool *pgxpool.Pool) *pgconn.PgError {
	t.Helper()
	c := assert.NewAborting(t)
	err := Migrate(t.Context(), pool)
	c.ErrorContains(err, "migrate 0088_prefix_lookup_index: ERROR: incompatible definition for reserved index name "+prefixLookupIndex)
	var refusal *pgconn.PgError
	c.True(errors.As(err, &refusal), "expected a PostgreSQL migration error, got %v", err)
	c.Eq("P0001", refusal.Code)
	return refusal
}

func TestMigrate0088RollsBackBroadIndexReplacement(t *testing.T) {
	ctx := t.Context()
	c := assert.NewAborting(t)
	pool := testPool(t)
	c.NoError(migrateTo(ctx, pool, 87))
	assertData := seedPrefixMigrationData(t, pool)
	_, err := pool.Exec(ctx, broadPrefixIndex+`; ALTER TABLE `+migrationsTable+`
		ADD CONSTRAINT refuse_0088 CHECK (version <> 88)`)
	c.NoError(err)
	before := prefixIndexOID(t, pool)
	c.ErrorContains(Migrate(ctx, pool), `migrate 0088_prefix_lookup_index: record:`)
	assertVersion87(t, pool)
	c.Eq(before, prefixIndexOID(t, pool), "failure to stamp 88 restores the original broad index")
	var predicate string
	c.NoError(pool.QueryRow(ctx, `SELECT pg_get_expr(indpred, indrelid) FROM pg_index WHERE indexrelid=$1`, before).Scan(&predicate))
	c.Eq("(prefix_content IS NOT NULL)", predicate)
	assertData()
	_, err = pool.Exec(ctx, `ALTER TABLE `+migrationsTable+` DROP CONSTRAINT refuse_0088`)
	c.NoError(err)
	c.NoError(Migrate(ctx, pool))
	c.True(before != prefixIndexOID(t, pool), "retry replaces the broad index")
	assertData()
}

func prefixIndexOID(t *testing.T, pool *pgxpool.Pool) uint32 {
	t.Helper()
	var oid uint32
	assert.NewAborting(t).NoError(pool.QueryRow(t.Context(), `SELECT coalesce(to_regclass($1)::oid, 0)`, prefixLookupIndex).Scan(&oid))
	return oid
}

func assertVersion87(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	c := assert.NewAborting(t)
	var version int
	c.NoError(pool.QueryRow(t.Context(), `SELECT max(version) FROM `+migrationsTable).Scan(&version))
	c.Eq(87, version)
}

// Seed unique rows in the scratch database, which testPool drops in t.Cleanup.
func seedPrefixMigrationData(t *testing.T, pool *pgxpool.Pool) func() {
	t.Helper()
	ctx := t.Context()
	c := assert.NewAborting(t)
	key := uuid.NewString()
	hash := []byte(key)
	content := `{"system":"` + uuid.NewString() + `"}`
	var convID, turnID string
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation (origin_entrypoint, driven_by)
		VALUES ('claude', 'client') RETURNING id`).Scan(&convID))
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation_turn (conversation_id, ordinal, prefix_key, prefix_content)
		VALUES ($1, 0, $2, $3::jsonb) RETURNING id`, convID, key, content).Scan(&turnID))
	_, err := pool.Exec(ctx, `INSERT INTO conversations.prefix_part (hash, content, bytes) VALUES ($1, $2::jsonb, $3)`, hash, content, len(content))
	c.NoError(err)
	return func() {
		t.Helper()
		var intact bool
		c.NoError(pool.QueryRow(ctx, `SELECT conversation_id=$2 AND prefix_key=$3 AND prefix_content=$4::jsonb
			AND EXISTS (SELECT 1 FROM conversations.prefix_part WHERE hash=$5 AND content=$4::jsonb AND bytes=$6)
			FROM conversations.conversation_turn WHERE id=$1`, turnID, convID, key, content, hash, len(content)).Scan(&intact))
		c.True(intact, "turn and part data must remain intact")
	}
}

func checkPrefixIndexPlans(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	c := assert.NewAborting(t)
	var version string
	c.NoError(pool.QueryRow(ctx, `SHOW server_version`).Scan(&version))
	t.Logf("checking generic-plan index use on PostgreSQL %s", version)
	// The planner can only choose an eligible index. Remove the competing
	// conversation index inside a rolled-back transaction to limit cost-based
	// variation; this does not claim the same plan on all versions or datasets.
	tx, err := pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `DROP INDEX conversations.conversation_turn_conv_idx;
		SET LOCAL enable_seqscan = off;
		SET LOCAL plan_cache_mode = force_generic_plan;
		PREPARE prefix_lookup (uuid, text, timestamptz, uuid) AS
		SELECT prefix_content FROM conversations.conversation_turn
		WHERE conversation_id=$1 AND prefix_key=$2 AND prefix_content IS NOT NULL
		AND (created_at, id) <= ($3, $4)
		ORDER BY created_at DESC, id DESC LIMIT 1;
		PREPARE prefix_exists (uuid, text, timestamptz, uuid) AS
		SELECT EXISTS (SELECT 1 FROM conversations.conversation_turn
		WHERE conversation_id=$1 AND prefix_key=$2 AND prefix_content IS NOT NULL
		AND (created_at, id) < ($3, $4))`)
	c.NoError(err)
	id := uuid.NewString()
	for _, stmt := range []string{"prefix_lookup", "prefix_exists"} {
		rows, err := tx.Query(ctx, `EXPLAIN (ANALYZE, COSTS OFF) EXECUTE `+stmt+` ('`+id+`', 'test', '2026-01-01', '`+id+`')`)
		c.NoError(err)
		defer rows.Close()
		var plan []string
		for rows.Next() {
			var line string
			c.NoError(rows.Scan(&line))
			plan = append(plan, line)
		}
		c.NoError(rows.Err())
		c.StrContains(strings.Join(plan, "\n"), "using conversation_turn_prefix_content_idx", stmt)
	}
	c.NoError(tx.Rollback(ctx))
}
