// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
)

func TestMigrate0088PrefixLookupIndex(t *testing.T) {
	const index = "conversations.conversation_turn_prefix_content_idx"
	for _, start := range []string{"fresh", "stamped_0087", "stamped_0087_with_broad_index"} {
		t.Run(start, func(t *testing.T) {
			ctx := t.Context()
			c := assert.NewAborting(t)
			pool := testPool(t)
			if start != "fresh" {
				c.NoError(migrateTo(ctx, pool, 87))
				var version int
				c.NoError(pool.QueryRow(ctx, `SELECT max(version) FROM `+migrationsTable).Scan(&version))
				c.Eq(87, version)
				var absent bool
				c.NoError(pool.QueryRow(ctx, `SELECT to_regclass($1) IS NULL`, index).Scan(&absent))
				c.True(absent, "0087 must not create the index")
				if start == "stamped_0087_with_broad_index" {
					_, err := pool.Exec(ctx, `CREATE INDEX conversation_turn_prefix_content_idx
						ON conversations.conversation_turn (conversation_id, prefix_key, created_at DESC, id DESC)
						WHERE prefix_content IS NOT NULL`)
					c.NoError(err)
				}
			}
			c.NoError(Migrate(ctx, pool))
			var name string
			c.NoError(pool.QueryRow(ctx, `SELECT name FROM `+migrationsTable+` WHERE version=88`).Scan(&name))
			c.Eq("prefix_lookup_index", name)
			var oid, after uint32
			var predicate, def string
			c.NoError(pool.QueryRow(ctx, `SELECT indexrelid, pg_get_expr(indpred, indrelid), pg_get_indexdef(indexrelid)
				FROM pg_index WHERE indexrelid = $1::regclass`, index).Scan(&oid, &predicate, &def))
			c.Eq("((prefix_content IS NOT NULL) AND (prefix_key IS NOT NULL))", predicate)
			c.StrContains(def, "(conversation_id, prefix_key, created_at DESC, id DESC)")

			// Execute the DDL again, not merely the version-skipping runner.
			up, err := os.ReadFile("migrations/0088_prefix_lookup_index.up.sql")
			c.NoError(err)
			_, err = pool.Exec(ctx, string(up))
			c.NoError(err)
			c.NoError(pool.QueryRow(ctx, `SELECT to_regclass($1)::oid`, index).Scan(&after))
			c.Eq(oid, after, "a second application must not rebuild the index")

			// Check usability for a parameterized lookup, even when the planner
			// cannot see the key value. Avoid cost comparisons on an empty DB.
			tx, err := pool.Begin(ctx)
			c.NoError(err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, `SET LOCAL enable_seqscan = off;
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
				rows, err := tx.Query(ctx, `EXPLAIN (COSTS OFF) EXECUTE `+stmt+` ('`+id+`', 'test', '2026-01-01', '`+id+`')`)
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

			down, err := os.ReadFile("migrations/0088_prefix_lookup_index.down.sql")
			c.NoError(err)
			for range 2 {
				_, err = pool.Exec(ctx, string(down))
				c.NoError(err)
			}
			var lookupOnly bool
			c.NoError(pool.QueryRow(ctx, `SELECT to_regclass($1) IS NULL
				AND to_regclass('conversations.prefix_part') IS NOT NULL
				AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='conversations'
				AND table_name='conversation_turn' AND column_name='prefix_key')`, index).Scan(&lookupOnly))
			c.True(lookupOnly, "0088 down must remove only the index")
		})
	}
}
