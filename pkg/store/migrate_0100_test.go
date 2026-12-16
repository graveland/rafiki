// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
)

func TestMigrate0100AgentContextStorage(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(migrateTo(ctx, pool, 100))
	check := func(up bool) {
		for name, want := range map[string]bool{
			"child_pin_launch": up, "child_compaction_one_open": up,
			"child_compaction_one_unfinished": !up, "child_compaction_by_daemon": !up,
		} {
			var got bool
			c.NoError(pool.QueryRow(ctx, `SELECT to_regclass('conversations.' || $1) IS NOT NULL`, name).Scan(&got))
			c.Eq(want, got, "%s", name)
		}
	}
	check(true)
	down, err := os.ReadFile("migrations/0100_agent_context_storage.down.sql")
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	check(false)
}

func TestMigrate0100RefusesAmbiguousOpenOperations(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(migrateTo(ctx, pool, 99))
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child_compaction
 (id,child_id,child_kind,phase,handover,handover_source) VALUES
 ('failed','child','fundi','failed','preserved','text'),
 ('admitted','child','fundi','admitted','also preserved','text')`)
	c.NoError(err)
	err = migrateTo(ctx, pool, 100)
	var pgErr *pgconn.PgError
	c.True(errors.As(err, &pgErr), "%v", err)
	c.Eq("23505", pgErr.Code)
	c.Eq("child_compaction_one_open", pgErr.ConstraintName)
	var n int
	var intact bool
	c.NoError(pool.QueryRow(ctx, `SELECT count(*), to_regclass('conversations.child_compaction_one_unfinished') IS NOT NULL
 FROM conversations.child_compaction WHERE (id,phase,handover) IN
 (('failed','failed','preserved'),('admitted','admitted','also preserved'))`).Scan(&n, &intact))
	c.Eq(2, n)
	c.True(intact)
	c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM `+migrationsTable+` WHERE version=100`).Scan(&n))
	c.Eq(0, n)
	_, err = pool.Exec(ctx, `UPDATE conversations.child_compaction SET phase='cancelled' WHERE id='admitted'`)
	c.NoError(err)
	c.NoError(migrateTo(ctx, pool, 100))
}
