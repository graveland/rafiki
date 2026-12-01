// SPDX-License-Identifier: Apache-2.0

package store

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0081RefusesSharedTaskLedgers(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	c.NoError(migrateTo(ctx, pool, 80))
	for _, scope := range []string{"sharedx", "Shared", "projects.shared"} {
		_, err := pool.Exec(ctx, `INSERT INTO conversations.tasks(scope,handle,ordinal,content) VALUES ($1,'1',1,'preserve')`, scope)
		c.NoError(err)
	}
	for _, scope := range []string{"shared", "shared.nested"} {
		_, err := pool.Exec(ctx, `INSERT INTO conversations.tasks(scope,handle,ordinal,content) VALUES ($1,'1',1,'preserve')`, scope)
		c.NoError(err)
		err = migrateTo(ctx, pool, 81)
		c.Error(err)
		c.StrContains(err.Error(), "task ledgers exist at or below reserved scope shared")
		var count int
		c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM `+migrationsTable+` WHERE version=81`).Scan(&count))
		c.Eq(0, count, "refused migration not recorded")
		var content string
		c.NoError(pool.QueryRow(ctx, `SELECT content FROM conversations.tasks WHERE scope=$1`, scope).Scan(&content))
		c.Eq("preserve", content, "migration leaves data for explicit operator repair")
		_, err = pool.Exec(ctx, `UPDATE conversations.tasks SET scope=('repaired.' || scope::text)::ltree WHERE scope=$1`, scope)
		c.NoError(err)
	}
	c.NoError(Migrate(ctx, pool))
	var count int
	c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.tasks WHERE content='preserve'`).Scan(&count))
	c.Eq(5, count)
}
