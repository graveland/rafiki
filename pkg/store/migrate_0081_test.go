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

func TestMigrate0081RefusesSharedMemoryIncludingTombstones(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	c.NoError(migrateTo(ctx, pool, 80))
	var owner string
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.users (username, token_sha256) VALUES ('owner', 'owner') RETURNING id::text`).Scan(&owner))
	for _, tc := range []struct {
		path    string
		deleted bool
	}{
		{"shared", false},
		{"shared.nested", true},
	} {
		var id string
		c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.memory (owner_user_id, path, name, body, deleted_at)
			VALUES ($1, $2, 'keep', 'preserve', CASE WHEN $3::bool THEN now() END) RETURNING id::text`, owner, tc.path, tc.deleted).Scan(&id))
		err := migrateTo(ctx, pool, 81)
		c.Error(err)
		c.StrContains(err.Error(), "memory rows (including tombstones) exist at or below reserved path shared")
		var count int
		c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM `+migrationsTable+` WHERE version=81`).Scan(&count))
		c.Eq(0, count, "refused migration not recorded")
		var path, body string
		var deleted bool
		c.NoError(pool.QueryRow(ctx, `SELECT path::text, body, deleted_at IS NOT NULL FROM conversations.memory WHERE id=$1`, id).Scan(&path, &body, &deleted))
		c.Eq(tc.path, path)
		c.Eq("preserve", body)
		c.Eq(tc.deleted, deleted)
		_, err = pool.Exec(ctx, `UPDATE conversations.memory SET path=('repaired.' || path::text)::ltree WHERE id=$1`, id)
		c.NoError(err)
	}
	c.NoError(Migrate(ctx, pool))
	var live, deleted int
	c.NoError(pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE deleted_at IS NULL), count(*) FILTER (WHERE deleted_at IS NOT NULL)
		FROM conversations.memory WHERE owner_user_id=$1 AND body='preserve' AND path <@ 'repaired.shared'`, owner).Scan(&live, &deleted))
	c.Eq(1, live)
	c.Eq(1, deleted)
}
