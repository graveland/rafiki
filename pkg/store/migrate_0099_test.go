// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0099PresetPinsContextWarned(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(Migrate(ctx, pool))
	const colSQL = `SELECT data_type, is_nullable FROM information_schema.columns
 WHERE table_schema = 'conversations' AND table_name = $1 AND column_name = $2`
	var typ, nullable string
	c.NoError(pool.QueryRow(ctx, colSQL, "presets", "pins").Scan(&typ, &nullable))
	c.Eq("jsonb", typ)
	c.Eq("YES", nullable)
	c.NoError(pool.QueryRow(ctx, colSQL, "child", "context_warned").Scan(&typ, &nullable))
	c.Eq("boolean", typ)
	c.Eq("NO", nullable)
	var warned bool
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at)
 VALUES ('c_context_warned_probe', 'fundi', 'idle', now()) RETURNING context_warned`).Scan(&warned))
	c.False(warned)
	down, err := os.ReadFile("migrations/0099_preset_pins_context_warned.down.sql")
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	for _, col := range [][2]string{{"presets", "pins"}, {"child", "context_warned"}} {
		var count int
		c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM (`+colSQL+`) AS cols`, col[0], col[1]).Scan(&count))
		c.Eq(0, count, "%s.%s removed", col[0], col[1])
	}
}
