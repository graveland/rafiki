// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0099AgentContextStorage(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(migrateTo(ctx, pool, 99))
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
	down, err := os.ReadFile("migrations/0099_agent_context_storage.down.sql")
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	check(false)
}
