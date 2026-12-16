// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0097ChildPins(t *testing.T) {
	testContextRelations(t, 97, "0097_child_pins", "child_pin", "child_pin_live")
}

func testContextRelations(t *testing.T, version int, name string, relations ...string) {
	t.Helper()
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(migrateTo(ctx, pool, version))
	check := func(want bool) {
		for _, rel := range relations {
			var exists bool
			c.NoError(pool.QueryRow(ctx, `SELECT to_regclass('conversations.' || $1) IS NOT NULL`, rel).Scan(&exists))
			c.Eq(want, exists, "conversations.%s existence", rel)
		}
	}
	check(true)
	down, err := os.ReadFile("migrations/" + name + ".down.sql")
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	check(false)
}
