// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0100ChildActivePinLaunch(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(Migrate(ctx, pool))
	check := func(want bool) {
		var col, fk bool
		c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.columns
  WHERE table_schema='conversations' AND table_name='child' AND column_name='active_pin_launch_id'),
  EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='conversations.child'::regclass AND conname='child_active_pin_launch_fk')`).Scan(&col, &fk))
		c.Eq(want, col)
		c.Eq(want, fk)
	}
	check(true)
	down, err := os.ReadFile("migrations/0100_child_active_pin_launch.down.sql")
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	check(false)
}
