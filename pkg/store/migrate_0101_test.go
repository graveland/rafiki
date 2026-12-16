// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
)

func TestMigrate0101ChildActivePinLaunch(t *testing.T) {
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
	down, err := os.ReadFile("migrations/0101_child_active_pin_launch.down.sql")
	c.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	c.NoError(err)
	check(false)
}

func TestMigrate0101PreservesUpgradeDataAndEnforcesCompositeFK(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	ctx := t.Context()
	c.NoError(migrateTo(ctx, pool, 99))
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id,kind,daemon_id,status,spawned_at,context_warned)
 VALUES ('child','fundi','owner','idle',now(),true), ('other','claude','owner','idle',now(),false);
 INSERT INTO conversations.child_pin (id,child_id,source,kind,body) VALUES ('pin','child','agent','text','verbatim');
 INSERT INTO conversations.child_compaction (id,child_id,daemon_id,child_kind,phase,handover,handover_source)
 VALUES ('failed','child','owner','fundi','failed','kept failed','text'), ('done','child','owner','fundi','done','kept terminal','text');`)
	c.NoError(err)
	c.NoError(migrateTo(ctx, pool, 100))
	const snap = `{"version":1,"operator":"","agent":"","entries":null,"over_budget":null}`
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child_pin_launch VALUES ('child','mine',$1::jsonb),('other','foreign',$1::jsonb)`, snap)
	c.NoError(err)
	c.NoError(migrateTo(ctx, pool, 101))
	var preserved bool
	c.NoError(pool.QueryRow(ctx, `SELECT
 EXISTS (SELECT 1 FROM conversations.child WHERE child_id='child' AND context_warned AND active_pin_launch_id IS NULL)
 AND EXISTS (SELECT 1 FROM conversations.child_pin WHERE id='pin' AND body='verbatim' AND source='agent')
 AND EXISTS (SELECT 1 FROM conversations.child_compaction WHERE id='failed' AND phase='failed' AND handover='kept failed')
 AND EXISTS (SELECT 1 FROM conversations.child_compaction WHERE id='done' AND phase='done' AND handover='kept terminal')
 AND EXISTS (SELECT 1 FROM conversations.child_pin_launch WHERE child_id='child' AND launch_id='mine' AND snapshot=$1::jsonb)
 AND EXISTS (SELECT 1 FROM pg_constraint WHERE conname='child_active_pin_launch_fk' AND conrelid='conversations.child'::regclass AND convalidated)`, snap).Scan(&preserved))
	c.True(preserved)
	for _, id := range []string{"absent", "foreign"} {
		_, err = pool.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id=$1 WHERE child_id='child'`, id)
		var pgErr *pgconn.PgError
		c.True(errors.As(err, &pgErr), "%v", err)
		c.Eq("23503", pgErr.Code)
		c.Eq("child_active_pin_launch_fk", pgErr.ConstraintName)
	}
	_, err = pool.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id='mine' WHERE child_id='child'`)
	c.NoError(err)
	_, err = pool.Exec(ctx, `DELETE FROM conversations.child_pin_launch WHERE child_id='child' AND launch_id='mine'`)
	var pgErr *pgconn.PgError
	c.True(errors.As(err, &pgErr), "%v", err)
	c.Eq("23503", pgErr.Code)
}
