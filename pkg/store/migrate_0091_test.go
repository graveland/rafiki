// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
)

func TestMigrate0091PreservesActiveCheckpointAndBoundsChildCeiling(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	ck.NoError(migrateTo(ctx, pool, 90))
	_, err := pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
 VALUES ('z', 10, 'child_closed', '{}');
 UPDATE conversations.event_retention_cursor SET generation=1, started_at=now(),
 last_child_id='z', last_ordinal=3, end_child_id='z', end_ordinal=10 WHERE singleton`)
	ck.NoError(err)
	ck.NoError(Migrate(ctx, pool))
	var ok bool
	ck.NoError(pool.QueryRow(ctx, `SELECT generation=1 AND started_at IS NOT NULL AND last_child_id='z'
 AND last_ordinal=3 AND end_child_id='z' AND end_ordinal=10 AND child_ceiling IS NULL
 FROM conversations.event_retention_cursor WHERE singleton`).Scan(&ok))
	ck.True(ok)
	for _, sql := range []string{
		`SET child_ceiling=2`,
		`SET child_ceiling=11`,
		`SET child_ceiling=9, started_at=NULL`,
	} {
		_, err = pool.Exec(ctx, `UPDATE conversations.event_retention_cursor `+sql)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.ConstraintName != "event_retention_child_ceiling" {
			t.Fatalf("invalid ceiling not refused by CHECK: %v", err)
		}
	}
	_, err = pool.Exec(ctx, `UPDATE conversations.event_retention_cursor SET child_ceiling=9`)
	ck.NoError(err)
	ck.NoError(Migrate(ctx, pool))
	ck.NoError(pool.QueryRow(ctx, `SELECT child_ceiling=9 FROM conversations.event_retention_cursor`).Scan(&ok))
	ck.True(ok)
	down, err := os.ReadFile("migrations/0091_event_retention_child_ceiling.down.sql")
	ck.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	ck.NoError(err)
	ck.NoError(pool.QueryRow(ctx, `SELECT to_regclass('conversations.event_log_retention_witness_idx') IS NULL
 AND to_regclass('conversations.event_log_retention_close_idx') IS NULL
 AND EXISTS (SELECT 1 FROM conversations.event_log WHERE child_id='z' AND ordinal=10)
 AND EXISTS (SELECT 1 FROM conversations.event_retention_cursor WHERE started_at IS NOT NULL AND last_ordinal=3)`).Scan(&ok))
	ck.True(ok)
}
