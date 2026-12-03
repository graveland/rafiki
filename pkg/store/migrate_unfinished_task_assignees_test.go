// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
)

func TestMigrateUnfinishedTaskAssignees0085(t *testing.T) {
	const index = `conversations.tasks_unfinished_assignee_idx`
	assertIndex := func(t *testing.T, db *pgxpool.Pool) {
		t.Helper()
		a := assert.NewAborting(t)
		var predicate, key, method string
		var correctTable, valid bool
		a.NoError(db.QueryRow(t.Context(), `SELECT pg_get_expr(i.indpred,i.indrelid),pg_get_indexdef(i.indexrelid,1,true),am.amname,
   i.indrelid='conversations.tasks'::regclass,i.indisvalid AND i.indnkeyatts=1 AND i.indnatts=1 AND NOT i.indisunique
   FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam WHERE i.indexrelid=$1::regclass`, index).Scan(&predicate, &key, &method, &correctTable, &valid))
		a.Eq("((assignee IS NOT NULL) AND (status = ANY (ARRAY['pending'::text, 'in_progress'::text, 'blocked'::text])))", predicate)
		a.Eq("assignee", key)
		a.Eq("btree", method)
		a.True(correctTable && valid)
	}
	t.Run("fresh", func(t *testing.T) {
		db := testPool(t)
		assert.NewAborting(t).NoError(Migrate(t.Context(), db))
		assertIndex(t, db)
	})
	t.Run("up down up preserves all task rows", func(t *testing.T) {
		a := assert.NewAborting(t)
		ctx := t.Context()
		db := testPool(t)
		a.NoError(migrateTo(ctx, db, 84))
		_, err := db.Exec(ctx, `INSERT INTO conversations.tasks(scope,handle,ordinal,content,assignee,status,drop_reason)
   SELECT 'a', i::text::ltree, i, 'fixture '||i, CASE WHEN i <= 7 THEN 'c-fixture' END, status, CASE WHEN status='dropped' THEN 'fixture' END
   FROM unnest(ARRAY['pending','in_progress','blocked','completed','failed','orphaned','dropped','pending']) WITH ORDINALITY AS s(status,i)`)
		a.NoError(err)
		rows := func() string {
			var s string
			a.NoError(db.QueryRow(ctx, `SELECT jsonb_agg(to_jsonb(t) ORDER BY id)::text FROM conversations.tasks t`).Scan(&s))
			return s
		}
		absent := func() {
			var gone bool
			a.NoError(db.QueryRow(ctx, `SELECT to_regclass($1) IS NULL`, index).Scan(&gone))
			a.True(gone)
		}
		before := rows()
		absent()
		a.NoError(migrateTo(ctx, db, 85))
		assertIndex(t, db)
		a.Eq(before, rows())
		down, err := os.ReadFile("migrations/0085_unfinished_task_assignees.down.sql")
		a.NoError(err)
		tx, err := db.Begin(ctx)
		a.NoError(err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, string(down))
		a.NoError(err)
		_, err = tx.Exec(ctx, `DELETE FROM public.rafiki_schema_migrations WHERE version=85`)
		a.NoError(err)
		a.NoError(tx.Commit(ctx))
		absent()
		a.Eq(before, rows())
		a.NoError(migrateTo(ctx, db, 85))
		assertIndex(t, db)
		a.Eq(before, rows())
	})
}
