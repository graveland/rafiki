// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
)

func memory0085Fixture(t *testing.T) (*pgxpool.Pool, string) {
	a := assert.NewAborting(t)
	db := testPool(t)
	a.NoError(migrateTo(t.Context(), db, 85))
	var owner string
	token := uuid.NewString()
	a.NoError(db.QueryRow(t.Context(), `INSERT INTO conversations.users(username,token_sha256) VALUES($1,$1) RETURNING id`, token).Scan(&owner))
	return db, owner
}

func TestMigrate0086(t *testing.T) {
	a := assert.NewAborting(t)
	ctx := t.Context()
	db, owner := memory0085Fixture(t)
	rows := []struct {
		parent, leaf, root string
		dead               bool
	}{
		{"p.x", "a", "", false}, {"user.auto-load", "r", "user.auto-load", false},
		{"projects.s.auto-load", "r", "projects.s.auto-load", false}, {"projects.s", "identity", "", false},
		{"l.tasks.2", "n", "", false}, {"p.x", "a", "", true}, {"user.AUTO-LOAD", "r", "", false},
	}
	ids := make([]string, len(rows))
	for i, v := range rows {
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,deleted_at)
            VALUES($1,$2,$3,'body',CASE WHEN $4 THEN now() END) RETURNING id`, owner, v.parent, v.leaf, v.dead).Scan(&ids[i]))
	}
	var batch string
	a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination) VALUES($1,'q','p') RETURNING id`, owner).Scan(&batch))
	_, err := db.Exec(ctx, `INSERT INTO conversations.memory_rename_member(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,old_name,new_name,post_move_generation)
        VALUES($1,$2,'memory',$3,'q.x','p.x','a','a',2)`, owner, batch, ids[0])
	a.NoError(err)
	_, err = db.Exec(ctx, `INSERT INTO conversations.memory_rename_member(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,post_move_generation)
        VALUES($1,$2,'task',$3,'projects.s','p',2)`, owner, batch, uuid.NewString())
	a.NoError(err)
	checkTaskScopes := func(q interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}) {
		var old, new string
		a.NoError(q.QueryRow(ctx, `SELECT old_path::text,new_path::text FROM conversations.memory_rename_member
            WHERE owner_user_id=$1 AND batch_id=$2 AND member_kind='task'`, owner, batch).Scan(&old, &new))
		a.Eq("projects.s", old)
		a.Eq("p", new)
	}
	checkUp := func() {
		for i, v := range rows {
			var key, root string
			var dead, anchor bool
			a.NoError(db.QueryRow(ctx, `SELECT path::text,coalesce(instruction_root::text,''),deleted_at IS NOT NULL,path ~ 'projects.*{1}.identity'
                FROM conversations.memory WHERE id=$1`, ids[i]).Scan(&key, &root, &dead, &anchor))
			a.Eq(v.parent+"."+v.leaf, key)
			a.Eq(v.root, root)
			a.Eq(v.dead, dead)
			a.Eq(v.leaf == "identity", anchor)
		}
		var count int
		var old, new string
		a.NoError(db.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema='conversations' AND
             ((table_name='memory' AND column_name='name') OR (table_name='memory_rename_member' AND column_name IN ('old_name','new_name')))`).Scan(&count))
		a.Eq(0, count)
		a.NoError(db.QueryRow(ctx, `SELECT old_path::text,new_path::text FROM conversations.memory_rename_member WHERE owner_user_id=$1 AND batch_id=$2 AND member_kind='memory'`, owner, batch).Scan(&old, &new))
		a.Eq("q.x.a", old)
		a.Eq("p.x.a", new)
		checkTaskScopes(db)
	}
	a.NoError(Migrate(ctx, db))
	checkUp()
	const insert = `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES($1,$2,'body')`
	for _, key := range []string{"", "user", "projects.s", "child.c_x", "x.auto-load", "user.auto-load", "projects.s.auto-load"} {
		_, err := db.Exec(ctx, insert, owner, key)
		pg := a.ErrorAs[*pgconn.PgError](err)
		a.Eq("23514", pg.Code)
		a.Eq("memory_key_shape", pg.ConstraintName, key)
	}
	_, err = db.Exec(ctx, insert, owner, "projects.s.y")
	a.NoError(err)
	_, err = db.Exec(ctx, insert, owner, "p.x.a")
	a.Eq("memory_live_key", a.ErrorAs[*pgconn.PgError](err).ConstraintName)
	const propose = `UPDATE conversations.memory SET pending_body='draft',pending_by_kind='child_agent',pending_at=now(),review_generation=1 WHERE id=$1`
	_, err = db.Exec(ctx, propose, ids[6])
	a.Eq("memory_pending_class", a.ErrorAs[*pgconn.PgError](err).ConstraintName)
	_, err = db.Exec(ctx, propose, ids[1])
	a.NoError(err)
	down, err := os.ReadFile("migrations/0086_memory_single_ltree_path.down.sql")
	a.NoError(err)
	up, err := os.ReadFile("migrations/0086_memory_single_ltree_path.up.sql")
	a.NoError(err)
	tx, err := db.Begin(ctx)
	a.NoError(err)
	defer func() {
		if err := tx.Rollback(ctx); !errors.Is(err, pgx.ErrTxClosed) {
			a.NoError(err)
		}
	}()
	_, err = tx.Exec(ctx, string(down))
	a.NoError(err)
	for i, v := range rows {
		var parent, leaf string
		a.NoError(tx.QueryRow(ctx, `SELECT path::text,name FROM conversations.memory WHERE id=$1`, ids[i]).Scan(&parent, &leaf))
		a.Eq(v.parent, parent)
		a.Eq(v.leaf, leaf)
	}
	checkTaskScopes(tx)
	_, err = tx.Exec(ctx, string(up))
	a.NoError(err)
	a.NoError(tx.Commit(ctx))
	checkUp()
}

func TestMigrate0086RefusesUnmigratableNames(t *testing.T) {
	check0086Refusal(t, []string{"a.b", "has space"}, "Invalid name rows: 2; live collision rows: 0; invalid namespace rows: 0.")
}

func TestMigrate0086RefusesRootOnlyInstructionRow(t *testing.T) {
	check0086Refusal(t, []string{"auto-load"}, "Invalid name rows: 0; live collision rows: 0; invalid namespace rows: 1.")
}

func TestMigrate0086RefusesInvalidRenameMemberKeys(t *testing.T) {
	for _, tc := range []struct{ name, oldPath, oldName, newPath, newName, counts string }{
		{"old_name", "q.x", "a.b", "p.x", "valid", "Invalid name rows: 1; live collision rows: 0; invalid namespace rows: 0."},
		{"new_name", "q.x", "valid", "p.x", "a.b", "Invalid name rows: 1; live collision rows: 0; invalid namespace rows: 0."},
		{"old_namespace", "projects", "x", "notes", "x", "Invalid name rows: 0; live collision rows: 0; invalid namespace rows: 1."},
		{"new_namespace", "notes", "x", "projects", "x", "Invalid name rows: 0; live collision rows: 0; invalid namespace rows: 1."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			ctx := t.Context()
			db, owner := memory0085Fixture(t)
			var batch, member string
			// Keep the live key valid even if an audit endpoint is not writable.
			a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body)
				VALUES($1,'notes','x','body') RETURNING id`, owner).Scan(&member))
			a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination)
				VALUES($1,$2,$3) RETURNING id`, owner, tc.oldPath, tc.newPath).Scan(&batch))
			_, err := db.Exec(ctx, `INSERT INTO conversations.memory_rename_member
				(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,old_name,new_name,post_move_generation)
				VALUES($1,$2,'memory',$3,$4,$5,$6,$7,2)`, owner, batch, member, tc.oldPath, tc.newPath, tc.oldName, tc.newName)
			a.NoError(err)
			beforeMemory, beforeAudit := memory0086RowState(t, db, owner, member, batch)
			assert0086Refusal(t, Migrate(ctx, db), tc.counts)
			afterMemory, afterAudit := memory0086RowState(t, db, owner, member, batch)
			a.Eq(beforeMemory, afterMemory)
			a.Eq(beforeAudit, afterAudit)
		})
	}
}

func TestMigrate0086DownRefusesEmptyRenameMemberParent(t *testing.T) {
	for _, tc := range []struct{ name, oldPath, newPath string }{
		{"old_path", "z", "notes.x"},
		{"new_path", "notes.x", "z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			ctx := t.Context()
			db, owner := memory0085Fixture(t)
			a.NoError(Migrate(ctx, db))
			var batch, member string
			a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body)
				VALUES($1,'notes.x','body') RETURNING id`, owner).Scan(&member))
			a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination)
				VALUES($1,'q','notes') RETURNING id`, owner).Scan(&batch))
			_, err := db.Exec(ctx, `INSERT INTO conversations.memory_rename_member
				(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,post_move_generation)
				VALUES($1,$2,'memory',$3,$4,$5,2)`, owner, batch, member, tc.oldPath, tc.newPath)
			a.NoError(err)
			beforeMemory, beforeAudit := memory0086RowState(t, db, owner, member, batch)
			down, err := os.ReadFile("migrations/0086_memory_single_ltree_path.down.sql")
			a.NoError(err)
			tx, err := db.Begin(ctx)
			a.NoError(err)
			defer func() {
				if err := tx.Rollback(ctx); !errors.Is(err, pgx.ErrTxClosed) {
					a.NoError(err)
				}
			}()
			_, err = tx.Exec(ctx, string(down))
			pg := a.ErrorAs[*pgconn.PgError](err)
			a.Eq("P0001", pg.Code)
			a.Eq("migration 0086 down refused: split key has an empty parent", pg.Message)
			a.NoError(tx.Rollback(ctx))
			afterMemory, afterAudit := memory0086RowState(t, db, owner, member, batch)
			a.Eq(beforeMemory, afterMemory)
			a.Eq(beforeAudit, afterAudit)
		})
	}
}

func memory0086RowState(t *testing.T, db *pgxpool.Pool, owner, member, batch string) (memory, audit string) {
	t.Helper()
	a := assert.NewAborting(t)
	a.NoError(db.QueryRow(t.Context(), `SELECT to_jsonb(m)::text, to_jsonb(r)::text
		FROM conversations.memory m JOIN conversations.memory_rename_member r
		ON r.owner_user_id=m.owner_user_id AND r.member_id=m.id
		WHERE m.owner_user_id=$1 AND m.id=$2 AND r.batch_id=$3`, owner, member, batch).Scan(&memory, &audit))
	return memory, audit
}

func check0086Refusal(t *testing.T, names []string, counts string) {
	a := assert.NewAborting(t)
	ctx := t.Context()
	db, owner := memory0085Fixture(t)
	for _, name := range names {
		_, err := db.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,deleted_at) VALUES($1,'x',$2,'body',now())`, owner, name)
		a.NoError(err)
	}
	assert0086Refusal(t, Migrate(ctx, db), counts)
	for _, name := range names {
		var key string
		a.NoError(db.QueryRow(ctx, `SELECT path::text FROM conversations.memory WHERE owner_user_id=$1 AND name=$2`, owner, name).Scan(&key))
		a.Eq("x", key)
	}
}

func assert0086Refusal(t *testing.T, err error, counts string) {
	t.Helper()
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		t.Fatalf("expected migration refusal, got %v", err)
	}
	want := "migration 0086 refused: stop all memory writers and renderers; an operator must rename or delete the offending memory rows (including tombstones) or correct their rename audit rows before retrying. No rows were changed. "
	if pg.Message != want+counts {
		t.Fatalf("unexpected refusal: %s", pg.Message)
	}
}

func TestStrictInstructionLquery(t *testing.T) {
	db := testPool(t)
	ctx := t.Context()
	a := assert.NewAborting(t)
	a.NoError(Migrate(ctx, db))
	for _, root := range []string{"projects.slug.auto-load", "user.auto-load"} {
		pattern := strings.Replace(root, ".slug.", ".*{1}.", 1)
		for _, v := range []struct {
			key, query string
			want       bool
		}{{root, pattern + ".*", true}, {root, pattern + ".*{1,}", false}, {root + ".x", pattern + ".*{1,}", true}, {strings.ToUpper(root) + ".x", pattern + ".*{1,}", false}} {
			var got bool
			a.NoError(db.QueryRow(ctx, `SELECT $1::ltree ~ $2::lquery`, v.key, v.query).Scan(&got))
			a.Eq(v.want, got, v.key)
		}
	}
}
