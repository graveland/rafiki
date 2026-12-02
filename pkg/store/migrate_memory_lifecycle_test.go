// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMigrateMemoryLifecycle(t *testing.T) {
	ctx := t.Context()
	t.Run("fresh and constraints", func(t *testing.T) {
		a := assert.NewAborting(t)
		db := testPool(t)
		a.NoError(Migrate(ctx, db))
		var owner, other string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ('owner','owner') RETURNING id`).Scan(&owner))
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ('other','other') RETURNING id`).Scan(&other))
		check := func(constraint, query string, args ...any) {
			t.Helper()
			_, err := db.Exec(ctx, query, args...)
			var e *pgconn.PgError
			if !errors.As(err, &e) || e.ConstraintName != constraint {
				t.Fatalf("want %s, got %v", constraint, err)
			}
		}
		for _, path := range []string{"user.auto-load", "user.auto-load.deep", "projects.a.auto-load", "projects.a.auto-load.deep"} {
			check("memory_instruction_no_expiry", `INSERT INTO conversations.memory(owner_user_id,path,name,body,valid_until)
             VALUES ($1,$2,'expiry','instruction',now()+interval '1 day')`, owner, path)
		}
		_, err := db.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,valid_until) VALUES
        ($1,'user.auto-loader','expiry','ordinary',now()+interval '1 day'),($1,'User.auto-load','expiry','ordinary',now())`, owner)
		a.NoError(err)
		const proposal = `INSERT INTO conversations.memory(owner_user_id,path,name,body,pending_body,pending_by_kind,pending_at,review_generation) VALUES ($1,$2,'r','',$3,'child_agent',now(),nextval('conversations.memory_review_generation_seq')) RETURNING published,review_generation`
		var last int64
		for _, path := range []string{"user.auto-load", "user.auto-load.desc", "projects.a.auto-load", "projects.a.auto-load.desc", "User.auto-load", "projects.a.b.auto-load", "user.auto-loadx", "projects.auto-load"} {
			if recall.ClassifyKey(path, "r") != recall.KeyInstruction {
				check("memory_pending_class", proposal, owner, path, "draft")
				continue
			}
			var published bool
			var generation int64
			a.NoError(db.QueryRow(ctx, proposal, owner, path, "draft").Scan(&published, &generation))
			a.False(published)
			a.True(generation > last)
			last = generation
		}
		check("memory_pending_size", proposal, owner, "user.auto-load.cap", strings.Repeat("é", 8193))
		_, err = db.Exec(ctx, proposal, owner, "user.auto-load.cap", strings.Repeat("é", 8192))
		a.NoError(err)
		check("memory_unpublished_has_pending", proposal, owner, "user.auto-load.empty", "")
		const prefix = `INSERT INTO conversations.memory(owner_user_id,path,name,body,`
		check("memory_pending_metadata", prefix+`pending_body,pending_at,review_generation) VALUES($1,'user.auto-load','x','live','draft',now(),1)`, owner)
		check("memory_pending_metadata", prefix+`pending_by_child) VALUES($1,'user.auto-load','x','live','c-x')`, owner)
		check("memory_pending_metadata", prefix+`pending_body,pending_by_kind,pending_at,review_generation,deleted_at) VALUES($1,'user.auto-load','x','live','draft','child_agent',now(),1,now())`, owner)
		check("memory_review_generation", prefix+`pending_body,pending_by_kind,pending_at) VALUES($1,'user.auto-load','x','live','draft','top_level_agent',now())`, owner)
		check("memory_approved_metadata", prefix+`review_generation,approved_at) VALUES($1,'user.auto-load','x','live',1,now())`, owner)
		check("memory_delete_metadata", prefix+`deleted_at,deleted_by_user,delete_batch_id) VALUES($1,'ordinary','x','live',now(),$1,uuidv7())`, owner)
		check("memory_delete_metadata", prefix+`deleted_by_kind,deleted_by_user,delete_batch_id) VALUES($1,'ordinary','x','live','human',$1,uuidv7())`, owner)
		check("memory_pending_metadata", prefix+`pending_body,pending_by_kind,pending_by_child,pending_at,review_generation) VALUES($1,'user.auto-load','x','live','draft','top_level_agent','c-x',now(),1)`, owner)
		check("memory_approved_metadata", prefix+`approved_by_user) VALUES($1,'user.auto-load','x','live',$1)`, owner)
		const approval = prefix + `review_generation,approved_at,approved_by_user) VALUES($1,'user.auto-load','approved','live',1,now(),$2)`
		check("memory_approval_owner", approval, owner, other)
		_, err = db.Exec(ctx, approval, owner, owner)
		a.NoError(err)
		const tombstone = prefix + `deleted_at,deleted_by_kind,deleted_by_user,delete_batch_id) VALUES($1,'ordinary','x','live',now(),$2,$3,uuidv7())`
		check("memory_delete_metadata", tombstone, owner, "unrecognized", owner)
		check("memory_human_delete_owner", tombstone, owner, "human", other)
		for _, kind := range []string{"human", "system", "child_agent", "top_level_agent"} {
			actor := other
			if kind == "human" {
				actor = owner
			}
			_, err = db.Exec(ctx, tombstone, owner, kind, actor)
			a.NoError(err)
		}
		var destination string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES ($1,'ordinary','destination','live') RETURNING id`, owner).Scan(&destination))
		check("memory_delete_metadata", prefix+`deleted_at,moved_to_memory_id) VALUES($1,'ordinary','x','live',now(),$2)`, owner, destination)
		_, err = db.Exec(ctx, prefix+`deleted_at,moved_to_memory_id,deleted_by_kind,deleted_by_user,delete_batch_id) VALUES($1,'ordinary','source','live',now(),$2,'human',$1,uuidv7())`, owner, destination)
		a.NoError(err)
		for _, paths := range [][2]string{{"a", "a"}, {"a", "a.b"}, {"a.b", "a"}} {
			check("memory_rename_batch_disjoint", `INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination) VALUES($1,$2,$3)`, owner, paths[0], paths[1])
		}
		var batch string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination) VALUES($1,'a','b') RETURNING id`, owner).Scan(&batch))
		const member = `INSERT INTO conversations.memory_rename_member(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,post_move_generation) VALUES($1,$2,'task',uuidv7(),'a','b',2)`
		check("memory_rename_member_owner_user_id_batch_id_fkey", member, other, batch)
		const namedMember = `INSERT INTO conversations.memory_rename_member(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,post_move_generation,old_name,new_name) VALUES($1,$2,$3,uuidv7(),'a','b',2,$4,$5)`
		check("memory_rename_member_keys", namedMember, owner, batch, "memory", nil, nil)
		check("memory_rename_member_keys", namedMember, owner, batch, "task", "before", "after")
		_, err = db.Exec(ctx, namedMember, owner, batch, "memory", "before", "after")
		a.NoError(err)
		_, err = db.Exec(ctx, member, owner, batch)
		a.NoError(err)
		var rev, newRev int64
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.tasks(scope,handle,ordinal,content) VALUES('a','1',1,'old') RETURNING move_revision`).Scan(&rev))
		a.NoError(db.QueryRow(ctx, `UPDATE conversations.tasks SET content='new' WHERE scope='a' RETURNING move_revision`).Scan(&newRev))
		a.Eq(rev+1, newRev)
	})
	t.Run("upgrade refuses invalid legacy then preserves data and down is clean", func(t *testing.T) {
		a := assert.NewAborting(t)
		db := testPool(t)
		a.NoError(migrateTo(ctx, db, 83))
		var owner string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ('owner','owner') RETURNING id`).Scan(&owner))
		_, err := db.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,deleted_at) VALUES ($1,'ordinary','legacy','legacy body',now()),($1,'user.auto-load','empty','',NULL)`, owner)
		a.NoError(err)
		err = migrateTo(ctx, db, 84)
		a.Error(err)
		a.StrContains(err.Error(), "memory_unpublished_has_pending")
		var body string
		a.NoError(db.QueryRow(ctx, `SELECT body FROM conversations.memory WHERE name='empty'`).Scan(&body))
		a.Eq("", body)
		_, err = db.Exec(ctx, `UPDATE conversations.memory SET path='archive' WHERE name='empty'`)
		a.NoError(err)
		a.NoError(Migrate(ctx, db))
		var legacy bool
		a.NoError(db.QueryRow(ctx, `SELECT body, published AND deleted_at IS NOT NULL AND deleted_by_kind IS NULL AND deleted_by_user IS NULL AND delete_batch_id IS NULL AND review_generation=0 FROM conversations.memory WHERE name='legacy'`).Scan(&body, &legacy))
		a.True(legacy)
		a.Eq("legacy body", body)
		down, err := os.ReadFile("migrations/0084_memory_lifecycle.down.sql")
		a.NoError(err)
		_, err = db.Exec(ctx, string(down))
		a.NoError(err)
		var dropped bool
		a.NoError(db.QueryRow(ctx, `SELECT body, NOT (to_jsonb(m) ? 'published') FROM conversations.memory m WHERE name='legacy'`).Scan(&body, &dropped))
		a.True(dropped)
		a.Eq("legacy body", body)
		var renderIndexesRemoved bool
		a.NoError(db.QueryRow(ctx, `SELECT to_regclass('conversations.memory_render_directory') IS NULL AND to_regclass('conversations.tasks_render_directory') IS NULL AND to_regclass('conversations.memory_render_instruction_live') IS NULL AND to_regclass('conversations.memory_render_instruction_prospective') IS NULL AND to_regclass('conversations.memory_render_instruction_pending') IS NULL AND to_regclass('conversations.memory_render_background') IS NULL`).Scan(&renderIndexesRemoved))
		a.True(renderIndexesRemoved)
	})
	t.Run("upgrade rejects unexpected expiring instructions without conversion", func(t *testing.T) {
		for _, probe := range []struct {
			name    string
			deleted bool
			count   int
		}{
			{name: "live", count: 1}, {name: "tombstone", deleted: true, count: 2},
		} {
			t.Run(probe.name, func(t *testing.T) {
				a := assert.NewAborting(t)
				db := testPool(t)
				a.NoError(migrateTo(ctx, db, 83))
				var id string
				a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ('legacy-expiry','legacy-expiry') RETURNING id`).Scan(&id))
				_, err := db.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,valid_until,deleted_at)
                 SELECT $1,'projects.legacy.auto-load','legacy-'||i,'keep byte-for-byte','2030-01-01 00:00:00+00',
                   CASE WHEN $2::boolean THEN '2020-01-01 00:00:00+00'::timestamptz END FROM generate_series(1,$3) i`, id, probe.deleted, probe.count)
				a.NoError(err)
				err = migrateTo(ctx, db, 84)
				var pgErr *pgconn.PgError
				a.True(errors.As(err, &pgErr), "expected PostgreSQL preflight error: %v", err)
				a.Eq("23514", pgErr.Code)
				a.Eq("memory_instruction_no_expiry", pgErr.ConstraintName)
				a.StrContains(pgErr.Message, fmt.Sprintf("migration 0084 refused: %d incompatible legacy instruction row(s) carry valid_until (including tombstones)", probe.count))
				a.ErrorContains(err, "Stop all memory writers and renderers.")
				a.ErrorContains(err, "An operator must inspect and explicitly resolve the incompatible legacy rows before retrying.")
				a.ErrorContains(err, "does not convert, delete, or migrate those rows")
				var retained, unchanged int
				a.NoError(db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE body='keep byte-for-byte' AND path='projects.legacy.auto-load' AND
                   valid_until='2030-01-01 00:00:00+00'::timestamptz AND (deleted_at IS NOT NULL)=$2 AND NOT(to_jsonb(m)?'instruction_root'))
                 FROM conversations.memory m WHERE owner_user_id=$1`, id, probe.deleted).Scan(&retained, &unchanged))
				a.Eq(probe.count, retained)
				a.Eq(probe.count, unchanged)
			})
		}
	})
	t.Run("down refuses every recorded lifecycle state", func(t *testing.T) {
		a := assert.NewAborting(t)
		db := testPool(t)
		a.NoError(Migrate(ctx, db))
		var owner string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ('owner','owner') RETURNING id`).Scan(&owner))
		down, err := os.ReadFile("migrations/0084_memory_lifecycle.down.sql")
		a.NoError(err)
		for _, q := range []string{
			`INSERT INTO conversations.memory(owner_user_id,path,name,body,pending_body,pending_at,pending_by_kind,review_generation) VALUES ($1,'user.auto-load','r','','proposal',now(),'child_agent',nextval('conversations.memory_review_generation_seq'))`,
			`INSERT INTO conversations.memory(owner_user_id,path,name,body,review_generation) VALUES ($1,'user.auto-load','r','still live',nextval('conversations.memory_review_generation_seq'))`,
			`INSERT INTO conversations.memory(owner_user_id,path,name,body,deleted_at,deleted_by_user,deleted_by_kind,delete_batch_id) VALUES ($1,'ordinary','r','deleted',now(),$1,'human',uuidv7())`,
			`INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination,undone_at) VALUES ($1,'a','b',now())`,
		} {
			tx, err := db.Begin(ctx)
			a.NoError(err)
			_, err = tx.Exec(ctx, q, owner)
			a.NoError(err)
			_, err = tx.Exec(ctx, string(down))
			a.Error(err)
			a.StrContains(err.Error(), "refusing to discard")
			a.NoError(tx.Rollback(ctx))
		}
		var g1, g2 int64
		a.NoError(db.QueryRow(ctx, `SELECT nextval('conversations.memory_review_generation_seq'), nextval('conversations.memory_review_generation_seq')`).Scan(&g1, &g2))
		a.True(g2 > g1)
	})
}

func TestMigrateMemoryLifecycleDownPSQLAutocommit(t *testing.T) {
	a := assert.NewAborting(t)
	ctx := t.Context()
	db := testPool(t)
	a.NoError(Migrate(ctx, db))
	var owner string
	a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ('owner','owner') RETURNING id`).Scan(&owner))
	_, err := db.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,pending_body,pending_at,pending_by_kind,review_generation)
    VALUES ($1,'user.auto-load','r','live','proposal',now(),'child_agent',nextval('conversations.memory_review_generation_seq'))`, owner)
	a.NoError(err)
	down, err := os.ReadFile("migrations/0084_memory_lifecycle.down.sql")
	a.NoError(err)
	cfg := db.Config().ConnConfig
	// Use the scratch database selected by testPool, not the DSN's seed DB.
	// Keep credentials off argv and disable psqlrc, which could set ON_ERROR_STOP.
	cmd := exec.CommandContext(ctx, "psql", "-Xw", "-v", "ON_ERROR_STOP=off", "-v", "AUTOCOMMIT=on", "-f", "-")
	cmd.Env = append(cmd.Environ(), "PGHOST="+cfg.Host, "PGHOSTADDR=", "PGPORT="+strconv.Itoa(int(cfg.Port)),
		"PGUSER="+cfg.User, "PGDATABASE="+cfg.Database, "PGPASSWORD="+cfg.Password)
	cmd.Stdin = strings.NewReader(string(down) + "\n\\echo psql-continued-after-error\n")
	out, err := cmd.CombinedOutput()
	a.NoError(err, "%s", out)
	a.StrContains(string(out), "refusing to discard")
	a.StrContains(string(out), "psql-continued-after-error")
	var body, pending string
	var generation int64
	a.NoError(db.QueryRow(ctx, `SELECT body, pending_body, review_generation FROM conversations.memory WHERE owner_user_id=$1 AND name='r'`, owner).Scan(&body, &pending, &generation))
	a.Eq("live", body)
	a.Eq("proposal", pending)
	a.Eq(int64(1), generation)
	var intact bool
	a.NoError(db.QueryRow(ctx, `SELECT to_regclass('conversations.memory_rename_member') IS NOT NULL AND to_regclass('conversations.memory_owner_delete_batch_idx') IS NOT NULL AND to_regclass('conversations.memory_review_generation_seq') IS NOT NULL AND to_regprocedure('conversations.task_move_revision()') IS NOT NULL AND to_regclass('conversations.memory_render_directory') IS NOT NULL AND to_regclass('conversations.tasks_render_directory') IS NOT NULL AND to_regclass('conversations.memory_render_instruction_live') IS NOT NULL AND to_regclass('conversations.memory_render_instruction_prospective') IS NOT NULL AND to_regclass('conversations.memory_render_instruction_pending') IS NOT NULL AND to_regclass('conversations.memory_render_background') IS NOT NULL`).Scan(&intact))
	a.True(intact)
}
