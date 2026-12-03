// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestMemoryRenameAndRestoreTaskNotesStayRooted(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner, foreign := insertUser(t, p, "owner"), insertUser(t, p, "foreign")
	human := humanMemoryContext(t.Context(), owner)
	agent := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	db := tasksdb.NewPostgresStore(p)
	ledger := func(o, scope string) tasks.Ledger { return tasks.Ledger{OwnerUserID: o, Scope: scope} }
	add := func(o, scope, parent, alias string) tasks.Task {
		rows, err := db.Add(human, ledger(o, scope), parent, []tasks.NewTask{{Name: alias, Content: "task"}})
		c.NoError(err)
		return rows[0]
	}
	const source = "projects.a.nested"
	add(owner, source, "", "parent")
	nested := add(owner, source, "parent", "mutable-alias")
	add(owner, "projects.b", "", "another")
	add(foreign, "projects.foreign", "", "foreign-alias")
	put := func(path, name string) recall.Memory {
		m, err := s.PutMemory(human, owner, recall.Memory{Path: path + "." + name, Body: "note"}, recall.PutOpts{})
		c.NoError(err)
		return m
	}
	note := put(source+".tasks."+nested.Handle, "resolution")
	dead := put(note.Path, "deleted-before-move")
	c.NoError(s.DeleteMemory(human, owner, dead.Path))
	for _, pair := range [][2]string{{note.Path, "projects.b.tasks.1"}, {source + ".tasks", "projects.b.notes"}, {"projects.a.nested", "projects.b.tasks.1.extra"}} {
		r, ch, err := s.MoveMemoryTreeLifecycle(agent, recall.MoveMemoryTreeSpec{Source: pair[0], Destination: pair[1]})
		c.ErrorIs(err, recall.ErrLifecycleConflict)
		c.Eq(int64(0), r.Memories)
		c.Len(ch, 0)
	}
	for _, pair := range [][2]string{{"child", "project"}, {"child.c_child.tasks.1", "project"}, {source, "child.c_child"}} {
		_, ch, err := s.MoveMemoryTreeLifecycle(human, recall.MoveMemoryTreeSpec{Source: pair[0], Destination: pair[1]})
		c.ErrorIs(err, recall.ErrProtectedMemory)
		c.Len(ch, 0)
	}
	r, _, err := s.MoveMemoryTreeLifecycle(human, recall.MoveMemoryTreeSpec{Source: "projects.a", Destination: "projects.c"})
	c.NoError(err)
	c.Eq(int64(2), r.Tasks)
	c.Eq(int64(1), r.Memories)
	moved, err := s.GetMemory(human, owner, "projects.c.nested.tasks."+nested.Handle+"."+recall.Leaf(note.Path))
	c.NoError(err)
	c.Eq(note.ID, moved.ID)
	got, err := db.List(human, tasks.ListFilter{Ledger: new(ledger(owner, "projects.c.nested"))})
	c.NoError(err)
	c.Eq(nested.ID, got[1].ID)
	// A numeric handle owned only by someone else, or a missing nested
	// handle, never resolves or falls back to a parent task.
	// Even recreating the old ledger with the same hierarchical handle
	// cannot give this tombstone to a different task.
	add(owner, source, "", "replacement-parent")
	replacement := add(owner, source, "replacement-parent", "replacement-child")
	c.Eq(nested.Handle, replacement.Handle)
	c.True(nested.ID != replacement.ID)
	targets := []recall.Memory{dead}
	for _, path := range []string{"projects.foreign.tasks.1", "projects.c.nested.tasks.1.999"} {
		m := put(path, "orphan")
		c.NoError(s.DeleteMemory(human, owner, m.Path))
		targets = append(targets, m)
	}
	for _, m := range targets {
		r, ch, err := s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: m.ID})
		c.NoError(err)
		c.Len(ch, 0)
		c.Len(r.Conflicts, 1)
		c.Eq(recall.MemoryConflict{Kind: recall.ConflictIneligible, ID: m.ID, MemoryKey: recall.MemoryKey{Path: m.Path}}, r.Conflicts[0])
	}
	r, ch, err := s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: dead.ID, RestoreAs: &recall.MemoryKey{Path: "projects.b.tasks.1.stolen"}})
	c.NoError(err)
	c.Len(ch, 0)
	c.Len(r.Conflicts, 1)
	c.Eq(recall.ConflictIneligible, r.Conflicts[0].Kind)
	c.NoError(s.DeleteMemory(human, owner, moved.Path))
	r, ch, err = s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: moved.ID, RestoreAs: &recall.MemoryKey{Path: "ordinary.detached"}})
	c.NoError(err)
	c.Len(ch, 0)
	c.Len(r.Conflicts, 1)
	c.Eq(recall.ConflictIneligible, r.Conflicts[0].Kind)
	r, ch, err = s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: moved.ID, RestoreAs: &recall.MemoryKey{Path: moved.Path + "." + "new-name"}})
	c.NoError(err)
	c.Len(ch, 1)
	c.Eq(int64(1), r.Memories)
}

func TestMemoryLifecycleOrdinaryTasksLabelAndUnrootedNotes(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	o, foreign := insertUser(t, p, "owner"), insertUser(t, p, "foreign")
	ctx := humanMemoryContext(t.Context(), o)
	db := tasksdb.NewPostgresStore(p)
	put := func(path string) recall.Memory {
		m, err := s.PutMemory(ctx, o, recall.Memory{Path: path + "." + "note", Body: "unchanged"}, recall.PutOpts{})
		c.NoError(err)
		return m
	}
	_, _, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: "notes.tasks", Destination: "archive.tasks"})
	c.ErrorIs(err, recall.ErrLifecycleConflict)
	for _, suffix := range []string{"ideas", "0", "01", "ideas.5"} {
		ordinary := put("notes.tasks." + suffix)
		c.NoError(s.DeleteMemory(ctx, o, ordinary.Path))
		restore, ch, err := s.RestoreMemoryLifecycle(ctx, recall.RestoreMemorySpec{ID: ordinary.ID})
		c.NoError(err)
		c.Eq(int64(1), restore.Memories)
		c.Len(ch, 1)
		move, ch, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: "notes.tasks." + suffix, Destination: "archive.tasks." + suffix})
		c.NoError(err)
		c.Eq(int64(1), move.Memories)
		c.Len(ch, 2)
		live, err := s.GetMemory(ctx, o, "archive.tasks."+suffix+"."+recall.Leaf(ordinary.Path))
		c.NoError(err)
		c.Eq(ordinary.ID, live.ID)
	}

	for _, tc := range []struct{ name, path, scope, owner string }{
		{"foreign", "projects.foreign.tasks.1", "projects.foreign", foreign},
		{"missing", "projects.missing.tasks.1.999", "projects.missing", o},
		{"nested-label", "projects.nested.tasks.5.tasks.ideas", "projects.nested", o},
		{"reused", "projects.reused.tasks.1", "projects.reused", o},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			note := put(tc.path)
			second := put(tc.path + ".extra")
			if second.ID < note.ID {
				note = second // the receipt intentionally caps unrooted notes at the first UUID
			}
			// The task is either foreign, is not the requested exact handle,
			// or was allocated after the note (e.g. the prior task moved away).
			_, err := db.Add(ctx, tasks.Ledger{OwnerUserID: tc.owner, Scope: tc.scope}, "", []tasks.NewTask{{Name: "task", Content: "task"}})
			ck.NoError(err)
			snapshot := func() string {
				var state string
				ck.NoError(p.QueryRow(ctx, `SELECT jsonb_build_array(
				(SELECT jsonb_agg(to_jsonb(m) ORDER BY id) FROM conversations.memory m),
				(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM conversations.tasks t),
				(SELECT jsonb_agg(to_jsonb(b) ORDER BY id) FROM conversations.memory_rename_batch b),
				(SELECT count(*) FROM conversations.memory_rename_member))::text`).Scan(&state))
				return state
			}
			before := snapshot()
			res, ch, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: tc.scope, Destination: tc.scope + "-new"})
			ck.NoError(err)
			ck.Len(ch, 0)
			ck.Eq("", res.BatchID)
			ck.Eq(int64(0), res.Memories)
			ck.Len(res.Conflicts, 1)
			ck.Eq(recall.MemoryConflict{Kind: recall.ConflictIneligible, ID: note.ID, MemoryKey: recall.MemoryKey{Path: note.Path}}, res.Conflicts[0])
			ck.Eq(before, snapshot())
		})
	}
}

func TestMemoryRenameAgentRefusalsAndHumanPending(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	human := humanMemoryContext(t.Context(), owner)
	agent := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	for _, tc := range []struct {
		source, dest string
		lift         bool
		err          error
	}{
		{"projects.a", "projects.b.deep", false, recall.ErrProtectedMemory}, {"projects.a.deep", "projects.b", false, recall.ErrProtectedMemory},
		{"user", "projects.b.deep", false, recall.ErrProtectedMemory}, {"projects.a.deep", "notes", false, recall.ErrProtectedMemory},
		{"projects.a.auto-load", "projects.b.deep", false, recall.ErrProtectedMemory}, {"projects.a.deep", "projects.b.auto-load.empty", false, recall.ErrProtectedMemory},
		{"projects.a.deep", "user.auto-load.empty", false, recall.ErrProtectedMemory}, {"projects.a.deep", "shared.x.y", false, recall.ErrReservedPath},
		{"shared.x.y", "projects.a.deep", false, recall.ErrReservedPath}, {"projects.a.deep", "projects.a.deep.more", false, recall.ErrLifecycleConflict},
		{"projects.a.deep", "projects.b.deep", true, recall.ErrProtectedMemory},
	} {
		r, ch, err := s.MoveMemoryTreeLifecycle(agent, recall.MoveMemoryTreeSpec{Source: tc.source, Destination: tc.dest, LiftCaps: tc.lift})
		c.ErrorIs(err, tc.err, "%+v", tc)
		c.Eq(int64(0), r.Memories)
		c.Len(ch, 0)
	}
	_, err := p.Exec(human, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1::uuid, (('projects.a.deep')::text || '.' || (g::text)::text)::ltree,'ordinary' FROM generate_series(1,25) g`, owner)
	c.NoError(err)
	db := tasksdb.NewPostgresStore(p)
	_, err = db.Add(human, tasks.Ledger{OwnerUserID: owner, Scope: "projects.a.deep"}, "", []tasks.NewTask{{Content: "one task"}})
	c.NoError(err)
	r, ch, err := s.MoveMemoryTreeLifecycle(agent, recall.MoveMemoryTreeSpec{Source: "projects.a.deep", Destination: "projects.b.deep"})
	c.NoError(err)
	c.Len(ch, 0)
	c.Eq(recall.ConflictCap, r.Conflicts[0].Kind)
	existing, err := s.GetMemory(human, owner, "projects.a.deep.1")
	c.NoError(err)
	c.Eq("ordinary", existing.Body)
	for _, m := range []recall.Memory{{Path: "projects.a.auto-load.instruction", Body: "live"}, {Path: "projects.a.deep.extra", Body: "ordinary"}} {
		_, err = s.PutMemory(human, owner, m, recall.PutOpts{})
		c.NoError(err)
	}
	_, err = s.PutMemory(agent, owner, recall.Memory{Path: "projects.a.auto-load.instruction", Body: "pending"}, recall.PutOpts{})
	c.NoError(err)
	r, ch, err = s.MoveMemoryTreeLifecycle(human, recall.MoveMemoryTreeSpec{Source: "projects.a", Destination: "projects.d", LiftCaps: true})
	c.ErrorIs(err, recall.ErrPendingLocked)
	c.Len(ch, 0)
	c.Eq(int64(0), r.Tasks)
	var moved int
	c.NoError(p.QueryRow(human, `SELECT count(*) FROM conversations.memory WHERE path <@ 'projects.d'`).Scan(&moved))
	c.Eq(0, moved)
}

func TestMemoryLifecycleRestoreStructuredPendingAndIneligible(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	o := insertUser(t, p, "owner")
	human := humanMemoryContext(t.Context(), o)
	agent := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: o})
	m, err := s.PutMemory(human, o, recall.Memory{Path: "user.auto-load.note", Body: "old"}, recall.PutOpts{})
	c.NoError(err)
	c.NoError(s.DeleteMemory(human, o, m.Path))
	_, err = s.PutMemory(agent, o, recall.Memory{Path: m.Path, Body: "proposal"}, recall.PutOpts{})
	c.NoError(err)
	expired, err := s.PutMemory(human, o, recall.Memory{Path: "ordinary.expired", Body: "old"}, recall.PutOpts{})
	c.NoError(err)
	c.NoError(s.DeleteMemory(human, o, expired.Path))
	_, err = p.Exec(human, `UPDATE conversations.memory SET valid_until=now()-interval '1 day' WHERE id=$1`, expired.ID)
	c.NoError(err)
	for id, kind := range map[string]recall.MemoryConflictKind{m.ID: recall.ConflictPending, expired.ID: recall.ConflictIneligible} {
		r, ch, err := s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: id})
		c.NoError(err)
		c.Len(ch, 0)
		c.Len(r.Conflicts, 1)
		c.Eq(kind, r.Conflicts[0].Kind)
	}
}

func TestMemoryLifecycleScaleAndTransactionTimeout(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	o := insertUser(t, p, "owner")
	human := humanMemoryContext(t.Context(), o)
	const n = 5000
	_, err := p.Exec(human, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1::uuid, (('projects.old.notes')::text || '.' || (g::text)::text)::ltree,repeat('x',1000) FROM generate_series(1,$2::int) g`, o, n)
	c.NoError(err)
	db := tasksdb.NewPostgresStore(p)
	jobs := make([]tasks.NewTask, 100)
	for i := range jobs {
		jobs[i] = tasks.NewTask{Name: fmt.Sprintf("job-%d", i), Content: "test task"}
	}
	_, err = db.Add(human, tasks.Ledger{OwnerUserID: o, Scope: "projects.old.ledger"}, "", jobs)
	c.NoError(err)
	// Attach three notes to every task, keeping 5000 memories total.
	_, err = p.Exec(human, `UPDATE conversations.memory m SET path=('projects.old.ledger.tasks.'||t.handle::text||'.'||subpath(m.path,-1)::text)::ltree,created_at=clock_timestamp()
	FROM conversations.tasks t CROSS JOIN generate_series(0,2) i
	WHERE t.owner_user_id=$1 AND m.owner_user_id=$1 AND subpath(m.path, -1)::text=((t.handle::text)::int+i*100+1000)::text`, o)
	c.NoError(err)
	assertRooted := func(scope string) {
		var linked int
		c.NoError(p.QueryRow(human, `SELECT count(*) FROM conversations.tasks t JOIN conversations.memory m
		ON m.owner_user_id=t.owner_user_id AND subpath(m.path,0,nlevel(m.path)-1)=(t.scope::text||'.tasks.'||t.handle::text)::ltree
		WHERE t.owner_user_id=$1 AND t.scope=$2::ltree AND m.deleted_at IS NULL`, o, scope).Scan(&linked))
		c.Eq(300, linked)
	}
	_, err = p.Exec(human, `CREATE TABLE lifecycle_statements (rel text);
	CREATE FUNCTION count_lifecycle_statement() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		INSERT INTO lifecycle_statements VALUES (TG_TABLE_NAME); RETURN NULL;
	END $$;
	CREATE TRIGGER count_memory_updates AFTER UPDATE ON conversations.memory FOR EACH STATEMENT EXECUTE FUNCTION count_lifecycle_statement();
	CREATE TRIGGER count_task_updates AFTER UPDATE ON conversations.tasks FOR EACH STATEMENT EXECUTE FUNCTION count_lifecycle_statement()`)
	c.NoError(err)
	assertStatements := func(mem, task int) {
		var memories, tasks int
		c.NoError(p.QueryRow(human, `SELECT count(*) FILTER (WHERE rel='memory'), count(*) FILTER (WHERE rel='tasks') FROM lifecycle_statements`).Scan(&memories, &tasks))
		c.Eq(mem, memories)
		c.Eq(task, tasks)
		_, err := p.Exec(human, `TRUNCATE lifecycle_statements`)
		c.NoError(err)
	}
	started := time.Now()
	r, _, err := s.MoveMemoryTreeLifecycle(human, recall.MoveMemoryTreeSpec{Source: "projects.old", Destination: "projects.new", LiftCaps: true})
	t.Logf("rename %d memories + %d tasks: %s", n, len(jobs), time.Since(started))
	c.NoError(err)
	c.Eq(int64(n), r.Memories)
	c.Eq(int64(len(jobs)), r.Tasks)
	assertRooted("projects.new.ledger")
	assertStatements(1, 1)
	started = time.Now()
	back, _, err := s.MoveMemoryTreeLifecycle(human, recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID, LiftCaps: true})
	t.Logf("inverse: %s", time.Since(started))
	c.NoError(err)
	c.Eq(int64(n), back.Memories)
	c.Eq(int64(len(jobs)), back.Tasks)
	assertRooted("projects.old.ledger")
	assertStatements(1, 1)
	deleted, _, err := s.DeleteMemoryTreeLifecycle(human, "projects.old", new(int32(n)), true)
	c.NoError(err)
	started = time.Now()
	restored, _, err := s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{BatchID: deleted.BatchID})
	t.Logf("restore %d memories: %s", n, time.Since(started))
	c.NoError(err)
	c.Eq(int64(n), restored.Memories)
	assertRooted("projects.old.ledger")
	assertStatements(2, 0) // one tree-delete update and one restore update
	var hasTransactionTimeout bool
	c.NoError(p.QueryRow(human, `SELECT current_setting('transaction_timeout', true) IS NOT NULL`).Scan(&hasTransactionTimeout))
	attempted := 0
	err = s.lifecycleTxBounded(human, o, 400*time.Millisecond, func(ctx context.Context, tx pgx.Tx) error {
		if hasTransactionTimeout {
			var configured string
			if err := tx.QueryRow(ctx, `SHOW transaction_timeout`).Scan(&configured); err != nil {
				return err
			}
			c.Eq("400ms", configured)
		}
		for i := range 10 {
			if _, err := tx.Exec(ctx, `UPDATE conversations.memory SET version=version+1 WHERE owner_user_id=$1::uuid AND subpath(path, -1)::text=$2`, o, fmt.Sprint(i+1)); err != nil {
				return err
			}
			attempted++
			if _, err := tx.Exec(ctx, `SELECT pg_sleep(0.075)`); err != nil {
				return err
			}
		}
		return nil
	})
	c.ErrorIs(err, recall.ErrMemoryWriteTimeout)
	c.True(attempted >= 2 && attempted < 10, "test must time out across multiple successful statements, saw %d", attempted)
	var altered int
	c.NoError(p.QueryRow(human, `SELECT count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid AND version<>4`, o).Scan(&altered))
	c.Eq(0, altered)
}

func TestMemoryLifecycleEmbeddingLockOrder(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	o := insertUser(t, p, "owner")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	human := humanMemoryContext(ctx, o)
	const low = "00000000-0000-0000-0000-000000000001"
	const high = "ffffffff-ffff-ffff-ffff-ffffffffffff"
	_, err := p.Exec(ctx, `INSERT INTO conversations.memory(id,owner_user_id,path,body) VALUES($2, $1,'projects.a.deep.low','body'),($3, $1,'projects.a.deep.high','body')`, o, low, high)
	c.NoError(err)
	holder, err := p.Begin(ctx)
	c.NoError(err)
	defer func(tx pgx.Tx) { _ = tx.Rollback(context.Background()) }(holder)
	c.NoError(holdMemoryRow(low)(ctx, holder))
	var pid int
	c.NoError(holder.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid))
	a, b := make(chan error, 1), make(chan error, 1)
	go func() {
		a <- s.SetEmbeddings(ctx, "test", []recall.EmbedItem{{ID: high, Source: recall.SourceMemory, Text: "projects.a.deep.high\n\nbody"}, {ID: low, Source: recall.SourceMemory, Text: "projects.a.deep.low\n\nbody"}}, [][]float32{{1, 2, 3}, {4, 5, 6}})
	}()
	wait := func(n int) {
		t.Helper()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			var waiting int
			c.NoError(p.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND position('conversations.memory' in query)>0`).Scan(&waiting))
			if waiting >= n {
				return
			}
			select {
			case err := <-a:
				t.Fatalf("embedding finished before lock barrier: %v (holder %d)", err, pid)
			case err := <-b:
				t.Fatalf("rename finished before lock barrier: %v", err)
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	wait(1)
	// A reverse-order embedding writer would already hold high by now.
	var held string
	c.NoError(holder.QueryRow(ctx, `SELECT id::text FROM conversations.memory WHERE id=$1 FOR UPDATE NOWAIT`, high).Scan(&held))
	c.NoError(holder.Rollback(ctx))
	c.NoError(<-a)
	for id, want := range map[string]string{high: "[1,2,3]", low: "[4,5,6]"} {
		var vector string
		c.NoError(p.QueryRow(ctx, `SELECT embedding::text FROM conversations.memory WHERE id=$1`, id).Scan(&vector))
		c.Eq(want, vector)
	}
	// Re-lock low and contend both writers before releasing the barrier.
	holder, err = p.Begin(ctx)
	c.NoError(err)
	defer func(tx pgx.Tx) { _ = tx.Rollback(context.Background()) }(holder)
	c.NoError(holdMemoryRow(low)(ctx, holder))
	items := []recall.EmbedItem{{ID: high, Source: recall.SourceMemory, Text: "projects.a.deep.high\n\nbody"}, {ID: low, Source: recall.SourceMemory, Text: "projects.a.deep.low\n\nbody"}}
	vectors := [][]float32{{1, 2, 3}, {4, 5, 6}}
	go func() { a <- s.SetEmbeddings(ctx, "test", items, vectors) }()
	go func() {
		_, _, err := s.MoveMemoryTreeLifecycle(human, recall.MoveMemoryTreeSpec{Source: "projects.a.deep", Destination: "projects.b.deep"})
		b <- err
	}()
	wait(2)
	c.NoError(holder.QueryRow(ctx, `SELECT id::text FROM conversations.memory WHERE id=$1 FOR UPDATE NOWAIT`, high).Scan(&held))
	c.NoError(holder.Rollback(ctx))
	c.NoError(<-a)
	c.NoError(<-b)
	// Pin the text fence independent of which contender won.
	c.NoError(s.SetEmbeddings(ctx, "test", items, vectors))
	var keys []string
	c.NoError(p.QueryRow(ctx, `SELECT array_agg(path::text ORDER BY path) FROM conversations.memory
        WHERE owner_user_id=$1::uuid AND embedding IS NULL`, o).Scan(&keys))
	c.EqDeep([]string{"projects.b.deep.high", "projects.b.deep.low"}, keys)
}

func TestMemoryLifecycleServerTimeoutAndCommitDeadline(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	o := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), o)
	m, err := s.PutMemory(ctx, o, recall.Memory{Path: "ordinary.original", Body: "kept"}, recall.PutOpts{})
	c.NoError(err)
	update := func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE conversations.memory SET version=version+1 WHERE id=$1`, m.ID)
		return err
	}
	unchanged := func() {
		var version int64
		c.NoError(p.QueryRow(ctx, `SELECT version FROM conversations.memory WHERE id=$1`, m.ID).Scan(&version))
		c.Eq(m.Version, version)
	}
	t.Run("server transaction timeout", func(t *testing.T) {
		c := assert.NewAborting(t)
		var version int
		c.NoError(p.QueryRow(ctx, `SELECT current_setting('server_version_num')::int`).Scan(&version))
		if version < 170000 {
			t.Skip("server-side transaction_timeout requires PostgreSQL 17+")
		}
		var server error
		err := s.lifecycleTxWithTimeouts(ctx, o, 5*time.Second, 150*time.Millisecond, func(ctx context.Context, tx pgx.Tx) error {
			if err := update(ctx, tx); err != nil {
				return err
			}
			// Let the server terminate an idle transaction before the client's
			// deadline. Read the server error with a context carrying no deadline.
			if _, err := p.Exec(ctx, `SELECT pg_sleep(0.25)`); err != nil {
				return err
			}
			_, server = tx.Exec(context.WithoutCancel(ctx), `SELECT 1`)
			return server
		})
		var pgErr *pgconn.PgError
		c.True(errors.As(server, &pgErr), "wanted server PgError, got %v", server)
		c.Eq("25P04", pgErr.Code)
		c.ErrorIs(err, recall.ErrMemoryWriteTimeout)
		unchanged()
	})

	_, err = p.Exec(ctx, `CREATE FUNCTION delay_memory_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		PERFORM pg_sleep(2); RETURN NULL;
	END $$;
	CREATE CONSTRAINT TRIGGER delay_memory_commit AFTER UPDATE ON conversations.memory
	DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION delay_memory_commit()`)
	c.NoError(err)
	err = s.lifecycleTxWithTimeouts(ctx, o, 400*time.Millisecond, 0, update)
	c.ErrorIs(err, context.DeadlineExceeded)
	c.True(!errors.Is(err, recall.ErrMemoryWriteTimeout), "commit error must not claim a known refusal")
	// pgx v5.9.2 asyncClose sends a CancelRequest when its default context
	// deadline handler interrupts socket I/O. The deferred trigger holds this
	// COMMIT long enough to cancel; a real caller cannot infer that outcome.
	var version int64
	c.NoError(p.QueryRow(ctx, `SELECT version FROM conversations.memory WHERE id=$1 FOR UPDATE`, m.ID).Scan(&version))
	c.Eq(m.Version, version)
}
