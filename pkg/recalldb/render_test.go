// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

func TestRenderSnapshotIndexAndProjects(t *testing.T) {
	s, pool := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	owner := insertUser(t, pool, uuid.NewString())
	other := insertUser(t, pool, uuid.NewString())
	// The live-key index normally precludes ties. Drop it in this scratch DB
	// to exercise the defensive id ordering with observably different hooks.
	_, err := pool.Exec(ctx, `DROP INDEX conversations.memory_live_key`)
	c.NoError(err, "allow tied fixture keys")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body, valid_until, deleted_at) VALUES
		($1, 'user.a_b.B'::ltree, 'underscore', NULL, NULL),
		($1, 'user.a-b.B'::ltree, 'dash', NULL, NULL),
		($1, 'user.a.B'::ltree, 'lower path', NULL, NULL),
		($1, 'user.B.a'::ltree, 'lower name', NULL, NULL),
		($1, 'user.B.B'::ltree, 'upper name', NULL, NULL),
		($1, 'user.B.a_b'::ltree, 'underscore name', NULL, NULL),
		($1, 'user.B.a-b'::ltree, 'dash name', NULL, NULL),
		($1, 'user.dead.x'::ltree, 'tombstone', NULL, now()),
		($1, 'user.expired.x'::ltree, 'expired', now() - interval '1 second', NULL),
		($1, 'user.auto-load.x'::ltree, 'instruction root', NULL, NULL),
		($1, 'user.auto-load.deep.x'::ltree, 'instruction leaf', NULL, NULL),
		($1, 'user.Auto-load.x'::ltree, 'case sensitive', NULL, NULL),
		($1, 'user.tasks.x'::ltree, 'resolution root', NULL, NULL),
		($1, 'user.a.tasks.1.x'::ltree, 'resolution leaf', NULL, NULL),
		($1, 'projects.demo.about'::ltree, 'description' || chr(10) || 'second line', NULL, NULL),
		($1, 'projects.demo.auto-load.x'::ltree, 'project instruction', NULL, NULL),
		($1, 'projects.other.x'::ltree, 'another project', NULL, NULL),
  ($1, 'projects.other.about'::ltree, 'expired description', now() - interval '1 second', NULL),
  ($1, 'projects.auto-load.deep.about'::ltree, 'reserved memory', NULL, NULL),
  ($1, 'projects.shared.about'::ltree, 'reserved memory', NULL, NULL),
		($1, 'projects.deleted.x'::ltree, 'deleted project', NULL, now()),
		($2, 'user.hidden.x'::ltree, 'other owner', NULL, NULL),
		($2, 'projects.hidden.about'::ltree, 'other project', NULL, NULL),
		($2, 'projects.other.about'::ltree, 'other owner about', NULL, NULL)`, owner, other)
	c.NoError(err, "insert index fixtures")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (id, owner_user_id, path, body) VALUES
		('10000000-0000-4000-8000-000000000002', $1, 'user.B.tie', 'second id'),
		('10000000-0000-4000-8000-000000000001', $1, 'user.B.tie', 'first id')`, owner)
	c.NoError(err, "insert tied index keys in reverse id order")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.tasks (owner_user_id, scope, handle, ordinal, content)
		VALUES ($1, 'projects.Zed', '1', 1, 'owner task'), ($2, 'projects.foreign', '1', 1, 'other task'),
  ($1, 'projects.shared.tasks', '1', 1, 'reserved task'), ($1, 'projects.auto-load', '1', 1, 'reserved task')`, owner, other)
	c.NoError(err, "insert tasks")
	c.ErrorIs(s.WithRenderSnapshot(ctx, "", func(RenderReader) error {
		t.Fatal("ownerless reader invoked")
		return nil
	}), recall.ErrNoOwner, "empty owner refused")
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		user := []recall.IndexEntry{
			{Path: "user.Auto-load.x", Hook: "case sensitive"},
			{Path: "user.B.B", Hook: "upper name"},
			{Path: "user.B.a", Hook: "lower name"},
			{Path: "user.B.a-b", Hook: "dash name"},
			{Path: "user.B.a_b", Hook: "underscore name"},
			{Path: "user.B.tie", Hook: "first id"},
			{Path: "user.B.tie", Hook: "second id"},
			{Path: "user.a-b.B", Hook: "dash"},
			{Path: "user.a.B", Hook: "lower path"},
			{Path: "user.a_b.B", Hook: "underscore"},
		}
		entries, more, err := r.Index(ctx, "demo")
		c.NoError(err, "read matched index")
		c.False(more, "not capped")
		c.EqDeep(append([]recall.IndexEntry{{Path: "projects.demo.about", Hook: "description"}}, user...), entries, "selected keys and stable binary order")
		entries, more, err = r.Index(ctx, "")
		c.NoError(err, "read user-only index")
		c.False(more, "user index not capped")
		c.EqDeep(user, entries, "no project means user-only")
		names, err := r.ProjectNames(ctx)
		c.NoError(err, "project names")
		c.EqDeep(map[string]bool{"Zed": true, "demo": true, "other": true, "shared": true}, names, "memory and task projects of this owner")
		dir, err := r.Directory(ctx)
		c.NoError(err, "project directory")
		c.EqDeep([]recall.DirEntry{{Slug: "Zed"}, {Slug: "demo", About: "description"}, {Slug: "other"}, {Slug: "shared", About: "reserved memory"}}, dir, "binary order and owner-scoped about")
		return nil
	}), "render snapshot")
}

func TestRenderSnapshotRepeatable(t *testing.T) {
	s, pool := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	owner := insertUser(t, pool, uuid.NewString())
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		before, _, err := r.Index(ctx, "demo")
		c.NoError(err, "initial index")
		c.Eq(0, len(before), "fresh owner")
		_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body) VALUES ($1, 'projects.demo.about'::ltree, 'new')`, owner)
		c.NoError(err, "insert on another connection")
		after, _, err := r.Index(ctx, "demo")
		c.NoError(err, "repeat index")
		c.EqDeep(before, after, "snapshot cannot see the concurrent insert")
		dir, err := r.Directory(ctx)
		c.NoError(err, "read directory in same snapshot")
		c.Eq(0, len(dir), "directory shares the index snapshot")
		return nil
	}), "first render snapshot")
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		dir, err := r.Directory(ctx)
		c.NoError(err, "read directory in new snapshot")
		c.EqDeep([]recall.DirEntry{{Slug: "demo", About: "new"}}, dir, "new snapshot sees concurrent insert")
		return nil
	}), "second render snapshot")
}

func TestRenderSnapshotIndexCap(t *testing.T) {
	s, pool := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body)
		SELECT $1, (('user')::text || '.' || (lpad(n::text, 4, '0'))::text)::ltree, $2 FROM generate_series(1, 2001) n`, owner, strings.Repeat("界", 641)+"\nsecond line")
	c.NoError(err, "insert over the row cap")
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		entries, more, err := r.Index(ctx, "")
		c.NoError(err, "read capped index")
		c.True(more, "overflow signaled")
		c.Eq(2000, len(entries), "row limit")
		c.Eq("2000", recall.Leaf(entries[1999].Path), "limit applied after ordering")
		c.Eq(strings.Repeat("界", 640), entries[0].Hook, "bounded hook by characters")
		return nil
	}), "render snapshot")
}

func TestRenderSnapshotIndexRefusesInvalidProject(t *testing.T) {
	s, pool := testStore(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	c := assert.NewAborting(t)
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		for _, slug := range []string{"inherited.nested", "bad slug", "auto-load", strings.Repeat("x", 257)} {
			_, _, err := r.Index(ctx, slug)
			c.ErrorIs(err, recall.ErrInvalidPath, "project %q", slug)
		}
		_, _, err := r.Index(ctx, "A-valid_slug")
		return err
	}))
}

func TestRenderSnapshotDeadlineCoversAcquire(t *testing.T) {
	_, pool := testStore(t)
	ctx := t.Context()
	config := pool.Config()
	config.MaxConns = 1
	single, err := pgxpool.NewWithConfig(ctx, config)
	c := assert.NewAborting(t)
	c.NoError(err)
	defer single.Close()
	conn, err := single.Acquire(ctx)
	c.NoError(err)
	defer conn.Release()
	watchdog, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = New(single).withRenderSnapshot(watchdog, uuid.NewString(), 60*time.Millisecond, func(RenderReader) error {
		t.Fatal("callback must not run while pool is exhausted")
		return nil
	})
	c.ErrorIs(err, recall.ErrPathsPageTimeout)
	c.NoError(watchdog.Err(), "snapshot budget must expire before the watchdog")
}

func TestRenderSnapshotDeadlineCoversQueriesWithAnotherContext(t *testing.T) {
	s, pool := testStore(t)
	ctx := t.Context()
	c := assert.NewAborting(t)
	owner := insertUser(t, pool, uuid.NewString())
	tx, err := pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `LOCK TABLE conversations.memory IN ACCESS EXCLUSIVE MODE`)
	c.NoError(err)
	for name, read := range map[string]func(RenderReader, context.Context) error{
		"names":     func(r RenderReader, ctx context.Context) error { _, err := r.ProjectNames(ctx); return err },
		"index":     func(r RenderReader, ctx context.Context) error { _, _, err := r.Index(ctx, ""); return err },
		"directory": func(r RenderReader, ctx context.Context) error { _, err := r.Directory(ctx); return err },
	} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			watchdog, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := s.withRenderSnapshot(t.Context(), owner, 120*time.Millisecond, func(r RenderReader) error {
				err := read(r, watchdog)
				c.Error(err, "locked query must return early")
				c.NoError(watchdog.Err(), "read cannot replace snapshot deadline with the watchdog")
				return err
			})
			c.ErrorIs(err, recall.ErrPathsPageTimeout)
		})
	}
}

func TestRenderSnapshotHonorsCallerCancellation(t *testing.T) {
	s, pool := testStore(t)
	owner := insertUser(t, pool, uuid.NewString())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := assert.NewAborting(t)
	err := s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		cancel()
		_, err := r.ProjectNames(t.Context())
		c.ErrorIs(err, context.Canceled)
		return err
	})
	c.ErrorIs(err, context.Canceled)
}

func TestDirectoryListsSharedSlugExcludesAutoLoadSlug(t *testing.T) {
	s, pool := testStore(t)
	ctx := t.Context()
	a := assert.NewAborting(t)
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES
        ($1,'projects.shared.x','listed'),($1,'projects.auto-load.x','reserved')`, owner)
	a.NoError(err)
	a.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		dir, err := r.Directory(ctx)
		a.NoError(err)
		a.EqDeep([]recall.DirEntry{{Slug: "shared"}}, dir)
		names, err := r.ProjectNames(ctx)
		a.NoError(err)
		a.EqDeep(map[string]bool{"shared": true}, names)
		existing, err := r.ExistingProjects(ctx, []string{"shared", "auto-load"})
		a.NoError(err)
		a.EqDeep(map[string]bool{"shared": true}, existing)
		return nil
	}))
}

func TestRenderBackgroundIncludesTasksLeafButNotDescendants(t *testing.T) {
	s, pool := testStore(t)
	ctx := t.Context()
	a := assert.NewAborting(t)
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES
		($1,'user.tasks','background hook'),($1,'user.tasks.2','task note')`, owner)
	a.NoError(err)
	a.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		entries, more, err := r.Index(ctx, "")
		a.NoError(err)
		a.False(more)
		a.EqDeep([]recall.IndexEntry{{Path: "user.tasks", Hook: "background hook"}}, entries)
		return nil
	}))
}
