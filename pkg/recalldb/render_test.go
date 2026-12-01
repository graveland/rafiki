// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"strings"
	"testing"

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
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, name, body, valid_until, deleted_at) VALUES
		($1, 'user.a_b', 'B', 'underscore', NULL, NULL),
		($1, 'user.a-b', 'B', 'dash', NULL, NULL),
		($1, 'user.a', 'B', 'lower path', NULL, NULL),
		($1, 'user.B', 'a', 'lower name', NULL, NULL),
		($1, 'user.B', 'B', 'upper name', NULL, NULL),
		($1, 'user.B', 'a_b', 'underscore name', NULL, NULL),
		($1, 'user.B', 'a-b', 'dash name', NULL, NULL),
		($1, 'user.dead', 'x', 'tombstone', NULL, now()),
		($1, 'user.expired', 'x', 'expired', now() - interval '1 second', NULL),
		($1, 'user.auto-load', 'x', 'instruction root', NULL, NULL),
		($1, 'user.auto-load.deep', 'x', 'instruction leaf', NULL, NULL),
		($1, 'user.Auto-load', 'x', 'case sensitive', NULL, NULL),
		($1, 'user.tasks', 'x', 'resolution root', NULL, NULL),
		($1, 'user.a.tasks.1', 'x', 'resolution leaf', NULL, NULL),
		($1, 'projects.demo', 'about', 'description' || chr(10) || 'second line', NULL, NULL),
		($1, 'projects.demo.auto-load', 'x', 'project instruction', NULL, NULL),
		($1, 'projects.other', 'x', 'another project', NULL, NULL),
		($1, 'projects.deleted', 'x', 'deleted project', NULL, now()),
		($1, 'projects', 'x', 'no second label', NULL, NULL),
		($2, 'user.hidden', 'x', 'other owner', NULL, NULL),
		($2, 'projects.hidden', 'about', 'other project', NULL, NULL),
		($2, 'projects.other', 'about', 'other owner about', NULL, NULL)`, owner, other)
	c.NoError(err, "insert index fixtures")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (id, owner_user_id, path, name, body) VALUES
		('10000000-0000-4000-8000-000000000002', $1, 'user.B', 'tie', 'second id'),
		('10000000-0000-4000-8000-000000000001', $1, 'user.B', 'tie', 'first id')`, owner)
	c.NoError(err, "insert tied index keys in reverse id order")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.tasks (owner_user_id, scope, handle, ordinal, content)
		VALUES ($1, 'projects.Zed', '1', 1, 'owner task'), ($2, 'projects.foreign', '1', 1, 'other task')`, owner, other)
	c.NoError(err, "insert tasks")
	c.ErrorIs(s.WithRenderSnapshot(ctx, "", func(RenderReader) error {
		t.Fatal("ownerless reader invoked")
		return nil
	}), recall.ErrNoOwner, "empty owner refused")
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		user := []recall.IndexEntry{
			{Path: "user.Auto-load", Name: "x", Hook: "case sensitive"},
			{Path: "user.B", Name: "B", Hook: "upper name"},
			{Path: "user.B", Name: "a", Hook: "lower name"},
			{Path: "user.B", Name: "a-b", Hook: "dash name"},
			{Path: "user.B", Name: "a_b", Hook: "underscore name"},
			{Path: "user.B", Name: "tie", Hook: "first id"},
			{Path: "user.B", Name: "tie", Hook: "second id"},
			{Path: "user.a", Name: "B", Hook: "lower path"},
			{Path: "user.a-b", Name: "B", Hook: "dash"},
			{Path: "user.a_b", Name: "B", Hook: "underscore"},
		}
		entries, more, err := r.Index(ctx, "demo")
		c.NoError(err, "read matched index")
		c.False(more, "not capped")
		c.EqDeep(append([]recall.IndexEntry{{Path: "projects.demo", Name: "about", Hook: "description"}}, user...), entries, "selected keys and stable binary order")
		entries, more, err = r.Index(ctx, "")
		c.NoError(err, "read user-only index")
		c.False(more, "user index not capped")
		c.EqDeep(user, entries, "no project means user-only")
		names, err := r.ProjectNames(ctx)
		c.NoError(err, "project names")
		c.EqDeep(map[string]bool{"Zed": true, "demo": true, "other": true}, names, "memory and task projects of this owner")
		dir, err := r.Directory(ctx)
		c.NoError(err, "project directory")
		c.EqDeep([]recall.DirEntry{{Slug: "Zed"}, {Slug: "demo", About: "description"}, {Slug: "other"}}, dir, "binary order and owner-scoped about")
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
		_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, name, body) VALUES ($1, 'projects.demo', 'about', 'new')`, owner)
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
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, name, body)
		SELECT $1, 'user', lpad(n::text, 4, '0'), $2 FROM generate_series(1, 2001) n`, owner, strings.Repeat("界", 641)+"\nsecond line")
	c.NoError(err, "insert over the row cap")
	c.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		entries, more, err := r.Index(ctx, "")
		c.NoError(err, "read capped index")
		c.True(more, "overflow signaled")
		c.Eq(2000, len(entries), "row limit")
		c.Eq("2000", entries[1999].Name, "limit applied after ordering")
		c.Eq(strings.Repeat("界", 640), entries[0].Hook, "bounded hook by characters")
		return nil
	}), "render snapshot")
}
