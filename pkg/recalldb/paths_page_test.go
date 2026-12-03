// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestMemoryPathsNodes(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := humanMemoryContext(t.Context(), owner)
	for _, path := range []string{"p.a", "p.a.b", "p.c.d"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: path}, recall.PutOpts{})
	}
	_, err := tasksdb.NewPostgresStore(st.pool).Add(ctx, tasks.Ledger{OwnerUserID: owner, Scope: "p.c.tasks"}, "", []tasks.NewTask{{Content: "work"}})
	ck.NoError(err)
	for _, o := range []recall.PathsOpts{{Children: true}, {Depth: 1}} {
		page, err := st.MemoryPathsPage(ctx, owner, "p", o)
		ck.NoError(err)
		ck.Len(page.Paths, 2)
		a, c := page.Paths[0], page.Paths[1]
		ck.Eq("p.a", a.Path)
		ck.True(a.Memory)
		ck.Eq(2, a.Memories)
		ck.Eq("p.c", c.Path)
		ck.False(c.Memory)
		ck.Eq(1, c.Memories)
		ck.Eq(1, c.Tasks)
	}
	all, err := st.MemoryPaths(ctx, owner, "p", 0)
	ck.NoError(err)
	ck.Len(all, 5)
	for i, path := range []string{"p.a", "p.a.b", "p.c", "p.c.d", "p.c.tasks"} {
		ck.Eq(path, all[i].Path)
		ck.False(all[i].UpdatedAt.IsZero())
	}
	root, err := st.MemoryPaths(ctx, owner, "", 1)
	ck.NoError(err)
	ck.Len(root, 1)
	ck.Eq("p", root[0].Path)
	ck.Eq(3, root[0].Memories)
	deleted, err := st.DeleteMemoryTree(ctx, owner, "p", new(int32(root[0].Memories)))
	ck.NoError(err)
	ck.Eq(int32(3), deleted.Deleted)
}

func TestMemoryPathsPageChildrenAndLiveCursor(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	other := insertUser(t, st.pool, "other-path-page")
	ctx := humanMemoryContext(t.Context(), owner)
	put := func(path string) { writeTestMemory(t, st, owner, recall.Memory{Path: path}, recall.PutOpts{}) }
	for _, p := range []string{"p.a.deep", "p.b.deep", "p.first", "p.last", "p-other.sibling"} {
		put(p)
	}
	writeTestMemory(t, st, other, recall.Memory{Path: "p.hidden"}, recall.PutOpts{})
	opts := recall.PathsOpts{Children: true, Limit: 1}
	first, err := st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(first.Paths, 1)
	ck.Eq("p.a", first.Paths[0].Path)
	opts.PageToken = first.NextPageToken
	corrupt, err := base64.RawURLEncoding.DecodeString(opts.PageToken)
	ck.NoError(err)
	corrupt[5] ^= 1
	for _, bad := range []struct {
		owner, prefix string
		o             recall.PathsOpts
	}{
		{owner, "q", opts}, {other, "p", opts}, {owner, "p", recall.PathsOpts{PageToken: opts.PageToken}},
		{owner, "p", recall.PathsOpts{Children: true, PageToken: base64.RawURLEncoding.EncodeToString(corrupt)}},
		{owner, "p", recall.PathsOpts{Children: true, Depth: 1}}, {owner, "p", recall.PathsOpts{Limit: 201}},
	} {
		_, err := st.MemoryPathsPage(humanMemoryContext(t.Context(), bad.owner), bad.owner, bad.prefix, bad.o)
		ck.ErrorIs(err, recall.ErrTreePage)
	}
	ck.NoError(st.DeleteMemory(ctx, owner, "p.a.deep"))
	put("p.a.behind")
	put("p.c.after")
	opts.Limit = 3
	second, err := st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(second.Paths, 3)
	ck.Eq("p.b", second.Paths[0].Path)
	ck.Eq("p.c", second.Paths[1].Path)
	ck.Eq("p.first", second.Paths[2].Path)
	ck.True(second.Paths[2].Memory)
	ck.NoError(st.DeleteMemory(ctx, owner, "p.first"))
	put("p.first")
	put("p.second")
	opts.PageToken = second.NextPageToken
	last, err := st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(last.Paths, 2)
	ck.Eq("p.last", last.Paths[0].Path)
	ck.Eq("p.second", last.Paths[1].Path)
	ck.Eq("", last.NextPageToken)
}

func TestMemoryPathsPageNodeCap(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := humanMemoryContext(t.Context(), owner)
	_, err := st.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body)
        SELECT $1::uuid, ('p.depth_'||n||'.deep.note')::ltree, '' FROM generate_series(1,199) n
        UNION ALL SELECT $1::uuid, ('p.note_'||n)::ltree, 'body' FROM generate_series(1,3) n`, owner)
	ck.NoError(err)
	first, err := st.MemoryPathsPage(ctx, owner, "p", recall.PathsOpts{Children: true})
	ck.NoError(err)
	ck.Len(first.Paths, 200)
	ck.Eq("p.note_1", first.Paths[199].Path)
	ck.True(first.Paths[199].Memory)
	last, err := st.MemoryPathsPage(ctx, owner, "p", recall.PathsOpts{Children: true, PageToken: first.NextPageToken})
	ck.NoError(err)
	ck.Len(last.Paths, 2)
	ck.Eq("p.note_3", last.Paths[1].Path)
	ck.Eq("", last.NextPageToken)
}

func TestMemoryPathsUnpagedNodeLimit(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := humanMemoryContext(t.Context(), owner)
	_, err := st.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body)
        SELECT $1::uuid, ('p.siblings.note_'||n)::ltree, 'body' FROM generate_series(1,$2::int) n`, owner, recall.TreePageLimit)
	ck.NoError(err)
	complete, err := st.MemoryPaths(ctx, owner, "p.siblings", 1)
	ck.NoError(err)
	ck.Len(complete, recall.TreePageLimit)
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.siblings.extra", Body: "extra"}, recall.PutOpts{})
	refused, err := st.MemoryPaths(ctx, owner, "p.siblings", 1)
	ck.Nil(refused)
	ck.ErrorIs(err, recall.ErrTreePage)
	bound := ck.ErrorAs[*recall.MemoryPathsLimitError](err)
	ck.Eq(recall.TreePageLimit, bound.MaxNodes)
	ck.Eq(pathsPageBytes, bound.MaxBytes)
	ck.StrContains(err.Error(), "narrow the prefix, lower depth, or use the paged listing")
	parent, err := st.MemoryPaths(ctx, owner, "p", 1)
	ck.NoError(err)
	ck.Len(parent, 1)
	ck.Eq("p.siblings", parent[0].Path)
	ck.Eq(recall.TreePageLimit+1, parent[0].Memories)
}

func TestMemoryPathsPageByteBudget(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	prefix := strings.Repeat(strings.Repeat("p", 192)+".", 5) + "project"
	a := prefix + "." + strings.Repeat("a", 192)
	b := prefix + "." + strings.Repeat("b", 192)
	for _, path := range []string{a + ".deep", b + ".deep"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: path + "." + "note"}, recall.PutOpts{})
	}
	for _, name := range []string{"first", "other"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: a + "." + name, Body: "preview\nbody"}, recall.PutOpts{})
	}
	// The fixture paths are valid and long without depending on a specific
	// PostgreSQL build's ltree index limits. Use the production paging path
	// with a smaller byte budget so a few rows can hit its limits.
	pathBytes := 128 + 6*len(a)
	for _, budget := range []int{pathBytes - 1, pathBytes, 2 * pathBytes} {
		page, err := st.memoryPathListing(humanMemoryContext(ctx, owner), owner, prefix, recall.PathsOpts{Depth: 1}, budget, false)
		if budget < 2*pathBytes {
			ck.Eq(budget, ck.ErrorAs[*recall.MemoryPathsLimitError](err).MaxBytes)
			ck.EqDeep(recall.PathsPage{}, page)
		} else {
			ck.NoError(err)
			ck.Len(page.Paths, 2)
			ck.Eq("", page.NextPageToken)
		}
	}
	whole, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, prefix, recall.PathsOpts{Children: true})
	ck.NoError(err)
	ck.Len(whole.Paths, 2)
	opts := recall.PathsOpts{Children: true, Limit: 10}
	first, err := st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, prefix, opts, pathBytes)
	ck.NoError(err)
	ck.Len(first.Paths, 1)
	ck.Eq(a, first.Paths[0].Path)
	ck.NotEq("", first.NextPageToken)
	opts.PageToken = first.NextPageToken
	end, err := st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, prefix, opts, pathBytes)
	ck.NoError(err)
	ck.Len(end.Paths, 1)
	ck.Eq(b, end.Paths[0].Path)
	ck.Eq("", end.NextPageToken)
	opts.PageToken = ""
	refused, err := st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, prefix, opts, pathBytes-1)
	ck.ErrorIs(err, recall.ErrTreePage)
	ck.StrContains(err.Error(), "path row exceeds the page byte budget")
	ck.EqDeep(recall.PathsPage{}, refused)

}

func TestMemoryPathsPageStatementTimeout(t *testing.T) {
	ck := assert.NewAborting(t)
	st, _ := memoryFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var dbErr error
	err := withTreePageSnapshot(ctx, st.pool, 25*time.Millisecond, func(tx pgx.Tx) error {
		_, dbErr = tx.Exec(ctx, `SELECT pg_sleep(30)`)
		return dbErr
	})
	pgErr := ck.ErrorAs[*pgconn.PgError](dbErr, "the statement deadline came from PostgreSQL, not the client watchdog")
	ck.Eq("57014", pgErr.Code)
	ck.NoError(ctx.Err())
	ck.ErrorIs(err, recall.ErrPathsPageTimeout)
	// SQLSTATE 57014 on its own is not evidence of a statement timeout.
	other := &pgconn.PgError{Code: "57014", Message: "canceling statement due to user request"}
	ck.Eq(error(other), pathsPageError(ctx, other))
	callerCtx, cancelCaller := context.WithCancel(ctx)
	cancelCaller()
	ck.ErrorIs(pathsPageError(callerCtx, dbErr), context.Canceled, "caller cancellation wins if both signals occur")
}

func TestMemoryPathsPageBoundsPoolWait(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	cfg := st.pool.Config()
	cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = 1, 0, 0
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	ck.NoError(err)
	t.Cleanup(pool.Close)
	conn, err := pool.Acquire(t.Context())
	ck.NoError(err)
	defer conn.Release()

	// Exhaust the pool so the request waits before any SQL runs. PostgreSQL's
	// statement timeout cannot mask a missing Go timeout on this path.
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	start := time.Now()
	_, err = New(pool).MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "", recall.PathsOpts{Children: true})
	elapsed := time.Since(start)
	ck.ErrorIs(err, recall.ErrPathsPageTimeout)
	ck.NoError(ctx.Err(), "the page must time out before its caller")
	ck.True(elapsed >= 5*time.Second && elapsed < 6*time.Second, "expected a five-second pool wait, got %v", elapsed)
}

func TestMemoryPathsPageContextDeadline(t *testing.T) {
	ck := assert.NewAborting(t)
	st, _ := memoryFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := withTreePageSnapshot(ctx, st.pool, treePageTimeout, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT pg_sleep(30)`)
		return err
	})
	ck.ErrorIs(ctx.Err(), context.DeadlineExceeded)
	ck.ErrorIs(err, recall.ErrPathsPageTimeout)
}
