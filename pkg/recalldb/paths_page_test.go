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
)

func TestMemoryPathsPageChildrenAndLiveCursor(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	other := insertUser(t, st.pool, "other-path-page")
	put := func(owner, path, name string) recall.Memory {
		return writeTestMemory(t, st, owner, recall.Memory{Path: path, Name: name, Body: "preview\nfull body"}, recall.PutOpts{})
	}
	put(owner, "p.a", "direct")
	deep := put(owner, "p.a.one.two", "deep")
	put(owner, "p.b.only.deep", "other child")
	put(owner, "p.b", "deleted")
	ck.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, "p.b", "deleted"))
	put(owner, "p", "first")
	put(owner, "p", "last")
	put(owner, "p-other", "sibling")
	put(other, "p.a.only", "foreign")
	put(other, "foreign", "foreign root")

	root, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "", recall.PathsOpts{Children: true, IncludeMemories: true})
	ck.NoError(err)
	ck.Len(root.Paths, 2)
	ck.Eq("p", root.Paths[0].Path)
	ck.Eq(5, root.Paths[0].Memories)
	ck.Eq("p-other", root.Paths[1].Path)
	ck.Empty(root.Memories)
	pathsOnly, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", recall.PathsOpts{Children: true, Limit: 1})
	ck.NoError(err)
	ck.Empty(pathsOnly.Memories)

	opts := recall.PathsOpts{Children: true, IncludeMemories: true, Limit: 1}
	first, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Len(first.Paths, 1)
	ck.Eq("p.a", first.Paths[0].Path)
	ck.Eq(2, first.Paths[0].Memories)
	ck.Eq(0, first.Paths[0].Tasks)
	ck.Eq(deep.UpdatedAt, first.Paths[0].UpdatedAt)
	ck.NotEq("", first.NextPageToken)
	opts.PageToken = first.NextPageToken
	corrupt, err := base64.RawURLEncoding.DecodeString(opts.PageToken)
	ck.NoError(err)
	corrupt[5] ^= 1
	for _, bad := range []struct {
		owner, prefix string
		opts          recall.PathsOpts
	}{
		{other, "p", opts}, {owner, "", opts},
		{owner, "p", recall.PathsOpts{Children: true, PageToken: opts.PageToken}},
		{owner, "p", recall.PathsOpts{PageToken: opts.PageToken}},
		{owner, "p", recall.PathsOpts{Children: true, IncludeMemories: true, PageToken: base64.RawURLEncoding.EncodeToString(corrupt)}},
		{owner, "p", recall.PathsOpts{Children: true, Limit: 201}},
		{owner, "p", recall.PathsOpts{Children: true, Depth: 1}},
		{owner, "p", recall.PathsOpts{IncludeMemories: true}},
	} {
		_, err := st.MemoryPathsPage(humanMemoryContext(ctx, bad.owner), bad.owner, bad.prefix, bad.opts)
		ck.ErrorIs(err, recall.ErrTreePage)
	}
	// Remove both candidate cursor anchors, then reinsert a row in that group.
	ck.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, "p.a", "direct"))
	ck.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, "p.a.one.two", "deep"))
	put(owner, "p.a.new", "behind cursor")
	put(owner, "p.c.only", "after cursor")
	opts.Limit = 3
	second, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Len(second.Paths, 2)
	ck.Eq("p.b", second.Paths[0].Path)
	ck.Eq(1, second.Paths[0].Memories)
	ck.Eq("p.c", second.Paths[1].Path)
	ck.Len(second.Memories, 1)
	ck.Eq("first", second.Memories[0].Name)
	ck.Eq("preview", second.Memories[0].Body)
	ck.Eq(len("preview\nfull body"), second.Memories[0].Size)
	ck.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, "p", "first"))
	put(owner, "p", "first")
	put(owner, "p", "second")
	opts.PageToken = second.NextPageToken
	last, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Empty(last.Paths)
	ck.Len(last.Memories, 2)
	ck.Eq("last", last.Memories[0].Name)
	ck.Eq("second", last.Memories[1].Name)
	ck.Eq("", last.NextPageToken)
}

func TestMemoryPathsPageCombinedCapAndMetadata(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	_, err := st.pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, name, body, meta)
		SELECT $1::uuid, ('p.depth_' || n::text || '.deep')::ltree, 'note', '', '{}'::jsonb
		FROM generate_series(1, 199) n
		UNION ALL SELECT $1::uuid, 'p'::ltree, 'note_' || n::text, 'body', jsonb_build_object('data', $2::text)
		FROM generate_series(1, 3) n`, owner, strings.Repeat("x", 8192))
	ck.NoError(err)
	opts := recall.PathsOpts{Children: true, IncludeMemories: true}
	first, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Len(first.Paths, 199)
	ck.Len(first.Memories, 1)
	ck.True(first.Memories[0].Truncated)
	ck.Empty(first.Memories[0].Meta)
	opts.PageToken = first.NextPageToken
	last, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Empty(last.Paths)
	ck.Len(last.Memories, 2)
	ck.Eq("", last.NextPageToken)
}

func TestMemoryPathsPageContinuationAtSectionBoundary(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.child.deep", Name: "note"}, recall.PutOpts{})
	opts := recall.PathsOpts{Children: true, IncludeMemories: true, Limit: 1}
	full, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Len(full.Paths, 1)
	ck.Empty(full.Memories)
	ck.Eq("", full.NextPageToken, "a full page alone does not imply a next page")
	writeTestMemory(t, st, owner, recall.Memory{Path: "p", Name: "direct"}, recall.PutOpts{})
	full, err = st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Len(full.Paths, 1)
	ck.Empty(full.Memories)
	ck.NotEq("", full.NextPageToken, "a direct row remains even though child paths ended")
	opts.PageToken = full.NextPageToken
	next, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
	ck.NoError(err)
	ck.Empty(next.Paths)
	ck.Len(next.Memories, 1)
	ck.Eq("direct", next.Memories[0].Name)
	ck.Eq("", next.NextPageToken)
}

func TestMemoryPathsPageStoredPathsWithDepth(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	for _, key := range []string{"p", "p.x", "p.x.one", "p.x-one", "p.x.one.deep"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: key, Name: "note"}, recall.PutOpts{})
	}
	legacy, err := st.MemoryPaths(humanMemoryContext(ctx, owner), owner, "p", 2)
	ck.NoError(err)
	var all []recall.PathCount
	opts := recall.PathsOpts{Depth: 2, Limit: 1}
	for range legacy {
		page, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", opts)
		ck.NoError(err)
		ck.Len(page.Paths, 1)
		all = append(all, page.Paths...)
		opts.PageToken = page.NextPageToken
	}
	ck.Eq("", opts.PageToken)
	ck.EqDeep(legacy, all)
}

func TestMemoryPathsPageByteBudget(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	prefix := strings.Repeat(strings.Repeat("p", 192)+".", 5) + "project"
	a := prefix + "." + strings.Repeat("a", 192)
	b := prefix + "." + strings.Repeat("b", 192)
	for _, path := range []string{a + ".deep", b + ".deep"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: path, Name: "note"}, recall.PutOpts{})
	}
	for _, name := range []string{"first", "other"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: a, Name: name, Body: "preview\nbody"}, recall.PutOpts{})
	}
	// The fixture paths are valid and long without depending on a specific
	// PostgreSQL build's ltree index limits. Use the production paging path
	// with a smaller byte budget so a few rows can hit its limits.
	pathBytes := 128 + 6*len(a)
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

	// An expansion can stop after the path phase because its next preview
	// will not fit. Its token still resumes at the first direct preview.
	opts.IncludeMemories = true
	previewBytes := 512 + 6*(len(a)+len("first")+len("preview")+len("{}"))
	childBytes := 128 + 6*len(a+".deep")
	first, err = st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, a, opts, childBytes)
	ck.NoError(err)
	ck.Len(first.Paths, 1)
	ck.Eq(a+".deep", first.Paths[0].Path)
	ck.Empty(first.Memories)
	ck.NotEq("", first.NextPageToken)
	opts.PageToken = first.NextPageToken
	refused, err = st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, a, opts, previewBytes-1)
	ck.ErrorIs(err, recall.ErrTreePage)
	ck.StrContains(err.Error(), "memory preview exceeds the page byte budget")
	ck.EqDeep(recall.PathsPage{}, refused)
	mid, err := st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, a, opts, previewBytes)
	ck.NoError(err)
	ck.Empty(mid.Paths)
	ck.Len(mid.Memories, 1)
	ck.Eq("first", mid.Memories[0].Name)
	ck.Eq(previewBytes, treeRowBytes(mid.Memories[0]))
	ck.NotEq("", mid.NextPageToken)
	ck.NotEq(first.NextPageToken, mid.NextPageToken)
	opts.PageToken = mid.NextPageToken
	end, err = st.memoryPathsPage(humanMemoryContext(ctx, owner), owner, a, opts, previewBytes)
	ck.NoError(err)
	ck.Empty(end.Paths)
	ck.Len(end.Memories, 1)
	ck.Eq("other", end.Memories[0].Name)
	ck.Eq(previewBytes, treeRowBytes(end.Memories[0]))
	ck.Eq("", end.NextPageToken)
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
