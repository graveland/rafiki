// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"encoding/base64"
	"strings"
	"testing"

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
	ck.NoError(st.DeleteMemory(ctx, owner, "p.b", "deleted"))
	put(owner, "p", "first")
	put(owner, "p", "last")
	put(owner, "p-other", "sibling")
	put(other, "p.a.only", "foreign")
	put(other, "foreign", "foreign root")

	root, err := st.MemoryPathsPage(ctx, owner, "", recall.PathsOpts{Children: true, IncludeMemories: true})
	ck.NoError(err)
	ck.Len(root.Paths, 2)
	ck.Eq("p", root.Paths[0].Path)
	ck.Eq(5, root.Paths[0].Memories)
	ck.Eq("p-other", root.Paths[1].Path)
	ck.Empty(root.Memories)
	pathsOnly, err := st.MemoryPathsPage(ctx, owner, "p", recall.PathsOpts{Children: true, Limit: 1})
	ck.NoError(err)
	ck.Empty(pathsOnly.Memories)

	opts := recall.PathsOpts{Children: true, IncludeMemories: true, Limit: 1}
	first, err := st.MemoryPathsPage(ctx, owner, "p", opts)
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
		_, err := st.MemoryPathsPage(ctx, bad.owner, bad.prefix, bad.opts)
		ck.ErrorIs(err, recall.ErrTreePage)
	}
	// Remove both candidate cursor anchors, then reinsert a row in that group.
	ck.NoError(st.DeleteMemory(ctx, owner, "p.a", "direct"))
	ck.NoError(st.DeleteMemory(ctx, owner, "p.a.one.two", "deep"))
	put(owner, "p.a.new", "behind cursor")
	put(owner, "p.c.only", "after cursor")
	opts.Limit = 3
	second, err := st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(second.Paths, 2)
	ck.Eq("p.b", second.Paths[0].Path)
	ck.Eq(1, second.Paths[0].Memories)
	ck.Eq("p.c", second.Paths[1].Path)
	ck.Len(second.Memories, 1)
	ck.Eq("first", second.Memories[0].Name)
	ck.Eq("preview", second.Memories[0].Body)
	ck.Eq(len("preview\nfull body"), second.Memories[0].Size)
	ck.NoError(st.DeleteMemory(ctx, owner, "p", "first"))
	put(owner, "p", "first")
	put(owner, "p", "second")
	opts.PageToken = second.NextPageToken
	last, err := st.MemoryPathsPage(ctx, owner, "p", opts)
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
	first, err := st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(first.Paths, 199)
	ck.Len(first.Memories, 1)
	ck.True(first.Memories[0].Truncated)
	ck.Empty(first.Memories[0].Meta)
	opts.PageToken = first.NextPageToken
	last, err := st.MemoryPathsPage(ctx, owner, "p", opts)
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
	full, err := st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(full.Paths, 1)
	ck.Empty(full.Memories)
	ck.Eq("", full.NextPageToken, "a full page alone does not imply a next page")
	writeTestMemory(t, st, owner, recall.Memory{Path: "p", Name: "direct"}, recall.PutOpts{})
	full, err = st.MemoryPathsPage(ctx, owner, "p", opts)
	ck.NoError(err)
	ck.Len(full.Paths, 1)
	ck.Empty(full.Memories)
	ck.NotEq("", full.NextPageToken, "a direct row remains even though child paths ended")
	opts.PageToken = full.NextPageToken
	next, err := st.MemoryPathsPage(ctx, owner, "p", opts)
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
	legacy, err := st.MemoryPaths(ctx, owner, "p", 2)
	ck.NoError(err)
	var all []recall.PathCount
	opts := recall.PathsOpts{Depth: 2, Limit: 1}
	for range legacy {
		page, err := st.MemoryPathsPage(ctx, owner, "p", opts)
		ck.NoError(err)
		ck.Len(page.Paths, 1)
		all = append(all, page.Paths...)
		opts.PageToken = page.NextPageToken
	}
	ck.Eq("", opts.PageToken)
	ck.EqDeep(legacy, all)
}
