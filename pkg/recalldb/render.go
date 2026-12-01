// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/recall"
)

// RenderReader reads prompt inputs for one owner from a consistent snapshot.
type RenderReader interface {
	ProjectNames(ctx context.Context) (map[string]bool, error)
	Index(ctx context.Context, project string) ([]recall.IndexEntry, bool, error)
	Directory(ctx context.Context) ([]recall.DirEntry, error)
}

type renderReader struct {
	tx    pgx.Tx
	owner string
}

// WithRenderSnapshot runs read with a reader valid only within the callback.
func (s *Store) WithRenderSnapshot(ctx context.Context, owner string, read func(RenderReader) error) error {
	if owner == "" {
		return recall.ErrNoOwner
	}
	return withTreePageSnapshot(ctx, s.pool, treePageTimeout, func(tx pgx.Tx) error {
		return read(renderReader{tx: tx, owner: owner})
	})
}

// Cap each source separately so a large memory tree cannot consume the task source's limit.
const renderProjectNamesCTE = `WITH names AS (
	(SELECT DISTINCT subpath(path, 1, 1)::text COLLATE "C" AS slug
	 FROM conversations.memory
	 WHERE owner_user_id = $1 AND deleted_at IS NULL
	   AND path <@ 'projects' AND nlevel(path) >= 2
	 ORDER BY slug LIMIT 1000)
	UNION
	(SELECT DISTINCT subpath(scope, 1, 1)::text COLLATE "C" AS slug
	 FROM conversations.tasks
	 WHERE owner_user_id = $1 AND scope <@ 'projects' AND nlevel(scope) >= 2
	 ORDER BY slug LIMIT 1000)
)`

func (r renderReader) ProjectNames(ctx context.Context) (map[string]bool, error) {
	rows, err := r.tx.Query(ctx, renderProjectNamesCTE+` SELECT slug FROM names`, r.owner)
	if err != nil {
		return nil, err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(names))
	for _, name := range names {
		out[name] = true
	}
	return out, nil
}

func (r renderReader) Index(ctx context.Context, project string) ([]recall.IndexEntry, bool, error) {
	var subtree *string
	if project != "" {
		path := "projects." + project
		subtree = &path
	}
	const limit = 2000
	rows, err := r.tx.Query(ctx, `SELECT path::text, name, left(split_part(body, chr(10), 1), 640)
		FROM conversations.memory
		WHERE owner_user_id = $1 AND deleted_at IS NULL
		  AND (valid_until IS NULL OR valid_until > now())
		  AND (path <@ 'user' OR path <@ $2::text::ltree)
		  AND NOT (path ~ 'user.auto-load.*' OR path ~ 'projects.*{1}.auto-load.*' OR path ~ '*.tasks.*')
		ORDER BY path::text COLLATE "C", name COLLATE "C", id
		LIMIT $3`, r.owner, subtree, limit+1)
	if err != nil {
		return nil, false, err
	}
	entries, err := pgx.CollectRows(rows, pgx.RowToStructByPos[recall.IndexEntry])
	if err != nil {
		return nil, false, err
	}
	more := len(entries) > limit
	if more {
		entries = entries[:limit:limit]
	}
	return entries, more, nil
}

func (r renderReader) Directory(ctx context.Context) ([]recall.DirEntry, error) {
	rows, err := r.tx.Query(ctx, renderProjectNamesCTE+`
		SELECT n.slug, coalesce(left(split_part(m.body, chr(10), 1), 640), '')
		FROM (SELECT slug FROM names ORDER BY slug COLLATE "C" LIMIT 500) n
		LEFT JOIN conversations.memory m ON m.owner_user_id = $1 AND m.deleted_at IS NULL
		  AND m.path = ('projects.' || n.slug)::ltree AND m.name = 'about'
		ORDER BY n.slug COLLATE "C"`, r.owner)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[recall.DirEntry])
}
