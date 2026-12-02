// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/recall"
)

// RenderReader reads prompt inputs for one owner from a consistent snapshot.
type RenderReader interface {
	Instructions(context.Context, string, bool) ([]recall.InstructionEntry, int, error)
	RenderPending(context.Context, string) ([]recall.PendingMemory, error)
	Identities(context.Context) ([]recall.ProjectIdentity, error)
	ProjectNames(ctx context.Context) (map[string]bool, error)
	ExistingProjects(context.Context, []string) (map[string]bool, error)
	Index(ctx context.Context, project string) ([]recall.IndexEntry, bool, error)
	IndexDetails(context.Context, string) ([]recall.IndexEntry, []string, int, error)
	Directory(ctx context.Context) ([]recall.DirEntry, error)
	DirectoryDetails(context.Context) ([]recall.DirEntry, int, error)
}

type renderReader struct {
	ctx   context.Context
	tx    pgx.Tx
	owner string
}

// WithRenderSnapshot runs read with a reader valid only within the callback.
// Pool acquisition and all database work share one deadline.
func (s *Store) WithRenderSnapshot(ctx context.Context, owner string, read func(RenderReader) error) error {
	if owner == "" {
		return recall.ErrNoOwner
	}
	return s.withRenderSnapshot(ctx, owner, treePageTimeout, read)
}

func (s *Store) withRenderSnapshot(ctx context.Context, owner string, timeout time.Duration, read func(RenderReader) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return withTreePageSnapshot(ctx, s.pool, treePageTimeout, func(tx pgx.Tx) error {
		err := read(renderReader{ctx: ctx, tx: tx, owner: owner})
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	})
}

// A reader call may shorten the snapshot deadline but cannot extend it or
// detach a query from the snapshot's cancellation.
func (r renderReader) queryContext(ctx context.Context) (context.Context, func()) {
	deadline, _ := r.ctx.Deadline()
	ctx, cancel := context.WithDeadline(ctx, deadline)
	stop := context.AfterFunc(r.ctx, cancel)
	if r.ctx.Err() != nil {
		cancel()
	}
	return ctx, func() { stop(); cancel() }
}

// Deduplicate both sources before the directory output limit. The snapshot
// statement deadline bounds the scan needed for its exact omitted count.
const renderProjectNamesCTE = `WITH names AS (
	(SELECT DISTINCT subpath(path, 1, 1)::text COLLATE "C" AS slug
	 FROM conversations.memory
	 WHERE owner_user_id = $1 AND deleted_at IS NULL AND (valid_until IS NULL OR valid_until > now())
       AND published
	   AND path <@ 'projects' AND nlevel(path) >= 2
	   AND NOT path ~ 'projects.auto-load|shared.*'
	)
	UNION
	(SELECT DISTINCT subpath(scope, 1, 1)::text COLLATE "C" AS slug
	 FROM conversations.tasks
	 WHERE owner_user_id = $1 AND scope <@ 'projects' AND nlevel(scope) >= 2
	   AND NOT scope ~ 'projects.auto-load|shared.*'
	)
)`

func (r renderReader) ProjectNames(ctx context.Context) (map[string]bool, error) {
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, renderProjectNamesCTE+` SELECT slug FROM names ORDER BY slug COLLATE "C" LIMIT 2000`, r.owner)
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

// ExistingProjects checks only the bounded set of repo-name candidates, so
// earlier unrelated project names can never hide an existing candidate.
func (r renderReader) ExistingProjects(ctx context.Context, candidates []string) (map[string]bool, error) {
	out := make(map[string]bool, len(candidates))
	if len(candidates) == 0 {
		return out, nil
	}
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, `SELECT slug FROM unnest($2::text[]) AS input(slug)
 WHERE EXISTS (SELECT 1 FROM conversations.memory WHERE owner_user_id=$1 AND deleted_at IS NULL AND published
 AND (valid_until IS NULL OR valid_until>now()) AND path <@ ('projects.'||slug)::ltree)
 OR EXISTS (SELECT 1 FROM conversations.tasks WHERE owner_user_id=$1 AND scope <@ ('projects.'||slug)::ltree)`, r.owner, candidates)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var slug string
		if err := rows.Scan(&slug); err != nil {
			return nil, err
		}
		out[slug] = true
	}
	return out, rows.Err()
}

func (r renderReader) Index(ctx context.Context, project string) ([]recall.IndexEntry, bool, error) {
	e, _, overflow, err := r.IndexDetails(ctx, project)
	return e, overflow > 0, err
}

func (r renderReader) IndexDetails(ctx context.Context, project string) ([]recall.IndexEntry, []string, int, error) {
	var subtree *string
	if project != "" {
		if err := recall.ValidSlug(project); err != nil {
			return nil, nil, 0, err
		}
		path := "projects." + project
		subtree = &path
	}
	ctx, done := r.queryContext(ctx)
	defer done()
	const limit = 2000
	rows, err := r.tx.Query(ctx, `SELECT left(path::text,10240), left(name,10240), left(split_part(body, chr(10), 1), 640),id::text,count(*) OVER()
		FROM conversations.memory
		WHERE owner_user_id = $1 AND deleted_at IS NULL
		  AND (valid_until IS NULL OR valid_until > now())
		  AND (path <@ 'user' OR path <@ $2::text::ltree)
		  AND NOT (path ~ 'projects.*{1}' AND name = 'identity')
          AND NOT (path ~ 'user.auto-load.*' OR path ~ 'projects.*{1}.auto-load.*' OR path ~ '*.tasks.*')
		ORDER BY path::text COLLATE "C", name COLLATE "C", id
		LIMIT $3`, r.owner, subtree, limit)
	if err != nil {
		return nil, nil, 0, err
	}
	defer rows.Close()
	var entries []recall.IndexEntry
	var ids []string
	var count int
	for rows.Next() {
		var e recall.IndexEntry
		var id string
		if err := rows.Scan(&e.Path, &e.Name, &e.Hook, &id, &count); err != nil {
			return nil, nil, 0, err
		}
		entries = append(entries, e)
		ids = append(ids, id)
	}
	return entries, ids, count - len(entries), rows.Err()
}

func (r renderReader) Directory(ctx context.Context) ([]recall.DirEntry, error) {
	e, _, err := r.DirectoryDetails(ctx)
	return e, err
}

func (r renderReader) DirectoryDetails(ctx context.Context) ([]recall.DirEntry, int, error) {
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, renderProjectNamesCTE+`
  SELECT n.slug, coalesce(left(split_part(m.body, chr(10), 1), 640), ''),n.total
  FROM (SELECT slug,count(*) OVER() AS total FROM names ORDER BY slug COLLATE "C" LIMIT 500) n
  LEFT JOIN conversations.memory m ON m.owner_user_id = $1 AND m.deleted_at IS NULL
    AND (m.valid_until IS NULL OR m.valid_until > now())
    AND m.path = ('projects.' || n.slug)::ltree AND m.name = 'about'
  ORDER BY n.slug COLLATE "C"`, r.owner)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var entries []recall.DirEntry
	var count int
	for rows.Next() {
		var e recall.DirEntry
		if err := rows.Scan(&e.Slug, &e.About, &count); err != nil {
			return nil, 0, err
		}
		entries = append(entries, e)
	}
	return entries, max(0, count-len(entries)), rows.Err()
}
