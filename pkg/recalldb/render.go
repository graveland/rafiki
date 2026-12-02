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
	Instructions(context.Context, string, bool) ([]recall.InstructionEntry, recall.ScanRemainder, error)
	RenderPending(context.Context, string) ([]recall.PendingMemory, error)
	Identities(context.Context) ([]recall.ProjectIdentity, error)
	ProjectNames(ctx context.Context) (map[string]bool, error)
	ExistingProjects(context.Context, []string) (map[string]bool, error)
	Index(ctx context.Context, project string) ([]recall.IndexEntry, bool, error)
	IndexDetails(context.Context, string) ([]recall.IndexEntry, []string, recall.ScanRemainder, error)
	Directory(ctx context.Context) ([]recall.DirEntry, error)
	DirectoryDetails(context.Context) ([]recall.DirEntry, recall.ScanRemainder, error)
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

const renderSourceLimit = 4096
const renderProjectNamesLimit = 2000
const renderDirectoryLimit = 500
const renderIndexLimit = 2000

const directoryMemoryPredicate = `deleted_at IS NULL AND path <@ 'projects' AND nlevel(path) >= 2
 AND NOT path ~ 'projects.auto-load|shared.*'
 AND (published OR (name='identity' AND nlevel(path)=2))`
const directoryTaskPredicate = `scope <@ 'projects' AND nlevel(scope) >= 2 AND NOT scope ~ 'projects.auto-load|shared.*'`

// Seek strictly beyond the previous slug (not its next memory). Keep the
// candidate bound even if an entire slug has expired, and probe its exact
// unexpired range independently, using the same partial directory index.
const renderProjectNamesCTE = `WITH RECURSIVE memory_slugs(slug,n) AS (
 SELECT '' COLLATE "C",0
 UNION ALL
 SELECT next.slug,s.n+1 FROM memory_slugs s CROSS JOIN LATERAL (
  SELECT subpath(path,1,1)::text COLLATE "C" AS slug FROM conversations.memory
  WHERE owner_user_id=$1 AND ` + directoryMemoryPredicate + ` AND subpath(path,1,1)::text COLLATE "C">s.slug
  ORDER BY slug LIMIT 1
 ) next WHERE s.n<$3
), task_slugs(slug,n) AS (
 SELECT '' COLLATE "C",0
 UNION ALL
 SELECT next.slug,s.n+1 FROM task_slugs s CROSS JOIN LATERAL (
  SELECT subpath(scope,1,1)::text COLLATE "C" AS slug FROM conversations.tasks
  WHERE owner_user_id=$1 AND ` + directoryTaskPredicate + ` AND subpath(scope,1,1)::text COLLATE "C">s.slug
  ORDER BY slug LIMIT 1
 ) next WHERE s.n<$3
), names AS (
 SELECT s.slug FROM memory_slugs s WHERE s.n>0 AND EXISTS (
  SELECT 1 FROM conversations.memory WHERE owner_user_id=$1 AND ` + directoryMemoryPredicate + `
    AND subpath(path,1,1)::text COLLATE "C"=s.slug AND coalesce(valid_until,'infinity'::timestamptz)>now() LIMIT 1 OFFSET 0
 )
 UNION
 SELECT slug FROM task_slugs WHERE n>0
), sampled AS (
 SELECT EXISTS (SELECT 1 FROM memory_slugs WHERE n=$3) OR EXISTS (SELECT 1 FROM task_slugs WHERE n=$3) AS capped
)`

// Bound candidate rows before binary sort, hook extraction, and window
// aggregation. The branch for the matched project has its own input budget.
const renderBackgroundPredicate = `deleted_at IS NULL AND instruction_root IS NULL
 AND NOT (path ~ 'projects.*{1}' AND name='identity') AND NOT path ~ '*.tasks.*'
 AND (path <@ 'user' OR path <@ 'projects')`

const renderIndexSQL = `WITH sample AS MATERIALIZED (
 (SELECT id,path,name,valid_until FROM conversations.memory WHERE owner_user_id=$1 AND ` + renderBackgroundPredicate + `
 AND path >= 'user'::ltree AND path < 'user-'::ltree ORDER BY path,name LIMIT $4)
 UNION ALL
 (SELECT id,path,name,valid_until FROM conversations.memory WHERE owner_user_id=$1 AND ` + renderBackgroundPredicate + `
 AND path >= $2::text::ltree AND path < ($2::text||'-')::ltree ORDER BY path,name LIMIT $4)
), prefix AS MATERIALIZED (
 SELECT path,name,id,count(*) OVER() AS total FROM sample
 WHERE (valid_until IS NULL OR valid_until>now())
 ORDER BY path::text COLLATE "C",name COLLATE "C",id LIMIT $3
), sampled AS (
 SELECT count(*) FILTER (WHERE path <@ 'user') >= $4 OR count(*) FILTER (WHERE NOT path <@ 'user') >= $4 AS capped FROM sample
)
 SELECT left(p.path::text,10240),left(p.name,10240),left(split_part(m.body,chr(10),1),640),p.id::text,p.total,s.capped
 FROM sampled s LEFT JOIN prefix p ON true LEFT JOIN LATERAL (SELECT body FROM conversations.memory WHERE id=p.id OFFSET 0) m ON true
 ORDER BY p.path::text COLLATE "C",p.name COLLATE "C",p.id`

func (r renderReader) ProjectNames(ctx context.Context) (map[string]bool, error) {
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, renderProjectNamesCTE+` SELECT slug FROM names ORDER BY slug COLLATE "C" LIMIT $2`, r.owner, renderProjectNamesLimit, renderProjectNamesLimit+1)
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
 WHERE EXISTS (SELECT 1 FROM conversations.memory WHERE owner_user_id=$1 AND deleted_at IS NULL
 AND (published OR (name='identity' AND nlevel(path)=2))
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
	return e, overflow != (recall.ScanRemainder{}), err
}

func (r renderReader) IndexDetails(ctx context.Context, project string) ([]recall.IndexEntry, []string, recall.ScanRemainder, error) {
	var subtree *string
	if project != "" {
		if err := recall.ValidSlug(project); err != nil {
			return nil, nil, recall.ScanRemainder{}, err
		}
		path := "projects." + project
		subtree = &path
	}
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, renderIndexSQL, r.owner, subtree, renderIndexLimit, renderSourceLimit+1)
	if err != nil {
		return nil, nil, recall.ScanRemainder{}, err
	}
	defer rows.Close()
	var entries []recall.IndexEntry
	var ids []string
	var count *int
	var capped bool
	for rows.Next() {
		var path, name, hook, id *string
		if err := rows.Scan(&path, &name, &hook, &id, &count, &capped); err != nil {
			return nil, nil, recall.ScanRemainder{}, err
		}
		if id != nil {
			entries = append(entries, recall.IndexEntry{Path: *path, Name: *name, Hook: *hook})
			ids = append(ids, *id)
		}
	}
	return entries, ids, renderSampleRemainder(count, len(entries), capped), rows.Err()
}

func (r renderReader) Directory(ctx context.Context) ([]recall.DirEntry, error) {
	e, _, err := r.DirectoryDetails(ctx)
	return e, err
}

func (r renderReader) DirectoryDetails(ctx context.Context) ([]recall.DirEntry, recall.ScanRemainder, error) {
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, renderProjectNamesCTE+`
  SELECT n.slug, coalesce(left(split_part(m.body, chr(10), 1), 640), ''),n.total,s.capped
  FROM sampled s LEFT JOIN (SELECT slug,count(*) OVER() AS total FROM names ORDER BY slug COLLATE "C" LIMIT $2) n ON true
  LEFT JOIN LATERAL (SELECT body FROM conversations.memory WHERE owner_user_id = $1 AND deleted_at IS NULL
    AND (valid_until IS NULL OR valid_until > now())
    AND path = ('projects.' || n.slug)::ltree AND name = 'about' LIMIT 1) m ON true
  ORDER BY n.slug COLLATE "C"`, r.owner, renderDirectoryLimit, renderDirectoryLimit+1)
	if err != nil {
		return nil, recall.ScanRemainder{}, err
	}
	defer rows.Close()
	var entries []recall.DirEntry
	var count *int
	var capped bool
	for rows.Next() {
		var slug *string
		var about string
		if err := rows.Scan(&slug, &about, &count, &capped); err != nil {
			return nil, recall.ScanRemainder{}, err
		}
		if slug != nil {
			entries = append(entries, recall.DirEntry{Slug: *slug, About: about})
		}
	}
	return entries, renderSampleRemainder(count, len(entries), capped), rows.Err()
}

func renderSampleRemainder(count *int, shown int, capped bool) recall.ScanRemainder {
	var r recall.ScanRemainder
	if count != nil {
		r.Count = max(0, *count-shown)
	}
	r.Capped = capped
	return r
}
