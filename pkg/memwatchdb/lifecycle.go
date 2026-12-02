// SPDX-License-Identifier: Apache-2.0

package memwatchdb

import (
	"context"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/recall"
)

const LifecycleRefreshText = "Watched memory or task data changed. Refresh your watched prefixes before relying on your previous view."

// EnlistLifecycleRefresh writes one constant inbox fragment per eligible
// watcher in the mutation's own transaction. No body or count is persisted in
// the notice. The path arrays are exact old/new receipt paths, not tree roots.
func EnlistLifecycleRefresh(ctx context.Context, tx pgx.Tx, owner, writer string, changes []recall.Change) error {
	var paths []string
	seen := make(map[string]struct{})
	for _, ch := range changes {
		if ch.HumanOnly() {
			continue
		}
		if _, ok := seen[ch.Path]; !ok {
			seen[ch.Path] = struct{}{}
			paths = append(paths, ch.Path)
		}
	}
	if len(paths) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `WITH affected AS MATERIALIZED (
  SELECT path::ltree AS path FROM unnest($3::text[]) AS k(path)
 ), recipients AS (
  SELECT DISTINCT w.child_id FROM affected a
  JOIN conversations.memory_watch w ON w.owner_user_id=$1::uuid AND w.closed_at IS NULL AND w.prefix @> a.path
  JOIN conversations.child c ON c.child_id=w.child_id AND c.owner_user_id=w.owner_user_id AND c.closed_at IS NULL
   AND c.status <> 'exited' WHERE w.child_id <> $2
 ) INSERT INTO conversations.agent_inbox (id,child_id,mode,source,coalesce_key,body)
   SELECT uuidv7()::text,child_id,'prompt',$4,$5,$6 FROM recipients ORDER BY child_id`, owner, writer, paths, string(inject.KindMemory), inbox.MemoryRefreshKey, LifecycleRefreshText)
	return err
}

// PendingLifecycleRefresh asks about one bounded page of locally owned live
// children. It reads only actual persisted refresh rows, never infers wakeups
// from tree edits. The standard inbox owns consumption and replay.
func (s *Store) PendingLifecycleRefresh(ctx context.Context, children []string) ([]string, error) {
	if len(children) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT id FROM unnest($1::text[]) AS c(id) WHERE EXISTS (
  SELECT 1 FROM conversations.agent_inbox i WHERE i.child_id=c.id AND i.state='pending' AND i.source=$2 AND i.coalesce_key=$3
 ) ORDER BY id`, children, string(inject.KindMemory), inbox.MemoryRefreshKey)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
