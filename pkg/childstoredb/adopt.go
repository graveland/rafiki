// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/childstore"
)

var (
	ErrAdoptSource  = errors.New("adoption source is not readable by the destination owner")
	ErrAdoptCycle   = errors.New("adoption destination cannot descend from its source")
	ErrAdoptRemote  = errors.New("adoption requires the source and its open workers on this daemon")
	ErrAdoptBridge  = errors.New("adoption cannot reparent through a closed intermediate child")
	ErrAdoptSandbox = errors.New("adoption cannot detach workers from a sandboxed coordinator")
	ErrAdoptNative  = errors.New("adoption cannot detach a Claude Code Task child from its process")
)

// AdoptedChild is the committed lineage projection, not a writable snapshot.
// Only direct children get a new parent; the remaining rows get the new root.
type AdoptedChild struct {
	ID     string
	Parent string
	Root   string
}

// AdoptChildrenTx stages the lineage update alongside any schedule transfer.
// Batch writes only the lineage keys: full-row writes would race with child
// exit/status/pin updates. Ordinary Upsert preserves both keys on conflict.
func AdoptChildrenTx(ctx context.Context, tx pgx.Tx, source, dest, daemonID string) ([]AdoptedChild, error) {
	// Prevent inserts (including phantoms), closes, and renames between the
	// subtree read and write. This short lock is held only at spawn commit.
	if _, err := tx.Exec(ctx, `LOCK TABLE conversations.child IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return nil, fmt.Errorf("lock child lineage: %w", err)
	}
	var root string
	var sameOwner, local, sandboxed bool
	err := tx.QueryRow(ctx, `SELECT coalesce(nullif(d.root_id, ''), d.child_id),
		s.owner_user_id IS NOT DISTINCT FROM d.owner_user_id,
		coalesce(s.daemon_id, '') IN ('', $3),
		coalesce(s.labels->>'rafiki/sandbox' = '1', false)
		FROM conversations.child s JOIN conversations.child d ON d.child_id=$2
		WHERE s.child_id=$1 AND d.closed_at IS NULL`, source, dest, daemonID).Scan(&root, &sameOwner, &local, &sandboxed)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !sameOwner) {
		return nil, ErrAdoptSource
	}
	if err != nil {
		return nil, fmt.Errorf("read adoption endpoints: %w", err)
	}
	if !local {
		return nil, ErrAdoptRemote
	}
	if sandboxed {
		return nil, ErrAdoptSandbox
	}
	var cycle bool
	if err := tx.QueryRow(ctx, `WITH RECURSIVE ancestors(id) AS (
		SELECT $2::text UNION SELECT c.parent_id FROM ancestors a JOIN conversations.child c
		ON c.child_id = a.id WHERE c.parent_id IS NOT NULL
	) SELECT EXISTS (SELECT 1 FROM ancestors WHERE id = $1)`, source, dest).Scan(&cycle); err != nil {
		return nil, fmt.Errorf("check adoption cycle: %w", err)
	}
	if cycle {
		return nil, ErrAdoptCycle
	}
	rows, err := tx.Query(ctx, `WITH RECURSIVE tree(id, closed_bridge, path) AS (
		SELECT c.child_id, false, ARRAY[c.child_id] FROM conversations.child c
		 WHERE c.parent_id=$1 AND c.closed_at IS NULL
		UNION ALL
		SELECT c.child_id, t.closed_bridge OR p.closed_at IS NOT NULL, t.path || c.child_id
		  FROM tree t JOIN conversations.child c ON c.parent_id=t.id
		  JOIN conversations.child p ON p.child_id=t.id
		 WHERE NOT (c.child_id = ANY(t.path))
	) SELECT c.child_id, c.parent_id, t.closed_bridge,
		coalesce(c.daemon_id,'') IN ('', $3), c.owner_user_id IS NOT DISTINCT FROM d.owner_user_id,
		position(':' in c.child_id) > 0
		FROM tree t JOIN conversations.child c ON c.child_id=t.id
		JOIN conversations.child d ON d.child_id=$2 WHERE c.closed_at IS NULL
		ORDER BY c.child_id`, source, dest, daemonID)
	if err != nil {
		return nil, fmt.Errorf("read adoptable subtree: %w", err)
	}
	defer rows.Close()
	var changes []AdoptedChild
	for rows.Next() {
		var row AdoptedChild
		var bridge, local, owner, native bool
		if err := rows.Scan(&row.ID, &row.Parent, &bridge, &local, &owner, &native); err != nil {
			return nil, fmt.Errorf("read adopted child: %w", err)
		}
		switch {
		case !owner:
			return nil, ErrAdoptSource
		case !local:
			return nil, ErrAdoptRemote
		case bridge:
			return nil, ErrAdoptBridge
		case native && row.Parent == source:
			return nil, ErrAdoptNative
		}
		if row.Parent == source {
			row.Parent = dest
		}
		row.Root = root
		changes = append(changes, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read adoptable subtree: %w", err)
	}
	for _, row := range changes {
		if _, err := tx.Exec(ctx, `UPDATE conversations.child SET labels=labels ||
			jsonb_build_object('rafiki/parent', $2::text, 'rafiki/root', $3::text), updated_at=now()
			WHERE child_id=$1`, row.ID, row.Parent, row.Root); err != nil {
			if isSiblingNameViolation(err) {
				return nil, fmt.Errorf("adopt child %s: %w", row.ID, childstore.ErrNameTaken)
			}
			return nil, fmt.Errorf("write lineage for %s: %w", row.ID, err)
		}
	}
	return changes, nil
}
