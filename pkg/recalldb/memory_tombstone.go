// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
	"go.graveland.dev/rafiki/pkg/recall"
)

// MoveMemory tombstones the source and inserts the destination atomically.
func (s *Store) MoveMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w recall.Writer, expectSourceID *string) (recall.Memory, error) {
	return s.transferMemory(ctx, owner, fromPath, fromName, toPath, toName, w, true, expectSourceID)
}

// CopyMemory inserts the destination without changing the source.
func (s *Store) CopyMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w recall.Writer) (recall.Memory, error) {
	return s.transferMemory(ctx, owner, fromPath, fromName, toPath, toName, w, false, nil)
}

func (s *Store) transferMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w recall.Writer, move bool, expectSourceID *string) (recall.Memory, error) {
	if err := guardKey(ctx, owner, fromPath, fromName, false); err != nil {
		return recall.Memory{}, err
	}
	if err := guardKey(ctx, owner, toPath, toName, false); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(toPath); err != nil {
		return recall.Memory{}, err
	}
	var expected uuid.UUID
	if expectSourceID != nil {
		var err error
		expected, err = uuid.Parse(*expectSourceID)
		if err != nil {
			return recall.Memory{}, recall.ErrSourceID
		}
	}
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		src, err := lockMemory(ctx, tx, owner, fromPath, fromName)
		if expectSourceID != nil && (errors.Is(err, recall.ErrNotFound) || (err == nil && src.ID != expected.String())) {
			return recall.Memory{}, recall.ErrSourceMismatch
		}
		if err != nil {
			return recall.Memory{}, err
		}
		if src.pending != nil {
			return recall.Memory{}, recall.ErrPendingLocked
		}
		if move && agentInstruction(ctx, fromPath, fromName) {
			return recall.Memory{}, recall.ErrProtectedMemory
		}
		dst, err := lockMemory(ctx, tx, owner, toPath, toName)
		switch {
		case err == nil && dst.pending != nil:
			return recall.Memory{}, recall.ErrPendingLocked
		case err == nil:
			return recall.Memory{}, recall.ErrExists
		case !errors.Is(err, recall.ErrNotFound):
			return recall.Memory{}, err
		}
		next := src.Memory
		next.Path, next.Name, next.Version = toPath, toName, 1
		if move {
			next.Version = src.Version + 1
		}
		if agentInstruction(ctx, toPath, toName) {
			// Transferring text does not copy authoring metadata onto a proposal.
			next.Meta = nil
		}
		if err := checkMemorySize(len(next.Body)); err != nil {
			return recall.Memory{}, err
		}
		var current lockedMemory
		if move && recall.ClassifyKey(fromPath, fromName) == recall.KeyAnchor {
			// The source mapping is vacated by this same move.
			current.ID = src.ID
		}
		out, err := saveMemory(ctx, tx, owner, next, current, memoryInsert, w)
		if err != nil {
			return recall.Memory{}, err
		}
		if move {
			// Cite a pending destination too: restoration must not duplicate a move
			// while the destination still occupies the name.
			if err := StampMemoryTombstone(ctx, tx, owner, src.ID, uuid.NewString(), out.ID); err != nil {
				return recall.Memory{}, err
			}
		}
		return out, nil
	})
}

// StampMemoryTombstone deletes one previously locked, guarded live row. The
// caller supplies the operation's batch ID and optional move destination.
func StampMemoryTombstone(ctx context.Context, tx pgx.Tx, owner, id, batch, destination string) error {
	return stampMemoryTombstones(ctx, tx, owner, []string{id}, batch, destination)
}

func stampMemoryTombstones(ctx context.Context, tx pgx.Tx, owner string, ids []string, batch, destination string) error {
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE conversations.memory SET deleted_at=clock_timestamp(),deleted_by_kind=$3,deleted_by_user=$1::uuid,
 delete_batch_id=$4::uuid,moved_to_memory_id=nullif($5,'')::uuid
 WHERE owner_user_id=$1::uuid AND id=ANY($2::text[]::uuid[]) AND deleted_at IS NULL AND pending_body IS NULL`, owner, ids, string(a.Kind), batch, destination)
	if err == nil && tag.RowsAffected() != int64(len(ids)) {
		return recall.ErrNotFound
	}
	return err
}

// DeleteMemory deletes a key immediately or proposes its deletion.
func (s *Store) DeleteMemory(ctx context.Context, owner, path, name string) error {
	_, err := s.DeleteMemoryWithReview(ctx, owner, path, name)
	return err
}

var _ recall.MemoryDeleteReviewer = (*Store)(nil)

// DeleteMemoryWithReview returns the disposition of this committed operation.
func (s *Store) DeleteMemoryWithReview(ctx context.Context, owner, path, name string) (recall.ReviewDisposition, error) {
	if err := guardKey(ctx, owner, path, name, false); err != nil {
		return recall.ReviewNone, err
	}
	out, err := s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		m, err := lockMemory(ctx, tx, owner, path, name)
		if err != nil {
			return recall.Memory{}, err
		}
		if m.pending != nil {
			return recall.Memory{}, recall.ErrPendingLocked
		}
		if agentInstruction(ctx, path, name) {
			m.Body = ""
			return proposeMemory(ctx, tx, owner, m.Memory, m.ID)
		}
		return recall.Memory{}, StampMemoryTombstone(ctx, tx, owner, m.ID, uuid.NewString(), "")
	})
	return out.WriteReviewDisposition(), err
}

// DeleteMemoryTree is the guarded legacy tree-delete entrypoint. The Control
// lifecycle adapter owns cap lifting and rich conflicts; this path cannot lift.
func (s *Store) DeleteMemoryTree(ctx context.Context, owner, path string, expected *int32) (recall.DeleteTreeResult, error) {
	result, _, err := s.DeleteMemoryTreeWithKeys(ctx, owner, path, expected)
	return result, err
}

var _ recall.MemoryTreeDeleteObserver = (*Store)(nil)

// DeleteMemoryTreeWithKeys returns the exact transaction-derived member keys
// after commit so the observer does not have to infer them from current rows.
func (s *Store) DeleteMemoryTreeWithKeys(ctx context.Context, owner, path string, expected *int32) (recall.DeleteTreeResult, []recall.MemoryKey, error) {
	r, keys, err := s.deleteMemoryTree(ctx, owner, path, expected, false)
	return recall.DeleteTreeResult{Deleted: int32(r.Memories), ActualCount: r.ActualCount}, keys, err
}

const lifecycleCap = 25

func treeEndpoint(a recall.Actor, path string) error {
	if err := recall.ValidPath(path); err != nil {
		return err
	}
	if a.NamedHuman() {
		return nil
	}
	if a.Kind != recall.ActorTopLevelAgent || strings.Count(path, ".") < 2 || recall.ClassifyKey(path, "") != recall.KeyOrdinary {
		return recall.ErrProtectedMemory
	}
	return nil
}

func (s *Store) DeleteMemoryTreeLifecycle(ctx context.Context, path string, expected *int32, lift bool) (recall.LifecycleResult, []recall.MemoryKey, error) {
	return s.deleteMemoryTree(ctx, recall.ActorFromContext(ctx).OwnerUserID, path, expected, lift)
}

func (s *Store) deleteMemoryTree(ctx context.Context, owner, path string, expected *int32, lift bool) (r recall.LifecycleResult, keys []recall.MemoryKey, err error) {
	if expected == nil || *expected < 0 {
		return r, nil, recall.ErrExpectedCount
	}
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return r, nil, err
	}
	if err = treeEndpoint(a, path); err != nil {
		return r, nil, err
	}
	err = s.lifecycleTx(ctx, owner, func(ctx context.Context, tx pgx.Tx) error {
		if lift && !a.NamedHuman() {
			return recall.ErrProtectedMemory
		}
		b := memorySubtree(owner, path, 0)
		// Count and lock in the same statement snapshot. Counting remains cheap
		// on refusal and takes no row locks. The locking scan cannot admit later
		// inserts; READ COMMITTED rechecks the predicate after a row-lock wait.
		countQuery := `SELECT 1 FROM conversations.memory WHERE ` + b.String()
		if !a.NamedHuman() {
			countQuery += ` LIMIT 26`
		}
		expectArg := b.arg(int64(*expected))
		capArg := b.arg(int64(lifecycleCap))
		liftArg := b.arg(lift)
		result, err := tx.Query(ctx, `WITH initial AS MATERIALIZED (
			SELECT count(*) AS n FROM (`+countQuery+`) candidates
		), locked AS (
			SELECT id::text,path::text,name,pending_body IS NOT NULL AS pending
			FROM conversations.memory WHERE `+b.String()+`
			AND (SELECT n=`+expectArg+` AND (`+liftArg+`::boolean OR n<=`+capArg+`) FROM initial)
			ORDER BY conversations.memory.id FOR UPDATE
		) SELECT initial.n, locked.* FROM initial LEFT JOIN locked ON true`, b.args...)
		if err != nil {
			return err
		}
		var count int64
		var rows []lockedDeleteRow
		for result.Next() {
			var id, path, name *string
			var pending *bool
			if err := result.Scan(&count, &id, &path, &name, &pending); err != nil {
				result.Close()
				return err
			}
			if id != nil {
				rows = append(rows, lockedDeleteRow{*id, *path, *name, *pending})
			}
		}
		if err := result.Err(); err != nil {
			return err
		}
		if !a.NamedHuman() && count > lifecycleCap {
			return recall.ErrLifecycleConflict
		}
		if count != int64(*expected) {
			r.ActualCount = &count
			return nil
		}
		if !lift && count > lifecycleCap {
			return recall.ErrLifecycleConflict
		}
		if locked := int64(len(rows)); locked != count {
			if !a.NamedHuman() {
				return recall.ErrLifecycleConflict
			}
			r.ActualCount = &locked
			return nil
		}
		r.BatchID, keys, err = deleteGuardedRows(ctx, tx, owner, a, rows)
		if err == nil {
			r.Memories = count
			if lift {
				err = memwatchdb.EnlistLifecycleRefresh(ctx, tx, owner, a.ChildID, recall.MemoryDeleteChanges(keys))
			}
		}
		return err
	})
	if err != nil {
		return recall.LifecycleResult{}, nil, err
	}
	return r, keys, nil
}

func (s *Store) DeleteMemoriesByID(ctx context.Context, owner string, ids []string) ([]recall.MemoryKey, error) {
	_, keys, err := s.deleteMemories(ctx, owner, ids, false, true)
	return keys, err
}

func (s *Store) DeleteMemoriesLifecycle(ctx context.Context, ids []string, lift bool) (recall.LifecycleResult, []recall.MemoryKey, error) {
	return s.deleteMemories(ctx, recall.ActorFromContext(ctx).OwnerUserID, ids, lift, false)
}

func (s *Store) deleteMemories(ctx context.Context, owner string, ids []string, lift, legacy bool) (r recall.LifecycleResult, keys []recall.MemoryKey, err error) {
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return r, nil, err
	}
	if legacy && len(ids) > lifecycleCap {
		return r, nil, recall.ErrLifecycleConflict
	}
	valid := make([]uuid.UUID, 0, min(len(ids), lifecycleCap))
	seen := make(map[uuid.UUID]bool)
	bad := false
	for _, id := range ids {
		u, e := uuid.Parse(id)
		if e != nil || u == uuid.Nil {
			bad = true
			continue
		}
		if !seen[u] {
			valid = append(valid, u)
			seen[u] = true
		}
	}
	err = s.lifecycleTx(ctx, owner, func(ctx context.Context, tx pgx.Tx) error {
		if lift && !a.NamedHuman() {
			return recall.ErrProtectedMemory
		}
		if !lift && len(valid) > lifecycleCap {
			return recall.ErrLifecycleConflict
		}
		if bad && (!legacy || !a.NamedHuman()) {
			return recall.ErrProtectedMemory
		}
		const predicate = `owner_user_id=$1::uuid AND id=ANY($2::uuid[]) AND deleted_at IS NULL`
		if !a.NamedHuman() {
			// Never wait on a hidden row: even a lock timeout on a hidden ID would
			// distinguish it from an unknown or foreign ID. The owner lock fences
			// classification and membership until the ordinary rows are acquired.
			rows, err := tx.Query(ctx, `SELECT path::text,name FROM conversations.memory WHERE `+predicate, owner, valid)
			if err != nil {
				return err
			}
			keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[recall.MemoryKey])
			if err != nil {
				return err
			}
			if len(keys) != len(valid) {
				return recall.ErrProtectedMemory
			}
			for _, key := range keys {
				if recall.ClassifyKey(key.Path, key.Name) != recall.KeyOrdinary {
					return recall.ErrProtectedMemory
				}
			}
		}
		rows, err := lockDeleteRows(ctx, tx, predicate, owner, valid)
		if err != nil {
			return err
		}
		if (!legacy || !a.NamedHuman()) && len(rows) != len(valid) {
			return recall.ErrProtectedMemory
		}
		r.BatchID, keys, err = deleteGuardedRows(ctx, tx, owner, a, rows)
		if err == nil {
			r.Memories = int64(len(keys))
			if lift {
				err = memwatchdb.EnlistLifecycleRefresh(ctx, tx, owner, a.ChildID, recall.MemoryDeleteChanges(keys))
			}
		}
		return err
	})
	if err != nil {
		return recall.LifecycleResult{}, nil, err
	}
	return r, keys, nil
}

type lockedDeleteRow struct {
	ID      string
	Path    string
	Name    string
	Pending bool
}

func lockDeleteRows(ctx context.Context, tx pgx.Tx, predicate string, args ...any) ([]lockedDeleteRow, error) {
	rows, err := tx.Query(ctx, `SELECT id::text,path::text,name,pending_body IS NOT NULL FROM conversations.memory WHERE `+predicate+` ORDER BY id FOR UPDATE`, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[lockedDeleteRow])
}

func deleteGuardedRows(ctx context.Context, tx pgx.Tx, owner string, a recall.Actor, rows []lockedDeleteRow) (string, []recall.MemoryKey, error) {
	if len(rows) == 0 {
		return "", nil, nil
	}
	// Classify the entire set before pending checks. In particular, an anchor
	// and an unknown ID have the same outward refusal even beside a pending row.
	if !a.NamedHuman() {
		for _, row := range rows {
			if recall.ClassifyKey(row.Path, row.Name) != recall.KeyOrdinary {
				return "", nil, recall.ErrProtectedMemory
			}
		}
	}
	keys := make([]recall.MemoryKey, 0, len(rows))
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		key := recall.MemoryKey{Path: row.Path, Name: row.Name}
		if err := GuardMemoryMutation(ctx, owner, key, row.Pending); err != nil {
			return "", nil, err
		}
		keys = append(keys, key)
		ids = append(ids, row.ID)
	}
	batch := uuid.NewString()
	if err := stampMemoryTombstones(ctx, tx, owner, ids, batch, ""); err != nil {
		return "", nil, err
	}
	return batch, keys, nil
}
