// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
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
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE conversations.memory SET deleted_at=now(),deleted_by_kind=$3,deleted_by_user=$1::uuid,
 delete_batch_id=$4::uuid,moved_to_memory_id=nullif($5,'')::uuid
 WHERE owner_user_id=$1::uuid AND id=$2::uuid AND deleted_at IS NULL AND pending_body IS NULL`, owner, id, string(a.Kind), batch, destination)
	if err == nil && tag.RowsAffected() != 1 {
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
	if expected == nil || *expected < 0 {
		return recall.DeleteTreeResult{}, nil, recall.ErrExpectedCount
	}
	if err := recall.ValidPath(path); err != nil {
		return recall.DeleteTreeResult{}, nil, err
	}
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return recall.DeleteTreeResult{}, nil, err
	}
	labels := strings.Split(path, ".")
	if a.Kind != recall.ActorHuman && (a.Kind != recall.ActorTopLevelAgent || len(labels) < 3 || recall.ClassifyKey(path, "") != recall.KeyOrdinary) {
		return recall.DeleteTreeResult{}, nil, recall.ErrProtectedMemory
	}
	b := memorySubtree(owner, path, 0)
	var result recall.DeleteTreeResult
	var keys []recall.MemoryKey
	_, err = s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		rows, err := lockDeleteRows(ctx, tx, b.String(), b.args...)
		if err != nil {
			return recall.Memory{}, err
		}
		count := int64(len(rows))
		if count != int64(*expected) {
			result.ActualCount = &count
			return recall.Memory{}, nil
		}
		if count > 25 {
			return recall.Memory{}, recall.ErrLifecycleConflict
		}
		keys, err = deleteGuardedRows(ctx, tx, owner, a, rows)
		if err == nil {
			result.Deleted = int32(count)
		}
		return recall.Memory{}, err
	})
	if err != nil {
		return recall.DeleteTreeResult{}, nil, err
	}
	return result, keys, nil
}

// DeleteMemoriesByID is the guarded legacy bulk delete. Malformed and unknown
// IDs are ignored; every matching row is authorized before any stamp is made.
func (s *Store) DeleteMemoriesByID(ctx context.Context, owner string, ids []string) ([]recall.MemoryKey, error) {
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return nil, err
	}
	if len(ids) > 25 {
		return nil, recall.ErrLifecycleConflict
	}
	valid := make([]uuid.UUID, 0, len(ids))
	for _, id := range ids {
		if uid, err := uuid.Parse(id); err == nil {
			valid = append(valid, uid)
		}
	}
	if len(valid) == 0 {
		return nil, nil
	}
	var result []recall.MemoryKey
	_, err = s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		rows, err := lockDeleteRows(ctx, tx, `owner_user_id=$1::uuid AND id=ANY($2::uuid[]) AND deleted_at IS NULL`, owner, valid)
		if err != nil {
			return recall.Memory{}, err
		}
		result, err = deleteGuardedRows(ctx, tx, owner, a, rows)
		return recall.Memory{}, err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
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

func deleteGuardedRows(ctx context.Context, tx pgx.Tx, owner string, a recall.Actor, rows []lockedDeleteRow) ([]recall.MemoryKey, error) {
	var keys []recall.MemoryKey
	for _, row := range rows {
		key := recall.MemoryKey{Path: row.Path, Name: row.Name}
		if err := GuardMemoryMutation(ctx, owner, key, row.Pending); err != nil {
			return nil, err
		}
		if a.Kind != recall.ActorHuman && recall.ClassifyKey(row.Path, row.Name) != recall.KeyOrdinary {
			return nil, recall.ErrProtectedMemory
		}
		keys = append(keys, key)
	}
	batch := uuid.NewString()
	for _, row := range rows {
		if err := StampMemoryTombstone(ctx, tx, owner, row.ID, batch, ""); err != nil {
			return nil, err
		}
	}
	return keys, nil
}
