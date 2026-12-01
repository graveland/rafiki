// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/recall"
)

// ErrMemoryBlockExists means an artifact has already been stored for the child.
var ErrMemoryBlockExists = errors.New("recall: child memory block already exists")

// PutMemoryBlock persists an immutable artifact, including the caller's digest.
func (s *Store) PutMemoryBlock(ctx context.Context, b recall.MemoryBlock) error {
	_, err := s.InsertMemoryBlock(ctx, b)
	return err
}

// InsertMemoryBlock returns the inserting transaction's identity even if its
// commit acknowledgement is lost. Only that attempt may remove the row.
func (s *Store) InsertMemoryBlock(ctx context.Context, b recall.MemoryBlock) (insertion string, retErr error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer finishMemoryBlockTx(ctx, tx, &retErr)
	if err := lockMemoryBlockAttempt(ctx, tx, b.ChildID); err != nil {
		return "", err
	}
	err = tx.QueryRow(ctx, `INSERT INTO conversations.child_memory_block
  (child_id, owner_user_id, renderer_version, project, match_rule, eligible, digest, body)
  VALUES ($1, nullif($2, '')::uuid, $3, nullif($4, ''), $5, $6, $7, $8)
  ON CONFLICT (child_id) DO NOTHING RETURNING xmin::text`,
		b.ChildID, b.OwnerUserID, b.RendererVersion, b.Project, b.Rule, b.Eligible, b.Digest, b.Body).Scan(&insertion)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrMemoryBlockExists
	}
	if err != nil {
		return "", err
	}
	return insertion, tx.Commit(ctx)
}

// DiscardMemoryBlock compensates a failed spawn, never a competing insert or a
// child with an initial record (including a lost acknowledgement of that row).
func (s *Store) DiscardMemoryBlock(ctx context.Context, childID, insertion string) (retErr error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer finishMemoryBlockTx(ctx, tx, &retErr)
	if err := lockMemoryBlockAttempt(ctx, tx, childID); err != nil {
		return err
	}
	// A failed record write may still be committing. Take the read snapshot
	// only after any such writer drops its table lock. Only compensation takes
	// this lock, and its caller bounds the wait.
	if _, err := tx.Exec(ctx, `LOCK TABLE conversations.child IN SHARE MODE`); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM conversations.child_memory_block AS block
  WHERE block.child_id = $1 AND block.xmin = $2::text::xid
  AND NOT EXISTS (SELECT 1 FROM conversations.child AS child WHERE child.child_id = block.child_id)`, childID, insertion)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Rollback after Commit normally returns ErrTxClosed. On an early return,
// keep the operation error as well as any unexpected rollback failure.
func finishMemoryBlockTx(ctx context.Context, tx pgx.Tx, retErr *error) {
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		*retErr = errors.Join(*retErr, fmt.Errorf("roll back memory block transaction: %w", err))
	}
}

func lockMemoryBlockAttempt(ctx context.Context, tx pgx.Tx, childID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "rafiki:memory-block:"+childID)
	return err
}

// MemoryBlock distinguishes a missing legacy artifact from a stored empty block.
func (s *Store) MemoryBlock(ctx context.Context, childID string) (recall.MemoryBlock, bool, error) {
	var b recall.MemoryBlock
	err := s.pool.QueryRow(ctx, `SELECT child_id, coalesce(owner_user_id::text, ''), renderer_version,
		coalesce(project, ''), match_rule, eligible, digest, body
		FROM conversations.child_memory_block WHERE child_id = $1`, childID).
		Scan(&b.ChildID, &b.OwnerUserID, &b.RendererVersion, &b.Project, &b.Rule, &b.Eligible, &b.Digest, &b.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return recall.MemoryBlock{}, false, nil
	}
	if err != nil {
		return recall.MemoryBlock{}, false, err
	}
	return b, true, nil
}
