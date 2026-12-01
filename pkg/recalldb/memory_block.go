// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/recall"
)

// ErrMemoryBlockExists means an artifact has already been stored for the child.
var ErrMemoryBlockExists = errors.New("recall: child memory block already exists")

// PutMemoryBlock persists an immutable artifact, including the caller's digest.
func (s *Store) PutMemoryBlock(ctx context.Context, b recall.MemoryBlock) error {
	tag, err := s.pool.Exec(ctx, `INSERT INTO conversations.child_memory_block
  (child_id, owner_user_id, renderer_version, project, match_rule, eligible, digest, body)
  VALUES ($1, nullif($2, '')::uuid, $3, nullif($4, ''), $5, $6, $7, $8)
  ON CONFLICT (child_id) DO NOTHING`,
		b.ChildID, b.OwnerUserID, b.RendererVersion, b.Project, b.Rule, b.Eligible, b.Digest, b.Body)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrMemoryBlockExists
	}
	return err
}

const memoryBlockSweepBatch = 250

// SweepOrphanMemoryBlocks deletes only artifacts older than 24 hours without
// a child row. IDs are not reused, and a closed child still has its row.
// No child-table write lock is needed: this is age-gated housekeeping, not
// compensation racing a possibly-committing initial record write.
func (s *Store) SweepOrphanMemoryBlocks(ctx context.Context) (deleted int64, retErr error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, err
	}
	defer finishMemoryBlockTx(ctx, tx, &retErr)
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '2s'`); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `WITH orphan AS (
  SELECT block.child_id
  FROM conversations.child_memory_block AS block
  WHERE block.created_at < now() - interval '24 hours'
    AND NOT EXISTS (SELECT 1 FROM conversations.child AS child WHERE child.child_id = block.child_id)
  ORDER BY block.created_at, block.child_id
  LIMIT $1
  FOR UPDATE OF block SKIP LOCKED
 )
 DELETE FROM conversations.child_memory_block AS block USING orphan
 WHERE block.child_id = orphan.child_id`, memoryBlockSweepBatch)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Rollback after Commit normally returns ErrTxClosed. On an early return,
// keep the operation error as well as any unexpected rollback failure.
func finishMemoryBlockTx(ctx context.Context, tx pgx.Tx, retErr *error) {
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		*retErr = errors.Join(*retErr, fmt.Errorf("roll back memory block transaction: %w", err))
	}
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
