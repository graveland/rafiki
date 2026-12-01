// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"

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
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrMemoryBlockExists
	}
	return nil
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
