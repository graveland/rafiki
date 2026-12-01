// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

type memoryBlockRollbackTx struct {
	pgx.Tx
	err error
}

func (tx memoryBlockRollbackTx) Rollback(context.Context) error { return tx.err }

func TestMemoryBlockRollbackErrors(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := t.Context()
	var err error
	finishMemoryBlockTx(ctx, memoryBlockRollbackTx{err: pgx.ErrTxClosed}, &err)
	c.NoError(err, "successful commit with a closed transaction")

	err = ErrMemoryBlockExists
	finishMemoryBlockTx(ctx, memoryBlockRollbackTx{}, &err)
	c.True(err == ErrMemoryBlockExists, "successful rollback preserves the original error")

	rollbackErr := errors.New("connection lost")
	finishMemoryBlockTx(ctx, memoryBlockRollbackTx{err: rollbackErr}, &err)
	c.ErrorIs(err, ErrMemoryBlockExists, "operation error is still discoverable")
	c.ErrorIs(err, rollbackErr, "rollback failure is discoverable")

	err = nil
	finishMemoryBlockTx(ctx, memoryBlockRollbackTx{err: fmt.Errorf("already finished: %w", pgx.ErrTxClosed)}, &err)
	c.NoError(err, "wrapped sentinel is also expected")
}

func TestMemoryBlockImmutableRoundTrip(t *testing.T) {
	s, pool := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	owner := insertUser(t, pool, uuid.NewString())
	b := recall.MemoryBlock{
		ChildID: "c_" + uuid.NewString(), OwnerUserID: owner, RendererVersion: recall.RendererVersion,
		Project: "demo", Rule: recall.RuleRepoName, Eligible: true,
		Digest: []byte("caller-supplied digest"), Body: "# Memory\nrendered bytes\n",
	}
	_, found, err := s.MemoryBlock(ctx, b.ChildID)
	c.NoError(err, "legacy lookup")
	c.False(found, "missing artifact")
	c.NoError(s.PutMemoryBlock(ctx, b), "insert artifact before its child exists")
	other := b
	other.Body = "replacement"
	c.ErrorIs(s.PutMemoryBlock(ctx, other), ErrMemoryBlockExists, "refuse overwrite")
	got, found, err := s.MemoryBlock(ctx, b.ChildID)
	c.NoError(err, "read persisted artifact")
	c.True(found, "artifact present")
	c.EqDeep(b, got, "stored bytes and digest are unchanged")
}

func TestMemoryBlockIneligibleFound(t *testing.T) {
	s, _ := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	digest := sha256.Sum256(nil)
	b := recall.MemoryBlock{ChildID: "c_" + uuid.NewString(), RendererVersion: recall.RendererVersion, Rule: recall.RuleNone, Digest: digest[:]}
	c.NoError(s.PutMemoryBlock(ctx, b), "insert ineligible artifact with nullable fields")
	got, found, err := s.MemoryBlock(ctx, b.ChildID)
	c.NoError(err, "read ineligible artifact")
	c.True(found, "deliberately empty artifact is present")
	c.EqDeep(b, got, "round trip with no owner, project or body")
}

func TestMemoryBlockOrphanSweepLimitsEachPass(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child_memory_block
  (child_id, renderer_version, match_rule, eligible, digest, body, created_at)
  SELECT 'c_orphan_' || n, 1, 'none', false, ''::bytea, '', now() - interval '25 hours'
  FROM generate_series(1, $1::int) n`, memoryBlockSweepBatch+1)
	ck.NoError(err)
	n, err := s.SweepOrphanMemoryBlocks(ctx)
	ck.NoError(err)
	ck.Eq(int64(memoryBlockSweepBatch), n)
	n, err = s.SweepOrphanMemoryBlocks(ctx)
	ck.NoError(err)
	ck.Eq(int64(1), n)
}
