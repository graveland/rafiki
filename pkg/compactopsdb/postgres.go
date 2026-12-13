// SPDX-License-Identifier: Apache-2.0

// Package compactopsdb implements compactops.Store in PostgreSQL.
package compactopsdb

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/conv"
)

type Store struct{ pool *pgxpool.Pool }

var _ compactops.Store = (*Store)(nil)

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const columns = `id, child_id, owner_user_id, daemon_id, child_kind, phase, handover, handover_source,
 handover_ref, pins_digest, head_node_id, boundary_node_id, new_session_id, error, created_at, updated_at`
const table = `conversations.child_compaction`
const selectOp = `SELECT ` + columns + ` FROM ` + table
const unfinished = `phase IN ('admitted', 'draining', 'relaunching', 'delivering')`

func scan(row pgx.Row) (op compactops.Op, err error) {
	err = row.Scan(&op.ID, &op.ChildID, &op.OwnerUserID, &op.DaemonID, &op.ChildKind, &op.Phase,
		&op.Handover, &op.HandoverSource, &op.HandoverRef, &op.PinsDigest, &op.HeadNodeID,
		&op.BoundaryNodeID, &op.NewSessionID, &op.Error, &op.CreatedAt, &op.UpdatedAt)
	return op, err
}

func (s *Store) Admit(ctx context.Context, op compactops.Op) (compactops.Op, error) {
	retriable := op.ID != ""
	if retriable {
		existing, err := s.Get(ctx, op.ID)
		if err == nil && existing.ChildID == op.ChildID && existing.OwnerUserID == op.OwnerUserID {
			return existing, nil
		}
		if err == nil {
			return compactops.Op{}, compactops.ErrBusy
		}
		if !errors.Is(err, compactops.ErrNotFound) {
			return compactops.Op{}, err
		}
	} else {
		id, err := uuid.NewV7()
		if err != nil {
			return compactops.Op{}, fmt.Errorf("compactopsdb: mint operation ID: %w", err)
		}
		op.ID = "cop_" + id.String()
	}
	admitted, err := scan(s.pool.QueryRow(ctx, `INSERT INTO `+table+` (`+columns+`)
 VALUES ($1, $2, $3, $4, $5, 'admitted', $6, $7, $8, $9, $10, $11, $12, $13, now(), now())
 ON CONFLICT DO NOTHING RETURNING `+columns, op.ID, op.ChildID, op.OwnerUserID, op.DaemonID,
		op.ChildKind, op.Handover, op.HandoverSource, op.HandoverRef, op.PinsDigest, op.HeadNodeID,
		op.BoundaryNodeID, op.NewSessionID, op.Error))
	if errors.Is(err, pgx.ErrNoRows) {
		// A fresh statement sees an exactly concurrent admission of the same ID.
		if retriable {
			existing, err := s.Get(ctx, op.ID)
			if err == nil && existing.ChildID == op.ChildID && existing.OwnerUserID == op.OwnerUserID {
				return existing, nil
			}
			if err != nil && !errors.Is(err, compactops.ErrNotFound) {
				return compactops.Op{}, err
			}
		}
		return compactops.Op{}, compactops.ErrBusy
	}
	if err != nil {
		return compactops.Op{}, fmt.Errorf("compactopsdb: admit operation: %w", err)
	}
	return admitted, nil
}

func (s *Store) Get(ctx context.Context, id string) (compactops.Op, error) {
	op, err := scan(s.pool.QueryRow(ctx, selectOp+` WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return compactops.Op{}, compactops.ErrNotFound
	}
	if err != nil {
		return compactops.Op{}, fmt.Errorf("compactopsdb: get operation: %w", err)
	}
	return op, nil
}

func (s *Store) Unfinished(ctx context.Context, childID string) (compactops.Op, bool, error) {
	return optionalRow(s.pool.QueryRow(ctx, selectOp+` WHERE child_id = $1 AND `+unfinished, childID))
}

func optionalRow(row pgx.Row) (compactops.Op, bool, error) {
	op, err := scan(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return compactops.Op{}, false, nil
	}
	if err != nil {
		return compactops.Op{}, false, fmt.Errorf("compactopsdb: read operation: %w", err)
	}
	return op, true, nil
}

const advanceSQL = `UPDATE ` + table + ` SET phase = $3,
 boundary_node_id = COALESCE($4, boundary_node_id), new_session_id = COALESCE($5, new_session_id),
 error = COALESCE($6, error), daemon_id = COALESCE($7, daemon_id), updated_at = `
const phaseCAS = ` WHERE id = $1 AND phase = $2`

func (s *Store) Advance(ctx context.Context, id string, from, to compactops.Phase, set compactops.Fields) (compactops.Op, error) {
	op, err := scan(s.pool.QueryRow(ctx, advanceSQL+`now()`+phaseCAS+` RETURNING `+columns,
		id, from, to, set.BoundaryNodeID, set.NewSessionID, set.Error, set.DaemonID))
	if errors.Is(err, pgx.ErrNoRows) {
		return compactops.Op{}, compactops.ErrPhase
	}
	if err != nil {
		return compactops.Op{}, fmt.Errorf("compactopsdb: advance operation: %w", err)
	}
	return op, nil
}

// AdvanceTx runs the same phase CAS inside a conv.Append Finalize hook.
// It never reads a clock; a lost CAS returns ErrPhase without updating the row.
func AdvanceTx(ctx context.Context, x conv.TxExec, id string, from, to compactops.Phase, set compactops.Fields) error {
	n, err := x.Exec(ctx, advanceSQL+`COALESCE($8::timestamptz, updated_at)`+phaseCAS,
		id, from, to, set.BoundaryNodeID, set.NewSessionID, set.Error, set.DaemonID, set.UpdatedAt)
	if err != nil {
		return fmt.Errorf("compactopsdb: advance operation in transaction: %w", err)
	}
	if n == 0 {
		return compactops.ErrPhase
	}
	return nil
}

func (s *Store) CancelUnfinished(ctx context.Context, childID, reason string) (compactops.Op, bool, error) {
	return optionalRow(s.pool.QueryRow(ctx, `UPDATE `+table+` SET phase = 'cancelled', error = $2, updated_at = now()
 WHERE child_id = $1 AND `+unfinished+` RETURNING `+columns, childID, reason))
}

func (s *Store) ForDaemon(ctx context.Context, daemonID string) ([]compactops.Op, error) {
	rows, err := s.pool.Query(ctx, selectOp+` WHERE daemon_id = $1
 AND phase IN ('admitted', 'draining', 'relaunching', 'delivering', 'failed') ORDER BY created_at, id`, daemonID)
	if err != nil {
		return nil, fmt.Errorf("compactopsdb: list daemon operations: %w", err)
	}
	ops, err := pgx.CollectRows(rows, pgx.RowToStructByPos[compactops.Op])
	if err != nil {
		return nil, fmt.Errorf("compactopsdb: read daemon operations: %w", err)
	}
	return ops, nil
}
