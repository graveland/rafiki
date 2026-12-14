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
const open = `phase IN ('admitted', 'draining', 'relaunching', 'delivering', 'failed')`
const child = `conversations.child`

// FOR UPDATE serializes with adoption/closure. A plain join could see the
// previous owner while an adoption is committing.
const owned = `closed_at IS NULL AND coalesce(daemon_id,'') = `

func scan(row pgx.Row) (op compactops.Op, err error) {
	err = row.Scan(&op.ID, &op.ChildID, &op.OwnerUserID, &op.DaemonID, &op.ChildKind, &op.Phase,
		&op.Handover, &op.HandoverSource, &op.HandoverRef, &op.PinsDigest, &op.HeadNodeID,
		&op.BoundaryNodeID, &op.NewSessionID, &op.Error, &op.CreatedAt, &op.UpdatedAt)
	return op, err
}

func (s *Store) Admit(ctx context.Context, op compactops.Op) (compactops.Op, error) {
	if op.ID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return compactops.Op{}, fmt.Errorf("compactopsdb: mint operation ID: %w", err)
		}
		op.ID = "cop_" + id.String()
	}
	var admitted compactops.Op
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var subject string
		err := tx.QueryRow(ctx, `SELECT child_id FROM `+child+` WHERE child_id = $1 AND `+owned+`$2
   AND coalesce(owner_user_id::text,'') = $3 AND kind = $4 FOR UPDATE`,
			op.ChildID, op.DaemonID, op.OwnerUserID, op.ChildKind).Scan(&subject)
		if errors.Is(err, pgx.ErrNoRows) {
			return compactops.ErrOwnership
		}
		if err != nil {
			return err
		}
		admitted, err = scan(tx.QueryRow(ctx, `INSERT INTO `+table+` (`+columns+`)
 VALUES ($1, $2, $3, $4, $5, 'admitted', $6, $7, $8, $9, $10, '', '', '', now(), now())
 ON CONFLICT DO NOTHING RETURNING `+columns, op.ID, op.ChildID, op.OwnerUserID, op.DaemonID,
			op.ChildKind, op.Handover, op.HandoverSource, op.HandoverRef, op.PinsDigest, op.HeadNodeID))
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// A fresh READ COMMITTED statement sees an exactly concurrent ID insert.
		admitted, err = scan(tx.QueryRow(ctx, selectOp+` WHERE id = $1`, op.ID))
		if errors.Is(err, pgx.ErrNoRows) {
			return compactops.ErrBusy
		}
		if err != nil {
			return err
		}
		if admitted.ChildID != op.ChildID || admitted.OwnerUserID != op.OwnerUserID {
			return compactops.ErrIDConflict
		}
		return nil
	})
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

func (s *Store) Open(ctx context.Context, childID string) (compactops.Op, bool, error) {
	return optionalRow(s.pool.QueryRow(ctx, selectOp+` WHERE child_id = $1 AND `+open, childID))
}

// FailedErrors supplies only the display fact, not the stored hand-over.
func (s *Store) FailedErrors(ctx context.Context, childIDs []string) (map[string]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT child_id, error FROM `+table+` WHERE phase = 'failed' AND child_id = ANY($1)`, childIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var id, message string
		if err := rows.Scan(&id, &message); err != nil {
			return nil, err
		}
		out[id] = message
	}
	return out, rows.Err()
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

// Only the current owner of the durable child can advance, including after
// adoption. The op's daemon_id records the last writer, not authority.
const lockForOp = `WITH owned_child AS MATERIALIZED (
 SELECT child_id FROM ` + child + ` WHERE child_id = (SELECT child_id FROM ` + table + ` WHERE id = $1)
 AND ` + owned + `$7 FOR UPDATE) `
const advanceSQL = lockForOp + `UPDATE ` + table + ` SET phase = $3,
 boundary_node_id = COALESCE($4, boundary_node_id), new_session_id = COALESCE($5, new_session_id),
 error = COALESCE($6, error), daemon_id = $7, updated_at = `
const phaseCAS = ` WHERE id = $1 AND phase = $2 AND child_id = (SELECT child_id FROM owned_child)`

func (s *Store) Advance(ctx context.Context, id, daemonID string, from, to compactops.Phase, set compactops.Fields) (compactops.Op, error) {
	if set.UpdatedAt != nil {
		return compactops.Op{}, compactops.ErrTimestamp
	}
	op, err := scan(s.pool.QueryRow(ctx, advanceSQL+`now()`+phaseCAS+` RETURNING `+columns,
		id, from, to, set.BoundaryNodeID, set.NewSessionID, set.Error, daemonID))
	if errors.Is(err, pgx.ErrNoRows) {
		return compactops.Op{}, compactops.ErrPhase
	}
	if err != nil {
		return compactops.Op{}, fmt.Errorf("compactopsdb: advance operation: %w", err)
	}
	return op, nil
}

// AdvanceTx is strict even on replay: ErrPhase MUST abort the append, never
// allow a second root to commit. After an uncertain commit, use DoneBoundary
// on a fresh context and verify the persisted witness instead of re-appending.
func AdvanceTx(ctx context.Context, x conv.TxExec, id, daemonID string, from, to compactops.Phase, set compactops.Fields) error {
	if set.UpdatedAt == nil || set.UpdatedAt.IsZero() {
		return compactops.ErrTimestamp
	}
	n, err := x.Exec(ctx, advanceSQL+`$8::timestamptz`+phaseCAS,
		id, from, to, set.BoundaryNodeID, set.NewSessionID, set.Error, daemonID, *set.UpdatedAt)
	if err != nil {
		return fmt.Errorf("compactopsdb: advance operation in transaction: %w", err)
	}
	if n != 1 {
		return compactops.ErrPhase
	}
	return nil
}

func (s *Store) DoneBoundary(ctx context.Context, id, daemonID string) (string, error) {
	var boundary string
	err := s.pool.QueryRow(ctx, `SELECT boundary_node_id FROM `+table+` WHERE id = $1
 AND phase = 'done' AND boundary_node_id <> '' AND child_id IN
 (SELECT child_id FROM `+child+` WHERE `+owned+`$2)`, id, daemonID).Scan(&boundary)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", compactops.ErrPhase
	}
	if err != nil {
		return "", fmt.Errorf("compactopsdb: read committed boundary: %w", err)
	}
	return boundary, nil
}

func (s *Store) CancelOpen(ctx context.Context, childID, daemonID, reason string) (compactops.Op, bool, error) {
	return optionalRow(s.pool.QueryRow(ctx, `WITH owned_child AS MATERIALIZED (
 SELECT child_id FROM `+child+` WHERE child_id = $1 AND `+owned+`$2 FOR UPDATE)
 UPDATE `+table+` SET phase = 'cancelled', daemon_id = $2, error = $3, updated_at = now()
 WHERE child_id = (SELECT child_id FROM owned_child) AND `+open+` RETURNING `+columns, childID, daemonID, reason))
}

func (s *Store) ForDaemon(ctx context.Context, daemonID string) ([]compactops.Op, error) {
	rows, err := s.pool.Query(ctx, selectOp+` WHERE child_id IN
 (SELECT child_id FROM `+child+` WHERE `+owned+`$1) AND `+open+` ORDER BY created_at, id`, daemonID)
	if err != nil {
		return nil, fmt.Errorf("compactopsdb: list daemon operations: %w", err)
	}
	ops, err := pgx.CollectRows(rows, pgx.RowToStructByPos[compactops.Op])
	if err != nil {
		return nil, fmt.Errorf("compactopsdb: read daemon operations: %w", err)
	}
	return ops, nil
}
