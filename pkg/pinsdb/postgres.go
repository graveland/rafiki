// SPDX-License-Identifier: Apache-2.0

// Package pinsdb implements pins.Store in PostgreSQL.
package pinsdb

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/pins"
)

type Store struct{ pool *pgxpool.Pool }

var _ pins.Store = (*Store)(nil)

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const columns = `id, child_id, owner_user_id, source, kind, body, path, why, created_at`

const selectLive = `SELECT ` + columns + ` FROM conversations.child_pin
 WHERE child_id = $1 AND deleted_at IS NULL ORDER BY created_at, id`

func newID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("pinsdb: mint pin ID: %w", err)
	}
	return "pin_" + id.String(), nil
}

func (s *Store) Add(ctx context.Context, p pins.Pin) (pins.Pin, error) {
	if p.ID == "" {
		var err error
		if p.ID, err = newID(); err != nil {
			return pins.Pin{}, err
		}
	}
	var createdAt any
	if !p.CreatedAt.IsZero() {
		createdAt = p.CreatedAt
	}
	err := s.pool.QueryRow(ctx, `INSERT INTO conversations.child_pin (`+columns+`)
 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, COALESCE($9::timestamptz, now()))
 RETURNING created_at`, p.ID, p.ChildID, p.OwnerUserID, p.Source, p.Kind, p.Body, p.Path, p.Why, createdAt).Scan(&p.CreatedAt)
	if err != nil {
		return pins.Pin{}, fmt.Errorf("pinsdb: add pin: %w", err)
	}
	return p, nil
}

func (s *Store) Delete(ctx context.Context, childID, id string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE conversations.child_pin SET deleted_at = now()
 WHERE child_id = $1 AND id = $2 AND deleted_at IS NULL`, childID, id)
	if err != nil {
		return fmt.Errorf("pinsdb: delete pin: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return pins.ErrNotFound
	}
	return nil
}

func (s *Store) List(ctx context.Context, childID string) ([]pins.Pin, error) {
	rows, err := s.pool.Query(ctx, selectLive, childID)
	if err != nil {
		return nil, fmt.Errorf("pinsdb: list pins: %w", err)
	}
	ps, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pins.Pin])
	if err != nil {
		return nil, fmt.Errorf("pinsdb: read pins: %w", err)
	}
	return ps, nil
}

func (s *Store) CopyTo(ctx context.Context, fromChildID, toChildID, owner string) (int, error) {
	// Read one ordered snapshot, then insert it atomically with fresh IDs.
	// The new rows share a creation time, and their UUIDv7 IDs preserve source order.
	count := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, selectLive, fromChildID)
		if err != nil {
			return err
		}
		ps, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pins.Pin])
		if err != nil || len(ps) == 0 {
			return err
		}
		batch := &pgx.Batch{}
		for _, p := range ps {
			id, err := newID()
			if err != nil {
				return err
			}
			batch.Queue(`INSERT INTO conversations.child_pin (`+columns+`)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())`, id, toChildID, owner,
				p.Source, p.Kind, p.Body, p.Path, p.Why)
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
		count = len(ps)
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("pinsdb: copy pins: %w", err)
	}
	return count, nil
}
