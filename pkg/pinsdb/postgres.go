// SPDX-License-Identifier: Apache-2.0

// Package pinsdb implements pins.Store in PostgreSQL.
package pinsdb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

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

func (s *Store) Add(ctx context.Context, p pins.Pin, policy pins.Policy) (pins.Pin, error) {
	if p.ID == "" {
		var err error
		if p.ID, err = newID(); err != nil {
			return pins.Pin{}, err
		}
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = time.Now()
	}
	p.CreatedAt = p.CreatedAt.UTC().Truncate(time.Microsecond)
	if err := s.insert(ctx, p.ChildID, []pins.Pin{p}, policy); err != nil {
		return pins.Pin{}, err
	}
	return p, nil
}

func (s *Store) AddAll(ctx context.Context, childID, owner string, ordered []pins.Pin, policy pins.Policy) ([]pins.Pin, error) {
	if childID == "" {
		return nil, pins.ErrInvalid
	}
	type key struct {
		kind  pins.Kind
		value string
	}
	seen := make(map[key]bool)
	var added []pins.Pin
	stamp := time.Now().UTC().Truncate(time.Microsecond)
	for _, input := range ordered {
		var k key
		switch {
		case input.Kind == pins.KindText && input.Body != "" && input.Path == "":
			k = key{input.Kind, input.Body}
		case input.Kind == pins.KindMemory && input.Path != "" && input.Body == "":
			k = key{input.Kind, input.Path}
		default:
			return nil, pins.ErrInvalid
		}
		if seen[k] {
			continue
		}
		if len(added) == pins.MaxPins {
			return nil, pins.ErrLimit
		}
		seen[k] = true
		id, err := newID()
		if err != nil {
			return nil, err
		}
		added = append(added, pins.Pin{ID: id, ChildID: childID, OwnerUserID: owner,
			Source: pins.SourceOperator, Kind: input.Kind, Body: input.Body, Path: input.Path,
			Why: input.Why, CreatedAt: stamp.Add(time.Duration(len(added)) * time.Microsecond)})
	}
	if len(added) != 0 {
		if err := s.insert(ctx, childID, added, policy); err != nil {
			return nil, err
		}
	}
	return added, nil
}

// Writers share a transaction-scoped advisory lock even before the child row
// exists (spawn/fork). Hash collisions only serialize unrelated children.
func lockChild(ctx context.Context, tx pgx.Tx, childID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 91996))`, childID)
	return err
}

const admissionAttempts = 4

var errChanged = errors.New("pinsdb: live pins changed during admission")

func (s *Store) insert(ctx context.Context, childID string, added []pins.Pin, policy pins.Policy) error {
	if childID == "" {
		return pins.ErrInvalid
	}
	for range admissionAttempts {
		before, err := s.List(ctx, childID)
		if err != nil {
			return err
		}
		// Resolve/check outside the transaction: the policy may need the same
		// pool, including a pool of size one. No admission decision is made
		// until a fresh locked read proves this is still the exact pin set.
		check := policy.Admit(ctx, before, added)
		err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			if err := lockChild(ctx, tx, childID); err != nil {
				return err
			}
			current, err := list(ctx, tx, childID)
			if err != nil {
				return err
			}
			if !slices.Equal(before, current) {
				return errChanged
			}
			if check != nil {
				return check
			}
			batch := &pgx.Batch{}
			for _, p := range added {
				batch.Queue(`INSERT INTO conversations.child_pin (`+columns+`)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, p.ID, childID, p.OwnerUserID,
					p.Source, p.Kind, p.Body, p.Path, p.Why, p.CreatedAt)
			}
			return tx.SendBatch(ctx, batch).Close()
		})
		if errors.Is(err, errChanged) {
			continue
		}
		if err != nil {
			return fmt.Errorf("pinsdb: insert pins: %w", err)
		}
		return nil
	}
	return pins.ErrAdmissionConflict
}

func (s *Store) Delete(ctx context.Context, childID, id string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockChild(ctx, tx, childID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE conversations.child_pin SET deleted_at = now()
 WHERE child_id = $1 AND id = $2 AND deleted_at IS NULL`, childID, id)
		if err != nil {
			return fmt.Errorf("pinsdb: delete pin: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return pins.ErrNotFound
		}
		return nil
	})
}

func (s *Store) List(ctx context.Context, childID string) ([]pins.Pin, error) {
	return list(ctx, s.pool, childID)
}

func list(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, childID string) ([]pins.Pin, error) {
	rows, err := q.Query(ctx, selectLive, childID)
	if err != nil {
		return nil, fmt.Errorf("pinsdb: list pins: %w", err)
	}
	ps, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pins.Pin])
	if err != nil {
		return nil, fmt.Errorf("pinsdb: read pins: %w", err)
	}
	return ps, nil
}

func (s *Store) CopyTo(ctx context.Context, fromChildID, toChildID, owner string, policy pins.Policy) (int, error) {
	ps, err := s.List(ctx, fromChildID)
	if err != nil || len(ps) == 0 {
		return 0, err
	}
	// Fork pins are instructions for the destination, including pins the
	// original child wrote as notes for itself. Keep the source rows intact.
	stamp := time.Now().UTC().Truncate(time.Microsecond)
	for i := range ps {
		id, err := newID()
		if err != nil {
			return 0, err
		}
		ps[i].ID, ps[i].ChildID, ps[i].OwnerUserID, ps[i].CreatedAt = id, toChildID, owner, stamp
		ps[i].Source = pins.SourceOperator
	}
	if err := s.insert(ctx, toChildID, ps, policy); err != nil {
		return 0, err
	}
	return len(ps), nil
}
