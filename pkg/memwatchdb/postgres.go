// Package memwatchdb stores memory watches in Postgres.
package memwatchdb

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/memwatch"
	"go.graveland.dev/rafiki/pkg/recall"
)

type Store struct{ pool *pgxpool.Pool }

var _ memwatch.Store = (*Store)(nil)

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const columns = `id::text, owner_user_id::text, child_id, prefix::text, created_at`

// Add leaves the open row's id and creation time intact on retries.
func (s *Store) Add(ctx context.Context, owner, childID, prefix string) (memwatch.Watch, error) {
	var w memwatch.Watch
	if err := recall.ValidPath(prefix); err != nil {
		return w, err
	}
	err := s.pool.QueryRow(ctx, `INSERT INTO conversations.memory_watch AS w (owner_user_id, child_id, prefix)
VALUES ($1::uuid, $2, $3::ltree)
ON CONFLICT (child_id, prefix) WHERE closed_at IS NULL DO UPDATE SET prefix = w.prefix
WHERE w.owner_user_id = excluded.owner_user_id
RETURNING `+columns, owner, childID, prefix).Scan(&w.ID, &w.OwnerUserID, &w.ChildID, &w.Prefix, &w.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return w, errors.New("memory watch belongs to another owner")
	}
	return w, err
}

func (s *Store) Remove(ctx context.Context, childID, prefix string) error {
	if err := recall.ValidPath(prefix); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `UPDATE conversations.memory_watch SET closed_at = now()
WHERE child_id = $1 AND prefix = $2::ltree AND closed_at IS NULL`, childID, prefix)
	return err
}

func (s *Store) List(ctx context.Context, childID string) ([]memwatch.Watch, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+columns+` FROM conversations.memory_watch
WHERE child_id = $1 AND closed_at IS NULL ORDER BY prefix`, childID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[memwatch.Watch])
}

const matchOwner = `SELECT DISTINCT child_id FROM conversations.memory_watch
WHERE owner_user_id = $1::uuid AND closed_at IS NULL AND `

func (s *Store) Match(ctx context.Context, owner, path string) ([]string, error) {
	return s.match(ctx, owner, path, matchOwner+`prefix @> $2::ltree`)
}

func (s *Store) MatchSubtree(ctx context.Context, owner, root string) ([]string, error) {
	return s.match(ctx, owner, root, matchOwner+`(prefix @> $2::ltree OR prefix <@ $2::ltree)`)
}

func (s *Store) match(ctx context.Context, owner, path, query string) ([]string, error) {
	rows, err := s.pool.Query(ctx, query, owner, path)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Store) CloseForChild(ctx context.Context, childID string) error {
	_, err := s.pool.Exec(ctx, `UPDATE conversations.memory_watch SET closed_at = now()
WHERE child_id = $1 AND closed_at IS NULL`, childID)
	return err
}
