// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/childstore"
)

// SetContextWarned changes only the warning flag, and only on a live row.
func (s *Store) SetContextWarned(ctx context.Context, childID string, warned bool) error {
	if _, err := s.pool.Exec(ctx, `UPDATE conversations.child SET context_warned = $2
 WHERE child_id = $1 AND closed_at IS NULL`, childID, warned); err != nil {
		return fmt.Errorf("childstoredb: set context warned %s: %w", childID, err)
	}
	return nil
}

// ContextWarned reads the flag on a live row. Closed and missing rows both
// return childstore.ErrNotFound rather than reporting an unset flag.
func (s *Store) ContextWarned(ctx context.Context, childID string) (bool, error) {
	var warned bool
	err := s.pool.QueryRow(ctx, `SELECT context_warned FROM conversations.child
 WHERE child_id = $1 AND closed_at IS NULL`, childID).Scan(&warned)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, childstore.ErrNotFound
	}
	if err != nil {
		return false, fmt.Errorf("childstoredb: read context warned %s: %w", childID, err)
	}
	return warned, nil
}
