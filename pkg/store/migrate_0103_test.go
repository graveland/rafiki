// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/multigres/testkit/assert"
)

// TestMigrate0103ContextWarningRange pins the CHECK on the new column against
// real rounding: 0.3 stores as 0.300000011920929, and the bound compares to
// the same real coercion, so both endpoints are accepted and the first value
// past either is refused.
func TestMigrate0103ContextWarningRange(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	c.Require().NoError(Migrate(ctx, pool), "migrate")

	childID := fmt.Sprintf("c_m103%d", time.Now().UnixNano())
	insert := func(level any) error {
		_, err := pool.Exec(ctx, `
			INSERT INTO conversations.child (child_id, kind, status, spawned_at, context_warning)
			VALUES ($1, 'fundi', 'idle', now(), $2)`, childID, level)
		return err
	}
	cleanup := func() {
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.child WHERE child_id = $1`, childID)
	}
	t.Cleanup(cleanup)

	for _, accepted := range []any{nil, "0.3", "0.9", "0.6"} {
		c.NoError(insert(accepted), "context_warning %v must be accepted", accepted)
		cleanup()
	}
	for _, refused := range []string{"0.29", "0.91"} {
		err := insert(refused)
		c.Require().Error(err, "context_warning %s must be refused", refused)
		var pgErr *pgconn.PgError
		c.Require().True(errors.As(err, &pgErr), "context_warning %s: a postgres error, got %v", refused, err)
		c.Eq("23514", pgErr.Code, "CHECK violation code for %s", refused)
		cleanup()
	}
}
