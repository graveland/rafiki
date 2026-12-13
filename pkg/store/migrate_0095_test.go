// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestMigrate0095DropsPendingQuestion pins the removal: the column a
// top-level agent's agent_report question used to write is gone after Migrate,
// and the down migration brings it back nullable so an older daemon can write
// its own row again.
//
// The column is read AND written by an older daemon's ordinary child
// persistence, which is why the migration drops it rather than leaving it
// unused: a stored question is a record in conversations.question now.
func TestMigrate0095DropsPendingQuestion(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	c.NoError(Migrate(ctx, pool), "migrate")

	columnExists := func() bool {
		var exists bool
		c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			 WHERE table_schema = 'conversations' AND table_name = 'child'
			   AND column_name = 'pending_question')`).Scan(&exists), "probe child.pending_question")
		return exists
	}
	c.False(columnExists(), "conversations.child.pending_question survived 0095")

	// last_turn_error is the other operator-attention column and stays: the
	// display state still derives `failed` from it.
	var kept bool
	c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.columns
		 WHERE table_schema = 'conversations' AND table_name = 'child'
		   AND column_name = 'last_turn_error')`).Scan(&kept), "probe child.last_turn_error")
	c.True(kept, "conversations.child.last_turn_error is missing after Migrate")

	// There is no MigrateTo API, so exercise the down migration directly: a
	// missing or no-op body must fail here rather than silently leaving the
	// column dropped.
	down, err := os.ReadFile("migrations/0095_drop_pending_question.down.sql")
	c.NoError(err, "read down migration")
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatalf("apply down migration: %v", err)
	}
	c.True(columnExists(), "the down migration did not restore conversations.child.pending_question")

	var nullable bool
	c.NoError(pool.QueryRow(ctx, `SELECT is_nullable = 'YES' FROM information_schema.columns
		 WHERE table_schema = 'conversations' AND table_name = 'child'
		   AND column_name = 'pending_question'`).Scan(&nullable),
		"read the restored column's nullability")
	c.True(nullable, "the restored pending_question column must be nullable")
}
