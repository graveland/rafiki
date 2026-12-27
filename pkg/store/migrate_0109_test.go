// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestMigrate0109AddsMessageToolTimes pins 0109: conversation_message gains a
// nullable, default-less jsonb tool_times column carrying a column comment,
// and the down migration drops it again.
func TestMigrate0109AddsMessageToolTimes(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	c.Require().NoError(Migrate(ctx, pool), "migrate")

	var typ, nullable, hasDefault string
	c.NoError(pool.QueryRow(ctx, `
		SELECT data_type, is_nullable, coalesce(column_default, '')
		  FROM information_schema.columns
		 WHERE table_schema = 'conversations' AND table_name = 'conversation_message'
		   AND column_name = 'tool_times'`).Scan(&typ, &nullable, &hasDefault), "probe tool_times")
	c.Eq("jsonb", typ, "tool_times type")
	c.Eq("YES", nullable, "tool_times is nullable: no backfill writes one")
	c.Eq("", hasDefault, "tool_times has no default")

	var comment string
	c.NoError(pool.QueryRow(ctx, `
		SELECT coalesce(col_description('conversations.conversation_message'::regclass, attnum), '')
		  FROM pg_attribute
		 WHERE attrelid = 'conversations.conversation_message'::regclass
		   AND attname = 'tool_times'`).Scan(&comment), "probe tool_times comment")
	c.True(comment != "", "tool_times carries a column comment")

	// There is no MigrateTo API, so exercise the down migration directly:
	// read the file and run it.
	down, err := os.ReadFile("migrations/0109_message_tool_times.down.sql")
	c.NoError(err, "read down migration")
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatalf("apply down migration: %v", err)
	}
	var exists bool
	c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.columns
		 WHERE table_schema = 'conversations' AND table_name = 'conversation_message'
		   AND column_name = 'tool_times')`).Scan(&exists), "probe tool_times after down")
	c.False(exists, "tool_times survived the down migration")
}
