// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
)

func TestMigrate0090AddsAndDropsOnlyRetentionCursor(t *testing.T) {
	for _, version := range []int{0, 89} {
		name := "fresh"
		if version != 0 {
			name = "upgrade"
		}
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx := t.Context()
			pool := testPool(t)
			child := "c_" + uuid.NewString()
			seed := func() {
				t.Helper()
				_, err := pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
     VALUES ($1, 0, 'agent_status', '{"agentStatus":{"state":"idle"}}')`, child)
				ck.NoError(err)
			}
			if version == 89 {
				ck.NoError(migrateTo(ctx, pool, version))
				seed()
			}
			ck.NoError(Migrate(ctx, pool))
			if version == 0 {
				seed()
			}
			var initial bool
			ck.NoError(pool.QueryRow(ctx, `SELECT generation = 0 AND started_at IS NULL FROM conversations.event_retention_cursor WHERE singleton`).Scan(&initial))
			ck.True(initial)
			_, err := pool.Exec(ctx, `UPDATE conversations.event_retention_cursor SET generation=1, started_at=now(), last_child_id=$1, last_ordinal=0 WHERE singleton`, child)
			ck.NoError(err)
			ck.NoError(Migrate(ctx, pool))
			var last string
			ck.NoError(pool.QueryRow(ctx, `SELECT last_child_id FROM conversations.event_retention_cursor WHERE singleton`).Scan(&last))
			ck.Eq(child, last)
			newerDown, err := os.ReadFile("migrations/0091_event_retention_child_ceiling.down.sql")
			ck.NoError(err)
			_, err = pool.Exec(ctx, string(newerDown))
			ck.NoError(err)
			down, err := os.ReadFile("migrations/0090_event_retention_cursor.down.sql")
			ck.NoError(err)
			_, err = pool.Exec(ctx, string(down))
			ck.NoError(err)
			var absent bool
			ck.NoError(pool.QueryRow(ctx, `SELECT to_regclass('conversations.event_retention_cursor') IS NULL`).Scan(&absent))
			ck.True(absent)
			var state string
			ck.NoError(pool.QueryRow(ctx, `SELECT payload->'agentStatus'->>'state' FROM conversations.event_log WHERE child_id=$1 AND ordinal=0`, child).Scan(&state))
			ck.Eq("idle", state)
		})
	}
}
