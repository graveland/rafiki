// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
)

func TestMigrate0089DownRefusesDurableReferences(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t) // Isolated database; the fixture drops it on cleanup.
	ck.NoError(migrateTo(ctx, pool, 88))
	child := "c_" + uuid.NewString()
	_, err := pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
		VALUES ($1, 0, 'agent_status', '{"agentStatus":{"state":"idle"}}')`, child)
	ck.NoError(err)
	ck.NoError(Migrate(ctx, pool))
	node := uuid.NewString()
	_, err = pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, ref_conversation_id, ref_node_id, ref_ts_seconds, ref_ts_nanos)
		VALUES ($1, 1, 'user_message', $2::text::uuid, $3::text::uuid, 0, 123456789)`, child, uuid.NewString(), node)
	ck.NoError(err)
	down, err := os.ReadFile("migrations/0089_event_log_message_ref.down.sql")
	ck.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	ck.ErrorContains(err, "while message references exist")
	var actual string
	ck.NoError(pool.QueryRow(ctx, `SELECT ref_node_id::text FROM conversations.event_log WHERE child_id = $1 AND ordinal = 1`, child).Scan(&actual))
	ck.Eq(node, actual)
	_, err = pool.Exec(ctx, `DELETE FROM conversations.event_log WHERE child_id = $1 AND ordinal = 1`, child)
	ck.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	ck.NoError(err)
	ck.NoError(pool.QueryRow(ctx, `SELECT payload->'agentStatus'->>'state' FROM conversations.event_log WHERE child_id = $1 AND ordinal = 0`, child).Scan(&actual))
	ck.Eq("idle", actual)
	_, err = pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type) VALUES ($1, 1, 'user_message')`, child)
	ck.ErrorContains(err, "not-null constraint")
}
