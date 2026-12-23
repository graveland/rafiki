package recalldb

import (
	"context"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

// TestPendingEmbedsTakeNewestFirst: with more pending rows than the batch
// holds, every source embeds its newest ones first.
func TestPendingEmbedsTakeNewestFirst(t *testing.T) {
	c := assert.NewCollecting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := insertUser(t, pool, "embed-order")
	conv := insertConversation(t, pool, convFixture{Owner: owner, Name: "order"})
	insertMessage(t, pool, conv, 0, "user", "body", nil)

	ids := map[recall.Source]string{}
	for i, age := range []string{"2 days", "1 hour"} {
		window := insertWindow(t, pool, conv, owner, i, 0, 0, "window", true)
		_, err := pool.Exec(ctx, `UPDATE conversations.conversation_window
			SET created_at = now() - $2::interval WHERE id = $1::uuid`, window, age)
		c.NoError(err, "age window")

		other := insertConversation(t, pool, convFixture{Owner: owner, Name: "summarised"})
		summary := insertSummary(t, pool, other, owner, "conversation", 0, 0, 0, "t", "s", "1")
		_, err = pool.Exec(ctx, `UPDATE conversations.conversation_summary
			SET created_at = now() - $2::interval WHERE id = $1::uuid`, summary, age)
		c.NoError(err, "age summary")
		var memory string
		c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.memory
			(owner_user_id, path, body, updated_at)
			VALUES ($1::uuid, $2::ltree, 'm', now() - $3::interval) RETURNING id::text`,
			owner, []string{"order.old", "order.new"}[i], age).Scan(&memory), "insert memory")

		if age == "1 hour" {
			ids[recall.SourceWindow], ids[recall.SourceSummary], ids[recall.SourceMemory] = window, summary, memory
		}
	}

	items, err := st.PendingEmbeds(ctx, "order-model", 3)
	c.NoError(err, "pending")
	got := map[recall.Source]string{}
	for _, it := range items {
		got[it.Source] = it.ID
	}
	c.EqDiff(ids, got, "newest row of each source")
}
