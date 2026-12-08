// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/insights"
)

// seedListCorpus puts 7,960 children under 40 roots (8,000 rows total).
func seedListCorpus(t testing.TB, pool *pgxpool.Pool) string {
	t.Helper()
	ctx := context.Background()
	c := assert.NewAborting(t)
	var parent string
	c.NoError(pool.QueryRow(ctx, `
WITH parents AS (
    INSERT INTO conversations.conversation (name, driven_by, origin_entrypoint, node_count)
    SELECT 'root-' || g, 'client', 'test', 1 FROM generate_series(1, 40) g
    RETURNING id
), children AS (
    INSERT INTO conversations.conversation (name, driven_by, origin_entrypoint, node_count, parent_conversation_id)
    SELECT 'child-' || g, 'client', 'test', 1, p.id FROM parents p CROSS JOIN generate_series(1, 199) g
)
SELECT id::text FROM parents ORDER BY id LIMIT 1`).Scan(&parent), "seed listing corpus")
	_, err := pool.Exec(ctx, "ANALYZE conversations.conversation")
	c.NoError(err, "analyze listing corpus")
	return parent
}

func TestUnfilteredListUsesParentIndex(t *testing.T) {
	pool := newTestPool(t)
	parent := seedListCorpus(t, pool)
	for _, test := range []struct{ name, parent, index string }{
		{"expand", parent, "conversation_parent_recent_idx"},
		{"top", "", "conversation_top_recent_idx"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			query, args := unfilteredPageSQL(insights.ScopeAll(), SortRecent, test.parent, listCursorState{}, 50)
			var raw []byte
			c.NoError(pool.QueryRow(context.Background(), "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&raw), "explain listing page (SQL limit 51)")
			type node struct {
				Type     string `json:"Node Type"`
				Relation string `json:"Relation Name"`
				Index    string `json:"Index Name"`
				Plans    []node `json:"Plans"`
			}
			var explained []struct{ Plan node }
			c.NoError(json.Unmarshal(raw, &explained), "decode Postgres plan")
			c.Len(explained, 1, "one query plan")
			found := false
			var walk func(node)
			walk = func(n node) {
				c.False(n.Type == "Seq Scan" && n.Relation == "conversation", "sequential conversation scan: %s", raw)
				found = found || n.Index == test.index
				for _, child := range n.Plans {
					walk(child)
				}
			}
			walk(explained[0].Plan)
			c.True(found, "plan must use %s: %s", test.index, raw)
		})
	}
}
