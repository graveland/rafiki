// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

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
	owner := ensureUser(t, pool, "plan-owner")
	foreign := ensureUser(t, pool, "plan-foreign")
	c := assert.NewAborting(t)
	ctx := t.Context()
	// Interleave owners at both levels, with enough eligible owner rows to
	// fill two test pages and enough foreign rows to affect the scan.
	_, err := pool.Exec(ctx, `UPDATE conversations.conversation
        SET owner_user_id = CASE WHEN split_part(name, '-', 2)::int % 2 = 1 THEN $1::uuid ELSE $2::uuid END`, owner, foreign)
	c.NoError(err, "assign interleaved owners")
	_, err = pool.Exec(ctx, "VACUUM ANALYZE conversations.conversation")
	c.NoError(err, "analyze scoped corpus")
	conn, err := pool.Acquire(ctx)
	c.NoError(err, "acquire EXPLAIN connection")
	defer conn.Release()
	_, err = conn.Exec(ctx, "SET plan_cache_mode = force_generic_plan")
	c.NoError(err, "select generic plans")

	for _, scope := range []struct {
		name  string
		scope insights.Scope
	}{{"all", insights.ScopeAll()}, {"owner", insights.ScopeOwner(owner)}} {
		for _, level := range []struct{ name, parent, index string }{
			{"expand", parent, "conversation_parent_recent_idx"},
			{"top", "", "conversation_top_recent_idx"},
		} {
			t.Run(scope.name+"/"+level.name, func(t *testing.T) {
				c := assert.NewAborting(t)
				query, args := unfilteredPageSQL(scope.scope, SortRecent, level.parent, listCursorState{}, 10)
				raw := explainListQuery(t, conn.Conn(), pgx.TraceQueryStartData{SQL: query, Args: args})
				type node struct {
					Type     string `json:"Node Type"`
					Relation string `json:"Relation Name"`
					Index    string `json:"Index Name"`
					Filter   string
					Rows     float64 `json:"Actual Rows"`
					Removed  int     `json:"Rows Removed by Filter"`
					Plans    []node  `json:"Plans"`
				}
				var result []struct {
					Plan      node
					Execution float64 `json:"Execution Time"`
				}
				c.NoError(json.Unmarshal(raw, &result), "decode Postgres plan")
				c.Len(result, 1, "one query plan")
				found := false
				var walk func(node)
				walk = func(n node) {
					c.False(n.Type == "Seq Scan" && n.Relation == "conversation", "sequential conversation scan: %s", raw)
					if n.Index == level.index {
						found = true
						t.Logf("%s: %.3f ms, rows=%g, removed=%d, filter=%s", n.Index, result[0].Execution, n.Rows, n.Removed, n.Filter)
						c.True(n.Rows == 11, "index should feed a full page and its lookahead, not scan the level: %s", raw)
						if scope.name == "owner" {
							c.True(strings.Contains(n.Filter, "owner_user_id") && n.Removed > 0, "owner must be applied on the page scan: %s", raw)
						}
					}
					for _, child := range n.Plans {
						walk(child)
					}
				}
				walk(result[0].Plan)
				c.True(found, "plan must use %s: %s", level.index, raw)
			})
		}
	}
}
