// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
)

// Each root has 99 children and every conversation has eight turns across
// two models. Increase root count without increasing the expanded level.
func seedPricedCorpus(t testing.TB, pool *pgxpool.Pool, roots int) string {
	t.Helper()
	ctx := context.Background()
	c := assert.NewAborting(t)
	var parent string
	c.NoError(pool.QueryRow(ctx, `
WITH roots AS (
    INSERT INTO conversations.conversation (name, driven_by, origin_entrypoint, node_count)
    SELECT 'root-' || g, 'client', 'test', 1 FROM generate_series(1, $1::int) g RETURNING id, name
), children AS (
    INSERT INTO conversations.conversation (name, driven_by, origin_entrypoint, node_count, parent_conversation_id, external_ref)
    SELECT 'child-' || g, 'client', 'test', 1, r.id, r.name || ':' || g
    FROM roots r CROSS JOIN generate_series(1, 99) g
)
SELECT id::text FROM roots WHERE name = 'root-1'`, roots).Scan(&parent), "seed conversations")
	_, err := pool.Exec(ctx, `INSERT INTO conversations.conversation_turn
    (conversation_id, ordinal, status, model, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens)
    SELECT c.id, g, 'complete', 'gpt-bench-' || g % 2, 1000, 200, 5000, 300
    FROM conversations.conversation c CROSS JOIN generate_series(0, 7) g`)
	c.NoError(err, "seed turns")
	_, err = pool.Exec(ctx, "VACUUM ANALYZE conversations.conversation, conversations.conversation_turn")
	c.NoError(err, "analyze priced corpus")
	return parent
}

func pricedList(pool *pgxpool.Pool) (*Store, *insights.UsageCache) {
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	price := &routing.ModelPricing{PromptUSD: 2e-6, CompletionUSD: 1e-5, CacheReadUSD: 2e-7, CacheWriteUSD: 2.5e-6}
	cat.SeedForTest([]routing.CatalogEntry{{ID: "openai/gpt-bench-0", Pricing: price}, {ID: "openai/gpt-bench-1", Pricing: price}})
	cache := insights.NewUsageCache()
	usage := insights.New(pool).WithPricer(func(model string) (routing.ModelPricing, bool) {
		return cat.Pricing(providers.CatalogModelID(providers.KindOpenAIResponses, model))
	}).WithUsageCache(cache)
	return New(pool, func() Usage { return usage }), cache
}

// Trace the SQL actually issued by List rather than keeping test copies of
// membership and aggregation statements.
type listTraceKey struct{}
type listQueryTrace struct{}

func (listQueryTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if calls, ok := ctx.Value(listTraceKey{}).(*[]pgx.TraceQueryStartData); ok && strings.HasPrefix(strings.TrimSpace(q.SQL), "SELECT ") {
		*calls = append(*calls, q)
	}
	return ctx
}
func (listQueryTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func explainListQuery(t *testing.T, conn *pgx.Conn, q pgx.TraceQueryStartData) []byte {
	t.Helper()
	ctx := t.Context()
	c := assert.NewAborting(t)
	_, err := conn.Prepare(ctx, "priced_plan", q.SQL)
	c.NoError(err, "prepare captured SQL")
	defer func() { c.NoError(conn.Deallocate(ctx, "priced_plan"), "deallocate captured SQL") }()
	params := make([]string, len(q.Args))
	for i := range params {
		params[i] = fmt.Sprintf("$%d", i+1)
	}
	// EXECUTE takes SQL expressions, not protocol parameters. pgx's simple
	// protocol encodes the test arguments as literals with the correct escaping.
	args := append([]any{pgx.QueryExecModeSimpleProtocol}, q.Args...)
	var plan []byte
	c.NoError(conn.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE priced_plan("+strings.Join(params, ",")+")", args...).Scan(&plan), "explain captured SQL")
	return plan
}

func TestPricedListPlansBoundWorkToPage(t *testing.T) {
	seed := newTestPool(t)
	parent := seedPricedCorpus(t, seed, 100)
	cfg := seed.Config()
	cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_generic_plan"
	cfg.ConnConfig.Tracer = listQueryTrace{}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	c := assert.NewAborting(t)
	c.NoError(err, "open generic-plan pool")
	t.Cleanup(pool.Close)
	for _, level := range []struct {
		name, parent string
		childCount   int
	}{{"top", "", 99}, {"expand", parent, 0}} {
		t.Run(level.name, func(t *testing.T) {
			for _, cache := range []string{"cold", "warm"} {
				t.Run(cache, func(t *testing.T) {
					c := assert.NewAborting(t)
					db, _ := pricedList(pool)
					f := Filter{ParentConversationID: level.parent, Limit: 50}
					if cache == "warm" {
						_, _, err := db.List(t.Context(), insights.ScopeAll(), f)
						c.NoError(err, "prime usage cache")
					}
					var calls []pgx.TraceQueryStartData
					ctx := context.WithValue(t.Context(), listTraceKey{}, &calls)
					rows, next, err := db.List(ctx, insights.ScopeAll(), f)
					c.NoError(err, "run priced list")
					c.Len(rows, 50, "full page")
					c.True(next != "", "page has a continuation")
					ids := make([]string, 0, len(rows))
					for _, row := range rows {
						ids = append(ids, row.ID)
						c.Eq(8, row.Turns, "turn count")
						c.Eq(level.childCount, row.ChildCount, "child count")
						c.True(math.Abs(row.CostUSD-0.046) < 1e-9, "cost including cache writes: %g", row.CostUSD)
					}
					wantCalls := 4 // page, child count, turn count, membership
					if cache == "cold" {
						wantCalls++
					}
					c.Len(calls, wantCalls, "number of reads through priced List")
					slices.Sort(ids)
					for _, q := range calls[1:] {
						got := slices.Clone(q.Args[0].([]string))
						slices.Sort(got)
						c.EqDeep(ids, got, "only returned IDs reach enrichment")
					}
					conn, err := pool.Acquire(t.Context())
					c.NoError(err, "acquire plan connection")
					defer conn.Release()
					for i, q := range calls {
						raw := explainListQuery(t, conn.Conn(), q)
						checkPricedListPlan(t, i, raw)
					}
				})
			}
		})
	}
}

func checkPricedListPlan(t *testing.T, step int, raw []byte) {
	t.Helper()
	type node struct {
		Type      string  `json:"Node Type"`
		Relation  string  `json:"Relation Name"`
		IndexCond string  `json:"Index Cond"`
		Index     string  `json:"Index Name"`
		Rows      float64 `json:"Actual Rows"`
		Loops     int     `json:"Actual Loops"`
		Removed   int     `json:"Rows Removed by Filter"`
		Hit       int     `json:"Shared Hit Blocks"`
		Read      int     `json:"Shared Read Blocks"`
		Plans     []node  `json:"Plans"`
	}
	var result []struct {
		Plan      node
		Execution float64 `json:"Execution Time"`
	}
	c := assert.NewAborting(t)
	c.NoError(json.Unmarshal(raw, &result), "decode executed plan")
	c.Len(result, 1, "one plan")
	names := []string{"page", "children", "turn count", "membership", "usage miss"}
	p := result[0].Plan
	t.Logf("%s: %.3f ms, %d shared hits, %d shared reads", names[step], result[0].Execution, p.Hit, p.Read)
	keyLookup := false
	var walk func(node)
	walk = func(n node) {
		if n.Index == "conversation_pkey" && n.IndexCond != "" && n.Rows == 50 {
			keyLookup = true
		}
		if n.Relation == "conversation" || n.Relation == "conversation_turn" || n.Index != "" {
			t.Logf("  %s %s %s [%s] rows=%g loops=%d removed=%d", n.Type, n.Relation, n.Index, n.IndexCond, n.Rows, n.Loops, n.Removed)
		}
		if (n.Relation == "conversation" || n.Relation == "conversation_turn") && (n.Type == "Seq Scan" || strings.Contains(n.Type, "Index") && n.IndexCond == "" && step != 0) {
			t.Errorf("%s scans %s without an index constraint", names[step], n.Relation)
		}
		for _, child := range n.Plans {
			walk(child)
		}
	}
	walk(p)
	if step == 3 && !keyLookup {
		t.Errorf("membership must probe the primary key for the 50 page IDs")
	}
}
