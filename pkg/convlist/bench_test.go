// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/insights"
)

func BenchmarkListUnfilteredExpand(b *testing.B) { benchmarkList(b, "") }
func BenchmarkListFilteredByName(b *testing.B)   { benchmarkList(b, "child-1") }

func benchmarkList(b *testing.B, name string) {
	pool := newTestPool(b)
	parent := seedListCorpus(b, pool)
	db := New(pool, nil)
	f := Filter{ParentConversationID: parent, NameContains: name}
	scope := insights.ScopeAll()
	for b.Loop() {
		if _, _, err := db.List(b.Context(), scope, f); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPricedList measures List through live counts, cached token usage,
// and catalog pricing. Cold refers to the Go usage cache, not Postgres pages.
func BenchmarkPricedList(b *testing.B) {
	for _, roots := range []int{100, 1000} {
		b.Run(fmt.Sprintf("corpus-%d", roots*100), func(b *testing.B) {
			seed := newTestPool(b)
			parent := seedPricedCorpus(b, seed, roots)
			for _, mode := range []string{"auto", "force_generic_plan"} {
				b.Run(mode, func(b *testing.B) {
					cfg := seed.Config()
					cfg.MaxConns = 1
					cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = mode
					pool, err := pgxpool.NewWithConfig(b.Context(), cfg)
					if err != nil {
						b.Fatal(err)
					}
					b.Cleanup(pool.Close)
					for _, level := range []struct{ name, parent string }{{"top", ""}, {"expand", parent}} {
						for _, cold := range []bool{true, false} {
							cacheState := "warm"
							if cold {
								cacheState = "cold"
							}
							b.Run(level.name+"/"+cacheState, func(b *testing.B) {
								db, cache := pricedList(pool)
								f := Filter{ParentConversationID: level.parent, Limit: 50}
								run := func() {
									rows, _, err := db.List(b.Context(), insights.ScopeAll(), f)
									if err != nil {
										b.Fatal(err)
									}
									if len(rows) != f.Limit || rows[0].CostUSD == 0 {
										b.Fatalf("want a full priced page, got %d rows", len(rows))
									}
								}
								// Prepare both warm and cold statements before timing.
								for range 8 {
									cache.BeginWrite("")()
									run()
								}
								for b.Loop() {
									if cold {
										b.StopTimer()
										cache.BeginWrite("")()
										b.StartTimer()
									}
									run()
								}
							})
						}
					}
				})
			}
		})
	}
}
