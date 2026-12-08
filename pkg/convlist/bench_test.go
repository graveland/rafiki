// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"testing"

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
