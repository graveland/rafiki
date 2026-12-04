// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Invalidation must fence readers that start before, during, and between
// overlapping writers, including a completion without its conversation ID.
func TestUsageCacheFencesStaleFills(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	for _, key := range []string{id, ""} {
		c := NewUsageCache()
		before := c.beginRead()
		finish := c.BeginWrite(key)
		finishOther := c.BeginWrite(key)
		during := c.beginRead()
		finish()
		between := c.beginRead()
		finishOther()
		for _, r := range []*usageRead{before, during, between} {
			c.publish(r, []string{id}, nil)
			c.endRead(r)
		}
		if _, ok := c.rows[id]; ok {
			t.Fatal("stale fill survived overlapping writer", key)
		}
		r := c.beginRead()
		c.publish(r, []string{id}, nil)
		c.endRead(r)
		if _, ok := c.rows[id]; !ok {
			t.Fatal("clean empty conversation was not memoised")
		}
	}
}

func TestUsageCacheWarmReadDoesNotTouchTurns(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	id := insertConversation(t, pool, "server", "")
	insertTurn(t, pool, id, seedTurn{model: "model", inTok: 12})
	cache := NewUsageCache()
	ins := New(pool).WithUsageCache(cache)
	sel := SubtreeSelector{ConversationIDs: []string{id}}
	check := func(ctx context.Context, n int64) {
		t.Helper()
		rows, err := ins.UsageByConversation(ctx, sel)
		if err != nil || len(rows) != 1 || rows[0].In != n {
			t.Fatalf("want %d input tokens; got %+v, %v", n, rows, err)
		}
	}
	check(ctx, 12)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Error(err)
		}
	}()
	if _, err = tx.Exec(ctx, "LOCK conversations.conversation_turn IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	check(bounded, 12)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	end := cache.BeginWrite(id)
	insertTurn(t, pool, id, seedTurn{model: "model", ordinal: 1, inTok: 7})
	end()
	check(ctx, 19)
}

func TestUsageCacheSelectorMatchesRaw(t *testing.T) {
	pool := newTestPool(t)
	ctx := t.Context()
	raw := New(pool)
	cached := New(pool).WithUsageCache(NewUsageCache())
	for _, ref := range []string{"c_a", "c_a:turn", "c_a:turn:leaf", "cXa:turn", "c_other"} {
		id := insertConversation(t, pool, "server", "")
		if _, err := pool.Exec(ctx, "UPDATE conversations.conversation SET external_ref=$1 WHERE id=$2", ref, id); err != nil {
			t.Fatal(err)
		}
		insertTurn(t, pool, id, seedTurn{model: "m", inTok: 1})
	}
	for _, prefixes := range [][]string{{"c_a:"}, {"c_a:turn:"}, {"c_a:", "c_a:t"}, {""}} {
		sel := SubtreeSelector{ConversationIDs: []string{"bad-id"}, ExternalRefs: []string{"c_other"}, ExternalRefPrefixes: prefixes}
		want, err := raw.UsageByConversation(ctx, sel)
		if err != nil {
			t.Fatal(err)
		}
		got, err := cached.UsageByConversation(ctx, sel)
		if err != nil {
			t.Fatal(err)
		}
		counts := map[ConversationUsage]int{}
		for _, v := range want {
			counts[v]++
		}
		for _, v := range got {
			counts[v]--
		}
		for v, n := range counts {
			if n != 0 {
				t.Fatalf("prefix %q: mismatch for %+v", prefixes, v)
			}
		}
	}
}

// A write the brackets never saw (another daemon, direct SQL, or a commit that
// lands after its client gave up) is picked up once the entry's read is
// usageCacheTTL old, and not before.
func TestUsageCacheExpiresUnbracketedWrites(t *testing.T) {
	pool := newTestPool(t)
	ctx := t.Context()
	id := insertConversation(t, pool, "server", "")
	insertTurn(t, pool, id, seedTurn{model: "model", inTok: 12})
	cache := NewUsageCache()
	clock := time.Unix(1_000_000, 0)
	cache.now = func() time.Time { return clock }
	ins := New(pool).WithUsageCache(cache)
	sel := SubtreeSelector{ConversationIDs: []string{id}}
	check := func(n int64, why string) {
		t.Helper()
		rows, err := ins.UsageByConversation(ctx, sel)
		if err != nil || len(rows) != 1 || rows[0].In != n {
			t.Fatalf("%s: want %d input tokens; got %+v, %v", why, n, rows, err)
		}
	}
	check(12, "first read")
	insertTurn(t, pool, id, seedTurn{model: "model", ordinal: 1, inTok: 7}) // no BeginWrite
	clock = clock.Add(usageCacheTTL - time.Second)
	check(12, "inside the TTL the cached total is served")
	clock = clock.Add(time.Second)
	check(19, "at the TTL the entry expires and the unbracketed write is read")
}
