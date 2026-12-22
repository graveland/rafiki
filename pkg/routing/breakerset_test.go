// SPDX-License-Identifier: Apache-2.0

package routing

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestBreakerSetKeysByProviderAndKeyID(t *testing.T) {
	c := assert.NewAborting(t)
	s := NewBreakerSet(15 * time.Minute)
	a := s.For("openrouter", "key-a")
	c.True(a != nil, "For must create a breaker")
	c.True(a == s.For("openrouter", "key-a"), "the same (provider, key) must return the same breaker")
	c.True(a != s.For("openrouter", "key-b"), "different keys must have different breakers")
	c.True(a != s.For("anthropic", "key-a"), "different providers must have different breakers")

	var nilSet *BreakerSet
	c.Nil(nilSet.For("p", "k"), "nil BreakerSet must return nil")
	c.False(nilSet.AnyOpen("p"), "nil BreakerSet must report nothing open")
}

func TestBreakerSetKeyAOpenLeavesKeyBClosed(t *testing.T) {
	c := assert.NewAborting(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	s := NewBreakerSet(15 * time.Minute)
	a := s.For("openrouter", "key-a")
	b := s.For("openrouter", "key-b")

	a.RecordResult(now, true)
	c.True(a.Open(), "key A's breaker must be open")
	c.False(b.Open(), "key B's breaker must stay closed")
	c.True(s.AnyOpen("openrouter"), "AnyOpen must report key A's open breaker")
	c.False(s.AnyOpen("anthropic"), "AnyOpen must be scoped to the provider")

	b.RecordResult(now, true)
	a.RecordResult(now, false)
	c.True(s.AnyOpen("openrouter"), "AnyOpen must still report key B's open breaker")
}

func TestBreakerSetDropsEntriesUnusedForAnHour(t *testing.T) {
	c := assert.NewAborting(t)
	clock := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	s := NewBreakerSet(15 * time.Minute)
	s.now = func() time.Time { return clock }

	a := s.For("openrouter", "key-a")
	clock = clock.Add(40 * time.Minute)
	c.True(s.For("openrouter", "key-a") == a, "an entry used under an hour ago must be kept")
	clock = clock.Add(61 * time.Minute)
	_ = s.For("openrouter", "key-b")
	c.True(s.For("openrouter", "key-a") != a, "an entry unused for more than an hour must be dropped")
}

func TestBreakerSetNeverDropsCentralEntry(t *testing.T) {
	c := assert.NewAborting(t)
	clock := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	s := NewBreakerSet(15 * time.Minute)
	s.now = func() time.Time { return clock }

	central := s.For("anthropic", "central")
	other := s.For("anthropic", "key-a")
	clock = clock.Add(2 * time.Hour)
	c.True(s.For("anthropic", "central") == central, "the central entry must survive idle pruning")
	c.True(s.For("anthropic", "key-a") != other, "a non-central entry idle over an hour must be dropped")
}

func TestBreakerSetKeepsOpenEntryPastAnHour(t *testing.T) {
	c := assert.NewAborting(t)
	clock := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	s := NewBreakerSet(15 * time.Minute)
	s.now = func() time.Time { return clock }

	a := s.For("openrouter", "key-a")
	a.RecordResult(clock, true)
	clock = clock.Add(2 * time.Hour)
	_ = s.For("openrouter", "key-b")
	c.True(s.For("openrouter", "key-a") == a, "an open breaker must survive the unused drop")
	c.True(s.AnyOpen("openrouter"), "the open breaker must still be reported")
}

func TestBreakerSetConcurrentFor(t *testing.T) {
	s := NewBreakerSet(time.Minute)
	const workers = 64
	got := make([]*Breaker, workers)
	var wg sync.WaitGroup
	for i := range workers {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i] = s.For("openrouter", fmt.Sprintf("key-%d", i%4))
		}()
	}
	wg.Wait()

	c := assert.NewAborting(t)
	seen := map[string]*Breaker{}
	for i, b := range got {
		key := fmt.Sprintf("key-%d", i%4)
		if prev, ok := seen[key]; ok {
			c.True(prev == b, "concurrent For(%q) returned different breakers", key)
			continue
		}
		seen[key] = b
	}
}
