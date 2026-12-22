// SPDX-License-Identifier: Apache-2.0

package routing

import (
	"sync"
	"time"
)

// breakerUnusedFor is how long an idle entry is kept before For drops it.
const breakerUnusedFor = time.Hour

// centralKeyID names the daemon's own key, whose breaker is handed out by the
// client and held by the proxy and metrics for the process lifetime, so it is
// never dropped by idle pruning.
const centralKeyID = "central"

// BreakerSet is one Breaker per (provider, key ID). A key that trips its own
// breaker pins only that key to the fallback, never another key using the same
// provider. Entries unused for an hour are dropped during For, except open ones.
type BreakerSet struct {
	mu            sync.Mutex
	probeInterval time.Duration
	now           func() time.Time
	entries       map[breakerKey]breakerEntry
}

type breakerKey struct {
	provider string
	keyID    string
}

type breakerEntry struct {
	breaker  *Breaker
	lastUsed time.Time
}

// NewBreakerSet builds an empty set whose breakers use probeInterval.
func NewBreakerSet(probeInterval time.Duration) *BreakerSet {
	return &BreakerSet{
		probeInterval: probeInterval,
		now:           time.Now,
		entries:       map[breakerKey]breakerEntry{},
	}
}

// For returns the breaker for one (provider, key ID), creating it on first use.
// A nil receiver returns nil, which is a client with breakers disabled. Entries
// unused for an hour are dropped while it runs, except open ones.
func (s *BreakerSet) For(provider, keyID string) *Breaker {
	if s == nil {
		return nil
	}
	now := time.Now
	if s.now != nil {
		now = s.now
	}
	ts := now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.entries {
		if k.keyID == centralKeyID || e.breaker.Open() || ts.Sub(e.lastUsed) < breakerUnusedFor {
			continue
		}
		delete(s.entries, k)
	}
	k := breakerKey{provider: provider, keyID: keyID}
	e, ok := s.entries[k]
	if !ok {
		e.breaker = NewBreaker(s.probeInterval)
	}
	e.lastUsed = ts
	s.entries[k] = e
	return e.breaker
}

// AnyOpen reports whether any of provider's breakers, across every key, is open.
func (s *BreakerSet) AnyOpen(provider string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.entries {
		if k.provider == provider && e.breaker.Open() {
			return true
		}
	}
	return false
}
