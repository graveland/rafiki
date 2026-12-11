// SPDX-License-Identifier: Apache-2.0

package main

import (
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/secretsdb"
)

// secretsState is the daemon's secrets bookkeeping. Later code adds METHODS
// on *Controller in its own files and uses these fields.
//
// Nothing here resolves a value at spawn: the set is a permission filter on
// names, so a child that names `all` costs nothing until a call uses a secret.
// The maps are the daemon's in-memory half (resolved values, per-owner
// scrubbers); the store is the only durable one.
type secretsState struct {
	store *secretsdb.Store // nil without a database

	resolveMu sync.Mutex
	resolved  map[secretResolveKey]map[string][]byte // env name -> value

	scrubMu   sync.Mutex
	scrubbers map[string]secretScrubEntry // owner user id -> entry
	// scrubGen counts invalidations per owner. A build captures the counter
	// before it reads the sources and installs only when the counter still
	// matches, so a write that commits while the build runs (including the
	// FIRST build, when no entry exists to be invalidated) discards the stale
	// result instead of caching it for the full TTL.
	scrubGen     map[string]uint64
	scrubSources []secrets.ScrubSource
}

// secretResolveKey is one cached resolution: the child it was resolved for, the
// definition, and the definition's version. The version is in the key so a
// moved definition is a different entry rather than a stale one, which is what
// makes an edit (or a tombstone) reach the next call.
type secretResolveKey struct {
	ChildID      string
	DefinitionID string
	Version      int64
}

// secretScrubEntry is one owner's scrubber plus when it was built, so a stale
// entry can be rebuilt after a value write.
type secretScrubEntry struct {
	scrubber *scrub.Scrubber
	builtAt  time.Time
}

// SetSecretStore attaches the daemon's secret store. It is also the scrub
// source: an owner's sealed values are the first half of their scrub set.
//
// A nil store is refused rather than stored, so a caller that could not build
// one leaves the zero value ("no database") rather than a store over a nil
// pool. The append is idempotent on the pointer because main wires this once.
func (c *Controller) SetSecretStore(st *secretsdb.Store) {
	if st == nil {
		return
	}
	c.secrets.store = st
	for _, src := range c.secrets.scrubSources {
		if src == st {
			return
		}
	}
	c.secrets.scrubSources = append(c.secrets.scrubSources, st)
}
