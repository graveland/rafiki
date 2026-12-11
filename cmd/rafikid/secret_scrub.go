// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
)

// secretScrubTTL is how long one owner's built scrubber is trusted without
// re-reading the sources. It is the backstop for a write made by ANOTHER
// daemon: this daemon invalidates the entry on every write that reaches its own
// Connect manager, and a sibling daemon sharing the database has no way to
// reach this process's memory, so its write shows up on the next expiry.
const secretScrubTTL = 30 * time.Second

// secretScrubBuildTimeout bounds one rebuild. A source that hangs must not
// hold a tool result: the caller keeps the previous scrubber and the failure is
// logged, so a slow database costs a stale scrubber, never a wedged call.
const secretScrubBuildTimeout = 5 * time.Second

// identityScrub is the no-op scrubber. It is returned where there is no user
// whose secrets could be leaking: an ownerless executor, an unknown child, a
// daemon with no secret store.
func identityScrub(s string) string { return s }

// executorScrubber is the slice of the executor pool a raw ConnectClientFor
// caller needs to scrub what it read. *execpool.Pool satisfies it directly.
type executorScrubber interface {
	ScrubFor(executorID string) func(string) string
}

// scrubForPool returns the scrub function for executorID's owner through a pool
// that can provide one.
//
// The raw callers hold the pymodulePool interface, which predates the scrubber
// seam, so this is a runtime assertion rather than a method on that interface:
// widening pymodulePool would force every existing fake to grow a method for a
// capability only two of its users need. The compile-time assertion below is
// what keeps the production pool, *execpool.Pool, from silently falling out of
// the assertion.
func scrubForPool(pool pymodulePool, executorID string) func(string) string {
	if pool == nil {
		return identityScrub
	}
	if s, ok := pool.(executorScrubber); ok {
		return s.ScrubFor(executorID)
	}
	return identityScrub
}

var _ executorScrubber = (*execpool.Pool)(nil)

// scrubOwner returns the function that hides owner's secret values in text
// before the daemon hands it to a model, stores it, or logs it.
//
// The scrub set is per OWNER, not per child: children of one user share
// executors and files, so a parent that writes ~/.netrc is read by a descendant
// that never resolved the definition. An empty owner, or an owner with nothing
// to hide, gets identity.
func (c *Controller) scrubOwner(owner string) func(string) string {
	if owner == "" {
		return identityScrub
	}
	s := c.scrubberForOwner(owner)
	if s == nil {
		return identityScrub
	}
	return s.Scrub
}

// scrubChildOutput returns the scrub function for the owner of childID. An
// unknown child or an ownerless lineage gets identity, the same rule the pool
// applies to an executor with no owner: there is no user whose secrets it could
// be leaking.
func (c *Controller) scrubChildOutput(childID string) func(string) string {
	owner, ok := c.OwnerUserIDForChild(childID)
	if !ok {
		return identityScrub
	}
	return c.scrubOwner(owner)
}

// scrubOwnerFunc returns a scrub function that resolves the owner's scrubber on
// EVERY call.
//
// scrubOwner resolves once, which is right for a string in hand. A function
// handed to a long-lived runtime is different: it must see a write's
// invalidation and the TTL, or a value stored after the spawn stays unhidden
// for the life of the child.
func (c *Controller) scrubOwnerFunc(owner string) func(string) string {
	if owner == "" {
		return identityScrub
	}
	return func(s string) string { return c.scrubOwner(owner)(s) }
}

// scrubberForOwner returns owner's cached scrubber, rebuilding it when the
// entry is older than secretScrubTTL or was invalidated by a write.
//
// A nil return means "nothing to hide", either because no source has values for
// this owner or because no source is registered at all; both are cached, so a
// daemon without secrets does not re-read anything on every tool result.
func (c *Controller) scrubberForOwner(owner string) *scrub.Scrubber {
	if owner == "" {
		return nil
	}
	now := time.Now()
	c.secrets.scrubMu.Lock()
	entry, had := c.secrets.scrubbers[owner]
	if had && now.Sub(entry.builtAt) < secretScrubTTL {
		c.secrets.scrubMu.Unlock()
		return entry.scrubber
	}
	c.secrets.scrubMu.Unlock()

	built, err := c.buildOwnerScrubber(owner)
	if err != nil {
		// A failed rebuild keeps the PREVIOUS scrubber rather than failing open:
		// it still hides every value it knew, and the error names the owner so
		// the gap is visible. Only an owner with no previous entry gets nil,
		// because there is nothing left to answer with.
		slog.Error("secret scrub: could not read the owner's scrub set; keeping the previous scrubber",
			"owner", owner, "error", err)
		c.secrets.scrubMu.Lock()
		defer c.secrets.scrubMu.Unlock()
		cur, ok := c.secrets.scrubbers[owner]
		if !ok {
			return nil
		}
		// Stamp the failure like a successful build, so a source that stays
		// broken is logged once per TTL rather than once per tool result. A
		// write that invalidated the entry during this build is left stale
		// instead: that signal means the set changed, and the next call retries
		// rather than waiting out the TTL with the new value unhidden.
		if cur.builtAt.Equal(entry.builtAt) {
			cur.builtAt = now
			c.secrets.scrubbers[owner] = cur
		}
		return cur.scrubber
	}

	c.secrets.scrubMu.Lock()
	defer c.secrets.scrubMu.Unlock()
	if cur, ok := c.secrets.scrubbers[owner]; ok && !cur.builtAt.Equal(entry.builtAt) {
		// A write invalidated the entry while this build ran, so the values it
		// read may predate that write. Answer this call from what was built and
		// install nothing: the entry stays stale, and the next call rebuilds.
		return built
	}
	if c.secrets.scrubbers == nil {
		c.secrets.scrubbers = make(map[string]secretScrubEntry)
	}
	c.secrets.scrubbers[owner] = secretScrubEntry{scrubber: built, builtAt: now}
	return built
}

// buildOwnerScrubber composes every registered source's values for owner into
// one automaton. Any source error fails the whole build: a partial set would
// silently drop the values of whichever source failed, so the caller keeps the
// previous scrubber instead.
func (c *Controller) buildOwnerScrubber(owner string) (*scrub.Scrubber, error) {
	// Sources are appended once, by SetSecretStore during startup, before the
	// daemon serves a tool call; there is nothing to lock against here.
	sources := c.secrets.scrubSources
	if len(sources) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), secretScrubBuildTimeout)
	defer cancel()
	var values []scrub.Value
	for _, src := range sources {
		got, err := src.ScrubValues(ctx, owner)
		if err != nil {
			return nil, fmt.Errorf("scrub source: %w", err)
		}
		for _, v := range got {
			values = append(values, scrub.Value{Name: v.Name, Field: v.Field, Value: v.Value})
		}
	}
	return scrub.New(values), nil
}

// invalidateOwnerScrubber marks owner's cached scrubber stale, so the next call
// rebuilds it from the sources. The scrubber itself is KEPT: a rebuild that
// fails must still be able to answer with it, and the entry's zero builtAt is
// what makes every path rebuild.
func (c *Controller) invalidateOwnerScrubber(owner string) {
	if owner == "" {
		return
	}
	c.secrets.scrubMu.Lock()
	defer c.secrets.scrubMu.Unlock()
	entry, ok := c.secrets.scrubbers[owner]
	if !ok {
		return
	}
	entry.builtAt = time.Time{}
	c.secrets.scrubbers[owner] = entry
}

var _ connectapi.SecretManager = scrubInvalidatingSecrets{}

// scrubInvalidatingSecrets wraps the Connect secret manager so every successful
// write invalidates that owner's cached scrubber. Without it a value written
// through the API would be missing from the scrub set for up to
// secretScrubTTL, which is the window a freshly pasted token is most likely to
// be echoed back by the very call that stored it.
//
// Only writes invalidate: a list or a read cannot change the set. A definition
// edit counts because it can add a field, remove one (pruning its value), or
// flip scrub:false to true.
type scrubInvalidatingSecrets struct {
	next       connectapi.SecretManager
	invalidate func(owner string)
}

func (m scrubInvalidatingSecrets) Put(ctx context.Context, owner string, d secrets.Definition) (connectapi.SecretDefinitionRow, error) {
	row, err := m.next.Put(ctx, owner, d)
	if err == nil {
		m.invalidate(owner)
	}
	return row, err
}

func (m scrubInvalidatingSecrets) Delete(ctx context.Context, owner, name string) error {
	err := m.next.Delete(ctx, owner, name)
	if err == nil {
		m.invalidate(owner)
	}
	return err
}

func (m scrubInvalidatingSecrets) List(ctx context.Context, owner string) ([]connectapi.SecretDefinitionRow, error) {
	return m.next.List(ctx, owner)
}

func (m scrubInvalidatingSecrets) PutValue(ctx context.Context, owner, name, field string, value []byte) (int64, error) {
	version, err := m.next.PutValue(ctx, owner, name, field, value)
	if err == nil {
		m.invalidate(owner)
	}
	return version, err
}
