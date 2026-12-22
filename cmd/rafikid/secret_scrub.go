// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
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

// secretScrubDegradedTTL is how long a scrubber built from an INCOMPLETE source
// result is trusted. A source error means at least one value could not be read,
// so the build is retried sooner than the full TTL: the good values are hidden
// in the meantime, and the next good build replaces the entry within seconds.
const secretScrubDegradedTTL = 5 * time.Second

// secretScrubBuildTimeout bounds one rebuild. A source that hangs must not
// hold a tool result: the caller keeps the previous scrubber and the failure is
// logged, so a slow database costs a stale scrubber, never a wedged call.
const secretScrubBuildTimeout = 5 * time.Second

// identityScrub is the no-op scrubber. It is returned where there is no user
// whose secrets could be leaking: an ownerless executor, an unknown child, a
// daemon with no secret store.
func identityScrub(s string) string { return s }

// scrubberPool is the executor pool a raw ConnectClientFor caller needs: the
// client it dials with plus the scrubber for that client's owner.
// *execpool.Pool satisfies it, pinned below.
//
// The raw callers hold the older pymodulePool interface, which predates the
// scrubber seam, so the assertion is runtime. Widening pymodulePool would force
// every fake to grow a method for a capability only two of its users need, and
// those fakes live outside this change. A pool that does NOT satisfy this is a
// miswiring, and scrubForPool says so loudly rather than reading unscrubbed
// output in silence.
type scrubberPool interface {
	pymodulePool
	ScrubFor(executorID string) func(string) string
}

// scrubForPool returns the scrub function for executorID's owner through a pool
// that can provide one.
func scrubForPool(pool pymodulePool, executorID string) func(string) string {
	if pool == nil {
		return identityScrub
	}
	s, ok := pool.(scrubberPool)
	if !ok {
		warnUnscrubbablePool(pool)
		return identityScrub
	}
	return s.ScrubFor(executorID)
}

// scrubErr applies scrub to err's text while keeping the original error in the
// chain, so errors.Is/As still see what the executor returned. An error the
// scrubber left alone is returned as it came.
//
// It is for a raw ConnectClientFor caller whose error text reaches a model, the
// store or a log: the pool's own scrubbing client is not in that path.
func scrubErr(scrub func(string) string, err error) error {
	if err == nil || scrub == nil {
		return err
	}
	text := err.Error()
	if scrubbed := scrub(text); scrubbed != text {
		return &scrubbedError{msg: scrubbed, err: err}
	}
	return err
}

// warnUnscrubbablePool reports a pool that cannot scrub, once per pool TYPE.
// Every call would flood the log for a fake exercised by dozens of tests, and
// silence would hide the one thing this seam exists to prevent: a raw caller
// reading an executor's output with no scrubber in the path. The production
// pool is a compile-time assertion, so the only way to reach this is a wiring
// change or a test double.
func warnUnscrubbablePool(pool pymodulePool) {
	kind := fmt.Sprintf("%T", pool)
	unscrubbablePoolOnce.Lock()
	_, seen := unscrubbablePoolSeen[kind]
	unscrubbablePoolSeen[kind] = struct{}{}
	unscrubbablePoolOnce.Unlock()
	if seen {
		return
	}
	slog.Warn("secret scrub: the executor pool cannot scrub; raw tool output is unscrubbed",
		"pool", kind)
}

var (
	unscrubbablePoolOnce sync.Mutex
	unscrubbablePoolSeen = make(map[string]struct{})
)

var _ scrubberPool = (*execpool.Pool)(nil)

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
// A nil return means "nothing to hide": no source has a readable value for this
// owner, or no source is registered at all. Both are cached, so a daemon without
// secrets does not re-read anything on every tool result.
//
// The build is installed only when the owner's invalidation generation is
// unchanged from when the build started. A write that commits while the build
// runs moves the generation even when there is no entry to invalidate, so the
// FIRST build cannot cache values that predate that write for the full TTL.
func (c *Controller) scrubberForOwner(owner string) *scrub.Scrubber {
	if owner == "" {
		return nil
	}
	now := time.Now()
	c.secrets.scrubMu.Lock()
	entry, had := c.secrets.scrubbers[owner]
	gen := c.secrets.scrubGen[owner]
	if had && now.Sub(entry.builtAt) < secretScrubTTL {
		c.secrets.scrubMu.Unlock()
		return entry.scrubber
	}
	c.secrets.scrubMu.Unlock()

	built, err := c.buildOwnerScrubber(owner)
	// A build with a source error is INCOMPLETE, not empty: it carries every
	// value the sources could read, and it is cached for the short TTL so a
	// later good build replaces it. Backdating the stamp is what makes the
	// freshness test above expire it early; the entry has no TTL field of its
	// own.
	builtAt := now
	if err != nil {
		builtAt = now.Add(secretScrubDegradedTTL - secretScrubTTL)
		slog.Error("secret scrub: the owner's scrub set is incomplete; scrubbing what could be read",
			"owner", owner, "error", err)
	}

	c.secrets.scrubMu.Lock()
	defer c.secrets.scrubMu.Unlock()
	cur, installed := c.secrets.scrubbers[owner]
	if c.secrets.scrubGen[owner] != gen || (installed && !cur.builtAt.Equal(entry.builtAt)) {
		// A write invalidated the owner's scrubber while this build ran (or
		// another build installed a newer one), so the values this build read
		// may predate that. Answer this call from what was built and install
		// nothing: the next call rebuilds. The generation moves even when no
		// entry exists, which is what catches a write that lands during the
		// first build.
		if built != nil {
			return built
		}
		if installed {
			return cur.scrubber
		}
		return nil
	}
	if built == nil && err != nil && had {
		// Not one value could be read. Keep the previous scrubber rather than
		// fail open, and retry after the short TTL.
		entry.builtAt = builtAt
		c.secrets.scrubbers[owner] = entry
		return entry.scrubber
	}
	if c.secrets.scrubbers == nil {
		c.secrets.scrubbers = make(map[string]secretScrubEntry)
	}
	c.secrets.scrubbers[owner] = secretScrubEntry{scrubber: built, builtAt: builtAt}
	return built
}

// buildOwnerScrubber composes every registered source's values for owner into
// one automaton. The owner's provider-key values join the set through
// OpenAll on the provider key store, the same way sealed secret values do.
//
// A source can return the values it COULD read together with an error: the
// sealed store answers with every row it decrypted plus a joined error for the
// rows it could not. Those values are kept and the error is reported alongside,
// because dropping them would turn one undecryptable row into "this owner is
// never scrubbed" for as long as that row exists.
func (c *Controller) buildOwnerScrubber(owner string) (*scrub.Scrubber, error) {
	// Sources are appended once, by SetSecretStore during startup, before the
	// daemon serves a tool call; there is nothing to lock against here.
	sources := c.secrets.scrubSources
	if len(sources) == 0 && (c.keys == nil || c.keys.store == nil) {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), secretScrubBuildTimeout)
	defer cancel()
	var (
		values   []scrub.Value
		failures []error
	)
	for _, src := range sources {
		got, err := src.ScrubValues(ctx, owner)
		if err != nil {
			failures = append(failures, fmt.Errorf("scrub source: %w", err))
		}
		for _, v := range got {
			values = append(values, scrub.Value{Name: v.Name, Field: v.Field, Value: v.Value})
		}
	}
	if c.keys != nil {
		got, err := c.keys.scrubValues(ctx, owner)
		if err != nil {
			failures = append(failures, err)
		}
		for _, v := range got {
			values = append(values, scrub.Value{Name: v.Name, Field: v.Field, Value: v.Value})
		}
	}
	return scrub.New(values), errors.Join(failures...)
}

// invalidateOwnerScrubber marks owner's cached scrubber stale, so the next call
// rebuilds it from the sources. The scrubber itself is KEPT: a rebuild that
// fails must still be able to answer with it, and the entry's zero builtAt is
// what makes every path rebuild.
//
// The owner's generation moves on EVERY invalidation, including when no entry
// exists yet, because a build can be in flight for an owner that has never been
// cached. A build whose generation moved is discarded rather than installed.
func (c *Controller) invalidateOwnerScrubber(owner string) {
	if owner == "" {
		return
	}
	c.secrets.scrubMu.Lock()
	defer c.secrets.scrubMu.Unlock()
	if c.secrets.scrubGen == nil {
		c.secrets.scrubGen = make(map[string]uint64)
	}
	c.secrets.scrubGen[owner]++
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
