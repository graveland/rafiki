// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vaultdb"
)

// The Vault lifecycle's timing. A token or lease is renewed once two thirds of
// its lifetime have passed (one third remains), which is early enough that one
// unreachable Vault does not let it expire; the loop wakes at the tick unless a
// row's next renewal is sooner, so a short token_period is renewed inside its
// own lifetime rather than at the next tick.
const (
	vaultLifecycleTick = 15 * time.Second
	vaultCallTimeout   = 10 * time.Second
	vaultMinRenewWake  = 250 * time.Millisecond
	vaultStaticEvery   = time.Hour
	// vaultPrimeEvery is how often the lifecycle re-reads every static Vault
	// definition to keep its value in the owner's scrub set. It bounds how long
	// a value rotated at its path stays unknown to the scrubber until a call
	// uses it, and it also keeps a definition nobody has used from aging out.
	vaultPrimeEvery      = 10 * time.Minute
	vaultStaticRetention = 30 * 24 * time.Hour
	// vaultPassBudget bounds how long one sweep spends starting renewals, so a
	// fleet of slow rows cannot stretch a single pass without limit; whatever it
	// did not reach is still due and is attempted by the next pass.
	vaultPassBudget = 30 * time.Second
	// vaultPendingEndBudget bounds one sweep's retried end-of-use work
	// separately, so a slow revoke spends its own allowance instead of the
	// renewals'.
	vaultPendingEndBudget = 30 * time.Second
	// vaultRenewWorkers bounds how many rows one pass renews at a time. A
	// renewal is one HTTP call with its own timeout, so a serial sweep would
	// let one unreachable server delay every other row by a full call timeout.
	vaultRenewWorkers = 4
	// vaultRecoveryRevokeGrace lets executors reconnect and replay their
	// running jobs into c.jobRunning before a boot decides an exited child has
	// no work left. The renewer keeps every token alive meanwhile.
	vaultRecoveryRevokeGrace = 10 * time.Minute
)

// vaultWiring is what main.go needs from a configured Vault source: the
// importer installed on the one Connect server both mounts serve. The runtime
// and lifecycle it built are already attached to the Controller.
type vaultWiring struct {
	importer *secretImporter
}

// newVaultWiring builds the Vault secret source when RAFIKI_VAULT_ADDR is set
// and returns nil when it is not configured or cannot be built. Every refusal
// logs ONE error naming the problem and leaves the daemon serving without
// Vault: a secret source is never a boot dependency. Construction itself makes
// no network request; the lifecycle built beside the runtime starts with the
// daemon and may renew persisted rows during startup, and an unreachable server
// fails only the operation that needs it (a resolve or a renewal) without
// changing the source's configured state.
//
// The signing seed is removed from the process environment FIRST, whether or
// not the source turns out to be configured. A seed left behind can mint a JWT
// for any owner, and the environment is inherited by every child this daemon
// execs (a shell, a stdio MCP server, an enrolled executor).
func newVaultWiring(ctrl *Controller, pool *pgxpool.Pool, box *secretbox.Box, boxWhy string, defs *secretsdb.Store) *vaultWiring {
	seed, seedSet := os.LookupEnv(vaultJWTKeyEnv)
	if seedSet {
		os.Unsetenv(vaultJWTKeyEnv)
	}
	addr := strings.TrimSpace(os.Getenv("RAFIKI_VAULT_ADDR"))
	if addr == "" {
		return nil
	}
	disable := func(reason string) *vaultWiring {
		slog.Error("vault: the secret source is disabled", "reason", reason)
		return nil
	}
	switch {
	case pool == nil || defs == nil:
		return disable("Vault needs the daemon database")
	case box == nil:
		return disable("no sealing key, so no Vault token can be stored: " + boxWhy)
	case seed == "":
		return disable(vaultJWTKeyEnv + " is not set; run rafiki setup")
	}
	signer, err := vault.SignerFromSeed(seed)
	if err != nil {
		return disable(err.Error())
	}
	var caPEM []byte
	if path := strings.TrimSpace(os.Getenv("RAFIKI_VAULT_CACERT")); path != "" {
		caPEM, err = os.ReadFile(path)
		if err != nil {
			return disable("reading RAFIKI_VAULT_CACERT: " + err.Error())
		}
	}
	// The remaining settings are registry rows, so a rafikid.toml [vault]
	// value reaches this daemon as the environment variable of the same row.
	role := vaultSetting("RAFIKI_VAULT_ROLE", "rafiki")
	client, err := vault.New(vault.Config{
		Addr:      addr,
		AuthMount: vaultSetting("RAFIKI_VAULT_AUTH_MOUNT", "jwt"),
		Role:      role,
		CACertPEM: caPEM,
	})
	if err != nil {
		return disable(err.Error())
	}
	issuer := vaultSetting("RAFIKI_VAULT_ISSUER", "rafiki")
	audience := vaultSetting("RAFIKI_VAULT_AUDIENCE", "rafiki")
	rt, err := newVaultRuntime(client, signer, vaultdb.New(pool, box), issuer, audience)
	if err != nil {
		return disable(err.Error())
	}
	// The lifecycle is built BEFORE SetVault publishes the runtime: its
	// constructor installs the wake hook, and a resolve that lands between the
	// publish and the install would store a row no loop ever hears about.
	life := newVaultLifecycle(ctrl, rt)
	ctrl.SetVault(rt)
	ctrl.vaultLife = life
	slog.Info("vault: secret source configured", "addr", addr, "role", role)
	imp := newSecretImporter(client, signer, issuer, audience, vaultSetting("RAFIKI_VAULT_KV_MOUNT", defaultImportMount), defs)
	if imp != nil {
		imp.onChange = ctrl.primeVaultOwner
	}
	return &vaultWiring{importer: imp}
}

// vaultSetting reads one [vault] setting from the environment the config
// registry injected, falling back to the registry's own default. Inject writes
// only what rafikid.toml carries, so an unset key keeps its documented default.
func vaultSetting(name, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return fallback
}

// vaultLifecycle is the daemon's periodic Vault work: renewing each child token
// and lease, expiring static values nobody has read for a month, and the
// deferred end-of-use a boot arms for children it did not resume.
type vaultLifecycle struct {
	ctrl *Controller
	rt   *vaultRuntime

	tick            time.Duration
	callTimeout     time.Duration
	passBudget      time.Duration
	pendingBudget   time.Duration
	recoveryGrace   time.Duration
	staticRetention time.Duration
	staticEvery     time.Duration
	primeEvery      time.Duration
	now             func() time.Time

	// mu guards lifetimes, staticAt, the pending end-of-use work and the
	// renewal-cleanup retries. lifetimes
	// is the longest lifetime observed for a row, keyed "token:<child>" or
	// "lease:<row id>", which is the denominator "one third remaining" needs:
	// the store records only an expiry, and renewing at a fraction of the
	// CURRENT remaining lifetime without a denominator that grows back would
	// renew every tick. Entries are pruned as rows leave the live set.
	lifetimes map[string]time.Duration
	// staticAt is when the static sweep last ran, so it runs hourly rather than
	// on every tick.
	staticAt time.Time
	// primeAt is when every static definition was last re-read, and
	// primeOwners the owners whose definitions changed since the last pass and
	// are read ahead of the next full sweep.
	primeAt     time.Time
	primeOwners map[string]struct{}
	// pendingEnds is the end-of-use work still owed: a child whose evaluation
	// found a lifecycle operation in flight, or whose store call failed
	// transiently. Each pass retries everything here; a successful evaluation
	// removes the entry.
	pendingEnds map[string]struct{}
	// pendingLogged is the children already warned about, so a retrying sweep
	// logs one WARN per pending spell rather than one per tick.
	pendingLogged map[string]bool
	// revokeRetries is the durable half of a renewal failure whose store write
	// did not land: a token tombstone ("token:<child>") or a resolution end
	// ("lease:<row id>"). It is deliberately separate from pendingEnds, which
	// is a child's whole end-of-use evaluation (Vault revoke included); this is
	// only the SQL that drops a credential Vault has already stopped renewing.
	// A later pass retries everything here.
	revokeRetries map[string]vaultRevokeRetry
	// revokeRetryLogged is the entries already warned about, for the same
	// one-WARN-per-spell reason as pendingLogged.
	revokeRetryLogged map[string]bool

	mu sync.Mutex

	// wakeCh is signalled by a resolve that stored a token, so the loop learns
	// about the row now rather than at its next tick.
	wakeCh chan struct{}

	cancel context.CancelFunc
	done   chan struct{}
}

// vaultRevokeRetry is one pending renewal-cleanup write. Exactly one of
// ChildID (a token tombstone) or ResolutionID (a resolution end) is set.
//
// Accessor is the token GENERATION a token tombstone was queued for. A retry
// writes only while the row still holds that token, so a tombstone that could
// not land before the child logged in again does not revoke the new token. An
// empty Accessor means the generation could not be read when the item was
// queued (a failed relaunch rollback on a broken store), and the retry then
// re-reads it rather than guessing.
type vaultRevokeRetry struct {
	ChildID      string
	Accessor     string
	ResolutionID string
	Owner        string
}

// key is the retry set's identity, which is also what a duplicate failure
// deduplicates on.
func (r vaultRevokeRetry) key() string {
	if r.ResolutionID != "" {
		return "lease:" + r.ResolutionID
	}
	return "token:" + r.ChildID
}

func newVaultLifecycle(ctrl *Controller, rt *vaultRuntime) *vaultLifecycle {
	l := &vaultLifecycle{
		ctrl:            ctrl,
		rt:              rt,
		tick:            vaultLifecycleTick,
		callTimeout:     vaultCallTimeout,
		passBudget:      vaultPassBudget,
		pendingBudget:   vaultPendingEndBudget,
		recoveryGrace:   vaultRecoveryRevokeGrace,
		staticRetention: vaultStaticRetention,
		staticEvery:     vaultStaticEvery,
		primeEvery:      vaultPrimeEvery,
		now:             time.Now,
		wakeCh:          make(chan struct{}, 1),
	}
	// A resolve stores a token between passes, and the loop is usually asleep
	// on its tick by then. Without this wake a row created just after a pass
	// waits up to the whole tick before it is even KNOWN, which lapses any
	// token_period shorter than that wait.
	if rt != nil {
		rt.wake = l.wake
	}
	return l
}

// wake asks the loop to run a pass now instead of waiting out its timer. The
// channel is buffered and a send that finds it full is dropped, so many
// resolves in one interval cost one extra pass.
func (l *vaultLifecycle) wake() {
	if l == nil || l.wakeCh == nil {
		return
	}
	select {
	case l.wakeCh <- struct{}{}:
	default:
	}
}

// start runs the loop under parent until stop or the parent's cancellation.
func (l *vaultLifecycle) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	l.cancel = cancel
	l.done = make(chan struct{})
	go func() {
		defer close(l.done)
		l.run(ctx)
	}()
}

// stop ends the loop and waits for it to leave, bounded so a Vault call that is
// already in flight cannot hold daemon shutdown.
func (l *vaultLifecycle) stop() {
	if l.cancel == nil {
		return
	}
	l.cancel()
	if l.done == nil {
		return
	}
	select {
	case <-l.done:
	case <-time.After(5 * time.Second):
		slog.Warn("vault: the lifecycle loop did not stop within its bound")
	}
}

func (l *vaultLifecycle) run(ctx context.Context) {
	for {
		wait := l.pass(ctx)
		if wait <= 0 || wait > l.tick {
			wait = l.tick
		}
		if wait < vaultMinRenewWake {
			wait = vaultMinRenewWake
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-l.wakeCh:
			// A token was stored since the last pass. Run one now so the row is
			// KNOWN and its renewal is scheduled inside its own lifetime; the
			// pass that follows returns the wait that reaches that deadline.
			timer.Stop()
		case <-timer.C:
		}
	}
}

// pass performs one sweep and reports how long to wait before the next: the
// tick, unless a row's next renewal is sooner.
//
// The budget bounds how long a pass spends STARTING renewals. A renewal already
// in flight keeps its own call timeout, because one that failed for the sweep's
// budget rather than Vault's answer must not be mistaken for a refusal (which
// revokes the token); rows the budget did not reach are still due and are
// attempted by the next pass.
//
// The wait is measured from the pass's COMPLETION: the caller sleeps after the
// pass returns, so a wait counted from the start would add the pass's own
// duration to it and let a slow sweep renew a short-period row late. Pending
// end-of-use work runs LAST, under its own budget, so a slow revoke can never
// keep a due renewal from starting.
func (l *vaultLifecycle) pass(parent context.Context) time.Duration {
	if parent.Err() != nil {
		return l.tick
	}
	started := time.Now()
	budget, cancel := context.WithTimeout(parent, l.passBudget)
	defer cancel()
	now := l.now()
	next := l.tick
	if wait := l.renewTokens(parent, budget, now); wait > 0 && wait < next {
		next = wait
	}
	if wait := l.renewLeases(parent, budget, now); wait > 0 && wait < next {
		next = wait
	}
	l.expireStatic(budget, now)
	l.primeStatic(parent, now)

	pendingBudget, pendingCancel := context.WithTimeout(parent, l.pendingBudget)
	l.retryRevokeCleanups(pendingBudget)
	l.retryPendingEnds(pendingBudget)
	pendingCancel()

	// Subtract the time the pass itself took, so the sleep that follows lands on
	// the deadline the renewals computed rather than that deadline plus this
	// sweep's duration.
	if elapsed := time.Since(started); elapsed > 0 {
		next -= elapsed
	}
	if next < vaultMinRenewWake {
		next = vaultMinRenewWake
	}
	return next
}

// retryPendingEnds re-runs every end-of-use evaluation an earlier pass or exit
// could not finish. An evaluation that is still owed leaves its entry in place,
// so a resume that is in flight and then fails is retried on the next pass.
func (l *vaultLifecycle) retryPendingEnds(ctx context.Context) {
	for _, childID := range l.pendingEndList() {
		if ctx.Err() != nil {
			return
		}
		l.ctrl.maybeEndVault(childID)
	}
}

// renewTokens renews every live child token whose owner this daemon is and
// which has less than a third of its lifetime left, and reports the shortest
// wait before the next one is due.
func (l *vaultLifecycle) renewTokens(parent, budget context.Context, now time.Time) time.Duration {
	rows, err := l.liveTokens(budget)
	if err != nil {
		// The row set is unknown, so no lifetime baseline is pruned: a
		// transient read must not cost every row its denominator.
		slog.Warn("vault: listing live child tokens failed", "error", err)
		return 0
	}
	seen := make(map[string]struct{}, len(rows))
	var due []vaultdb.TokenRow
	var soonest time.Duration
	for _, row := range rows {
		if !l.ctrl.vaultOwnsToken(row.ChildID) {
			// Another daemon's child. Its token is that daemon's to renew and
			// to revoke, and touching it here would race that daemon's own
			// renewer.
			continue
		}
		key := "token:" + row.ChildID
		seen[key] = struct{}{}
		at := l.dueAt(key, now, row.ExpiresAt)
		if !now.Before(at) {
			due = append(due, row)
			continue
		}
		soonest = earlier(soonest, at.Sub(now))
	}
	l.pruneLifetimes("token:", seen)

	// The rows are independent, so they are renewed concurrently: one
	// unreachable row must not delay every other row by a full call timeout.
	expiries := make([]time.Time, len(due))
	l.forEachRenewal(len(due), func(i int) {
		if budget.Err() != nil {
			return
		}
		expiries[i] = l.renewToken(parent, due[i])
	})
	for i, expires := range expiries {
		if expires.IsZero() {
			continue
		}
		// The wake comes from the expiry the renewal just produced, never from
		// the map entry read before it: a token_period shorter than the tick
		// must be renewed inside its own lifetime.
		key := "token:" + due[i].ChildID
		at := expires.Add(-l.lifetime(key, expires.Sub(now)) / 3)
		if now.Before(at) {
			soonest = earlier(soonest, at.Sub(now))
		}
	}
	return soonest
}

func (l *vaultLifecycle) liveTokens(parent context.Context) ([]vaultdb.TokenRow, error) {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	return l.rt.store.LiveTokens(ctx)
}

// renewToken renews one child's token and returns the expiry it now holds, or
// the zero time when there was nothing to renew or no new lifetime came back. A
// renewal failure revokes the row: a token whose renewal was refused cannot be
// trusted to outlive its TTL, and every lease it created dies with it in Vault.
func (l *vaultLifecycle) renewToken(parent context.Context, row vaultdb.TokenRow) time.Time {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	owner, accessor, token, _, ok, err := l.rt.store.Token(ctx, row.ChildID)
	if err != nil || !ok {
		// The row left the live set between the list and the open (a revoke, an
		// expiry or an end of use): there is nothing to renew.
		return time.Time{}
	}
	ttl, err := l.rt.client.RenewSelf(ctx, token)
	if err != nil && parent.Err() != nil {
		// The lifecycle context ended (daemon shutdown), so this is not a
		// Vault refusal: revoking on it would end a child's use for a
		// redeploy. The next daemon renews the token normally.
		return time.Time{}
	}
	if err != nil || ttl <= 0 {
		if err != nil {
			// Vault's own error text is peer-controlled (it can echo the token
			// it just saw), so only a fixed status classification is logged.
			slog.Warn("vault: renewing a child token failed; revoking it",
				"child", row.ChildID, "status", vaultFailureWord(err))
		} else {
			slog.Warn("vault: renewing a child token returned no lifetime; revoking it", "child", row.ChildID)
		}
		l.endToken(row.ChildID, owner, accessor, "renewal failed")
		return time.Time{}
	}
	expires := l.now().Add(ttl)
	if err := l.rt.store.TouchToken(ctx, row.ChildID, expires); err != nil {
		slog.Warn("vault: recording a renewed token's expiry failed", "child", row.ChildID, "error", err)
	}
	l.lifetime("token:"+row.ChildID, ttl)
	return expires
}

// renewLeases renews every live dynamic resolution with less than a third of
// its lease left. A lease that cannot be renewed (or whose child token is gone)
// is ended: the row's sealed values are shredded and its scrubbed envs leave the
// owner's scrub set.
func (l *vaultLifecycle) renewLeases(parent, budget context.Context, now time.Time) time.Duration {
	rows, err := l.liveLeases(budget)
	if err != nil {
		slog.Warn("vault: listing live Vault leases failed", "error", err)
		return 0
	}
	seen := make(map[string]struct{}, len(rows))
	var due []vaultdb.LeaseRow
	var soonest time.Duration
	for _, row := range rows {
		if row.LeaseExpires == nil {
			// Vault reported no lease duration, so there is no deadline to
			// renew before. The row ends with the child's token (the end-of-use
			// path tombstones the token, and the next sweep finds the lease
			// without one).
			continue
		}
		if !l.ctrl.vaultOwnsToken(row.ChildID) {
			continue
		}
		key := "lease:" + row.ID
		seen[key] = struct{}{}
		at := l.dueAt(key, now, *row.LeaseExpires)
		if !now.Before(at) {
			due = append(due, row)
			continue
		}
		soonest = earlier(soonest, at.Sub(now))
	}
	l.pruneLifetimes("lease:", seen)

	expiries := make([]time.Time, len(due))
	l.forEachRenewal(len(due), func(i int) {
		if budget.Err() != nil {
			return
		}
		expiries[i] = l.renewLease(parent, due[i])
	})
	for i, expires := range expiries {
		if expires.IsZero() {
			continue
		}
		key := "lease:" + due[i].ID
		at := expires.Add(-l.lifetime(key, expires.Sub(now)) / 3)
		if now.Before(at) {
			soonest = earlier(soonest, at.Sub(now))
		}
	}
	return soonest
}

func (l *vaultLifecycle) liveLeases(parent context.Context) ([]vaultdb.LeaseRow, error) {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	return l.rt.store.LiveLeases(ctx)
}

// renewLease renews one dynamic lease and returns the expiry it now holds.
func (l *vaultLifecycle) renewLease(parent context.Context, row vaultdb.LeaseRow) time.Time {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	_, _, token, _, ok, err := l.rt.store.Token(ctx, row.ChildID)
	if err != nil || !ok {
		// The lease belongs to the child's token, so a token that is gone took
		// the lease with it. End the row rather than hand out a credential
		// Vault has already dropped.
		slog.Warn("vault: a live lease outlived its child token; ending it",
			"child", row.ChildID, "row", row.ID)
		l.endLease(row, "the child token is gone")
		return time.Time{}
	}
	ttl, err := l.rt.client.RenewLease(ctx, token, row.LeaseID)
	if err != nil && parent.Err() != nil {
		// Same rule as a token: a cancelled lifecycle is not a dead lease.
		return time.Time{}
	}
	if err != nil || ttl <= 0 {
		if err != nil {
			// row.ID is the local row id; Vault's lease_id is peer-controlled
			// and never logged.
			slog.Warn("vault: renewing a Vault lease failed; ending it",
				"child", row.ChildID, "row", row.ID, "status", vaultFailureWord(err))
		} else {
			slog.Warn("vault: renewing a Vault lease returned no lifetime; ending it",
				"child", row.ChildID, "row", row.ID)
		}
		l.endLease(row, "renewal failed")
		return time.Time{}
	}
	expires := l.now().Add(ttl)
	if err := l.rt.store.TouchLease(ctx, row.ID, expires); err != nil {
		slog.Warn("vault: recording a renewed lease's expiry failed",
			"child", row.ChildID, "row", row.ID, "error", err)
	}
	l.lifetime("lease:"+row.ID, ttl)
	return expires
}

// endToken tombstones a child's token after its renewal failed, so no later
// resolve can reuse it, and rebuilds the owner's scrub set: the sealed values
// the renewal's failure path ends are values the scrubber may have cached.
//
// The write runs on a FRESH detached short context. The renewal that failed
// most often failed BY ITS CONTEXT DEADLINE (an unreachable or hung Vault), so
// reusing that context would make the tombstone fail for the same reason and
// leave a token the daemon has promised to drop. A write that still fails is
// kept in the retry set for a later pass, never merely logged away.
//
// accessor is the generation of the token whose renewal failed, taken from the
// same read that opened it. The tombstone is bound to it, so a retry that runs
// after the child logged in again cannot revoke that newer token.
func (l *vaultLifecycle) endToken(childID, owner, accessor, why string) {
	ctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
	defer cancel()
	changed, err := l.rt.store.MarkTokenRevokedIfAccessor(ctx, childID, accessor)
	if err != nil {
		if l.queueRevokeRetry(vaultRevokeRetry{ChildID: childID, Accessor: accessor, Owner: owner}) {
			slog.Warn("vault: marking an unrenewable child token revoked failed; retrying on a later pass",
				"child", childID, "reason", why, "error", err)
		}
		return
	}
	l.dropRevokeRetry("token:" + childID)
	if changed {
		l.ctrl.invalidateOwnerScrubber(owner)
	}
}

// endLease ends one dynamic resolution whose lease is dead. Like endToken, the
// write is detached from the renewal's context so a timeout cannot defeat it,
// and a failed write is retried by a later pass.
func (l *vaultLifecycle) endLease(row vaultdb.LeaseRow, why string) {
	ctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
	defer cancel()
	if err := l.rt.store.EndResolution(ctx, row.ID); err != nil {
		if l.queueRevokeRetry(vaultRevokeRetry{ChildID: row.ChildID, ResolutionID: row.ID, Owner: row.Owner}) {
			slog.Warn("vault: ending an unrenewable resolution failed; retrying on a later pass",
				"child", row.ChildID, "row", row.ID, "reason", why, "error", err)
		}
		return
	}
	l.dropRevokeRetry("lease:" + row.ID)
	l.ctrl.invalidateOwnerScrubber(row.Owner)
}

// dueAt is when a row's renewal is owed: one third of its lifetime before it
// expires. A row already at or past that point is due now, which includes an
// already-expired row (the renewal then fails and tombstones it).
func (l *vaultLifecycle) dueAt(key string, now, expires time.Time) time.Time {
	remaining := expires.Sub(now)
	if remaining <= 0 {
		return now
	}
	total := l.lifetime(key, remaining)
	return expires.Add(-total / 3)
}

// lifetime records the longest lifetime seen for a row and returns it. The
// first observation after a restart becomes the baseline, so a nearly expired
// token is renewed immediately; Vault's renew-self resets the period, so the
// baseline is the token's real lifetime again after that.
func (l *vaultLifecycle) lifetime(key string, remaining time.Duration) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lifetimes == nil {
		l.lifetimes = make(map[string]time.Duration)
	}
	if remaining > l.lifetimes[key] {
		l.lifetimes[key] = remaining
	}
	total := l.lifetimes[key]
	if total < remaining {
		total = remaining
	}
	return total
}

// pruneLifetimes drops the baselines of rows an earlier pass saw and this one
// did not: a revoked, expired or deleted row must not leave a growing map
// behind. A read failure skips pruning entirely, so a transient database error
// does not cost every remaining row its denominator.
func (l *vaultLifecycle) pruneLifetimes(prefix string, seen map[string]struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for key := range l.lifetimes {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if _, ok := seen[key]; !ok {
			delete(l.lifetimes, key)
		}
	}
}

// forEachRenewal runs fn for n rows on at most vaultRenewWorkers goroutines.
// Each index is visited once, so every row is attempted in one pass even when
// one of them is slow; the pass's own context bounds the whole sweep.
func (l *vaultLifecycle) forEachRenewal(n int, fn func(i int)) {
	if n <= 0 {
		return
	}
	workers := min(n, vaultRenewWorkers)
	index := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range index {
				fn(i)
			}
		}()
	}
	for i := range n {
		index <- i
	}
	close(index)
	wg.Wait()
}

// earlier keeps the shorter of two waits. Zero means "nothing known", so it
// always yields to a real duration.
func earlier(cur, next time.Duration) time.Duration {
	if cur == 0 || next < cur {
		return next
	}
	return cur
}

// vaultFailureWord classifies a Vault call failure for a log line without
// repeating any peer-controlled text. Vault's errors[] array and a refused
// redirect's destination host both come from the HTTP peer and can echo a
// credential, so a log may name only the status class.
func vaultFailureWord(err error) string {
	var ve *vault.Error
	switch {
	case errors.As(err, &ve):
		return "http_" + strconv.Itoa(ve.Status)
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "transport"
	}
}

// retryRevokeCleanups re-attempts the durable half of a renewal failure whose
// store write did not land. Unlike pendingEnds this is only the SQL tombstone
// or resolution end: Vault has already stopped renewing the credential, so the
// row must be made unusable even if the child is still nominally live.
//
// The queued work is a DELAYED destructive write, and child rows are shared
// between daemons, so ownership is re-resolved before each one: a daemon that
// adopted or took over the child since the failure owns the row now, and this
// pass must neither tombstone nor end it. An item that is no longer ours is
// dropped (INFO, local ids only), not kept pending.
func (l *vaultLifecycle) retryRevokeCleanups(ctx context.Context) {
	for _, r := range l.revokeRetryList() {
		if ctx.Err() != nil {
			return
		}
		l.runRevokeCleanup(ctx, r)
	}
}

func (l *vaultLifecycle) runRevokeCleanup(ctx context.Context, r vaultRevokeRetry) {
	if !l.ctrl.vaultOwnsToken(r.ChildID) {
		l.dropRevokeRetry(r.key())
		slog.Info("vault: dropping a retried Vault cleanup for a child another daemon now owns",
			"child", r.ChildID, "row", r.ResolutionID, "status", "dropped")
		return
	}
	switch {
	case r.ResolutionID != "":
		if err := l.rt.store.EndResolution(ctx, r.ResolutionID); err != nil {
			if l.markRevokeRetryLogged(r.key()) {
				slog.Warn("vault: a retried resolution end failed; keeping it for the next pass",
					"child", r.ChildID, "row", r.ResolutionID, "error", err)
			}
			return
		}
	case r.Accessor == "":
		// A rollback queued while the store was unreachable could not name the
		// row's generation. Re-evaluate here: read the row, revoke a live token
		// minted since the reopen, and tombstone the generation seen.
		if _, err := l.ctrl.restoreVaultRevocation(ctx, r.ChildID); err != nil {
			if l.markRevokeRetryLogged(r.key()) {
				slog.Warn("vault: a retried token tombstone failed; keeping it for the next pass",
					"child", r.ChildID, "error", err)
			}
			return
		}
	default:
		changed, err := l.rt.store.MarkTokenRevokedIfAccessor(ctx, r.ChildID, r.Accessor)
		if err != nil {
			if l.markRevokeRetryLogged(r.key()) {
				slog.Warn("vault: a retried token tombstone failed; keeping it for the next pass",
					"child", r.ChildID, "error", err)
			}
			return
		}
		if !changed {
			// The row was replaced (a fresh login) or is gone, so the token this
			// cleanup was meant for no longer exists. Writing anyway would revoke
			// a credential that is still live.
			l.dropRevokeRetry(r.key())
			slog.Info("vault: dropping a retried Vault token cleanup whose token has been replaced",
				"child", r.ChildID, "status", "dropped")
			return
		}
	}
	l.dropRevokeRetry(r.key())
	if r.Owner != "" {
		l.ctrl.invalidateOwnerScrubber(r.Owner)
	}
}

// queueRevokeRetry adds one pending cleanup and reports whether it was not
// already queued (the caller warns only on the first failure of a spell).
func (l *vaultLifecycle) queueRevokeRetry(r vaultRevokeRetry) (first bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revokeRetries == nil {
		l.revokeRetries = make(map[string]vaultRevokeRetry)
	}
	key := r.key()
	if _, ok := l.revokeRetries[key]; ok {
		return false
	}
	l.revokeRetries[key] = r
	return true
}

func (l *vaultLifecycle) dropRevokeRetry(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.revokeRetries, key)
	delete(l.revokeRetryLogged, key)
}

// markRevokeRetryLogged reports whether key has already been warned about, and
// records it when not.
func (l *vaultLifecycle) markRevokeRetryLogged(key string) (already bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revokeRetryLogged == nil {
		l.revokeRetryLogged = make(map[string]bool)
	}
	if l.revokeRetryLogged[key] {
		return true
	}
	l.revokeRetryLogged[key] = true
	return false
}

func (l *vaultLifecycle) revokeRetryList() []vaultRevokeRetry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]vaultRevokeRetry, 0, len(l.revokeRetries))
	for _, r := range l.revokeRetries {
		out = append(out, r)
	}
	return out
}

// markPendingEnd records that childID's end of use is still owed and reports
// whether this is the first time it is pending.
func (l *vaultLifecycle) markPendingEnd(childID string) (first bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pendingEnds == nil {
		l.pendingEnds = make(map[string]struct{})
	}
	if _, ok := l.pendingEnds[childID]; ok {
		return false
	}
	l.pendingEnds[childID] = struct{}{}
	return true
}

func (l *vaultLifecycle) clearPendingEnd(childID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.pendingEnds, childID)
	delete(l.pendingLogged, childID)
}

func (l *vaultLifecycle) pendingEndList() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.pendingEnds))
	for id := range l.pendingEnds {
		out = append(out, id)
	}
	return out
}

// markPendingLogged reports whether childID has already been warned about, and
// records it when not.
func (l *vaultLifecycle) markPendingLogged(childID string) (already bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pendingLogged == nil {
		l.pendingLogged = make(map[string]bool)
	}
	if l.pendingLogged[childID] {
		return true
	}
	l.pendingLogged[childID] = true
	return false
}

// expireStatic ends static (owner-scoped, KV) resolutions nobody has read for
// vaultStaticRetention, hourly. A static value is a long-lived credential, so it
// stays in the owner's scrub set while it could still be in output; a rotation
// at the path writes a new row and the old one ages out.
func (l *vaultLifecycle) expireStatic(parent context.Context, now time.Time) {
	l.mu.Lock()
	due := l.staticAt.IsZero() || now.Sub(l.staticAt) >= l.staticEvery
	if due {
		l.staticAt = now
	}
	l.mu.Unlock()
	if !due {
		return
	}
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	n, err := l.rt.store.ExpireStatic(ctx, now.Add(-l.staticRetention))
	if err != nil {
		slog.Warn("vault: expiring stale static resolutions failed", "error", err)
		return
	}
	if n > 0 {
		// The store ends rows by age and reports only how many, never whose, so
		// every owner's scrubber is rebuilt rather than guessing an owner.
		l.ctrl.invalidateAllScrubbers()
	}
}

// requestPrime asks the loop to read an owner's static Vault definitions now,
// because one of them was just created or edited. The work happens on the loop,
// so the verb that triggered it never waits on Vault.
func (l *vaultLifecycle) requestPrime(owner string) {
	if l == nil || owner == "" {
		return
	}
	l.mu.Lock()
	if l.primeOwners == nil {
		l.primeOwners = map[string]struct{}{}
	}
	l.primeOwners[owner] = struct{}{}
	l.mu.Unlock()
	l.wake()
}

// primeStatic reads static Vault definitions into their owners' scrub sets: the
// owners that changed a definition since the last pass, and every owner on the
// first pass and every vaultPrimeEvery after it. A Vault value is otherwise
// unknown to the scrubber until a call resolves it, so a .env that holds it
// would print in the clear. A primeEvery of zero turns the periodic sweep off
// (a test that counts Vault calls); a requested owner is still read. It runs
// under its own budget, so slow renewals
// cannot starve it and a slow Vault cannot hold the loop.
func (l *vaultLifecycle) primeStatic(parent context.Context, now time.Time) {
	l.mu.Lock()
	all := l.primeEvery > 0 && (l.primeAt.IsZero() || now.Sub(l.primeAt) >= l.primeEvery)
	if all {
		l.primeAt = now
	}
	owners := l.primeOwners
	l.primeOwners = nil
	l.mu.Unlock()
	if !all && len(owners) == 0 {
		return
	}
	st := l.ctrl.secrets.store
	if st == nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, l.pendingBudget)
	defer cancel()

	byOwner := map[string][]secrets.Definition{}
	var order []string
	add := func(d secrets.Definition) {
		if _, seen := byOwner[d.Owner]; !seen {
			order = append(order, d.Owner)
		}
		byOwner[d.Owner] = append(byOwner[d.Owner], d)
	}
	if all {
		defs, err := st.ListVaultDefinitions(ctx)
		if err != nil {
			slog.Warn("vault prime: listing definitions failed", "error", err)
			return
		}
		for _, d := range defs {
			add(d)
		}
	} else {
		for owner := range owners {
			defs, err := st.ListDefinitions(ctx, owner)
			if err != nil {
				slog.Warn("vault prime: listing an owner's definitions failed", "owner", owner, "error", err)
				continue
			}
			for _, d := range defs {
				if d.Source == secrets.SourceVault {
					add(d)
				}
			}
		}
	}
	for _, owner := range order {
		if ctx.Err() != nil {
			return
		}
		l.rt.primeOwner(ctx, owner, byOwner[owner])
	}
}

// primeVaultOwner is the nil-safe entry the definition verbs call after they
// write a Vault definition.
func (c *Controller) primeVaultOwner(owner string) {
	if c == nil || c.vaultLife == nil {
		return
	}
	c.vaultLife.requestPrime(owner)
}

// invalidateAllScrubbers discards every cached owner scrubber, the fallback for
// a write that cannot name the owners it affected.
func (c *Controller) invalidateAllScrubbers() {
	c.secrets.scrubMu.Lock()
	defer c.secrets.scrubMu.Unlock()
	for owner, gen := range c.secrets.scrubGen {
		c.secrets.scrubGen[owner] = gen + 1
	}
	for owner, entry := range c.secrets.scrubbers {
		entry.builtAt = time.Time{}
		c.secrets.scrubbers[owner] = entry
	}
}

// vaultOwnsToken reports whether this daemon may renew or revoke childID's
// Vault token.
//
// The child store decides for a row this daemon still holds. A row it has
// deleted is still ours when this daemon closed it while a job was running
// (vaultClosed): that job's credential must keep renewing after the close, and
// its exit is what finally revokes the token.
func (c *Controller) vaultOwnsToken(childID string) bool {
	if c.st != nil {
		if snap, ok := c.st.Get(childID); ok {
			return c.ownsChildRow(snap)
		}
	}
	return c.vaultClosedChild(childID)
}

// markVaultUseEnded records that childID's Vault use has ended. A late
// background resolve checks this before it mints or stores a credential.
func (c *Controller) markVaultUseEnded(childID string) {
	if childID == "" {
		return
	}
	c.vaultEndedMu.Lock()
	if c.vaultEnded == nil {
		c.vaultEnded = make(map[string]struct{})
	}
	c.vaultEnded[childID] = struct{}{}
	c.vaultEndedMu.Unlock()
}

// clearVaultUseEnded removes the denial for a relaunch and reports whether one
// was present.
func (c *Controller) clearVaultUseEnded(childID string) bool {
	if childID == "" {
		return false
	}
	c.vaultEndedMu.Lock()
	defer c.vaultEndedMu.Unlock()
	_, ok := c.vaultEnded[childID]
	delete(c.vaultEnded, childID)
	return ok
}

// vaultUseEnded reports whether childID's Vault use has ended.
func (c *Controller) vaultUseEnded(childID string) bool {
	if childID == "" {
		return false
	}
	c.vaultEndedMu.Lock()
	defer c.vaultEndedMu.Unlock()
	_, ok := c.vaultEnded[childID]
	return ok
}

// vaultEndMarkCandidate reports whether an exited, owned, idle child needs the
// use-ended denial recorded. It is the cheap pre-check before taking the
// lifecycle claim.
func (c *Controller) vaultEndMarkCandidate(childID string) bool {
	if c.secrets.vault == nil || c.st == nil || c.stopping.Load() || childID == "" {
		return false
	}
	if snap, ok := c.st.Get(childID); ok {
		if snap.Status != protocol.StatusExited || !c.ownsChildRow(snap) {
			return false
		}
	} else if !c.vaultClosedChild(childID) {
		return false
	}
	if c.cm != nil {
		if _, live := c.cm.Get(childID); live {
			return false
		}
	}
	if c.runningJobsFor(childID) != 0 {
		return false
	}
	return true
}

// markVaultRelaunching records that childID's relaunch is in progress, so a
// resolve before the child goes live is allowed. Cleared on commit or rollback.
func (c *Controller) markVaultRelaunching(childID string) {
	if childID == "" {
		return
	}
	c.vaultRelaunchMu.Lock()
	if c.vaultRelaunching == nil {
		c.vaultRelaunching = make(map[string]struct{})
	}
	c.vaultRelaunching[childID] = struct{}{}
	c.vaultRelaunchMu.Unlock()
}

func (c *Controller) clearVaultRelaunching(childID string) {
	if childID == "" {
		return
	}
	c.vaultRelaunchMu.Lock()
	delete(c.vaultRelaunching, childID)
	c.vaultRelaunchMu.Unlock()
}

func (c *Controller) vaultRelaunchActive(childID string) bool {
	if childID == "" {
		return false
	}
	c.vaultRelaunchMu.Lock()
	defer c.vaultRelaunchMu.Unlock()
	_, ok := c.vaultRelaunching[childID]
	return ok
}

// vaultResolveAllowed reports whether a Vault resolve for childID is allowed
// now. An exited, owned, idle child with no active relaunch is refused: a
// late background resolve must not mint or store a credential for it. The
// in-memory use-ended denial is checked too, and a relaunch (claim or open
// transition) allows the resolve before the child goes live.
func (c *Controller) vaultResolveAllowed(childID string) bool {
	if childID == "" {
		return true
	}
	if c.vaultUseEnded(childID) {
		return false
	}
	if c.vaultRelaunchActive(childID) {
		return true
	}
	if c.spawnClaims.relaunching(childID) {
		return true
	}
	if c.st == nil {
		return true
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return true
	}
	if snap.Status != protocol.StatusExited || !c.ownsChildRow(snap) {
		return true
	}
	if c.cm != nil {
		if _, live := c.cm.Get(childID); live {
			return true
		}
	}
	if c.runningJobsFor(childID) != 0 {
		return true
	}
	return false
}

// markVaultEndedIfUnused records the denial for an ended child without a token
// row, so a background resolve that has not stored a token yet cannot do so
// after the exit. It applies the same ownership, liveness and job guards as
// endVaultUse.
func (c *Controller) markVaultEndedIfUnused(childID string) {
	if c.secrets.vault == nil || c.st == nil || c.stopping.Load() || childID == "" {
		return
	}
	if snap, ok := c.st.Get(childID); ok {
		if snap.Status != protocol.StatusExited || !c.ownsChildRow(snap) {
			return
		}
	} else if !c.vaultClosedChild(childID) {
		return
	}
	if c.cm != nil {
		if _, live := c.cm.Get(childID); live {
			return
		}
	}
	if c.runningJobsFor(childID) != 0 {
		return
	}
	c.markVaultUseEnded(childID)
}

// maybeEndVault revokes a child's Vault token once its use has ended: the child
// has exited, no job it started is still known to be running, and this daemon
// owns its row.
//
// The evaluation runs under the child's lifecycle claim, the SAME claim
// resumeClaimed holds from before it reopens a revoked row until the relaunch
// returns. A resume in flight therefore makes this skip instead of revoking a
// token the resume just cleared, and the work stays pending so a resume that
// then fails is retried by the next sweep.
//
// The claim is the STOPPED kind: this evaluation is ending a child's use, not
// relaunching it, so a send that arrives meanwhile is refused as "child has
// exited" rather than queued as if a resume were in flight.
//
// A budget halt does not end use: a halted child is still live, and its running
// jobs keep their credentials. An executor disconnect does not either: the job
// stays in c.jobRunning until its replay reports an exit or reports it gone.
// Nor does the daemon's own shutdown: it leaves every child resumable, so their
// tokens must survive it, and the next boot's recovery grace decides.
func (c *Controller) maybeEndVault(childID string) {
	if c.secrets.vault == nil || childID == "" {
		return
	}
	// The cheap checks run WITHOUT the claim first. Holding the claim across a
	// revoke (up to the 10 s call timeout) makes every other lifecycle verb for
	// this child skip, and a boot-time job-exit replay must not consume an
	// auto-resume that way. A live child, or one that never used Vault, never
	// takes the claim here; an exited child that did use Vault takes it briefly
	// to record the use-ended denial.
	owed, err := c.vaultEndOwed(childID)
	if err != nil {
		c.keepVaultEndPending(childID, err)
		return
	}
	if !owed {
		if c.vaultUseEnded(childID) || !c.vaultEndMarkCandidate(childID) {
			c.clearVaultEndPending(childID)
			return
		}
		if c.spawnClaims.relaunching(childID) {
			// A resume owns the child right now; it decides whether the child
			// becomes live or its failed rollback restores the denial.
			c.clearVaultEndPending(childID)
			return
		}
		// Marking the use-ended denial must hold the lifecycle claim too: a
		// relaunch clears the memo just before it makes the child live, and a
		// sweep racing that window would otherwise mark a live child ended.
		if !c.spawnClaims.tryClaimStopped(childID) {
			// A stopped lifecycle verb owns the child right now; keep the
			// pending flag so a later pass retries the mark instead of losing it.
			c.keepVaultEndPending(childID, nil)
			return
		}
		c.markVaultEndedIfUnused(childID)
		c.spawnClaims.release(childID)
		c.clearVaultEndPending(childID)
		return
	}
	if !c.spawnClaims.tryClaimStopped(childID) {
		// A resume, a spawn or another lifecycle verb owns the child right
		// now. Leave the work owed rather than racing it.
		c.keepVaultEndPending(childID, nil)
		return
	}
	defer c.spawnClaims.release(childID)
	// Everything is re-checked under the claim: the state above may have moved
	// between it and the claim, and only the claim guarantees it has not.
	if err := c.endVaultUse(childID); err != nil {
		c.keepVaultEndPending(childID, err)
		return
	}
	c.clearVaultEndPending(childID)
}

// vaultEndOwed reports whether childID's end of use is actually owed, without
// taking the lifecycle claim: the child is exited, this daemon owns its row,
// nothing is running it, and there is a token or a close memo to end.
//
// It reads the token, which is one row read with no Vault call: that is what
// keeps the common case (a child that never used Vault) out of the claim.
func (c *Controller) vaultEndOwed(childID string) (bool, error) {
	rt := c.secrets.vault
	if rt == nil || c.st == nil || c.stopping.Load() {
		return false, nil
	}
	if snap, ok := c.st.Get(childID); ok {
		if snap.Status != protocol.StatusExited || !c.ownsChildRow(snap) {
			return false, nil
		}
	} else if !c.vaultClosedChild(childID) {
		// No row and no close memo: another daemon's child, or one this daemon
		// never loaded. Not ours to end.
		return false, nil
	}
	if c.cm != nil {
		if _, live := c.cm.Get(childID); live {
			return false, nil
		}
	}
	if c.runningJobsFor(childID) != 0 {
		return false, nil
	}
	if c.vaultClosedChild(childID) {
		return true, nil
	}
	// Only a LIVE token is worth the claim. An EXPIRED row is deliberately left
	// alone: the renewer never sees it (LiveTokens filters it), every resolve
	// path needs a live child or a tracked job, and a later resume replaces the
	// row in place.
	ctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
	defer cancel()
	_, _, _, _, ok, err := rt.store.Token(ctx, childID)
	if err != nil {
		return false, fmt.Errorf("reading the token: %w", err)
	}
	return ok, nil
}

// endVaultUse is one end-of-use evaluation for a caller that holds the child's
// lifecycle claim. A nil error means the work is finished: the token was
// revoked, or there is nothing owed (a live child, a running job, or no token
// row). A non-nil error is a transient failure whose work must be retried.
func (c *Controller) endVaultUse(childID string) error {
	rt := c.secrets.vault
	if rt == nil || c.st == nil || c.stopping.Load() {
		return nil
	}
	if snap, ok := c.st.Get(childID); ok {
		if snap.Status != protocol.StatusExited {
			return nil
		}
		if !c.ownsChildRow(snap) {
			return nil
		}
	} else if !c.vaultClosedChild(childID) {
		// No row and no close memo: another daemon's child, or one this daemon
		// never loaded. Not ours to end.
		return nil
	}
	if c.cm != nil {
		if _, live := c.cm.Get(childID); live {
			return nil
		}
	}
	if c.runningJobsFor(childID) != 0 {
		return nil
	}
	c.markVaultUseEnded(childID)

	ctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
	defer cancel()
	owner, _, token, _, ok, err := rt.store.Token(ctx, childID)
	if err != nil {
		return fmt.Errorf("reading the token: %w", err)
	}
	if ok {
		// 403 and 404 mean Vault no longer knows the token, which is the outcome
		// a revoke wants; anything else is logged and the row is still
		// tombstoned, so no late resolve can reuse it.
		if err := rt.client.RevokeSelf(ctx, token); err != nil && !vault.IsForbidden(err) && !vault.IsNotFound(err) {
			slog.Warn("vault: revoking a child's token failed; it lives out its TTL",
				"child", childID, "status", vaultFailureWord(err))
		}
	}
	// The row is tombstoned even when Token found nothing live: it may be
	// EXPIRED rather than absent, and PutToken would replace an expired row in
	// place, so an untombstoned one lets a late resolve mint a fresh token for
	// a child whose use has ended. A child with no row at all gains nothing
	// here, and the transaction is the same order as the exit's own writes.
	if err := rt.store.MarkTokenRevoked(ctx, childID); err != nil {
		return fmt.Errorf("marking the token revoked: %w", err)
	}
	if ok {
		c.invalidateOwnerScrubber(owner)
	}
	c.forgetVaultClosedChild(childID)
	return nil
}

// endVaultForAbortedSpawn ends a Vault token and its leases that a spawn may
// have stored for a child that was then never created, through the existing
// end-of-use path. The child has no row and no live entry, so the closed-child
// memo is what lets endVaultUse treat it as this daemon's own.
func (c *Controller) endVaultForAbortedSpawn(childID string) {
	if c.secrets.vault == nil || childID == "" {
		return
	}
	c.markVaultUseEnded(childID)
	c.rememberVaultClosedChild(childID)
	if err := c.endVaultUse(childID); err != nil {
		c.keepVaultEndPending(childID, err)
		c.endVaultAsync(childID)
		return
	}
	c.clearVaultEndPending(childID)
}

// keepVaultEndPending records that a child's end of use is still owed, so the
// next sweep retries it. err is the transient failure, if any; the first one is
// logged at WARN and the retries stay quiet, so a broken store costs one line
// rather than one per tick.
func (c *Controller) keepVaultEndPending(childID string, err error) {
	life := c.vaultLife
	if life == nil || !life.markPendingEnd(childID) {
		return
	}
	if err != nil && !life.markPendingLogged(childID) {
		slog.Warn("vault: ending a child's use failed; retrying on the next sweep",
			"child", childID, "error", err)
	}
}

func (c *Controller) clearVaultEndPending(childID string) {
	if life := c.vaultLife; life != nil {
		life.clearPendingEnd(childID)
	}
}

// endVaultAsync runs maybeEndVault off the caller's goroutine. The exit path
// and a job exit can arrive together: the lifecycle claim in maybeEndVault
// serialises them, and a caller that finds the claim taken leaves the work
// pending for the next sweep, so neither blocks the exit or job-event path on
// Vault.
func (c *Controller) endVaultAsync(childID string) {
	if c.secrets.vault == nil || childID == "" {
		return
	}
	go c.maybeEndVault(childID)
}

// rememberVaultClosedChild records a child this daemon closed while a job it
// started was still running. Close deletes the row, so the job's later exit can
// no longer read the child: the memo is what keeps the token renewing until
// then and lets that exit revoke it.
func (c *Controller) rememberVaultClosedChild(childID string) {
	c.vaultClosedMu.Lock()
	defer c.vaultClosedMu.Unlock()
	if c.vaultClosedPending == nil {
		c.vaultClosedPending = make(map[string]struct{})
	}
	c.vaultClosedPending[childID] = struct{}{}
}

func (c *Controller) forgetVaultClosedChild(childID string) {
	c.vaultClosedMu.Lock()
	defer c.vaultClosedMu.Unlock()
	delete(c.vaultClosedPending, childID)
}

func (c *Controller) vaultClosedChild(childID string) bool {
	c.vaultClosedMu.Lock()
	defer c.vaultClosedMu.Unlock()
	_, ok := c.vaultClosedPending[childID]
	return ok
}

// clearVaultRevocationOnResume reopens a revoked child token row so a resumed
// child's next resolve logs in again with a fresh token. It is the RESUME-only
// exception to "a revoke is final", and the caller MUST hold the child's
// lifecycle claim (resumeClaimed and RespawnChild do) so a concurrent end of use
// cannot slip between this clear and the relaunch.
//
// It fails closed on two things instead of logging and continuing:
//
//   - ownership: loadChildren inserts every daemon's live rows into the local
//     store for display, so being in c.st is not proof this daemon may touch the
//     token row. A foreign row is left untouched and the relaunch is refused.
//   - the write itself: a row left revoked would make every later resolve of the
//     relaunched child fail, so a store error must fail the relaunch rather than
//     report a success the child cannot use.
//
// It reports whether it actually reopened a row. A LIVE row (a kill that kept a
// running job's credential) is a no-op, and no rollback may be armed for it.
func (c *Controller) clearVaultRevocationOnResume(ctx context.Context, snap childstore.Snapshot) (bool, error) {
	rt := c.secrets.vault
	if rt == nil || snap.ChildID == "" {
		return false, nil
	}
	if !c.ownsChildRow(snap) {
		return false, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: "child is owned by another daemon; refusing to reopen its Vault token: " + snap.ChildID,
		}
	}
	vctx, cancel := context.WithTimeout(ctx, vaultCallTimeout)
	defer cancel()
	reopened, err := rt.ClearRevokedToken(vctx, snap.ChildID)
	if err != nil {
		return false, fmt.Errorf("vault: reopening the child's revoked token: %w", err)
	}
	if reopened {
		c.markVaultRelaunching(snap.ChildID)
	}
	return reopened, nil
}

// vaultRelaunchToken is the resume transition's reopened token row, held from
// before the launch until the child is ACTIVATED live. It exists so Resume and
// RespawnChild cannot drift: reopening is only valid for a relaunch that
// actually becomes live, and an armed handle rolls the tombstone back when the
// launch fails before that point.
type vaultRelaunchToken struct {
	ctrl    *Controller
	childID string
	armed   bool
	memo    bool
}

// reopenVaultForRelaunch is the ONE transition that reopens a revoked token row
// for a relaunch. Every pure refusal must already have run in the caller; this
// is called immediately before the launch, and the returned handle's rollback
// must be deferred for the whole launch.
//
// A handle is always returned when Vault is configured, so the in-memory
// relaunch marker is marked for every relaunch and cleared on commit or
// rollback. The row rollback is armed ONLY when a revoked row was actually
// reopened. A child that is exited but still holds a LIVE token (a kill with a
// running background job keeps renewing it) has nothing to put back, so a
// failed launch must not tombstone that job's credential. A queued token cleanup
// from an earlier failed relaunch is dropped either way: a relaunch supersedes
// it.
func (c *Controller) reopenVaultForRelaunch(ctx context.Context, snap childstore.Snapshot) (*vaultRelaunchToken, error) {
	if c.secrets.vault == nil {
		return nil, nil
	}
	reopened, err := c.clearVaultRevocationOnResume(ctx, snap)
	if err != nil {
		return nil, err
	}
	wasEnded := c.clearVaultUseEnded(snap.ChildID)
	c.dropVaultRevokeRetry("token:" + snap.ChildID)
	// Every relaunch marks the child relaunching, even when no row was reopened:
	// a resolve while the runtime boots (row still exited, child not yet live,
	// no marker) must be allowed. The handle is therefore always returned when
	// Vault is configured, and commit/rollback clears the marker.
	c.markVaultRelaunching(snap.ChildID)
	return &vaultRelaunchToken{ctrl: c, childID: snap.ChildID, armed: reopened, memo: wasEnded}, nil
}

// commit disarms the rollback once the relaunched child is live.
func (r *vaultRelaunchToken) commit() {
	if r != nil {
		r.armed = false
		r.memo = false
		r.ctrl.clearVaultRelaunching(r.childID)
	}
}

// rollbackOnFailure restores the revoked tombstone when the launch returned an
// error before activation. launchErr is the caller's named return, so a single
// deferred call covers every error path.
func (r *vaultRelaunchToken) rollbackOnFailure(launchErr *error) {
	if r == nil {
		return
	}
	armed, memo := r.armed, r.memo
	r.armed, r.memo = false, false
	defer r.ctrl.clearVaultRelaunching(r.childID)
	if launchErr == nil || *launchErr == nil {
		return
	}
	if armed {
		r.ctrl.restoreVaultRevocationAfterFailedRelaunch(r.childID)
		return
	}
	if memo {
		r.ctrl.markVaultUseEnded(r.childID)
	}
	// Nothing was reopened, so there is no row tombstone to put back, but a
	// resolve during the boot window may have minted and stored a token. Queue
	// the end-of-use evaluation so the next pass revokes it (a child with a
	// running job is left alone by maybeEndVault).
	r.ctrl.keepVaultEndPending(r.childID, nil)
}

// restoreVaultRevocationAfterFailedRelaunch puts the tombstone back after a
// relaunch failed before its child went live. The write is DETACHED and bounded,
// because the relaunch may have failed by its caller's context ending.
//
// A failed WRITE here must not be left as a log line: the row stays reopened
// (expired but unrevoked), so a late resolve could replace it with a fresh
// credential for a child whose relaunch never succeeded. The tombstone therefore
// enters the lifecycle's renewal-cleanup retry set, which re-runs it and
// re-checks ownership before writing. When the row could not even be read, the
// item carries no generation and the retry re-evaluates it (runRevokeCleanup).
func (c *Controller) restoreVaultRevocationAfterFailedRelaunch(childID string) {
	rt := c.secrets.vault
	if rt == nil || childID == "" {
		return
	}
	owner, _ := c.OwnerUserIDForChild(childID)
	ctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
	defer cancel()
	accessor, err := c.restoreVaultRevocation(ctx, childID)
	if err != nil {
		message := "vault: restoring a revoked token after a failed relaunch failed"
		if c.queueVaultRevokeRetry(vaultRevokeRetry{ChildID: childID, Accessor: accessor, Owner: owner}) {
			message += "; retrying on a later pass"
		}
		slog.Warn(message, "child", childID, "status", "failed", "error", err)
		c.markVaultUseEnded(childID)
		c.clearVaultRelaunching(childID)
		return
	}
	if owner != "" {
		c.invalidateOwnerScrubber(owner)
	}
	c.markVaultUseEnded(childID)
	c.clearVaultRelaunching(childID)
}

// restoreVaultRevocation is the write behind a failed relaunch's rollback. It
// opens the token row BEFORE the tombstone for two reasons:
//
//   - a token MINTED between the reopen and the failure is live, and the
//     tombstone crypto-shreds the row, so the credential is revoked in Vault
//     first (best effort, detached, so a hung Vault cannot defeat the tombstone);
//   - the tombstone is bound to the accessor it saw, so a row a later PutToken
//     replaced belongs to a different, live credential and is left alone.
//
// The whole read/revoke/tombstone critical section holds the child's login lock
// (rt.logins), the same one childToken holds across its login and PutToken: a
// token can only be REPLACED by a login, so a login in flight either completes
// before this runs (and is seen and revoked) or waits and then finds the
// tombstone. Without the lock a login between the read and the write left the
// failed relaunch with a live, renewing, never-revoked token. If the write still
// reports no change, the row is re-read once and retried, so a writer that does
// not log in cannot leave a live row behind either.
//
// It reports the accessor it saw. An empty accessor means the row could not be
// read, and a queued retry then re-evaluates instead of guessing a generation.
func (c *Controller) restoreVaultRevocation(ctx context.Context, childID string) (string, error) {
	rt := c.secrets.vault
	if rt == nil || childID == "" {
		return "", nil
	}
	unlock, ok := rt.logins.lock(ctx, childID)
	if !ok {
		return "", fmt.Errorf("waiting for this child's Vault login ended: %w", ctx.Err())
	}
	defer unlock()

	var accessor string
	for attempt := 0; attempt < 2; attempt++ {
		_, seen, token, _, live, err := rt.store.Token(ctx, childID)
		if err != nil {
			return "", fmt.Errorf("reading the token: %w", err)
		}
		accessor = seen
		if live {
			rctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
			if rerr := rt.client.RevokeSelf(rctx, token); rerr != nil && !vault.IsForbidden(rerr) && !vault.IsNotFound(rerr) {
				slog.Warn("vault: revoking a token minted during a failed relaunch failed; it lives out its TTL",
					"child", childID, "status", vaultFailureWord(rerr))
			}
			cancel()
		}
		changed, werr := rt.store.MarkTokenRevokedIfAccessor(ctx, childID, accessor)
		if werr != nil {
			return accessor, fmt.Errorf("marking the token revoked: %w", werr)
		}
		if changed {
			break
		}
	}
	return accessor, nil
}

// queueVaultRevokeRetry hands a controller-side rollback a slot in the
// lifecycle's renewal-cleanup retry set. A daemon with no lifecycle (a
// component fixture) cannot retry, so the caller keeps its WARN.
func (c *Controller) queueVaultRevokeRetry(r vaultRevokeRetry) bool {
	if c.vaultLife == nil {
		return false
	}
	return c.vaultLife.queueRevokeRetry(r)
}

// dropVaultRevokeRetry discards a queued cleanup a relaunch has superseded. A
// daemon with no lifecycle has no queue to drop from.
func (c *Controller) dropVaultRevokeRetry(key string) {
	if c.vaultLife == nil {
		return
	}
	c.vaultLife.dropRevokeRetry(key)
}

// scheduleVaultRecoveryRevokes arms the boot walk's end of use: every live
// child token this boot did not resume is revoked after vaultRecoveryGrace. The
// grace is what lets an executor reconnect and replay its running jobs into
// c.jobRunning, so a job that is still running keeps its credential; the
// renewer keeps every token alive meanwhile.
func (c *Controller) scheduleVaultRecoveryRevokes(ctx context.Context, resuming map[string]struct{}) {
	life := c.vaultLife
	if life == nil {
		return
	}
	rows, err := life.liveTokens(ctx)
	if err != nil {
		slog.Warn("vault: listing live child tokens at boot failed", "error", err)
		return
	}
	for _, row := range rows {
		if _, ok := resuming[row.ChildID]; ok {
			// A resumed child keeps its token. maybeEndVault refuses any child
			// that is not exited, so this is about not arming a timer for a
			// child that is running; its later exit revokes on its own.
			continue
		}
		life.scheduleRecoveryRevoke(ctx, row.ChildID)
	}
}

// scheduleRecoveryRevoke revokes childID after the recovery grace, unless the
// daemon stops or the child resumes first (maybeEndVault re-reads both).
func (l *vaultLifecycle) scheduleRecoveryRevoke(ctx context.Context, childID string) {
	go func() {
		grace := l.recoveryGrace
		if grace <= 0 {
			l.ctrl.maybeEndVault(childID)
			return
		}
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			l.ctrl.maybeEndVault(childID)
		}
	}()
}
