// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secretbox"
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
	vaultLifecycleTick   = 15 * time.Second
	vaultCallTimeout     = 10 * time.Second
	vaultMinRenewWake    = 250 * time.Millisecond
	vaultStaticEvery     = time.Hour
	vaultStaticRetention = 30 * 24 * time.Hour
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
// Vault: a secret source is never a boot dependency, and nothing here contacts
// the server (a down Vault is discovered on the first resolve or renewal).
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
	ctrl.SetVault(rt)
	ctrl.vaultLife = newVaultLifecycle(ctrl, rt)
	slog.Info("vault: secret source configured", "addr", addr, "role", role)
	return &vaultWiring{importer: newSecretImporter(client, signer, issuer, audience, defs)}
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
	recoveryGrace   time.Duration
	staticRetention time.Duration
	staticEvery     time.Duration
	now             func() time.Time

	// mu guards lifetimes and staticAt. lifetimes is the longest lifetime
	// observed for a row, keyed "token:<child>" or "lease:<row id>", which is
	// the denominator "one third remaining" needs: the store records only an
	// expiry, and renewing at a fraction of the CURRENT remaining lifetime
	// without a denominator that grows back would renew every tick.
	lifetimes map[string]time.Duration
	// staticAt is when the static sweep last ran, so it runs hourly rather than
	// on every tick.
	staticAt time.Time

	mu sync.Mutex

	cancel context.CancelFunc
	done   chan struct{}
}

func newVaultLifecycle(ctrl *Controller, rt *vaultRuntime) *vaultLifecycle {
	return &vaultLifecycle{
		ctrl:            ctrl,
		rt:              rt,
		tick:            vaultLifecycleTick,
		callTimeout:     vaultCallTimeout,
		recoveryGrace:   vaultRecoveryRevokeGrace,
		staticRetention: vaultStaticRetention,
		staticEvery:     vaultStaticEvery,
		now:             time.Now,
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
		case <-timer.C:
		}
	}
}

// pass performs one sweep and reports how long to wait before the next: the
// tick, unless a row's next renewal is sooner.
func (l *vaultLifecycle) pass(ctx context.Context) time.Duration {
	if ctx.Err() != nil {
		return l.tick
	}
	now := l.now()
	next := l.tick
	if wait := l.renewTokens(ctx, now); wait > 0 && wait < next {
		next = wait
	}
	if wait := l.renewLeases(ctx, now); wait > 0 && wait < next {
		next = wait
	}
	l.expireStatic(ctx, now)
	return next
}

// renewTokens renews every live child token whose owner this daemon is and
// which has less than a third of its lifetime left.
func (l *vaultLifecycle) renewTokens(ctx context.Context, now time.Time) time.Duration {
	rows, err := l.liveTokens(ctx)
	if err != nil {
		slog.Warn("vault: listing live child tokens failed", "error", err)
		return 0
	}
	var soonest time.Duration
	for _, row := range rows {
		if !l.ctrl.vaultOwnsToken(row.ChildID) {
			// Another daemon's child. Its token is that daemon's to renew and
			// to revoke, and touching it here would race that daemon's own
			// renewer.
			continue
		}
		due := l.dueAt("token:"+row.ChildID, now, row.ExpiresAt)
		if !now.Before(due) {
			l.renewToken(ctx, row)
			continue
		}
		if wait := due.Sub(now); soonest == 0 || wait < soonest {
			soonest = wait
		}
	}
	return soonest
}

func (l *vaultLifecycle) liveTokens(parent context.Context) ([]vaultdb.TokenRow, error) {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	return l.rt.store.LiveTokens(ctx)
}

// renewToken renews one child's token. A failure revokes the row: a token whose
// renewal was refused cannot be trusted to outlive its TTL, and every lease it
// created dies with it in Vault.
func (l *vaultLifecycle) renewToken(parent context.Context, row vaultdb.TokenRow) {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	owner, token, _, ok, err := l.rt.store.Token(ctx, row.ChildID)
	if err != nil || !ok {
		// The row left the live set between the list and the open (a revoke, an
		// expiry or an end of use): there is nothing to renew.
		return
	}
	ttl, err := l.rt.client.RenewSelf(ctx, token)
	if err != nil || ttl <= 0 {
		if err != nil {
			slog.Warn("vault: renewing a child token failed; revoking it", "child", row.ChildID, "error", err)
		} else {
			slog.Warn("vault: renewing a child token returned no lifetime; revoking it", "child", row.ChildID)
		}
		l.endToken(ctx, row.ChildID, owner, "renewal failed")
		return
	}
	if err := l.rt.store.TouchToken(ctx, row.ChildID, l.now().Add(ttl)); err != nil {
		slog.Warn("vault: recording a renewed token's expiry failed", "child", row.ChildID, "error", err)
	}
	l.lifetime("token:"+row.ChildID, ttl)
}

// renewLeases renews every live dynamic resolution with less than a third of
// its lease left. A lease that cannot be renewed (or whose child token is gone)
// is ended: the row's sealed values are shredded and its scrubbed envs leave the
// owner's scrub set.
func (l *vaultLifecycle) renewLeases(ctx context.Context, now time.Time) time.Duration {
	rows, err := l.liveLeases(ctx)
	if err != nil {
		slog.Warn("vault: listing live Vault leases failed", "error", err)
		return 0
	}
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
		due := l.dueAt("lease:"+row.ID, now, *row.LeaseExpires)
		if !now.Before(due) {
			l.renewLease(ctx, row)
			continue
		}
		if wait := due.Sub(now); soonest == 0 || wait < soonest {
			soonest = wait
		}
	}
	return soonest
}

func (l *vaultLifecycle) liveLeases(parent context.Context) ([]vaultdb.LeaseRow, error) {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	return l.rt.store.LiveLeases(ctx)
}

func (l *vaultLifecycle) renewLease(parent context.Context, row vaultdb.LeaseRow) {
	ctx, cancel := context.WithTimeout(parent, l.callTimeout)
	defer cancel()
	_, token, _, ok, err := l.rt.store.Token(ctx, row.ChildID)
	if err != nil || !ok {
		// The lease belongs to the child's token, so a token that is gone took
		// the lease with it. End the row rather than hand out a credential
		// Vault has already dropped.
		slog.Warn("vault: a live lease outlived its child token; ending it",
			"child", row.ChildID, "lease", row.LeaseID)
		l.endLease(ctx, row, "the child token is gone")
		return
	}
	ttl, err := l.rt.client.RenewLease(ctx, token, row.LeaseID)
	if err != nil || ttl <= 0 {
		if err != nil {
			slog.Warn("vault: renewing a Vault lease failed; ending it",
				"child", row.ChildID, "lease", row.LeaseID, "error", err)
		} else {
			slog.Warn("vault: renewing a Vault lease returned no lifetime; ending it",
				"child", row.ChildID, "lease", row.LeaseID)
		}
		l.endLease(ctx, row, "renewal failed")
		return
	}
	if err := l.rt.store.TouchLease(ctx, row.ID, l.now().Add(ttl)); err != nil {
		slog.Warn("vault: recording a renewed lease's expiry failed",
			"child", row.ChildID, "lease", row.LeaseID, "error", err)
	}
	l.lifetime("lease:"+row.ID, ttl)
}

// endToken tombstones a child's token after its renewal failed, so no later
// resolve can reuse it, and rebuilds the owner's scrub set: the sealed values
// the renewal's failure path ends are values the scrubber may have cached.
func (l *vaultLifecycle) endToken(ctx context.Context, childID, owner, why string) {
	if err := l.rt.store.MarkTokenRevoked(ctx, childID); err != nil {
		slog.Warn("vault: marking an unrenewable child token revoked failed",
			"child", childID, "reason", why, "error", err)
		return
	}
	l.ctrl.invalidateOwnerScrubber(owner)
}

// endLease ends one dynamic resolution whose lease is dead.
func (l *vaultLifecycle) endLease(ctx context.Context, row vaultdb.LeaseRow, why string) {
	if err := l.rt.store.EndResolution(ctx, row.ID); err != nil {
		slog.Warn("vault: ending an unrenewable resolution failed",
			"child", row.ChildID, "lease", row.LeaseID, "reason", why, "error", err)
		return
	}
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

// maybeEndVault revokes a child's Vault token once its use has ended: the child
// has exited, no job it started is still known to be running, and this daemon
// owns its row.
//
// A budget halt does not end use: a halted child is still live, and its running
// jobs keep their credentials. An executor disconnect does not either: the job
// stays in c.jobRunning until its replay reports an exit or reports it gone.
// Nor does the daemon's own shutdown: it leaves every child resumable, so their
// tokens must survive it, and the next boot's recovery grace decides.
func (c *Controller) maybeEndVault(childID string) {
	rt := c.secrets.vault
	if rt == nil || childID == "" || c.st == nil || c.stopping.Load() {
		return
	}
	if snap, ok := c.st.Get(childID); ok {
		if snap.Status != protocol.StatusExited {
			return
		}
		if !c.ownsChildRow(snap) {
			return
		}
	} else if !c.vaultClosedChild(childID) {
		// No row and no close memo: another daemon's child, or one this daemon
		// never loaded. Not ours to end.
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

	ctx, cancel := context.WithTimeout(context.Background(), vaultCallTimeout)
	defer cancel()
	owner, token, _, ok, err := rt.store.Token(ctx, childID)
	if err != nil {
		slog.Warn("vault: reading a child's token to end its use failed", "child", childID, "error", err)
		return
	}
	if ok {
		// 403 and 404 mean Vault no longer knows the token, which is the outcome
		// a revoke wants; anything else is logged and the row is still
		// tombstoned, so no late resolve can reuse it.
		if err := rt.client.RevokeSelf(ctx, token); err != nil && !vault.IsForbidden(err) && !vault.IsNotFound(err) {
			slog.Warn("vault: revoking a child's token failed; it lives out its TTL",
				"child", childID, "error", err)
		}
	}
	// The row is tombstoned even when Token found nothing live: it may be
	// EXPIRED rather than absent, and PutToken would replace an expired row in
	// place, so an untombstoned one lets a late resolve mint a fresh token for
	// a child whose use has ended. A child with no row at all gains nothing
	// here, and the transaction is the same order as the exit's own writes.
	if err := rt.store.MarkTokenRevoked(ctx, childID); err != nil {
		slog.Warn("vault: marking a child's token revoked failed", "child", childID, "error", err)
		return
	}
	if ok {
		c.invalidateOwnerScrubber(owner)
	}
	c.forgetVaultClosedChild(childID)
}

// endVaultAsync runs maybeEndVault off the caller's goroutine, one evaluation
// at a time per child. The exit path and a job exit can arrive together: each
// call re-reads the store and the running-job set when it runs, so the later
// one sees the earlier one's writes instead of being dropped, and neither
// blocks the exit or job-event path on Vault.
func (c *Controller) endVaultAsync(childID string) {
	if c.secrets.vault == nil || childID == "" {
		return
	}
	go func() {
		unlock, ok := c.vaultEnding.lock(context.Background(), childID)
		if !ok {
			return
		}
		defer unlock()
		c.maybeEndVault(childID)
	}()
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
// child's next resolve logs in again with a fresh token. It is called on every
// resume path (explicit Resume, RespawnChild, auto-resume and the boot walk's
// recovered children, which all run through resumeClaimed) and nowhere else: a
// revoke stays final for a child that has not resumed, so a late resolve on an
// exited child is still refused.
func (c *Controller) clearVaultRevocationOnResume(ctx context.Context, childID string) {
	rt := c.secrets.vault
	if rt == nil || childID == "" {
		return
	}
	vctx, cancel := context.WithTimeout(ctx, vaultCallTimeout)
	defer cancel()
	if err := rt.ClearRevokedToken(vctx, childID); err != nil {
		// A row left revoked keeps the resumed child from resolving, which is
		// the fail-closed direction: its next resolve names the revocation
		// rather than minting a token nobody recorded.
		slog.Warn("vault: reopening a revoked token on resume failed", "childId", childID, "error", err)
	}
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
