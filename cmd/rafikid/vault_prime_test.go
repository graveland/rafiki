// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/secrets"
)

// primeLifecycle builds a lifecycle over a vaultFixture's controller and
// runtime. The fixture's own controller has no lifecycle, so the prime path
// gets one the way production wires it.
func primeLifecycle(f *vaultFixture) *vaultLifecycle {
	life := newVaultLifecycle(f.c, f.vr)
	f.c.vaultLife = life
	return life
}

// TestVaultPrimeTeachesTheScrubberWithoutAResolve is the hole this closes: a
// definition nobody has used is unknown to the scrubber, so a file holding its
// value prints in the clear. After a prime the value is hidden, with no child
// and no call, and the login was the owner's own with no child claims.
func TestVaultPrimeTeachesTheScrubberWithoutAResolve(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	def := f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"user": "app-user", "password": "pg-secret-value"})

	scrub := f.c.scrubOwner(f.owner)
	c.Eq("x pg-secret-value y", scrub("x pg-secret-value y"), "before the prime the value is unknown, which is the hole")

	f.vr.primeOwner(ctx, f.owner, []secrets.Definition{def})

	scrub = f.c.scrubOwner(f.owner)
	c.Eq("x [secret:app.PGPASSWORD] y", scrub("x pg-secret-value y"), "after the prime the value is hidden")
	c.Eq("x app-user y", scrub("x app-user y"), "a scrub:false field stays readable")

	c.Eq(1, f.fv.loginCount(), "one login")
	c.Eq(1, f.fv.revokeSelfCount(), "the login token is revoked")
	claims := f.fv.jwtClaims()
	owner, _ := claims["owner"].(string)
	c.Eq(f.owner, owner, "the login names the owner")
	childID, _ := claims["child_id"].(string)
	c.Eq("", childID, "and no child")
	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid AND ended_at IS NULL`,
		f.owner, def.ID), "an owner-scoped static row holds the value")
}

// TestVaultPrimeNeverReadsADynamicPath: a read of a leased engine would mint a
// credential nobody tracks just to learn its value, so only KV v2 paths are
// read.
func TestVaultPrimeNeverReadsADynamicPath(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	kv := f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	dyn := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "DBPASS", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	f.fv.setDynamic("database/creds/readonly", "lease-1", 3600, map[string]any{"password": "dynamic-password-1"})

	f.vr.primeOwner(ctx, f.owner, []secrets.Definition{kv, dyn})

	c.Eq(1, f.fv.readCount(), "only the KV path was read")
	c.Eq(0, len(f.fv.revoked()), "no lease was minted, so none is revoked")
	scrub := f.c.scrubOwner(f.owner)
	c.Eq("[secret:app.PGPASSWORD]", scrub("pg-secret-value"), "the KV value is known")
	c.Eq("dynamic-password-1", scrub("dynamic-password-1"), "the dynamic value is not, until a call mints it")
}

// TestVaultPrimeRevokesALeaseAKVPathReturned: a path that looks like KV but
// answers with a lease is not static. Its value is never stored and the lease
// is ended rather than left to run.
func TestVaultPrimeRevokesALeaseAKVPathReturned(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	def := f.putVaultDef(t, "odd", "secret/data/odd", 0, false,
		secrets.Field{Key: "password", Env: "ODD", Scrub: true})
	f.fv.setDynamic("secret/data/odd", "lease-odd", 3600, map[string]any{"password": "odd-password-1"})

	f.vr.primeOwner(context.Background(), f.owner, []secrets.Definition{def})

	c.EqDeep([]string{"lease-odd"}, f.fv.revoked(), "the lease is revoked")
	c.Eq(0, f.countRows(t, `SELECT count(*) FROM conversations.vault_resolution WHERE owner = $1`, f.owner),
		"nothing is stored for it")
	c.Eq("odd-password-1", f.c.scrubOwner(f.owner)("odd-password-1"), "its value is not in the scrub set")
}

// TestVaultPrimePicksUpARotationAndKeepsTheOldValue: a rotation at the path is
// learned by the next prime; the previous value stays hidden until its row ages
// out, because output may still carry it.
func TestVaultPrimePicksUpARotationAndKeepsTheOldValue(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	def := f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "first-password-1"})
	f.vr.primeOwner(ctx, f.owner, []secrets.Definition{def})

	f.fv.setKV("secret/data/app", map[string]any{"password": "second-password-2"})
	f.vr.primeOwner(ctx, f.owner, []secrets.Definition{def})

	scrub := f.c.scrubOwner(f.owner)
	c.Eq("[secret:app.PGPASSWORD]", scrub("second-password-2"), "the rotated value is known")
	c.Eq("[secret:app.PGPASSWORD]", scrub("first-password-1"), "the previous value is still hidden")

	f.vr.primeOwner(ctx, f.owner, []secrets.Definition{def})
	c.Eq(2, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution WHERE owner = $1 AND child_id IS NULL AND ended_at IS NULL`,
		f.owner), "an unchanged value is not stored again")
}

// TestVaultPrimeOneFailureDoesNotStopTheRest: a denied or mismatched
// definition is logged and skipped, and every other definition is still read.
func TestVaultPrimeOneFailureDoesNotStopTheRest(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	denied := f.putVaultDef(t, "denied", "secret/data/denied", 0, false,
		secrets.Field{Key: "password", Env: "DENIED", Scrub: true})
	short := f.putVaultDef(t, "short", "secret/data/short", 0, false,
		secrets.Field{Key: "password", Env: "SHORT", Scrub: true})
	good := f.putVaultDef(t, "good", "secret/data/good", 0, false,
		secrets.Field{Key: "password", Env: "GOOD", Scrub: true})
	f.fv.setReadStatus("secret/data/denied", http.StatusForbidden)
	f.fv.setKV("secret/data/short", map[string]any{"password": "tiny"})
	f.fv.setKV("secret/data/good", map[string]any{"password": "good-password-1"})

	f.vr.primeOwner(context.Background(), f.owner, []secrets.Definition{denied, short, good})

	scrub := f.c.scrubOwner(f.owner)
	c.Eq("[secret:good.GOOD]", scrub("good-password-1"), "the readable definition was still primed")
	c.Eq(1, f.fv.revokeSelfCount(), "the login token is revoked even with failures")
}

// TestVaultPrimeNeedsNoDefinitionToDoNothing: an owner with no static Vault
// definition costs no Vault call at all.
func TestVaultPrimeNeedsNoDefinitionToDoNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	dyn := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "DBPASS", Scrub: true})

	f.vr.primeOwner(context.Background(), f.owner, []secrets.Definition{dyn})
	f.vr.primeOwner(context.Background(), f.owner, nil)

	c.Eq(0, f.fv.loginCount(), "no static definition, no login")
}

// TestVaultLifecyclePrimesRequestedOwnersAndSweepsOnSchedule: a requested owner
// is read on the next pass, the full sweep runs on the first pass and then only
// when it is due, and a sweep that is not due and has no request makes no call.
func TestVaultLifecyclePrimesRequestedOwnersAndSweepsOnSchedule(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	life := primeLifecycle(f)
	now := time.Now()

	// Periodic sweep off, nothing requested: no call.
	life.primeEvery = 0
	life.primeStatic(ctx, now)
	c.Eq(0, f.fv.loginCount(), "no request and no sweep makes no call")

	// A requested owner is read although the sweep is off.
	life.requestPrime(f.owner)
	life.primeStatic(ctx, now)
	c.Eq("[secret:app.PGPASSWORD]", f.c.scrubOwner(f.owner)("pg-secret-value"), "the requested owner is primed")
	logins := f.fv.loginCount()
	c.True(logins >= 1, "the owner logged in")

	// The first pass with the sweep on reads everyone, a second one inside the
	// interval reads no one.
	life.primeEvery = 10 * time.Minute
	life.primeStatic(ctx, now)
	afterFirst := f.fv.loginCount()
	c.True(afterFirst > logins, "the first sweep reads every owner's static definitions")
	life.primeStatic(ctx, now.Add(time.Minute))
	c.Eq(afterFirst, f.fv.loginCount(), "a sweep that is not due makes no call")
	life.primeStatic(ctx, now.Add(11*time.Minute))
	c.True(f.fv.loginCount() > afterFirst, "a sweep that is due reads again")
}

// TestPrimeVaultOwnerIsNilSafe: the definition verbs call it on a daemon that
// has no Vault, where there is no lifecycle.
func TestPrimeVaultOwnerIsNilSafe(t *testing.T) {
	c := newTestController(t)
	c.vaultLife = nil
	c.primeVaultOwner("owner")
	var l *vaultLifecycle
	l.requestPrime("owner")
}
