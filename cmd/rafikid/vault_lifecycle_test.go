// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vaultdb"

	"github.com/multigres/testkit/assert"
)

// lifecycleVault is the lifecycle tests' fake Vault: it answers the calls the
// renewer and the end-of-use path make, records what it was asked, and can force
// a refusal or a slow renewal.
//
// The lock is never held across a delay or barrier. inFlight/maxInFlight
// records actual overlap at the fake Vault.
type lifecycleVault struct {
	server *httptest.Server

	mu              sync.Mutex
	logins          int
	renews          []string // tokens presented to renew-self
	leaseRenews     []string // lease ids presented to sys/leases/renew
	revokes         []string // tokens presented to revoke-self
	ttl             int64
	renewStatus     int
	leaseStatus     int
	revokeStat      int
	renewDelay      time.Duration
	renewTogether   chan struct{} // if set, hold responses until two renewals overlap
	leaseRenewDelay time.Duration
	revokeDelay     time.Duration
	inFlight        int
	maxInFlight     int
	// renewStarted receives one value each time a renewal is accepted, so a
	// test can act while that call is in flight.
	renewStarted chan struct{}
}

func newLifecycleVault(t *testing.T) *lifecycleVault {
	t.Helper()
	f := &lifecycleVault{ttl: 120, renewStarted: make(chan struct{}, 16)}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *lifecycleVault) handle(w http.ResponseWriter, r *http.Request) {
	token := r.Header.Get("X-Vault-Token")
	fail := func(status int) { writeFakeVaultServerError(w, status, "refused") }
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/login"):
		f.mu.Lock()
		f.logins++
		n, ttl := f.logins, f.ttl
		f.mu.Unlock()
		writeFakeVaultServerJSON(w, map[string]any{"auth": map[string]any{
			"client_token":   fmt.Sprintf("vault-token-%d", n),
			"accessor":       fmt.Sprintf("accessor-%d", n),
			"lease_duration": ttl,
			"renewable":      true,
		}})
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/auth/token/renew-self"):
		f.mu.Lock()
		f.renews = append(f.renews, token)
		status, delay, together := f.renewStatus, f.renewDelay, f.renewTogether
		f.inFlight++
		if f.inFlight > f.maxInFlight {
			f.maxInFlight = f.inFlight
			if together != nil && f.inFlight == 2 {
				close(together)
			}
		}
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			f.inFlight--
			f.mu.Unlock()
		}()
		select {
		case f.renewStarted <- struct{}{}:
		default:
		}
		if together != nil {
			select {
			case <-together:
			case <-r.Context().Done():
				return
			}
		}
		if delay > 0 {
			time.Sleep(delay)
		}
		f.mu.Lock()
		ttl := f.ttl
		f.mu.Unlock()
		if status != 0 {
			fail(status)
			return
		}
		writeFakeVaultServerJSON(w, map[string]any{"auth": map[string]any{"lease_duration": ttl}})
	case r.Method == http.MethodGet:
		// A dynamic read: one lease and the value the definition maps. Only the
		// wake tests resolve, and they need the lease row PutDynamic writes.
		f.mu.Lock()
		ttl := f.ttl
		f.mu.Unlock()
		writeFakeVaultServerJSON(w, map[string]any{
			"lease_id":       "lease-read",
			"lease_duration": ttl,
			"renewable":      true,
			"data":           map[string]any{"username": "db-user"},
		})
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/sys/leases/renew"):
		var body struct {
			LeaseID string `json:"lease_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.leaseRenews = append(f.leaseRenews, body.LeaseID)
		status, ttl, delay := f.leaseStatus, f.ttl, f.leaseRenewDelay
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if status != 0 {
			fail(status)
			return
		}
		writeFakeVaultServerJSON(w, map[string]any{"lease_duration": ttl})
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/auth/token/revoke-self"):
		f.mu.Lock()
		f.revokes = append(f.revokes, token)
		status, delay := f.revokeStat, f.revokeDelay
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if status != 0 {
			fail(status)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		fail(http.StatusNotFound)
	}
}

func (f *lifecycleVault) counts() (renews, leaseRenews, revokes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.renews), len(f.leaseRenews), len(f.revokes)
}

func (f *lifecycleVault) set(renewStatus, leaseStatus, revokeStatus int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renewStatus, f.leaseStatus, f.revokeStat = renewStatus, leaseStatus, revokeStatus
}

// setTTL is the token/lease lifetime the fake grants, the equivalent of Vault's
// token_period.
func (f *lifecycleVault) setTTL(seconds int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ttl = seconds
}

// setRenewDelay makes every renewal take delay, to observe concurrency.
func (f *lifecycleVault) setRenewDelay(delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renewDelay = delay
}

// setLeaseRenewDelay makes every lease renewal take delay, so a test can end it
// by the call timeout rather than by a refusal.
func (f *lifecycleVault) setLeaseRenewDelay(delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leaseRenewDelay = delay
}

// setRevokeDelay makes every token revoke take delay, to make one end-of-use
// evaluation slow.
func (f *lifecycleVault) setRevokeDelay(delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokeDelay = delay
}

// peakConcurrency reports the most renewals the fake ever had in flight at once.
func (f *lifecycleVault) peakConcurrency() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxInFlight
}

// vaultLifecycleFixture is a Controller with a Vault runtime over the scratch
// database and a fake Vault. The Controller's own time source is NOT the
// lifecycle's: the renewer's now() is overridable so a test can put a row under
// one third of its lifetime without sleeping.
type vaultLifecycleFixture struct {
	c     *Controller
	life  *vaultLifecycle
	rt    *vaultRuntime
	fv    *lifecycleVault
	pool  *pgxpool.Pool
	box   *secretbox.Box
	owner string
	now   time.Time
}

var vaultLifecycleChildSeq atomic.Int64

func newVaultLifecycleFixture(t *testing.T) *vaultLifecycleFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	pool := openTestPool(t)
	box, err := secretbox.New(bytes.Repeat([]byte{0x61}, 32))
	ck.NoError(err, "secretbox.New")
	c := newTestController(t)
	fv := newLifecycleVault(t)
	client, err := vault.New(vault.Config{
		Addr:       fv.server.URL,
		AuthMount:  "jwt",
		Role:       "rafiki",
		HTTPClient: fv.server.Client(),
	})
	ck.NoError(err, "vault.New")
	rt, err := newVaultRuntime(client, newVaultSigner(t), vaultdb.New(pool, box), "rafiki", "rafiki")
	ck.NoError(err, "newVaultRuntime")
	c.SetVault(rt)
	f := &vaultLifecycleFixture{
		c:     c,
		rt:    rt,
		fv:    fv,
		pool:  pool,
		box:   box,
		owner: fmt.Sprintf("vault-life-%d", time.Now().UnixNano()),
		now:   time.Now().Truncate(time.Microsecond),
	}
	f.life = newVaultLifecycle(c, rt)
	f.life.now = func() time.Time { return f.now }
	// The periodic prime reads every owner's static definitions in the shared
	// scratch database; these tests count Vault calls, so it stays off.
	f.life.primeEvery = 0
	c.vaultLife = f.life
	t.Cleanup(func() {
		ctx := context.Background()
		for _, q := range []string{
			`DELETE FROM conversations.vault_resolution WHERE owner = $1`,
			`DELETE FROM conversations.vault_token WHERE owner = $1`,
			`DELETE FROM conversations.secret_definition WHERE owner = $1`,
		} {
			if _, err := pool.Exec(ctx, q, f.owner); err != nil {
				t.Logf("cleanup: %v", err)
			}
		}
	})
	return f
}

// child inserts one session owned by the fixture's owner and returns its id.
func (f *vaultLifecycleFixture) child(t *testing.T, status protocol.Status, labels map[string]string) string {
	t.Helper()
	id := fmt.Sprintf("c_vault_%d", vaultLifecycleChildSeq.Add(1))
	f.c.st.Insert(&childstore.Session{
		ChildID:     id,
		Kind:        protocol.KindFundi,
		Status:      status,
		StartedAt:   time.Now(),
		OwnerUserID: f.owner,
		Labels:      labels,
	})
	t.Cleanup(func() { f.c.st.Delete(id) })
	return id
}

// putToken stores a live token expiring at expires.
func (f *vaultLifecycleFixture) putToken(t *testing.T, childID string, expires time.Time) {
	t.Helper()
	f.putTokenFrom(t, childID, "accessor-"+childID, "token-"+childID, expires)
}

// putTokenFrom stores a token with a specific accessor and value, so a test can
// model the child logging in again (a new generation) over an existing row.
func (f *vaultLifecycleFixture) putTokenFrom(t *testing.T, childID, accessor, token string, expires time.Time) {
	t.Helper()
	assert.NewAborting(t).NoError(
		f.rt.store.PutToken(t.Context(), f.owner, childID, accessor, token, expires),
		"PutToken(%s)", childID)
}

// putLease stores one live dynamic resolution whose definition row exists, so
// ScrubValues (which joins the definition for its name) reports its value.
func (f *vaultLifecycleFixture) putLease(t *testing.T, childID, leaseID string, expires time.Time) string {
	t.Helper()
	ck := assert.NewAborting(t)
	def, err := secretsdb.New(f.pool, f.box).PutDefinition(t.Context(), f.owner, secrets.Definition{
		Name:        "lease-" + uuid.NewString(),
		Description: "lifecycle lease",
		Source:      secrets.SourceVault,
		Path:        "secret/data/" + leaseID,
	})
	ck.NoError(err, "PutDefinition(%s)", leaseID)
	id, err := f.rt.store.PutDynamic(t.Context(), f.owner, childID, def.ID, 1, leaseID, expires,
		map[string][]byte{"PGPASSWORD": []byte("leased-value")}, []string{"PGPASSWORD"})
	ck.NoError(err, "PutDynamic(%s)", childID)
	return id
}

// TestAbortedSpawnEndsTheVaultTokenAndLeases pins that a spawn which stored a
// Vault token during its MCP definition resolution but never created its child
// leaves no live token or lease behind.
func TestAbortedSpawnEndsTheVaultTokenAndLeases(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	childID := "c_aborted_spawn_" + uuid.NewString()
	f.putToken(t, childID, time.Now().Add(time.Hour))
	f.putLease(t, childID, "lease-aborted-"+uuid.NewString(), time.Now().Add(time.Hour))

	f.c.abortSpawn(childID, nil)

	ck.True(f.revoked(t, childID), "the aborted spawn's Vault token must be tombstoned")
	_, _, revokes := f.fv.counts()
	ck.True(revokes > 0, "the aborted spawn's Vault token must be revoked at Vault")
	rows, err := f.rt.store.LiveLeases(t.Context())
	ck.NoError(err, "LiveLeases")
	for _, row := range rows {
		ck.NotEq(childID, row.ChildID, "the aborted spawn's lease must be ended")
	}
}

// tokenExpiry reads the stored expiry, and whether the row is revoked.
func (f *vaultLifecycleFixture) tokenExpiry(t *testing.T, childID string) (time.Time, bool) {
	t.Helper()
	var (
		expires time.Time
		revoked bool
	)
	err := f.pool.QueryRow(t.Context(), `
		SELECT expires_at, revoked_at IS NOT NULL
		FROM conversations.vault_token WHERE child_id = $1`, childID).Scan(&expires, &revoked)
	assert.NewAborting(t).NoError(err, "read token row")
	return expires, revoked
}

func (f *vaultLifecycleFixture) revoked(t *testing.T, childID string) bool {
	_, revoked := f.tokenExpiry(t, childID)
	return revoked
}

func (f *vaultLifecycleFixture) resolutionEnded(t *testing.T, id string) bool {
	t.Helper()
	var ended bool
	err := f.pool.QueryRow(t.Context(), `
		SELECT ended_at IS NOT NULL FROM conversations.vault_resolution WHERE id = $1::uuid`, id).Scan(&ended)
	assert.NewAborting(t).NoError(err, "read resolution row")
	return ended
}

// markScrubberCached seeds the owner's invalidation counter, so a test can
// observe an invalidation the way a cached scrubber would.
func (f *vaultLifecycleFixture) markScrubberCached() uint64 {
	f.c.invalidateOwnerScrubber(f.owner)
	return f.scrubGen()
}

func (f *vaultLifecycleFixture) scrubGen() uint64 {
	f.c.secrets.scrubMu.Lock()
	defer f.c.secrets.scrubMu.Unlock()
	return f.c.secrets.scrubGen[f.owner]
}

// hasLifetime reports whether the renewer still holds a baseline for key.
func (f *vaultLifecycleFixture) hasLifetime(key string) bool {
	f.life.mu.Lock()
	defer f.life.mu.Unlock()
	_, ok := f.life.lifetimes[key]
	return ok
}

// advance moves the lifecycle's simulated clock by d.
func (f *vaultLifecycleFixture) advance(d time.Duration) {
	f.now = f.now.Add(d)
}

// followWallClock makes the lifecycle's clock start at the fixture's now and
// advance with real time, so work that takes real seconds also costs simulated
// seconds. Renewal timestamps written before this call stay absolute.
func (f *vaultLifecycleFixture) followWallClock() time.Time {
	base := f.now
	start := time.Now()
	f.life.now = func() time.Time { return base.Add(time.Since(start)) }
	return base
}

// now reads the lifecycle's clock.
func (f *vaultLifecycleFixture) clockNow() time.Time { return f.life.now() }

// waitFor polls cond until it holds or the test's deadline passes.
func waitForVaultLifecycle(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestVaultLifecycleRenewsATokenUnderOneThird pins the renew threshold: a fresh
// token is left alone, and one with a third of its lifetime left is renewed and
// its new expiry recorded.
func TestVaultLifecycleRenewsATokenUnderOneThird(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(300*time.Second))

	f.life.pass(t.Context())
	renews, _, _ := f.fv.counts()
	ck.Eq(0, renews, "a token with two thirds of its TTL left is not renewed")

	f.now = f.now.Add(250 * time.Second)
	f.life.pass(t.Context())
	renews, _, _ = f.fv.counts()
	ck.Eq(1, renews, "a token under one third is renewed")
	expires, revoked := f.tokenExpiry(t, id)
	ck.False(revoked, "a successful renewal does not revoke the row")
	ck.True(expires.Equal(f.now.Add(120*time.Second)), "the renewed expiry is the TTL Vault returned, got %s", expires)
}

// TestVaultLifecycleRenewsBeforeAShortTokenPeriodExpires pins the wake computed
// AFTER a renewal: with a 6 s token_period and the default 15 s tick, the
// renewer must come back inside the new lifetime. The loop below advances the
// lifecycle's clock by exactly the wait it asks for, so a fallback to the tick
// lapses the token and fails here.
func TestVaultLifecycleRenewsBeforeAShortTokenPeriodExpires(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.fv.setTTL(6)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(6*time.Second))
	start := f.now

	for range 200 {
		expires, revoked := f.tokenExpiry(t, id)
		ck.False(revoked, "the token must never be revoked")
		ck.True(expires.After(f.now), "the token lapsed %s after the run started", f.now.Sub(start))
		if f.now.Sub(start) >= 2*time.Minute {
			break
		}
		wait := f.life.pass(t.Context())
		if wait <= 0 || wait > f.life.tick {
			wait = f.life.tick
		}
		if wait < vaultMinRenewWake {
			wait = vaultMinRenewWake
		}
		f.advance(wait)
	}

	renews, _, _ := f.fv.counts()
	ck.True(renews >= 20, "two minutes of a six second period is renewed many times, got %d", renews)
}

// TestVaultLifecycleWakesForANewlyStoredToken pins the wake a resolve signals
// after it stores a row. The loop is asleep on a tick far longer than the
// token's lifetime; without the wake the row is not even KNOWN until that tick,
// so the renewal it schedules at two thirds of the lifetime never happens in
// time. Real timers here on purpose: the bug lives between the pass and the
// sleep, which a hand-driven pass cannot model.
func TestVaultLifecycleWakesForANewlyStoredToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.life.now = time.Now
	f.life.tick = time.Minute
	f.fv.setTTL(6)
	id := f.child(t, protocol.StatusIdle, nil)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.life.start(ctx)
	defer f.life.stop()

	// Let the first pass finish with no rows, so the loop is waiting out the
	// minute-long tick.
	time.Sleep(200 * time.Millisecond)

	// A resolve stores the row and wakes the loop. The pass it triggers reads
	// the row and returns the wait that reaches two thirds of its lifetime.
	if _, err := f.rt.childToken(ctx, secrets.ChildIdentity{Owner: f.owner, ChildID: id}); err != nil {
		t.Fatalf("childToken: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if renews, _, _ := f.fv.counts(); renews > 0 {
			_, revoked := f.tokenExpiry(t, id)
			ck.False(revoked, "a renewed token must not be revoked")
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if renews, _, _ := f.fv.counts(); renews == 0 {
		t.Fatalf("the renewer never woke for a token stored between passes")
	}

	// The same must hold for a LEASE row, which the resolve path stores rather
	// than childToken. The fake read answers with a lease, the runtime writes
	// the resolution row and signals the loop, and the lease must be renewed
	// inside its own lifetime rather than at the minute-long tick.
	def := secrets.Definition{
		ID:      uuid.NewString(),
		Name:    "dyn",
		Version: 1,
		Path:    "database/creds/readonly",
		Fields:  []secrets.Field{{Key: "username", Env: "DB_USER", Scrub: false}},
	}
	if _, err := f.rt.resolve(ctx, secrets.ChildIdentity{Owner: f.owner, ChildID: id}, def); err != nil {
		t.Fatalf("resolve a dynamic definition: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, leaseRenews, _ := f.fv.counts(); leaseRenews > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the renewer never woke for a lease stored between passes")
}

// TestVaultLifecycleRenewsRowsConcurrently pins the bounded worker pool: a slow
// renewal for one row must not delay the others.
func TestVaultLifecycleRenewsRowsConcurrently(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	first := f.child(t, protocol.StatusIdle, nil)
	second := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, first, f.now.Add(300*time.Second))
	f.putToken(t, second, f.now.Add(300*time.Second))
	f.life.pass(t.Context()) // fix both baselines at their full lifetime

	// Neither response can finish until the second request is in flight.
	// The deadline only unblocks a broken (e.g. serial) pass; it is not a
	// performance assertion. Use one deadline for the whole barrier.
	f.fv.mu.Lock()
	f.fv.renewTogether = make(chan struct{})
	f.fv.mu.Unlock()
	f.advance(250 * time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), vaultCallTimeout)
	defer cancel()
	f.life.pass(ctx)

	ck.True(f.fv.peakConcurrency() >= 2, "the two renewals never reached the barrier together, peak %d", f.fv.peakConcurrency())
	renews, _, _ := f.fv.counts()
	ck.Eq(2, renews, "both due rows are renewed in the one pass")
	for _, id := range []string{first, second} {
		expires, revoked := f.tokenExpiry(t, id)
		ck.False(revoked, "renewal must leave %s live", id)
		ck.True(expires.Equal(f.now.Add(120*time.Second)), "renewal must persist the new expiry for %s, got %s", id, expires)
	}
}

// TestVaultLifecyclePrunesStaleLifetimes pins the baseline map's bound: a row
// that is no longer live loses its entry, so the map tracks the live set.
func TestVaultLifecyclePrunesStaleLifetimes(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	kept := f.child(t, protocol.StatusIdle, nil)
	gone := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, kept, f.now.Add(300*time.Second))
	f.putToken(t, gone, f.now.Add(300*time.Second))

	f.life.pass(t.Context())
	ck.True(f.hasLifetime("token:"+kept), "a live row keeps its baseline")
	ck.True(f.hasLifetime("token:"+gone), "a live row keeps its baseline")

	ck.NoError(f.rt.store.MarkTokenRevoked(t.Context(), gone), "revoke one row")
	f.life.pass(t.Context())
	ck.False(f.hasLifetime("token:"+gone), "a revoked row's baseline is pruned")
	ck.True(f.hasLifetime("token:"+kept), "the live row's baseline stays")
}

// TestVaultLifecycleSlowPassDoesNotLapseTheNextRenewal pins the wake's origin:
// it is measured from the pass's COMPLETION, so a sweep whose renewals take
// longer than a third of the period does not push the next renewal past the
// expiry. The clock follows real time, so the slow pass costs simulated time
// exactly as it would in the daemon.
func TestVaultLifecycleSlowPassDoesNotLapseTheNextRenewal(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.fv.setTTL(3)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(3*time.Second))
	start := f.followWallClock()
	f.fv.setRenewDelay(2 * time.Second) // longer than lifetime/3, and long enough that a wake counted from the pass start overshoots the expiry

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		expires, revoked := f.tokenExpiry(t, id)
		ck.False(revoked, "the token must never be revoked")
		ck.True(expires.After(f.clockNow()), "the row lapsed %s into the run", f.clockNow().Sub(start))
		wait := f.life.pass(t.Context())
		if wait <= 0 || wait > f.life.tick {
			wait = f.life.tick
		}
		if wait < vaultMinRenewWake {
			wait = vaultMinRenewWake
		}
		time.Sleep(wait)
	}
	renews, _, _ := f.fv.counts()
	ck.True(renews >= 2, "the token was renewed repeatedly, got %d", renews)
}

// TestVaultLifecyclePendingEndDoesNotStarveARenewal pins the sweep's ordering
// and budgets: pending end-of-use work runs after the renewals and on its own
// budget, so a slow revoke cannot stop a due renewal from starting.
func TestVaultLifecyclePendingEndDoesNotStarveARenewal(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.life.passBudget = 50 * time.Millisecond
	f.life.pendingBudget = 50 * time.Millisecond

	renewable := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, renewable, f.now.Add(60*time.Second))
	f.life.pass(t.Context()) // fix the renewal baseline
	f.advance(50 * time.Second)

	// The pending end appears only now, so the measured pass is the one that
	// runs both.
	stuck := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, stuck, f.now.Add(time.Hour))
	f.c.keepVaultEndPending(stuck, nil)
	f.fv.setRevokeDelay(400 * time.Millisecond) // far past the pending budget

	f.life.pass(t.Context())

	renews, _, revokes := f.fv.counts()
	ck.Eq(1, renews, "the due renewal ran even though a pending end was slow")
	ck.Eq(1, revokes, "the pending end ran too")
	ck.True(f.revoked(t, stuck), "the slow end finished within its own allowance")
}

// TestVaultLifecycleCloseFailureKeepsTheMemo pins the close half of the retry:
// the row is deleted during Close, so a failed revoke must record the close memo
// or the pending retry finds nothing it may touch.
func TestVaultLifecycleCloseFailureKeepsTheMemo(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))

	good := f.rt.store
	f.rt.store = vaultdb.New(f.pool, nil) // a store with no key: the revoke fails
	ck.NoError(f.c.Close(id), "close survives a Vault failure")
	ck.True(f.c.vaultClosedChild(id), "a failed close revoke records the close memo")
	ck.Eq(1, len(f.life.pendingEndList()), "the work stays pending")
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "nothing was revoked yet")

	f.rt.store = good
	f.life.retryPendingEnds(t.Context())
	ck.True(f.revoked(t, id), "the retry revokes through the memo")
	ck.False(f.c.vaultClosedChild(id), "the memo goes with the finished work")
	ck.Eq(0, len(f.life.pendingEndList()), "the finished work leaves the pending set")
}

// TestVaultLifecycleCancelledRenewalDoesNotRevoke pins the shutdown rule for
// the renewer: a renewal interrupted by the lifecycle context ending is not a
// Vault refusal, so it must not tombstone a token a redeploy will resume.
func TestVaultLifecycleCancelledRenewalDoesNotRevoke(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureDefaultSlog(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(time.Hour))

	// The renewal is in flight (the fake holds it) when the lifecycle context
	// is cancelled, so the call's own timeout is not what ends it.
	f.fv.setRenewDelay(300 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan time.Time, 1)
	go func() {
		done <- f.life.renewToken(ctx, vaultdb.TokenRow{ChildID: id, ExpiresAt: f.now.Add(time.Hour)})
	}()
	select {
	case <-f.fv.renewStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the renewal never reached the fake Vault")
	}
	cancel()
	ck.True((<-done).IsZero(), "a cancelled renewal reports no new expiry")
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "a cancelled renewal revokes nothing")
	ck.False(f.revoked(t, id), "the token row stays live for the next daemon")
	ck.NotStrContains(logs.String(), "revoking it",
		"a cancelled renewal is not logged as a refusal that revokes")
}

// TestVaultLifecycleRenewFailureEndsUse pins the failure rule: a token whose
// renewal was refused is tombstoned and the owner's scrubber invalidated, so no
// later resolve can use it and no cached scrub set misses the values it carried.
func TestVaultLifecycleRenewFailureEndsUse(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(300*time.Second))
	// One pass at the token's full lifetime fixes the baseline the one-third
	// threshold is measured against; without an observation the remaining
	// lifetime would read as the lifetime.
	f.life.pass(t.Context())
	genBefore := f.markScrubberCached()
	f.fv.set(http.StatusForbidden, 0, 0)

	f.now = f.now.Add(250 * time.Second)
	f.life.pass(t.Context())

	ck.True(f.revoked(t, id), "a failed renewal revokes the token row")
	ck.True(f.scrubGen() > genBefore, "a failed renewal invalidates the owner's scrubber")
}

// TestVaultLifecycleRenewsALeaseAndEndsAFailedOne pins the lease half: a lease
// under one third is renewed, and one whose renewal fails is ended and its
// owner's scrubber invalidated.
func TestVaultLifecycleRenewsALeaseAndEndsAFailedOne(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	renewable := f.putLease(t, id, "lease-renew", f.now.Add(300*time.Second))
	failing := f.putLease(t, id, "lease-fail", f.now.Add(600*time.Second))

	f.life.pass(t.Context())
	_, leaseRenews, _ := f.fv.counts()
	ck.Eq(0, leaseRenews, "a lease with two thirds of its TTL left is not renewed")

	f.now = f.now.Add(250 * time.Second)
	f.life.pass(t.Context())
	_, leaseRenews, _ = f.fv.counts()
	ck.Eq(1, leaseRenews, "a lease under one third is renewed")
	ck.False(f.resolutionEnded(t, renewable), "a renewed lease row stays live")
	ck.False(f.resolutionEnded(t, failing), "a lease with two thirds left is not ended")

	genBefore := f.scrubGen()
	f.fv.set(0, http.StatusForbidden, 0)
	f.now = f.now.Add(250 * time.Second)
	f.life.pass(t.Context())
	ck.True(f.resolutionEnded(t, failing), "a lease that cannot be renewed is ended")
	ck.True(f.scrubGen() > genBefore, "ending a lease invalidates its owner's scrubber")
}

// TestVaultLifecycleIgnoresAnotherDaemonsToken pins the ownership gate: a row
// whose child another daemon owns is neither renewed nor revoked here.
func TestVaultLifecycleIgnoresAnotherDaemonsToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, map[string]string{"rafiki/daemon": "another-daemon"})
	f.putToken(t, id, f.now.Add(300*time.Second))

	f.now = f.now.Add(290 * time.Second)
	f.life.pass(t.Context())
	renews, _, revokes := f.fv.counts()
	ck.Eq(0, renews, "another daemon's token is not renewed")
	ck.Eq(0, revokes, "the renewal pass revokes nothing for another daemon's token")
	ck.False(f.revoked(t, id), "another daemon's token row stays live")

	f.c.maybeEndVault(id)
	_, _, revokes = f.fv.counts()
	ck.Eq(0, revokes, "another daemon's token is not revoked")
	ck.False(f.revoked(t, id), "another daemon's token row is left alone by end of use")
}

// TestVaultLifecycleExitEndsTheToken pins the ordinary end of use: an exited
// child with no running job has its token revoked once and its scrubber
// invalidated, and a repeated call changes nothing.
func TestVaultLifecycleExitEndsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	genBefore := f.markScrubberCached()

	f.c.maybeEndVault(id)
	_, _, revokes := f.fv.counts()
	ck.Eq(1, revokes, "end of use revokes the child token")
	ck.True(f.revoked(t, id), "the token row is tombstoned")
	ck.True(f.scrubGen() > genBefore, "end of use invalidates the owner's scrubber")

	f.c.maybeEndVault(id)
	_, _, revokes = f.fv.counts()
	ck.Eq(1, revokes, "a second end of use revokes nothing")

	// An EXPIRED row carries no live credential, so end of use leaves it alone
	// rather than taking the claim for it: the renewer never sees the row
	// (LiveTokens filters it), every resolve needs a live child or a tracked
	// job, and a later resume replaces it in place. The same ruling covers a row
	// that expired while the daemon was down.
	expired := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, expired, f.now.Add(-time.Minute))
	f.c.maybeEndVault(expired)
	_, _, revokes = f.fv.counts()
	ck.Eq(1, revokes, "an expired token has no live credential to revoke")
	ck.False(f.revoked(t, expired), "an expired token row is left to the resume that replaces it")
}

// TestVaultLifecycleTakesNoClaimWhenNothingIsOwed pins the cheap pre-checks: a
// child with no live token is not a revoke candidate, so the evaluation never
// contends for its lifecycle claim (a boot-time job-exit replay must not make an
// auto-resume see the claim busy for a child it has nothing to end).
func TestVaultLifecycleTakesNoClaimWhenNothingIsOwed(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil) // no token row at all
	ck.True(f.c.spawnClaims.tryClaim(id), "a resume holds the claim")
	t.Cleanup(func() { f.c.spawnClaims.release(id) })

	f.c.maybeEndVault(id)
	ck.Eq(0, len(f.life.pendingEndList()), "nothing is owed, so nothing is pended")
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "nothing was revoked")
	ck.False(f.c.spawnClaims.tryClaim(id), "the caller's claim was never taken or released")
}

// TestVaultLifecycleSkipsAResumeInFlight pins the resume/revoke exclusion: a
// resume holds the child's lifecycle claim from before it reopens a revoked row,
// so an end-of-use evaluation arriving in that window must not revoke the token
// the resume just cleared. The work is kept owed, and once the claim is released
// and the child is exited with no jobs the retry revokes normally.
func TestVaultLifecycleSkipsAResumeInFlight(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	t.Cleanup(func() { f.c.spawnClaims.release(id) })

	ck.True(f.c.spawnClaims.tryClaim(id), "hold the resume claim")
	f.c.maybeEndVault(id)
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "an end of use must not race a resume")
	ck.False(f.revoked(t, id), "the token row a resume is about to reuse stays live")
	ck.Eq(1, len(f.life.pendingEndList()), "the work stays owed for the next sweep")

	f.c.spawnClaims.release(id)
	f.life.retryPendingEnds(t.Context())
	ck.True(f.revoked(t, id), "once the claim is gone the exited child's token is revoked")
	ck.Eq(0, len(f.life.pendingEndList()), "the finished work leaves the pending set")

	// The row a resume just reopened is EXPIRED, so nothing is owed for it
	// anyway: with the claim held the evaluation neither revokes nor takes the
	// claim.
	cleared := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, cleared, f.now.Add(time.Hour))
	ck.NoError(f.rt.store.MarkTokenRevoked(t.Context(), cleared), "revoke at exit")
	clearedSnap, ok := f.c.st.Get(cleared)
	ck.True(ok, "read the child snapshot")
	reopened, err := f.c.clearVaultRevocationOnResume(t.Context(), clearedSnap)
	ck.NoError(err, "reopen on resume")
	ck.True(reopened, "the revoked row is reopened")
	ck.True(f.c.spawnClaims.tryClaim(cleared), "hold the resume claim")
	defer f.c.spawnClaims.release(cleared)
	f.c.maybeEndVault(cleared)
	_, _, revokes = f.fv.counts()
	ck.Eq(1, revokes, "a just-cleared row is not revoked")
	ck.False(f.revoked(t, cleared), "the resumed child's token row stays open")
}

// TestVaultLifecycleRetriesATransientTokenFailure pins the retry: a store read
// that fails transiently keeps the work owed instead of dropping it, and the
// next sweep finishes it.
func TestVaultLifecycleRetriesATransientTokenFailure(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))

	good := f.rt.store
	f.rt.store = vaultdb.New(f.pool, nil) // a store with no key: every call fails
	f.c.maybeEndVault(id)
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "a failed read revokes nothing")
	ck.False(f.revoked(t, id), "the row is untouched")
	ck.Eq(1, len(f.life.pendingEndList()), "the work is kept pending")

	f.rt.store = good
	f.life.retryPendingEnds(t.Context())
	ck.True(f.revoked(t, id), "the next sweep revokes through a working store")
	ck.Eq(0, len(f.life.pendingEndList()), "the finished work leaves the pending set")
}

// TestVaultLifecycleRunningJobKeepsTheCredential pins the job rule: an exited
// child (a kill) with a running job keeps its token until that job's exit
// event.
func TestVaultLifecycleRunningJobKeepsTheCredential(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	f.c.jobRunning = map[string]map[string]jobRef{
		"exec-1": {"h1": {owner: id, command: "sleep 60"}},
	}

	f.c.maybeEndVault(id)
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "a running job keeps the credential")
	ck.False(f.revoked(t, id), "the token row stays live while the job runs")

	f.c.handleJobEvent(execpool.JobEvent{
		ExecutorID: "exec-1", Kind: execpool.JobEventExited,
		Handle: "h1", Owner: id, Command: "sleep 60",
	})
	waitForVaultLifecycle(t, "the job exit to end use", func() bool { return f.revoked(t, id) })
	_, _, revokes = f.fv.counts()
	ck.Eq(1, revokes, "the job exit revokes the token")
}

// TestVaultLifecycleGoneJobEndsTheToken pins the other job path: a job the
// executor no longer knows is gone, which ends use exactly like an exit.
func TestVaultLifecycleGoneJobEndsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	f.c.jobRunning = map[string]map[string]jobRef{
		"exec-1": {"h1": {owner: id, command: "sleep 60"}},
	}

	f.c.handleJobEvent(execpool.JobEvent{ExecutorID: "exec-1", Kind: execpool.JobEventReplayStart})
	f.c.handleJobEvent(execpool.JobEvent{ExecutorID: "exec-1", Kind: execpool.JobEventReplayComplete})
	waitForVaultLifecycle(t, "the gone job to end use", func() bool { return f.revoked(t, id) })
	_, _, revokes := f.fv.counts()
	ck.Eq(1, revokes, "a gone job revokes the token")
}

// TestVaultLifecycleReleasedWorkspaceEndsTheToken pins the workspace-release
// path: the executor kills a released workspace's jobs and publishes no exit for
// them, so the daemon's own release must drop them from the running set, or the
// exited child keeps a phantom job and its Vault token is renewed until a replay
// or a restart. A job in another workspace of the same executor is untouched.
func TestVaultLifecycleReleasedWorkspaceEndsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.c.execPool = &fakePool{}
	released := f.child(t, protocol.StatusExited, nil)
	other := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, released, f.now.Add(time.Hour))
	f.putToken(t, other, f.now.Add(time.Hour))
	f.c.handleJobEvent(execpool.JobEvent{
		ExecutorID: "exec-1", Kind: execpool.JobEventRunning,
		Handle: "h1", Owner: released, Command: "sleep 60", WorkspaceID: "ws-1",
	})
	f.c.handleJobEvent(execpool.JobEvent{
		ExecutorID: "exec-1", Kind: execpool.JobEventRunning,
		Handle: "h2", Owner: other, Command: "sleep 60", WorkspaceID: "ws-2",
	})

	f.c.releaseWorkspace(t.Context(), "exec-1", "ws-1")
	waitForVaultLifecycle(t, "the release to end use", func() bool { return f.revoked(t, released) })
	ck.Eq(0, f.c.runningJobsFor(released), "the released workspace's job is no longer tracked")
	ck.Eq(1, f.c.runningJobsFor(other), "a job in another workspace stays tracked")
	ck.False(f.revoked(t, other), "the other workspace's child keeps its token")
}

// TestVaultLifecycleFailedReleaseKeepsTheJob pins the failure half: a release
// the executor did not confirm may have left the job running, so the daemon
// keeps tracking it and the child keeps its credential.
func TestVaultLifecycleFailedReleaseKeepsTheJob(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.c.execPool = &fakePool{releaseErr: errors.New("executor unreachable")}
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	f.c.handleJobEvent(execpool.JobEvent{
		ExecutorID: "exec-1", Kind: execpool.JobEventRunning,
		Handle: "h1", Owner: id, Command: "sleep 60", WorkspaceID: "ws-1",
	})

	f.c.releaseWorkspace(t.Context(), "exec-1", "ws-1")
	f.c.maybeEndVault(id)
	ck.Eq(1, f.c.runningJobsFor(id), "a failed release keeps the job tracked")
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "a job that may still run keeps the credential")
	ck.False(f.revoked(t, id), "the token row stays live")
}

// TestVaultLifecycleBudgetHaltKeepsTheToken pins that a budget halt is not an
// end of use: the child is still live, so its credentials stay.
func TestVaultLifecycleBudgetHaltKeepsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusStreaming, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	f.c.breaches.mark(id)

	f.c.maybeEndVault(id)
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "a budget halt does not revoke the token")
	ck.False(f.revoked(t, id), "a halted child's token row stays live")
}

// TestVaultLifecycleDaemonShutdownKeepsTheToken pins the shutdown rule: the
// daemon's own stop leaves every child resumable, so the next boot's recovery
// grace decides when its token ends.
func TestVaultLifecycleDaemonShutdownKeepsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))

	f.c.stopping.Store(true)
	t.Cleanup(func() { f.c.stopping.Store(false) })
	f.c.maybeEndVault(id)
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "the daemon's own shutdown does not revoke a resumable child's token")
	ck.False(f.revoked(t, id), "the token row survives the shutdown for the next boot")
	f.c.forgetVaultClosedChild(id)
}

// TestVaultLifecycleCloseEndsTheToken pins Close: a closed child's token is
// revoked before its row goes, and a close while a job runs defers the revoke to
// that job's exit (the row is gone by then, which is what the memo is for).
func TestVaultLifecycleCloseEndsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))

	ck.NoError(f.c.Close(id), "close")
	_, _, revokes := f.fv.counts()
	ck.Eq(1, revokes, "close revokes the token")
	ck.True(f.revoked(t, id), "the token row is tombstoned")

	busy := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, busy, f.now.Add(time.Hour))
	f.c.jobRunning = map[string]map[string]jobRef{
		"exec-1": {"h2": {owner: busy, command: "sleep 60"}},
	}
	ck.NoError(f.c.Close(busy), "close with a running job")
	ck.False(f.revoked(t, busy), "a running job keeps the credential past the close")

	f.c.handleJobEvent(execpool.JobEvent{
		ExecutorID: "exec-1", Kind: execpool.JobEventExited,
		Handle: "h2", Owner: busy, Command: "sleep 60",
	})
	waitForVaultLifecycle(t, "the closed child's job exit to end use", func() bool { return f.revoked(t, busy) })
}

// TestVaultLifecycleCloseLeavesAnotherDaemonsRowAlone pins the close memo's
// ownership gate: closing a row this daemon does not own must not record it for
// renewal or revocation here.
func TestVaultLifecycleCloseLeavesAnotherDaemonsRowAlone(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, map[string]string{"rafiki/daemon": "another-daemon"})
	f.putToken(t, id, f.now.Add(time.Hour))
	f.c.jobRunning = map[string]map[string]jobRef{
		"exec-1": {"h9": {owner: id, command: "sleep 60"}},
	}

	ck.NoError(f.c.Close(id), "close")
	ck.False(f.c.vaultClosedChild(id), "another daemon's child leaves no close memo")
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "another daemon's token is not revoked")
	ck.False(f.revoked(t, id), "its token row stays live")
}

// Exercise the monitor's exit hook separately from Kill's post-claim recheck.
func TestVaultLifecycleNaturalChildExitEndsTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := spawnTestChild(t, f.c, nil)
	f.putToken(t, id, f.now.Add(time.Hour))

	ch, ok := f.c.cm.Get(id)
	ck.True(ok, "child is running")
	_, err := ch.Shutdown(time.Second, time.Second)
	ck.NoError(err, "shutdown without taking the lifecycle claim")
	waitForVaultLifecycle(t, "the child exit to end use", func() bool { return f.revoked(t, id) })
	_, _, revokes := f.fv.counts()
	ck.Eq(1, revokes, "the token is revoked in Vault too")
}

type vaultKillContextKey struct{}

type vaultKillCompactionFault struct {
	compactops.Store
	open func(string) error
}

func (s vaultKillCompactionFault) Open(ctx context.Context, childID string) (compactops.Op, bool, error) {
	// The exit display also reads Open, using the controller context.
	if ctx.Value(vaultKillContextKey{}) == nil {
		return compactops.Op{}, false, nil
	}
	return compactops.Op{}, false, s.open(childID)
}

// Kill holds the same claim as Vault end of use. Park cancellation until the
// monitor has hit that claim, then require prompt revocation without a sweep.
func TestVaultLifecycleChildExitEndsTheToken(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel_confirmed", true: "cancel_unconfirmed"}[unavailable], func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := newVaultLifecycleFixture(t)
			f.c.compactions = vaultKillCompactionFault{open: func(id string) error {
				waitForVaultLifecycle(t, "the exit to defer Vault cleanup under Kill's claim", func() bool {
					return slices.Contains(f.life.pendingEndList(), id)
				})
				ck.False(f.revoked(t, id), "no revocation while Kill holds the claim")
				if unavailable {
					return errors.New("compaction store unavailable")
				}
				return nil
			}}
			id := spawnTestChild(t, f.c, nil)
			f.putToken(t, id, f.now.Add(time.Hour))

			ctx := context.WithValue(t.Context(), vaultKillContextKey{}, true)
			_, err := f.c.Kill(ctx, id, time.Second, time.Second)
			if unavailable {
				ck.Error(err, "unconfirmed cancellation remains an error")
				ck.StrContains(err.Error(), "child stopped; compaction cancellation was not confirmed")
			} else {
				ck.NoError(err, "kill")
			}
			waitForVaultLifecycle(t, "Kill's claim release to end use", func() bool { return f.revoked(t, id) })
			_, _, revokes := f.fv.counts()
			ck.Eq(1, revokes, "the token is revoked in Vault too")
		})
	}
}

// TestVaultRecoveryWaitsTheGrace pins the boot rule: a live token of a
// child this boot did not resume is revoked only after the grace, a resumed
// child keeps its token, and a job that reappeared in the replay keeps it too.
func TestVaultRecoveryWaitsTheGrace(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.life.recoveryGrace = 40 * time.Millisecond

	ended := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, ended, f.now.Add(time.Hour))
	resumed := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, resumed, f.now.Add(time.Hour))
	busy := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, busy, f.now.Add(time.Hour))
	f.c.jobRunning = map[string]map[string]jobRef{
		"exec-1": {"h3": {owner: busy, command: "sleep 60"}},
	}

	f.c.scheduleVaultRecoveryRevokes(t.Context(), map[string]struct{}{resumed: {}})
	waitForVaultLifecycle(t, "the non-resumed child's revoke", func() bool { return f.revoked(t, ended) })

	// Give the other two timers time to fire and prove they did nothing.
	time.Sleep(3 * f.life.recoveryGrace)
	ck.False(f.revoked(t, resumed), "a resumed child keeps its token")
	ck.False(f.revoked(t, busy), "a job that reappeared in the replay keeps the token")
	ck.Eq(1, f.c.runningJobsFor(busy), "the replayed job is what held the token")
}

// TestVaultRecoveryIsArmedByTheBootWalk pins the CALL SITE: loadChildren arms
// the deferred revoke for a live token whose child the walk loaded as exited
// and did not resume. Deleting the call at the end of the walk fails here.
func TestVaultRecoveryIsArmedByTheBootWalk(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.life.recoveryGrace = 30 * time.Millisecond
	id := f.child(t, protocol.StatusExited, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	f.c.children = &seedChildStore{recs: []childstore.ChildRecord{{
		ChildID:   id,
		Kind:      protocol.KindFundi,
		Status:    string(protocol.StatusExited),
		SpawnedAt: time.Now(),
	}}}

	f.c.loadChildren(t.Context())
	ck.False(f.revoked(t, id), "the walk arms the revoke behind the grace, it does not revoke inline")
	waitForVaultLifecycle(t, "the boot walk's recovery revoke", func() bool { return f.revoked(t, id) })
}

// TestVaultLifecycleExpiresOnlyStaleStaticValues pins the static sweep: a value
// nobody has read for the retention window is ended, a fresh one is kept, and
// every owner's scrubber is invalidated.
func TestVaultLifecycleExpiresOnlyStaleStaticValues(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	values := map[string][]byte{"PGPASSWORD": []byte("static-value-value")}
	ck.NoError(f.rt.store.PutStatic(t.Context(), f.owner, uuid.NewString(), 1, values, []string{"PGPASSWORD"}),
		"PutStatic stale")
	var stale string
	ck.NoError(f.pool.QueryRow(t.Context(), `
		SELECT id::text FROM conversations.vault_resolution
		WHERE owner = $1 AND ended_at IS NULL ORDER BY last_resolved_at DESC, id LIMIT 1`, f.owner).Scan(&stale),
		"read the stale row")
	ck.NoError(func() error {
		_, err := f.pool.Exec(t.Context(), `
			UPDATE conversations.vault_resolution SET last_resolved_at = $2 WHERE id = $1::uuid`,
			stale, f.now.Add(-40*24*time.Hour))
		return err
	}(), "backdate the stale row")
	ck.NoError(f.rt.store.PutStatic(t.Context(), f.owner, uuid.NewString(), 1, values, []string{"PGPASSWORD"}),
		"PutStatic fresh")
	var fresh string
	ck.NoError(f.pool.QueryRow(t.Context(), `
		SELECT id::text FROM conversations.vault_resolution
		WHERE owner = $1 AND ended_at IS NULL AND id <> $2::uuid LIMIT 1`, f.owner, stale).Scan(&fresh),
		"read the fresh row")

	genBefore := f.markScrubberCached()
	f.life.expireStatic(t.Context(), f.now)

	ck.True(f.resolutionEnded(t, stale), "a static value unread for the retention window is ended")
	ck.False(f.resolutionEnded(t, fresh), "a freshly read static value stays live")
	ck.True(f.scrubGen() > genBefore, "an expiry invalidates the owners' scrubbers")
}

// TestVaultLifecycleResumeReopensARevokedToken pins the resume transition: a late
// resolve on an exited child is refused, and a resume reopens the row so the
// child's next resolve logs in again with a fresh token.
func TestVaultLifecycleResumeReopensARevokedToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})

	env, _ := f.resolve(t, t.Context(), "app")
	ck.Eq("pg-secret-value", env["PGPASSWORD"], "the first resolve logs in")
	ck.NoError(f.vr.store.MarkTokenRevoked(t.Context(), "c_child"), "revoke at exit")
	ck.NoError(f.c.st.Update("c_child", func(s *childstore.Session) { s.Status = protocol.StatusExited }),
		"mark the child exited")

	_, _, _, err := f.r.Resolve(t.Context(), "", []string{"app"})
	ck.Error(err, "a late resolve on an exited child is refused")
	ck.StrContains(err.Error(), "revoked", "the refusal names the revocation")

	snap, ok := f.c.st.Get("c_child")
	ck.True(ok, "read the child snapshot")
	reopened, err := f.c.clearVaultRevocationOnResume(t.Context(), snap)
	ck.NoError(err, "reopen on resume")
	ck.True(reopened, "the revoked row is reopened")
	env, _ = f.resolve(t, t.Context(), "app")
	ck.Eq("pg-secret-value", env["PGPASSWORD"], "a resumed child resolves again")
	// The late resolve on the exited child was refused before any Vault login,
	// so only the first resolve and the resumed one logged in.
	ck.Eq(2, f.fv.loginCount(), "only the live and resumed resolves logged in")
}

// TestVaultLifecycleResumePathReopensARevokedToken pins the CALL SITE: an explicit
// Resume of an exited child reopens the revoked row, which is what lets the
// resumed child resolve again. Without the call in resumeClaimed the row stays
// revoked and every resolve after the resume is refused.
func TestVaultLifecycleResumePathReopensARevokedToken(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := openTestPool(t)
	box, err := secretbox.New(bytes.Repeat([]byte{0x62}, 32))
	ck.NoError(err, "secretbox.New")
	c := newTestController(t)
	client, err := vault.New(vault.Config{Addr: "http://127.0.0.1:1", AuthMount: "jwt", Role: "rafiki"})
	ck.NoError(err, "vault.New")
	rt, err := newVaultRuntime(client, newVaultSigner(t), vaultdb.New(pool, box), "rafiki", "rafiki")
	ck.NoError(err, "newVaultRuntime")
	c.SetVault(rt)

	owner := fmt.Sprintf("vault-resume-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		for _, q := range []string{
			`DELETE FROM conversations.vault_resolution WHERE owner = $1`,
			`DELETE FROM conversations.vault_token WHERE owner = $1`,
		} {
			_, _ = pool.Exec(ctx, q, owner)
		}
	})
	childID := fmt.Sprintf("c_vault_resume_%d", vaultLifecycleChildSeq.Add(1))
	seedExitedFundiChild(t, c, childID, owner, nil)
	ck.NoError(rt.store.PutToken(t.Context(), owner, childID, "accessor", "token", time.Now().Add(time.Hour)),
		"PutToken")
	ck.NoError(rt.store.MarkTokenRevoked(t.Context(), childID), "revoke at exit")

	_, err = c.Resume(t.Context(), childID, "")
	ck.NoError(err, "resume")

	var revoked bool
	var expires time.Time
	ck.NoError(pool.QueryRow(t.Context(), `
		SELECT revoked_at IS NOT NULL, expires_at FROM conversations.vault_token WHERE child_id = $1`,
		childID).Scan(&revoked, &expires), "read the token row")
	ck.False(revoked, "the resume reopened the revoked row")
	ck.True(expires.Before(time.Now().Add(time.Second)),
		"the reopened row reads as expired, so the next resolve logs in, got %s", expires)
}

// seedExitedClaudeChild inserts an exited claude row whose relaunch passes every
// refusal and then fails at child.Spawn (cwd is not absolute). Its Vault token is
// LIVE: the kill-with-a-running-job shape that keeps renewing.
func seedExitedClaudeChild(t *testing.T, f *vaultLifecycleFixture, cwd string) string {
	t.Helper()
	id := fmt.Sprintf("c_vault_relaunch_%d", vaultLifecycleChildSeq.Add(1))
	f.c.st.Insert(&childstore.Session{
		ChildID:     id,
		Kind:        protocol.KindClaude,
		Model:       "anthropic/claude-x",
		Cwd:         cwd,
		PiBinary:    fakePiBin(t),
		SessionID:   "session-x",
		Status:      protocol.StatusExited,
		StartedAt:   time.Now(),
		OwnerUserID: f.owner,
	})
	t.Cleanup(func() { f.c.st.Delete(id) })
	f.putToken(t, id, f.now.Add(300*time.Second))
	return id
}

// seedRevokedClaudeChild is the same row with its token already revoked at exit.
// That is the failure the reopen's rollback exists for.
func seedRevokedClaudeChild(t *testing.T, f *vaultLifecycleFixture, cwd string) string {
	t.Helper()
	id := seedExitedClaudeChild(t, f, cwd)
	assert.NewAborting(t).NoError(f.rt.store.MarkTokenRevoked(t.Context(), id), "revoke at exit")
	return id
}

// TestVaultLifecycleFailedResumeRestoresTheRevocation pins the resume
// transition's failure atomicity: the revoked row is reopened only for a launch
// that can become live, and a launch that fails before activation puts the
// tombstone back, so a late resolve is still refused.
func TestVaultLifecycleFailedResumeRestoresTheRevocation(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, "not-absolute")

	res, err := f.c.Resume(t.Context(), id, "")
	ck.Error(err, "the launch fails after the reopen")
	ck.Eq("", res.ChildID, "a failed resume reports no child")
	ck.True(f.revoked(t, id), "a failed resume restores the revoked tombstone")

	_, err = f.rt.childToken(t.Context(), secrets.ChildIdentity{Owner: f.owner, ChildID: id})
	ck.Error(err, "a late resolve may not mint a token after the failed resume")
	ck.StrContains(err.Error(), "revoked", "the refusal names the revocation")
}

// TestVaultLifecycleFailedRespawnRestoresTheRevocation is the RespawnChild half
// of the same transition: a respawn is a relaunch of an exited child, so its
// reopen must roll back on a launch failure too.
func TestVaultLifecycleFailedRespawnRestoresTheRevocation(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, "not-absolute")

	res, err := f.c.RespawnChild(t.Context(), id, "")
	ck.Error(err, "the respawn fails after the reopen")
	ck.Eq("", res.ChildID, "a failed respawn reports no child")
	ck.True(f.revoked(t, id), "a failed respawn restores the revoked tombstone")

	_, err = f.rt.childToken(t.Context(), secrets.ChildIdentity{Owner: f.owner, ChildID: id})
	ck.Error(err, "a late resolve may not mint a token after the failed respawn")
	ck.StrContains(err.Error(), "revoked", "the refusal names the revocation")
}

// TestVaultLifecycleFailedRelaunchKeepsALiveToken pins the rollback's arming
// rule: a resume or respawn of an EXITED child that still holds a LIVE token (a
// kill with a running background job keeps renewing it) has no tombstone to put
// back. A failed launch must therefore leave the row, the job's resolution and
// the scrub set alone, and the token must keep renewing.
func TestVaultLifecycleFailedRelaunchKeepsALiveToken(t *testing.T) {
	relaunches := map[string]func(*Controller, context.Context, string) (protocol.SpawnResponseData, error){
		"resume": func(c *Controller, ctx context.Context, id string) (protocol.SpawnResponseData, error) {
			return c.Resume(ctx, id, "")
		},
		"respawn": func(c *Controller, ctx context.Context, id string) (protocol.SpawnResponseData, error) {
			return c.RespawnChild(ctx, id, "")
		},
	}
	for name, relaunch := range relaunches {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := newVaultLifecycleFixture(t)
			id := seedExitedClaudeChild(t, f, "not-absolute")
			lease := f.putLease(t, id, "lease-live", f.now.Add(time.Hour))
			f.c.jobRunning = map[string]map[string]jobRef{
				"exec-1": {"h-live": {owner: id, command: "sleep 60"}},
			}
			t.Cleanup(func() { f.c.jobRunning = nil })
			f.markScrubberCached()

			res, err := relaunch(f.c, t.Context(), id)
			ck.Error(err, "the launch fails after the reopen")
			ck.Eq("", res.ChildID, "a failed relaunch reports no child")

			ck.False(f.revoked(t, id), "a failed relaunch must not tombstone a token it never reopened")
			ck.False(f.resolutionEnded(t, lease), "the running job's resolution stays live")
			values, err := f.rt.store.ScrubValues(t.Context(), f.owner)
			ck.NoError(err, "ScrubValues")
			ck.True(slices.ContainsFunc(values, func(v secrets.ScrubValue) bool {
				return v.Field == "PGPASSWORD" && string(v.Value) == "leased-value"
			}), "the still-valid value stays in the owner's scrub set")

			// The credential belongs to the running job, so end of use keeps it.
			f.c.maybeEndVault(id)
			_, _, revokes := f.fv.counts()
			ck.Eq(0, revokes, "a running job keeps the credential")

			// And it keeps renewing: one pass fixes the lifetime baseline, the
			// next (a third of the lifetime before expiry) renews it.
			f.life.pass(t.Context())
			f.advance(250 * time.Second)
			f.life.pass(t.Context())
			renews, _, _ := f.fv.counts()
			ck.Eq(1, renews, "the next renewal pass renews the live token")
			ck.False(f.revoked(t, id), "the renewed token stays live")
		})
	}
}

// TestVaultLifecycleStaleTokenRetryLeavesTheNewerTokenLive pins the token
// cleanup retry's generation: a tombstone queued for one token must not revoke
// the token the child minted after that row expired and it logged in again.
func TestVaultLifecycleStaleTokenRetryLeavesTheNewerTokenLive(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	oldLease := f.putLease(t, id, "lease-old", f.now.Add(time.Hour))
	ck.True(f.life.queueRevokeRetry(vaultRevokeRetry{
		ChildID: id, Accessor: "accessor-" + id, Owner: f.owner,
	}), "queue the failed tombstone")

	// The row expires and the child logs in again with a fresh generation,
	// which PutToken replaces in place because revoked_at is NULL.
	f.putTokenFrom(t, id, "accessor-new-"+id, "token-new-"+id, f.now.Add(time.Hour))
	newLease := f.putLease(t, id, "lease-new", f.now.Add(time.Hour))

	f.life.retryRevokeCleanups(t.Context())

	ck.False(f.revoked(t, id), "a stale retry does not tombstone the newer token")
	ck.False(f.resolutionEnded(t, newLease), "the newer token's resolution stays live")
	ck.False(f.resolutionEnded(t, oldLease), "a stale retry ends no resolution at all")
	ck.Eq(0, len(f.life.revokeRetryList()), "the stale item is dropped, not kept")
	_, _, revokes := f.fv.counts()
	ck.Eq(0, revokes, "a stale retry revokes nothing in Vault")

	_, accessor, _, _, ok, err := f.rt.store.Token(t.Context(), id)
	ck.NoError(err, "read the token row")
	ck.True(ok, "the newer token stays live")
	ck.Eq("accessor-new-"+id, accessor, "the newer generation is the row's")
}

// TestVaultLifecycleFailedRelaunchWaitsForAnInFlightLogin pins the rollback's
// critical section: the read, the Vault revoke and the generation-bound tombstone
// all hold the child's login lock, the same one childToken holds across its login
// and PutToken. A login that has minted a token while the rollback waits must
// therefore be seen and cleaned up, never left live and renewing after a
// relaunch that failed.
func TestVaultLifecycleFailedRelaunchWaitsForAnInFlightLogin(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, t.TempDir())
	snap, ok := f.c.st.Get(id)
	ck.True(ok, "read the child snapshot")
	_, err := f.c.reopenVaultForRelaunch(t.Context(), snap)
	ck.NoError(err, "reopen the revoked row")

	// A login is in flight: it holds the child's login lock and has just minted
	// a token. Its store write is held open so the rollback provably has to wait.
	inStore := make(chan struct{})
	release := make(chan struct{})
	stored := f.rt.putToken
	f.rt.putToken = func(ctx context.Context, owner, childID, accessor, token string, expires time.Time) error {
		close(inStore)
		<-release
		return stored(ctx, owner, childID, accessor, token, expires)
	}
	t.Cleanup(func() { f.rt.putToken = stored })

	loginDone := make(chan error, 1)
	go func() {
		_, lerr := f.rt.childToken(context.Background(), secrets.ChildIdentity{Owner: f.owner, ChildID: id})
		loginDone <- lerr
	}()
	select {
	case <-inStore:
	case <-time.After(5 * time.Second):
		t.Fatal("the login never reached its store write")
	}

	rollbackDone := make(chan struct{})
	go func() {
		f.c.restoreVaultRevocationAfterFailedRelaunch(id)
		close(rollbackDone)
	}()
	select {
	case <-rollbackDone:
		t.Fatal("the rollback ran while a login held the child's lock")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	ck.NoError(<-loginDone, "the login stored its token")
	<-rollbackDone

	// The token that login minted is revoked in Vault and tombstoned: no live
	// row survives the failed relaunch.
	f.fv.mu.Lock()
	revokes := append([]string(nil), f.fv.revokes...)
	f.fv.mu.Unlock()
	ck.EqDeep([]string{"vault-token-1"}, revokes, "the in-flight login's token is revoked in Vault")
	ck.True(f.revoked(t, id), "its row is tombstoned")
	_, _, _, _, live, err := f.rt.store.Token(t.Context(), id)
	ck.NoError(err, "read the token row")
	ck.False(live, "no live token row survives the failed relaunch")
}

// TestVaultLifecycleRelaunchDropsAQueuedTokenRetry pins the other half of the
// supersede rule: a relaunch settles a queued token cleanup, so a rollback from
// an earlier failed relaunch cannot tombstone the row this relaunch reopens.
func TestVaultLifecycleRelaunchDropsAQueuedTokenRetry(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, t.TempDir())
	ck.True(f.life.queueRevokeRetry(vaultRevokeRetry{
		ChildID: id, Accessor: "accessor-" + id, Owner: f.owner,
	}), "queue a rollback from an earlier failed relaunch")

	snap, ok := f.c.st.Get(id)
	ck.True(ok, "read the child snapshot")
	relaunch, err := f.c.reopenVaultForRelaunch(t.Context(), snap)
	ck.NoError(err, "reopen the revoked row")
	ck.True(relaunch != nil, "a revoked row arms the rollback")
	ck.Eq(0, len(f.life.revokeRetryList()), "a relaunch supersedes a queued token cleanup")
	ck.False(f.revoked(t, id), "the reopened row is left open")

	relaunch.commit()
}

// TestVaultLifecycleFailedRelaunchRevokesATokenMintedInTheWindow pins the
// rollback's Vault half: a token minted between the reopen and the failed launch
// is LIVE, so it is revoked in Vault before the tombstone shreds its row (the
// shred alone would leave its leases valid with no reference to revoke them).
func TestVaultLifecycleFailedRelaunchRevokesATokenMintedInTheWindow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, t.TempDir())
	snap, ok := f.c.st.Get(id)
	ck.True(ok, "read the child snapshot")
	_, err := f.c.reopenVaultForRelaunch(t.Context(), snap)
	ck.NoError(err, "reopen the revoked row")

	// A resolve in the reopen window logs in and replaces the row.
	f.putTokenFrom(t, id, "accessor-window", "token-window", f.now.Add(time.Hour))
	windowLease := f.putLease(t, id, "lease-window", f.now.Add(time.Hour))

	f.c.restoreVaultRevocationAfterFailedRelaunch(id)

	f.fv.mu.Lock()
	revokes := append([]string(nil), f.fv.revokes...)
	f.fv.mu.Unlock()
	ck.EqDeep([]string{"token-window"}, revokes, "the window token is revoked in Vault, not only shredded")
	ck.True(f.revoked(t, id), "the tombstone lands")
	ck.True(f.resolutionEnded(t, windowLease), "the window token's resolution is ended")
}

// TestVaultLifecycleRelaunchFailsWhenTheReopenFails pins the other half of the
// committed transition: a store error on the reopen must fail the relaunch, not
// log and report a running child whose every resolve would then be refused.
func TestVaultLifecycleRelaunchFailsWhenTheReopenFails(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, t.TempDir())

	broken, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/rafiki?connect_timeout=1")
	ck.NoError(err, "build a pool nothing listens on")
	t.Cleanup(broken.Close)
	good := f.rt.store
	f.rt.store = vaultdb.New(broken, nil)
	defer func() { f.rt.store = good }()

	res, err := f.c.Resume(t.Context(), id, "")
	ck.Error(err, "a failed reopen fails the relaunch")
	ck.Eq("", res.ChildID, "no success is reported")
	ck.StrContains(err.Error(), "reopening", "the error names the reopen")
	ck.True(f.revoked(t, id), "the row is left revoked")

	_, err = f.c.RespawnChild(t.Context(), id, "")
	ck.Error(err, "respawn fails the same way")
	ck.StrContains(err.Error(), "reopening", "the error names the reopen")
	ck.True(f.revoked(t, id), "the row is left revoked")
}

// TestVaultLifecycleRelaunchRefusesAForeignRow pins the ownership gate: boot
// inserts other daemons' live rows into the local store for display, so presence
// is not ownership. A foreign row's tombstone is neither cleared nor acted on.
func TestVaultLifecycleRelaunchRefusesAForeignRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.c.daemonID = "daemon-local"
	id := seedRevokedClaudeChild(t, f, t.TempDir())
	ck.NoError(f.c.st.Update(id, func(s *childstore.Session) {
		s.Labels = map[string]string{"rafiki/daemon": "daemon-other"}
	}), "mark the row foreign")

	res, err := f.c.Resume(t.Context(), id, "")
	ck.Error(err, "a row another daemon owns is refused")
	ck.Eq("", res.ChildID, "no success is reported")
	var ce *connectapi.ControllerError
	ck.True(errors.As(err, &ce), "the refusal is a ControllerError, got %v", err)
	ck.Eq(protocol.ErrNotResumable, ce.Code, "the refusal code")
	ck.True(f.revoked(t, id), "the foreign row's tombstone is left alone")

	_, err = f.c.RespawnChild(t.Context(), id, "")
	ck.Error(err, "respawn refuses the same row")
	ck.True(errors.As(err, &ce), "the respawn refusal is a ControllerError, got %v", err)
	ck.Eq(protocol.ErrNotResumable, ce.Code, "the respawn refusal code")
	ck.True(f.revoked(t, id), "the foreign row's tombstone is still left alone")
}

// TestVaultLifecycleRenewTimeoutStillTombstonesTheToken pins the failure-cleanup
// context: the common renewal failure is the call timing out, and the tombstone
// must land anyway, on a detached context, so a later call cannot reuse the row.
func TestVaultLifecycleRenewTimeoutStillTombstonesTheToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(300*time.Second))
	f.life.pass(t.Context()) // fix the lifetime baseline

	f.life.callTimeout = 100 * time.Millisecond
	f.fv.setRenewDelay(time.Second) // far longer than the call timeout
	genBefore := f.markScrubberCached()
	f.now = f.now.Add(250 * time.Second)
	// Only the renewal sweep runs here, not a whole pass: a retry later in the
	// same pass would mask a cleanup that reused the expired context, and that
	// is exactly the bug this pins.
	began := time.Now()
	budget, cancel := context.WithTimeout(t.Context(), f.life.passBudget)
	f.life.renewTokens(t.Context(), budget, f.now)
	cancel()
	ck.True(time.Since(began) < 900*time.Millisecond,
		"the renewal ended by the call timeout, took %s", time.Since(began))

	ck.True(f.revoked(t, id), "a renewal that timed out tombstones the row on a fresh context")
	ck.True(f.scrubGen() > genBefore, "the failure invalidates the owner's scrubber")
	ck.Eq(0, len(f.life.revokeRetryList()), "the tombstone needed no retry")

	_, err := f.rt.childToken(t.Context(), secrets.ChildIdentity{Owner: f.owner, ChildID: id})
	ck.Error(err, "a late resolve may not reuse the tombstoned row")
	ck.StrContains(err.Error(), "revoked", "the refusal names the revocation")
}

// TestVaultLifecycleRenewTimeoutStillEndsTheLease is the lease half: a lease
// renewal that ends by its timeout still ends the resolution, and the next
// resolve writes a NEW row rather than reusing the dead one.
func TestVaultLifecycleRenewTimeoutStillEndsTheLease(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	def := secrets.Definition{
		ID:      uuid.NewString(),
		Name:    "dyn",
		Version: 1,
		Path:    "database/creds/readonly",
		Fields:  []secrets.Field{{Key: "username", Env: "DB_USER"}},
	}
	identity := secrets.ChildIdentity{Owner: f.owner, ChildID: id}
	_, err := f.rt.resolve(t.Context(), identity, def)
	ck.NoError(err, "the first resolve writes a lease row")
	first := f.latestResolution(t, id, def.ID)
	ck.NotEmpty(first, "the lease row exists")
	f.life.pass(t.Context()) // fix the lifetime baseline

	f.life.callTimeout = 100 * time.Millisecond
	f.fv.setLeaseRenewDelay(time.Second)
	genBefore := f.markScrubberCached()
	f.now = f.now.Add(250 * time.Second)
	// Only the lease sweep runs here, so a later retry in the same pass cannot
	// mask a cleanup that reused the expired context.
	began := time.Now()
	budget, cancel := context.WithTimeout(t.Context(), f.life.passBudget)
	f.life.renewLeases(t.Context(), budget, f.now)
	cancel()
	ck.True(time.Since(began) < 900*time.Millisecond,
		"the lease renewal ended by the call timeout, took %s", time.Since(began))

	ck.True(f.resolutionEnded(t, first), "a lease renewal that timed out still ends the resolution")
	ck.True(f.scrubGen() > genBefore, "ending it invalidates the owner's scrubber")
	ck.Eq(0, len(f.life.revokeRetryList()), "the resolution end needed no retry")

	env, err := f.rt.resolve(t.Context(), identity, def)
	ck.NoError(err, "the next resolve asks Vault again")
	ck.Eq("db-user", string(env["DB_USER"]), "the second resolve returns a fresh credential")
	ck.NotEq(first, f.latestResolution(t, id, def.ID),
		"the second resolve writes a new row instead of reusing the ended one")
}

// TestVaultLifecycleRenewCleanupRetriesAFailedWrite pins the retry set: when the
// detached cleanup write fails, a later pass re-runs it instead of leaving a
// credential Vault stopped renewing usable through its row.
func TestVaultLifecycleRenewCleanupRetriesAFailedWrite(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusIdle, nil)
	f.putToken(t, id, f.now.Add(time.Hour))
	lease := f.putLease(t, id, "lease-retry", f.now.Add(time.Hour))

	good := f.rt.store
	f.rt.store = vaultdb.New(f.pool, nil) // no sealing key: every store call fails
	f.life.endToken(id, f.owner, "accessor-"+id, "test failure")
	f.life.endLease(vaultdb.LeaseRow{ID: lease, ChildID: id, Owner: f.owner}, "test failure")
	ck.False(f.revoked(t, id), "the failed tombstone leaves the row untouched")
	ck.False(f.resolutionEnded(t, lease), "the failed resolution end leaves the row live")
	ck.Eq(2, len(f.life.revokeRetryList()), "both failed cleanups are queued")

	f.rt.store = good
	f.life.pass(t.Context())
	ck.True(f.revoked(t, id), "a later pass retries the token tombstone")
	ck.True(f.resolutionEnded(t, lease), "a later pass retries the resolution end")
	ck.Eq(0, len(f.life.revokeRetryList()), "the finished retries leave the set")
}

// TestVaultLifecycleRevokeRetryRespectsOwnership pins the delayed write's
// ownership gate: child rows are shared between daemons, so a queued tombstone
// or resolution end must be re-gated on ownsChildRow when a later pass runs it.
// A foreign item is dropped, never written.
func TestVaultLifecycleRevokeRetryRespectsOwnership(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	f.c.daemonID = "daemon-local"
	ours := f.child(t, protocol.StatusIdle, nil)
	theirs := f.child(t, protocol.StatusIdle, map[string]string{"rafiki/daemon": "daemon-other"})
	f.putToken(t, ours, f.now.Add(time.Hour))
	f.putToken(t, theirs, f.now.Add(time.Hour))
	lease := f.putLease(t, theirs, "lease-theirs", f.now.Add(time.Hour))

	ck.True(f.life.queueRevokeRetry(vaultRevokeRetry{ChildID: ours, Accessor: "accessor-" + ours, Owner: f.owner}), "queue our child")
	ck.True(f.life.queueRevokeRetry(vaultRevokeRetry{ChildID: theirs, Accessor: "accessor-" + theirs, Owner: f.owner}), "queue the foreign token")
	ck.True(f.life.queueRevokeRetry(vaultRevokeRetry{ChildID: theirs, ResolutionID: lease, Owner: f.owner}),
		"queue the foreign resolution")

	f.life.retryRevokeCleanups(t.Context())

	ck.True(f.revoked(t, ours), "a retry for this daemon's own child still writes")
	ck.False(f.revoked(t, theirs), "another daemon's token row is never tombstoned")
	ck.False(f.resolutionEnded(t, lease), "another daemon's resolution is never ended")
	ck.Eq(0, len(f.life.revokeRetryList()), "the foreign items are dropped, not kept pending")
}

// TestVaultLifecycleFailedRollbackIsRetried pins the durable rollback: when the
// failed relaunch's MarkTokenRevoked write fails, the tombstone is queued and a
// later pass restores it, so the row cannot stay open for a late resolve.
func TestVaultLifecycleFailedRollbackIsRetried(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, "not-absolute")

	good := f.rt.store
	f.rt.store = vaultdb.New(f.pool, nil) // no sealing key: MarkTokenRevoked fails
	_, err := f.c.Resume(t.Context(), id, "")
	ck.Error(err, "the launch fails after the reopen")
	ck.False(f.revoked(t, id), "the failed rollback leaves the row reopened")
	ck.Eq(1, len(f.life.revokeRetryList()), "the rollback is queued for a later pass")

	f.rt.store = good
	f.life.pass(t.Context())
	ck.True(f.revoked(t, id), "a later pass restores the tombstone")
	ck.Eq(0, len(f.life.revokeRetryList()), "the finished retry leaves the set")
}

// TestVaultLifecycleFailedRollbackDroppedForForeignRow pins the other side of the
// gate: if another daemon owns the child by the time the retry runs, the queued
// rollback is dropped and its row is never written.
func TestVaultLifecycleFailedRollbackDroppedForForeignRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := seedRevokedClaudeChild(t, f, "not-absolute")

	good := f.rt.store
	f.rt.store = vaultdb.New(f.pool, nil)
	_, err := f.c.Resume(t.Context(), id, "")
	ck.Error(err, "the launch fails after the reopen")
	ck.Eq(1, len(f.life.revokeRetryList()), "the rollback is queued")

	// Ownership moves before the retry: another daemon now owns the child.
	f.c.daemonID = "daemon-local"
	ck.NoError(f.c.st.Update(id, func(s *childstore.Session) {
		s.Labels = map[string]string{"rafiki/daemon": "daemon-other"}
	}), "mark the row foreign")
	f.rt.store = good
	f.life.retryRevokeCleanups(t.Context())
	ck.False(f.revoked(t, id), "another daemon's row is never tombstoned")
	ck.Eq(0, len(f.life.revokeRetryList()), "the item is dropped")
}

// latestResolution reads the newest resolution row of one child and definition,
// whatever its state, so a test can compare row identities across resolves.
func (f *vaultLifecycleFixture) latestResolution(t *testing.T, childID, defID string) string {
	t.Helper()
	var id string
	err := f.pool.QueryRow(t.Context(), `
		SELECT id::text FROM conversations.vault_resolution
		WHERE child_id = $1 AND definition_id = $2::uuid
		ORDER BY last_resolved_at DESC, id DESC LIMIT 1`, childID, defID).Scan(&id)
	assert.NewAborting(t).NoError(err, "read the newest resolution row")
	return id
}

// TestVaultWiringConfiguresAndDisablesTheSource pins the daemon wiring: a
// usable configuration attaches the runtime, the importer and the lifecycle; a
// missing key or box logs ONE error and leaves the source disabled; and the
// signing seed never survives in the process environment.
func TestVaultWiringConfiguresAndDisablesTheSource(t *testing.T) {
	pool := openTestPool(t)
	box, err := secretbox.New(bytes.Repeat([]byte{0x63}, 32))
	assert.NewAborting(t).NoError(err, "secretbox.New")
	defs := secretsdb.New(pool, box)
	seed, err := vault.GenerateSeed()
	assert.NewAborting(t).NoError(err, "vault.GenerateSeed")

	t.Run("configured", func(t *testing.T) {
		ck := assert.NewAborting(t)
		logs := captureDefaultSlog(t)
		t.Setenv("RAFIKI_VAULT_ADDR", "https://vault.example:8200")
		t.Setenv("RAFIKI_VAULT_CACERT", "")
		t.Setenv(vaultJWTKeyEnv, seed)
		c := secretTestController(defs)
		w := newVaultWiring(c, pool, box, "", defs)
		ck.True(w != nil, "a complete configuration builds the source")
		ck.True(w.importer != nil, "the importer is built")
		ck.True(c.secrets.vault != nil, "the runtime is attached")
		ck.True(c.vaultLife != nil, "the lifecycle is attached")
		_, set := os.LookupEnv(vaultJWTKeyEnv)
		ck.False(set, "the signing seed is removed from the environment")
		ck.NotStrContains(logs.String(), "level=ERROR", "a complete configuration logs no error")
	})

	t.Run("missing key", func(t *testing.T) {
		ck := assert.NewAborting(t)
		logs := captureDefaultSlog(t)
		t.Setenv("RAFIKI_VAULT_ADDR", "https://vault.example:8200")
		t.Setenv(vaultJWTKeyEnv, "")
		c := secretTestController(defs)
		ck.True(newVaultWiring(c, pool, box, "", defs) == nil, "Vault stays disabled")
		ck.True(c.secrets.vault == nil, "no runtime is attached")
		ck.Eq(1, strings.Count(logs.String(), "level=ERROR"), "exactly one error names the problem")
		ck.StrContains(logs.String(), vaultJWTKeyEnv, "the error names the missing variable")
		_, set := os.LookupEnv(vaultJWTKeyEnv)
		ck.False(set, "the signing seed is removed from the environment")
	})

	t.Run("missing box", func(t *testing.T) {
		ck := assert.NewAborting(t)
		logs := captureDefaultSlog(t)
		t.Setenv("RAFIKI_VAULT_ADDR", "https://vault.example:8200")
		t.Setenv(vaultJWTKeyEnv, seed)
		c := secretTestController(defs)
		ck.True(newVaultWiring(c, pool, nil, "RAFIKI_SECRETS_KEY is not set", defs) == nil, "Vault stays disabled")
		ck.Eq(1, strings.Count(logs.String(), "level=ERROR"), "exactly one error names the problem")
		ck.StrContains(logs.String(), "no sealing key", "the error names the missing box")
	})

	t.Run("bad seed", func(t *testing.T) {
		ck := assert.NewAborting(t)
		logs := captureDefaultSlog(t)
		t.Setenv("RAFIKI_VAULT_ADDR", "https://vault.example:8200")
		t.Setenv(vaultJWTKeyEnv, "not-a-base64-seed")
		c := secretTestController(defs)
		ck.True(newVaultWiring(c, pool, box, "", defs) == nil, "Vault stays disabled")
		ck.Eq(1, strings.Count(logs.String(), "level=ERROR"), "exactly one error names the problem")
	})

	t.Run("bad ca file", func(t *testing.T) {
		ck := assert.NewAborting(t)
		logs := captureDefaultSlog(t)
		t.Setenv("RAFIKI_VAULT_ADDR", "https://vault.example:8200")
		t.Setenv("RAFIKI_VAULT_CACERT", "/nonexistent/ca.pem")
		t.Setenv(vaultJWTKeyEnv, seed)
		c := secretTestController(defs)
		ck.True(newVaultWiring(c, pool, box, "", defs) == nil, "Vault stays disabled")
		ck.Eq(1, strings.Count(logs.String(), "level=ERROR"), "exactly one error names the problem")
		ck.StrContains(logs.String(), "RAFIKI_VAULT_CACERT", "the error names the CA file")
	})
}

// captureDefaultSlog points the default logger at a buffer for the test's
// duration, so a wiring refusal's single error can be asserted.
func captureDefaultSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

// A relaunch clears the use-ended memo and a failed relaunch's rollback puts it
// back.
func TestVaultRelaunchClearsAndRollbackRestoresMemo(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)

	id := f.child(t, protocol.StatusExited, nil)
	f.c.markVaultUseEnded(id)
	snap, ok := f.c.st.Get(id)
	ck.True(ok, "read child")
	tok, err := f.c.reopenVaultForRelaunch(t.Context(), snap)
	ck.NoError(err, "reopen")
	ck.Require().NotNil(tok, "reopen handle")
	ck.False(f.c.vaultUseEnded(id), "relaunch must clear the use-ended memo")
	tok.commit()
	ck.False(f.c.vaultUseEnded(id), "commit keeps the memo cleared")

	id2 := f.child(t, protocol.StatusExited, nil)
	f.c.markVaultUseEnded(id2)
	snap2, ok := f.c.st.Get(id2)
	ck.True(ok, "read second child")
	tok2, err := f.c.reopenVaultForRelaunch(t.Context(), snap2)
	ck.NoError(err, "reopen second")
	ck.Require().NotNil(tok2, "reopen handle second")
	ck.False(f.c.vaultUseEnded(id2), "relaunch clears memo second")
	launchErr := errors.New("launch failed")
	tok2.rollbackOnFailure(&launchErr)
	ck.True(f.c.vaultUseEnded(id2), "failed rollback restores the use-ended memo")
}

// maybeEndVault must not mark a child ended while a relaunch holds the
// lifecycle claim (the window between clearing the memo and making the child
// live).
func TestMaybeEndVaultDoesNotMarkUnderLifecycleClaim(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil)
	if !f.c.spawnClaims.tryClaimStopped(id) {
		t.Fatal("could not take the lifecycle claim")
	}
	f.c.maybeEndVault(id)
	ck.False(f.c.vaultUseEnded(id), "a held lifecycle claim must block the mark")
	ck.True(f.life.hasPendingEnd(id), "a busy claim must keep the end-pending flag for a later pass")
	f.c.spawnClaims.release(id)
	f.c.maybeEndVault(id)
	ck.True(f.c.vaultUseEnded(id), "after the claim is released the child is marked ended")
	ck.False(f.life.hasPendingEnd(id), "a completed mark clears the end-pending flag")
}

// hasPendingEnd reports whether childID is in the lifecycle's pending end set.
func (l *vaultLifecycle) hasPendingEnd(childID string) bool {
	for _, id := range l.pendingEndList() {
		if id == childID {
			return true
		}
	}
	return false
}

// A stopped-claim relaunch with no revoked row or memo still marks the child
// relaunching, so Vault resolves are allowed while the runtime boots; commit
// and a failed rollback both clear the marker.
func TestVaultRelaunchMarksAndClearsEveryRelaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)

	id := f.child(t, protocol.StatusExited, nil) // no token row, no use-ended memo
	snap, ok := f.c.st.Get(id)
	ck.True(ok, "read child")
	if !f.c.spawnClaims.tryClaimStopped(id) {
		t.Fatal("could not take the stopped claim")
	}
	released := false
	release := func() {
		if !released {
			released = true
			f.c.spawnClaims.release(id)
		}
	}
	defer release()

	tok, err := f.c.reopenVaultForRelaunch(t.Context(), snap)
	ck.NoError(err, "reopen")
	ck.Require().NotNil(tok, "a relaunch with nothing to reopen still returns a marker handle")
	ck.True(f.c.vaultRelaunchActive(id), "the relaunch marker is set")
	// The row is still exited and the child is not live; the resolve is allowed
	// by the relaunch marker.
	_, err = f.rt.childToken(t.Context(), secrets.ChildIdentity{Owner: f.owner, ChildID: id})
	ck.NoError(err, "a Vault resolve must be allowed while the relaunched runtime boots")

	tok.commit()
	ck.False(f.c.vaultRelaunchActive(id), "commit clears the relaunch marker")
	release()
	ck.False(f.c.vaultResolveAllowed(id), "after commit and claim release an exited child is refused again")

	// A failed rollback clears the marker too.
	id2 := f.child(t, protocol.StatusExited, nil)
	snap2, ok := f.c.st.Get(id2)
	ck.True(ok, "read second child")
	tok2, err := f.c.reopenVaultForRelaunch(t.Context(), snap2)
	ck.NoError(err, "reopen second")
	ck.Require().NotNil(tok2, "second handle")
	ck.True(f.c.vaultRelaunchActive(id2), "second marker set")
	launchErr := errors.New("launch failed")
	tok2.rollbackOnFailure(&launchErr)
	ck.False(f.c.vaultRelaunchActive(id2), "failed rollback clears the relaunch marker")
	ck.False(f.c.vaultResolveAllowed(id2), "after a failed rollback an exited child is refused")
}

// A token minted during a failed relaunch that reopened nothing is still ended:
// rollbackOnFailure queues the end-of-use evaluation, so the next pass revokes
// the token and ends its leases.
func TestVaultFailedRelaunchQueuesEndForTokenMintedWhileBooting(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newVaultLifecycleFixture(t)
	id := f.child(t, protocol.StatusExited, nil) // no token row, nothing to reopen
	snap, ok := f.c.st.Get(id)
	ck.True(ok, "read child")
	if !f.c.spawnClaims.tryClaimStopped(id) {
		t.Fatal("could not take the stopped claim")
	}
	released := false
	release := func() {
		if !released {
			released = true
			f.c.spawnClaims.release(id)
		}
	}
	defer release()

	tok, err := f.c.reopenVaultForRelaunch(t.Context(), snap)
	ck.NoError(err, "reopen")
	ck.Require().NotNil(tok, "handle")
	_, err = f.rt.childToken(t.Context(), secrets.ChildIdentity{Owner: f.owner, ChildID: id})
	ck.NoError(err, "a resolve during the boot window stores a token")
	leaseRow := f.putLease(t, id, "lease-boot", f.now.Add(time.Hour))

	launchErr := errors.New("launch failed")
	tok.rollbackOnFailure(&launchErr)
	ck.True(f.life.hasPendingEnd(id), "an unarmed rollback queues the end-of-use evaluation")
	release()

	f.life.retryPendingEnds(t.Context())
	ck.True(f.revoked(t, id), "the token minted while booting is revoked by the pending pass")
	ck.True(f.resolutionEnded(t, leaseRow), "the boot lease is ended by the pending pass")
	ck.False(f.life.hasPendingEnd(id), "the finished end leaves the pending set")
}
