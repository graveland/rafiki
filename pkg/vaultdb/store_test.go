// SPDX-License-Identifier: Apache-2.0

package vaultdb_test

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/vaultdb"

	"github.com/multigres/testkit/assert"
)

// The store tests need a real Postgres. They use the SHARED test database,
// which is not reset between runs: every test creates its own unique owner id
// and deletes what it inserted, so nothing asserts a global row count.

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is")
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	c.NoError(err, "pgxpool.New")
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(ctx, pool), "migrate the shared test database")
	return pool
}

func newBox(t *testing.T, fill byte) *secretbox.Box {
	t.Helper()
	box, err := secretbox.New(bytes.Repeat([]byte{fill}, 32))
	assert.NewAborting(t).NoError(err, "secretbox.New")
	return box
}

// uniqueOwner returns an owner id no other test uses and removes every vault
// row, definition and value the test created for it.
func uniqueOwner(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	owner := "test-" + uuid.NewString()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx,
			`DELETE FROM conversations.vault_resolution WHERE owner = $1`, owner)
		_, _ = pool.Exec(ctx,
			`DELETE FROM conversations.vault_token WHERE owner = $1`, owner)
		_, _ = pool.Exec(ctx,
			`DELETE FROM conversations.secret_definition WHERE owner = $1`, owner)
	})
	return owner
}

func newChildID() string { return "child-" + uuid.NewString() }

func values(kv map[string]string) map[string][]byte {
	out := make(map[string][]byte, len(kv))
	for k, v := range kv {
		out[k] = []byte(v)
	}
	return out
}

// vaultDef builds a Vault definition with one path. Fields always carry env
// names; a nil fields slice means all_fields.
func vaultDef(name, path string, allFields bool, fields ...secrets.Field) secrets.Definition {
	return secrets.Definition{
		Name: name, Description: "test definition", Source: secrets.SourceVault,
		Path: path, Fields: fields, AllFields: allFields,
	}
}

func putDef(t *testing.T, st *secretsdb.Store, owner string, def secrets.Definition) secrets.Definition {
	t.Helper()
	stored, err := st.PutDefinition(context.Background(), owner, def)
	assert.NewAborting(t).NoError(err, "PutDefinition %s", def.Name)
	return stored
}

// TestVaultDBTokenRoundTripAndAAD pins the token round trip, the live-only
// read, and the associated-data binding: a sealed blob copied onto another
// child id does not open.
func TestVaultDBTokenRoundTripAndAAD(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := vaultdb.New(pool, newBox(t, 0x51))
	owner := uniqueOwner(t, pool)

	child := newChildID()
	expires := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", "vault-token-value", expires), "PutToken")

	gotOwner, _, token, gotExpires, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token")
	c.True(ok, "a live token is returned")
	c.Eq(owner, gotOwner, "the stored owner")
	c.Eq("vault-token-value", token, "the token round-trips through the seal")
	c.True(gotExpires.Equal(expires), "the expiry round-trips: got %s want %s", gotExpires, expires)

	// An expired row is not live, and a revoked row is never revived by a new
	// token: revocation is final (TestVaultDBPutTokenNeverRevivesARevokedRow
	// covers both rules in isolation).
	expired := newChildID()
	c.Require().NoError(st.PutToken(ctx, owner, expired, "accessor-3", "expired-token", time.Now().Add(-time.Minute)), "PutToken expired")
	_, _, _, _, ok, err = st.Token(ctx, expired)
	c.Require().NoError(err, "Token of an expired row")
	c.False(ok, "an expired token is not live")

	// The AAD binds the ciphertext to the child id: the blob copied onto
	// another child's row fails to open instead of yielding this child's token.
	other := newChildID()
	c.Require().NoError(st.PutToken(ctx, owner, other, "accessor-4", "other-token", expires), "PutToken other")
	_, err = pool.Exec(ctx, `
		UPDATE conversations.vault_token AS dst
		SET sealed = src.sealed, key_id = src.key_id
		FROM conversations.vault_token AS src
		WHERE dst.child_id = $1 AND src.child_id = $2`, other, child)
	c.Require().NoError(err, "copy the sealed blob onto another child")

	_, _, _, _, ok, err = st.Token(ctx, other)
	c.True(ok == false, "a blob bound to another child id is not returned")
	c.ErrorIs(err, secretbox.ErrOpen, "the copied blob fails authentication")

	// A revocation is final: the replacement is refused and the row stays dead.
	c.Require().NoError(st.MarkTokenRevoked(ctx, child), "MarkTokenRevoked")
	_, _, _, _, ok, err = st.Token(ctx, child)
	c.Require().NoError(err, "Token after revoke")
	c.False(ok, "a revoked token is not live")
	err = st.PutToken(ctx, owner, child, "accessor-2", "replacement-token", expires)
	c.Require().Error(err, "PutToken must not revive a revoked row")
	c.ErrorIs(err, vaultdb.ErrTokenRevoked, "the typed refusal")
	_, _, _, _, ok, err = st.Token(ctx, child)
	c.Require().NoError(err, "Token after the refused replacement")
	c.False(ok, "the revocation survives the refused replacement")
}

// TestVaultDBPutTokenNeverRevivesARevokedRow pins the one-way rule: a revoked
// row refuses every later token, while an EXPIRED row (revoked_at NULL) is
// replaced in place, which is what a re-login after a lapse needs.
func TestVaultDBPutTokenNeverRevivesARevokedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := vaultdb.New(pool, newBox(t, 0x53))
	owner := uniqueOwner(t, pool)
	expires := time.Now().Add(time.Hour)

	revoked := newChildID()
	c.Require().NoError(st.PutToken(ctx, owner, revoked, "acc-1", "first-token", expires), "PutToken")
	c.Require().NoError(st.MarkTokenRevoked(ctx, revoked), "MarkTokenRevoked")

	err := st.PutToken(ctx, owner, revoked, "acc-2", "second-token", expires)
	c.Require().Error(err, "a revoked row must refuse a new token")
	c.ErrorIs(err, vaultdb.ErrTokenRevoked, "the typed refusal")
	_, _, _, _, ok, err := st.Token(ctx, revoked)
	c.Require().NoError(err, "Token")
	c.False(ok, "the token stays revoked")

	// The refusal does not write the new ciphertext onto the row either.
	var sealedLen int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT length(sealed) FROM conversations.vault_token WHERE child_id = $1`, revoked).Scan(&sealedLen),
		"read the sealed length")
	c.Eq(0, sealedLen, "a revoked row keeps its emptied ciphertext")

	lapsed := newChildID()
	c.Require().NoError(st.PutToken(ctx, owner, lapsed, "acc-3", "lapsed-token", time.Now().Add(-time.Minute)), "PutToken lapsed")
	_, _, _, _, ok, err = st.Token(ctx, lapsed)
	c.Require().NoError(err, "Token of an expired row")
	c.False(ok, "an expired token is not live")
	c.Require().NoError(st.PutToken(ctx, owner, lapsed, "acc-4", "fresh-token", expires), "an expired row is replaceable")
	_, _, token, _, ok, err := st.Token(ctx, lapsed)
	c.Require().NoError(err, "Token after replacement")
	c.True(ok, "the replacement is live")
	c.Eq("fresh-token", token, "the replacement token")
}

// TestVaultDBClearTokenRevocationReopensTheRow pins the resume transition: the
// clear touches only a REVOKED row (a live token keeps its value and expiry), it
// makes the revoked row non-live without exposing the emptied ciphertext (Token
// misses instead of trying to open it), the next PutToken is allowed, and an
// absent child is a no-op.
func TestVaultDBClearTokenRevocationReopensTheRow(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := vaultdb.New(pool, newBox(t, 0x54))
	owner := uniqueOwner(t, pool)
	child := newChildID()
	expires := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)

	c.Require().NoError(st.PutToken(ctx, owner, child, "acc-1", "first-token", expires), "PutToken")

	// A resume call on a live row must not expire it, and it reports that it
	// changed nothing: a live row has no tombstone to reopen.
	changed, err := st.ClearTokenRevocation(ctx, child)
	c.Require().NoError(err, "ClearTokenRevocation on a live row")
	c.False(changed, "a live row is a no-op")
	_, _, liveToken, liveExpires, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token after clearing a live row")
	c.True(ok, "a live token stays live")
	c.Eq("first-token", liveToken, "a live token keeps its value")
	c.True(liveExpires.Equal(expires), "a live token keeps its expiry: got %s want %s", liveExpires, expires)

	c.Require().NoError(st.MarkTokenRevoked(ctx, child), "MarkTokenRevoked")
	changed, err = st.ClearTokenRevocation(ctx, child)
	c.Require().NoError(err, "ClearTokenRevocation")
	c.True(changed, "reopening a revoked row reports the change")

	// The row is open for a new token, not live with an emptied ciphertext.
	_, _, _, _, ok, err = st.Token(ctx, child)
	c.Require().NoError(err, "Token must not try to open the emptied ciphertext")
	c.False(ok, "a cleared row is not live")

	c.Require().NoError(st.PutToken(ctx, owner, child, "acc-2", "second-token", expires), "PutToken after clearing")
	_, _, token, _, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token after the new token")
	c.True(ok, "the new token is live")
	c.Eq("second-token", token, "the resumed token")

	// A child with no row is a no-op.
	changed, err = st.ClearTokenRevocation(ctx, newChildID())
	c.NoError(err, "clearing an absent row")
	c.False(changed, "an absent row is a no-op")
}

// TestVaultDBMarkTokenRevokedIfAccessor pins the generation-bound tombstone: a
// revoke queued for one token writes nothing once the row holds another, so a
// retry cannot revoke a credential the child minted afterwards. The dead row's
// accessor is still readable, which is what a rollback binds to.
func TestVaultDBMarkTokenRevokedIfAccessor(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x55)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	def := putDef(t, defs, owner, vaultDef("alpha", "secret/data/alpha", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	child := newChildID()
	expires := time.Now().Add(time.Hour)
	c.Require().NoError(st.PutToken(ctx, owner, child, "acc-old", "old-token", expires), "PutToken")
	oldRow, err := st.PutDynamic(ctx, owner, child, def.ID, 1, "lease-old", expires,
		values(map[string]string{"TOKEN": "old-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic")

	changed, err := st.MarkTokenRevokedIfAccessor(ctx, child, "acc-other")
	c.Require().NoError(err, "MarkTokenRevokedIfAccessor with another generation")
	c.False(changed, "another generation is a no-op")
	_, _, token, _, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token after the mismatched revoke")
	c.True(ok, "the row stays live")
	c.Eq("old-token", token, "the live token is untouched")
	var oldEnded bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT ended_at IS NOT NULL FROM conversations.vault_resolution WHERE id = $1::uuid`,
		oldRow).Scan(&oldEnded), "read the old resolution")
	c.False(oldEnded, "a mismatched revoke ends no resolution")

	// A fresh login replaces the row in place, then the generation it names is
	// tombstoned.
	c.Require().NoError(st.PutToken(ctx, owner, child, "acc-new", "new-token", expires), "PutToken new")
	newRow, err := st.PutDynamic(ctx, owner, child, def.ID, 2, "lease-new", expires,
		values(map[string]string{"TOKEN": "new-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic new")
	changed, err = st.MarkTokenRevokedIfAccessor(ctx, child, "acc-new")
	c.Require().NoError(err, "MarkTokenRevokedIfAccessor")
	c.True(changed, "the matching generation is tombstoned")
	_, accessor, _, _, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token after the revoke")
	c.False(ok, "the revoked row is not live")
	c.Eq("acc-new", accessor, "a dead row still reports its generation")
	var newEnded bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT ended_at IS NOT NULL FROM conversations.vault_resolution WHERE id = $1::uuid`,
		newRow).Scan(&newEnded), "read the new resolution")
	c.True(newEnded, "the matching revoke ends the token's resolutions")
}

// TestVaultDBMarkTokenRevokedEndsChildResolutions pins the revoke: the child's
// token and every live resolution of that child are ended and their sealed
// bytes nulled, while an owner-scoped static row survives.
func TestVaultDBMarkTokenRevokedEndsChildResolutions(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x52)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	alpha := putDef(t, defs, owner, vaultDef("alpha", "secret/data/alpha", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	beta := putDef(t, defs, owner, vaultDef("beta", "secret/data/beta", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))

	child := newChildID()
	expires := time.Now().Add(time.Hour)
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", "token-value", expires), "PutToken")

	first, err := st.PutDynamic(ctx, owner, child, alpha.ID, 1, "lease-1", expires,
		values(map[string]string{"TOKEN": "dynamic-alpha-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic alpha")
	second, err := st.PutDynamic(ctx, owner, child, beta.ID, 1, "lease-2", expires,
		values(map[string]string{"TOKEN": "dynamic-beta-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic beta")
	c.Require().NoError(st.PutStatic(ctx, owner, alpha.ID, 1,
		values(map[string]string{"TOKEN": "static-value"}), []string{"TOKEN"}), "PutStatic")

	c.Require().NoError(st.MarkTokenRevoked(ctx, child), "MarkTokenRevoked")

	_, _, _, _, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token after revoke")
	c.False(ok, "the token is revoked")

	for _, id := range []string{first, second} {
		var (
			ended   bool
			sealedN bool
		)
		err := pool.QueryRow(ctx, `
			SELECT ended_at IS NOT NULL, sealed IS NULL
			FROM conversations.vault_resolution WHERE id = $1::uuid`, id).Scan(&ended, &sealedN)
		c.Require().NoError(err, "read resolution %s", id)
		c.True(ended, "resolution %s is ended", id)
		c.True(sealedN, "resolution %s has its sealed bytes nulled", id)
	}

	var (
		staticEnded  bool
		staticSealed bool
	)
	err = pool.QueryRow(ctx, `
		SELECT ended_at IS NOT NULL, sealed IS NOT NULL
		FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`,
		owner, alpha.ID).Scan(&staticEnded, &staticSealed)
	c.Require().NoError(err, "read the static row")
	c.False(staticEnded, "a static row is not ended by a child revoke")
	c.True(staticSealed, "a static row keeps its sealed bytes")

	var revoked bool
	var sealedLen int
	err = pool.QueryRow(ctx, `
		SELECT revoked_at IS NOT NULL, octet_length(sealed)
		FROM conversations.vault_token WHERE child_id = $1`, child).Scan(&revoked, &sealedLen)
	c.Require().NoError(err, "read the token row")
	c.True(revoked, "the token row records the revoke")
	c.Eq(0, sealedLen, "the revoked token's sealed bytes are emptied")

	leases, err := st.LiveLeases(ctx)
	c.Require().NoError(err, "LiveLeases")
	for _, l := range leases {
		c.NotEq(child, l.ChildID, "no live lease may remain for the revoked child")
	}
}

// TestVaultDBActiveDynamicIgnoresDeadRows pins that only a live, unexpired
// resolution of the exact version is reused: ended and lease-expired rows are
// misses, so the caller reads Vault again.
func TestVaultDBActiveDynamicIgnoresDeadRows(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x53)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	def := putDef(t, defs, owner, vaultDef("dynamic", "secret/data/dynamic", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	child := newChildID()
	future := time.Now().Add(time.Hour)
	want := values(map[string]string{"TOKEN": "dynamic-token-value"})
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", "token-value", future), "PutToken")

	live, err := st.PutDynamic(ctx, owner, child, def.ID, 1, "lease-live", future, want, []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic live")

	id, got, leaseID, ok, err := st.ActiveDynamic(ctx, child, def.ID, 1)
	c.Require().NoError(err, "ActiveDynamic")
	c.True(ok, "a live row is active")
	c.Eq(live, id, "the live row id")
	c.Eq("lease-live", leaseID, "the lease id")
	c.EqDeep(want, got, "the values round-trip through the seal")

	_, _, _, ok, err = st.ActiveDynamic(ctx, child, def.ID, 2)
	c.Require().NoError(err, "ActiveDynamic of another version")
	c.False(ok, "another version is a miss")

	expired, err := st.PutDynamic(ctx, owner, child, def.ID, 3, "lease-expired",
		time.Now().Add(-time.Minute), want, []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic expired lease")
	_, _, _, ok, err = st.ActiveDynamic(ctx, child, def.ID, 3)
	c.Require().NoError(err, "ActiveDynamic of an expired lease")
	c.False(ok, "an expired lease is a miss")
	c.NotEmpty(expired, "the row exists but is not active")

	ended, err := st.PutDynamic(ctx, owner, child, def.ID, 4, "lease-ended", future, want, []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic ended")
	c.Require().NoError(st.EndResolution(ctx, ended), "EndResolution")
	_, _, _, ok, err = st.ActiveDynamic(ctx, child, def.ID, 4)
	c.Require().NoError(err, "ActiveDynamic of an ended row")
	c.False(ok, "an ended resolution is a miss")
}

// TestVaultDBStaticDedupeByDigest pins that an identical static set is stored
// once and refreshes its last_resolved_at, while a rotated set is a new row.
func TestVaultDBStaticDedupeByDigest(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x54)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	def := putDef(t, defs, owner, vaultDef("static", "secret/data/static", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	first := values(map[string]string{"TOKEN": "static-token-value"})
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, first, []string{"OTHER"}), "first PutStatic")
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, first, []string{"TOKEN"}), "second PutStatic")

	liveStatic := func() int {
		var n int
		err := pool.QueryRow(ctx, `
			SELECT count(*) FROM conversations.vault_resolution
			WHERE owner = $1 AND child_id IS NULL AND ended_at IS NULL
			  AND definition_id = $2::uuid`, owner, def.ID).Scan(&n)
		c.Require().NoError(err, "count live static rows")
		return n
	}
	c.Eq(1, liveStatic(), "an identical set is stored once")

	var dedupedScrub []string
	err := pool.QueryRow(ctx, `
		SELECT scrub_fields FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`, owner, def.ID).Scan(&dedupedScrub)
	c.Require().NoError(err, "read deduplicated scrub_fields")
	c.EqDeep([]string{"OTHER", "TOKEN"}, dedupedScrub, "a deduplicated write unions scrub_fields")

	// A second identical read bumps the row's last_resolved_at, so an expiry
	// pass that runs afterwards no longer sees it as stale.
	_, err = pool.Exec(ctx, `
		UPDATE conversations.vault_resolution SET last_resolved_at = '2000-01-01T00:00:00Z'
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`, owner, def.ID)
	c.Require().NoError(err, "age the static row")
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, first, []string{"TOKEN"}), "re-read PutStatic")

	var refreshed bool
	err = pool.QueryRow(ctx, `
		SELECT last_resolved_at > '2020-01-01T00:00:00Z'
		FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`, owner, def.ID).Scan(&refreshed)
	c.Require().NoError(err, "read last_resolved_at")
	c.True(refreshed, "a deduplicated write bumps last_resolved_at")

	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 2,
		values(map[string]string{"TOKEN": "rotated-token-value"}), []string{"TOKEN"}), "rotated PutStatic")
	c.Eq(2, liveStatic(), "a rotated set is a second live row")
}

// TestVaultDBStaticScrubSetUnionsOnConflict pins that a deduplicated static
// write can only ADD to the scrub set. The values are identical by digest, so a
// field the definition no longer marks scrub:true is still reachable through the
// one live row and must stay scrubbed; replacing the set would be fail-open.
func TestVaultDBStaticScrubSetUnionsOnConflict(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x59)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	def := putDef(t, defs, owner, vaultDef("union", "secret/data/union", false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true},
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: true}))
	sealed := values(map[string]string{
		"PGPASSWORD": "static-password-value",
		"PGUSER":     "static-user-value",
	})
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, sealed, []string{"PGPASSWORD"}), "first PutStatic")
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, sealed, []string{"PGUSER"}), "second PutStatic")

	var n int
	err := pool.QueryRow(ctx, `
		SELECT count(*) FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND ended_at IS NULL
		  AND definition_id = $2::uuid`, owner, def.ID).Scan(&n)
	c.Require().NoError(err, "count live static rows")
	c.Eq(1, n, "the identical values keep one row")

	got, err := st.ScrubValues(ctx, owner)
	c.Require().NoError(err, "ScrubValues")
	byField := make(map[string]string, len(got))
	for _, v := range got {
		c.Eq("union", v.Name, "every value belongs to the one definition")
		byField[v.Field] = string(v.Value)
	}
	c.EqDeep(map[string]string{
		"PGPASSWORD": "static-password-value",
		"PGUSER":     "static-user-value",
	}, byField, "the union keeps both envs scrubbed on the one live row")
}

// TestVaultDBExpireStatic pins that expiry ends only stale static rows: a
// recent static row and a dynamic row both survive.
func TestVaultDBExpireStatic(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x55)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	oldDef := putDef(t, defs, owner, vaultDef("old", "secret/data/old", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	newDef := putDef(t, defs, owner, vaultDef("new", "secret/data/new", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	dynamicDef := putDef(t, defs, owner, vaultDef("dynamic", "secret/data/dynamic", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))

	c.Require().NoError(st.PutStatic(ctx, owner, oldDef.ID, 1,
		values(map[string]string{"TOKEN": "old-static-value"}), []string{"TOKEN"}), "PutStatic old")
	c.Require().NoError(st.PutStatic(ctx, owner, newDef.ID, 1,
		values(map[string]string{"TOKEN": "new-static-value"}), []string{"TOKEN"}), "PutStatic new")
	child := newChildID()
	future := time.Now().Add(time.Hour)
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", "token-value", future), "PutToken")
	dynamic, err := st.PutDynamic(ctx, owner, child, dynamicDef.ID, 1, "lease-1",
		future, values(map[string]string{"TOKEN": "dynamic-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic")

	// Age the old static row and the dynamic row, so the pass can only end
	// the static one.
	_, err = pool.Exec(ctx, `
		UPDATE conversations.vault_resolution SET last_resolved_at = '2000-01-01T00:00:00Z'
		WHERE id IN (
			SELECT id FROM conversations.vault_resolution
			WHERE owner = $1 AND (child_id IS NULL AND definition_id = $2::uuid OR child_id = $3))`,
		owner, oldDef.ID, child)
	c.Require().NoError(err, "age rows")

	ended, err := st.ExpireStatic(ctx, time.Now().Add(-24*time.Hour))
	c.Require().NoError(err, "ExpireStatic")
	c.Eq(int64(1), ended, "exactly the stale static row ends")

	rowEnded := func(id string) bool {
		var ended bool
		err := pool.QueryRow(ctx,
			`SELECT ended_at IS NOT NULL FROM conversations.vault_resolution WHERE id = $1::uuid`, id).
			Scan(&ended)
		c.Require().NoError(err, "read row %s", id)
		return ended
	}
	var oldID string
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT id::text FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`,
		owner, oldDef.ID).Scan(&oldID), "read the old static id")
	c.True(rowEnded(oldID), "the stale static row is ended")

	var newEnded bool
	err = pool.QueryRow(ctx, `
		SELECT ended_at IS NOT NULL FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`,
		owner, newDef.ID).Scan(&newEnded)
	c.Require().NoError(err, "read the new static row")
	c.False(newEnded, "a recent static row survives")
	c.False(rowEnded(dynamic), "a dynamic row is never expired by ExpireStatic")
}

// TestVaultDBScrubValues pins the scrub set: live static and dynamic values of
// the owner only, a tombstoned definition still included, a non-secret field
// excluded, an all-fields definition fully included, and an ended resolution
// gone.
func TestVaultDBScrubValues(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x56)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	alpha := putDef(t, defs, owner, vaultDef("alpha", "secret/data/alpha", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true},
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false}))
	c.Require().NoError(st.PutStatic(ctx, owner, alpha.ID, 1,
		values(map[string]string{"TOKEN": "alpha-static-value", "PGUSER": "bob"}), []string{"TOKEN"}), "PutStatic alpha")

	beta := putDef(t, defs, owner, vaultDef("beta", "secret/data/beta", false,
		secrets.Field{Key: "password", Env: "PASSWORD", Scrub: true}))
	c.Require().NoError(defs.DeleteDefinition(ctx, owner, "beta"), "DeleteDefinition beta")
	c.Require().NoError(st.PutStatic(ctx, owner, beta.ID, 1,
		values(map[string]string{"PASSWORD": "tombstoned-static-value"}), []string{"PASSWORD"}), "PutStatic beta")

	gamma := putDef(t, defs, owner, vaultDef("gamma", "secret/data/gamma", false,
		secrets.Field{Key: "api_key", Env: "API_KEY", Scrub: true}))
	child := newChildID()
	future := time.Now().Add(time.Hour)
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", "token-value", future), "PutToken")
	dynamic, err := st.PutDynamic(ctx, owner, child, gamma.ID, 1, "lease-1",
		future, values(map[string]string{"API_KEY": "gamma-dynamic-value"}), []string{"API_KEY"})
	c.Require().NoError(err, "PutDynamic gamma")

	delta := putDef(t, defs, owner, vaultDef("delta", "secret/data/delta", true))
	c.Require().NoError(st.PutStatic(ctx, owner, delta.ID, 1,
		values(map[string]string{"SECRET_DELTA_ANY_KEY": "all-fields-value"}), []string{"SECRET_DELTA_ANY_KEY"}), "PutStatic delta")

	foreignOwner := uniqueOwner(t, pool)
	foreign := putDef(t, defs, foreignOwner, vaultDef("foreign", "secret/data/foreign", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	c.Require().NoError(st.PutStatic(ctx, foreignOwner, foreign.ID, 1,
		values(map[string]string{"TOKEN": "foreign-token-value"}), []string{"TOKEN"}), "PutStatic foreign")

	collect := func() map[string]string {
		got, err := st.ScrubValues(ctx, owner)
		c.Require().NoError(err, "ScrubValues")
		out := make(map[string]string, len(got))
		for _, v := range got {
			out[v.Name+"/"+v.Field] = string(v.Value)
		}
		return out
	}

	got := collect()
	c.EqDeep(map[string]string{
		"alpha/TOKEN":                "alpha-static-value",
		"beta/PASSWORD":              "tombstoned-static-value",
		"gamma/API_KEY":              "gamma-dynamic-value",
		"delta/SECRET_DELTA_ANY_KEY": "all-fields-value",
	}, got, "live static and dynamic values of this owner, tombstoned definition included, non-secret excluded")

	c.Require().NoError(st.EndResolution(ctx, dynamic), "EndResolution")
	got = collect()
	_, present := got["gamma/API_KEY"]
	c.False(present, "an ended resolution leaves the scrub set")
	c.Eq("alpha-static-value", got["alpha/TOKEN"], "static values remain after an end")
	c.Eq(3, len(got), "only the ended resolution's value leaves the set")
}

// TestVaultDBScrubValuesSurviveDefinitionEdits pins that scrub membership is
// fixed at resolution time, not read from the current definition. A value
// sealed while its field was scrub:true stays in the scrub set after the field
// is made scrub:false and after it is removed, because dropping it would be
// fail-open. An env that was never in the set stays out.
func TestVaultDBScrubValuesSurviveDefinitionEdits(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x57)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	original := putDef(t, defs, owner, vaultDef("rotating", "secret/data/rotating", false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true},
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false}))
	child := newChildID()
	future := time.Now().Add(time.Hour)
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", "token-value", future), "PutToken")
	_, err := st.PutDynamic(ctx, owner, child, original.ID, original.Version, "lease-1", future,
		values(map[string]string{"PGPASSWORD": "dynamic-password-value", "PGUSER": "bob"}),
		[]string{"PGPASSWORD"})
	c.Require().NoError(err, "PutDynamic")

	collect := func() map[string]string {
		got, err := st.ScrubValues(ctx, owner)
		c.Require().NoError(err, "ScrubValues")
		out := make(map[string]string, len(got))
		for _, v := range got {
			out[v.Name+"/"+v.Field] = string(v.Value)
		}
		return out
	}

	got := collect()
	c.Eq("dynamic-password-value", got["rotating/PGPASSWORD"], "the value is scrubbed")
	_, present := got["rotating/PGUSER"]
	c.False(present, "an env absent from the resolution's scrub set stays out")

	// Flip the field to scrub:false. The live value must not leave the set.
	putDef(t, defs, owner, vaultDef("rotating", "secret/data/rotating", false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: false},
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false}))
	got = collect()
	c.Eq("dynamic-password-value", got["rotating/PGPASSWORD"],
		"a scrub:false edit cannot drop a still-live sealed value")

	// Remove the field altogether. The old value still reaches output, so it
	// must still be scrubbed.
	putDef(t, defs, owner, vaultDef("rotating", "secret/data/rotating", false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false}))
	got = collect()
	c.Eq("dynamic-password-value", got["rotating/PGPASSWORD"],
		"removing the field cannot drop a still-live sealed value")
}

// TestVaultDBPutDynamicRefusesAfterRevoke pins the resolve/revoke race: the
// insert locks the child's token row FOR SHARE, so a child whose token is
// revoked (or absent) cannot gain a live dynamic row, and a live resolve raced
// by a revoke still ends with the row.
func TestVaultDBPutDynamicRefusesAfterRevoke(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x58)
	st := vaultdb.New(pool, box)
	owner := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	def := putDef(t, defs, owner, vaultDef("dynamic", "secret/data/dynamic", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	child := newChildID()
	future := time.Now().Add(time.Hour)
	want := values(map[string]string{"TOKEN": "dynamic-token-value"})

	liveRows := func(childID string) int {
		var n int
		err := pool.QueryRow(ctx, `
			SELECT count(*) FROM conversations.vault_resolution
			WHERE child_id = $1 AND ended_at IS NULL`, childID).Scan(&n)
		c.Require().NoError(err, "count live rows for the child")
		return n
	}

	// No token row at all is refused before anything is written.
	_, err := st.PutDynamic(ctx, owner, child, def.ID, 1, "lease-0", future, want, []string{"TOKEN"})
	c.ErrorContains(err, "no live Vault token", "a child without a token is refused")
	c.Eq(0, liveRows(child), "a refused insert writes no row")

	// A revoked token is refused the same way, and the refusal never names the
	// token value.
	const tokenValue = "vault-token-secret-42"
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-1", tokenValue, future), "PutToken")
	c.Require().NoError(st.MarkTokenRevoked(ctx, child), "MarkTokenRevoked")
	_, err = st.PutDynamic(ctx, owner, child, def.ID, 1, "lease-1", future, want, []string{"TOKEN"})
	c.ErrorContains(err, "no live Vault token", "a revoked child is refused")
	c.False(strings.Contains(err.Error(), tokenValue), "the refusal carries no token")
	c.Eq(0, liveRows(child), "a refused insert after revoke writes no row")

	// A live token allows the insert, and a later revoke still ends it. The
	// revoked child above stays dead, so this half uses a fresh child.
	liveChild := newChildID()
	c.Require().NoError(st.PutToken(ctx, owner, liveChild, "accessor-2", "replacement-token", future), "PutToken for a fresh child")
	id, err := st.PutDynamic(ctx, owner, liveChild, def.ID, 1, "lease-2", future, want, []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic with a live token")
	c.Eq(1, liveRows(liveChild), "the live resolve writes its row")

	c.Require().NoError(st.MarkTokenRevoked(ctx, liveChild), "second MarkTokenRevoked")
	var (
		ended  bool
		sealed bool
	)
	err = pool.QueryRow(ctx, `
		SELECT ended_at IS NOT NULL, sealed IS NULL
		FROM conversations.vault_resolution WHERE id = $1::uuid`, id).Scan(&ended, &sealed)
	c.Require().NoError(err, "read the resolution")
	c.True(ended, "the revoke ends the live row")
	c.True(sealed, "the revoke nulls the live row's sealed bytes")
}

// TestVaultDBNilBox pins that a daemon without RAFIKI_SECRETS_KEY can neither
// seal nor open, and never falls back to plaintext.
func TestVaultDBNilBox(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := vaultdb.New(pool, nil)
	owner := uniqueOwner(t, pool)
	child := newChildID()
	expires := time.Now().Add(time.Hour)

	c.ErrorIs(st.PutToken(ctx, owner, child, "accessor", "token", expires), vaultdb.ErrNoKey, "PutToken")
	_, _, _, _, ok, err := st.Token(ctx, child)
	c.ErrorIs(err, vaultdb.ErrNoKey, "Token")
	c.False(ok, "no token without a key")
	c.ErrorIs(st.TouchToken(ctx, child, expires), vaultdb.ErrNoKey, "TouchToken")
	c.ErrorIs(st.MarkTokenRevoked(ctx, child), vaultdb.ErrNoKey, "MarkTokenRevoked")
	_, err = st.LiveTokens(ctx)
	c.ErrorIs(err, vaultdb.ErrNoKey, "LiveTokens")

	_, err = st.PutDynamic(ctx, owner, child, uuid.NewString(), 1, "lease", expires,
		values(map[string]string{"TOKEN": "value"}), []string{"TOKEN"})
	c.ErrorIs(err, vaultdb.ErrNoKey, "PutDynamic")
	_, _, _, ok, err = st.ActiveDynamic(ctx, child, uuid.NewString(), 1)
	c.ErrorIs(err, vaultdb.ErrNoKey, "ActiveDynamic")
	c.False(ok, "no active row without a key")
	c.ErrorIs(st.TouchLease(ctx, uuid.NewString(), expires), vaultdb.ErrNoKey, "TouchLease")
	c.ErrorIs(st.EndResolution(ctx, uuid.NewString()), vaultdb.ErrNoKey, "EndResolution")
	_, err = st.LiveLeases(ctx)
	c.ErrorIs(err, vaultdb.ErrNoKey, "LiveLeases")

	c.ErrorIs(st.PutStatic(ctx, owner, uuid.NewString(), 1,
		values(map[string]string{"TOKEN": "value"}), []string{"TOKEN"}), vaultdb.ErrNoKey, "PutStatic")
	_, err = st.ExpireStatic(ctx, time.Now())
	c.ErrorIs(err, vaultdb.ErrNoKey, "ExpireStatic")
	_, err = st.ScrubValues(ctx, owner)
	c.ErrorIs(err, vaultdb.ErrNoKey, "ScrubValues")
}

// TestVaultDBResolutionAADRejectsRowSubstitution pins the resolution ciphertext's
// associated data mutation-sensitively: a sealed set is bound to BOTH its owner
// and its row id, so a database-only copy onto another row fails authentication
// and never yields the donor's bytes. The two halves are shaped so dropping
// either component from resolutionAAD makes one of them pass.
func TestVaultDBResolutionAADRejectsRowSubstitution(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	box := newBox(t, 0x5a)
	st := vaultdb.New(pool, box)
	ownerA := uniqueOwner(t, pool)
	ownerB := uniqueOwner(t, pool)
	defs := secretsdb.New(pool, box)

	defA := putDef(t, defs, ownerA, vaultDef("donor", "secret/data/donor", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	defA2 := putDef(t, defs, ownerA, vaultDef("donor-copy", "secret/data/donor-copy", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	defB := putDef(t, defs, ownerB, vaultDef("recipient", "secret/data/recipient", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	childA := newChildID()
	childB := newChildID()
	future := time.Now().Add(time.Hour)
	c.Require().NoError(st.PutToken(ctx, ownerA, childA, "acc-a", "token-a", future), "PutToken A")
	c.Require().NoError(st.PutToken(ctx, ownerB, childB, "acc-b", "token-b", future), "PutToken B")

	donor, err := st.PutDynamic(ctx, ownerA, childA, defA.ID, 1, "lease-a", future,
		values(map[string]string{"TOKEN": "donor-secret-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic donor")
	sameOwner, err := st.PutDynamic(ctx, ownerA, childA, defA2.ID, 1, "lease-a2", future,
		values(map[string]string{"TOKEN": "copy-target-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic same-owner target")
	recipient, err := st.PutDynamic(ctx, ownerB, childB, defB.ID, 1, "lease-b", future,
		values(map[string]string{"TOKEN": "recipient-secret-value"}), []string{"TOKEN"})
	c.Require().NoError(err, "PutDynamic recipient")

	// The ID half: the donor's blob copied onto another row of the SAME owner.
	// With the id dropped from the AAD this opens and yields the donor value.
	_, err = pool.Exec(ctx, `
		UPDATE conversations.vault_resolution AS dst
		SET sealed = src.sealed, key_id = src.key_id
		FROM conversations.vault_resolution AS src
		WHERE dst.id = $1::uuid AND src.id = $2::uuid`, sameOwner, donor)
	c.Require().NoError(err, "copy the donor blob onto another row id")
	_, got, _, ok, err := st.ActiveDynamic(ctx, childA, defA2.ID, 1)
	c.False(ok, "a blob bound to another row id is not returned")
	c.ErrorIs(err, secretbox.ErrOpen, "the copied blob fails authentication")
	c.Nil(got, "no donor bytes are returned")

	// The untouched recipient row still opens, so the failure above is the
	// substitution and not a broken fixture.
	gotID, gotValues, _, ok, err := st.ActiveDynamic(ctx, childB, defB.ID, 1)
	c.Require().NoError(err, "ActiveDynamic recipient")
	c.True(ok, "the untouched recipient row is still active")
	c.Eq(recipient, gotID, "the recipient is the row written for it")
	c.Eq("recipient-secret-value", string(gotValues["TOKEN"]), "the recipient keeps its own value")

	// The OWNER half: a substitution that changes which owner the row belongs to,
	// keeping the id the blob was sealed under. With the owner dropped from the
	// AAD this opens and yields the donor value.
	_, err = pool.Exec(ctx,
		`UPDATE conversations.vault_resolution SET owner = $2 WHERE id = $1::uuid`, donor, ownerB)
	c.Require().NoError(err, "move the donor row onto another owner")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.vault_resolution WHERE id = $1::uuid`, donor)
	})
	_, got, _, ok, err = st.ActiveDynamic(ctx, childA, defA.ID, 1)
	c.False(ok, "a blob bound to another owner is not returned")
	c.ErrorIs(err, secretbox.ErrOpen, "the re-owned row fails authentication")
	c.Nil(got, "no donor bytes are returned")

	// ScrubValues reads the same ciphertext under the row's CURRENT owner, so it
	// must skip the unopenable row and report the failure rather than emit the
	// donor value.
	scrubbed, err := st.ScrubValues(ctx, ownerB)
	c.Require().Error(err, "the re-owned row cannot be opened into the scrub set")
	c.ErrorIs(err, secretbox.ErrOpen, "the scrub read reports the authentication failure")
	for _, v := range scrubbed {
		c.NotEq("donor-secret-value", string(v.Value), "the donor value never enters the scrub set")
	}
}
