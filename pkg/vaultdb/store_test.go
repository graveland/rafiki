// SPDX-License-Identifier: Apache-2.0

package vaultdb_test

import (
	"bytes"
	"context"
	"os"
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

	gotOwner, token, gotExpires, ok, err := st.Token(ctx, child)
	c.Require().NoError(err, "Token")
	c.True(ok, "a live token is returned")
	c.Eq(owner, gotOwner, "the stored owner")
	c.Eq("vault-token-value", token, "the token round-trips through the seal")
	c.True(gotExpires.Equal(expires), "the expiry round-trips: got %s want %s", gotExpires, expires)

	// A replaced token clears the earlier revocation.
	c.Require().NoError(st.MarkTokenRevoked(ctx, child), "MarkTokenRevoked")
	_, _, _, ok, err = st.Token(ctx, child)
	c.Require().NoError(err, "Token after revoke")
	c.False(ok, "a revoked token is not live")
	c.Require().NoError(st.PutToken(ctx, owner, child, "accessor-2", "replacement-token", expires), "PutToken replacement")
	_, token, _, ok, err = st.Token(ctx, child)
	c.Require().NoError(err, "Token after replacement")
	c.True(ok, "the replacement is live")
	c.Eq("replacement-token", token, "the replacement token")

	// An expired row is not live.
	expired := newChildID()
	c.Require().NoError(st.PutToken(ctx, owner, expired, "accessor-3", "expired-token", time.Now().Add(-time.Minute)), "PutToken expired")
	_, _, _, ok, err = st.Token(ctx, expired)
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

	_, _, _, ok, err = st.Token(ctx, other)
	c.True(ok == false, "a blob bound to another child id is not returned")
	c.ErrorIs(err, secretbox.ErrOpen, "the copied blob fails authentication")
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
		values(map[string]string{"TOKEN": "dynamic-alpha-value"}))
	c.Require().NoError(err, "PutDynamic alpha")
	second, err := st.PutDynamic(ctx, owner, child, beta.ID, 1, "lease-2", expires,
		values(map[string]string{"TOKEN": "dynamic-beta-value"}))
	c.Require().NoError(err, "PutDynamic beta")
	c.Require().NoError(st.PutStatic(ctx, owner, alpha.ID, 1,
		values(map[string]string{"TOKEN": "static-value"})), "PutStatic")

	c.Require().NoError(st.MarkTokenRevoked(ctx, child), "MarkTokenRevoked")

	_, _, _, ok, err := st.Token(ctx, child)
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

	live, err := st.PutDynamic(ctx, owner, child, def.ID, 1, "lease-live", future, want)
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
		time.Now().Add(-time.Minute), want)
	c.Require().NoError(err, "PutDynamic expired lease")
	_, _, _, ok, err = st.ActiveDynamic(ctx, child, def.ID, 3)
	c.Require().NoError(err, "ActiveDynamic of an expired lease")
	c.False(ok, "an expired lease is a miss")
	c.NotEmpty(expired, "the row exists but is not active")

	ended, err := st.PutDynamic(ctx, owner, child, def.ID, 4, "lease-ended", future, want)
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
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, first), "first PutStatic")
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, first), "second PutStatic")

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

	// A second identical read bumps the row's last_resolved_at, so an expiry
	// pass that runs afterwards no longer sees it as stale.
	_, err := pool.Exec(ctx, `
		UPDATE conversations.vault_resolution SET last_resolved_at = '2000-01-01T00:00:00Z'
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`, owner, def.ID)
	c.Require().NoError(err, "age the static row")
	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 1, first), "re-read PutStatic")

	var refreshed bool
	err = pool.QueryRow(ctx, `
		SELECT last_resolved_at > '2020-01-01T00:00:00Z'
		FROM conversations.vault_resolution
		WHERE owner = $1 AND child_id IS NULL AND definition_id = $2::uuid`, owner, def.ID).Scan(&refreshed)
	c.Require().NoError(err, "read last_resolved_at")
	c.True(refreshed, "a deduplicated write bumps last_resolved_at")

	c.Require().NoError(st.PutStatic(ctx, owner, def.ID, 2,
		values(map[string]string{"TOKEN": "rotated-token-value"})), "rotated PutStatic")
	c.Eq(2, liveStatic(), "a rotated set is a second live row")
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
		values(map[string]string{"TOKEN": "old-static-value"})), "PutStatic old")
	c.Require().NoError(st.PutStatic(ctx, owner, newDef.ID, 1,
		values(map[string]string{"TOKEN": "new-static-value"})), "PutStatic new")
	child := newChildID()
	dynamic, err := st.PutDynamic(ctx, owner, child, dynamicDef.ID, 1, "lease-1",
		time.Now().Add(time.Hour), values(map[string]string{"TOKEN": "dynamic-value"}))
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
		values(map[string]string{"TOKEN": "alpha-static-value", "PGUSER": "bob"})), "PutStatic alpha")

	beta := putDef(t, defs, owner, vaultDef("beta", "secret/data/beta", false,
		secrets.Field{Key: "password", Env: "PASSWORD", Scrub: true}))
	c.Require().NoError(defs.DeleteDefinition(ctx, owner, "beta"), "DeleteDefinition beta")
	c.Require().NoError(st.PutStatic(ctx, owner, beta.ID, 1,
		values(map[string]string{"PASSWORD": "tombstoned-static-value"})), "PutStatic beta")

	gamma := putDef(t, defs, owner, vaultDef("gamma", "secret/data/gamma", false,
		secrets.Field{Key: "api_key", Env: "API_KEY", Scrub: true}))
	child := newChildID()
	dynamic, err := st.PutDynamic(ctx, owner, child, gamma.ID, 1, "lease-1",
		time.Now().Add(time.Hour), values(map[string]string{"API_KEY": "gamma-dynamic-value"}))
	c.Require().NoError(err, "PutDynamic gamma")

	delta := putDef(t, defs, owner, vaultDef("delta", "secret/data/delta", true))
	c.Require().NoError(st.PutStatic(ctx, owner, delta.ID, 1,
		values(map[string]string{"SECRET_DELTA_ANY_KEY": "all-fields-value"})), "PutStatic delta")

	foreignOwner := uniqueOwner(t, pool)
	foreign := putDef(t, defs, foreignOwner, vaultDef("foreign", "secret/data/foreign", false,
		secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}))
	c.Require().NoError(st.PutStatic(ctx, foreignOwner, foreign.ID, 1,
		values(map[string]string{"TOKEN": "foreign-token-value"})), "PutStatic foreign")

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
	_, _, _, ok, err := st.Token(ctx, child)
	c.ErrorIs(err, vaultdb.ErrNoKey, "Token")
	c.False(ok, "no token without a key")
	c.ErrorIs(st.TouchToken(ctx, child, expires), vaultdb.ErrNoKey, "TouchToken")
	c.ErrorIs(st.MarkTokenRevoked(ctx, child), vaultdb.ErrNoKey, "MarkTokenRevoked")
	_, err = st.LiveTokens(ctx)
	c.ErrorIs(err, vaultdb.ErrNoKey, "LiveTokens")

	_, err = st.PutDynamic(ctx, owner, child, uuid.NewString(), 1, "lease", expires,
		values(map[string]string{"TOKEN": "value"}))
	c.ErrorIs(err, vaultdb.ErrNoKey, "PutDynamic")
	_, _, _, ok, err = st.ActiveDynamic(ctx, child, uuid.NewString(), 1)
	c.ErrorIs(err, vaultdb.ErrNoKey, "ActiveDynamic")
	c.False(ok, "no active row without a key")
	c.ErrorIs(st.TouchLease(ctx, uuid.NewString(), expires), vaultdb.ErrNoKey, "TouchLease")
	c.ErrorIs(st.EndResolution(ctx, uuid.NewString()), vaultdb.ErrNoKey, "EndResolution")
	_, err = st.LiveLeases(ctx)
	c.ErrorIs(err, vaultdb.ErrNoKey, "LiveLeases")

	c.ErrorIs(st.PutStatic(ctx, owner, uuid.NewString(), 1,
		values(map[string]string{"TOKEN": "value"})), vaultdb.ErrNoKey, "PutStatic")
	_, err = st.ExpireStatic(ctx, time.Now())
	c.ErrorIs(err, vaultdb.ErrNoKey, "ExpireStatic")
	_, err = st.ScrubValues(ctx, owner)
	c.ErrorIs(err, vaultdb.ErrNoKey, "ScrubValues")
}
