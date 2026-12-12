// SPDX-License-Identifier: Apache-2.0

package secretsdb

import (
	"bytes"
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// The store tests need a real Postgres. They use the SHARED test database,
// which is not reset between runs and is used by the whole suite: every test
// creates its own unique owner id and deletes what it inserted, so nothing
// asserts a global row count.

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

// uniqueOwner returns an owner id no other test uses and removes every row the
// test created for it.
func uniqueOwner(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	owner := "test-" + uuid.NewString()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `
			DELETE FROM conversations.secret_value
			WHERE definition_id IN (
				SELECT id FROM conversations.secret_definition WHERE owner = $1)`, owner)
		_, _ = pool.Exec(ctx,
			`DELETE FROM conversations.secret_definition WHERE owner = $1`, owner)
	})
	return owner
}

func rafikiDef(owner, name string, fields ...secrets.Field) secrets.Definition {
	return secrets.Definition{
		Owner: owner, Name: name, Description: "test definition",
		Source: secrets.SourceRafiki, Fields: fields,
	}
}

func tokenField() secrets.Field {
	return secrets.Field{Key: "token", Env: "TOKEN", Scrub: true}
}

func TestSecretsDBRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x11))
	owner := uniqueOwner(t, pool)

	stored, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "PutDefinition")
	c.NotEmpty(stored.ID, "a new definition gets an id")
	c.Eq(owner, stored.Owner, "the stored owner")
	c.Eq(int64(1), stored.Version, "a new definition starts at version 1")

	live, err := st.GetLive(ctx, owner, "github")
	c.Require().NoError(err, "GetLive")
	c.EqDeep(stored, live, "the stored definition round-trips")

	defs, err := st.ListDefinitions(ctx, owner)
	c.Require().NoError(err, "ListDefinitions")
	c.Len(defs, 1, "one live definition")
	c.Eq("github", defs[0].Name, "listed by name")

	value := []byte("ghp_1234567890")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", value), "PutValue")

	values, err := st.Values(ctx, owner, live)
	c.Require().NoError(err, "Values")
	c.Len(values, 1, "one env value")
	c.Eq(string(value), string(values["TOKEN"]), "the plaintext round-trips through the seal")

	live, err = st.GetLive(ctx, owner, "github")
	c.Require().NoError(err, "GetLive after PutValue")
	c.Eq(int64(2), live.Version, "PutValue bumps the definition version")

	byID, deleted, err := st.GetByID(ctx, live.ID)
	c.Require().NoError(err, "GetByID")
	c.False(deleted, "a live definition is not deleted")
	c.EqDeep(live, byID, "GetByID returns the same definition")
}

func TestSecretsDBVersionBumpsOnEdit(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x22))
	owner := uniqueOwner(t, pool)

	first, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "first PutDefinition")

	edited := rafikiDef(owner, "github", secrets.Field{Key: "token", Env: "GITHUB_TOKEN", Scrub: true})
	edited.Description = "edited description"
	second, err := st.PutDefinition(ctx, owner, edited)
	c.Require().NoError(err, "edit PutDefinition")
	c.Eq(first.ID, second.ID, "the id is stable across edits")
	c.Eq(int64(2), second.Version, "an edit bumps the version")
	c.Eq("edited description", second.Description, "the edit is stored")
	c.Eq("GITHUB_TOKEN", second.Fields[0].Env, "the edited field mapping is stored")

	// The edit does not seal anything, so Values now names the new env but has
	// no value yet.
	_, err = st.Values(ctx, owner, second)
	c.ErrorIs(err, ErrMissingValue, "a field added by the edit has no value yet")
}

func TestSecretsDBRecreateDeletedName(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x33))
	owner := uniqueOwner(t, pool)

	first, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "first PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", []byte("first-secret")), "PutValue")
	c.Require().NoError(st.DeleteDefinition(ctx, owner, "github"), "DeleteDefinition")

	_, err = st.GetLive(ctx, owner, "github")
	c.ErrorIs(err, ErrNotFound, "a deleted name is not live")

	byID, deleted, err := st.GetByID(ctx, first.ID)
	c.Require().NoError(err, "GetByID of a tombstoned row")
	c.True(deleted, "GetByID reports the tombstone")
	c.Eq("github", byID.Name, "the tombstone keeps the definition")

	second, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "re-create the name")
	c.NotEq(first.ID, second.ID, "re-creating allocates a new id")
	c.Eq(int64(1), second.Version, "re-creating starts a new version history")

	_, err = st.Values(ctx, owner, second)
	c.ErrorIs(err, ErrMissingValue, "the old sealed value did not follow the new definition")
}

func TestSecretsDBSourceChangeDeletesValues(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x44))
	owner := uniqueOwner(t, pool)

	def, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", []byte("sealed-value-1")), "PutValue")

	vault := secrets.Definition{
		Owner: owner, Name: "github", Description: "moved to vault",
		Source: secrets.SourceVault, Path: "secret/data/u/github", AllFields: true,
	}
	moved, err := st.PutDefinition(ctx, owner, vault)
	c.Require().NoError(err, "move the definition to vault")
	c.Eq(int64(3), moved.Version, "PutValue then the source change bumped the version twice")
	c.Eq(secrets.SourceVault, moved.Source, "the source is vault")

	var count int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.secret_value WHERE definition_id = $1::uuid`,
		def.ID).Scan(&count), "count sealed values")
	c.Eq(0, count, "the source change deleted the sealed values")

	err = st.PutValue(ctx, owner, "github", "token", []byte("sealed-value-2"))
	c.ErrorIs(err, ErrNotSealed, "a vault definition takes no sealed value")

	scrub, err := st.OwnerSealedValues(ctx, owner)
	c.Require().NoError(err, "OwnerSealedValues")
	c.Len(scrub, 0, "the deleted value is not in the scrub set")
}

func TestSecretsDBAADBindsOwnerAndDefinition(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x55))
	owner := uniqueOwner(t, pool)

	a, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "alpha", tokenField()))
	c.Require().NoError(err, "PutDefinition alpha")
	b, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "beta", tokenField()))
	c.Require().NoError(err, "PutDefinition beta")
	c.Require().NoError(st.PutValue(ctx, owner, "alpha", "token", []byte("alpha-secret")), "PutValue alpha")

	// Move alpha's ciphertext onto beta's id. The AAD binds definition_id, so
	// it must not open as beta's value.
	_, err = pool.Exec(ctx,
		`UPDATE conversations.secret_value SET definition_id = $1::uuid WHERE definition_id = $2::uuid`,
		b.ID, a.ID)
	c.Require().NoError(err, "copy the value row to the other definition")

	values, err := st.Values(ctx, owner, b)
	c.ErrorIs(err, secretbox.ErrOpen, "a value copied to another definition fails to open")
	c.Empty(values, "nothing is returned for a failed open")

	// The owner is bound too: the same row under another owner fails to open.
	other := "test-" + uuid.NewString()
	values, err = st.Values(ctx, other, b)
	c.ErrorIs(err, secretbox.ErrOpen, "a value opened under another owner fails")
	c.Empty(values, "nothing is returned for a wrong owner")
}

func TestSecretsDBNilBox(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, nil)
	owner := uniqueOwner(t, pool)

	// Definition CRUD works without a key.
	def, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "PutDefinition without a key")
	_, err = st.GetLive(ctx, owner, "github")
	c.Require().NoError(err, "GetLive without a key")

	c.ErrorIs(st.PutValue(ctx, owner, "github", "token", []byte("sealed-value")), ErrNoKey,
		"PutValue without a key")
	_, err = st.Values(ctx, owner, def)
	c.ErrorIs(err, ErrNoKey, "Values without a key")
	_, err = st.OwnerSealedValues(ctx, owner)
	c.ErrorIs(err, ErrNoKey, "OwnerSealedValues without a key")
}

func TestSecretsDBOwnerSealedValues(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x66))
	owner := uniqueOwner(t, pool)

	_, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github",
		tokenField(),
		secrets.Field{Key: "username", Env: "GH_USER", Scrub: false}))
	c.Require().NoError(err, "PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", []byte("ghp_scrub_me")), "PutValue token")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "username", []byte("u")), "PutValue username")

	_, err = st.PutDefinition(ctx, owner, rafikiDef(owner, "deleted-one", tokenField()))
	c.Require().NoError(err, "PutDefinition deleted-one")
	c.Require().NoError(st.PutValue(ctx, owner, "deleted-one", "token", []byte("delete-me")), "PutValue deleted-one")
	c.Require().NoError(st.DeleteDefinition(ctx, owner, "deleted-one"), "DeleteDefinition")

	// A vault definition has no sealed values; add one so the query has a live
	// definition row with none.
	_, err = st.PutDefinition(ctx, owner, secrets.Definition{
		Owner: owner, Name: "vaulty", Source: secrets.SourceVault, Path: "secret/data/x",
	})
	c.Require().NoError(err, "PutDefinition vaulty")

	scrub, err := st.OwnerSealedValues(ctx, owner)
	c.Require().NoError(err, "OwnerSealedValues")
	c.Len(scrub, 1, "only github.token is a live scrubbed value")
	c.Eq("github", scrub[0].Name, "the definition is named")
	c.Eq("token", scrub[0].Field, "the field is named")
	c.Eq("ghp_scrub_me", string(scrub[0].Value), "the plaintext is returned to the in-process caller")

	viaSource, err := st.ScrubValues(ctx, owner)
	c.Require().NoError(err, "ScrubValues")
	c.EqDeep(scrub, viaSource, "ScrubValues delegates to OwnerSealedValues")
}

func TestSecretsDBValidationRefusals(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x77))
	owner := uniqueOwner(t, pool)

	_, err := st.PutDefinition(ctx, owner, secrets.Definition{
		Owner: owner, Name: "GitHub", Source: secrets.SourceRafiki,
		Fields: []secrets.Field{tokenField()},
	})
	c.Error(err, "an invalid name is refused")

	_, err = st.PutDefinition(ctx, owner, secrets.Definition{
		Owner: owner, Name: "github", Source: secrets.SourceRafiki,
		Description: "two\nlines", Fields: []secrets.Field{tokenField()},
	})
	c.Error(err, "a description with control characters is refused")

	_, err = st.PutDefinition(ctx, owner, secrets.Definition{
		Owner: owner, Name: "github", Source: secrets.SourceRafiki,
	})
	c.Error(err, "a rafiki definition without fields is refused")

	_, err = st.PutDefinition(ctx, "", rafikiDef("", "github", tokenField()))
	c.Error(err, "an empty owner is refused")

	c.Require().NoError(func() error {
		_, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
		return err
	}(), "PutDefinition for the value checks")

	err = st.PutValue(ctx, owner, "github", "token", []byte("short"))
	c.Error(err, "a short scrubbed value is refused")

	err = st.PutValue(ctx, owner, "github", "nope", []byte("long-enough-value"))
	c.ErrorContains(err, "no field", "an unknown field is refused")

	c.ErrorIs(st.DeleteDefinition(ctx, owner, "does-not-exist"), ErrNotFound, "delete of an unknown name")
	_, err = st.GetLive(ctx, owner, "does-not-exist")
	c.ErrorIs(err, ErrNotFound, "get of an unknown name")
	c.ErrorIs(st.PutValue(ctx, owner, "does-not-exist", "token", []byte("long-enough-value")), ErrNotFound,
		"put value on an unknown definition")

	// The refused writes above created nothing; the one valid definition is
	// still there.
	_, err = st.GetLive(ctx, owner, "github")
	c.NoError(err, "the valid definition survives the refused writes")
}

// TestSecretsDBValuesNamesEveryMissingField pins that a definition whose values
// are incomplete fails loudly, naming the field, rather than returning an
// empty env var.
func TestSecretsDBValuesNamesEveryMissingField(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x88))
	owner := uniqueOwner(t, pool)

	def, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github",
		tokenField(),
		secrets.Field{Key: "other", Env: "OTHER", Scrub: true}))
	c.Require().NoError(err, "PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", []byte("present-value")), "PutValue")

	_, err = st.Values(ctx, owner, def)
	c.ErrorIs(err, ErrMissingValue, "the missing field is an error")
	c.StrContains(err.Error(), "other", "the missing field is named")
}

// TestSecretsDBOwnerSealedValuesKeepsDecryptableValues pins the partial-result
// contract: one corrupt row does not hide the owner's other values, and the
// caller still receives a non-nil error naming the row that failed.
func TestSecretsDBOwnerSealedValuesKeepsDecryptableValues(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x99))
	owner := uniqueOwner(t, pool)

	def, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github",
		tokenField(),
		secrets.Field{Key: "other", Env: "OTHER", Scrub: true}))
	c.Require().NoError(err, "PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", []byte("good-value")), "PutValue token")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "other", []byte("bad-value!")), "PutValue other")

	// Keep the key id but destroy the ciphertext, so the row is sealed under a
	// key this box knows and still fails authentication.
	_, err = pool.Exec(ctx, `
		UPDATE conversations.secret_value SET sealed = $1
		WHERE definition_id = $2::uuid AND field = 'other'`, []byte("not-a-ciphertext"), def.ID)
	c.Require().NoError(err, "corrupt one row")

	values, err := st.OwnerSealedValues(ctx, owner)
	c.Error(err, "a corrupt row leaves the call in error")
	c.ErrorIs(err, secretbox.ErrOpen, "the failure names the underlying decrypt error")
	c.StrContains(err.Error(), "other", "the failing field is named")
	c.StrContains(err.Error(), "github", "the failing definition is named")
	c.Len(values, 1, "the decryptable value is still returned")
	c.Eq("token", values[0].Field, "the surviving value is the good one")
	c.Eq("good-value", string(values[0].Value), "the surviving plaintext")
}

// TestSecretsDBEditPrunesRemovedFields pins that an edit removing or renaming a
// field deletes its sealed value in the same transaction, so adding the key
// back cannot resurrect the old plaintext under the same id and AAD.
func TestSecretsDBEditPrunesRemovedFields(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0xAA))
	owner := uniqueOwner(t, pool)

	def, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github",
		tokenField(),
		secrets.Field{Key: "other", Env: "OTHER", Scrub: true}))
	c.Require().NoError(err, "PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "token", []byte("token-value")), "PutValue token")
	c.Require().NoError(st.PutValue(ctx, owner, "github", "other", []byte("other-value")), "PutValue other")

	_, err = st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "edit removing other")

	var count int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.secret_value WHERE definition_id = $1::uuid`,
		def.ID).Scan(&count), "count sealed values after the removal")
	c.Eq(1, count, "the removed field's value is deleted")

	// Adding the key back must not bring the old plaintext back.
	readded, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "github",
		tokenField(),
		secrets.Field{Key: "other", Env: "OTHER", Scrub: true}))
	c.Require().NoError(err, "re-add other")
	_, err = st.Values(ctx, owner, readded)
	c.ErrorIs(err, ErrMissingValue, "the re-added field has no value")
	c.StrContains(err.Error(), "other", "the re-added field is the missing one")

	// A rename is a removal plus an addition.
	_, err = st.PutDefinition(ctx, owner, rafikiDef(owner, "github",
		secrets.Field{Key: "auth", Env: "AUTH", Scrub: true}))
	c.Require().NoError(err, "rename token to auth")
	var tokenRows int
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT count(*) FROM conversations.secret_value
		WHERE definition_id = $1::uuid AND field = 'token'`, def.ID).Scan(&tokenRows),
		"count the renamed field's rows")
	c.Eq(0, tokenRows, "the renamed field's value is deleted")
}

// TestSecretsDBScrubFlipChecksStoredLength pins that an edit cannot turn a
// short non-secret field into a scrubbed one: the stored plaintext is opened,
// checked, and the edit refused naming the field.
func TestSecretsDBScrubFlipChecksStoredLength(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0xBB))
	owner := uniqueOwner(t, pool)

	user := secrets.Field{Key: "username", Env: "PGUSER", Scrub: false}
	_, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "db", user))
	c.Require().NoError(err, "PutDefinition")
	c.Require().NoError(st.PutValue(ctx, owner, "db", "username", []byte("u")),
		"a short non-secret value is allowed")

	_, err = st.PutDefinition(ctx, owner, rafikiDef(owner, "db",
		secrets.Field{Key: "username", Env: "PGUSER", Scrub: true}))
	c.Error(err, "flipping a short stored value to scrub:true is refused")
	c.StrContains(err.Error(), "username", "the field is named")
	c.StrContains(err.Error(), "at least 8", "the length rule is named")

	live, err := st.GetLive(ctx, owner, "db")
	c.Require().NoError(err, "GetLive after the refused edit")
	c.Eq(int64(2), live.Version, "the refused edit changed nothing (PutValue made it 2)")
	c.False(live.Fields[0].Scrub, "the field is still scrub:false")

	// A long enough value can be flipped: the check runs against the stored
	// plaintext, not against the lack of a new one.
	c.Require().NoError(st.PutValue(ctx, owner, "db", "username", []byte("long-enough")),
		"replace the value")
	flipped, err := st.PutDefinition(ctx, owner, rafikiDef(owner, "db",
		secrets.Field{Key: "username", Env: "PGUSER", Scrub: true}))
	c.Require().NoError(err, "flipping a long enough stored value")
	c.True(flipped.Fields[0].Scrub, "the field is scrubbed after the flip")
	c.Eq(int64(4), flipped.Version, "PutValue bumped again, then the flip")
}

// TestSecretsDBPutDefinitionIfAbsent pins the import path's write: a second
// insert for a live name creates nothing and answers the stored row, exactly
// one of two concurrent inserts creates, and an existing definition is never
// overwritten whatever its source.
func TestSecretsDBPutDefinitionIfAbsent(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0xCC))
	owner := uniqueOwner(t, pool)

	vaultDef := func(name string) secrets.Definition {
		return secrets.Definition{
			Name: name, Description: "imported", Source: secrets.SourceVault,
			Path: "secret/data/team/" + name, AllFields: true,
		}
	}

	first, created, err := st.PutDefinitionIfAbsent(ctx, owner, vaultDef("db"))
	c.Require().NoError(err, "first PutDefinitionIfAbsent")
	c.True(created, "the first insert creates the definition")
	c.Eq("db", first.Name, "the created row is the definition")
	c.Eq(int64(1), first.Version, "a new definition starts at version 1")

	// Two concurrent writers of one name: exactly one creates, and both answers
	// name the same row.
	type result struct {
		created bool
		id      string
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			d, made, err := st.PutDefinitionIfAbsent(ctx, owner, vaultDef("race"))
			results <- result{created: made, id: d.ID, err: err}
		}()
	}
	close(start)
	createdCount := 0
	var ids []string
	for i := 0; i < 2; i++ {
		r := <-results
		c.NoError(r.err, "concurrent PutDefinitionIfAbsent")
		if r.created {
			createdCount++
		}
		c.NotEq("", r.id, "a losing insert answers the stored row")
		ids = append(ids, r.id)
	}
	c.Eq(1, createdCount, "exactly one concurrent insert creates the definition")
	c.Eq(ids[0], ids[1], "both answers name the same row")

	// An existing rafiki-source definition keeps its source, fields and version:
	// the import is a create, never a rewrite.
	_, err = st.PutDefinition(ctx, owner, rafikiDef(owner, "github", tokenField()))
	c.Require().NoError(err, "seed a rafiki definition")
	before, err := st.GetLive(ctx, owner, "github")
	c.Require().NoError(err, "GetLive before the import")

	row, created, err := st.PutDefinitionIfAbsent(ctx, owner, vaultDef("github"))
	c.NoError(err, "PutDefinitionIfAbsent over an existing name")
	c.False(created, "a live name is not created")
	c.Eq(before.ID, row.ID, "the stored row is answered")
	c.Eq(secrets.SourceRafiki, row.Source, "the rafiki source is kept")
	c.Eq(before.Version, row.Version, "the version is kept")

	after, err := st.GetLive(ctx, owner, "github")
	c.Require().NoError(err, "GetLive after the refused create")
	c.Eq(secrets.SourceRafiki, after.Source, "a vault definition did not overwrite it")
	c.Eq(before.Version, after.Version, "the definition was not rewritten")
	c.EqDeep(before.Fields, after.Fields, "the field mapping is kept")
}

// TestSecretsDBListVaultDefinitions: the daemon's sweep read returns every
// owner's live vault definitions, carrying their owner, and never a sealed one
// or a tombstoned one. The shared database has other tests' rows in it, so the
// assertions are about this test's owners only.
func TestSecretsDBListVaultDefinitions(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	st := New(pool, newBox(t, 0x41))
	ctx := context.Background()
	a, b := uniqueOwner(t, pool), uniqueOwner(t, pool)

	vaultDef := func(name string) secrets.Definition {
		return secrets.Definition{Name: name, Source: secrets.SourceVault, Path: "secret/data/" + name, AllFields: true}
	}
	for owner, d := range map[string]secrets.Definition{
		a: vaultDef("live-a"),
		b: vaultDef("live-b"),
	} {
		_, err := st.PutDefinition(ctx, owner, d)
		c.NoError(err, "put %s", d.Name)
	}
	_, err := st.PutDefinition(ctx, a, rafikiDef(a, "sealed", tokenField()))
	c.NoError(err, "put sealed")
	_, err = st.PutDefinition(ctx, a, vaultDef("gone"))
	c.NoError(err, "put gone")
	c.NoError(st.DeleteDefinition(ctx, a, "gone"), "tombstone gone")

	defs, err := st.ListVaultDefinitions(ctx)
	c.NoError(err, "ListVaultDefinitions")
	got := map[string]string{}
	for _, d := range defs {
		if d.Owner == a || d.Owner == b {
			got[d.Name] = d.Owner
		}
	}
	c.EqDeep(map[string]string{"live-a": a, "live-b": b}, got, "only live vault definitions, each with its owner")
}
