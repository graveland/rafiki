// SPDX-License-Identifier: Apache-2.0

package providerkeysdb

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/store"
)

// The store tests need a real Postgres. They use the SHARED test database,
// which is not reset between runs and is used by the whole suite: every test
// creates its own unique owner id (a real conversations.users row, because
// provider_key.owner_user_id is a foreign key) and deletes what it inserted, so
// nothing asserts a global row count.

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

// newOwner creates a real conversations.users row (provider_key.owner_user_id
// is a foreign key to it) and removes every row the test created for it.
func newOwner(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	c := assert.NewAborting(t)
	id := uuid.NewString()
	username := "pk-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err := pool.Exec(context.Background(), `
		INSERT INTO conversations.users (id, username, token_sha256)
		VALUES ($1::uuid, $2, $3)`, id, username, username)
	c.NoError(err, "insert user %s", username)
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx,
			`DELETE FROM conversations.provider_key_block WHERE owner_user_id = $1::uuid`, id)
		_, _ = pool.Exec(ctx,
			`DELETE FROM conversations.provider_key WHERE owner_user_id = $1::uuid`, id)
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.users WHERE id = $1::uuid`, id)
	})
	return id
}

const (
	testProvider = "openrouter"
	testValue    = "sk-or-v1-1234567890"
)

func putKey(t *testing.T, st *Store, owner, provider, name, value string, makeDefault bool) providerkeys.Row {
	t.Helper()
	row, err := st.Put(context.Background(), owner, provider, name, value, makeDefault)
	assert.NewAborting(t).Require().NoError(err, "Put %s/%s", provider, name)
	return row
}

func rowsByName(t *testing.T, st *Store, owner string) map[string]providerkeys.Row {
	t.Helper()
	rows, err := st.List(context.Background(), owner)
	assert.NewAborting(t).Require().NoError(err, "List")
	out := make(map[string]providerkeys.Row, len(rows))
	for _, r := range rows {
		out[r.Name] = r
	}
	return out
}

func blockCount(t *testing.T, pool *pgxpool.Pool, owner string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM conversations.provider_key_block WHERE owner_user_id = $1::uuid`,
		owner).Scan(&n)
	assert.NewAborting(t).Require().NoError(err, "count key blocks")
	return n
}

func TestPutListOpenRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x11))
	owner := newOwner(t, pool)

	row := putKey(t, st, owner, testProvider, "acme", testValue, false)
	c.Eq(testProvider, row.Provider, "the provider")
	c.Eq("acme", row.Name, "the name")
	c.Eq("7890", row.Hint, "the hint is the last four characters")
	c.True(row.Default, "the first key for a provider is the default")
	c.Eq(int64(1), row.Version, "a new key starts at version 1")
	c.False(row.CreatedAt.IsZero(), "created_at is set")
	c.False(row.UpdatedAt.IsZero(), "updated_at is set")

	rows, err := st.List(ctx, owner)
	c.Require().NoError(err, "List")
	c.Len(rows, 1, "one stored key")
	c.EqDeep(row, rows[0], "List returns the same row Put returned")

	value, version, err := st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.Require().NoError(err, "Open")
	c.Eq(testValue, value, "the value round-trips")
	c.Eq(int64(1), version, "the version")

	// A second key does not displace the default; rotating a value bumps the
	// version and leaves the created_at alone.
	second := putKey(t, st, owner, testProvider, "be", "sk-or-v1-be-12345678", false)
	c.False(second.Default, "a later key is not the default")
	c.Len(rowsByName(t, st, owner), 2, "two keys")

	updated := putKey(t, st, owner, testProvider, "acme", "sk-or-v1-rotated-9999", false)
	c.Eq(int64(2), updated.Version, "a rotation bumps the version")
	c.Eq("9999", updated.Hint, "the hint follows the new value")
	c.True(updated.Default, "a rotation keeps a default key the default")
	c.Eq(row.CreatedAt, updated.CreatedAt, "created_at does not move")

	value, version, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.Require().NoError(err, "Open after rotation")
	c.Eq("sk-or-v1-rotated-9999", value, "the new value is stored")
	c.Eq(int64(2), version, "the version from Open")
}

func TestPutTrimsOneTrailingNewline(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x12))
	owner := newOwner(t, pool)

	putKey(t, st, owner, testProvider, "lf", testValue+"\n", false)
	got, _, err := st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "lf"})
	c.Require().NoError(err, "Open after a trailing LF")
	c.Eq(testValue, got, "one trailing newline is trimmed")

	putKey(t, st, owner, testProvider, "crlf", testValue+"\r\n", false)
	got, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "crlf"})
	c.Require().NoError(err, "Open after a trailing CRLF")
	c.Eq(testValue, got, "one trailing CRLF is trimmed")

	_, err = st.Put(ctx, owner, testProvider, "two", testValue+"\n\n", false)
	c.Error(err, "only one trailing newline is trimmed; the next is a control character")

	_, err = st.Put(ctx, owner, testProvider, "cr", testValue+"\r\n\r\n", false)
	c.Error(err, "a second CRLF is not trimmed")
}

func TestPutRefusesABadValueWithoutQuotingIt(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x13))
	owner := newOwner(t, pool)

	bad := []string{
		"",
		"abc1234",
		"short",
		"sk-or v1 1234567",
		"sk-or\tv1-123456",
		"sk-or-v1\n123456",
		"sk-or-v1\x001234",
		"sk-or-v1\x7f1234",
	}
	for i, value := range bad {
		name := "bad" + string(rune('a'+i))
		_, err := st.Put(ctx, owner, testProvider, name, value, false)
		c.Error(err, "value %d must be refused", i)
		c.ErrorIs(err, providerkeys.ErrProviderKeyInvalid, "value %d must be a typed invalid-value error", i)
		if err != nil && value != "" {
			c.NotStrContains(err.Error(), value, "the error must not quote the value")
		}
	}
	c.Len(rowsByName(t, st, owner), 0, "no refused value is stored")

	row, err := st.Put(ctx, owner, testProvider, "shortest", "12345678", false)
	c.NoError(err, "eight bytes is the floor")
	c.Eq("", row.Hint, "an eight-character value has no hint")
}

func TestPutAndOpenWithoutABox(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	owner := newOwner(t, pool)

	_, err := New(pool, nil).Put(ctx, owner, testProvider, "acme", testValue, false)
	c.ErrorIs(err, ErrNoSecretsKey, "Put without RAFIKI_SECRETS_KEY")
	c.ErrorIs(err, providerkeys.ErrProviderKeyNoKey, "Put returns the domain no-key sentinel")

	putKey(t, New(pool, newBox(t, 0x14)), owner, testProvider, "acme", testValue, false)

	boxless := New(pool, nil)
	rows, err := boxless.List(ctx, owner)
	c.Require().NoError(err, "List works without a box")
	c.Len(rows, 1, "the row is listed")

	_, _, err = boxless.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.ErrorIs(err, ErrNoSecretsKey, "Open without RAFIKI_SECRETS_KEY")
	c.ErrorIs(err, providerkeys.ErrProviderKeyNoKey, "Open returns the domain no-key sentinel")

	_, err = boxless.OpenAll(ctx, owner)
	c.ErrorIs(err, ErrNoSecretsKey, "OpenAll without RAFIKI_SECRETS_KEY")
	c.ErrorIs(err, providerkeys.ErrProviderKeyNoKey, "OpenAll returns the domain no-key sentinel")
}

func TestPutRefusesInvalidInput(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x15))
	owner := newOwner(t, pool)

	_, err := st.Put(ctx, "", testProvider, "acme", testValue, false)
	c.Error(err, "empty owner")

	_, err = st.Put(ctx, owner, "", "acme", testValue, false)
	c.Error(err, "empty provider")
	c.ErrorIs(err, providerkeys.ErrProviderKeyInvalid, "empty provider is a typed invalid input error")

	_, err = st.Put(ctx, owner, testProvider, providerkeys.Central, testValue, false)
	c.Error(err, "central is not a storable key name")
	c.ErrorIs(err, providerkeys.ErrProviderKeyInvalid, "a reserved name is a typed invalid input error")

	_, err = st.Put(ctx, owner, testProvider, "ACME", testValue, false)
	c.Error(err, "an invalid name is refused")
	c.ErrorIs(err, providerkeys.ErrProviderKeyInvalid, "an invalid name is a typed invalid input error")

	c.Len(rowsByName(t, st, owner), 0, "nothing was stored")
}

func TestOpenMissingKeyIsMissingError(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x16))
	owner := newOwner(t, pool)

	value, version, err := st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "ghost"})
	c.Eq("", value, "no value on a missing key")
	c.Eq(int64(0), version, "no version on a missing key")
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "Open returns *providerkeys.MissingError")
	c.Eq(testProvider, missing.Provider, "the provider")
	c.Eq("ghost", missing.Name, "the name")
	c.Eq(`provider key "ghost" for openrouter does not exist; add it or change this agent's key`,
		missing.Error(), "the missing-key text")

	_, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: providerkeys.Central})
	c.Error(err, "the central key is not stored here")
	var notMissing *providerkeys.MissingError
	c.False(errors.As(err, &notMissing), "central is not reported as an addable missing key")

	_, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider})
	c.Error(err, "a reference without a name is invalid")
	_, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Name: "acme"})
	c.Error(err, "a reference without a provider is invalid")
	_, _, err = st.Open(ctx, providerkeys.Ref{Provider: testProvider, Name: "acme"})
	c.Error(err, "a named key needs an owner")
}

func TestCopiedRowFailsToOpen(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x17))
	owner := newOwner(t, pool)
	other := newOwner(t, pool)

	putKey(t, st, owner, testProvider, "acme", testValue, false)

	// Copy the ciphertext to another owner, another provider and another name.
	// Each is a different associated data string, so none can open.
	stmts := []struct {
		what  string
		query string
		args  []any
	}{
		{
			what: "another owner",
			query: `INSERT INTO conversations.provider_key
				(owner_user_id, provider, name, is_default, key_id, sealed, hint)
				SELECT $3::uuid, provider, name, false, key_id, sealed, hint
				FROM conversations.provider_key
				WHERE owner_user_id = $1::uuid AND provider = $2 AND name = 'acme'`,
			args: []any{owner, testProvider, other},
		},
		{
			what: "another provider",
			query: `INSERT INTO conversations.provider_key
				(owner_user_id, provider, name, is_default, key_id, sealed, hint)
				SELECT owner_user_id, 'xai', 'acme', false, key_id, sealed, hint
				FROM conversations.provider_key
				WHERE owner_user_id = $1::uuid AND provider = $2 AND name = 'acme'`,
			args: []any{owner, testProvider},
		},
		{
			what: "another name",
			query: `INSERT INTO conversations.provider_key
				(owner_user_id, provider, name, is_default, key_id, sealed, hint)
				SELECT owner_user_id, provider, 'copied', false, key_id, sealed, hint
				FROM conversations.provider_key
				WHERE owner_user_id = $1::uuid AND provider = $2 AND name = 'acme'`,
			args: []any{owner, testProvider},
		},
	}
	for _, s := range stmts {
		_, err := pool.Exec(ctx, s.query, s.args...)
		c.Require().NoError(err, "copy the row to %s", s.what)
	}

	value, _, err := st.Open(ctx, providerkeys.Ref{Owner: other, Provider: testProvider, Name: "acme"})
	c.Error(err, "a row copied to another owner must not open")
	c.Eq("", value, "nothing is returned for a foreign owner")

	value, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: "xai", Name: "acme"})
	c.Error(err, "a row copied to another provider must not open")
	c.Eq("", value, "nothing is returned for a foreign provider")

	value, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "copied"})
	c.Error(err, "a row copied to another name must not open")
	c.Eq("", value, "nothing is returned for a foreign name")

	value, _, err = st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.Require().NoError(err, "the original row still opens")
	c.Eq(testValue, value, "the original value")
}

func TestConcurrentFirstPutsLeaveOneDefault(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x18))
	owner := newOwner(t, pool)

	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := "key" + string(rune('a'+i))
			if _, err := st.Put(ctx, owner, testProvider, name, testValue+name, false); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		c.NoError(err, "every concurrent first Put must succeed")
	}

	rows, err := st.List(ctx, owner)
	c.Require().NoError(err, "List")
	c.Len(rows, n, "every key is stored")
	defaults := 0
	for _, r := range rows {
		if r.Default {
			defaults++
		}
	}
	c.Eq(1, defaults, "exactly one concurrent first Put becomes the default")
}

func TestConcurrentSetDefaultLeavesOneDefault(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x19))
	owner := newOwner(t, pool)

	putKey(t, st, owner, testProvider, "acme", testValue+"-acme", false)
	putKey(t, st, owner, testProvider, "be", testValue+"-be", false)

	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := "acme"
			if i%2 == 1 {
				name = "be"
			}
			if err := st.SetDefault(ctx, owner, testProvider, name); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		c.NoError(err, "every concurrent SetDefault must succeed")
	}

	rows := rowsByName(t, st, owner)
	defaults := 0
	for _, r := range rows {
		if r.Default {
			defaults++
		}
	}
	c.Eq(1, defaults, "exactly one default remains")
}

func TestFirstKeyIsDefaultAndDeletePromotesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x1a))
	owner := newOwner(t, pool)

	first := putKey(t, st, owner, testProvider, "first", testValue, false)
	c.True(first.Default, "the first key for a provider is the default")

	second := putKey(t, st, owner, testProvider, "second", testValue, false)
	c.False(second.Default, "the second key is not the default")

	c.Require().NoError(st.Delete(ctx, owner, testProvider, "first"), "delete the default")
	rows := rowsByName(t, st, owner)
	c.Len(rows, 1, "the other key remains")
	c.False(rows["second"].Default, "deleting the default promotes nothing")

	third := putKey(t, st, owner, testProvider, "third", testValue, false)
	c.False(third.Default, "a later key does not become default after the default was deleted")

	fourth := putKey(t, st, owner, testProvider, "fourth", testValue, true)
	c.True(fourth.Default, "makeDefault makes the key the default")
	rows = rowsByName(t, st, owner)
	for name, r := range rows {
		c.Eq(name == "fourth", r.Default, "only fourth is the default (%s)", name)
	}
}

func TestSetDefault(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x1b))
	owner := newOwner(t, pool)

	putKey(t, st, owner, testProvider, "acme", testValue+"-acme", false)
	putKey(t, st, owner, testProvider, "be", testValue+"-be", false)

	c.Require().NoError(st.SetDefault(ctx, owner, testProvider, "be"), "SetDefault be")
	rows := rowsByName(t, st, owner)
	c.False(rows["acme"].Default, "the old default is cleared")
	c.True(rows["be"].Default, "the new default is set")

	c.Require().NoError(st.SetDefault(ctx, owner, testProvider, "acme"), "SetDefault acme")
	rows = rowsByName(t, st, owner)
	c.True(rows["acme"].Default, "the default moves back")
	c.False(rows["be"].Default, "the previous default is cleared")

	err := st.SetDefault(ctx, owner, testProvider, "ghost")
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "SetDefault of a missing key is MissingError")
	c.Eq("ghost", missing.Name, "the missing name")

	c.Error(st.SetDefault(ctx, owner, testProvider, ""), "a missing name is refused")
	c.Error(st.SetDefault(ctx, "", testProvider, "acme"), "a missing owner is refused")
}

func TestDelete(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x1c))
	owner := newOwner(t, pool)
	other := newOwner(t, pool)

	putKey(t, st, owner, testProvider, "acme", testValue, false)
	putKey(t, st, other, testProvider, "acme", testValue, false)

	c.Require().NoError(st.Delete(ctx, owner, testProvider, "acme"), "Delete")
	c.Len(rowsByName(t, st, owner), 0, "the key is gone")
	c.Len(rowsByName(t, st, other), 1, "another owner's key is untouched")

	err := st.Delete(ctx, owner, testProvider, "acme")
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "deleting a missing key is MissingError")
	c.Eq(testProvider, missing.Provider, "the provider")
	c.Eq("acme", missing.Name, "the name")

	c.Error(st.Delete(ctx, owner, testProvider, ""), "a missing name is refused")
	c.Error(st.Delete(ctx, "", testProvider, "acme"), "a missing owner is refused")
}

func TestKeyWritesClearTheOwnersBlocks(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x1d))
	until := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	ref := func(owner string) providerkeys.Ref {
		return providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"}
	}

	blocked := func(owner string) {
		t.Helper()
		c.Require().NoError(st.Block(ctx, ref(owner), "429", until), "Block")
		c.Eq(1, blockCount(t, pool, owner), "the block row exists")
	}

	// Put
	owner := newOwner(t, pool)
	blocked(owner)
	putKey(t, st, owner, testProvider, "acme", testValue, false)
	c.Eq(0, blockCount(t, pool, owner), "Put clears the owner's blocks")

	// Delete
	owner = newOwner(t, pool)
	putKey(t, st, owner, testProvider, "acme", testValue, false)
	blocked(owner)
	c.Require().NoError(st.Delete(ctx, owner, testProvider, "acme"), "Delete")
	c.Eq(0, blockCount(t, pool, owner), "Delete clears the owner's blocks")

	// SetDefault
	owner = newOwner(t, pool)
	putKey(t, st, owner, testProvider, "acme", testValue+"-acme", false)
	putKey(t, st, owner, testProvider, "be", testValue+"-be", false)
	blocked(owner)
	c.Require().NoError(st.SetDefault(ctx, owner, testProvider, "be"), "SetDefault")
	c.Eq(0, blockCount(t, pool, owner), "SetDefault clears the owner's blocks")

	// SetBackground
	owner = newOwner(t, pool)
	c.Require().NoError(st.SetBackground(ctx, owner, false), "SetBackground")
	blocked(owner)
	c.Require().NoError(st.SetBackground(ctx, owner, true), "SetBackground")
	c.Eq(0, blockCount(t, pool, owner), "SetBackground clears the owner's blocks")
}

func TestOpenAll(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x1e))
	owner := newOwner(t, pool)
	other := newOwner(t, pool)

	putKey(t, st, owner, "openrouter", "acme", testValue+"-openrouter-acme", false)
	putKey(t, st, owner, "xai", "be", testValue+"-xai-be", false)
	putKey(t, st, other, "openrouter", "acme", testValue+"-other", false)

	values, err := st.OpenAll(ctx, owner)
	c.Require().NoError(err, "OpenAll")
	c.ElementsMatch([]string{
		testValue + "-openrouter-acme",
		testValue + "-xai-be",
	}, values, "every value of the owner, and none of another's")
}

func TestOpenWithAnotherSecretsKeyIsUndecryptable(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	writer := New(pool, newBox(t, 0x1f))
	reader := New(pool, newBox(t, 0x20))
	owner := newOwner(t, pool)

	putKey(t, writer, owner, testProvider, "acme", testValue, false)

	value, _, err := reader.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.Eq("", value, "no value under a foreign secrets key")
	c.ErrorIs(err, ErrUndecryptable, "Open reports ErrUndecryptable")

	values, err := reader.OpenAll(ctx, owner)
	c.ErrorIs(err, ErrUndecryptable, "OpenAll reports ErrUndecryptable")
	c.Empty(values, "no undecryptable value is returned")
}

func TestOwnerCaseDoesNotChangeTheBinding(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x21))
	owner := newOwner(t, pool)
	upper := strings.ToUpper(owner)

	putKey(t, st, upper, testProvider, "acme", testValue, false)

	value, _, err := st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.Require().NoError(err, "an owner spelled in another case still opens its key")
	c.Eq(testValue, value, "the value")
}

func TestBackgroundSetting(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x22))
	owner := newOwner(t, pool)

	on, err := st.BackgroundEnabled(ctx, owner)
	c.Require().NoError(err, "BackgroundEnabled")
	c.True(on, "background spend defaults on")

	c.Require().NoError(st.SetBackground(ctx, owner, false), "SetBackground false")
	on, err = st.BackgroundEnabled(ctx, owner)
	c.Require().NoError(err, "BackgroundEnabled")
	c.False(on, "background spend is off")

	c.Require().NoError(st.SetBackground(ctx, owner, true), "SetBackground true")
	on, err = st.BackgroundEnabled(ctx, owner)
	c.Require().NoError(err, "BackgroundEnabled")
	c.True(on, "background spend is on again")

	on, err = st.BackgroundEnabled(ctx, "")
	c.Require().NoError(err, "an ownerless row has no setting")
	c.True(on, "an ownerless row answers true")

	c.Error(st.SetBackground(ctx, "", true), "SetBackground needs an owner")
	c.Error(st.SetBackground(ctx, uuid.NewString(), true), "SetBackground of an unknown user fails")
	_, err = st.BackgroundEnabled(ctx, uuid.NewString())
	c.Error(err, "BackgroundEnabled of an unknown user fails")
}

func TestBlockAndUnblock(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x23))
	owner := newOwner(t, pool)
	other := newOwner(t, pool)
	firstUntil := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	secondUntil := time.Now().Add(2 * time.Hour).Truncate(time.Microsecond)
	ref := providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"}

	c.Require().NoError(st.Block(ctx, ref, "429", firstUntil), "Block")
	var (
		reason string
		until  time.Time
	)
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT reason, blocked_until FROM conversations.provider_key_block
		WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3`,
		owner, testProvider, "acme").Scan(&reason, &until), "read the block")
	c.Eq("429", reason, "the reason")
	c.True(firstUntil.Equal(until), "the expiry")

	c.Require().NoError(st.Block(ctx, ref, "402", secondUntil), "Block again replaces the row")
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT reason, blocked_until FROM conversations.provider_key_block
		WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3`,
		owner, testProvider, "acme").Scan(&reason, &until), "read the replaced block")
	c.Eq("402", reason, "the new reason")
	c.True(secondUntil.Equal(until), "the new expiry")
	c.Eq(1, blockCount(t, pool, owner), "one block row per key")

	c.Require().NoError(st.Block(ctx, providerkeys.Ref{
		Owner: other, Provider: testProvider, Name: "acme",
	}, "429", firstUntil), "Block another owner's key")
	c.Require().NoError(st.Unblock(ctx, owner), "Unblock")
	c.Eq(0, blockCount(t, pool, owner), "the owner's blocks are gone")
	c.Eq(1, blockCount(t, pool, other), "another owner's block is untouched")

	c.Error(st.Block(ctx, providerkeys.Ref{Owner: owner, Name: "acme"}, "429", firstUntil), "a block needs a provider")
	c.Error(st.Unblock(ctx, ""), "Unblock needs an owner")
}

func TestDeleteOwner(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool, newBox(t, 0x24))
	owner := newOwner(t, pool)
	other := newOwner(t, pool)

	putKey(t, st, owner, testProvider, "acme", testValue+"-one", false)
	putKey(t, st, owner, "xai", "be", testValue+"-two", false)
	putKey(t, st, other, testProvider, "acme", testValue+"-other", false)
	c.Require().NoError(st.Block(ctx, providerkeys.Ref{
		Owner: owner, Provider: testProvider, Name: "acme",
	}, "429", time.Now().Add(time.Hour)), "Block")
	c.Require().NoError(st.Block(ctx, providerkeys.Ref{
		Owner: other, Provider: testProvider, Name: "acme",
	}, "429", time.Now().Add(time.Hour)), "Block other")

	c.Require().NoError(st.DeleteOwner(ctx, owner), "DeleteOwner")
	c.Len(rowsByName(t, st, owner), 0, "the owner's keys are gone")
	c.Eq(0, blockCount(t, pool, owner), "the owner's blocks are gone")
	c.Len(rowsByName(t, st, other), 1, "another owner's keys remain")
	c.Eq(1, blockCount(t, pool, other), "another owner's blocks remain")

	var missing *providerkeys.MissingError
	_, _, err := st.Open(ctx, providerkeys.Ref{Owner: owner, Provider: testProvider, Name: "acme"})
	c.Require().True(errors.As(err, &missing), "a deleted owner's key is MissingError")

	c.Error(st.DeleteOwner(ctx, ""), "DeleteOwner needs an owner")
}
