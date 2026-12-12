// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// fakeSecretStore is a secretStore whose failures are chosen per verb, so the
// adapter's value rule can be pinned with an error that deliberately carries
// the value. The real store never does; this test must not depend on that.
type fakeSecretStore struct {
	rows map[string]secretsdb.DefinitionRow

	putErr  error
	delErr  error
	getErr  error
	listErr error
	valErr  error

	putDefinitionCalls int
	putValueCalls      int
}

func (f *fakeSecretStore) PutDefinition(_ context.Context, owner string, d secrets.Definition) (secrets.Definition, error) {
	f.putDefinitionCalls++
	if f.putErr != nil {
		return secrets.Definition{}, f.putErr
	}
	row := secretsdb.DefinitionRow{Definition: d, UpdatedAt: time.Now()}
	row.Definition.Owner = owner
	row.Definition.Version = 1
	f.rows[d.Name] = row
	return d, nil
}

func (f *fakeSecretStore) DeleteDefinition(_ context.Context, _, _ string) error {
	return f.delErr
}

func (f *fakeSecretStore) GetLiveRow(_ context.Context, _, name string) (secretsdb.DefinitionRow, error) {
	if f.getErr != nil {
		return secretsdb.DefinitionRow{}, f.getErr
	}
	row, ok := f.rows[name]
	if !ok {
		return secretsdb.DefinitionRow{}, secretsdb.ErrNotFound
	}
	return row, nil
}

func (f *fakeSecretStore) ListRows(_ context.Context, _ string) ([]secretsdb.DefinitionRow, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make([]secretsdb.DefinitionRow, 0, len(f.rows))
	for _, r := range f.rows {
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeSecretStore) PutValue(_ context.Context, _, _, _ string, _ []byte) error {
	f.putValueCalls++
	if f.valErr != nil {
		return f.valErr
	}
	for name, row := range f.rows {
		row.Definition.Version++
		row.HasValue = []string{"token"}
		f.rows[name] = row
	}
	return nil
}

// secretManagerFixture is a fake store holding one rafiki definition with one
// scrubbed field, which is the shape every case below writes against.
func secretManagerFixture() *fakeSecretStore {
	return &fakeSecretStore{rows: map[string]secretsdb.DefinitionRow{
		"github": {
			Definition: secrets.Definition{
				ID: "def-1", Owner: "u1", Name: "github", Version: 1,
				Source: secrets.SourceRafiki,
				Fields: []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
			},
			UpdatedAt: time.Unix(1700000000, 0).UTC(),
		},
	}}
}

// TestSecretManagerMapsSentinels pins the two failures a caller can act on:
// a missing definition is NotFound and a daemon without the sealing key is
// Unavailable, both carried as the connectapi sentinels rather than the store's.
func TestSecretManagerMapsSentinels(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()

	m := connectSecretManager{st: &fakeSecretStore{delErr: secretsdb.ErrNotFound}}
	ck.ErrorIs(m.Delete(ctx, "u1", "gone"), connectapi.ErrSecretNotFound, "delete of a missing definition")

	m = connectSecretManager{st: &fakeSecretStore{rows: secretManagerFixture().rows, valErr: secretsdb.ErrNoKey}}
	_, err := m.PutValue(ctx, "u1", "github", "token", []byte("longenough"))
	ck.ErrorIs(err, connectapi.ErrSecretNoKey, "value write without a key")
}

// TestSecretManagerPutValueRefusalsAreConstantText pins that every value-level
// refusal the adapter decides itself is its own sentence: it never forwards the
// store's message, and none of them quotes the value.
func TestSecretManagerPutValueRefusalsAreConstantText(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	const value = "supersecret-value"

	t.Run("vault definition", func(t *testing.T) {
		f := secretManagerFixture()
		row := f.rows["github"]
		row.Definition.Source = secrets.SourceVault
		f.rows["github"] = row
		_, err := connectSecretManager{st: f}.PutValue(ctx, "u1", "github", "token", []byte(value))
		ck.ErrorIs(err, connectapi.ErrSecretInvalid, "vault definition")
		ck.StrContains(err.Error(), "vault", "the refusal names the source")
		ck.NotStrContains(err.Error(), value, "the refusal echoed the value")
	})

	t.Run("unknown field", func(t *testing.T) {
		f := secretManagerFixture()
		_, err := connectSecretManager{st: f}.PutValue(ctx, "u1", "github", "nope", []byte(value))
		ck.ErrorIs(err, connectapi.ErrSecretInvalid, "unknown field")
		ck.StrContains(err.Error(), `no field "nope"`, "the refusal names the field")
		ck.NotStrContains(err.Error(), value, "the refusal echoed the value")
	})

	t.Run("value below the minimum", func(t *testing.T) {
		f := secretManagerFixture()
		_, err := connectSecretManager{st: f}.PutValue(ctx, "u1", "github", "token", []byte("short"))
		ck.ErrorIs(err, connectapi.ErrSecretInvalid, "short value")
		ck.StrContains(err.Error(), "at least", "the refusal names the rule")
	})

	t.Run("none of them reached the store", func(t *testing.T) {
		f := secretManagerFixture()
		row := f.rows["github"]
		row.Definition.Source = secrets.SourceVault
		f.rows["github"] = row
		_, _ = connectSecretManager{st: f}.PutValue(ctx, "u1", "github", "token", []byte(value))
		ck.Eq(0, f.putValueCalls, "a refused value must not reach the store")
	})
}

// TestSecretManagerHidesAStoreMessageThatCarriesTheValue pins the one rule this
// adapter exists for. A Connect error text reaches the caller, so a store
// failure must never arrive verbatim: the adapter logs it and answers with a
// constant sentence, and the value is nowhere in what the caller sees.
func TestSecretManagerHidesAStoreMessageThatCarriesTheValue(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	const value = "supersecret-value"

	for _, tc := range []struct {
		name string
		st   *fakeSecretStore
		call func(m connectSecretManager) error
	}{
		{"value write", &fakeSecretStore{
			rows:   secretManagerFixture().rows,
			valErr: fmt.Errorf("secretsdb: definition %q: value %q is unusable", "github", value),
		}, func(m connectSecretManager) error {
			_, err := m.PutValue(ctx, "u1", "github", "token", []byte(value))
			return err
		}},
		{"definition read", &fakeSecretStore{
			rows:   secretManagerFixture().rows,
			getErr: fmt.Errorf("secretsdb: read failed near %q", value),
		}, func(m connectSecretManager) error {
			_, err := m.PutValue(ctx, "u1", "github", "token", []byte(value))
			return err
		}},
		{"definition write", &fakeSecretStore{
			rows:   secretManagerFixture().rows,
			putErr: fmt.Errorf("secretsdb: write failed near %q", value),
		}, func(m connectSecretManager) error {
			_, err := m.Put(ctx, "u1", secrets.Definition{
				Name: "github", Source: secrets.SourceRafiki,
				Fields: []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
			})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(connectSecretManager{st: tc.st})
			ck.Error(err, "%s must fail", tc.name)
			ck.NotStrContains(err.Error(), value, "%s: the caller saw the value", tc.name)
			// Not the caller's fault: an infrastructure failure stays internal
			// rather than reading as a bad request.
			ck.False(errors.Is(err, connectapi.ErrSecretInvalid),
				"%s must not be classified as a bad request", tc.name)
		})
	}
}

// TestSecretManagerRowAndVersion pins the two reads the handler depends on: Put
// returns the stored row (with its HasValue keys and time), and PutValue
// returns the definition's version AFTER the write.
func TestSecretManagerRowAndVersion(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	f := secretManagerFixture()
	m := connectSecretManager{st: f}

	row, err := m.Put(ctx, "u1", secrets.Definition{
		Name: "github", Source: secrets.SourceRafiki,
		Fields: []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
	})
	ck.NoError(err)
	ck.Eq("github", row.Definition.Name, "row name")

	version, err := m.PutValue(ctx, "u1", "github", "token", []byte("longenough"))
	ck.NoError(err)
	ck.Eq(2, version, "PutValue must return the version after the write")
	ck.EqDiff([]string{"token"}, f.rows["github"].HasValue, "has_value names the stored field keys")

	rows, err := m.List(ctx, "u1")
	ck.NoError(err)
	ck.Eq(1, len(rows), "list length")
	ck.EqDiff([]string{"token"}, rows[0].HasValue, "list carries has_value")
}

// TestSecretManagerValueNeverReachesAConnectError drives the REAL handler with
// this adapter: the value reaches the manager, and the Connect error the caller
// receives carries neither the value nor a store message that could.
func TestSecretManagerValueNeverReachesAConnectError(t *testing.T) {
	ck := assert.NewAborting(t)
	const value = "supersecret-value"
	f := &fakeSecretStore{
		rows:   secretManagerFixture().rows,
		valErr: fmt.Errorf("secretsdb: definition %q: value %q is unusable", "github", value),
	}
	srv := connectapi.NewServer(nil)
	srv.SetSecretManager(connectSecretManager{st: f})

	ctx := server.WithIdentity(context.Background(), &server.Identity{UserID: "u1", Via: server.ProvenanceUser})
	_, err := srv.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: "github", Field: "token", Value: []byte(value),
	}))
	ck.Error(err, "the handler must refuse")
	ck.Eq(connect.CodeInternal, connect.CodeOf(err), "an infrastructure failure stays internal")
	ck.NotStrContains(err.Error(), value, "the Connect error carried the value")
	ck.False(strings.Contains(err.Error(), "unusable"), "the Connect error carried the store's message")
}

// TestSecretManagerRefusedEditIsInvalidArgument pins the one edit the store
// refuses because of what is already stored: flipping a field to scrub:true
// whose value is too short. That is the caller's to fix, so it must not read as
// an internal failure, and its text is this adapter's rather than the store's.
func TestSecretManagerRefusedEditIsInvalidArgument(t *testing.T) {
	ck := assert.NewAborting(t)
	f := &fakeSecretStore{
		rows:   secretManagerFixture().rows,
		putErr: fmt.Errorf("%w: definition %q: field %q: cannot switch to scrub:true", secretsdb.ErrInvalidEdit, "github", "token"),
	}
	_, err := connectSecretManager{st: f}.Put(context.Background(), "u1", secrets.Definition{
		Name: "github", Source: secrets.SourceRafiki,
		Fields: []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
	})
	ck.ErrorIs(err, connectapi.ErrSecretInvalid, "a refused edit is the caller's fault")
	ck.StrContains(err.Error(), `definition "github"`, "the refusal names the definition")
	ck.NotStrContains(err.Error(), "cannot switch to scrub:true", "the store's own message must not reach the caller")
}

// TestSecretManagerPutTellsTheDaemonAboutVaultDefinitions: a written Vault
// definition is reported so its value can be read into the scrub set; a sealed
// one is not, because its value is known the moment it is written.
func TestSecretManagerPutTellsTheDaemonAboutVaultDefinitions(t *testing.T) {
	c := assert.NewAborting(t)
	var told []string
	m := connectSecretManager{
		st:            &fakeSecretStore{rows: map[string]secretsdb.DefinitionRow{}},
		afterVaultPut: func(owner string) { told = append(told, owner) },
	}

	_, err := m.Put(context.Background(), "u1", secrets.Definition{
		Name: "v", Source: secrets.SourceVault, Path: "secret/data/v", AllFields: true,
	})
	c.NoError(err, "put vault definition")
	c.EqDeep([]string{"u1"}, told, "a vault definition write is reported with its owner")

	_, err = m.Put(context.Background(), "u1", secrets.Definition{
		Name: "s", Source: secrets.SourceRafiki, Fields: []secrets.Field{{Key: "k", Env: "S_K", Scrub: true}},
	})
	c.NoError(err, "put sealed definition")
	c.EqDeep([]string{"u1"}, told, "a sealed definition write is not reported")
}
