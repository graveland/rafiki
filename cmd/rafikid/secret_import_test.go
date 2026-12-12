// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/vault"

	"github.com/multigres/testkit/assert"
)

// importFakeVault is the HTTP surface an import uses: JWT login, one metadata list,
// per-entry metadata and token revocation. It records the credentials it was
// shown so a test can pin which token the importer used and that it revoked it.
type importFakeVault struct {
	mu sync.Mutex

	keys         []string
	descs        map[string]string
	listStatus   int
	loginStatus  int
	revokeStatus int

	logins     int
	revokes    int
	loginJWTs  []string
	listToken  string
	metaTokens []string
}

func (f *importFakeVault) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/jwt/login", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Role string `json:"role"`
			JWT  string `json:"jwt"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.logins++
		n := f.logins
		f.loginJWTs = append(f.loginJWTs, body.JWT)
		status := f.loginStatus
		f.mu.Unlock()
		if status != 0 {
			writeImportVaultError(w, status, "permission denied")
			return
		}
		writeImportJSON(w, map[string]any{"auth": map[string]any{
			"client_token": fmt.Sprintf("tok-%d", n), "accessor": "acc", "lease_duration": 60, "renewable": true,
		}})
	})
	mux.HandleFunc("/v1/auth/token/revoke-self", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.revokes++
		status := f.revokeStatus
		f.mu.Unlock()
		if status != 0 {
			writeImportVaultError(w, status, "permission denied")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/v1/secret/metadata/team/creds", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list") != "true" {
			writeImportVaultError(w, http.StatusBadRequest, "list is required")
			return
		}
		f.mu.Lock()
		f.listToken = r.Header.Get("X-Vault-Token")
		status, keys := f.listStatus, append([]string(nil), f.keys...)
		f.mu.Unlock()
		if status != 0 {
			writeImportVaultError(w, status, "permission denied")
			return
		}
		writeImportJSON(w, map[string]any{"data": map[string]any{"keys": keys}})
	})
	mux.HandleFunc("/v1/secret/metadata/team/creds/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/v1/secret/metadata/team/creds/")
		f.mu.Lock()
		f.metaTokens = append(f.metaTokens, r.Header.Get("X-Vault-Token"))
		desc, ok := f.descs[key]
		f.mu.Unlock()
		if !ok {
			writeImportVaultError(w, http.StatusNotFound, "no such entry")
			return
		}
		writeImportJSON(w, map[string]any{"data": map[string]any{"custom_metadata": map[string]any{"description": desc}}})
	})
	return mux
}

func writeImportJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

func writeImportVaultError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"errors": []string{msg}})
}

// importStore returns a store on the shared test database plus an owner id no
// other test uses, with its definitions deleted afterwards.
func importStore(t *testing.T) (*secretsdb.Store, string, *pgxpool.Pool) {
	t.Helper()
	pool := openTestPool(t)
	owner := "test-import-" + uuid.NewString()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `
			DELETE FROM conversations.secret_value
			WHERE definition_id IN (
				SELECT id FROM conversations.secret_definition WHERE owner = $1)`, owner)
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.secret_definition WHERE owner = $1`, owner)
	})
	return secretsdb.New(pool, nil), owner, pool
}

// newImportFixture builds the importer against a fake Vault whose keys and
// descriptions the caller fills in.
func newImportFixture(t *testing.T, f *importFakeVault) (*secretImporter, *vault.Signer, string) {
	t.Helper()
	c := assert.NewAborting(t)
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)

	client, err := vault.New(vault.Config{
		Addr: srv.URL, AuthMount: "jwt", Role: "rafiki", HTTPClient: srv.Client(),
	})
	c.NoError(err, "vault.New")
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	defs, owner, _ := importStore(t)
	return newSecretImporter(client, signer, "rafiki-test", "rafiki-test-aud", "secret", defs), signer, owner
}

// TestSecretImportVaultCreatesSkipsAndKeepsExisting is the whole listing rule:
// folders and invalid names are skipped with their reason, a key the owner
// already has is reported as existing and left untouched, a description is
// cleaned, an over-long one is truncated, and the login token is revoked.
func TestSecretImportVaultCreatesSkipsAndKeepsExisting(t *testing.T) {
	c := assert.NewAborting(t)
	f := &importFakeVault{
		keys:  []string{"github/", "Bad Name", "db", "old", "long"},
		descs: map[string]string{"db": "db for staging\n", "long": strings.Repeat("x", 250)},
	}
	imp, signer, owner := newImportFixture(t, f)

	existing := secrets.Definition{
		Name: "old", Description: "kept as the owner wrote it", Source: secrets.SourceVault,
		Path: "secret/data/team/creds/old", AllFields: true,
	}
	before, err := imp.defs.PutDefinition(context.Background(), owner, existing)
	c.NoError(err, "seed the existing definition")

	res, err := imp.Import(context.Background(), owner, "secret/data/team/creds", false)
	c.NoError(err, "Import")
	c.EqDeep([]string{"db", "long"}, res.Created, "created")
	c.EqDeep([]string{"old"}, res.Existing, "existing")
	c.Require().Eq(2, len(res.Skipped), "skipped")
	c.Eq("github/", res.Skipped[0].Key, "skipped[0] key")
	c.Eq("folder (import is one level deep)", res.Skipped[0].Reason, "skipped[0] reason")
	c.Eq("Bad Name", res.Skipped[1].Key, "skipped[1] key")
	c.StrContains(res.Skipped[1].Reason, "invalid secret name", "skipped[1] reason")

	db, err := imp.defs.GetLive(context.Background(), owner, "db")
	c.NoError(err, "GetLive db")
	c.Eq(secrets.SourceVault, db.Source, "db source")
	c.Eq("secret/data/team/creds/db", db.Path, "db path")
	c.True(db.AllFields, "db exposes every field")
	c.Eq("db for staging", db.Description, "db description is cleaned")
	c.Eq(0, len(db.Fields), "an import declares no field mapping")

	long, err := imp.defs.GetLive(context.Background(), owner, "long")
	c.NoError(err, "GetLive long")
	c.Eq(200, len([]rune(long.Description)), "an over-long description is truncated to 200 runes")

	// An existing definition is never rewritten: its description and version
	// are exactly what the owner last stored.
	old, err := imp.defs.GetLive(context.Background(), owner, "old")
	c.NoError(err, "GetLive old")
	c.Eq(before.Version, old.Version, "existing version untouched")
	c.Eq("kept as the owner wrote it", old.Description, "existing description untouched")

	// The login token was the one used for the listing and every metadata read,
	// and it was revoked once.
	f.mu.Lock()
	defer f.mu.Unlock()
	c.Eq(1, f.logins, "logins")
	c.Eq(1, f.revokes, "the login token is revoked once")
	c.Eq("tok-1", f.listToken, "the listing presents the login token")
	for _, tok := range f.metaTokens {
		c.Eq("tok-1", tok, "metadata reads present the login token")
	}

	// The JWT names this owner for this daemon, and no child: an import login
	// must not claim a child identity it does not have.
	claims := decodeJWTPayload(t, f.loginJWTs[0], signer)
	claim := func(key string) string {
		s, _ := claims[key].(string)
		return s
	}
	c.Eq(owner, claim("owner"), "jwt owner")
	c.Eq(owner, claim("sub"), "jwt sub")
	c.Eq("rafiki-test", claim("iss"), "jwt issuer")
	c.Eq("rafiki-test-aud", claim("aud"), "jwt audience")
	c.Eq("", claim("child_id"), "jwt child_id")
	c.Eq("", claim("root_id"), "jwt root_id")
	c.Eq("", claim("preset"), "jwt preset")
}

// TestSecretImportVaultRevokesLoginOnListError: a listing that Vault refuses is
// still a login that must not outlive the import.
func TestSecretImportVaultRevokesLoginOnListError(t *testing.T) {
	c := assert.NewAborting(t)
	f := &importFakeVault{listStatus: http.StatusForbidden}
	imp, _, owner := newImportFixture(t, f)

	_, err := imp.Import(context.Background(), owner, "secret/data/team/creds", false)
	c.Require().Error(err, "Import with a refused listing")

	f.mu.Lock()
	defer f.mu.Unlock()
	c.Eq(1, f.logins, "logins")
	c.Eq(1, f.revokes, "the login token is revoked even when the listing fails")
}

// TestSecretImportVaultRefusesNonKVv2Path: the prefix is the one thing the
// caller can fix, and the answer says how. Nothing is dialled.
func TestSecretImportVaultRefusesNonKVv2Path(t *testing.T) {
	c := assert.NewAborting(t)
	f := &importFakeVault{}
	imp, _, owner := newImportFixture(t, f)

	for _, prefix := range []string{"secret/team", "team/creds", "secret/kv/team"} {
		_, err := imp.Import(context.Background(), owner, prefix, false)
		c.Require().Error(err, "Import(%q)", prefix)
		c.Eq(connectapi.ErrSecretImportPath, err, "Import(%q) error", prefix)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c.Eq(0, f.logins, "a refused prefix never logs in")
}

// decodeJWTPayload verifies the token's Ed25519 signature and returns its
// claims, so a test pins what Vault will actually see.
func decodeJWTPayload(t *testing.T, jwt string, signer *vault.Signer) map[string]any {
	t.Helper()
	c := assert.NewAborting(t)
	parts := strings.Split(jwt, ".")
	c.Require().Eq(3, len(parts), "a compact JWS has three parts")
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	c.NoError(err, "decode the signature")
	if !ed25519.Verify(publicKeyFromPEM(t, signer.PublicKeyPEM()), []byte(parts[0]+"."+parts[1]), sig) {
		t.Fatal("the JWT signature does not verify against the signer's public key")
	}

	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	c.NoError(err, "decode the payload")
	var claims map[string]any
	c.NoError(json.Unmarshal(raw, &claims), "decode the claims")
	return claims
}

// publicKeyFromPEM parses the signer's PKIX public key into the verifier's
// type. The signer deliberately exposes no private half, so a signature test
// verifies against the public half an operator installs in Vault.
func publicKeyFromPEM(t *testing.T, pemText string) ed25519.PublicKey {
	t.Helper()
	c := assert.NewAborting(t)
	block, _ := pem.Decode([]byte(pemText))
	c.Require().NotNil(block, "the signer renders a PEM block")
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	c.NoError(err, "ParsePKIXPublicKey")
	pub, ok := key.(ed25519.PublicKey)
	c.Require().True(ok, "the PEM holds %T, want an Ed25519 public key", key)
	return pub
}

// TestSecretImportVaultMapsVaultFailures pins the code and the token-free text
// every Vault refusal becomes. Vault's own error array is written for its
// operator and can name a path or a policy, so it never reaches the caller.
func TestSecretImportVaultMapsVaultFailures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*importFakeVault)
		want    connect.Code
		message string
	}{
		{
			name:    "login denied",
			mutate:  func(f *importFakeVault) { f.loginStatus = http.StatusForbidden },
			want:    connect.CodePermissionDenied,
			message: "import request denied by Vault",
		},
		{
			name:    "path missing",
			mutate:  func(f *importFakeVault) { f.listStatus = http.StatusNotFound },
			want:    connect.CodeNotFound,
			message: "no such path in Vault",
		},
		{
			name:    "request refused",
			mutate:  func(f *importFakeVault) { f.listStatus = http.StatusBadRequest },
			want:    connect.CodeInvalidArgument,
			message: "import request refused by Vault",
		},
		{
			name:    "server error",
			mutate:  func(f *importFakeVault) { f.listStatus = http.StatusInternalServerError },
			want:    connect.CodeUnavailable,
			message: "cannot use Vault: it is unavailable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &importFakeVault{}
			tc.mutate(f)
			imp, _, owner := newImportFixture(t, f)

			_, err := imp.Import(context.Background(), owner, "secret/data/team/creds", false)
			c.Require().Error(err, "Import with %s", tc.name)
			c.Eq(tc.want, connect.CodeOf(err), "%s code", tc.name)
			var ce *connect.Error
			c.Require().True(errors.As(err, &ce), "%s error is a *connect.Error", tc.name)
			c.Eq(tc.message, ce.Message(), "%s message", tc.name)
		})
	}
}

// TestSecretImportVaultMapsATransportFailure: a Vault that cannot be reached at
// all is Unavailable, not Internal, so a caller can retry the import.
func TestSecretImportVaultMapsATransportFailure(t *testing.T) {
	c := assert.NewAborting(t)
	defs, owner, _ := importStore(t)
	client, err := vault.New(vault.Config{Addr: "http://127.0.0.1:1", AuthMount: "jwt", Role: "rafiki"})
	c.NoError(err, "vault.New")
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	imp := newSecretImporter(client, signer, "rafiki-test", "rafiki-test-aud", "secret", defs)
	c.Require().NotNil(imp, "newSecretImporter")

	_, err = imp.Import(context.Background(), owner, "secret/data/team/creds", false)
	c.Require().Error(err, "Import against an unreachable Vault")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "transport failure code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "a transport failure is a *connect.Error")
	c.Eq("cannot reach Vault", ce.Message(), "transport failure message")
}

// TestSecretImportVaultRevokeFailureDoesNotFailTheImport: the token that could
// not be revoked is logged, never turned into a failed import whose definitions
// were already created.
func TestSecretImportVaultRevokeFailureDoesNotFailTheImport(t *testing.T) {
	c := assert.NewAborting(t)
	f := &importFakeVault{
		keys:         []string{"db"},
		descs:        map[string]string{"db": "db for staging"},
		revokeStatus: http.StatusInternalServerError,
	}
	imp, _, owner := newImportFixture(t, f)

	res, err := imp.Import(context.Background(), owner, "secret/data/team/creds", false)
	c.NoError(err, "Import with a failed revoke")
	c.EqDeep([]string{"db"}, res.Created, "created")

	f.mu.Lock()
	defer f.mu.Unlock()
	c.Eq(1, f.revokes, "the revoke was attempted")
}

// TestSecretImportVaultKeepsGoingWhenOneStoreWriteFails: a per-key store failure
// does not discard an import whose other rows are already written. The failed
// key is reported in skipped with a reason that carries no driver text, and the
// keys after it are still processed.
func TestSecretImportVaultKeepsGoingWhenOneStoreWriteFails(t *testing.T) {
	c := assert.NewAborting(t)
	f := &importFakeVault{keys: []string{"db", "boom", "after"}}
	imp, _, owner := newImportFixture(t, f)
	realCreate := imp.create
	imp.create = func(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, bool, error) {
		if d.Name == "boom" {
			return secrets.Definition{}, false, errors.New("store unavailable")
		}
		return realCreate(ctx, owner, d)
	}

	res, err := imp.Import(context.Background(), owner, "secret/data/team/creds", false)
	c.NoError(err, "a per-key store failure must not fail the import")
	c.EqDeep([]string{"db", "after"}, res.Created, "the keys around the failure are created")
	c.Require().Eq(1, len(res.Skipped), "the failed key is skipped")
	c.Eq("boom", res.Skipped[0].Key, "the skipped key")
	c.StrContains(res.Skipped[0].Reason, "could not create:", "the reason says what failed")

	// The failed key was not stored, and the key after it was: the import
	// really continued rather than reporting rows it never wrote.
	_, err = imp.defs.GetLive(context.Background(), owner, "boom")
	c.True(errors.Is(err, secretsdb.ErrNotFound), "the failed key must not be stored")
	_, err = imp.defs.GetLive(context.Background(), owner, "after")
	c.NoError(err, "the key after the failure must be stored")
}

// TestSecretImportVaultSkipsKeysWhenTheStoreCannotAnswer: the pre-write read is
// also a per-key store call, so a store that cannot answer skips each key with
// its reason and still revokes the login token, rather than failing the RPC.
func TestSecretImportVaultSkipsKeysWhenTheStoreCannotAnswer(t *testing.T) {
	c := assert.NewAborting(t)
	f := &importFakeVault{keys: []string{"db", "after"}}
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	client, err := vault.New(vault.Config{
		Addr: srv.URL, AuthMount: "jwt", Role: "rafiki", HTTPClient: srv.Client(),
	})
	c.NoError(err, "vault.New")
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	pool, err := pgxpool.New(context.Background(), "postgres://import:test@127.0.0.1:1/import_test")
	c.NoError(err, "pgxpool.New parses the DSN without dialling")
	t.Cleanup(pool.Close)
	imp := newSecretImporter(client, signer, "rafiki-test", "rafiki-test-aud", "secret", secretsdb.New(pool, nil))
	c.Require().NotNil(imp, "newSecretImporter")

	res, err := imp.Import(context.Background(), "test-import-no-store", "secret/data/team/creds", false)
	c.NoError(err, "Import against an unreachable store")
	c.Eq(0, len(res.Created), "nothing is created")
	c.Require().Eq(2, len(res.Skipped), "every key is skipped")
	for i, key := range []string{"db", "after"} {
		c.Eq(key, res.Skipped[i].Key, "skipped[%d] key", i)
		c.StrContains(res.Skipped[i].Reason, "could not check for an existing definition", "skipped[%d] reason", i)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c.Eq(1, f.revokes, "the login token is still revoked")
}

// TestSecretImportVaultCleansHostileMetadataText pins the bounds of the F2
// ruling: a description is control-stripped (and capped) by CleanDescription,
// and an invalid key or folder is echoed stripped of control characters and
// capped, so arbitrary Vault metadata cannot put raw control bytes into the
// response. Valid keys are still trusted as names.
func TestSecretImportVaultCleansHostileMetadataText(t *testing.T) {
	c := assert.NewAborting(t)
	hostileKey := "bad\x00name\x1b" + strings.Repeat("x", 200)
	f := &importFakeVault{
		keys:  []string{"db", hostileKey, "folder\x00/"},
		descs: map[string]string{"db": "db\x00 for\x1b staging"},
	}
	imp, _, owner := newImportFixture(t, f)

	res, err := imp.Import(context.Background(), owner, "secret/data/team/creds", false)
	c.NoError(err, "Import")
	c.EqDeep([]string{"db"}, res.Created, "the valid key is created")
	c.Require().Eq(2, len(res.Skipped), "skipped")
	for i, skipped := range res.Skipped {
		c.NotStrContains(skipped.Key, "\x00", "skipped[%d] key carries no control byte", i)
		c.NotStrContains(skipped.Key, "\x1b", "skipped[%d] key carries no control byte", i)
		c.NotStrContains(skipped.Reason, "\x00", "skipped[%d] reason carries no control byte", i)
		c.NotStrContains(skipped.Reason, "\x1b", "skipped[%d] reason carries no control byte", i)
		c.True(len([]rune(skipped.Key)) <= importedKeyEchoRunes, "skipped[%d] key is capped: %d runes",
			i, len([]rune(skipped.Key)))
	}
	c.StrContains(res.Skipped[0].Reason, "invalid secret name", "the invalid key is reported as such")
	c.Eq("folder/", res.Skipped[1].Key, "the folder key is echoed clean")

	db, err := imp.defs.GetLive(context.Background(), owner, "db")
	c.Require().NoError(err, "GetLive db")
	c.Eq("db for staging", db.Description, "a description is control-stripped")
}
