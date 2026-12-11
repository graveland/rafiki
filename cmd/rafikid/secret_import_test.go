// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/vault"

	"github.com/multigres/testkit/assert"
)

// fakeVault is the HTTP surface an import uses: JWT login, one metadata list,
// per-entry metadata and token revocation. It records the credentials it was
// shown so a test can pin which token the importer used and that it revoked it.
type fakeVault struct {
	mu sync.Mutex

	keys       []string
	descs      map[string]string
	listStatus int

	logins     int
	revokes    int
	loginJWTs  []string
	listToken  string
	metaTokens []string
}

func (f *fakeVault) handler() http.Handler {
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
		f.mu.Unlock()
		writeJSON(w, map[string]any{"auth": map[string]any{
			"client_token": fmt.Sprintf("tok-%d", n), "accessor": "acc", "lease_duration": 60, "renewable": true,
		}})
	})
	mux.HandleFunc("/v1/auth/token/revoke-self", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.revokes++
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/v1/secret/metadata/team/creds", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list") != "true" {
			writeVaultError(w, http.StatusBadRequest, "list is required")
			return
		}
		f.mu.Lock()
		f.listToken = r.Header.Get("X-Vault-Token")
		status, keys := f.listStatus, append([]string(nil), f.keys...)
		f.mu.Unlock()
		if status != 0 {
			writeVaultError(w, status, "permission denied")
			return
		}
		writeJSON(w, map[string]any{"data": map[string]any{"keys": keys}})
	})
	mux.HandleFunc("/v1/secret/metadata/team/creds/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/v1/secret/metadata/team/creds/")
		f.mu.Lock()
		f.metaTokens = append(f.metaTokens, r.Header.Get("X-Vault-Token"))
		desc, ok := f.descs[key]
		f.mu.Unlock()
		if !ok {
			writeVaultError(w, http.StatusNotFound, "no such entry")
			return
		}
		writeJSON(w, map[string]any{"data": map[string]any{"custom_metadata": map[string]any{"description": desc}}})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

func writeVaultError(w http.ResponseWriter, status int, msg string) {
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
func newImportFixture(t *testing.T, f *fakeVault) (*secretImporter, *vault.Signer, string) {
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
	return newSecretImporter(client, signer, "rafiki-test", "rafiki-test-aud", defs), signer, owner
}

// TestSecretImportVaultCreatesSkipsAndKeepsExisting is the whole listing rule:
// folders and invalid names are skipped with their reason, a key the owner
// already has is reported as existing and left untouched, a description is
// cleaned, an over-long one is truncated, and the login token is revoked.
func TestSecretImportVaultCreatesSkipsAndKeepsExisting(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeVault{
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

	res, err := imp.Import(context.Background(), owner, "secret/data/team/creds")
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
	f := &fakeVault{listStatus: http.StatusForbidden}
	imp, _, owner := newImportFixture(t, f)

	_, err := imp.Import(context.Background(), owner, "secret/data/team/creds")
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
	f := &fakeVault{}
	imp, _, owner := newImportFixture(t, f)

	for _, prefix := range []string{"", "secret/team", "team/creds", "secret/kv/team"} {
		_, err := imp.Import(context.Background(), owner, prefix)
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
