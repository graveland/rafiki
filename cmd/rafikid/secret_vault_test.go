// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vault/vaulttest"
	"go.graveland.dev/rafiki/pkg/vaultdb"

	"github.com/multigres/testkit/assert"
)

// vaultRead is one canned answer of the fake Vault's GET handler. data is the
// response's data field verbatim, so a KV v2 read nests it under data.data and
// a dynamic read hands its fields directly.
type vaultRead struct {
	data          any
	leaseID       string
	leaseDuration int64
	status        int
}

// fakeVault is an httptest server speaking the subset of the Vault API the
// runtime uses. It counts logins and reads, records the lease ids it is asked to
// revoke, and decodes the JWT a login presents so a test can read the claims.
type fakeVault struct {
	server *httptest.Server

	mu           sync.Mutex
	logins       int
	tokenSeq     int
	loginStatus  int
	reads        map[string]vaultRead
	readLog      []string
	versions     map[string]string
	revokes      []string
	revokeStatus int
	claims       map[string]any
}

func newFakeVault(t *testing.T) *fakeVault {
	t.Helper()
	f := &fakeVault{
		reads:    make(map[string]vaultRead),
		versions: make(map[string]string),
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeVault) client() *http.Client { return f.server.Client() }

func (f *fakeVault) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/login"):
		f.logins++
		if f.loginStatus != 0 {
			writeVaultError(w, f.loginStatus, "login denied")
			return
		}
		var body struct {
			Role string `json:"role"`
			JWT  string `json:"jwt"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if claims, err := jwtClaims(body.JWT); err == nil {
			f.claims = claims
		}
		f.tokenSeq++
		writeVaultJSON(w, map[string]any{"auth": map[string]any{
			"client_token":   fmt.Sprintf("vault-token-%d", f.tokenSeq),
			"accessor":       fmt.Sprintf("accessor-%d", f.tokenSeq),
			"lease_duration": 3600,
			"renewable":      true,
		}})
	case r.Method == http.MethodGet:
		path := strings.TrimPrefix(r.URL.Path, "/v1/")
		f.readLog = append(f.readLog, path)
		f.versions[path] = r.URL.Query().Get("version")
		canned, ok := f.reads[path]
		if !ok {
			writeVaultError(w, http.StatusNotFound, "no such path")
			return
		}
		if canned.status != 0 {
			writeVaultError(w, canned.status, "read denied")
			return
		}
		body := map[string]any{"data": canned.data, "renewable": true}
		if canned.leaseID != "" {
			body["lease_id"] = canned.leaseID
			body["lease_duration"] = canned.leaseDuration
		}
		writeVaultJSON(w, body)
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/sys/leases/revoke"):
		var body struct {
			LeaseID string `json:"lease_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.revokes = append(f.revokes, body.LeaseID)
		if f.revokeStatus != 0 {
			writeVaultError(w, f.revokeStatus, "revoke denied")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		writeVaultError(w, http.StatusNotFound, "unhandled")
	}
}

func (f *fakeVault) setKV(path string, fields map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads[path] = vaultRead{data: map[string]any{"data": fields}}
}

func (f *fakeVault) setDynamic(path, leaseID string, leaseDuration int64, fields map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads[path] = vaultRead{data: fields, leaseID: leaseID, leaseDuration: leaseDuration}
}

func (f *fakeVault) setReadStatus(path string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads[path] = vaultRead{status: status}
}

func (f *fakeVault) loginCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.logins
}

func (f *fakeVault) readCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.readLog)
}

func (f *fakeVault) versionFor(path string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.versions[path]
}

func (f *fakeVault) revoked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.revokes...)
}

func (f *fakeVault) jwtClaims() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claims
}

func writeVaultJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}

func writeVaultError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"errors": []string{msg}})
}

// jwtClaims decodes a compact JWS's payload. The fake records it only; the
// signature is verified by Vault in the real test, never here.
func jwtClaims(jwt string) (map[string]any, error) {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("not a compact JWS")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, err
	}
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		return nil, err
	}
	return claims, nil
}

// newVaultSigner builds a fresh Ed25519 signer.
func newVaultSigner(t *testing.T) *vault.Signer {
	t.Helper()
	seed, err := vault.GenerateSeed()
	assert.NewAborting(t).NoError(err, "vault.GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	assert.NewAborting(t).NoError(err, "vault.SignerFromSeed")
	return signer
}

// attachVault builds a vaultRuntime over this fixture's scratch pool and
// attaches it to the controller. It is the production wiring: SetVault is what
// installs the scrubber invalidation too.
func (f *secretResolveFixture) attachVault(t *testing.T, client *vault.Client, signer *vault.Signer) *vaultRuntime {
	t.Helper()
	box, err := secretbox.New(bytes.Repeat([]byte{0x4b}, 32))
	assert.NewAborting(t).NoError(err, "secretbox.New")
	vr, err := newVaultRuntime(client, signer, vaultdb.New(f.pool, box), "rafiki", "rafiki")
	assert.NewAborting(t).NoError(err, "newVaultRuntime")
	f.c.SetVault(vr)
	return vr
}

// putVaultDef writes one Vault definition of the fixture's owner.
func (f *secretResolveFixture) putVaultDef(t *testing.T, name, path string, kvVersion int64, allFields bool, fields ...secrets.Field) secrets.Definition {
	t.Helper()
	stored, err := f.st.PutDefinition(context.Background(), f.owner, secrets.Definition{
		Name:        name,
		Description: "vault definition",
		Source:      secrets.SourceVault,
		Path:        path,
		KVVersion:   kvVersion,
		Fields:      fields,
		AllFields:   allFields,
	})
	assert.NewAborting(t).NoError(err, "PutDefinition(%s)", name)
	return stored
}

// resolve runs the daemon's resolver for names and returns env and header.
func (f *secretResolveFixture) resolve(t *testing.T, ctx context.Context, names ...string) (map[string]string, string) {
	t.Helper()
	env, header, _, err := f.r.Resolve(ctx, "", names)
	assert.NewAborting(t).NoError(err, "Resolve(%v)", names)
	return env, header
}

// vaultFixture is the resolver fixture plus a fake Vault and a runtime over it.
type vaultFixture struct {
	*secretResolveFixture
	vr *vaultRuntime
	fv *fakeVault
}

func newVaultFixture(t *testing.T, set []string) *vaultFixture {
	t.Helper()
	base := newSecretResolveFixture(t, set)
	fv := newFakeVault(t)
	signer := newVaultSigner(t)
	client, err := vault.New(vault.Config{
		Addr:       fv.server.URL,
		AuthMount:  "jwt",
		Role:       "rafiki",
		HTTPClient: fv.client(),
	})
	assert.NewAborting(t).NoError(err, "vault.New")
	return &vaultFixture{secretResolveFixture: base, vr: base.attachVault(t, client, signer), fv: fv}
}

// countRows runs one row-counting query, which is how a test observes the
// durable half of a resolve.
func (f *secretResolveFixture) countRows(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	err := f.pool.QueryRow(context.Background(), query, args...).Scan(&n)
	assert.NewAborting(t).NoError(err, "count rows")
	return n
}

// TestSecretVaultLogsInOnceAndReusesTheToken pins the token's lifetime: the
// first call logs in and seals the token, the second reuses it, and a static
// definition is read again on every call so a rotation at the path reaches it.
func TestSecretVaultLogsInOnceAndReusesTheToken(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"user": "app-user", "password": "pg-secret-value"})

	env, header := f.resolve(t, context.Background(), "app")
	c.Eq("app-user", env["PGUSER"], "the declared non-secret field")
	c.Eq("pg-secret-value", env["PGPASSWORD"], "the declared secret field")
	c.Eq("env: PGUSER PGPASSWORD (app)", header, "the header names the envs, never a value")
	c.Eq(1, f.fv.loginCount(), "the first call logs in once")

	env, _ = f.resolve(t, context.Background(), "app")
	c.Eq("pg-secret-value", env["PGPASSWORD"], "the second call resolves again")
	c.Eq(1, f.fv.loginCount(), "the second call reuses the sealed token")
	c.Eq(2, f.fv.readCount(), "a static definition is read every call, so a rotation is seen")

	_, token, _, ok, err := f.vr.store.Token(context.Background(), "c_child")
	c.Require().NoError(err, "read the sealed token")
	c.True(ok, "the child's token is live")
	c.NotEmpty(token, "the token is sealed, not dropped")
}

// TestSecretVaultConcurrentFirstCallsLogInOnce pins the per-child lock: eight
// first calls racing for the same child's token produce one Vault login.
func TestSecretVaultConcurrentFirstCallsLogInOnce(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})

	defs := make([]secrets.Definition, 8)
	for i := range defs {
		name := fmt.Sprintf("app-%d", i)
		path := fmt.Sprintf("secret/data/app-%d", i)
		defs[i] = f.putVaultDef(t, name, path, 0, false,
			secrets.Field{Key: "password", Env: "PASSWORD", Scrub: true})
		f.fv.setKV(path, map[string]any{"password": fmt.Sprintf("value-%d-abcdefgh", i)})
	}

	id := secrets.ChildIdentity{ChildID: "c_child", Owner: f.owner, RootID: "c_child"}
	var wg sync.WaitGroup
	errs := make([]error, len(defs))
	for i := range defs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = f.vr.resolve(context.Background(), id, defs[i])
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		c.NoError(err, "concurrent resolve %d", i)
	}
	c.Eq(1, f.fv.loginCount(), "eight concurrent first calls share one login")
}

// TestSecretVaultKVv2UnwrapAndPinnedVersion pins the KV v2 payload: the client
// unwraps data.data and a kv_version on the definition pins the read.
func TestSecretVaultKVv2UnwrapAndPinnedVersion(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 2, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pinned-secret-value"})

	env, _ := f.resolve(t, context.Background(), "app")
	c.Eq("pinned-secret-value", env["PGPASSWORD"], "the KV v2 data.data payload reaches the call")
	c.Eq("2", f.fv.versionFor("secret/data/app"), "kv_version pins the read")
}

// TestSecretVaultFieldErrors pins each field rule's exact text.
func TestSecretVaultFieldErrors(t *testing.T) {
	cases := []struct {
		name   string
		data   map[string]any
		fields []secrets.Field
		want   string
	}{
		{
			name:   "missing",
			data:   map[string]any{"user": "app-user"},
			fields: []secrets.Field{{Key: "user", Env: "PGUSER", Scrub: false}, {Key: "password", Env: "PGPASSWORD", Scrub: true}},
			want:   `secret "app": Vault response has no field "password"`,
		},
		{
			name:   "null",
			data:   map[string]any{"password": nil},
			fields: []secrets.Field{{Key: "password", Env: "PGPASSWORD", Scrub: true}},
			want:   `secret "app": Vault field "password" is not a string`,
		},
		{
			name:   "number",
			data:   map[string]any{"password": float64(7)},
			fields: []secrets.Field{{Key: "password", Env: "PGPASSWORD", Scrub: true}},
			want:   `secret "app": Vault field "password" is not a string`,
		},
		{
			name:   "short",
			data:   map[string]any{"password": "short"},
			fields: []secrets.Field{{Key: "password", Env: "PGPASSWORD", Scrub: true}},
			want:   `secret "app": Vault field "password" is shorter than 8 bytes; mark it scrub:false if it is not secret`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := newVaultFixture(t, []string{"all"})
			f.putVaultDef(t, "app", "secret/data/app", 0, false, tc.fields...)
			f.fv.setKV("secret/data/app", tc.data)

			_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
			ck.Require().Error(err, "a malformed Vault response must refuse the call")
			ck.Eq(tc.want, err.Error(), "the exact refusal text")
		})
	}
}

// TestSecretVaultShortNonSecretValueAllowed pins the exemption: a scrub:false
// field such as a username may be shorter than 8 bytes.
func TestSecretVaultShortNonSecretValueAllowed(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false})
	f.fv.setKV("secret/data/app", map[string]any{"user": "ab"})

	env, _ := f.resolve(t, context.Background(), "app")
	c.Eq("ab", env["PGUSER"], "a declared non-secret value is exempt from the length rule")
}

// TestSecretVaultAllFieldsNames pins all_fields: every string key is exposed
// under SECRET_<NAME>_<KEY>, sorted, and every one of them is scrubbed.
func TestSecretVaultAllFieldsNames(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, true)
	f.fv.setKV("secret/data/app", map[string]any{
		"username": "rafiki-user",
		"password": "pg-secret-value",
		"api_key":  "key-12345678",
	})

	env, header := f.resolve(t, context.Background(), "app")
	c.Eq("rafiki-user", env["SECRET_APP_USERNAME"], "generated env for username")
	c.Eq("pg-secret-value", env["SECRET_APP_PASSWORD"], "generated env for password")
	c.Eq("key-12345678", env["SECRET_APP_API_KEY"], "generated env for api_key")
	c.Eq(3, len(env), "only the response's string keys are exposed")
	c.Eq("env: SECRET_APP_API_KEY SECRET_APP_PASSWORD SECRET_APP_USERNAME (app)", header,
		"the header names the generated envs in sorted order")

	scrub := f.c.scrubOwner(f.owner)
	c.Eq("x [secret:app.SECRET_APP_PASSWORD] y", scrub("x pg-secret-value y"),
		"an all_fields value is scrubbed like a declared secret")
}

// TestSecretVaultDynamicReuse pins a leased credential's reuse: the first call
// reads Vault and stores the row, the second answers from the row with no read.
func TestSecretVaultDynamicReuse(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	def := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "username", Env: "PGUSER", Scrub: true},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/readonly", "lease-1", 3600,
		map[string]any{"username": "vault-user", "password": "vault-password-123"})

	env, _ := f.resolve(t, context.Background(), "db")
	c.Eq("vault-user", env["PGUSER"])
	c.Eq("vault-password-123", env["PGPASSWORD"])
	c.Eq(1, f.fv.readCount(), "the first call reads the credential")

	env, _ = f.resolve(t, context.Background(), "db")
	c.Eq("vault-password-123", env["PGPASSWORD"], "the second call returns the same credential")
	c.Eq(1, f.fv.readCount(), "a live lease is reused, so no second read")

	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND ended_at IS NULL`,
		def.ID), "the lease is one live row")
}

// TestSecretVaultVersionMoveEndsOldLeaseAndRevokes pins the supersede rule: a
// moved definition makes the old row ended and its lease revoked before the new
// one is stored.
func TestSecretVaultVersionMoveEndsOldLeaseAndRevokes(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "username", Env: "PGUSER", Scrub: true},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/readonly", "lease-1", 3600,
		map[string]any{"username": "vault-user", "password": "vault-password-123"})
	f.resolve(t, context.Background(), "db")

	// An edit bumps the version; Vault now issues a second lease.
	moved := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "username", Env: "PGUSER", Scrub: true},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	c.True(moved.Version > 1, "the edit moves the definition's version")
	f.fv.setDynamic("database/creds/readonly", "lease-2", 3600,
		map[string]any{"username": "vault-user", "password": "vault-password-456"})
	env, _ := f.resolve(t, context.Background(), "db")
	c.Eq("vault-password-456", env["PGPASSWORD"], "the moved definition's credential")

	c.ElementsMatch([]string{"lease-1"}, f.fv.revoked(), "the superseded lease is revoked")
	c.Eq(0, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND version = 1 AND ended_at IS NULL`,
		moved.ID), "the superseded row is ended")
	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND version = $2 AND ended_at IS NULL`,
		moved.ID, moved.Version), "the new row is live")
}

// TestSecretVaultRevokeForbiddenWarnsOnceAndEndsRow pins the reduce-noise rule:
// a role without sys/leases/revoke logs that once per (child, definition), and
// the superseded row is still ended so it is not tracked as live.
func TestSecretVaultRevokeForbiddenWarnsOnceAndEndsRow(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})

	var logged bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	f.fv.mu.Lock()
	f.fv.revokeStatus = http.StatusForbidden
	f.fv.mu.Unlock()

	f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/readonly", "lease-1", 3600,
		map[string]any{"password": "vault-password-123"})
	f.resolve(t, context.Background(), "db")

	for i, lease := range []string{"lease-2", "lease-3"} {
		moved := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
			secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
		f.fv.setDynamic("database/creds/readonly", lease, 3600,
			map[string]any{"password": fmt.Sprintf("vault-password-%dxx", i)})
		f.resolve(t, context.Background(), "db")
		c.Eq(0, f.countRows(t,
			`SELECT count(*) FROM conversations.vault_resolution
			 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND version = $2 AND ended_at IS NULL`,
			moved.ID, moved.Version-1), "the superseded row is ended even though the revoke was refused")
	}

	c.Eq(1, strings.Count(logged.String(), "sys/leases/revoke"),
		"the missing capability is logged once, not once per resolve: %s", logged.String())
}

// TestSecretVaultStaticDedupe pins the store's idempotence: resolving the same
// unchanged static value twice leaves one live static row.
func TestSecretVaultStaticDedupe(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})

	f.resolve(t, context.Background(), "app")
	f.resolve(t, context.Background(), "app")
	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE owner = $1 AND child_id IS NULL AND ended_at IS NULL`, f.owner),
		"an unchanged static value is stored once")
}

// TestSecretVaultScrubberKnowsTheValueBeforeReturn pins the ordering invariant:
// the owner's scrub generation has advanced and a scrubber built right after the
// call hides the value, so no output can carry it before the scrubber knows it.
func TestSecretVaultScrubberKnowsTheValueBeforeReturn(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"user": "app-user", "password": "pg-secret-value"})

	f.c.secrets.scrubMu.Lock()
	before := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()

	env, _ := f.resolve(t, context.Background(), "app")

	f.c.secrets.scrubMu.Lock()
	after := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()
	c.True(after > before, "the resolve advanced the generation before it returned (was %d, now %d)", before, after)

	scrub := f.c.scrubOwner(f.owner)
	c.Eq("x [secret:app.PGPASSWORD] y", scrub("x "+env["PGPASSWORD"]+" y"),
		"the scrubber built after the call hides the value, which is what it must know by then")
	c.Eq("x app-user y", scrub("x app-user y"), "a scrub:false field is not hidden")
}

// TestSecretVaultUnconfiguredKeepsPlanARefusal pins the Plan A text byte for
// byte when no runtime is attached.
func TestSecretVaultUnconfiguredKeepsPlanARefusal(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putVaultDef(t, "staging-db", "kv/rafiki/staging-db", 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false})

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"staging-db"})
	c.Require().Error(err, "a Vault definition must be refused without a runtime")
	c.Eq(`secret "staging-db" uses Vault, which is not configured on this daemon`, err.Error(),
		"the Plan A refusal text is unchanged")
}

// TestSecretVaultListStopsMarkingConfiguredVault pins secret_list's marker: a
// Vault definition reads as unavailable until a runtime is attached.
func TestSecretVaultListStopsMarkingConfiguredVault(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})

	infos, err := f.r.List(context.Background())
	c.Require().NoError(err, "List")
	c.Require().Len(infos, 1, "one definition")
	c.True(infos[0].Vault, "an unconfigured Vault definition is marked")

	fv := newFakeVault(t)
	client, err := vault.New(vault.Config{Addr: fv.server.URL, AuthMount: "jwt", Role: "rafiki", HTTPClient: fv.client()})
	c.Require().NoError(err, "vault.New")
	f.attachVault(t, client, newVaultSigner(t))

	infos, err = f.r.List(context.Background())
	c.Require().NoError(err, "List")
	c.False(infos[0].Vault, "a configured Vault definition is not marked unavailable")
}

// TestSecretVaultJWTClaimsComeFromTheStoredRow pins the claim source: the JWT
// names the child's stored owner, child, root and preset, never the owner on the
// caller's context.
func TestSecretVaultJWTClaimsComeFromTheStoredRow(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	c.Require().NoError(f.c.st.Update("c_child", func(s *childstore.Session) {
		s.Labels = map[string]string{childstore.LabelRoot: "c_child", "rafiki/preset": "implementer"}
	}), "record the child's preset label")
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})

	// A call whose context names a different executor owner must not change the
	// identity the daemon signs.
	ctx := execpool.WithOwner(context.Background(), "u-somebody-else")
	f.resolve(t, ctx, "app")

	claims := f.fv.jwtClaims()
	c.Require().NotNil(claims, "the login presented a JWT")
	claim := func(key string) string {
		s, _ := claims[key].(string)
		return s
	}
	c.Eq(f.owner, claim("owner"), "owner is the child's stored owner")
	c.Eq(f.owner, claim("sub"), "sub mirrors owner")
	c.Eq("c_child", claim("child_id"), "child_id is the daemon-stamped child")
	c.Eq("c_child", claim("root_id"), "root_id is the lineage root")
	c.Eq("implementer", claim("preset"), "preset is the child's stored preset")
	c.Eq("rafiki", claim("iss"), "issuer is the configured one")
	c.Eq("rafiki", claim("aud"), "audience is the configured one")
	iat, iatOK := claims["iat"].(float64)
	exp, expOK := claims["exp"].(float64)
	c.True(iatOK && expOK && exp == iat+60, "exp is iat plus sixty seconds: iat=%v exp=%v", claims["iat"], claims["exp"])
}

// TestSecretVaultReadForbiddenNamesThePathNotTheToken pins the 403 text and
// that the token never rides an error.
func TestSecretVaultReadForbiddenNamesThePathNotTheToken(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setReadStatus("secret/data/app", http.StatusForbidden)

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
	c.Require().Error(err, "a 403 must refuse the call")
	c.Eq("secret \"app\": Vault denied secret/data/app for this owner", err.Error(),
		"the refusal names the path and the owner, never the token")
	c.NotStrContains(err.Error(), "vault-token", "the token never appears in the text")
}

// TestSecretVaultReal resolves a KV secret and a database credential against a
// real Vault dev server, which is the only place the JWT auth, the role policy
// and the lease machinery are exercised together.
func TestSecretVaultReal(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN is not set; the real Vault test needs the sealed store and a database")
	}
	const policy = `
path "secret/data/*" { capabilities = ["read", "list"] }
path "database/creds/readonly" { capabilities = ["read"] }
path "sys/leases/revoke" { capabilities = ["update"] }
`
	signer := newVaultSigner(t)
	dev := vaulttest.StartDev(t,
		vaulttest.WithPublicKeyPEM(signer.PublicKeyPEM()),
		vaulttest.WithPolicy("rafiki-test", policy),
	)
	dev.EnableDatabase(t, dsn)

	base := newSecretResolveFixture(t, []string{"all"})
	client, err := vault.New(vault.Config{Addr: dev.Addr, AuthMount: dev.Mount, Role: dev.Role})
	c.Require().NoError(err, "vault.New")
	vr := base.attachVault(t, client, signer)

	// A KV v2 secret under the fixture's owner.
	kvPath := "secret/data/" + base.owner + "/app"
	dev.WriteKV(t, base.owner+"/app", map[string]string{"user": "app-user", "password": "pg-secret-value"})
	base.putVaultDef(t, "app", kvPath, 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	env, header := base.resolve(t, context.Background(), "app")
	c.Eq("app-user", env["PGUSER"], "the KV user")
	c.Eq("pg-secret-value", env["PGPASSWORD"], "the KV password")
	c.Eq("env: PGUSER PGPASSWORD (app)", header, "the header names the envs")
	c.Eq("x [secret:app.PGPASSWORD] y", base.c.scrubOwner(base.owner)("x pg-secret-value y"),
		"the scrubber knows the value by the time the call returns")

	// A leased database credential, reused on the second call.
	base.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "username", Env: "VAULT_DB_USER", Scrub: true},
		secrets.Field{Key: "password", Env: "VAULT_DB_PASSWORD", Scrub: true})
	env, _ = base.resolve(t, context.Background(), "db")
	c.NotEmpty(env["VAULT_DB_USER"], "the database credential has a username")
	c.NotEmpty(env["VAULT_DB_PASSWORD"], "the database credential has a password")
	c.True(len(env["VAULT_DB_PASSWORD"]) >= secrets.MinValueLen, "the password clears the length rule")

	again, _ := base.resolve(t, context.Background(), "db")
	c.Eq(env["VAULT_DB_USER"], again["VAULT_DB_USER"],
		"a second call reuses the live lease, so Vault did not issue another user")

	_, token, _, ok, err := vr.store.Token(context.Background(), "c_child")
	c.Require().NoError(err, "read the sealed token")
	c.True(ok, "the child's Vault token is live")
	c.NotEmpty(token, "the token is sealed in vault_token")
}
