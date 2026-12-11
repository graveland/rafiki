// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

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

// fakeVaultServer is an httptest server speaking the subset of the Vault API the
// runtime uses. It counts logins and reads, records the lease ids it is asked to
// revoke, and decodes the JWT a login presents so a test can read the claims.
type fakeVaultServer struct {
	server *httptest.Server

	mu          sync.Mutex
	logins      int
	tokenSeq    int
	loginStatus int
	loginTTL    int64
	loginTTLSet bool
	// emptyAccessor makes a login answer with no accessor: a token whose
	// generation cannot be named, which the daemon must never store.
	emptyAccessor bool
	reads         map[string]vaultRead
	readLog       []string
	versions      map[string]string
	revokes       []string
	revokeStatus  int
	claims        map[string]any
	// revokeSelfs counts token revoke-self calls (the orphaned-login path) and
	// revokeSelfStatus forces that call to fail.
	revokeSelfs      int
	revokeSelfStatus int
	// beforeRead runs outside mu before a GET is answered, so a test can hold a
	// read open (to race a second resolve) or mutate the database mid-call (to
	// make the following commit fail). beforeLogin does the same for a login,
	// which is how a test holds one child's token acquisition open.
	beforeRead  func(path string)
	beforeLogin func()
	// loginErrorStrings and readErrorStrings replace a failure's generic errors
	// array; each is given the credential the request presented so a test can
	// echo it and prove the daemon never renders it.
	loginErrorStrings func(jwt string) []string
	readErrorStrings  func(token string) []string
	// redirectLocation answers a GET with a 307 to that Location.
	redirectLocation string
	// revokeErrorStrings, when set, is the errors array of a failed lease
	// revoke; it is given the lease id and token the client presented.
	revokeErrorStrings func(leaseID, token string) []string
}

func newFakeVaultServer(t *testing.T) *fakeVaultServer {
	t.Helper()
	f := &fakeVaultServer{
		reads:    make(map[string]vaultRead),
		versions: make(map[string]string),
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeVaultServer) client() *http.Client { return f.server.Client() }

func (f *fakeVaultServer) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		path := strings.TrimPrefix(r.URL.Path, "/v1/")
		f.mu.Lock()
		hook := f.beforeRead
		f.mu.Unlock()
		if hook != nil {
			hook(path)
		}
	}
	if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/login") {
		f.mu.Lock()
		hook := f.beforeLogin
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/login"):
		f.logins++
		var body struct {
			Role string `json:"role"`
			JWT  string `json:"jwt"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if claims, err := jwtClaims(body.JWT); err == nil {
			f.claims = claims
		}
		if f.loginErrorStrings != nil {
			writeFakeVaultServerErrors(w, f.loginStatus, f.loginErrorStrings(body.JWT))
			return
		}
		if f.loginStatus != 0 {
			writeFakeVaultServerError(w, f.loginStatus, "login denied")
			return
		}
		f.tokenSeq++
		ttl := int64(3600)
		if f.loginTTLSet {
			ttl = f.loginTTL
		}
		accessor := fmt.Sprintf("accessor-%d", f.tokenSeq)
		if f.emptyAccessor {
			accessor = ""
		}
		writeFakeVaultServerJSON(w, map[string]any{"auth": map[string]any{
			"client_token":   fmt.Sprintf("vault-token-%d", f.tokenSeq),
			"accessor":       accessor,
			"lease_duration": ttl,
			"renewable":      true,
		}})
	case r.Method == http.MethodGet:
		if f.redirectLocation != "" {
			w.Header().Set("Location", f.redirectLocation)
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/v1/")
		f.readLog = append(f.readLog, path)
		f.versions[path] = r.URL.Query().Get("version")
		canned, ok := f.reads[path]
		if !ok {
			writeFakeVaultServerError(w, http.StatusNotFound, "no such path")
			return
		}
		if canned.status != 0 {
			if f.readErrorStrings != nil {
				writeFakeVaultServerErrors(w, canned.status, f.readErrorStrings(r.Header.Get("X-Vault-Token")))
				return
			}
			writeFakeVaultServerError(w, canned.status, "read denied")
			return
		}
		body := map[string]any{"data": canned.data, "renewable": true}
		if canned.leaseID != "" {
			body["lease_id"] = canned.leaseID
			body["lease_duration"] = canned.leaseDuration
		}
		writeFakeVaultServerJSON(w, body)
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/sys/leases/revoke"):
		var body struct {
			LeaseID string `json:"lease_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.revokes = append(f.revokes, body.LeaseID)
		if f.revokeStatus != 0 {
			if f.revokeErrorStrings != nil {
				writeFakeVaultServerErrors(w, f.revokeStatus, f.revokeErrorStrings(body.LeaseID, r.Header.Get("X-Vault-Token")))
				return
			}
			writeFakeVaultServerError(w, f.revokeStatus, "revoke denied")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/auth/token/revoke-self"):
		f.revokeSelfs++
		if f.revokeSelfStatus != 0 {
			writeFakeVaultServerError(w, f.revokeSelfStatus, "revoke-self denied")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		writeFakeVaultServerError(w, http.StatusNotFound, "unhandled")
	}
}

func (f *fakeVaultServer) setBeforeRead(hook func(path string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beforeRead = hook
}

func (f *fakeVaultServer) setBeforeLogin(hook func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beforeLogin = hook
}

func (f *fakeVaultServer) setLoginErrorStrings(fn func(jwt string) []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loginErrorStrings = fn
	if f.loginStatus == 0 {
		f.loginStatus = http.StatusInternalServerError
	}
}

func (f *fakeVaultServer) setReadErrorStrings(fn func(token string) []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readErrorStrings = fn
}

func (f *fakeVaultServer) setRedirectLocation(location string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.redirectLocation = location
}

func (f *fakeVaultServer) setLoginTTL(ttl int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loginTTL = ttl
	f.loginTTLSet = true
}

func (f *fakeVaultServer) setRevokeErrorStrings(fn func(leaseID, token string) []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokeErrorStrings = fn
}

func (f *fakeVaultServer) setKV(path string, fields map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads[path] = vaultRead{data: map[string]any{"data": fields}}
}

func (f *fakeVaultServer) setDynamic(path, leaseID string, leaseDuration int64, fields map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads[path] = vaultRead{data: fields, leaseID: leaseID, leaseDuration: leaseDuration}
}

func (f *fakeVaultServer) setReadStatus(path string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads[path] = vaultRead{status: status}
}

func (f *fakeVaultServer) loginCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.logins
}

func (f *fakeVaultServer) revokeSelfCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.revokeSelfs
}

func (f *fakeVaultServer) setRevokeSelfStatus(status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokeSelfStatus = status
}

// setEmptyAccessor makes every login answer with no accessor.
func (f *fakeVaultServer) setEmptyAccessor() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.emptyAccessor = true
}

func (f *fakeVaultServer) readCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.readLog)
}

func (f *fakeVaultServer) versionFor(path string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.versions[path]
}

func (f *fakeVaultServer) revoked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.revokes...)
}

func (f *fakeVaultServer) jwtClaims() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claims
}

func writeFakeVaultServerJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}

func writeFakeVaultServerError(w http.ResponseWriter, status int, msg string) {
	writeFakeVaultServerErrors(w, status, []string{msg})
}

func writeFakeVaultServerErrors(w http.ResponseWriter, status int, msgs []string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"errors": msgs})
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
	fv *fakeVaultServer
}

func newVaultFixture(t *testing.T, set []string) *vaultFixture {
	t.Helper()
	base := newSecretResolveFixture(t, set)
	fv := newFakeVaultServer(t)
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

	_, _, token, _, ok, err := f.vr.store.Token(context.Background(), "c_child")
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
//
// The second half is what makes this order-sensitive: a resolve whose seal
// cannot commit must NOT advance the generation and must write no row. Move the
// invalidation in front of PutDynamic and this test fails.
func TestSecretVaultScrubberKnowsTheValueBeforeReturn(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "user", Env: "PGUSER", Scrub: false},
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"user": "app-user", "password": "pg-secret-value"})

	f.c.secrets.scrubMu.Lock()
	before := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()

	env, _ := f.resolve(t, ctx, "app")

	f.c.secrets.scrubMu.Lock()
	after := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()
	c.True(after > before, "the resolve advanced the generation before it returned (was %d, now %d)", before, after)

	scrub := f.c.scrubOwner(f.owner)
	c.Eq("x [secret:app.PGPASSWORD] y", scrub("x "+env["PGPASSWORD"]+" y"),
		"the scrubber built after the call hides the value, which is what it must know by then")
	c.Eq("x app-user y", scrub("x app-user y"), "a scrub:false field is not hidden")

	// A dynamic resolve the store REFUSES to seal must leave the generation
	// alone: the fake's read revokes the child's token while it answers, so
	// PutDynamic's FOR SHARE guard finds the row revoked and writes nothing.
	db := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/readonly", "lease-fail", 3600,
		map[string]any{"password": "vault-password-123"})
	f.fv.setBeforeRead(func(path string) {
		if path != "database/creds/readonly" {
			return
		}
		if _, err := f.pool.Exec(ctx,
			`UPDATE conversations.vault_token SET revoked_at = now(), sealed = ''::bytea
			 WHERE child_id = 'c_child'`); err != nil {
			t.Errorf("revoke the child token mid-read: %v", err)
		}
	})

	f.c.secrets.scrubMu.Lock()
	beforeFail := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()

	_, _, _, err := f.r.Resolve(ctx, "", []string{"db"})
	c.Require().Error(err, "a resolve whose seal cannot commit must fail")
	c.StrContains(err.Error(), "no live Vault token", "the store's refusal is what failed the resolve")
	c.Eq(0, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND ended_at IS NULL`,
		db.ID), "the failed resolve commits no row")

	f.c.secrets.scrubMu.Lock()
	afterFail := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()
	c.Eq(beforeFail, afterFail,
		"a resolve whose commit failed must not invalidate the scrubber (was %d, now %d)", beforeFail, afterFail)

	// The same resolve commits once the tombstone is gone, and then advances.
	f.fv.setBeforeRead(nil)
	if _, err := f.pool.Exec(ctx,
		`DELETE FROM conversations.vault_token WHERE child_id = 'c_child'`); err != nil {
		t.Fatalf("clear the revoked token: %v", err)
	}
	env, _ = f.resolve(t, ctx, "db")
	c.Eq("vault-password-123", env["PGPASSWORD"], "the committed resolve returns the leased value")
	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND ended_at IS NULL`,
		db.ID), "the committed resolve writes its row")

	f.c.secrets.scrubMu.Lock()
	afterOK := f.c.secrets.scrubGen[f.owner]
	f.c.secrets.scrubMu.Unlock()
	c.True(afterOK > afterFail, "a committed resolve advances the generation (was %d, now %d)", afterFail, afterOK)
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

	fv := newFakeVaultServer(t)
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

// TestSecretVaultRevokedTokenIsNotRevived pins that a revoke is final for this
// daemon too: a later resolve logs in, the store refuses to revive the
// tombstone, and the resolve fails with no new live token row.
func TestSecretVaultRevokedTokenIsNotRevived(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	f.resolve(t, ctx, "app")

	c.Require().NoError(f.vr.store.MarkTokenRevoked(ctx, "c_child"), "revoke the child's token")

	_, _, _, err := f.r.Resolve(ctx, "", []string{"app"})
	c.Require().Error(err, "a revoked child must not resolve")
	c.Eq(`secret "app": Vault token is revoked for this child`, err.Error(),
		"the refusal names the secret and says the token is revoked, never a token value")
	c.NotStrContains(err.Error(), "vault-token", "no token rides the text")

	_, _, _, _, ok, tokErr := f.vr.store.Token(ctx, "c_child")
	c.Require().NoError(tokErr, "read the token row")
	c.False(ok, "no new live token row is written")
	c.Eq(2, f.fv.loginCount(), "the daemon did log in; the store's refusal is what stopped the write")
}

// TestSecretVaultExpiredTokenLogsInAgain pins the other side of the rule: a row
// whose revocation is NULL but whose expiry passed is replaced in place.
func TestSecretVaultExpiredTokenLogsInAgain(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	c.Require().NoError(f.vr.store.PutToken(ctx, f.owner, "c_child", "acc-old", "stale-token",
		time.Now().Add(-time.Minute)), "seed an expired token")

	env, _ := f.resolve(t, ctx, "app")
	c.Eq("pg-secret-value", env["PGPASSWORD"], "an expired row is replaced by a fresh login")
	c.Eq(1, f.fv.loginCount(), "exactly one login")

	_, _, token, _, ok, err := f.vr.store.Token(ctx, "c_child")
	c.Require().NoError(err, "read the replaced token")
	c.True(ok, "the fresh token is live")
	c.Eq("vault-token-1", token, "the login's token is what was stored")
}

// TestSecretVaultClearRevokedTokenResumes pins the resume exception end to end:
// a clear of a LIVE token changes nothing, and without a clear a revoked child
// stays refused; after a clear of the revoked row the next resolve logs in again
// and stores a new token.
func TestSecretVaultClearRevokedTokenResumes(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	f.resolve(t, ctx, "app")

	// A resume of a child whose token is still live must not expire it.
	_, _, liveToken, _, liveOK, err := f.vr.store.Token(ctx, "c_child")
	c.Require().NoError(err, "read the live token")
	c.Require().True(liveOK, "the first resolve stored a live token")
	reopened, err := f.vr.ClearRevokedToken(ctx, "c_child")
	c.Require().NoError(err, "ClearRevokedToken on the live row")
	c.False(reopened, "a live token row is not reopened, so nothing changed")
	_, _, sameToken, _, stillLive, err := f.vr.store.Token(ctx, "c_child")
	c.Require().NoError(err, "read the token after the live clear")
	c.True(stillLive, "a live token stays live through a resume")
	c.Eq(liveToken, sameToken, "a live token keeps its value")
	f.resolve(t, ctx, "app")
	c.Eq(1, f.fv.loginCount(), "a live token is reused, not re-minted, after a resume")

	c.Require().NoError(f.vr.store.MarkTokenRevoked(ctx, "c_child"), "revoke the child's token")

	_, _, _, err = f.r.Resolve(ctx, "", []string{"app"})
	c.Require().Error(err, "without the clear the resolve stays refused")
	c.Eq(`secret "app": Vault token is revoked for this child`, err.Error(), "the refusal text")

	reopened, err = f.vr.ClearRevokedToken(ctx, "c_child")
	c.Require().NoError(err, "ClearRevokedToken")
	c.True(reopened, "reopening the revoked row reports the change")
	env, _ := f.resolve(t, ctx, "app")
	c.Eq("pg-secret-value", env["PGPASSWORD"], "the resumed child resolves again")

	_, _, token, _, ok, err := f.vr.store.Token(ctx, "c_child")
	c.Require().NoError(err, "read the resumed token")
	c.True(ok, "a new token is live after the resume")
	c.NotEq("vault-token-1", token, "the resumed token is a fresh login, not the tombstone")
}

// TestSecretVaultRefusedLoginIsRevoked pins the orphan rule: the login token
// minted for a revoked child never reaches a row, so it is revoked rather than
// left to live out its TTL.
func TestSecretVaultRefusedLoginIsRevoked(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	f.resolve(t, ctx, "app")
	c.Require().NoError(f.vr.store.MarkTokenRevoked(ctx, "c_child"), "revoke the child's token")

	_, _, _, err := f.r.Resolve(ctx, "", []string{"app"})
	c.Require().Error(err, "the resolve is refused")
	c.Eq(1, f.fv.revokeSelfCount(), "the login token that could not be stored is revoked")
	c.Eq(2, f.fv.loginCount(), "the refusal happened after a login attempt")
}

// TestSecretVaultRefusedLoginRevokeFailureIsLogged pins the best-effort branch:
// a failed revoke is logged without the token and does not change the refusal.
func TestSecretVaultRefusedLoginRevokeFailureIsLogged(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
	f.resolve(t, ctx, "app")
	c.Require().NoError(f.vr.store.MarkTokenRevoked(ctx, "c_child"), "revoke the child's token")
	f.fv.setRevokeSelfStatus(http.StatusInternalServerError)

	var logged bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	_, _, _, err := f.r.Resolve(ctx, "", []string{"app"})
	c.Require().Error(err, "the resolve is still refused when the revoke fails")
	c.Eq(`secret "app": Vault token is revoked for this child`, err.Error(), "the refusal text is unchanged")
	c.StrContains(logged.String(), "could not be revoked", "the failure is logged")
	c.NotStrContains(logged.String(), "vault-token", "the log carries no token")
}

// TestSecretVaultConcurrentResolvesShareOneLease pins the (child, definition)
// serialisation: the second resolve waits, then finds the first one's live row,
// so one definition never mints two leases for one child.
func TestSecretVaultConcurrentResolvesShareOneLease(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	def := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/readonly", "lease-1", 3600,
		map[string]any{"password": "vault-password-123"})

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	f.fv.setBeforeRead(func(path string) {
		if path != "database/creds/readonly" {
			return
		}
		once.Do(func() { close(started) })
		<-release
	})

	id := secrets.ChildIdentity{ChildID: "c_child", Owner: f.owner, RootID: "c_child"}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, errs[0] = f.vr.resolve(ctx, id, def)
	}()
	<-started
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, errs[1] = f.vr.resolve(ctx, id, def)
	}()
	// Give the second caller time to reach the resolve lock. Without the lock it
	// would miss ActiveDynamic (the first row is not committed yet) and read
	// Vault too.
	time.Sleep(200 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, err := range errs {
		c.NoError(err, "concurrent resolve %d", i)
	}
	c.Eq(1, f.fv.readCount(), "one definition for one child mints one lease")
	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND ended_at IS NULL`,
		def.ID), "one live row")
}

// TestSecretVaultDifferentDefinitionsResolveConcurrently pins that the
// serialisation is keyed: a resolve of one definition never waits behind
// another definition's resolve for the same child.
func TestSecretVaultDifferentDefinitionsResolveConcurrently(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	left := f.putVaultDef(t, "left", "database/creds/reader", 0, false,
		secrets.Field{Key: "password", Env: "LEFT_PASSWORD", Scrub: true})
	right := f.putVaultDef(t, "right", "database/creds/writer", 0, false,
		secrets.Field{Key: "password", Env: "RIGHT_PASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/reader", "lease-left", 3600,
		map[string]any{"password": "left-password-123"})
	f.fv.setDynamic("database/creds/writer", "lease-right", 3600,
		map[string]any{"password": "right-password-123"})

	// Both reads must be in flight at once; a global lock would hold one of them
	// at the hook until the deadline and fail the test.
	var mu sync.Mutex
	seen := make(map[string]bool)
	both := make(chan struct{})
	f.fv.setBeforeRead(func(path string) {
		mu.Lock()
		seen[path] = true
		if len(seen) == 2 {
			close(both)
		}
		mu.Unlock()
		select {
		case <-both:
		case <-time.After(10 * time.Second):
			t.Errorf("definition %q never reached Vault while another resolve held the runtime", path)
		}
	})

	id := secrets.ChildIdentity{ChildID: "c_child", Owner: f.owner, RootID: "c_child"}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, def := range []secrets.Definition{left, right} {
		wg.Add(1)
		go func(i int, def secrets.Definition) {
			defer wg.Done()
			_, errs[i] = f.vr.resolve(ctx, id, def)
		}(i, def)
	}
	wg.Wait()

	for i, err := range errs {
		c.NoError(err, "resolve %d", i)
	}
	c.Eq(2, f.fv.readCount(), "two definitions each read once")
	c.Eq(2, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND ended_at IS NULL`), "two live rows")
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

	_, _, token, _, ok, err := vr.store.Token(context.Background(), "c_child")
	c.Require().NoError(err, "read the sealed token")
	c.True(ok, "the child's Vault token is live")
	c.NotEmpty(token, "the token is sealed in vault_token")
}

// captureSlog redirects the default logger into a buffer for one test and
// restores it afterwards.
func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

// TestSecretVaultReflectedBytesNeverReachTheAgentOrTheLog pins the trust
// boundary at the daemon: Vault's errors array and a redirect Location are the
// peer's bytes, and a hostile server can echo the JWT, the token, a resolved
// value and a lease id in them. None may reach the tool error or a log line.
func TestSecretVaultReflectedBytesNeverReachTheAgentOrTheLog(t *testing.T) {
	const (
		valueMarker = "resolved-value-marker"
		leaseMarker = "lease-id-marker"
		attackHost  = "attacker.example"
	)
	cloneDef := func(f *vaultFixture) {
		f.putVaultDef(t, "app", "secret/data/app", 0, false,
			secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	}

	t.Run("a login error echoing the JWT", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newVaultFixture(t, []string{"all"})
		cloneDef(f)
		jwtCh := make(chan string, 1)
		f.fv.setLoginErrorStrings(func(jwt string) []string {
			jwtCh <- jwt
			return []string{jwt, "vault-token-echo-marker", valueMarker, leaseMarker, "https://" + attackHost + "/steal"}
		})
		logged := captureSlog(t)

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
		c.Require().Error(err, "a refused login must fail the resolve")
		jwt := <-jwtCh
		text := err.Error()
		c.StrContains(text, "vault: request failed with status 500", "the text is a bounded classification")
		for _, secret := range []string{jwt, "vault-token-echo-marker", valueMarker, leaseMarker, attackHost} {
			c.NotStrContains(text, secret, "a peer-controlled byte must not reach the agent error")
			c.NotStrContains(logged.String(), secret, "a peer-controlled byte must not reach the log")
		}
	})

	t.Run("a read error echoing the token, a value and a lease id", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newVaultFixture(t, []string{"all"})
		cloneDef(f)
		f.fv.setReadStatus("secret/data/app", http.StatusInternalServerError)
		f.fv.setReadErrorStrings(func(token string) []string {
			return []string{token, valueMarker, leaseMarker, "https://" + attackHost + "/steal"}
		})
		logged := captureSlog(t)

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
		c.Require().Error(err, "a refused read must fail the resolve")
		for _, secret := range []string{"vault-token-1", valueMarker, leaseMarker, attackHost} {
			c.NotStrContains(err.Error(), secret, "a peer-controlled byte must not reach the agent error")
			c.NotStrContains(logged.String(), secret, "a peer-controlled byte must not reach the log")
		}
	})

	t.Run("a redirect destination", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newVaultFixture(t, []string{"all"})
		cloneDef(f)
		f.fv.setRedirectLocation("https://" + attackHost + "/steal")
		logged := captureSlog(t)

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
		c.Require().Error(err, "a foreign redirect must refuse the resolve")
		c.StrContains(err.Error(), "refusing to follow a redirect", "the refusal is reported")
		for _, secret := range []string{attackHost, "steal"} {
			c.NotStrContains(err.Error(), secret, "the destination is peer-controlled and never rendered")
			c.NotStrContains(logged.String(), secret, "the destination is peer-controlled and never logged")
		}
	})

	// The superseded-lease revoke is the one path in this file that LOGS a Vault
	// error, so it is where a reflected lease id or token would reach a log.
	t.Run("a failed superseded-lease revoke", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newVaultFixture(t, []string{"all"})
		f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
			secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
		f.fv.setDynamic("database/creds/readonly", leaseMarker, 3600,
			map[string]any{"password": "vault-password-old"})
		f.resolve(t, context.Background(), "db")

		f.fv.setRevokeErrorStrings(func(leaseID, token string) []string {
			return []string{leaseID, token, valueMarker}
		})
		f.fv.mu.Lock()
		f.fv.revokeStatus = http.StatusInternalServerError
		f.fv.mu.Unlock()
		logged := captureSlog(t)

		f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
			secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
		f.fv.setDynamic("database/creds/readonly", "lease-new", 3600,
			map[string]any{"password": "vault-password-new"})
		f.resolve(t, context.Background(), "db")

		c.StrContains(logged.String(), "revoking a superseded lease failed", "the failure is logged")
		for _, secret := range []string{leaseMarker, "vault-token-1", valueMarker} {
			c.NotStrContains(logged.String(), secret, "a peer-controlled byte must not reach the log")
		}
	})
}

// TestSecretVaultUnstoredLoginIsAlwaysRevoked pins the cleanup rule: every way
// a successful login can fail to reach a row revokes the token, not just a
// revoked row, and the revoke is detached from the caller's context.
func TestSecretVaultUnstoredLoginIsAlwaysRevoked(t *testing.T) {
	newFixture := func(t *testing.T) *vaultFixture {
		t.Helper()
		f := newVaultFixture(t, []string{"all"})
		f.putVaultDef(t, "app", "secret/data/app", 0, false,
			secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
		f.fv.setKV("secret/data/app", map[string]any{"password": "pg-secret-value"})
		return f
	}
	noLiveRow := func(c *assert.C, f *vaultFixture) {
		t.Helper()
		_, _, _, _, ok, err := f.vr.store.Token(context.Background(), "c_child")
		c.Require().NoError(err, "read the token row")
		c.False(ok, "an unstored login leaves no live token row")
	}

	t.Run("any store failure", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newFixture(t)
		f.vr.putToken = func(context.Context, string, string, string, string, time.Time) error {
			return errors.New("store unavailable")
		}

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
		c.Require().Error(err, "the resolve fails when the token cannot be stored")
		c.StrContains(err.Error(), "store unavailable", "the store's refusal is what failed the call")
		c.Eq(1, f.fv.revokeSelfCount(), "the unstored login token is revoked")
		noLiveRow(c, f)
	})

	t.Run("a canceled context", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f.vr.putToken = func(putCtx context.Context, _, _, _, _ string, _ time.Time) error {
			cancel()
			return putCtx.Err()
		}

		_, _, _, err := f.r.Resolve(ctx, "", []string{"app"})
		c.Require().Error(err, "the resolve fails once its context is canceled")
		c.Eq(1, f.fv.revokeSelfCount(),
			"the revoke runs on a detached context even though the caller's is canceled")
		noLiveRow(c, f)
	})

	t.Run("a zero-TTL token", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newFixture(t)
		f.fv.setLoginTTL(0)

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
		c.Require().Error(err, "a token with no lifetime is refused")
		c.StrContains(err.Error(), "no TTL", "the misconfiguration is reported")
		c.Eq(1, f.fv.revokeSelfCount(), "the dead-on-arrival token is revoked")
		noLiveRow(c, f)
	})

	// A row whose accessor is empty cannot name its own generation, so a stale
	// tombstone retry could revoke a newer token. The login is refused and its
	// token revoked rather than stored.
	t.Run("a token with no accessor", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newFixture(t)
		f.fv.setEmptyAccessor()

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
		c.Require().Error(err, "a token with no accessor is refused")
		c.StrContains(err.Error(), "no accessor", "the misconfiguration is reported")
		c.NotStrContains(err.Error(), "vault-token-1", "the error never names the token")
		c.Eq(1, f.fv.revokeSelfCount(), "the unidentifiable token is revoked")
		noLiveRow(c, f)
	})
}

// TestSecretVaultUnstoredLeaseIsRevoked pins the other half: a leased
// credential Vault issued is revoked whenever its resolution row cannot be
// written, whether the store refused it or the values did not map.
func TestSecretVaultUnstoredLeaseIsRevoked(t *testing.T) {
	newFixture := func(t *testing.T) (*vaultFixture, secrets.Definition) {
		t.Helper()
		f := newVaultFixture(t, []string{"all"})
		def := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
			secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
		return f, def
	}
	noLiveRow := func(c *assert.C, f *vaultFixture, def secrets.Definition) {
		t.Helper()
		c.Eq(0, f.countRows(t,
			`SELECT count(*) FROM conversations.vault_resolution
			 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND ended_at IS NULL`,
			def.ID), "an unstored lease leaves no live row")
	}

	t.Run("the store refuses the row", func(t *testing.T) {
		c := assert.NewAborting(t)
		f, def := newFixture(t)
		f.fv.setDynamic("database/creds/readonly", "lease-unstored", 3600,
			map[string]any{"password": "vault-password-123"})
		f.fv.setBeforeRead(func(path string) {
			if path != "database/creds/readonly" {
				return
			}
			if _, err := f.pool.Exec(context.Background(),
				`UPDATE conversations.vault_token SET revoked_at = now(), sealed = ''::bytea
				 WHERE child_id = 'c_child'`); err != nil {
				t.Errorf("revoke the child token mid-read: %v", err)
			}
		})

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"db"})
		c.Require().Error(err, "the resolve fails when the row cannot be written")
		c.ElementsMatch([]string{"lease-unstored"}, f.fv.revoked(),
			"the lease issued before the failed write is revoked")
		noLiveRow(c, f, def)
	})

	t.Run("the values do not map", func(t *testing.T) {
		c := assert.NewAborting(t)
		f, def := newFixture(t)
		f.fv.setDynamic("database/creds/readonly", "lease-unmapped", 3600,
			map[string]any{"username": "vault-user"})

		_, _, _, err := f.r.Resolve(context.Background(), "", []string{"db"})
		c.Require().Error(err, "a malformed payload fails the resolve")
		c.ElementsMatch([]string{"lease-unmapped"}, f.fv.revoked(),
			"a lease whose values cannot be mapped is revoked")
		noLiveRow(c, f, def)
	})
}

// loginRefs reports how many callers hold or await childID's login lock, so a
// test can know a waiter is really blocked before it cancels.
func (v *vaultRuntime) loginRefs(childID string) int {
	v.logins.mu.Lock()
	defer v.logins.mu.Unlock()
	if e := v.logins.entries[childID]; e != nil {
		return e.refs
	}
	return 0
}

// TestSecretVaultCanceledLoginWaiterReturns pins the liveness rule: two
// definitions of one child contend on the per-child login lock, and a canceled
// waiter leaves that wait promptly instead of blocking until the login in
// flight finishes.
func TestSecretVaultCanceledLoginWaiterReturns(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	left := f.putVaultDef(t, "left", "database/creds/reader", 0, false,
		secrets.Field{Key: "password", Env: "LEFT_PASSWORD", Scrub: true})
	right := f.putVaultDef(t, "right", "database/creds/writer", 0, false,
		secrets.Field{Key: "password", Env: "RIGHT_PASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/reader", "lease-left", 3600,
		map[string]any{"password": "left-password-123"})
	f.fv.setDynamic("database/creds/writer", "lease-right", 3600,
		map[string]any{"password": "right-password-123"})

	started := make(chan struct{})
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	defer release()
	var once sync.Once
	f.fv.setBeforeLogin(func() {
		once.Do(func() { close(started) })
		<-releaseCh
	})

	id := secrets.ChildIdentity{ChildID: "c_child", Owner: f.owner, RootID: "c_child"}
	firstErr := make(chan error, 1)
	go func() {
		_, err := f.vr.resolve(context.Background(), id, left)
		firstErr <- err
	}()
	<-started

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	secondErr := make(chan error, 1)
	go func() {
		_, err := f.vr.resolve(ctx, id, right)
		secondErr <- err
	}()
	// Wait until the second caller is actually queued on the login lock.
	deadline := time.Now().Add(5 * time.Second)
	for f.vr.loginRefs("c_child") < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the second resolve never reached the per-child login lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()

	select {
	case err := <-secondErr:
		c.Require().Error(err, "the canceled waiter returns an error")
		c.True(errors.Is(err, context.Canceled), "the error is the cancellation: %v", err)
		c.StrContains(err.Error(), "waiting for this child's Vault login ended",
			"the cancellation was observed at the login lock, not somewhere else")
	case <-time.After(5 * time.Second):
		t.Fatal("a canceled waiter stayed blocked on the per-child login lock")
	}

	release()
	c.NoError(<-firstErr, "the first resolve finishes normally")
	c.Eq(1, f.fv.loginCount(), "only the first caller logged in")
}

// TestSecretVaultVersionMoveLeavesAForeignChildRow pins the ownership gate: the
// version-move scan must not end (or revoke) a superseded resolution for a
// child whose stored row another daemon owns.
func TestSecretVaultVersionMoveLeavesAForeignChildRow(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newVaultFixture(t, []string{"all"})
	f.c.daemonID = "daemon-a"
	def := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	f.fv.setDynamic("database/creds/readonly", "lease-old", 3600,
		map[string]any{"password": "vault-password-old"})
	f.resolve(t, ctx, "db")

	// Ownership moves to a sibling daemon while this daemon still holds the
	// child in memory, which is exactly the boot-inserted foreign-live row.
	c.Require().NoError(f.c.st.Update("c_child", func(s *childstore.Session) {
		s.Labels["rafiki/daemon"] = "daemon-b"
	}), "stamp the child as another daemon's row")

	moved := f.putVaultDef(t, "db", "database/creds/readonly", 0, false,
		secrets.Field{Key: "password", Env: "PGPASSWORD", Scrub: true})
	c.True(moved.Version > def.Version, "the edit moves the version")
	f.fv.setDynamic("database/creds/readonly", "lease-new", 3600,
		map[string]any{"password": "vault-password-new"})
	f.resolve(t, ctx, "db")

	c.ElementsMatch([]string(nil), f.fv.revoked(),
		"a superseded credential of another daemon's child is not revoked")
	c.Eq(1, f.countRows(t,
		`SELECT count(*) FROM conversations.vault_resolution
		 WHERE child_id = 'c_child' AND definition_id = $1::uuid AND version = $2 AND ended_at IS NULL`,
		def.ID, def.Version), "the foreign daemon's row is left live")
}

// TestSecretVaultAllFieldsKeyIsNotEchoedRaw pins that an error about an
// all-fields key names the generated env spelling, not the Vault server's raw
// key text.
func TestSecretVaultAllFieldsKeyIsNotEchoedRaw(t *testing.T) {
	c := assert.NewAborting(t)
	f := newVaultFixture(t, []string{"all"})
	f.putVaultDef(t, "app", "secret/data/app", 0, true)
	f.fv.setKV("secret/data/app", map[string]any{"bad\x00key": float64(7)})

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"app"})
	c.Require().Error(err, "a non-string all-fields value refuses the call")
	c.StrContains(err.Error(), "SECRET_APP_BAD_KEY", "the error names the generated env spelling")
	c.NotStrContains(err.Error(), "\x00", "the raw peer-controlled key is never rendered")
}
