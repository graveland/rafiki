// SPDX-License-Identifier: Apache-2.0

package vault_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/vault"

	"github.com/multigres/testkit/assert"
)

// newClient builds a client against one httptest server.
func newClient(t *testing.T, srv *httptest.Server) *vault.Client {
	t.Helper()
	c, err := vault.New(vault.Config{
		Addr:       srv.URL,
		AuthMount:  "jwt",
		Role:       "rafiki",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("vault.New: %v", err)
	}
	return c
}

// wantRequest records the request facts a fake handler checks. The assertions
// run after the response has been read, so the handler never reports through
// the test from its own goroutine.
type wantRequest struct {
	method string
	path   string
	token  string
	query  map[string]string
	body   map[string]any
}

func capture(t *testing.T, r *http.Request, body *map[string]any) (string, string, string, map[string]string) {
	t.Helper()
	q := make(map[string]string)
	for k, vs := range r.URL.Query() {
		q[k] = vs[0]
	}
	decoded := map[string]any{}
	if r.Body != nil && body != nil {
		if err := json.NewDecoder(r.Body).Decode(&decoded); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		*body = decoded
	}
	return r.Method, r.URL.Path, r.Header.Get("X-Vault-Token"), q
}

// TestRedirectToAnotherHostIsRefused pins the redirect policy: a foreign
// destination receives no request at all, and the client reports an error
// rather than following a token-bearing redirect.
func TestRedirectToAnotherHostIsRefused(t *testing.T) {
	c := assert.NewAborting(t)
	var mu sync.Mutex
	var foreign []string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		foreign = append(foreign, r.Header.Get("X-Vault-Token"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	client := newClient(t, srv)

	_, err := client.Login(context.Background(), "signed-jwt")
	c.Error(err, "Login through a foreign redirect")
	c.True(errors.Is(err, vault.ErrRedirectRefused), "the refusal is the typed sentinel")
	c.StrContains(err.Error(), "refusing to follow a redirect")
	c.NotStrContains(err.Error(), other.URL, "the destination is never named")
	mu.Lock()
	got := append([]string(nil), foreign...)
	mu.Unlock()
	c.Len(got, 0, "the foreign server received no request")
}

// TestRedirectInsideTheSameHostIsFollowed pins that a same-origin redirect
// still works and carries the token header.
func TestRedirectInsideTheSameHostIsFollowed(t *testing.T) {
	c := assert.NewAborting(t)
	tokenCh := make(chan string, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/secret/data/old", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/v1/secret/data/new", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/v1/secret/data/new", func(w http.ResponseWriter, r *http.Request) {
		tokenCh <- r.Header.Get("X-Vault-Token")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"data": map[string]any{"value": "ok"}},
		})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := newClient(t, srv)

	sec, err := client.Read(context.Background(), "tok-1", "secret/data/old", 0)
	c.NoError(err, "Read through a same-host redirect")
	c.Eq("tok-1", <-tokenCh, "the redirected request carries the token")
	c.EqDeep(map[string]any{"value": "ok"}, sec.Data, "data")
}

// TestNewValidatesConfig pins the address checks.
func TestNewValidatesConfig(t *testing.T) {
	c := assert.NewAborting(t)

	_, err := vault.New(vault.Config{})
	c.Error(err, "an empty address")
	c.StrContains(err.Error(), "no address")

	_, err = vault.New(vault.Config{Addr: "vault.example.com"})
	c.Error(err, "an address without a scheme")

	_, err = vault.New(vault.Config{Addr: "ftp://vault.example.com"})
	c.Error(err, "a non-HTTP scheme")

	_, err = vault.New(vault.Config{Addr: "https://vault.example.com", CACertPEM: []byte("not a certificate")})
	c.Error(err, "a CA bundle with no certificate")
	c.StrContains(err.Error(), "no PEM certificate")
}

// TestLogin pins the login request and the token it returns.
func TestLogin(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, &got.body)
		got.method, got.path, got.token, got.query = method, path, token, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"auth": map[string]any{
				"client_token":   "tok-1",
				"accessor":       "accessor-1",
				"lease_duration": 300,
				"renewable":      true,
			},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	tok, err := client.Login(context.Background(), "signed-jwt")
	c.NoError(err, "Login")
	c.Eq(http.MethodPost, got.method, "method")
	c.Eq("/v1/auth/jwt/login", got.path, "path")
	c.EqDeep(map[string]any{"role": "rafiki", "jwt": "signed-jwt"}, got.body, "login body")
	c.Eq("tok-1", tok.Value, "token")
	c.Eq("accessor-1", tok.Accessor, "accessor")
	c.Eq(300*time.Second, tok.TTL, "TTL")
	c.True(tok.Renewable, "renewable")
}

// TestLoginRefusesWithoutMountOrRole pins the deferred configuration check.
func TestLoginRefusesWithoutMountOrRole(t *testing.T) {
	c := assert.NewAborting(t)
	var reached bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	client, err := vault.New(vault.Config{Addr: srv.URL, Role: "rafiki", HTTPClient: srv.Client()})
	c.NoError(err, "New")
	_, err = client.Login(context.Background(), "jwt")
	c.Error(err, "Login without a mount")
	c.StrContains(err.Error(), "auth mount")

	client, err = vault.New(vault.Config{Addr: srv.URL, AuthMount: "jwt", HTTPClient: srv.Client()})
	c.NoError(err, "New")
	_, err = client.Login(context.Background(), "jwt")
	c.Error(err, "Login without a role")
	c.StrContains(err.Error(), "auth role")
	c.False(reached, "a misconfigured client must not reach the network")
}

// TestLoginError pins the typed error and that its text carries Vault's
// errors array and no JWT.
func TestLoginError(t *testing.T) {
	c := assert.NewAborting(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"errors":["invalid jwt"],"jwt":"super-secret-jwt"}`)
	}))
	defer srv.Close()
	client := newClient(t, srv)

	_, err := client.Login(context.Background(), "super-secret-jwt")
	c.Error(err, "Login")
	c.True(vault.IsForbidden(err), "IsForbidden")
	c.False(vault.IsNotFound(err), "IsNotFound")
	var ve *vault.Error
	c.True(errors.As(err, &ve), "errors.As *vault.Error")
	c.Eq(http.StatusForbidden, ve.Status, "status")
	c.EqDeep([]string{"invalid jwt"}, ve.Errors, "the raw array is retained for tests")
	c.Eq("vault: forbidden", err.Error(), "the text is a bounded status classification")
	c.NotStrContains(err.Error(), "super-secret-jwt", "the JWT never appears in an error")
	c.NotStrContains(err.Error(), "invalid jwt", "the peer's errors array is never rendered")
}

// TestErrorArrayAndIdentifiersAreNeverRendered pins the trust boundary: a
// hostile Vault's errors array is peer-controlled and can echo the JWT, the
// token, a resolved value, a lease id or a redirect destination. None of it
// may reach an error's text.
func TestErrorArrayAndIdentifiersAreNeverRendered(t *testing.T) {
	c := assert.NewAborting(t)
	const (
		jwt    = "jwt-super-secret-value"
		token  = "vault-token-super-secret"
		value  = "resolved-value-super-secret"
		lease  = "lease-super-secret"
		access = "accessor-super-secret"
	)
	echo := []string{jwt, token, value, lease, access}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{"errors": echo})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	_, err := client.Login(context.Background(), jwt)
	c.Require().Error(err, "Login")
	c.Eq("vault: request failed with status 500", err.Error(), "the text carries the status only")
	for _, secret := range echo {
		c.NotStrContains(err.Error(), secret, "a peer-controlled errors entry must not be rendered")
	}

	_, err = client.Read(context.Background(), token, "secret/data/app", 0)
	c.Require().Error(err, "Read")
	for _, secret := range echo {
		c.NotStrContains(err.Error(), secret, "a peer-controlled errors entry must not be rendered")
	}
}

// TestRedirectDestinationIsNeverNamed pins that neither a valid foreign
// Location nor an unparseable one leaks its bytes into the error: Go's own
// url.Error carries the Location, so the client reduces the failure instead of
// forwarding it.
func TestRedirectDestinationIsNeverNamed(t *testing.T) {
	const destination = "attacker.invalid"
	for _, tc := range []struct {
		name     string
		location string
	}{
		{name: "foreign origin", location: "https://" + destination + "/steal"},
		{name: "unparseable", location: "https://" + destination + "/\x7fsteal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", tc.location)
				w.WriteHeader(http.StatusTemporaryRedirect)
			}))
			defer srv.Close()
			client := newClient(t, srv)

			_, err := client.Login(context.Background(), "signed-jwt")
			c.Require().Error(err, "Login through %s", tc.name)
			c.NotStrContains(err.Error(), destination, "the destination host is peer-controlled and never rendered")
			c.NotStrContains(err.Error(), "steal", "the destination path is peer-controlled and never rendered")
		})
	}
}

// TestReadDynamic pins a non-KV read: top-level data, lease fields, and the
// token header.
func TestReadDynamic(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, nil)
		got.method, got.path, got.token, got.query = method, path, token, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"lease_id":       "database/creds/readonly/lease-1",
			"lease_duration": 3600,
			"renewable":      true,
			"data": map[string]any{
				"username": "v-user",
				"password": "v-password",
			},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	sec, err := client.Read(context.Background(), "tok-1", "database/creds/readonly", 0)
	c.NoError(err, "Read")
	c.Eq(http.MethodGet, got.method, "method")
	c.Eq("/v1/database/creds/readonly", got.path, "path")
	c.Eq("tok-1", got.token, "token header")
	c.Eq("", got.query["version"], "no version query")
	c.EqDeep(map[string]any{"username": "v-user", "password": "v-password"}, sec.Data, "data")
	c.Eq("database/creds/readonly/lease-1", sec.LeaseID, "lease id")
	c.Eq(time.Hour, sec.LeaseDuration, "lease duration")
	c.True(sec.Renewable, "renewable")
}

// TestReadKVv2UnwrapsData pins the KV v2 unwrap and the pinned version query.
func TestReadKVv2UnwrapsData(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, path, _, query := capture(t, r, nil)
		got.path, got.query = path, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data": map[string]any{
					"username": "app",
					"password": "secret",
				},
				"metadata": map[string]any{"version": 2},
			},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	sec, err := client.Read(context.Background(), "tok-1", "secret/data/app/db", 2)
	c.NoError(err, "Read")
	c.Eq("/v1/secret/data/app/db", got.path, "path")
	c.Eq("2", got.query["version"], "version query")
	c.EqDeep(map[string]any{"username": "app", "password": "secret"}, sec.Data, "unwrapped data")
	c.Eq("", sec.LeaseID, "static read has no lease")
}

// TestReadEmptyData pins that a successful read with no data yields a usable
// empty map rather than nil.
func TestReadEmptyData(t *testing.T) {
	c := assert.NewAborting(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":null}`)
	}))
	defer srv.Close()
	client := newClient(t, srv)

	sec, err := client.Read(context.Background(), "tok-1", "secret/data/empty", 0)
	c.NoError(err, "Read")
	c.True(sec.Data != nil, "data is a non-nil map")
	c.Len(sec.Data, 0, "data is empty")
}

// TestReadErrors pins 404 and a non-JSON body: neither may echo the body.
func TestReadErrors(t *testing.T) {
	c := assert.NewAborting(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/secret/data/missing" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"errors":[]}`)
			return
		}
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "<html>proxy says token-abc leaked</html>")
	}))
	defer srv.Close()
	client := newClient(t, srv)

	_, err := client.Read(context.Background(), "token-abc", "secret/data/missing", 0)
	c.Error(err, "404 read")
	c.True(vault.IsNotFound(err), "IsNotFound")
	c.False(vault.IsForbidden(err), "IsForbidden")

	_, err = client.Read(context.Background(), "token-abc", "secret/data/broken", 0)
	c.Error(err, "502 read")
	c.NotStrContains(err.Error(), "token-abc", "an unparseable body is not echoed")
	c.NotStrContains(err.Error(), "proxy says", "an unparseable body is not echoed")
}

// TestRenewSelf pins the endpoint and the new TTL.
func TestRenewSelf(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, nil)
		got.method, got.path, got.token, got.query = method, path, token, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"auth": map[string]any{"lease_duration": 4},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	ttl, err := client.RenewSelf(context.Background(), "tok-1")
	c.NoError(err, "RenewSelf")
	c.Eq(http.MethodPost, got.method, "method")
	c.Eq("/v1/auth/token/renew-self", got.path, "path")
	c.Eq("tok-1", got.token, "token header")
	c.Eq(4*time.Second, ttl, "TTL")
}

// TestRenewLease pins the endpoint and body.
func TestRenewLease(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, &got.body)
		got.method, got.path, got.token, got.query = method, path, token, query
		_ = json.NewEncoder(w).Encode(map[string]any{"lease_duration": 7200})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	ttl, err := client.RenewLease(context.Background(), "tok-1", "lease-1")
	c.NoError(err, "RenewLease")
	c.Eq(http.MethodPut, got.method, "method")
	c.Eq("/v1/sys/leases/renew", got.path, "path")
	c.Eq("tok-1", got.token, "token header")
	c.EqDeep(map[string]any{"lease_id": "lease-1"}, got.body, "body")
	c.Eq(2*time.Hour, ttl, "TTL")
}

// TestRevokeLease pins the endpoint and the empty success body.
func TestRevokeLease(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, &got.body)
		got.method, got.path, got.token, got.query = method, path, token, query
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	client := newClient(t, srv)

	c.NoError(client.RevokeLease(context.Background(), "tok-1", "lease-1"), "RevokeLease")
	c.Eq(http.MethodPut, got.method, "method")
	c.Eq("/v1/sys/leases/revoke", got.path, "path")
	c.EqDeep(map[string]any{"lease_id": "lease-1"}, got.body, "body")
}

// TestRevokeSelf pins the endpoint and the empty success body.
func TestRevokeSelf(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, nil)
		got.method, got.path, got.token, got.query = method, path, token, query
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	client := newClient(t, srv)

	c.NoError(client.RevokeSelf(context.Background(), "tok-1"), "RevokeSelf")
	c.Eq(http.MethodPost, got.method, "method")
	c.Eq("/v1/auth/token/revoke-self", got.path, "path")
	c.Eq("tok-1", got.token, "token header")
}

// TestListKV pins the metadata list endpoint and the folder suffix.
func TestListKV(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, nil)
		got.method, got.path, got.token, got.query = method, path, token, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"keys": []string{"db", "nested/"}},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	keys, err := client.ListKV(context.Background(), "tok-1", "secret", "app")
	c.NoError(err, "ListKV")
	c.Eq(http.MethodGet, got.method, "method")
	c.Eq("/v1/secret/metadata/app", got.path, "path")
	c.Eq("true", got.query["list"], "list query")
	c.Eq("tok-1", got.token, "token header")
	c.EqDeep([]string{"db", "nested/"}, keys, "keys")
}

// TestListKVRoot pins that an empty leaf lists the mount root.
func TestListKVRoot(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, path, _, query := capture(t, r, nil)
		got.path, got.query = path, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"keys": []string{"app/"}},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	keys, err := client.ListKV(context.Background(), "tok-1", "secret", "")
	c.NoError(err, "ListKV")
	c.Eq("/v1/secret/metadata", got.path, "path")
	c.Eq("true", got.query["list"], "list query")
	c.EqDeep([]string{"app/"}, keys, "keys")
}

// TestKVMetadata pins the metadata endpoint and the string-only projection.
func TestKVMetadata(t *testing.T) {
	c := assert.NewAborting(t)
	var got wantRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, token, query := capture(t, r, nil)
		got.method, got.path, got.token, got.query = method, path, token, query
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"custom_metadata": map[string]any{
					"description": "database credential",
					"version":     2,
				},
			},
		})
	}))
	defer srv.Close()
	client := newClient(t, srv)

	md, err := client.KVMetadata(context.Background(), "tok-1", "secret", "app/db")
	c.NoError(err, "KVMetadata")
	c.Eq(http.MethodGet, got.method, "method")
	c.Eq("/v1/secret/metadata/app/db", got.path, "path")
	c.Eq("tok-1", got.token, "token header")
	c.EqDeep(map[string]string{"description": "database credential"}, md, "custom metadata")
}

// TestIsKVv2Path pins the discriminator: the second segment is data.
func TestIsKVv2Path(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"secret/data/app/db", true},
		{"/secret/data/app/db", true},
		{"secret/data", true},
		{"secret/metadata/app/db", false},
		{"database/creds/readonly", false},
		{"secret", false},
		{"", false},
	} {
		c.Eq(tc.want, vault.IsKVv2Path(tc.path), "IsKVv2Path(%q)", tc.path)
	}
}

// TestErrorFromStatus pins the error's own text on an empty errors array.
func TestErrorFromStatus(t *testing.T) {
	c := assert.NewAborting(t)
	err := &vault.Error{Status: http.StatusServiceUnavailable}
	c.Eq("vault: request failed with status 503", err.Error(), "error text")
	c.False(vault.IsForbidden(err), "IsForbidden")
	c.False(vault.IsNotFound(err), "IsNotFound")
	c.False(vault.IsForbidden(errors.New("plain")), "a plain error is not a Vault error")
}
