// SPDX-License-Identifier: Apache-2.0

package vault

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Config is one Vault client's wiring.
//
// CACertPEM is optional: when set, those certificates are added to the system
// roots the client trusts. HTTPClient overrides the default transport
// entirely, which is what tests use for an httptest server.
type Config struct {
	Addr       string
	AuthMount  string
	Role       string
	CACertPEM  []byte
	HTTPClient *http.Client
}

// Client talks to one Vault server over its HTTP API. It holds no token: every
// call takes the token it should present, so one client can serve every child
// and the daemon's own login.
type Client struct {
	addr  string
	mount string
	role  string
	hc    *http.Client
}

// Token is what a JWT login returns.
type Token struct {
	Value     string
	Accessor  string
	TTL       time.Duration
	Renewable bool
}

// Secret is a read's payload. Data is already unwrapped: KV v2 reads expose
// data.data, and every other path exposes data. LeaseID is non-empty for a
// dynamic credential, which is what a caller tracks and revokes.
type Secret struct {
	Data          map[string]any
	LeaseID       string
	LeaseDuration time.Duration
	Renewable     bool
}

// Error is Vault's own error response: the HTTP status and its errors array.
// It never carries the request's token or body.
//
// Errors holds the server's raw errors array, which is PEER-CONTROLLED and
// untrusted: a compromised or hostile Vault can echo the JWT it was shown, the
// X-Vault-Token, a lease credential or a resolved value in it. It is retained
// for tests and local diagnosis only and MUST NOT be rendered into an error
// text, a log line, or anything an agent can see. Error() deliberately returns
// a bounded classification of Status and nothing the server sent.
type Error struct {
	Status int
	Errors []string
}

// Error renders the status classification only. Vault's errors array and every
// other peer-controlled identifier (a redirect destination, lease_id, accessor
// or token) is untrusted bytes and is never included.
func (e *Error) Error() string {
	if e == nil {
		return "vault: request failed"
	}
	switch e.Status {
	case http.StatusBadRequest:
		return "vault: bad request"
	case http.StatusUnauthorized:
		return "vault: unauthorized"
	case http.StatusForbidden:
		return "vault: forbidden"
	case http.StatusNotFound:
		return "vault: not found"
	case http.StatusTooManyRequests:
		return "vault: rate limited"
	}
	return fmt.Sprintf("vault: request failed with status %d", e.Status)
}

// IsForbidden reports whether err is Vault answering 403.
func IsForbidden(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusForbidden
}

// IsNotFound reports whether err is Vault answering 404.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

// New validates the address and builds the client. An empty address is an
// error rather than a lazily failing client: a daemon with Vault enabled must
// not start into a state where every read fails.
func New(cfg Config) (*Client, error) {
	raw := strings.TrimSpace(cfg.Addr)
	if raw == "" {
		return nil, errors.New("vault: no address configured")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("vault: parse address: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("vault: address scheme %q is not http or https", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("vault: address has no host")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
		if len(cfg.CACertPEM) > 0 {
			pool, err := x509.SystemCertPool()
			if err != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM(cfg.CACertPEM) {
				return nil, errors.New("vault: CA bundle holds no PEM certificate")
			}
			transport := &http.Transport{}
			if base, ok := http.DefaultTransport.(*http.Transport); ok {
				transport = base.Clone()
			}
			transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			hc.Transport = transport
		}
	}
	// The caller's client is copied before the redirect policy is installed,
	// so a supplied client is not mutated. Go strips Authorization on a
	// cross-host redirect but not X-Vault-Token, and it replays a 307/308
	// body, so a foreign destination must be refused rather than followed.
	safe := *hc
	safe.CheckRedirect = refuseForeignRedirect
	hc = &safe
	return &Client{
		addr:  u.Scheme + "://" + u.Host + u.Path,
		mount: strings.Trim(cfg.AuthMount, "/"),
		role:  cfg.Role,
		hc:    hc,
	}, nil
}

// ErrRedirectRefused is the refusal to follow a redirect off the configured
// origin. It names no destination: the Location header is the peer's bytes.
var ErrRedirectRefused = errors.New("vault: refusing to follow a redirect to another origin")

// refuseForeignRedirect permits a redirect only to the same scheme, host and
// port as the original request. Any other destination is an error, never a
// followed request: the token header and a login body would otherwise leave
// the daemon's trust boundary. The refusal never names the destination, which
// a hostile server controls.
func refuseForeignRedirect(req *http.Request, via []*http.Request) error {
	if len(via) == 0 {
		return errors.New("vault: refusing a redirect with no originating request")
	}
	if len(via) >= 10 {
		return errors.New("vault: stopped after 10 redirects")
	}
	origin := via[0].URL
	if req.URL.Scheme != origin.Scheme || req.URL.Host != origin.Host {
		return ErrRedirectRefused
	}
	return nil
}

// Login exchanges a signed JWT for a Vault token at the configured auth mount.
func (c *Client) Login(ctx context.Context, jwt string) (Token, error) {
	if c.mount == "" {
		return Token{}, errors.New("vault: no auth mount configured")
	}
	if c.role == "" {
		return Token{}, errors.New("vault: no auth role configured")
	}
	var resp struct {
		Auth struct {
			ClientToken   string `json:"client_token"`
			Accessor      string `json:"accessor"`
			LeaseDuration int64  `json:"lease_duration"`
			Renewable     bool   `json:"renewable"`
		} `json:"auth"`
	}
	body := map[string]string{"role": c.role, "jwt": jwt}
	if err := c.do(ctx, http.MethodPost, c.path("v1", "auth", c.mount, "login"), "", nil, body, &resp); err != nil {
		return Token{}, err
	}
	if resp.Auth.ClientToken == "" {
		return Token{}, errors.New("vault: login response carries no client token")
	}
	return Token{
		Value:     resp.Auth.ClientToken,
		Accessor:  resp.Auth.Accessor,
		TTL:       seconds(resp.Auth.LeaseDuration),
		Renewable: resp.Auth.Renewable,
	}, nil
}

// Read fetches one Vault path. A kvVersion above zero pins a KV v2 version.
func (c *Client) Read(ctx context.Context, token, path string, kvVersion int64) (Secret, error) {
	q := url.Values{}
	if kvVersion > 0 {
		q.Set("version", strconv.FormatInt(kvVersion, 10))
	}
	var resp struct {
		LeaseID       string          `json:"lease_id"`
		LeaseDuration int64           `json:"lease_duration"`
		Renewable     bool            `json:"renewable"`
		Data          json.RawMessage `json:"data"`
	}
	if err := c.do(ctx, http.MethodGet, c.path("v1", path), token, q, nil, &resp); err != nil {
		return Secret{}, err
	}
	data := map[string]any{}
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		if IsKVv2Path(path) {
			var kv struct {
				Data map[string]any `json:"data"`
			}
			if err := json.Unmarshal(resp.Data, &kv); err != nil {
				// The body is the server's bytes: report the local path, never
				// the decoder's text, which can quote a byte of the payload.
				return Secret{}, fmt.Errorf("vault: response for %q held malformed data", path)
			}
			if kv.Data != nil {
				data = kv.Data
			}
		} else {
			if err := json.Unmarshal(resp.Data, &data); err != nil {
				return Secret{}, fmt.Errorf("vault: response for %q held malformed data", path)
			}
			if data == nil {
				data = map[string]any{}
			}
		}
	}
	return Secret{
		Data:          data,
		LeaseID:       resp.LeaseID,
		LeaseDuration: seconds(resp.LeaseDuration),
		Renewable:     resp.Renewable,
	}, nil
}

// RenewSelf extends the caller's own token and returns its new TTL.
func (c *Client) RenewSelf(ctx context.Context, token string) (time.Duration, error) {
	var resp struct {
		Auth struct {
			LeaseDuration int64 `json:"lease_duration"`
		} `json:"auth"`
	}
	if err := c.do(ctx, http.MethodPost, c.path("v1", "auth", "token", "renew-self"), token, nil, nil, &resp); err != nil {
		return 0, err
	}
	return seconds(resp.Auth.LeaseDuration), nil
}

// RenewLease extends one dynamic lease and returns its new TTL.
func (c *Client) RenewLease(ctx context.Context, token, leaseID string) (time.Duration, error) {
	var resp struct {
		LeaseDuration int64 `json:"lease_duration"`
	}
	body := map[string]string{"lease_id": leaseID}
	if err := c.do(ctx, http.MethodPut, c.path("v1", "sys", "leases", "renew"), token, nil, body, &resp); err != nil {
		return 0, err
	}
	return seconds(resp.LeaseDuration), nil
}

// RevokeLease revokes one dynamic lease, which is what ends the credential it
// issued.
func (c *Client) RevokeLease(ctx context.Context, token, leaseID string) error {
	body := map[string]string{"lease_id": leaseID}
	return c.do(ctx, http.MethodPut, c.path("v1", "sys", "leases", "revoke"), token, nil, body, nil)
}

// RevokeSelf revokes the caller's own token, and with it every lease the token
// created.
func (c *Client) RevokeSelf(ctx context.Context, token string) error {
	return c.do(ctx, http.MethodPost, c.path("v1", "auth", "token", "revoke-self"), token, nil, nil, nil)
}

// ListKV lists one level of a KV v2 mount. Keys that name a folder end in "/".
func (c *Client) ListKV(ctx context.Context, token, mount, path string) ([]string, error) {
	q := url.Values{"list": {"true"}}
	var resp struct {
		Data struct {
			Keys []string `json:"keys"`
		} `json:"data"`
	}
	if err := c.do(ctx, http.MethodGet, c.kvPath(mount, "metadata", path), token, q, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Data.Keys, nil
}

// KVMetadata returns a KV v2 entry's custom metadata. Values that are not JSON
// strings are skipped: only string metadata is useful to a definition.
func (c *Client) KVMetadata(ctx context.Context, token, mount, path string) (map[string]string, error) {
	var resp struct {
		Data struct {
			CustomMetadata map[string]any `json:"custom_metadata"`
		} `json:"data"`
	}
	if err := c.do(ctx, http.MethodGet, c.kvPath(mount, "metadata", path), token, nil, nil, &resp); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(resp.Data.CustomMetadata))
	for k, v := range resp.Data.CustomMetadata {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out, nil
}

// IsKVv2Path reports whether path is a KV v2 read path: its second segment is
// "data".
func IsKVv2Path(path string) bool {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	return len(parts) >= 2 && parts[1] == "data"
}

// path joins and escapes the segments of one request path.
func (c *Client) path(segments ...string) string {
	escaped := make([]string, 0, len(segments))
	for _, seg := range segments {
		for _, part := range strings.Split(strings.Trim(seg, "/"), "/") {
			if part == "" {
				continue
			}
			escaped = append(escaped, url.PathEscape(part))
		}
	}
	return c.addr + "/" + strings.Join(escaped, "/")
}

// kvPath builds a path under a KV mount, omitting an empty leaf so a root list
// does not end in a bare slash.
func (c *Client) kvPath(mount, kind, path string) string {
	return c.path("v1", mount, kind, path)
}

// do performs one request. It never logs, and it never puts the token or the
// request body into an error.
func (c *Client) do(ctx context.Context, method, endpoint, token string, q url.Values, body, out any) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("vault: encode request body: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	if len(q) > 0 {
		sep := "?"
		if strings.Contains(endpoint, "?") {
			sep = "&"
		}
		endpoint += sep + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return fmt.Errorf("vault: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("X-Vault-Token", token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("vault: %s %s: %w", method, req.URL.Path, transportError(err))
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("vault: read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeError(resp.StatusCode, raw)
	}
	if out == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("vault: %s response was not valid JSON", method)
	}
	return nil
}

// transportError reduces a failed round trip to a local classification. A
// *url.Error can carry a URL taken from a redirect's Location header (or the
// raw header when it does not parse), and that is the peer's bytes, so its
// text is never forwarded. Cancellation and timeout stay distinguishable,
// because a caller acts on those.
func transportError(err error) error {
	switch {
	case errors.Is(err, ErrRedirectRefused):
		return ErrRedirectRefused
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("vault: request canceled: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("vault: request timed out: %w", context.DeadlineExceeded)
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		// The inner error can be a net error naming the configured origin, but
		// it can equally be a redirect parse error quoting the Location header,
		// so the text is dropped rather than guessed at.
		return errors.New("vault: request to Vault failed")
	}
	return err
}

// decodeError keeps only Vault's errors array so a proxy's page cannot smuggle
// a secret into an error; the array itself is untrusted and is never rendered
// (see Error).
func decodeError(status int, raw []byte) error {
	var env struct {
		Errors []string `json:"errors"`
	}
	_ = json.Unmarshal(raw, &env)
	return &Error{Status: status, Errors: env.Errors}
}

func seconds(n int64) time.Duration {
	if n <= 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}
