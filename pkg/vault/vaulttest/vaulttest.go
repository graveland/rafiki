// SPDX-License-Identifier: Apache-2.0

// Package vaulttest starts a disposable Vault dev server for the tests that
// exercise the real Vault API. It is not used by production code.
//
// The tests run only with RAFIKI_TEST_VAULT=1. When the variable is set and
// the binary (RAFIKI_TEST_VAULT_BIN, default "vault") is missing the helper
// FAILS, because a gate that silently skipped every real-Vault test would
// report a green run that never proved anything.
package vaulttest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/vault"
)

// Config is the dev server's Vault configuration. The defaults match
// rafikid's: the jwt auth mount at jwt, role rafiki, issuer and audience
// rafiki, and KV v2 at secret/.
type Config struct {
	// Mount is the jwt auth mount path.
	Mount string
	// Role is the jwt auth role the tests log in with.
	Role string
	// PublicKeyPEM is the Ed25519 PKIX public key Vault validates JWTs
	// against. When empty, StartDev generates a Signer and exposes it on Dev.
	PublicKeyPEM string
	// Issuer is the bound_issuer the auth mount enforces.
	Issuer string
	// Audience is the role's bound aud claim.
	Audience string
	// TokenPeriod sets the role's token_period. Zero leaves it unset, which
	// gives Vault's default TTL.
	TokenPeriod time.Duration
	// Policies are the role's token_policies.
	Policies []string
	// PolicyName and PolicyHCL install one ACL policy before the role is
	// created and add PolicyName to the role's policies.
	PolicyName string
	PolicyHCL  string
	// KVPath is the KV v2 mount to enable.
	KVPath string
}

// Option changes one Config field.
type Option func(*Config)

// WithPublicKeyPEM installs the given PEM as Vault's validation key.
func WithPublicKeyPEM(pem string) Option { return func(c *Config) { c.PublicKeyPEM = pem } }

// WithIssuer sets the bound_issuer.
func WithIssuer(issuer string) Option { return func(c *Config) { c.Issuer = issuer } }

// WithAudience sets the role's bound audience.
func WithAudience(audience string) Option { return func(c *Config) { c.Audience = audience } }

// WithTokenPeriod sets the role's token_period.
func WithTokenPeriod(period time.Duration) Option { return func(c *Config) { c.TokenPeriod = period } }

// WithRole sets the jwt auth role name.
func WithRole(role string) Option { return func(c *Config) { c.Role = role } }

// WithAuthMount sets the jwt auth mount path.
func WithAuthMount(mount string) Option { return func(c *Config) { c.Mount = mount } }

// WithPolicies sets the role's token policies.
func WithPolicies(policies ...string) Option {
	return func(c *Config) { c.Policies = append([]string(nil), policies...) }
}

// WithPolicy installs one ACL policy named name with the given HCL before the
// role is created and grants it to the role.
func WithPolicy(name, hcl string) Option {
	return func(c *Config) {
		c.PolicyName = name
		c.PolicyHCL = hcl
	}
}

// Dev is one running dev server.
type Dev struct {
	// Addr is the server's HTTP base URL, for example "http://127.0.0.1:41234".
	Addr string
	// RootToken is the dev server's root token.
	RootToken string
	// Mount is the jwt auth mount.
	Mount string
	// Role is the jwt auth role.
	Role string
	// KVPath is the KV v2 mount.
	KVPath string
	// Signer is the signer whose key Vault validates when StartDev generated
	// the key. It is nil when the caller supplied PublicKeyPEM.
	Signer *vault.Signer
}

// StartDev starts a Vault dev server and configures jwt auth, the login role
// and KV v2. It skips the test when RAFIKI_TEST_VAULT is not 1 and fails when
// the binary is missing.
func StartDev(t *testing.T, opts ...Option) *Dev {
	t.Helper()
	if os.Getenv("RAFIKI_TEST_VAULT") != "1" {
		t.Skip("RAFIKI_TEST_VAULT is not set to 1; skipping the real-Vault test")
	}
	cfg := Config{
		Mount:    "jwt",
		Role:     "rafiki",
		Issuer:   "rafiki",
		Audience: "rafiki",
		KVPath:   "secret",
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	var signer *vault.Signer
	if cfg.PublicKeyPEM == "" {
		seed, err := vault.GenerateSeed()
		if err != nil {
			t.Fatalf("generate a Vault JWT signing seed: %v", err)
		}
		signer, err = vault.SignerFromSeed(seed)
		if err != nil {
			t.Fatalf("build the Vault JWT signer: %v", err)
		}
		cfg.PublicKeyPEM = signer.PublicKeyPEM()
	}

	binary := os.Getenv("RAFIKI_TEST_VAULT_BIN")
	if binary == "" {
		binary = "vault"
	}
	path, err := exec.LookPath(binary)
	if err != nil {
		t.Fatalf("RAFIKI_TEST_VAULT=1 but %q (set RAFIKI_TEST_VAULT_BIN to the binary) was not found on PATH: %v", binary, err)
	}

	d, cmd, _, err := launch(t, path, 20*time.Second)
	if err != nil {
		t.Fatalf("%v", err)
	}
	t.Cleanup(func() { terminate(cmd) })
	d.Mount = cfg.Mount
	d.Role = cfg.Role
	d.KVPath = cfg.KVPath
	d.Signer = signer
	d.post(t, "/v1/sys/auth/"+cfg.Mount, map[string]any{
		"type":        "jwt",
		"description": "rafiki tests",
	})
	d.post(t, "/v1/auth/"+cfg.Mount+"/config", map[string]any{
		"jwt_validation_pubkeys": []string{cfg.PublicKeyPEM},
		"bound_issuer":           cfg.Issuer,
	})
	if cfg.PolicyHCL != "" {
		name := cfg.PolicyName
		if name == "" {
			name = "rafiki-test"
		}
		d.post(t, "/v1/sys/policies/acl/"+name, map[string]any{"policy": cfg.PolicyHCL})
		cfg.Policies = append(cfg.Policies, name)
	}
	role := map[string]any{
		"role_type":       "jwt",
		"user_claim":      "owner",
		"bound_audiences": []string{cfg.Audience},
		"token_policies":  cfg.Policies,
	}
	if cfg.TokenPeriod > 0 {
		role["token_period"] = cfg.TokenPeriod.String()
	}
	d.post(t, "/v1/auth/"+cfg.Mount+"/role/"+cfg.Role, role)
	if err := d.postErr("/v1/sys/mounts/"+cfg.KVPath, map[string]any{"type": "kv", "options": map[string]string{"version": "2"}}); err != nil {
		if !strings.Contains(err.Error(), "path is already in use") {
			t.Fatalf("enable KV v2 at %s: %v", cfg.KVPath, err)
		}
		version, verr := d.mountVersion(cfg.KVPath)
		if verr != nil {
			t.Fatalf("read the existing mount at %s: %v", cfg.KVPath, verr)
		}
		if version != "2" {
			t.Fatalf("%s is already mounted as KV version %q, want version 2", cfg.KVPath, version)
		}
	}
	return d
}

// WriteKV writes one KV v2 entry at path, relative to the KV mount.
func (d *Dev) WriteKV(t *testing.T, path string, values map[string]string) {
	t.Helper()
	d.post(t, "/v1/"+d.KVPath+"/data/"+strings.Trim(path, "/"), map[string]any{"data": values})
}

// WriteKVMetadata sets one KV v2 entry's custom metadata at path, relative to
// the KV mount.
func (d *Dev) WriteKVMetadata(t *testing.T, path string, metadata map[string]string) {
	t.Helper()
	d.post(t, "/v1/"+d.KVPath+"/metadata/"+strings.Trim(path, "/"), map[string]any{"custom_metadata": metadata})
}

// PutPolicy installs one ACL policy.
func (d *Dev) PutPolicy(t *testing.T, name, hcl string) {
	t.Helper()
	d.post(t, "/v1/sys/policies/acl/"+name, map[string]any{"policy": hcl})
}

// EnableDatabase mounts the database secrets engine at database/, configures a
// postgres connection from dsn, and creates the role readonly. The creation
// statement makes a login role whose password Vault substitutes, with the
// expiration Vault substitutes too.
func (d *Dev) EnableDatabase(t *testing.T, dsn string) {
	t.Helper()
	d.post(t, "/v1/sys/mounts/database", map[string]any{"type": "database"})
	d.post(t, "/v1/database/config/postgres", map[string]any{
		"plugin_name":       "postgresql-database-plugin",
		"connection_url":    dsn,
		"verify_connection": true,
		"allowed_roles":     []string{"readonly"},
	})
	d.post(t, "/v1/database/roles/readonly", map[string]any{
		"db_name": "postgres",
		"creation_statements": []string{
			`CREATE ROLE "{{name}}" WITH LOGIN PASSWORD '{{password}}' VALID UNTIL '{{expiration}}';`,
		},
		"revocation_statements": []string{`DROP ROLE IF EXISTS "{{name}}";`},
		"default_ttl":           "1h",
		"max_ttl":               "24h",
	})
}

// syncBuffer is a mutex-guarded capture of a child process's stderr. The
// process keeps writing while a failed start reads the tail, so an
// unsynchronised bytes.Buffer would race with os/exec's copy goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends one chunk under the lock.
func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// tail returns the last n bytes under the lock.
func (b *syncBuffer) tail(n int) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw := b.buf.Bytes()
	if len(raw) > n {
		raw = raw[len(raw)-n:]
	}
	return string(raw)
}

// launch starts the binary and waits for sys/health. On a failed start it
// kills and reaps the process before reading the captured stderr, so the error
// can name what the server said without racing a live writer. The caller owns
// the process on success.
func launch(t *testing.T, binary string, timeout time.Duration) (*Dev, *exec.Cmd, *syncBuffer, error) {
	t.Helper()
	addr := freeAddr(t)
	root := randomHex(t, 32)
	stderr := &syncBuffer{}
	cmd := exec.Command(binary, "server", "-dev", "-dev-root-token-id="+root, "-dev-listen-address="+addr)
	// The server runs in its own process group so killing it also reaps any
	// child holding the stderr pipe, which is what lets Wait return promptly.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdout = io.Discard
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return nil, nil, stderr, fmt.Errorf("start %s: %w", binary, err)
	}
	d := &Dev{Addr: "http://" + addr, RootToken: root}
	if err := waitHealthy(d, timeout, stderr); err != nil {
		terminate(cmd)
		return d, nil, stderr, err
	}
	return d, cmd, stderr, nil
}

// terminate kills the server's process group and reaps it. A plain
// Process.Kill would leave a child that inherited stderr alive, and Wait would
// block on the open pipe until that child exits.
func terminate(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	_ = cmd.Wait()
}

// waitHealthy polls sys/health until the dev server answers active or the
// deadline passes.
func waitHealthy(d *Dev, timeout time.Duration, stderr *syncBuffer) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.Addr+"/v1/sys/health", nil)
		if err != nil {
			cancel()
			return fmt.Errorf("build the Vault health request: %w", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				cancel()
				return nil
			}
			last = fmt.Errorf("sys/health: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		} else {
			last = err
		}
		cancel()
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("dev Vault did not become healthy at %s: %v\n%s", d.Addr, last, stderr.tail(4096))
}

// post performs one root-token request and fails the test on a non-2xx answer.
func (d *Dev) post(t *testing.T, path string, body any) {
	t.Helper()
	if err := d.postErr(path, body); err != nil {
		t.Fatal(err)
	}
}

// postErr performs one root-token POST. Its error names the path and Vault's
// errors array, never the request body.
func (d *Dev) postErr(path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode %s body: %w", path, err)
	}
	req, err := http.NewRequest(http.MethodPost, d.Addr+path, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build %s: %w", path, err)
	}
	req.Header.Set("X-Vault-Token", d.RootToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("POST %s: %w", path, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var env struct {
			Errors []string `json:"errors"`
		}
		_ = json.Unmarshal(respBody, &env)
		return fmt.Errorf("POST %s: HTTP %d: %s", path, resp.StatusCode, strings.Join(env.Errors, "; "))
	}
	return nil
}

// mountVersion reads an existing mount's KV version option.
func (d *Dev) mountVersion(path string) (string, error) {
	req, err := http.NewRequest(http.MethodGet, d.Addr+"/v1/sys/mounts/"+path, nil)
	if err != nil {
		return "", fmt.Errorf("build mount read: %w", err)
	}
	req.Header.Set("X-Vault-Token", d.RootToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("GET /v1/sys/mounts/%s: HTTP %d", path, resp.StatusCode)
	}
	var out struct {
		Data struct {
			Options map[string]string `json:"options"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("decode mount %s: %w", path, err)
	}
	return out.Data.Options["version"], nil
}

// freeAddr reserves a loopback port and returns it. The listener is closed
// before Vault binds, so a parallel test could take it; the health poll turns
// that into a clear failure rather than a hang.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a loopback port: %v", err)
	}
	defer l.Close()
	return l.Addr().String()
}

// randomHex returns n random bytes as hex.
func randomHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("generate a random token: %v", err)
	}
	return hex.EncodeToString(b)
}
