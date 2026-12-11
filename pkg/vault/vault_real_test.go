// SPDX-License-Identifier: Apache-2.0

package vault_test

import (
	"context"
	"encoding/base64"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vault/vaulttest"

	"github.com/multigres/testkit/assert"
)

// realPolicy grants a login token the reads and the lease renewal the tests
// exercise. It mirrors what rafikid's Vault role needs.
const realPolicy = `
path "secret/data/*" { capabilities = ["read", "list"] }
path "secret/metadata/*" { capabilities = ["read", "list"] }
path "database/creds/readonly" { capabilities = ["read"] }
path "sys/leases/renew" { capabilities = ["update"] }
`

// startReal starts a dev server whose jwt mount validates a freshly generated
// Ed25519 key, and returns the server, a client bound to it, and the signer
// that key belongs to.
func startReal(t *testing.T, opts ...vaulttest.Option) (*vaulttest.Dev, *vault.Client, *vault.Signer) {
	t.Helper()
	seed, err := vault.GenerateSeed()
	if err != nil {
		t.Fatalf("generate a seed: %v", err)
	}
	signer, err := vault.SignerFromSeed(seed)
	if err != nil {
		t.Fatalf("build the signer: %v", err)
	}
	opts = append([]vaulttest.Option{vaulttest.WithPublicKeyPEM(signer.PublicKeyPEM())}, opts...)
	dev := vaulttest.StartDev(t, opts...)
	client, err := vault.New(vault.Config{Addr: dev.Addr, AuthMount: dev.Mount, Role: dev.Role})
	if err != nil {
		t.Fatalf("vault.New: %v", err)
	}
	return dev, client, signer
}

// login signs a JWT for owner and exchanges it at the dev server.
func login(t *testing.T, client *vault.Client, signer *vault.Signer, owner string) vault.Token {
	t.Helper()
	jwt, err := signer.Sign(vault.Claims{
		Issuer:   "rafiki",
		Audience: "rafiki",
		Owner:    owner,
		ChildID:  "child-" + owner,
		RootID:   "root-" + owner,
		Preset:   "implementer",
	}, time.Now())
	if err != nil {
		t.Fatalf("sign a JWT: %v", err)
	}
	tok, err := client.Login(context.Background(), jwt)
	if err != nil {
		t.Fatalf("login with an EdDSA JWT: %v", err)
	}
	if tok.Value == "" {
		t.Fatal("login returned no token")
	}
	return tok
}

// TestRealVaultLoginKVListMetadataRenew proves the whole static path against a
// real Vault: an EdDSA JWT logs in, KV v2 reads work at latest and at a pinned
// version, listing and metadata answer, renew-self works, and revoke-self
// invalidates the token.
func TestRealVaultLoginKVListMetadataRenew(t *testing.T) {
	c := assert.NewAborting(t)
	dev, client, signer := startReal(t, vaulttest.WithPolicy("rafiki-test", realPolicy))

	dev.WriteKV(t, "app/db", map[string]string{"username": "app", "password": "first"})
	dev.WriteKV(t, "app/db", map[string]string{"username": "app", "password": "second"})
	dev.WriteKVMetadata(t, "app/db", map[string]string{"description": "database credential"})

	tok := login(t, client, signer, "user-1")
	c.True(tok.TTL > 0, "login returns a positive TTL")

	latest, err := client.Read(context.Background(), tok.Value, "secret/data/app/db", 0)
	c.NoError(err, "read latest")
	c.EqDeep(map[string]any{"username": "app", "password": "second"}, latest.Data, "latest values")

	pinned, err := client.Read(context.Background(), tok.Value, "secret/data/app/db", 1)
	c.NoError(err, "read version 1")
	c.EqDeep(map[string]any{"username": "app", "password": "first"}, pinned.Data, "pinned values")

	keys, err := client.ListKV(context.Background(), tok.Value, "secret", "app")
	c.NoError(err, "list")
	c.ElementsMatch([]string{"db"}, keys, "listed keys")

	md, err := client.KVMetadata(context.Background(), tok.Value, "secret", "app/db")
	c.NoError(err, "metadata")
	c.Eq("database credential", md["description"], "custom metadata")

	ttl, err := client.RenewSelf(context.Background(), tok.Value)
	c.NoError(err, "renew self")
	c.True(ttl > 0, "renewed TTL is positive")

	c.NoError(client.RevokeSelf(context.Background(), tok.Value), "revoke self")
	revoked := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if _, err := client.Read(context.Background(), tok.Value, "secret/data/app/db", 0); vault.IsForbidden(err) {
			revoked = true
			break
		}
	}
	c.True(revoked, "a revoked token no longer reads")
}

// TestDynamicLeaseOutlivesTokenBaseTTL is the liveness proof: a database
// credential's lease stays valid while the token that created it, whose base
// TTL is 4 seconds, is renewed every 2 seconds for 14 seconds. Revoking the
// token then ends the credential within 5 seconds.
func TestDynamicLeaseOutlivesTokenBaseTTL(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN is not set; the dynamic-lease test needs a disposable Postgres")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Fatalf("the dynamic-lease test needs psql on PATH to prove the credential authenticates: %v", err)
	}

	dev, client, signer := startReal(t,
		vaulttest.WithTokenPeriod(4*time.Second),
		vaulttest.WithPolicy("rafiki-test", realPolicy),
	)
	dev.EnableDatabase(t, dsn)

	tok := login(t, client, signer, "user-lease")
	c.True(tok.Renewable, "the login token is renewable")
	c.Eq(4*time.Second, tok.TTL, "the login token's base TTL")

	sec, err := client.Read(context.Background(), tok.Value, "database/creds/readonly", 0)
	c.NoError(err, "read a database credential")
	c.NotEmpty(sec.LeaseID, "the credential carries a lease")
	username, _ := sec.Data["username"].(string)
	password, _ := sec.Data["password"].(string)
	c.NotEmpty(username, "the credential has a username")
	c.NotEmpty(password, "the credential has a password")

	c.NoError(psqlAuth(dsn, username, password), "the fresh credential authenticates")

	for i := 0; i < 7; i++ {
		ttl, err := client.RenewSelf(context.Background(), tok.Value)
		c.NoError(err, "renew self at iteration %d", i)
		c.True(ttl > 0, "self TTL at iteration %d", i)
		leaseTTL, err := client.RenewLease(context.Background(), tok.Value, sec.LeaseID)
		c.NoError(err, "renew lease at iteration %d", i)
		c.True(leaseTTL > 0, "lease TTL at iteration %d", i)
		time.Sleep(2 * time.Second)
	}

	c.NoError(psqlAuth(dsn, username, password), "the credential still authenticates 14s later, past the token's base TTL")

	// Renew once more so the token still has a live TTL when it is revoked;
	// otherwise this would race the 4s period rather than test revocation.
	_, err = client.RenewSelf(context.Background(), tok.Value)
	c.NoError(err, "renew self before revoking")
	c.NoError(client.RevokeSelf(context.Background(), tok.Value), "revoke self")

	dead := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if psqlAuth(dsn, username, password) != nil {
			dead = true
			break
		}
	}
	c.True(dead, "revoking the token ends the credential within 5s")
}

// psqlAuth connects to the test database as the Vault-issued user and runs a
// trivial statement. It returns nil only when psql exits zero.
func psqlAuth(dsn, username, password string) error {
	u, err := url.Parse(dsn)
	if err != nil {
		return err
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "" {
		db = "postgres"
	}
	sslmode := u.Query().Get("sslmode")
	if sslmode == "" {
		sslmode = "prefer"
	}
	cmd := exec.Command("psql", "-w", "-h", host, "-p", port, "-U", username, "-d", db, "-c", "select 1")
	cmd.Env = append(os.Environ(),
		"PGPASSWORD="+password,
		"PGCONNECT_TIMEOUT=5",
		"PGSSLMODE="+sslmode,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		return &psqlError{err: err, output: strings.TrimSpace(string(out))}
	}
	return nil
}

// psqlError keeps psql's message, which names an authentication failure
// without carrying the password.
type psqlError struct {
	err    error
	output string
}

func (e *psqlError) Error() string {
	if e.output == "" {
		return e.err.Error()
	}
	return e.err.Error() + ": " + e.output
}

// TestRealVaultSeedRoundTrip pins that the PEM handed to Vault is the one the
// seed produces, by logging in with the seed's signer.
func TestRealVaultSeedRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	raw, err := base64.StdEncoding.DecodeString(seed)
	c.NoError(err, "decode seed")
	c.Len(raw, 32, "seed length")

	dev := vaulttest.StartDev(t, vaulttest.WithPublicKeyPEM(signer.PublicKeyPEM()))
	client, err := vault.New(vault.Config{Addr: dev.Addr, AuthMount: dev.Mount, Role: dev.Role})
	c.NoError(err, "New")
	tok := login(t, client, signer, "user-round-trip")
	c.NotEmpty(tok.Value, "token")
}
