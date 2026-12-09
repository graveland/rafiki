// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
)

func privateDBCredentials(t *testing.T, password, sslPassword string) {
	t.Helper()
	oldPW, oldTLS := pgPassword, pgSSLPassword
	oldPWSource, oldTLSSource := pgPasswordSource, pgSSLPasswordSource
	t.Cleanup(func() {
		pgPassword, pgSSLPassword = oldPW, oldTLS
		pgPasswordSource, pgSSLPasswordSource = oldPWSource, oldTLSSource
	})
	t.Setenv("PGPASSWORD", password)
	t.Setenv("PGSSLPASSWORD", sslPassword)
	assert.NewAborting(t).NoError(consumePGCredentials())
}

func TestDBCredentialsMatchPgxParser(t *testing.T) {
	const marker = `sensitive-marker \' @:&`
	base := "host=localhost user=alice sslmode=disable "
	passfile := filepath.Join(t.TempDir(), "pgpass")
	service := filepath.Join(t.TempDir(), "service.conf")
	c := assert.NewAborting(t)
	c.NoError(os.WriteFile(passfile, []byte("localhost:5432:*:alice:passfile-password\n"), 0o600))
	c.NoError(os.WriteFile(service, []byte("[owned]\npassword=service-password\n[empty]\npassword=\n[no-password]\n"), 0o600))
	for _, tc := range []struct{ name, dsn, pwd, svc string }{
		{"trailing empty dbname", base + "dbname= \t", marker, ""},
		{"dotted runtime parameter", base + `myapp.tenant='blue team' dbname=app`, marker, ""},
		{"adjacent keyword after quote", base + `dbname='app'myapp.tenant=blue`, marker, ""},
		{"mixed case runtime parameter", base + "PASSWORD=ordinary-runtime-value dbname=app", marker, ""},
		{"service overrides environment", base + "service=owned", "service-password", ""},
		{"URL inline overrides service", "postgres://alice@localhost/app?sslmode=disable&service=owned&password=explicit&password=discarded", "explicit", ""},
		{"service supplies an empty value", base + "service=empty", "passfile-password", ""},
		{"environment service supplies password", base + "dbname=app", "service-password", "owned"},
		{"environment fallback precedes passfile", base + "service=no-password dbname=app", marker, ""},
		{"inline empty skips environment", base + "service=owned password=", "passfile-password", ""},
		{"valid query after invalid query pair", "postgres://alice@localhost/app?sslmode=disable&bad=%ZZ&password=inline", "inline", ""},
		{"fallback leaves URL options intact", "postgres://alice@localhost/app?sslmode=disable&bad=%ZZ&myapp.tenant=blue", marker, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			t.Setenv("PGSERVICE", tc.svc)
			t.Setenv("PGSERVICEFILE", service)
			t.Setenv("PGPASSFILE", passfile)
			t.Setenv("PGPORT", "5432")
			t.Setenv("PGPASSWORD", marker)
			want, err := pgconn.ParseConfig(tc.dsn)
			c.NoError(databaseConfigError(err))
			c.True(want.Password == tc.pwd, "fixture must pick the expected source")
			privateDBCredentials(t, marker, "")
			resolved, err := resolveDSN(t.Context(), tc.dsn)
			c.NoError(err)
			got, err := pgconn.ParseConfig(resolved)
			c.NoError(databaseConfigError(err))
			c.True(got.Password == want.Password, "private fallback must match pgx environment precedence")
			c.Eq(want.Database, got.Database)
			c.EqDeep(want.RuntimeParams, got.RuntimeParams)
			if tc.name == "trailing empty dbname" {
				inv, err := pgToolInvocation("test", "/unused", "psql", tc.dsn, resolved, nil, nil)
				c.NoError(err)
				c.Eq("", got.Database)
				c.NotStrContains(inv.target, "sensitive-marker")
				v, _ := envValue(inv.env, "PGPASSWORD")
				c.True(v == marker, "libpq password maps to its own environment variable")
				c.EqDeep([]string{"psql"}, inv.argv)
			}
		})
	}
}

func TestDBCredentialsTLSClientBoundary(t *testing.T) {
	const marker = ` tls-marker \quote'=value # literal`
	privateDBCredentials(t, "login-marker", marker)
	t.Setenv("PGSERVICE", "")
	c := assert.NewAborting(t)
	_, set := os.LookupEnv("PGSSLPASSWORD")
	c.False(set)
	t.Setenv("RAFIKI_DB", "postgres://alice@localhost/app")
	for _, row := range daemonConfigRows() {
		if row.Key == "PGSSLPASSWORD" {
			c.Eq("set", row.Value)
			c.Eq(sourceEnv, row.Source)
		}
		c.NotStrContains(row.Value, "tls-marker")
	}
	for _, tc := range []struct{ suffix, want string }{
		{"", marker},
		{" sslpassword='explicit-tls'", "explicit-tls"},
		{" sslpassword=", ""},
	} {
		dsn := "host=localhost user=alice dbname=app" + tc.suffix
		resolved, err := resolveDSN(t.Context(), dsn)
		c.NoError(err)
		for _, name := range []string{"psql", "pg_dump", "pg_restore"} {
			inv, err := pgToolInvocation("test", "/unused", name, dsn, resolved, []string{"--version"},
				[]string{"PGSSLPASSWORD=ambient-marker", "PGSERVICE=ambient-marker", "RAFIKI_DB=ambient-marker", "PATH=/bin"})
			c.NoError(err)
			c.True(inv.sslPassword == tc.want)
			c.EqDeep([]string{name, "--version"}, inv.argv)
			c.NotStrContains(inv.target, "marker")
			env, cleanup, err := inv.preparePGToolEnv()
			c.NoError(err)
			t.Cleanup(cleanup)
			c.NotStrContains(strings.Join(env, "\n"), "ambient-marker")
			c.NotStrContains(strings.Join(env, "\n"), "tls-marker")
			path, set := envValue(env, "PGSERVICEFILE")
			c.Eq(tc.want != "", set)
			if set {
				st, err := os.Stat(path)
				c.NoError(err)
				c.Eq(os.FileMode(0o600), st.Mode().Perm())
				data, err := os.ReadFile(path)
				c.NoError(err)
				c.True(string(data) == "[rafiki]\nsslpassword="+tc.want+"\n")
				cleanup()
				_, err = os.Stat(path)
				c.True(os.IsNotExist(err))
			}
		}
	}
	inv := pgToolInv{sslPassword: "tls-marker\nhost=wrong.example"}
	_, _, err := inv.preparePGToolEnv()
	c.Error(err)
	c.NotStrContains(err.Error(), "tls-marker")
	c.NotStrContains(err.Error(), "wrong.example")
}

// PQconninfo reports settings after real libpq reads the generated file. A
// scratch socket directory avoids contacting any database or external host.
func TestDBCredentialsRealLibpq(t *testing.T) {
	flags, err := exec.Command("pkg-config", "--cflags", "--libs", "libpq").Output()
	if err != nil {
		t.Skip("libpq development files unavailable")
	}
	c := assert.NewAborting(t)
	dir := t.TempDir()
	source, bin := filepath.Join(dir, "probe.c"), filepath.Join(dir, "probe")
	c.NoError(os.WriteFile(source, []byte(`#include <libpq-fe.h>
#include <string.h>
int main(void) {
  PGconn *conn = PQconnectStart("");
  PQconninfoOption *options = PQconninfo(conn);
  int match = 0;
  for (PQconninfoOption *o = options; o && o->keyword; o++) {
    if (o->val && strcmp(o->keyword,"sslpassword")==0 && strcmp(o->val," tls-probe =#\\'")==0) match |= 1;
    if (o->val && strcmp(o->keyword,"password")==0 && strcmp(o->val,"login-probe")==0) match |= 2;
    if (o->val && strcmp(o->keyword,"dbname")==0 && strcmp(o->val,"fixture")==0) match |= 4;
  }
  PQconninfoFree(options);
  PQfinish(conn);
  return match == 7 ? 0 : 1;
}`), 0o600))
	args := append([]string{source, "-o", bin}, strings.Fields(string(flags))...)
	out, err := exec.Command("cc", args...).CombinedOutput()
	c.NoError(err, "compile libpq probe: %s", out)
	inv := pgToolInv{env: []string{"PGHOST=" + dir, "PGDATABASE=fixture", "PGPASSWORD=login-probe"}, sslPassword: ` tls-probe =#\'`}
	env, cleanup, err := inv.preparePGToolEnv()
	c.NoError(err)
	defer cleanup()
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = env
	c.NoError(cmd.Run(), "libpq must decode the two separate credentials and database")
}

func TestDBCredentialsPgxEncryptedTLSKey(t *testing.T) {
	const marker = `tls-decrypt-marker \'`
	c := assert.NewAborting(t)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	c.NoError(err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	c.NoError(err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	c.NoError(err)
	// Exercise the encrypted PEM format pgx supports.
	keyPEM, err := x509.EncryptPEMBlock(rand.Reader, "EC PRIVATE KEY", keyDER, []byte(marker), x509.PEMCipherAES256) //nolint:staticcheck // pgx accepts encrypted PEM keys.
	c.NoError(err)
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	c.NoError(os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	c.NoError(os.WriteFile(keyPath, pem.EncodeToMemory(keyPEM), 0o600))
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSSLROOTCERT", "")
	privateDBCredentials(t, "", marker)
	dsn := "host=localhost user=alice sslmode=require sslcert='" + certPath + "' sslkey='" + keyPath + "'"
	resolved, err := resolveDSN(t.Context(), dsn)
	c.NoError(err)
	cfg, err := pgconn.ParseConfig(resolved)
	c.NoError(databaseConfigError(err))
	c.Eq(1, len(cfg.TLSConfig.Certificates))

	// An explicit wrong passphrase is not silently replaced with the fallback.
	resolved, err = resolveDSN(t.Context(), dsn+" sslpassword=explicit-wrong-marker")
	c.NoError(err)
	_, err = pgconn.ParseConfig(resolved)
	err = databaseConfigError(err)
	c.Error(err)
	c.Eq("invalid PostgreSQL connection settings", err.Error())
}

func TestDBCredentialsPsqlExecCleansTemporaryServiceFile(t *testing.T) {
	const marker = "tls-psql-marker"
	privateDBCredentials(t, "", marker)
	t.Setenv("PGSERVICE", "")
	dir := fakePsqlDir(t)
	t.Setenv("PATH", dir+":/usr/bin:/bin")
	path := filepath.Join(dir, "service-path")
	t.Setenv("TEST_SERVICE_PATH", path)
	c := assert.NewAborting(t)
	c.NoError(os.WriteFile(filepath.Join(dir, "psql"), []byte(`#!/bin/sh
printf '%s' "$PGSERVICEFILE" > "$TEST_SERVICE_PATH"
[ "$PGSERVICE" = rafiki ] && [ -z "$PGSSLPASSWORD" ] && [ "$#" = 0 ] && grep -qx 'sslpassword=tls-psql-marker' "$PGSERVICEFILE"
`), 0o755))
	root := newRootCmd()
	root.SetArgs([]string{"db", "psql", "--db", "host=localhost user=alice dbname=app"})
	c.NoError(root.ExecuteContext(t.Context()))
	data, err := os.ReadFile(path)
	c.NoError(err)
	c.True(len(data) > 0)
	_, err = os.Stat(string(data))
	c.True(os.IsNotExist(err))
}

func assertTLSServiceFileCleaned(t *testing.T, log string) {
	t.Helper()
	c := assert.NewAborting(t)
	c.True(strings.Contains(log, "sslpassword=tls-client-marker\n"), "client read its TLS passphrase")
	path, set := envValue(strings.Split(log, "\n"), "PGSERVICEFILE")
	c.True(set)
	_, err := os.Stat(path)
	c.True(os.IsNotExist(err), "client's temporary service file was removed")
}
