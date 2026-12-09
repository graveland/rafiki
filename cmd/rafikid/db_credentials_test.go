// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/embedpg"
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
			resolved, _, err := resolveDSN(t.Context(), tc.dsn)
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
		dsn := "host=localhost user=alice dbname=app sslkey=fixture.key" + tc.suffix
		resolved, _, err := resolveDSN(t.Context(), dsn)
		c.NoError(err)
		for _, name := range []string{"psql", "pg_dump", "pg_restore"} {
			inv, err := pgToolInvocation("test", "/unused", name, dsn, resolved, []string{"--version"},
				[]string{"PGSSLPASSWORD=ambient-marker", "PGSERVICE=ambient-marker", "RAFIKI_DB=ambient-marker", "PATH=/bin"})
			if runtime.GOOS != "linux" && tc.want != "" {
				c.ErrorContains(err, "use an unencrypted client key")
				c.NotStrContains(err.Error(), "marker")
				continue
			}
			c.NoError(err)
			c.True(inv.sslPassword == tc.want)
			c.NotStrContains(inv.target, "marker")
			cmd := exec.Command(inv.path, inv.argv[1:]...)
			cleanup, err := inv.attachPGToolEnv(cmd)
			c.NoError(err)
			t.Cleanup(cleanup)
			c.EqDeep([]string{"/unused", "--version"}, cmd.Args)
			c.NotStrContains(strings.Join(cmd.Env, "\n"), "ambient-marker")
			c.NotStrContains(strings.Join(cmd.Env, "\n"), "tls-marker")
			path, set := envValue(cmd.Env, "PGSERVICEFILE")
			c.Eq(tc.want != "", set)
			if set {
				c.Eq("/proc/self/fd/3", path)
				c.Eq(1, len(cmd.ExtraFiles))
				st, err := cmd.ExtraFiles[0].Stat()
				c.NoError(err)
				c.Eq(os.FileMode(0o600), st.Mode().Perm())
				c.Eq(uint64(0), uint64(st.Sys().(*syscall.Stat_t).Nlink))
				cleanup()
			}
		}
	}
	cmd := new(exec.Cmd)
	inv := pgToolInv{sslPassword: "tls-marker\nhost=wrong.example"}
	_, err := inv.attachPGToolEnv(cmd)
	c.Error(err)
	c.NotStrContains(err.Error(), "tls-marker")
	c.NotStrContains(err.Error(), "wrong.example")
	c.Eq(0, len(cmd.ExtraFiles))
}

// Use the library ABI so the test needs a compiler and installed libpq, but
// no development headers. Two opens in one exec cover libpq reconnects.
func TestDBCredentialsRealLibpq(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux descriptor transport; macOS refusal is tested separately")
	}
	if _, err := exec.LookPath("cc"); err != nil {
		t.Skip("C compiler unavailable")
	}
	c := assert.NewAborting(t)
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	source, bin := filepath.Join(dir, "probe.c"), filepath.Join(dir, "probe")
	c.NoError(os.WriteFile(source, []byte(`#include <dlfcn.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
typedef struct { char *keyword, *envvar, *compiled, *val, *label, *dispchar; int dispsize; } Option;
int main(int argc, char **argv) {
  if (argc != 1 || getenv("PGSSLPASSWORD")) return 4;
  void *lib = dlopen("libpq.so.5", RTLD_NOW);
  if (!lib) return 77;
  void *(*start)(const char *) = dlsym(lib, "PQconnectStart");
  Option *(*info)(void *) = dlsym(lib, "PQconninfo");
  void (*clear)(Option *) = dlsym(lib, "PQconninfoFree");
  void (*finish)(void *) = dlsym(lib, "PQfinish");
  if (!start || !info || !clear || !finish) return 3;
  for (int i = 0; i < 2; ++i) {
    void *conn = start("");
    Option *options = info(conn);
    int match = 0;
    for (Option *o = options; o && o->keyword; o++) {
      if (o->val && strcmp(o->keyword,"sslpassword")==0 && strcmp(o->val," tls-probe =#\\'")==0) match |= 1;
      if (o->val && strcmp(o->keyword,"password")==0 && strcmp(o->val,"login-probe")==0) match |= 2;
      if (o->val && strcmp(o->keyword,"dbname")==0 && strcmp(o->val,"fixture")==0) match |= 4;
    }
    clear(options);
    finish(conn);
    if (match != 7) return 2;
  }
  if (write(1,"OK",2) != 2) return 5;
  for (;;) pause();
}`), 0o600))
	out, err := exec.Command("cc", source, "-o", bin, "-ldl").CombinedOutput()
	c.NoError(err, "compile libpq probe: %s", out)
	inv := pgToolInv{env: []string{"PGHOST=" + dir, "PGDATABASE=fixture", "PGPASSWORD=login-probe"}, sslPassword: ` tls-probe =#\'`}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin)
	cleanup, err := inv.attachPGToolEnv(cmd)
	c.NoError(err)
	defer cleanup()
	output, err := cmd.StdoutPipe()
	c.NoError(err)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	c.NoError(cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	cleanup()
	var status [2]byte
	if _, err := io.ReadFull(output, status[:]); err != nil {
		var exit *exec.ExitError
		if errors.As(cmd.Wait(), &exit) && exit.ExitCode() == 77 {
			t.Skip("libpq runtime unavailable")
		}
		t.Fatal("libpq did not read both credentials twice")
	}
	c.Eq("OK", string(status[:]))
	childFD := "/proc/" + strconv.Itoa(cmd.Process.Pid) + "/fd/3"
	st, err := os.Stat(childFD)
	c.NoError(err)
	c.Eq(uint64(0), uint64(st.Sys().(*syscall.Stat_t).Nlink))
	c.NoError(cmd.Process.Kill())
	c.Error(cmd.Wait())
	_, err = os.Stat(childFD)
	c.True(os.IsNotExist(err))
	c.Eq("", stderr.String())
	entries, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(2, len(entries), "only the C probe fixture and binary exist after SIGKILL")
}

// encryptedTLSClientKey writes a self-signed client certificate and its key,
// encrypted with passphrase in the legacy PEM format pgx decrypts. pgx reads
// both files while parsing a DSN that names them, so a test whose DSN reaches
// a pgx parse needs real files.
func encryptedTLSClientKey(t *testing.T, passphrase string) (certPath, keyPath string) {
	t.Helper()
	c := assert.NewAborting(t)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	c.NoError(err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	c.NoError(err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	c.NoError(err)
	keyPEM, err := x509.EncryptPEMBlock(rand.Reader, "EC PRIVATE KEY", keyDER, []byte(passphrase), x509.PEMCipherAES256) //nolint:staticcheck // pgx accepts encrypted PEM keys.
	c.NoError(err)
	dir := t.TempDir()
	certPath, keyPath = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	c.NoError(os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	c.NoError(os.WriteFile(keyPath, pem.EncodeToMemory(keyPEM), 0o600))
	return certPath, keyPath
}

func TestDBCredentialsPgxEncryptedTLSKey(t *testing.T) {
	const marker = `tls-decrypt-marker \'`
	c := assert.NewAborting(t)
	certPath, keyPath := encryptedTLSClientKey(t, marker)
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSSLROOTCERT", "")
	privateDBCredentials(t, "", marker)
	dsn := "host=localhost user=alice sslmode=require sslcert='" + certPath + "' sslkey='" + keyPath + "'"
	resolved, _, err := resolveDSN(t.Context(), dsn)
	c.NoError(err)
	cfg, err := pgconn.ParseConfig(resolved)
	c.NoError(databaseConfigError(err))
	c.Eq(1, len(cfg.TLSConfig.Certificates))

	// An explicit wrong passphrase is not silently replaced with the fallback.
	resolved, _, err = resolveDSN(t.Context(), dsn+" sslpassword=explicit-wrong-marker")
	c.NoError(err)
	_, err = pgconn.ParseConfig(resolved)
	err = databaseConfigError(err)
	c.Error(err)
	c.Eq("invalid PostgreSQL connection settings", err.Error())
}

func TestDBCredentialsPsqlExecUsesAnonymousService(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux descriptor transport; macOS refusal is tested separately")
	}
	privateDBCredentials(t, "", "tls-psql-marker")
	t.Setenv("PGSERVICE", "")
	dir := fakePsqlDir(t)
	t.Setenv("PATH", dir+":/usr/bin:/bin")
	c := assert.NewAborting(t)
	c.NoError(os.WriteFile(filepath.Join(dir, "psql"), []byte(`#!/bin/sh
[ "$PGSERVICEFILE" = /proc/self/fd/3 ] && [ "$PGSERVICE" = rafiki ] && [ -z "$PGSSLPASSWORD" ] && [ "$#" = 0 ] && grep -qx 'sslpassword=tls-psql-marker' "$PGSERVICEFILE"
`), 0o755))
	root := newRootCmd()
	root.SetArgs([]string{"db", "psql", "--db", "host=localhost user=alice dbname=app sslkey=fixture.key"})
	c.NoError(root.ExecuteContext(t.Context()))
}

func TestDBCredentialsMacOSRefusesBeforeStartingAnyLibpqClient(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS refusal")
	}
	const db = "host=localhost user=alice dbname=app sslkey=fixture.key"
	privateDBCredentials(t, "", "tls-darwin-marker")
	t.Setenv("PGSERVICE", "")
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("PATH", dir)
	c := assert.NewAborting(t)
	for _, name := range []string{"psql", "pg_dump", "pg_restore"} {
		c.NoError(os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n: > \"$TMPDIR/launched\"\nexit 1\n"), 0o755))
	}
	var stderr bytes.Buffer
	archive := writeBytes(t, filepath.Join(dir, "input.dump"), "PGDMP\x01\x0e\x00archive")
	root := newRootCmd()
	root.SetOut(&stderr)
	root.SetErr(&stderr)
	root.SetArgs([]string{"db", "psql", "--db", db})
	for _, err := range []error{
		root.ExecuteContext(t.Context()),
		runBackup(t.Context(), db, filepath.Join(dir, "output.dump"), formatDump, false, &stderr),
		runRestore(t.Context(), db, archive, true, false, &stderr),
	} {
		c.ErrorContains(err, "run this rafikid command on Linux")
		c.ErrorContains(err, "use an unencrypted client key")
		c.NotStrContains(err.Error(), "tls-darwin-marker")
	}
	c.NotStrContains(stderr.String(), "tls-darwin-marker")
	entries, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(4, len(entries), "no client was executed and no TLS credential or export file was created")
}

func assertTLSServiceRead(t *testing.T, log string) {
	t.Helper()
	c := assert.NewAborting(t)
	c.True(strings.Contains(log, "sslpassword=tls-client-marker\n"), "client read its TLS passphrase")
	path, _ := envValue(strings.Split(log, "\n"), "PGSERVICEFILE")
	c.Eq("/proc/self/fd/3", path)
}

func TestDBCredentialsTLSFallbackOnlyForSelectedClientKey(t *testing.T) {
	privateDBCredentials(t, "", "unused-tls-marker")
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSSLKEY", "")
	t.Setenv("PGSSLMODE", "")
	service := filepath.Join(t.TempDir(), "service.conf")
	c := assert.NewAborting(t)
	c.NoError(os.WriteFile(service, []byte("[client-key]\nsslkey=fixture.key\n[disabled]\nsslkey=fixture.key\nsslmode=disable\n"), 0o600))
	t.Setenv("PGSERVICEFILE", service)
	for _, tc := range []struct{ name, options, want string }{
		{"password-only", "sslkey='' password=login-marker", ""},
		{"TLS disabled", "sslmode=disable sslkey=fixture.key", ""},
		{"client key", "sslkey=fixture.key", "unused-tls-marker"},
		{"empty inline passphrase", "sslkey=fixture.key sslpassword=", ""},
		{"inline passphrase remains explicit", "sslmode=disable sslpassword=inline-marker", "inline-marker"},
		{"service key", "service=client-key", "unused-tls-marker"},
		{"service disables TLS", "service=disabled", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			dsn := "host=localhost user=alice dbname=app " + tc.options
			resolved, _, err := resolveDSN(t.Context(), dsn)
			c.NoError(err)
			params, err := parseConninfo(resolved)
			c.NoError(err)
			c.True(params["sslpassword"] == tc.want, "resolved passphrase selection")
			if tc.want == "" {
				c.True(resolved == dsn, "unused fallback leaves DSN unchanged")
			}
		})
	}
}

func TestDBCredentialsPasswordOnlyPsqlKeepsExecPassthrough(t *testing.T) {
	privateDBCredentials(t, "login-marker", "unused-tls-marker")
	t.Setenv("PGSERVICE", "")
	t.Setenv("PATH", fakePsqlDir(t))
	old := execProcess
	t.Cleanup(func() { execProcess = old })
	called := false
	c := assert.NewAborting(t)
	execProcess = func(_ string, argv, env []string) error {
		called = true
		c.EqDeep([]string{"psql", "-c", "select 1"}, argv)
		password, _ := envValue(env, "PGPASSWORD")
		c.True(password == "login-marker")
		c.NotStrContains(strings.Join(env, "\n"), "unused-tls-marker")
		_, service := envValue(env, "PGSERVICEFILE")
		c.False(service)
		return nil
	}
	root := newRootCmd()
	root.SetArgs([]string{"db", "psql", "--db", "host=localhost user=alice dbname=app sslmode=disable", "--", "-c", "select 1"})
	c.NoError(root.ExecuteContext(t.Context()))
	c.True(called)
}

func TestDBCredentialsPsqlIgnoresAmbientServiceForDisabledTLS(t *testing.T) {
	const dsn = "host=localhost user=alice dbname=app sslmode=disable"
	t.Setenv("PGSERVICE", "missing-service")
	t.Setenv("PGSERVICEFILE", filepath.Join(t.TempDir(), "missing.conf"))
	t.Setenv("PATH", fakePsqlDir(t))
	old := execProcess
	t.Cleanup(func() { execProcess = old })
	for _, tc := range []struct{ name, fallback string }{{"without-fallback", ""}, {"with-fallback", "unused-tls-marker"}} {
		t.Run(tc.name, func(t *testing.T) {
			privateDBCredentials(t, "", tc.fallback)
			c := assert.NewAborting(t)
			called := false
			execProcess = func(_ string, argv, env []string) error {
				called = true
				c.EqDeep([]string{"psql", "-c", "select 1"}, argv)
				sslmode, _ := envValue(env, "PGSSLMODE")
				c.Eq("disable", sslmode)
				for _, key := range []string{"PGSERVICE", "PGSERVICEFILE", "PGSSLPASSWORD"} {
					_, set := envValue(env, key)
					c.False(set, "isolated psql environment: %s", key)
				}
				return nil
			}
			root := newRootCmd()
			root.SetArgs([]string{"db", "psql", "--db", dsn, "--", "-c", "select 1"})
			c.NoError(root.ExecuteContext(t.Context()))
			c.True(called)
		})
	}
}

func TestDBCredentialsPGToolProbeMatchesClient(t *testing.T) {
	c := assert.NewAborting(t)
	localUser, err := user.Current()
	c.NoError(err)
	srv := embedpg.Server{DataDir: t.TempDir()}
	file := filepath.Join(t.TempDir(), "service.conf")
	c.NoError(os.WriteFile(file, []byte("[other]\nhost=service-host\nuser=service-user\nport=6542\ndbname=service-db\npassword=service-marker\n"), 0o600))
	t.Setenv("PGHOST", "env-host")
	t.Setenv("PGUSER", "env-user")
	t.Setenv("PGPORT", "6543")
	t.Setenv("PGDATABASE", "env-db")
	t.Setenv("PGAPPNAME", "env-app")
	t.Setenv("PGPASSWORD", "env-marker")
	t.Setenv("PGSERVICEFILE", file)
	privateDBCredentials(t, "fallback-marker", "")

	for _, tc := range []struct {
		name, dsn, service string
		wantEnv            []string
		host, role, db     string
		port               uint16
		password           string
	}{
		{"default-user", "host=selected-host dbname=app sslmode=disable", "",
			[]string{"PGDATABASE=app", "PGHOST=selected-host", "PGPASSWORD=fallback-marker", "PGSSLMODE=disable"},
			"selected-host", localUser.Username, "app", 5432, "fallback-marker"},
		{"default-host", "user=selected-user dbname=app sslmode=disable", "other",
			[]string{"PGDATABASE=app", "PGPASSWORD=fallback-marker", "PGSSLMODE=disable", "PGUSER=selected-user"},
			"", "selected-user", "app", 5432, "fallback-marker"},
		{"explicit", "postgres://selected-user:explicit-marker@selected-host:5439/app?sslmode=disable", "other",
			[]string{"PGDATABASE=app", "PGHOST=selected-host", "PGPASSWORD=explicit-marker", "PGPORT=5439", "PGSSLMODE=disable", "PGUSER=selected-user"},
			"selected-host", "selected-user", "app", 5439, "explicit-marker"},
		{"embedded", srv.DSN(), "other",
			[]string{"PGDATABASE=" + embedpg.Database, "PGHOST=" + srv.DataDir, "PGPORT=" + strconv.Itoa(embedpg.Port), "PGSSLMODE=disable", "PGUSER=rafiki"},
			srv.DataDir, "rafiki", embedpg.Database, embedpg.Port, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			t.Setenv("PGSERVICE", tc.service)
			before := os.Environ()
			toolDSN := tc.dsn
			if tc.name != "embedded" {
				// The embedded case starts at the DSN returned by resolveEmbedded.
				var (
					release func()
					err     error
				)
				toolDSN, release, err = resolvePGToolDSN(t.Context(), tc.dsn)
				c.NoError(err)
				release()
			}
			inv, err := pgToolInvocation("rafikid db backup", "pg_dump", "pg_dump", tc.dsn, toolDSN, nil, before)
			c.NoError(err)
			var settings []string
			for _, entry := range inv.env {
				if strings.HasPrefix(entry, "PG") {
					settings = append(settings, entry)
				}
			}
			c.True(strings.Join(settings, "\n") == strings.Join(tc.wantEnv, "\n"), "client settings changed")

			cfg, err := pgToolProbeConfig(toolDSN)
			c.NoError(err)
			if tc.host == "" {
				c.True(filepath.IsAbs(cfg.Host), "an omitted host uses a local socket, got %q", cfg.Host)
			} else {
				c.Eq(tc.host, cfg.Host)
			}
			c.Eq(tc.role, cfg.User)
			c.Eq(tc.db, cfg.Database)
			c.Eq(tc.port, cfg.Port)
			c.True(cfg.Password == tc.password, "probe did not use the client's credential")
			c.Eq("", cfg.RuntimeParams["application_name"])
			c.True(cfg.TLSConfig == nil, "probe must preserve sslmode=disable")
			c.Eq(tc.service, os.Getenv("PGSERVICE"))
			c.Eq("env-host", os.Getenv("PGHOST"))
		})
	}
}
