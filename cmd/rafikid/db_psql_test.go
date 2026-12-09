// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/embedpg"
)

func TestPgClientProbePasswordHandoff(t *testing.T) {
	const dsn = "user=alice dbname=app sslmode=disable"
	const explicitPassword = "dsn-secret"
	probe, err := pgToolProbeConfig(dsn)
	assert.NewAborting(t).NoError(err)
	probe.Password = probePassfilePassword(t, dsn, "passfile-secret")

	for _, tc := range []struct {
		name, suffix, wantPassword string
	}{
		{"hostaddr", " hostaddr=192.0.2.10", ""},
		{"explicit-host", " host=a.example", ""},
		{"multi-host", " host=a.example,b.example", ""},
		{"socket-dir", " host=/var/run/postgresql", ""},
		{"dsn-password", " password=" + explicitPassword, explicitPassword},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			configured := dsn + tc.suffix
			inv, err := pgToolInvocationWithProbe("rafikid db backup", "pg_dump", "pg_dump", configured, configured, probe, nil, nil)
			c.NoError(err)
			password, present := envValue(inv.env, "PGPASSWORD")
			c.Eq(tc.wantPassword != "", present)
			c.True(password == tc.wantPassword, "unexpected client password")
		})
	}
}

func TestPgClientProbeAcceptsMatchingHostAddr(t *testing.T) {
	c := assert.NewAborting(t)
	const host = "2001:db8::1"
	const addr = "2001:0db8:0:0:0:0:0:1"
	const dsn = "postgres://alice@[" + host + "]:6543/app?sslmode=disable&hostaddr=" + addr
	probe, err := pgToolProbeConfig(dsn)
	c.NoError(err)
	inv, err := pgToolInvocationWithProbe("rafikid db backup", "pg_dump", "pg_dump", dsn, dsn, probe, nil, nil)
	c.NoError(err)
	c.Eq(host, probe.Host)
	c.Eq(uint16(6543), probe.Port)
	_, forwarded := probe.RuntimeParams["hostaddr"]
	c.True(!forwarded, "hostaddr is not a server startup parameter")
	c.Eq(1, envCount(inv.env, "PGHOSTADDR"))
	gotAddr, _ := envValue(inv.env, "PGHOSTADDR")
	c.Eq(addr, gotAddr)
}

func TestOtherPgToolsRefuseDivergentHostAddr(t *testing.T) {
	for _, tc := range []struct {
		name, dsn, wantError string
	}{
		{"no-host", "hostaddr=192.0.2.10 user=alice dbname=app sslmode=disable", "set host as well"},
		{"different-ip", "host=192.0.2.11 hostaddr=192.0.2.10 user=alice dbname=app sslmode=disable", "the same single IP address"},
		{"hostname", "host=db.example hostaddr=192.0.2.10 user=alice dbname=app sslmode=disable", "the same single IP address"},
		{"multi-host", "host=192.0.2.10,192.0.2.11 hostaddr=192.0.2.10 user=alice dbname=app sslmode=disable", "the same single IP address"},
		{"repeated-url-host", "postgres://alice@/app?sslmode=disable&host=192.0.2.11&host=192.0.2.10&hostaddr=192.0.2.10", "the same single IP address"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("backup", func(t *testing.T) {
				c := assert.NewAborting(t)
				privateDBCredentials(t, "", "")
				argvFile, _ := fakePgDumpDir(t, "18.3")
				stubServerMajor(t, 18)
				probed := false
				serverMajorVersion = func(context.Context, *pgx.ConnConfig) (int, error) {
					probed = true
					return 18, nil
				}
				path := filepath.Join(t.TempDir(), "app.dump")
				err := runBackup(t.Context(), tc.dsn, path, formatDump, false, io.Discard)
				c.ErrorContains(err, tc.wantError)
				c.True(!probed, "must refuse before the version probe connects")
				_, err = os.Stat(argvFile)
				c.True(os.IsNotExist(err), "pg_dump must not write an archive")
			})
			t.Run("restore", func(t *testing.T) {
				c := assert.NewAborting(t)
				privateDBCredentials(t, "", "")
				argvFile, _ := fakePgRestoreDir(t)
				stubRestoreGates(t)
				probed := false
				restoreConnectedSuperuser = func(context.Context, *pgx.ConnConfig) (bool, error) {
					probed = true
					return false, nil
				}
				archive := writeBytes(t, filepath.Join(t.TempDir(), "app.dump"), "PGDMP\x01\x0e\x00archive")
				err := runRestore(t.Context(), tc.dsn, archive, true, false, io.Discard)
				c.ErrorContains(err, tc.wantError)
				c.True(!probed, "must refuse before the ownership probe connects")
				_, err = os.Stat(argvFile)
				c.True(os.IsNotExist(err), "pg_restore must not run")
			})
		})
	}
}

// fakePsqlDir makes a directory holding an executable named psql and returns
// it, so exec.LookPath finds a client without one being installed.
func fakePsqlDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "psql")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("write fake psql: %v", err)
	}
	return dir
}

// envValue reports the last value of name in env.
func envValue(env []string, name string) (string, bool) {
	prefix := name + "="
	val, ok := "", false
	for _, kv := range env {
		if rest, found := strings.CutPrefix(kv, prefix); found {
			val, ok = rest, true
		}
	}
	return val, ok
}

// envCount counts the entries of name in env, so a test can tell "the DSN's value
// is present" from "the inherited one is still there too".
func envCount(env []string, name string) int {
	prefix := name + "="
	n := 0
	for _, kv := range env {
		if _, found := strings.CutPrefix(kv, prefix); found {
			n++
		}
	}
	return n
}

// The DSN reaches psql through the environment only: argv is world-readable in
// the process table, and this DSN holds a password.
func TestPsqlInvocationPutsConnectionInEnvNotArgv(t *testing.T) {
	t.Setenv("PATH", fakePsqlDir(t))
	c := assert.NewAborting(t)

	inv, err := psqlInvocation("postgres://alice:s3cret@db.example:6543/app?sslmode=require",
		"postgres://alice:s3cret@db.example:6543/app?sslmode=require",
		[]string{"-c", "select 1"}, []string{"HOME=/home/alice"})
	c.NoError(err, "psqlInvocation returned error")

	c.EqDeep([]string{"psql", "-c", "select 1"}, inv.argv, "argv must carry no DSN part, got")
	for _, a := range inv.argv {
		c.NotStrContains(a, "s3cret", "argv element must not hold the password, got: %v", a)
		c.NotStrContains(a, "db.example", "argv element must not hold the host, got: %v", a)
	}

	for _, want := range [][2]string{
		{"PGHOST", "db.example"},
		{"PGPORT", "6543"},
		{"PGUSER", "alice"},
		{"PGPASSWORD", "s3cret"},
		{"PGDATABASE", "app"},
		{"PGSSLMODE", "require"},
	} {
		got, ok := envValue(inv.env, want[0])
		c.True(ok, "env must set %s, got: %v", want[0], inv.env)
		c.Eq(want[1], got, "%s value, got", want[0])
	}
	c.NotStrContains(inv.target, "s3cret", "target must not hold the password, got: %v", inv.target)
}

// An inherited PGHOST would otherwise be what psql dials, an inherited PGDATABASE
// would name the wrong database, an inherited PGSERVICE could pull a whole
// connection out of a service file, and an inherited PGPASSFILE would supply a
// password the DSN never named.
func TestPsqlInvocationDropsInheritedPGVars(t *testing.T) {
	t.Setenv("PATH", fakePsqlDir(t))
	c := assert.NewAborting(t)

	inv, err := psqlInvocation("postgres://alice@real.example:6543/app", "postgres://alice@real.example:6543/app",
		nil, []string{"PGHOST=evil", "PGSERVICE=x", "PGDATABASE=wrong", "PGPASSFILE=/tmp/pgpass", "HOME=/home/alice"})
	c.NoError(err, "psqlInvocation returned error")

	got, ok := envValue(inv.env, "PGHOST")
	c.True(ok, "PGHOST must be set from the DSN, got: %v", inv.env)
	c.Eq("real.example", got, "PGHOST must be the DSN's host, got")
	c.Eq(1, envCount(inv.env, "PGHOST"), "the inherited PGHOST must be gone, not merely outranked, got: %v", inv.env)

	// The DSN names a dbname, so the planted one must have been dropped rather
	// than left beside the DSN's value.
	got, ok = envValue(inv.env, "PGDATABASE")
	c.True(ok, "PGDATABASE must be set from the DSN, got: %v", inv.env)
	c.Eq("app", got, "PGDATABASE must be the DSN's dbname, got")
	c.Eq(1, envCount(inv.env, "PGDATABASE"), "the inherited PGDATABASE must be gone, got: %v", inv.env)

	for _, name := range []string{"PGSERVICE", "PGPASSFILE"} {
		_, ok := envValue(inv.env, name)
		c.False(ok, "an inherited %s must be dropped, got: %v", name, inv.env)
	}
	_, ok = envValue(inv.env, "HOME")
	c.True(ok, "non-PG variables must survive, got: %v", inv.env)
}

// The embedded server's DSN is libpq keyword syntax whose host is a data
// directory — a path with a space in it, which is why the quoting matters.
func TestPsqlInvocationKeywordDSN(t *testing.T) {
	t.Setenv("PATH", fakePsqlDir(t))
	c := assert.NewAborting(t)

	dsn := "host='/tmp/a b' port=5432 user=rafiki dbname=postgres sslmode=disable"
	inv, err := psqlInvocation("embedded", dsn, nil, nil)
	c.NoError(err, "psqlInvocation returned error")

	got, ok := envValue(inv.env, "PGHOST")
	c.True(ok, "PGHOST must be set, got: %v", inv.env)
	c.Eq("/tmp/a b", got, "PGHOST must be the socket directory, got")
	c.Eq("rafikid db psql: embedded database at /tmp/a b", inv.target, "target, got")
}

// A parameter this command cannot express in the environment is refused. A name
// libpq knows is printed, because it is a real parameter the operator wrote and
// naming it is what makes the refusal actionable. A name libpq does NOT know is
// reported by position only: an unrecognised token can be the tail of a
// password, and printing it would publish one.
func TestPsqlInvocationRejectsUnknownParam(t *testing.T) {
	t.Setenv("PATH", fakePsqlDir(t))
	c := assert.NewAborting(t)

	// `service` is a libpq keyword the env mapping has no variable for.
	_, err := psqlInvocation("postgres://u@h/db?service=foo", "postgres://u@h/db?service=foo", nil, nil)
	c.Error(err, "want an error for an unmappable keyword, got nil")
	c.StrContains(err.Error(), `cannot pass DSN parameter "service"`, "error must name the libpq keyword, got: %v", err)

	// `foo` is not a libpq keyword at all, so it is located, never printed.
	_, err = psqlInvocation("postgres://u@h/db?foo=1", "postgres://u@h/db?foo=1", nil, nil)
	c.Error(err, "want an error for an unrecognised parameter, got nil")
	c.StrContains(err.Error(), "at position", "error must locate the parameter, got: %v", err)
	c.NotStrContains(err.Error(), "foo", "error must not print an unrecognised name, got: %v", err)

	// pgx pool settings are not libpq parameters; a DSN carrying them still
	// reaches psql, they are just skipped.
	_, err = psqlInvocation("postgres://u@h/db?pool_max_conns=4", "postgres://u@h/db?pool_max_conns=4", nil, nil)
	c.NoError(err, "pool_ settings must be skipped, got error")
}

// The vocabulary that decides whether a name may be printed has to cover every
// keyword the mapping table maps, or a mapped key would be refused by position.
func TestPsqlLibpqKeywordsCoverPgEnv(t *testing.T) {
	c := assert.NewAborting(t)
	for k := range pgEnv {
		c.True(libpqKeywords[k], "pgEnv maps %q but libpqKeywords does not list it", k)
	}
}

func TestPsqlInvocationMissingPsql(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	c := assert.NewAborting(t)

	_, err := psqlInvocation("postgres://u@h/db", "postgres://u@h/db", nil, nil)
	c.Error(err, "want an error when psql is not on PATH, got nil")
	c.StrContains(err.Error(), "brew install libpq", "error must name the install remedy, got: %v", err)
}

// fakeEmbeddedTree points the embedded server at a scratch tree whose bin/ holds
// an executable stub for each name, and returns the bin/ directory.
func fakeEmbeddedTree(t *testing.T, names ...string) string {
	t.Helper()
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", bin, err)
	}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatalf("write fake %s: %v", name, err)
		}
	}
	orig := newEmbeddedServer
	t.Cleanup(func() { newEmbeddedServer = orig })
	newEmbeddedServer = func() embedpg.Server { return embedpg.Server{BinDir: root} }
	return bin
}

// A client a REMOTE database needs from PATH is refused before anything else
// happens: a user with no psql should learn that at once, and nothing about the
// embedded server is touched.
func TestPsqlCmdChecksTheClientBeforeConnecting(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	orig := newEmbeddedServer
	t.Cleanup(func() { newEmbeddedServer = orig })
	newEmbeddedServer = func() embedpg.Server {
		t.Fatal("the embedded server was consulted for a remote database")
		return embedpg.Server{}
	}

	cmd := newDbCmd()
	cmd.SetArgs([]string{"psql", "--db", "postgres://u@h/db"})
	err := cmd.Execute()

	c := assert.NewAborting(t)
	c.Error(err, "want the missing-psql error, got nil")
	c.StrContains(err.Error(), "brew install libpq", "error must be the install remedy, got: %v", err)
}

// The embedded server's own tree ships psql, so an embedded target with nothing
// on PATH is NOT refused up front: the command goes on to resolve the DSN, which
// is what extracts the tree.
func TestPsqlCmdEmbeddedNeedsNoClientOnPath(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	resolved := false
	orig := newEmbeddedServer
	t.Cleanup(func() { newEmbeddedServer = orig })
	newEmbeddedServer = func() embedpg.Server {
		resolved = true
		return embedpg.Server{} // not a usable server: resolving it fails, which is enough
	}

	cmd := newDbCmd()
	cmd.SetArgs([]string{"psql", "--db", embeddedDSN})
	err := cmd.Execute()

	c := assert.NewAborting(t)
	c.True(resolved, "the embedded DSN was never resolved")
	c.Error(err, "an unusable embedded server must fail to resolve")
	c.False(strings.Contains(err.Error(), "brew install libpq"),
		"a missing PATH psql must not be reported for an embedded target: %v", err)
}

// pgClientPath prefers the embedded tree's program for the embedded server and
// only for it: another database never runs a client from a tree it does not
// belong to, and a tree without the program falls back to PATH.
func TestPgClientPath(t *testing.T) {
	bin := fakeEmbeddedTree(t, "pg_dump", "psql")
	pathDir := t.TempDir()
	for _, name := range []string{"pg_dump", "pg_restore"} {
		if err := os.WriteFile(filepath.Join(pathDir, name), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatalf("write fake %s: %v", name, err)
		}
	}
	t.Setenv("PATH", pathDir)
	remote := "postgres://u@h/db"

	c := assert.NewCollecting(t)

	got, err := pgClientPath(embeddedDSN, "pg_dump", pgDumpMissing)
	c.NoError(err)
	c.Eq(filepath.Join(bin, "pg_dump"), got, "embedded: the tree's pg_dump wins over PATH's")

	got, err = pgClientPath(embeddedDSN, "pg_restore", pgRestoreMissing)
	c.NoError(err)
	c.Eq(filepath.Join(pathDir, "pg_restore"), got, "embedded: a program the tree lacks falls back to PATH")

	got, err = pgClientPath(remote, "pg_dump", pgDumpMissing)
	c.NoError(err)
	c.Eq(filepath.Join(pathDir, "pg_dump"), got, "a remote database uses PATH even when the tree has the program")

	t.Setenv("PATH", t.TempDir())
	_, err = pgClientPath(remote, "psql", psqlMissing)
	c.ErrorContains(err, "brew install libpq", "a remote database must not borrow the embedded tree's psql")
}

// The cheap look-up before the DSN is resolved never refuses an embedded target
// (its tree supplies the client) and always refuses a remote one that has none.
func TestPrecheckPgClient(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	c := assert.NewCollecting(t)
	c.NoError(precheckPgClient(embeddedDSN, "pg_restore", pgRestoreMissing), "embedded is never refused up front")
	c.ErrorContains(precheckPgClient("postgres://u@h/db", "pg_restore", pgRestoreMissing),
		"pg_restore not found on PATH", "a remote database with no client is refused")
}

// psqlInvocation runs the embedded tree's psql for the embedded server.
func TestPsqlInvocationUsesTheEmbeddedTree(t *testing.T) {
	privateDBCredentials(t, "unused-login-marker", "unused-tls-marker")
	bin := fakeEmbeddedTree(t, "psql")
	t.Setenv("PATH", t.TempDir())

	inv, err := psqlInvocation(embeddedDSN, "host=/tmp/x port=5432 user=rafiki dbname=rafiki", nil, nil)
	c := assert.NewCollecting(t)
	c.NoError(err, "psqlInvocation returned error")
	c.Eq(filepath.Join(bin, "psql"), inv.path, "psql path")
	c.Eq("", inv.sslPassword)
	c.EqDeep([]string{"psql"}, inv.argv)
	c.EqDeep([]string{"PGDATABASE=rafiki", "PGHOST=/tmp/x", "PGPORT=5432", "PGUSER=rafiki", "PGOPTIONS=-c search_path=public,conversations"}, inv.env)
}

// No error on the psql path may echo any part of a password. A password that an
// unquoted space (keyword form) or a `?` (URL form) cuts in two leaves its tail
// sitting where a key would be, so the tail reaches three different errors: the
// bare-token one, the unterminated-quote one, and the mapping one. Each case is
// its own subtest so each is shown to bite on its own.
func TestParseConninfoErrorDoesNotEchoPassword(t *testing.T) {
	cases := []struct {
		name   string
		dsn    string
		forbid []string // substrings that must not appear in the error
	}{
		{
			name:   "bare token after an unquoted value",
			dsn:    "password=my s3cret",
			forbid: []string{"s3cret", "my "},
		},
		{
			name:   "byte after a closing quote",
			dsn:    `password='abc'def`,
			forbid: []string{"abc", "def", `"d"`},
		},
		{
			name:   "valid keyword shape",
			dsn:    "password=abc 1x=y",
			forbid: []string{"abc", "1x"},
		},
		{
			name:   "unterminated quote on a known keyword",
			dsn:    "host=/tmp password='s3cret",
			forbid: []string{"s3cret"},
		},
		{
			name:   "well-formed password then a bare token",
			dsn:    "password=s3cret dbname",
			forbid: []string{"s3cret"},
		},
		{
			// The mapping error, not a parse error: `s3cret=1` has a valid
			// keyword shape, so it is a key the table cannot pass.
			name:   "mapping error names an unrecognised key by position",
			dsn:    "password=my s3cret=1",
			forbid: []string{"s3cret"},
		},
		{
			name:   "unterminated quote on an unrecognised key",
			dsn:    "password=my s3cret='x",
			forbid: []string{"s3cret", "x'"},
		},
		{
			// The bare token after a shaped key: `s3cret=1` parses as a keyword,
			// so the token error's "after the keyword" phrase is the leak.
			name:   "bare token after an unrecognised key",
			dsn:    "password=my s3cret=1 x",
			forbid: []string{"s3cret"},
		},
		{
			// A `?` in an unquoted password turns its tail into a URL query
			// parameter, whose name is not even checked for keyword shape.
			name:   "URL query tail after a `?` in the password",
			dsn:    "postgres://u:1234?abc@h/db",
			forbid: []string{"abc", "abc@h/db", "1234?abc"},
		},
		{
			name:   "URL whose port is invalid",
			dsn:    "postgres://alice:s3cret@db.example:notaport/app",
			forbid: []string{"s3cret"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("PATH", fakePsqlDir(t))
			c := assert.NewAborting(t)

			// The DSN has to be rejected somewhere: parseConninfo for a malformed
			// connection string, psqlInvocation for a parameter that parsed but
			// cannot be passed.
			_, err := parseConninfo(tc.dsn)
			if err == nil {
				_, err = psqlInvocation(tc.dsn, tc.dsn, nil, nil)
			}
			c.Error(err, "want the DSN rejected, got nil")
			for _, bad := range tc.forbid {
				c.NotStrContains(err.Error(), bad, "error must not echo %q, got: %v", bad, err)
			}
		})
	}
}

// The errors still have to be usable: with the token's text withheld, the byte
// offset and the keyword it follows are what an operator has to go on.
func TestParseConninfoErrorLocatesTheToken(t *testing.T) {
	c := assert.NewAborting(t)

	_, err := parseConninfo("password=my s3cret")
	c.Error(err, "want a parse error, got nil")
	// "s3cret" starts at byte 12.
	c.StrContains(err.Error(), "offset 12", "error must locate the token, got: %v", err)
	c.StrContains(err.Error(), `after the keyword "password"`, "error must name the preceding keyword, got: %v", err)
}

// Keyword values are quoted with \' and \\ escapes, and an unquoted value takes
// the same escapes. The embedded DSN's host is a filesystem path, which is
// exactly where those characters turn up.
func TestParseConninfoKeywordEscapes(t *testing.T) {
	c := assert.NewAborting(t)

	cases := []struct{ dsn, key, want string }{
		{`host='/tmp/it\'s' dbname=x`, "host", `/tmp/it's`},
		{`password='a\\b'`, "password", `a\b`},
		{`host=/tmp/a\ b`, "host", "/tmp/a b"},
	}
	for _, tc := range cases {
		kw, err := parseConninfo(tc.dsn)
		c.NoError(err, "parseConninfo(%q) returned error", tc.dsn)
		c.Eq(tc.want, kw[tc.key], "%s from %q, got", tc.key, tc.dsn)
	}
}

// A percent-encoded URL password is decoded by net/url, and the decoded value is
// what psql must receive.
func TestParseConninfoURLPercentEncodedPassword(t *testing.T) {
	c := assert.NewAborting(t)

	const dsn = "postgres://alice:p%40ss%3Aword@db.example:6543/app"
	kw, err := parseConninfo(dsn)
	c.NoError(err, "parseConninfo returned error")
	c.Eq("p@ss:word", kw["password"], "password, got")
	c.Eq("alice", kw["user"], "user, got")
	c.Eq("db.example", kw["host"], "host, got")
	c.Eq("6543", kw["port"], "port, got")
	c.Eq("app", kw["dbname"], "dbname, got")

	t.Setenv("PATH", fakePsqlDir(t))
	inv, err := psqlInvocation(dsn, dsn, nil, nil)
	c.NoError(err, "psqlInvocation returned error")
	got, ok := envValue(inv.env, "PGPASSWORD")
	c.True(ok, "PGPASSWORD must be set, got: %v", inv.env)
	c.Eq("p@ss:word", got, "PGPASSWORD must carry the decoded password, got")
}

// A unix-socket URL names its directory in the query string, leaving the host
// empty. That is the shape `rafiki setup` would produce for a socket server.
func TestParseConninfoSocketURL(t *testing.T) {
	c := assert.NewAborting(t)

	kw, err := parseConninfo("postgres:///app?host=/tmp/x")
	c.NoError(err, "parseConninfo returned error")
	c.Eq("/tmp/x", kw["host"], "host, got")
	c.Eq("app", kw["dbname"], "dbname, got")
	_, ok := kw["port"]
	c.False(ok, "an absent port must not be invented, got: %v", kw)
}
