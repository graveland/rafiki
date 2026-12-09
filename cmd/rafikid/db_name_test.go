// SPDX-License-Identifier: Apache-2.0

package main

// The embedded server's database is rafiki, not the postgres maintenence
// database initdb creates. pkg/embedpg names it (it opens no connection, so it
// cannot create anything); this file pins what rafikid does with that name:
// create it from the maintenance database before handing out a DSN, tolerate
// the second caller that finds it already there, and let any other failure
// through as a startup error.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/embedpg"
)

// CREATE DATABASE takes no bind parameters, so the name is interpolated into the
// statement — quoted, or a name with a capital in it would be folded and no
// longer be the database DSN() names.
func TestEmbeddedDatabaseStatementIsAQuotedIdentifier(t *testing.T) {
	c := assert.NewAborting(t)
	stmt := embeddedDatabaseStatement()
	c.Eq(`CREATE DATABASE "rafiki"`, stmt, "the create statement")
	c.StrContains(stmt, embedpg.Database, "the statement must name the embedded database, got: %s", stmt)
}

// "already there" is success and nothing else is. Both shapes are real: the
// sequential second caller gets duplicate_database, and a caller racing the
// first one at the same instant loses the pg_database unique index instead. A
// create that failed for any other reason must not be swallowed: the resolver
// promises a DSN that connects, and the next statement would fail far from the
// cause.
func TestDatabaseAlreadyExists(t *testing.T) {
	duplicate := &pgconn.PgError{Code: "42P04", Message: `database "rafiki" already exists`}
	raceLost := &pgconn.PgError{
		Code:           "23505",
		ConstraintName: pgDatabaseNameIndex,
		Message:        `duplicate key value violates unique constraint "pg_database_datname_index"`,
	}

	c := assert.NewAborting(t)
	c.True(databaseAlreadyExists(duplicate), "42P04 must count as the database being there already")
	c.True(databaseAlreadyExists(fmt.Errorf("exec: %w", duplicate)), "a wrapped 42P04 must still count")
	c.True(databaseAlreadyExists(raceLost), "losing pg_database_datname_index means the database arrived concurrently")

	c.False(databaseAlreadyExists(nil), "success is not a duplicate")
	c.False(databaseAlreadyExists(errors.New(`database "rafiki" already exists`)), "only the SQLSTATE may decide")
	c.False(databaseAlreadyExists(&pgconn.PgError{Code: "23505"}), "a unique violation elsewhere in the catalog is not this")
	c.False(databaseAlreadyExists(&pgconn.PgError{Code: "23505", ConstraintName: "users_email_key"}),
		"only pg_database's own index may be swallowed")
	c.False(databaseAlreadyExists(&pgconn.PgError{Code: "42501"}), "a permission failure is a different failure")
}

// stubCreateDatabase swaps the create seam for one that answers with errs in
// order (the last one repeats) and records every server it was asked about.
// The production seam connects to a cluster; the resolver's job — that the
// create runs on every resolve, against the maintenance database, and that only
// "it is already there" is tolerated — needs none.
func stubCreateDatabase(t *testing.T, errs ...error) *[]embedpg.Server {
	t.Helper()
	seen := make([]embedpg.Server, 0, 2)
	orig := createEmbeddedDatabase
	t.Cleanup(func() { createEmbeddedDatabase = orig })
	createEmbeddedDatabase = func(_ context.Context, s embedpg.Server) error {
		seen = append(seen, s)
		if len(errs) == 0 {
			return nil
		}
		err := errs[0]
		if len(errs) > 1 {
			errs = errs[1:]
		}
		return err
	}
	return &seen
}

// fakeEmbeddedServer simulates an initialized, stopped cluster. Its pg_ctl
// only reports running after a successful start, and rejects a second start.
// Use /tmp to keep the data directory within the Unix socket path limit.
func fakeEmbeddedServer(t *testing.T) embedpg.Server {
	t.Helper()
	c := assert.NewAborting(t)
	dir, err := os.MkdirTemp("/tmp", "epg")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	s := embedpg.Server{
		BinDir:   filepath.Join(dir, "bin"),
		DataDir:  filepath.Join(dir, "data"),
		LogPath:  filepath.Join(dir, "pg.log"),
		LockPath: filepath.Join(dir, "pg.lock"),
	}
	c.NoError(os.MkdirAll(filepath.Join(s.BinDir, "bin"), 0o755), "MkdirAll bin")
	c.NoError(os.WriteFile(filepath.Join(s.BinDir, "bin", "postgres"), nil, 0o755), "write postgres")
	pgctl := `#!/bin/sh
case "$1" in
status) test -f "$0.running" || exit 3 ;;
start) (set -C; : > "$0.running") ;;
*) exit 1 ;;
esac
`
	c.NoError(os.WriteFile(filepath.Join(s.BinDir, "bin", "pg_ctl"), []byte(pgctl), 0o755), "write pg_ctl")
	c.NoError(os.MkdirAll(s.DataDir, 0o700), "MkdirAll data dir")
	c.NoError(os.WriteFile(filepath.Join(s.DataDir, "PG_VERSION"), []byte(embedpg.MajorVersion+"\n"), 0o600), "PG_VERSION")
	c.NoError(os.WriteFile(filepath.Join(s.DataDir, "postgresql.conf"), []byte("# as initdb left it\n"), 0o600), "postgresql.conf")
	return s
}

// pointResolverAt starts the fake server with the resolver's tuning, writing
// its generated config and started snapshot before any provisioning call.
func pointResolverAt(t *testing.T, s embedpg.Server) {
	t.Helper()
	orig := newEmbeddedServer
	t.Cleanup(func() { newEmbeddedServer = orig })
	newEmbeddedServer = func() embedpg.Server { return s }
	_, err := embeddedServer().Ensure(t.Context())
	assert.NewAborting(t).NoError(err, "prepare and start the fake embedded server")
}

// Every embedded resolve provisions against the maintenance database, even
// when the database already exists: older installs still need role defaults.
// Creation races are handled inside the provisioner, not at the resolver boundary.
func TestResolveDSNEmbeddedCreatesTheDatabase(t *testing.T) {
	c := assert.NewAborting(t)
	s := fakeEmbeddedServer(t)
	pointResolverAt(t, s)
	const runs = 3
	seen := stubCreateDatabase(t)

	for run := 1; run <= runs; run++ {
		got, release, err := resolveDSN(context.Background(), embeddedDSN)
		c.NoError(err, "resolveDSN (run %d)", run)
		defer release()
		c.Eq(s.DSN(), got, "resolveDSN must hand back the server's own DSN (run %d)", run)
	}

	c.Eq(runs, len(*seen), "provisioning must run on every resolve, got %d attempt(s)", len(*seen))
	for i, srv := range *seen {
		c.Eq(s.DataDir, srv.DataDir, "attempt %d must be against the resolved server", i+1)
		cfg, err := pgconn.ParseConfig(srv.MaintenanceDSN())
		c.NoError(err, "parse the maintenance DSN (attempt %d)", i+1)
		c.Eq("postgres", cfg.Database, "attempt %d must be issued on the maintenance database", i+1)
	}
}

// A create that failed for any other reason is the resolver's error, wrapped as
// one: the caller gets no DSN at all rather than one naming a database that is
// not there.
func TestResolveDSNEmbeddedRefusesAfterACreateFailure(t *testing.T) {
	c := assert.NewAborting(t)
	pointResolverAt(t, fakeEmbeddedServer(t))
	stubCreateDatabase(t, errors.New("disk full"))

	got, _, err := resolveDSN(context.Background(), embeddedDSN)
	c.Error(err, "want an error when the database cannot be created, got nil")
	c.Eq("", got, "no DSN may be handed back after a failed create")
	c.ErrorContains(err, "embedded database", "the error must be wrapped as an embedded-database failure, got: %v", err)
	c.ErrorContains(err, embedpg.Database, "the error must name the database, got: %v", err)
	c.ErrorContains(err, "disk full", "the cause must survive, got: %v", err)
}

// The real claim, on a real cluster: the first resolveDSN starts a private
// server and creates its database, the DSN it returns really connects to that
// database, and the second resolveDSN finds it and reapplies role defaults.
//
// Gated on RAFIKI_TEST_EMBEDPG=1 because the first run downloads the pinned
// artifact (~73 MB on macOS, ~17 MB on Linux) from the embedpg release; the cache is
// shared with test/integration's embedded test, so a suite that ran that one
// pays nothing here. -count=1 always: go test's cache cannot see through to a
// server subprocess.
func TestEmbeddedDatabaseIsCreatedOnARealServer(t *testing.T) {
	c := assert.NewAborting(t)
	server := scratchEmbeddedDatabase(t)

	ctx := context.Background()
	first, release, err := resolveDSN(ctx, embeddedDSN)
	c.NoError(err, "resolveDSN on a fresh cluster")
	defer release()
	c.Eq(server.DSN(), first, "resolveDSN must return the server's own DSN")

	conn, err := pgx.Connect(ctx, first)
	c.NoError(err, "the resolved DSN must connect: %s", first)
	defer conn.Close(context.WithoutCancel(ctx))

	var current string
	c.NoError(conn.QueryRow(ctx, "SELECT current_database()").Scan(&current), "current_database")
	c.Eq(embedpg.Database, current, "the resolved DSN must land in the embedded database")

	var databases int64
	c.NoError(conn.QueryRow(ctx, "SELECT count(*) FROM pg_database WHERE datname = $1", embedpg.Database).Scan(&databases),
		"count the embedded database")
	c.Eq(int64(1), databases, "exactly one %s database", embedpg.Database)

	// The second resolve finds the database, so no CREATE is issued; provisioning
	// still reapplies the database-scoped role defaults.
	second, releaseSecond, err := resolveDSN(ctx, embeddedDSN)
	c.NoError(err, "the second resolveDSN must be a no-op, not an error")
	defer releaseSecond()
	c.Eq(first, second, "the second resolveDSN must return the same DSN")

	checkPath := func(dsn, want string) {
		t.Helper()
		fresh, err := pgx.Connect(ctx, dsn)
		c.NoError(err, "new connection for role defaults")
		defer fresh.Close(context.WithoutCancel(ctx))
		var got string
		c.NoError(fresh.QueryRow(ctx, "SHOW search_path").Scan(&got), "search_path")
		c.Eq(want, strings.ReplaceAll(got, " ", ""), "new connection search_path")
	}
	checkPath(first, rafikiSearchPath)
	checkPath(server.MaintenanceDSN(), `"$user",public`)

	// Simulate an existing install predating the role default. psql's separate
	// session fallback must work even before provisioning repairs the role.
	_, err = conn.Exec(ctx, `ALTER ROLE CURRENT_USER IN DATABASE rafiki RESET search_path`)
	c.NoError(err, "remove the role default")
	checkPath(first, `"$user",public`)
	t.Run("psql session fallback and explicit override", func(t *testing.T) {
		if _, err := exec.LookPath("psql"); err != nil {
			t.Skip("psql is not installed")
		}
		for _, tc := range []struct{ options, want string }{
			{"", rafikiSearchPath},
			{" options='-c statement_timeout=1234 -c search_path=pg_catalog'", "pg_catalog"},
		} {
			inv, err := psqlInvocation(embeddedDSN, first+tc.options,
				[]string{"-X", "-At", "-v", "ON_ERROR_STOP=1", "-c", "SHOW search_path"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(ctx, inv.path, inv.argv[1:]...)
			cmd.Env = inv.env
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("psql: %v: %s", err, out)
			}
			if got := strings.TrimSpace(string(out)); got != tc.want {
				t.Fatalf("psql search_path = %q, want %q", got, tc.want)
			}
		}
	})

	// Concurrent existing-database repairs must not race on pg_db_role_setting.
	errs := make(chan error, 4)
	for range 4 {
		go func() { errs <- createEmbeddedDatabaseFor(ctx, server) }()
	}
	for range 4 {
		c.NoError(<-errs, "concurrent repair")
	}
	checkPath(first, rafikiSearchPath)
	checkPath(server.MaintenanceDSN(), `"$user",public`)
}

func TestCLIResolveKeepsEmbeddedPoolAlive(t *testing.T) {
	server := scratchEmbeddedDatabase(t)
	oldListening := daemonListening
	daemonListening = func() (bool, string) { return false, "" }
	t.Cleanup(func() { daemonListening = oldListening })
	t.Setenv("RAFIKI_PG_WORK_MEM", "8MB")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	c := assert.NewAborting(t)
	pool, closePool, err := openResolvedDatabasePool(ctx, embeddedDSN)
	c.NoError(err)
	defer closePool()
	conn, err := pool.Acquire(ctx)
	c.NoError(err)
	defer conn.Release()
	var before, after string
	c.NoError(conn.QueryRow(ctx, "SELECT pg_postmaster_start_time()::text").Scan(&before))

	// A competing resolver wants new tuning and sees no daemon listening.
	t.Setenv("RAFIKI_PG_WORK_MEM", "24MB")
	competing := embeddedServerForResolve()
	var progress strings.Builder
	competing.Progress = &progress
	_, err = competing.Ensure(ctx)
	c.NoError(err)
	c.StrContains(progress.String(), "running with settings other than rafiki.conf")
	c.NoError(conn.QueryRow(ctx, "SELECT pg_postmaster_start_time()::text").Scan(&after))
	c.Eq(before, after, "the original postmaster and pooled connection must survive")

	conn.Release()
	closePool()
	_, err = competing.Ensure(ctx)
	c.NoError(err)
	fresh, err := pgx.Connect(ctx, server.DSN())
	c.NoError(err)
	defer fresh.Close(ctx)
	var workMem string
	c.NoError(fresh.QueryRow(ctx, "SHOW work_mem").Scan(&workMem))
	c.Eq("24MB", workMem, "the competing settings can apply after pool close")
}

func scratchEmbeddedDatabase(t *testing.T) embedpg.Server {
	t.Helper()
	if os.Getenv("RAFIKI_TEST_EMBEDPG") != "1" {
		t.Skip("RAFIKI_TEST_EMBEDPG=1 runs this against a real embedded server (downloads the pinned binaries once)")
	}
	c := assert.NewAborting(t)

	// os.UserCacheDir() must be read BEFORE XDG_CACHE_HOME is pointed at the
	// scratch tree, or the binaries would be looked for in the tree it is about
	// to name.
	cache, err := os.UserCacheDir()
	c.NoError(err, "UserCacheDir")
	root, err := os.MkdirTemp("/tmp", "epg")
	c.NoError(err, "MkdirTemp")

	// A SHORT root under /tmp, never t.TempDir(): the server's only socket lives
	// inside its data directory, so a long path is refused before anything runs.
	t.Setenv("XDG_DATA_HOME", filepath.Join(root, "data"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(root, "state"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(cache, "rafiki-test-embedpg"))

	server := embedpg.Default()
	// Stop the scratch server before removing its data directory. A failed
	// stop leaves the directory in place for manual cleanup.
	t.Cleanup(func() {
		if !stopEmbeddedServer(t, server) {
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Logf("remove %s: %v", root, err)
		}
	})

	return server
}

// stopEmbeddedServer stops a private server this test started and reports
// whether it is gone. A failure is logged rather than fatal: the data dir is
// what lets a human finish the job.
func stopEmbeddedServer(t *testing.T, s embedpg.Server) bool {
	t.Helper()
	pgctl := filepath.Join(s.BinDir, "bin", "pg_ctl")
	out, err := exec.Command(pgctl, "stop", "-D", s.DataDir, "-m", "fast", "-w").CombinedOutput()
	if err != nil {
		t.Logf("pg_ctl stop: %v: %s (data dir left at %s)", err, strings.TrimSpace(string(out)), s.DataDir)
		return false
	}
	return true
}

// fakeCatalog is a dbCatalog with scripted answers, recording what it was asked.
type fakeCatalog struct {
	exists    bool
	existsErr error
	legacy    bool
	legacyErr error
	execErr   error
	execErrs  []error
	queries   []string
	execs     []string
}

func (f *fakeCatalog) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	f.queries = append(f.queries, sql)
	switch sql {
	case databaseExistsSQL:
		if f.existsErr != nil {
			return fakeRow{err: f.existsErr}
		}
		if f.exists {
			return fakeRow{ok: true}
		}
		return fakeRow{err: pgx.ErrNoRows}
	case legacySchemaSQL:
		if f.legacyErr != nil {
			return fakeRow{err: f.legacyErr}
		}
		if f.legacy {
			return fakeRow{ok: true}
		}
		return fakeRow{err: pgx.ErrNoRows}
	}
	return fakeRow{err: fmt.Errorf("unexpected query: %s", sql)}
}

func (f *fakeCatalog) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	f.execs = append(f.execs, sql)
	if len(f.execErrs) > 0 {
		err := f.execErrs[0]
		f.execErrs = f.execErrs[1:]
		return pgconn.CommandTag{}, err
	}
	return pgconn.CommandTag{}, f.execErr
}

// fakeRow answers one Scan: ok means "a row was there".
type fakeRow struct {
	ok  bool
	err error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if !r.ok {
		return pgx.ErrNoRows
	}
	if len(dest) == 1 {
		if p, ok := dest[0].(*int); ok {
			*p = 1
		}
	}
	return nil
}

// The existence query is what keeps the CREATE — and the ERROR line PostgreSQL
// writes into pg.log for a database that is already there — off every resolve,
// `psql`, `migrate` and `user create`. Only a miss creates.
func TestCreateDatabaseSkipsTheCreateWhenItExists(t *testing.T) {
	c := assert.NewAborting(t)
	cat := &fakeCatalog{exists: true}

	c.NoError(createDatabaseUnlessPresent(context.Background(), cat), "createDatabaseUnlessPresent")
	c.EqDeep([]string{databaseExistsSQL}, cat.queries, "exactly the existence query, got")
	c.Eq(0, len(cat.execs), "no CREATE may be issued when the database exists, got: %v", cat.execs)
}

// A miss creates, and the legacy-schema probe runs on that path only.
func TestCreateDatabaseCreatesOnAMiss(t *testing.T) {
	c := assert.NewAborting(t)
	cat := &fakeCatalog{}

	c.NoError(createDatabaseUnlessPresent(context.Background(), cat), "createDatabaseUnlessPresent")
	c.EqDeep([]string{embeddedDatabaseStatement()}, cat.execs, "the create, got")
	c.EqDeep([]string{databaseExistsSQL, legacySchemaSQL}, cat.queries, "the catalog queries, got")
}

// A create that cannot even check whether the database is there is a failure: the
// resolver promises a DSN that connects, and guessing would send the next
// statement at a database that may not exist.
func TestCreateDatabaseRefusesWhenTheExistenceCheckFails(t *testing.T) {
	c := assert.NewAborting(t)
	cat := &fakeCatalog{existsErr: errors.New("connection reset by peer")}

	err := createDatabaseUnlessPresent(context.Background(), cat)
	c.Error(err, "want an error when the catalog cannot be asked, got nil")
	c.StrContains(err.Error(), "checking whether the "+embedpg.Database+" database exists", "error, got: %v", err)
	c.StrContains(err.Error(), "connection reset by peer", "the cause must survive, got: %v", err)
	c.Eq(0, len(cat.execs), "no CREATE may be attempted after a failed check, got: %v", cat.execs)
}

// A data directory from before the embedded database had its own name keeps the
// whole schema in the maintenance database. Creating the new, empty one is still
// right — the databases are both on disk — but it must not happen silently, or
// the operator discovers it as "all my history is gone".
func TestCreateDatabaseWarnsWhenTheMaintenanceDatabaseHoldsRafikiData(t *testing.T) {
	c := assert.NewAborting(t)
	logs := captureLogs(t)
	cat := &fakeCatalog{legacy: true}

	c.NoError(createDatabaseUnlessPresent(context.Background(), cat), "createDatabaseUnlessPresent")
	c.EqDeep([]string{embeddedDatabaseStatement()}, cat.execs, "the create still happens, got")

	logged := logs.String()
	c.StrContains(logged, "level=WARN", "the split must be a warning, got: %s", logged)
	c.StrContains(logged, "creating="+embedpg.Database, "the warning must name the database being created, got: %s", logged)
	c.StrContains(logged, "existing="+embedpg.MaintenanceDatabase, "the warning must name the database that already holds the data, got: %s", logged)
}

// The probe runs on the create path only: a database that is already there has
// nothing to warn about, and one catalog query is enough for the case that does.
func TestCreateDatabaseDoesNotProbeForLegacySchemaWhenItExists(t *testing.T) {
	c := assert.NewAborting(t)
	logs := captureLogs(t)
	cat := &fakeCatalog{exists: true, legacy: true}

	c.NoError(createDatabaseUnlessPresent(context.Background(), cat), "createDatabaseUnlessPresent")
	c.EqDeep([]string{databaseExistsSQL}, cat.queries, "only the existence query, got")
	c.NotStrContains(logs.String(), "level=WARN", "a database that exists must warn about nothing, got: %s", logs.String())
}

// A failed probe is silent: not knowing whether the maintenance database holds a
// rafiki schema is no reason to refuse to create the one the daemon needs.
func TestCreateDatabaseIgnoresAFailedLegacyProbe(t *testing.T) {
	c := assert.NewAborting(t)
	cat := &fakeCatalog{legacyErr: errors.New("permission denied for schema")}

	c.NoError(createDatabaseUnlessPresent(context.Background(), cat), "createDatabaseUnlessPresent")
	c.EqDeep([]string{embeddedDatabaseStatement()}, cat.execs, "the create must still happen, got")
}

// The real dial: the create must be issued on the MAINTENANCE database, because
// on a fresh cluster the other one does not exist yet and a CREATE cannot run
// from the database it creates. The dial fails here — there is no cluster — and
// the error names the database it tried, which is the pin.
func TestCreateEmbeddedDatabaseDialsTheMaintenanceDSN(t *testing.T) {
	c := assert.NewAborting(t)
	root, err := os.MkdirTemp("/tmp", "epg") // short: the socket lives in the data dir
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	s := embedpg.Server{
		BinDir:  filepath.Join(root, "bin"),
		DataDir: filepath.Join(root, "pg"),
	}

	err = createEmbeddedDatabaseFor(context.Background(), s)
	c.Error(err, "want a connection error, got nil")
	c.StrContains(err.Error(), "database="+embedpg.MaintenanceDatabase,
		"the create must dial the maintenance database, got: %v", err)
	c.NotStrContains(err.Error(), "database="+embedpg.Database,
		"the create must not dial the database it is creating, got: %v", err)
}
