package embedpg

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// fakePgCtl writes a pg_ctl at s.BinDir/bin that appends its arguments to a log
// file and then runs body. The body sees "$1" (the verb) and "$@" as a real
// pg_ctl would. The environment is NOT a channel here: verifiable subprocess
// environ is limited to the whitelist in execEnv, so a script can only be told
// what to do by its own text.
func fakePgCtl(t *testing.T, body string) (Server, string) {
	t.Helper()
	s := testServer(t)
	return s, writeFakePgCtl(t, s, body)
}

func writeFakePgCtl(t *testing.T, s Server, body string) string {
	t.Helper()
	bin := filepath.Join(s.BinDir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	log := filepath.Join(s.BinDir, "pg_ctl.calls")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> " + shellQuote(log) + "\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(bin, "pg_ctl"), []byte(script), 0o755); err != nil {
		t.Fatalf("write pg_ctl: %v", err)
	}
	return log
}

// shellQuote single-quotes a path for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// pgCtlCalls returns the argument lines the fake recorded.
func pgCtlCalls(t *testing.T, log string) []string {
	t.Helper()
	b, err := os.ReadFile(log)
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimRight(string(b), "\n"), "\n")
}

// pgCtlStopNoServer is what the PINNED pg_ctl (PostgreSQL 18.3) really prints for
// `pg_ctl stop` on a cluster that is not running, copied from a real run against
// an initdb'd, stopped data directory:
//
//	pg_ctl: PID file "/tmp/rfstop/pg/postmaster.pid" does not exist
//	Is server running?
//
// and it exits 1. "no server running" — which an earlier version of Stop matched —
// is what STATUS prints, with exit 3. That is the whole reason the idempotence
// answer comes from Status and not from this text.
const pgCtlStopNoServer = `dir=""
prev=""
for a in "$@"; do
	if [ "$prev" = "-D" ]; then dir="$a"; fi
	prev="$a"
done
echo "pg_ctl: PID file \"$dir/postmaster.pid\" does not exist" >&2
echo "Is server running?" >&2
exit 1`

// Status is the exported question a caller asks BEFORE deciding to stop the
// server, so it must never start one: pg_ctl's own exit codes are the answer —
// 0 running, 3 not running, anything else a failure worth reporting.
func TestStatusReportsPgCtlExitCodes(t *testing.T) {
	c := assert.NewAborting(t)

	s, log := fakePgCtl(t, "exit 0")
	running, err := s.Status(context.Background())
	c.NoError(err, "Status returned error for exit 0")
	c.True(running, "exit 0 must mean running")
	c.EqDeep([]string{"status -D " + s.DataDir}, pgCtlCalls(t, log), "pg_ctl argv, got")

	s, _ = fakePgCtl(t, "exit 3")
	running, err = s.Status(context.Background())
	c.NoError(err, "exit 3 is \"not running\", not a failure")
	c.False(running, "exit 3 must mean not running")

	s, _ = fakePgCtl(t, `echo "pg_ctl: cannot stat the directory" >&2
exit 4`)
	_, err = s.Status(context.Background())
	c.Error(err, "want an error for an unexpected exit code, got nil")
	c.StrContains(err.Error(), "status failed", "error, got: %v", err)
	c.StrContains(err.Error(), "cannot stat the directory", "the failure must carry pg_ctl's own message, got: %v", err)
}

// Stop waits for a "fast" shutdown, bounded, and answers "the server is down"
// with success — including when pg_ctl itself reports failure, because the
// pinned 18.3 reports an already-stopped cluster as an error whose text is not
// the string its status prints.
func TestStopIsBoundedAndIdempotent(t *testing.T) {
	c := assert.NewAborting(t)

	s, log := fakePgCtl(t, "exit 0")
	c.NoError(s.Stop(context.Background()), "Stop returned error for a clean shutdown")
	calls := pgCtlCalls(t, log)
	c.Eq(1, len(calls), "pg_ctl must be called once, got: %v", calls)
	c.Eq("stop -m fast -w -t 60 -D "+s.DataDir, calls[0], "pg_ctl argv, got")
	c.True(strings.Contains(calls[0], "-w"), "Stop must WAIT for the postmaster to exit, got: %s", calls[0])

	// A cluster that is not running: pg_ctl fails (exit 1, the real text above)
	// and status says not running (exit 3). That is the state the caller wanted.
	s, _ = fakePgCtl(t, `case "$1" in
status) exit 3 ;;
stop) `+pgCtlStopNoServer+` ;;
esac`)
	c.NoError(s.Stop(context.Background()), "a server that is not running is not an error")

	// A stop that failed while the server is still up is a failure worth
	// reporting: status says running, so the caller must hear about it.
	s, _ = fakePgCtl(t, `case "$1" in
status) exit 0 ;;
stop) echo "pg_ctl: server does not shut down" >&2; exit 1 ;;
esac`)
	err := s.stopLocked(context.Background(), 250*time.Millisecond)
	c.Error(err, "want an error for a failed shutdown, got nil")
	c.StrContains(err.Error(), "stop failed", "error, got: %v", err)
	c.StrContains(err.Error(), "does not shut down", "the failure must carry pg_ctl's own message, got: %v", err)

	// If even the status check fails, the stop error is still the headline and
	// the status failure rides along rather than being lost.
	s, _ = fakePgCtl(t, `case "$1" in
status) echo "pg_ctl: cannot stat the directory" >&2; exit 4 ;;
stop) echo "pg_ctl: bad things" >&2; exit 1 ;;
esac`)
	err = s.stopLocked(context.Background(), 250*time.Millisecond)
	c.Error(err, "want an error when status cannot answer, got nil")
	c.StrContains(err.Error(), "bad things", "error, got: %v", err)
	c.StrContains(err.Error(), "cannot stat the directory", "the status failure must be named too, got: %v", err)
}

// Stop returns the lock before it returns: two Stops in a row must not deadlock
// against the first one's flock.
func TestStopReleasesTheLock(t *testing.T) {
	s, _ := fakePgCtl(t, "exit 0")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c := assert.NewAborting(t)
	c.NoError(s.Stop(ctx), "first Stop")
	c.NoError(s.Stop(ctx), "second Stop must not wait on the first one's lock")
}

// StopLocked exists for a caller that already holds Lock — a physical backup,
// which must hold it across stop → copy → start. Taking it again there would
// deadlock the process against itself, so this pins that it does not.
func TestStopLockedRunsUnderAHeldLock(t *testing.T) {
	s, _ := fakePgCtl(t, "exit 0")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c := assert.NewAborting(t)
	release, err := s.Lock(ctx)
	c.NoError(err, "Lock")
	defer release()

	c.NoError(s.StopLocked(ctx), "StopLocked under a held Lock (a deadlock would show as a deadline here)")
}

// Stop is a state change, so it takes the flock every other one takes: a held
// lock must make Stop wait (and give up when its context does), not quietly stop
// a server another process is starting.
func TestStopTakesTheLock(t *testing.T) {
	s, _ := fakePgCtl(t, "exit 0")
	holder, err := os.OpenFile(s.LockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer holder.Close()
	if err := syscall.Flock(int(holder.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("Flock: %v", err)
	}
	defer func() { _ = syscall.Flock(int(holder.Fd()), syscall.LOCK_UN) }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err = s.Stop(ctx)
	elapsed := time.Since(start)

	c := assert.NewAborting(t)
	c.ErrorIs(err, context.Canceled)
	c.Less(2*time.Second, elapsed, "Stop waited %s behind a held lock", elapsed)
}

// Lock's release is idempotent, because the callers that hold the lock for a
// scope (a backup's defer, a test's defer) may release on more than one path.
func TestLockReleaseIsIdempotent(t *testing.T) {
	s := testServer(t)
	c := assert.NewAborting(t)

	release, err := s.Lock(context.Background())
	c.NoError(err, "Lock")
	release()
	release()

	// The lock is really free again: a second Lock succeeds promptly.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	release2, err := s.Lock(ctx)
	c.NoError(err, "a second Lock after a double release")
	release2()
}

func requireRealServer(t *testing.T) {
	t.Helper()
	if os.Getenv("RAFIKI_TEST_EMBEDPG") != "1" {
		t.Skip("RAFIKI_TEST_EMBEDPG=1 runs this against a real embedded server (downloads the pinned binaries once)")
	}
}

// realServer creates a short private socket path and reuses the test binary cache.
func realServer(t *testing.T) Server {
	t.Helper()
	requireRealServer(t)
	c := assert.NewAborting(t)

	// os.UserCacheDir() must be read BEFORE XDG_CACHE_HOME is pointed at the
	// scratch tree, or the binaries would be looked for in the tree it is about
	// to name.
	cache, err := os.UserCacheDir()
	c.NoError(err, "UserCacheDir")
	root, err := os.MkdirTemp("/tmp", "epg") // short: the socket lives in the data dir
	c.NoError(err, "MkdirTemp")
	t.Setenv("XDG_DATA_HOME", filepath.Join(root, "data"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(root, "state"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(cache, "rafiki-test-embedpg"))

	s := Default()
	t.Cleanup(func() {
		if _, err := os.Stat(filepath.Join(s.DataDir, "PG_VERSION")); err == nil {
			if err := s.Stop(context.Background()); err != nil {
				t.Errorf("stop test server: %v", err)
			}
		}
		if err := os.RemoveAll(root); err != nil {
			t.Logf("remove %s: %v", root, err)
		}
	})
	return s
}

// The pinned pg_ctl reports an already stopped cluster as a stop failure.
func TestStopIsIdempotentOnARealCluster(t *testing.T) {
	s := realServer(t)
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	_, err := s.Ensure(ctx)
	c.NoError(err, "Ensure")

	c.NoError(s.Stop(ctx), "stopping a running server")
	c.NoError(s.Stop(ctx), "a stop of a stopped server must be success against the real pg_ctl")
	running, err := s.Status(ctx)
	c.NoError(err, "Status after two stops")
	c.False(running, "the server must be down")

	// And it can come back: Ensure is what a backup's restart calls.
	if _, err := s.Ensure(ctx); err != nil {
		t.Fatalf("Ensure after a stop: %v", err)
	}
}

// fakeRunningServer models an initialized server without invoking PostgreSQL.
func fakeRunningServer(t *testing.T) (Server, string) {
	t.Helper()
	c := assert.NewAborting(t)
	dir, err := os.MkdirTemp("/tmp", "epg")
	c.NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	s := Server{
		BinDir: filepath.Join(dir, "bin"), DataDir: filepath.Join(dir, "data"),
		LogPath: filepath.Join(dir, "pg.log"), LockPath: filepath.Join(dir, "pg.lock"),
	}
	log := writeFakePgCtl(t, s, `case "$1" in
status) exit 0 ;;
*) exit 99 ;;
esac`)
	c.NoError(os.WriteFile(filepath.Join(s.BinDir, "bin", "postgres"), nil, 0o755))
	c.NoError(os.MkdirAll(s.DataDir, 0o700))
	c.NoError(os.WriteFile(filepath.Join(s.DataDir, "PG_VERSION"), []byte(MajorVersion+"\n"), 0o600))
	c.NoError(os.WriteFile(filepath.Join(s.DataDir, "postgresql.conf"), []byte(includeLine), 0o600))
	c.NoError(s.writeRafikiConf())
	return s, log
}

// A caller already holding Lock can run EnsureLocked without a second flock.
func TestEnsureLockedRunsUnderAHeldLock(t *testing.T) {
	s, log := fakeRunningServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := assert.NewAborting(t)
	release, err := s.Lock(ctx)
	c.NoError(err, "Lock")
	defer release()

	s.RestartStale = func() bool { t.Fatal("adopting unchanged settings must not request a restart"); return true }
	dsn, err := s.EnsureLocked(ctx)
	c.NoError(err, "EnsureLocked under a held Lock (a deadlock would show as a deadline here)")
	c.Eq(s.DSN(), dsn, "EnsureLocked's DSN")
	c.Eq(s.fixedRafikiConfBody(), readSettingsFile(t, s, startedConfName))
	assertPgCtlVerbs(t, log, "status")
}

// Status reports running until the stop barrier opens.
func TestEnsureCompletesInterruptedRestart(t *testing.T) {
	s, _ := fakeRunningServer(t)
	stopped := shellQuote(filepath.Join(s.DataDir, "stopped"))
	interruptStopDuringRestart(t, s,
		"case \"$1\" in\nstatus) test ! -e "+stopped+" || exit 3 ;;\n"+
			"start) rm -f "+stopped+" ;;\nesac", ": > "+stopped, func(ctx context.Context) {
			running, err := s.Status(ctx)
			c := assert.NewAborting(t)
			c.NoError(err)
			c.True(running, "the postmaster must be running after cancellation")
		})
}

func TestEnsureCompletesInterruptedRestartOnARealServer(t *testing.T) {
	s := realServer(t)
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	_, err := s.Ensure(ctx)
	c.NoError(err)
	realBin := filepath.Join(s.BinDir, "bin")
	pgctl := shellQuote(filepath.Join(realBin, "pg_ctl"))
	// Gate the real stop so the server is still up when cancellation lands.
	// The cached shared artifact is never modified.
	bin := filepath.Join(s.DataDir, "fixture", "bin")
	c.NoError(os.MkdirAll(bin, 0o700))
	c.NoError(os.Symlink(filepath.Join(s.BinDir, "bin", "postgres"), filepath.Join(bin, "postgres")))
	s.BinDir = filepath.Dir(bin)
	interruptStopDuringRestart(t, s, "exec "+pgctl+" \"$@\"", "exec "+pgctl+" \"$@\"", func(ctx context.Context) {
		cmd := command(ctx, filepath.Join(realBin, "psql"), "-XAt", "-d", s.MaintenanceDSN(), "-c", "SELECT 1")
		out, err := cmd.CombinedOutput()
		c.NoError(err, "query after interrupted restart: %s", out)
		c.Eq("1", strings.TrimSpace(string(out)))
	})
}

func interruptStopDuringRestart(t *testing.T, s Server, other, stop string, verify func(context.Context)) {
	t.Helper()
	c := assert.NewAborting(t)
	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	s.RestartStale = func() bool { return true }
	requested := filepath.Join(s.DataDir, "stop-requested")
	proceed := filepath.Join(s.DataDir, "stop-proceed")
	writeFakePgCtl(t, s, `if [ "$1" = stop ]; then
	: > `+shellQuote(requested)+`
	for n in 1 2 3 4 5; do
		for tick in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
			if [ -e `+shellQuote(proceed)+` ]; then
				`+stop+`
				exit $?
			fi
			sleep 0.05
		done
	done
	exit 99
fi
`+other)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	callCtx, interrupt := context.WithCancel(ctx)
	defer interrupt()
	done := make(chan error, 1)
	go func() { _, err := s.Ensure(callCtx); done <- err }()
	waitForStopMarker(t, ctx, done, requested)
	interrupt()
	assertRestartWaits(t, done)
	c.NoError(os.WriteFile(proceed, nil, 0o600))
	select {
	case err := <-done:
		c.ErrorIs(err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("Ensure did not finish the restart")
	}
	verify(ctx)
}

func waitForStopMarker(t *testing.T, ctx context.Context, done <-chan error, marker string) {
	t.Helper()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("Ensure returned before the stop barrier: %v", err)
		case <-ctx.Done():
			t.Fatal("stop barrier not reached")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func assertRestartWaits(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("Ensure returned before shutdown completed: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestStopLockedRunsWithCanceledContext(t *testing.T) {
	s, log := fakePgCtl(t, "exit 0")
	c := assert.NewAborting(t)
	unlock, err := s.Lock(t.Context())
	c.NoError(err)
	defer unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c.NoError(s.StopLocked(ctx))
	assertPgCtlVerbs(t, log, "stop")
}

func TestEnsureWaitsAfterEarlyStopError(t *testing.T) {
	s, _ := fakeRunningServer(t)
	c := assert.NewAborting(t)
	requested := shellQuote(filepath.Join(s.DataDir, "stop-requested"))
	checked := filepath.Join(s.DataDir, "pending-stop-checked")
	proceed := filepath.Join(s.DataDir, "stop-proceed")
	writeFakePgCtl(t, s, `case "$1" in
stop) : > `+requested+`; exit 1 ;;
status)
	if [ -e `+requested+` ]; then
		if [ -e `+shellQuote(proceed)+` ]; then exit 3; fi
		: > `+shellQuote(checked)+`
	fi ;;
start) rm -f `+requested+` ;;
esac`)
	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	s.RestartStale = func() bool { return true }
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := s.Ensure(ctx); done <- err }()
	waitForStopMarker(t, ctx, done, checked)
	// Open the barrier even if the assertion fails, so the stop can settle.
	defer func() { _ = os.WriteFile(proceed, nil, 0o600) }()
	assertRestartWaits(t, done)
	c.NoError(os.WriteFile(proceed, nil, 0o600))
	select {
	case err := <-done:
		c.NoError(err)
	case <-ctx.Done():
		t.Fatal("Ensure did not recover after the early stop error")
	}
	running, err := s.Status(ctx)
	c.NoError(err)
	c.True(running, "the postmaster must be running after recovery")
}

func TestEnsureDefersRestartWhileServerIsClaimed(t *testing.T) {
	s, log := fakeRunningServer(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	release, err := s.EnsureForUse(ctx)
	c.NoError(err)
	defer release()
	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	s.RestartStale = func() bool { return true }
	_, err = s.Ensure(ctx)
	c.NoError(err, "a competing Ensure must leave the claimed server running")
	assertPgCtlVerbs(t, log, "status", "status")
	release()
	// Once the claim is gone, Ensure may replace the server.
	writeFakePgCtl(t, s, "exit 0")
	_, err = s.Ensure(ctx)
	c.NoError(err)
	assertPgCtlVerbs(t, log, "status", "status", "status", "stop", "start")
}
