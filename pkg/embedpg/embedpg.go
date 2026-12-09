// Package embedpg runs a private PostgreSQL 18 for a single-machine rafiki
// install: it downloads and verifies the server binaries, initialises a data
// directory, and starts the server listening on a unix socket only. It is
// daemon-only: cmd/rafiki must never import it.
//
// Every subprocess it starts gets a minimal environment (see command): the
// postmaster outlives the command that started it, so nothing rafikid was
// started with — RAFIKI_SECRETS_KEY above all — may be readable from it.
package embedpg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.graveland.dev/rafiki/pkg/paths"
)

// Server is one private PostgreSQL instance: where its binaries live, where its
// data directory is, and how to start it. The zero value is not usable; build
// one from Default or fill the fields in.
type Server struct {
	BinDir   string       // extracted tree root: bin/, lib/, share/
	DataDir  string       // PGDATA, mode 0700; also the unix socket directory
	LogPath  string       // server log, pg_ctl -l
	LockPath string       // flock serialising Ensure across processes
	BaseURL  string       // release download base; DefaultBaseURL when empty
	Client   *http.Client // http.DefaultClient when nil
	Progress io.Writer    // download progress lines; nil = silent
	// RestartStale decides whether Ensure may restart a running server whose
	// binary or settings differ from those requested and no use claim is held.
	// Nil or false leaves it
	// running and warns on Progress. Restarting drops every open connection.
	RestartStale func() bool
	// Settings are extra postgresql.conf settings written to rafiki.conf after
	// the fixed ones, in order, as single-quoted strings. The caller is trusted
	// to pass only tuning settings. The fixed listener, socket and preload
	// settings cannot be overridden through this field.
	Settings []Setting
}

// Setting is a named PostgreSQL tuning value.
type Setting struct{ Name, Value string }

// Default is the per-user install: binaries in the cache (re-fetchable), data
// in the data dir (precious), the log in the state dir.
func Default() Server {
	return Server{
		BinDir:   filepath.Join(paths.CacheDir(), "embedpg", Version+"-"+runtime.GOOS+"-"+runtime.GOARCH),
		DataDir:  filepath.Join(paths.DataDir(), "pg"),
		LogPath:  filepath.Join(paths.StateDir(), "pg.log"),
		LockPath: filepath.Join(paths.DataDir(), "pg.lock"),
	}
}

// Database is the database this server is FOR: the one rafikid migrates and
// serves from. initdb creates only the maintenance database, so this one does
// not exist until something creates it — and this package opens no connection,
// so it is cmd/rafikid (resolveDSN) that does, from MaintenanceDSN. The name
// lives here because naming a connection is what this package does.
const Database = "rafiki"

// MaintenanceDatabase is the database initdb always creates. A CREATE DATABASE
// cannot run inside a transaction block and cannot run from the database it is
// creating, so it is issued from here: the one database that always exists. It
// is exported because a caller that creates Database has to name both — an
// install that already holds rafiki's schema HERE is the one a fresh, empty
// Database would silently replace.
const MaintenanceDatabase = "postgres"

// DSN is the libpq keyword/value string that reaches this server's database.
// The host is the data directory — a path, not a hostname — which is how libpq
// names a unix socket directory; sslmode=disable because a socket is not a
// network.
//
// It names Database, which on a fresh cluster does not exist yet: dial it only
// after creating it, or over MaintenanceDSN.
func (s Server) DSN() string {
	return s.conninfo(Database)
}

// MaintenanceDSN is the same connection string pointing at the maintenance
// database instead: what a caller connects to in order to CREATE the database
// DSN names. Same host, port, user and sslmode — the same server, since only
// dbname differs — so nothing here decides which database rafikid uses.
func (s Server) MaintenanceDSN() string {
	return s.conninfo(MaintenanceDatabase)
}

// conninfo is the one place this package builds a connection string, so the two
// DSNs above cannot drift apart in anything but the database name.
func (s Server) conninfo(database string) string {
	return "host=" + quoteConninfo(s.DataDir) +
		" port=" + strconv.Itoa(Port) +
		" user=rafiki dbname=" + database + " sslmode=disable"
}

// quoteConninfo quotes one libpq keyword/value value: wrapped in single quotes,
// with backslashes and single quotes escaped. libpq's parser reads a backslash
// inside single quotes as an escape, so a path containing either character
// survives the round trip through pgconn.ParseConfig.
func quoteConninfo(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "'", `\'`)
	return "'" + v + "'"
}

// Ensure makes the server ready and returns its DSN. It is safe to call from
// several processes at once: the whole body runs under an exclusive flock on
// LockPath, so a second caller waits and then finds the work already done.
//
// It starts the server and never creates Database: this package opens no
// connection, and creating a database is a connection. A caller that wants to
// dial the returned DSN creates it first (cmd/rafikid's resolveDSN).
func (s Server) Ensure(ctx context.Context) (string, error) {
	release, err := s.Lock(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	return s.EnsureLocked(ctx)
}

// EnsureForUse makes the cluster ready and claims it before releasing Lock.
// Hold the returned release function until the last database connection closes.
// The claim blocks automatic restarts, not explicit physical maintenance.
//
// Lock waits only on ctx, like Ensure: another holder can keep it for minutes
// (a stale restart, the first binary download, a physical backup or restore
// copy), and that holder is making progress, so a fixed deadline here would
// fail a daemon or CLI start that only needed to wait.
func (s Server) EnsureForUse(ctx context.Context) (release func(), err error) {
	unlock, err := s.Lock(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if _, err := s.EnsureLocked(ctx); err != nil {
		return nil, err
	}
	claim, err := s.openUseLock()
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(claim.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = claim.Close()
		return nil, fmt.Errorf("embedpg: claiming server for use: %w", err)
	}
	var once sync.Once
	return func() { once.Do(func() { _ = claim.Close() }) }, nil
}

func (s Server) openUseLock() (*os.File, error) {
	claim, err := os.OpenFile(s.LockPath+".use", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("embedpg: opening server use lock: %w", err)
	}
	return claim, nil
}

// restartUnclaimed is called under Lock, which also serializes new claims.
func (s Server) restartUnclaimed() (bool, error) {
	claim, err := s.openUseLock()
	if err != nil {
		return false, err
	}
	defer claim.Close()
	err = syscall.Flock(int(claim.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("embedpg: checking server use lock: %w", err)
	}
	return true, nil
}

// EnsureLocked is Ensure for a caller that ALREADY holds Lock: the same
// download, initdb, prepare and start, without taking the flock again. A
// physical restore needs it — it holds the lock across stop → rename → rename →
// start, and Ensure taking it a second time from one process would deadlock
// against itself — exactly as StopLocked is Stop's counterpart.
//
// Calling this without the lock is safe only when nobody else can touch the
// server: every other path that changes it takes the lock.
func (s Server) EnsureLocked(ctx context.Context) (string, error) {
	// The socket path is a hard limit of the platform, and it is checked before
	// anything is written or downloaded: discovering it after a 100 MB download
	// would be a wasted download on every attempt.
	if err := s.checkDataDir(); err != nil {
		return "", err
	}
	if err := s.ensureBinaries(ctx); err != nil {
		return "", err
	}
	if err := s.initIfNeeded(ctx); err != nil {
		return "", err
	}
	if err := s.checkVersion(); err != nil {
		return "", err
	}
	running, err := s.Status(ctx)
	if err != nil {
		return "", err
	}
	marker := filepath.Join(s.DataDir, startedConfName)
	previous, err := readRegularConf(marker)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("embedpg: reading previous settings: %w", err)
	}
	if running {
		if previous == nil {
			previous, err = s.adoptRunningConf(marker)
			if err != nil {
				return "", err
			}
		}
		if !s.canRestoreConf(string(previous)) {
			return "", s.runningConfRefusal(fmt.Errorf("%s is not a generated config for this data directory", marker))
		}
	}
	if err := s.prepareDataDir(); err != nil {
		return "", err
	}
	if running {
		if err := s.replaceStale(ctx, previous); err != nil {
			return "", err
		}
	} else if err := s.startWithRollback(ctx, false, previous); err != nil {
		return "", err
	}
	return s.DSN(), nil
}

// runningBinary is the postgres executable the running postmaster was started
// from, as the first token of postmaster.opts, or "" when the file is absent or
// unreadable. The path is everything before the first quoted argument, so a
// directory with a space in it survives.
func (s Server) runningBinary() string {
	b, err := os.ReadFile(filepath.Join(s.DataDir, "postmaster.opts"))
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(string(b), "\n")
	path, _, _ := strings.Cut(line, ` "`)
	return strings.TrimSpace(path)
}

// adoptRunningConf seeds a rollback copy before any rewrite, even when a restart
// will be refused. With no started copy, accept only the exact fixed config a
// server without tuning support writes, and only if it is already included.
func (s Server) adoptRunningConf(marker string) ([]byte, error) {
	conf := filepath.Join(s.DataDir, rafikiConfName)
	body, err := readRegularConf(conf)
	if errors.Is(err, os.ErrNotExist) {
		return nil, s.runningConfRefusal(fmt.Errorf("cannot preserve rollback settings: %w", err))
	}
	if err != nil {
		return nil, fmt.Errorf("embedpg: cannot preserve rollback settings for the running server: %w", err)
	}
	if string(body) != s.fixedRafikiConfBody() {
		return nil, s.runningConfRefusal(fmt.Errorf("%s does not match the generated fixed config", conf))
	}
	mainConf, err := readRegularConf(filepath.Join(s.DataDir, "postgresql.conf"))
	if err != nil {
		return nil, fmt.Errorf("embedpg: cannot verify rollback settings for the running server: %w", err)
	}
	if !includesRafikiConf(mainConf) {
		return nil, s.runningConfRefusal(errors.New("postgresql.conf does not include rafiki.conf"))
	}
	if err := writeConfFile(marker, body); err != nil {
		return nil, fmt.Errorf("embedpg: preserving rollback settings for the running server: %w", err)
	}
	return body, nil
}

// runningConfRefusal tells the operator how to quiesce the cluster without
// bypassing snapshot validation or exposing the contents of either config.
func (s Server) runningConfRefusal(cause error) error {
	quote := func(path string) string {
		return "'" + strings.ReplaceAll(path, "'", "'\\''") + "'"
	}
	return fmt.Errorf("embedpg: %w; leaving the server running. "+
		"To retry, stop the Rafiki daemon (rafiki service stop if installed as a service) "+
		"and wait for other database commands to finish. If PostgreSQL is still running, run as its owner:\n"+
		"  %s -D %s stop -m fast -w -t %d\nThen retry after PostgreSQL has stopped",
		cause, quote(filepath.Join(s.BinDir, "bin", "pg_ctl")), quote(s.DataDir), stopWaitSeconds)
}

func (s Server) binaryChanged(running string) bool {
	if running == "" {
		return false
	}
	want := filepath.Join(s.BinDir, "bin", "postgres")
	if a, err := filepath.EvalSymlinks(running); err == nil {
		running = a
	}
	if a, err := filepath.EvalSymlinks(want); err == nil {
		want = a
	}
	return running != want
}

// replaceStale restarts a running server with the requested binary and settings
// when RestartStale allows it; otherwise it only warns. EnsureLocked has
// already verified and retained the rollback copy under the lock.
func (s Server) replaceStale(ctx context.Context, previous []byte) error {
	from := s.runningBinary()
	binaryChanged := s.binaryChanged(from)
	if !binaryChanged && string(previous) == s.rafikiConfBody() {
		return nil
	}
	allowed := false
	if s.RestartStale != nil && s.RestartStale() {
		var err error
		allowed, err = s.restartUnclaimed()
		if err != nil {
			return err
		}
	}
	if !allowed {
		if s.Progress != nil {
			if binaryChanged {
				fmt.Fprintf(s.Progress, "embedded PostgreSQL is still running from %s; %s is installed. "+
					"Restart the rafiki service (or stop the server) to move it onto the new build\n",
					from, filepath.Join(s.BinDir, "bin", "postgres"))
			} else {
				fmt.Fprintln(s.Progress, "embedded PostgreSQL is running with settings other than rafiki.conf; restart the rafiki service (or stop the server) to apply them")
			}
		}
		return nil
	}
	if s.Progress != nil {
		if binaryChanged {
			fmt.Fprintf(s.Progress, "restarting embedded PostgreSQL onto %s (was %s)\n", s.BinDir, from)
		} else {
			fmt.Fprintln(s.Progress, "embedded PostgreSQL settings changed; restarting it")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.StopLocked(ctx); err != nil {
		return errors.Join(err, s.ResumeLocked(ctx))
	}
	// Once shutdown starts, caller cancellation cannot interrupt the start or
	// its settings rollback. pg_ctl -w verifies readiness on success.
	startCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), startTimeout)
	defer cancel()
	err := s.startWithRollback(startCtx, true, previous)
	if err != nil {
		err = errors.Join(err, s.verifyRunning(ctx))
	}
	return errors.Join(err, ctx.Err())
}

// ResumeLocked returns a cluster to service after a maintenance stop attempt.
// The caller holds Lock through recovery; cancellation of the work that stopped
// the server does not cancel recovery. Ensure waits for readiness when it
// starts a server, and checks status when the server is already running.
func (s Server) ResumeLocked(ctx context.Context) error {
	resume, cancel := context.WithTimeout(context.WithoutCancel(ctx), startTimeout)
	defer cancel()
	// Recovery must not initiate another stop if the first one failed.
	s.RestartStale = nil
	_, err := s.EnsureLocked(resume)
	if err != nil {
		return errors.Join(err, s.verifyRunning(ctx))
	}
	return nil
}

func (s Server) verifyRunning(ctx context.Context) error {
	verify, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateCheckTimeout)
	defer cancel()
	running, err := s.Status(verify)
	if err == nil && !running {
		return errors.New("embedpg: PostgreSQL is down after recovery")
	}
	return err
}

const (
	startTimeout      = 70 * time.Second
	stateCheckTimeout = 5 * time.Second
)

// startWithRollback is called with the lock held and the desired config already
// written. A stopped server is only retried when the config differs, while a
// replacement also retries after a binary-only change.
func (s Server) startWithRollback(ctx context.Context, replacing bool, previous []byte) error {
	firstErr := s.start(ctx)
	if firstErr == nil {
		return nil
	}
	if previous == nil {
		return firstErr
	}
	// Physical restores may contain a started copy from another install. Do
	// not put its socket path (or other different fixed settings) back.
	if !s.canRestoreConf(string(previous)) {
		return errors.Join(firstErr, errors.New("embedpg: previous rafiki.conf is not a generated config for this data directory; not restoring it"))
	}
	want := s.rafikiConfBody()
	sameConf := string(previous) == want
	if !replacing && sameConf {
		return firstErr
	}

	// pg_ctl can fail to report readiness even when a postmaster is alive.
	// Leave its config alone in that case. If the server is down, recover even
	// if the caller cancelled after stopping it.
	recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), startTimeout)
	defer cancel()
	running, err := s.Status(recovery)
	if err != nil {
		return errors.Join(firstErr, err)
	}
	if running {
		return firstErr
	}
	if !sameConf {
		if err := writeConfFile(filepath.Join(s.DataDir, rafikiConfName), previous); err != nil {
			return errors.Join(firstErr, fmt.Errorf("embedpg: restoring previous rafiki.conf: %w", err))
		}
	}
	if err := s.start(recovery); err != nil {
		return errors.Join(firstErr, err)
	}
	reason := "the first start failed"
	if errors.Is(firstErr, context.Canceled) || errors.Is(firstErr, context.DeadlineExceeded) {
		reason = "the first start was interrupted"
	} else if !sameConf {
		reason = fmt.Sprintf("the server did not start with the new settings (%s)", changedSettingNames(string(previous), want))
	}
	if sameConf {
		return fmt.Errorf("embedpg: %s; started again with the same rafiki.conf: %w", reason, firstErr)
	}
	return fmt.Errorf("embedpg: %s; restored the previous rafiki.conf and started on it: %w", reason, firstErr)
}

// A saved tuning line must have the same shape as rafikiConfBody emits.
var tuningLine = regexp.MustCompile(`^[a-z_]+ = '([^'\\\r\n\x00]|''|\\[\\nr])*'$`)

func (s Server) canRestoreConf(body string) bool {
	tail, ok := strings.CutPrefix(body, s.fixedRafikiConfBody())
	if !ok {
		return false
	}
	for tail != "" {
		line, rest, found := strings.Cut(tail, "\n")
		name, _, _ := strings.Cut(line, " = ")
		if !found || !validSettingName(name) || !tuningLine.MatchString(line) {
			return false
		}
		tail = rest
	}
	return true
}

// changedSettingNames compares generated assignment lines by name, including
// additions, removals and repeated names, without reporting values.
func changedSettingNames(previous, desired string) string {
	linesByName := func(body string) map[string][]string {
		lines := make(map[string][]string)
		for line := range strings.SplitSeq(body, "\n") {
			if name, _, ok := strings.Cut(line, " = "); ok {
				lines[name] = append(lines[name], line)
			}
		}
		return lines
	}
	old, new := linesByName(previous), linesByName(desired)
	var changed []string
	for name, lines := range new {
		if !slices.Equal(lines, old[name]) {
			changed = append(changed, name)
		}
		delete(old, name)
	}
	for name := range old {
		changed = append(changed, name)
	}
	slices.Sort(changed)
	return strings.Join(changed, ", ")
}

// lockPollInterval is how long lockFile waits between non-blocking attempts at
// the flock: short enough that a cancelled caller reacts immediately, long
// enough that waiting costs nothing.
const lockPollInterval = 10 * time.Millisecond

// lockFile takes the exclusive flock on f without blocking, so a caller whose
// context is cancelled stops waiting. The lock is held for the whole of Ensure
// — a download, an initdb or a 60s pg_ctl start can each take a while — and a
// blocking flock would make that wait uninterruptible.
func lockFile(ctx context.Context, f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, syscall.EINTR):
			continue
		case !errors.Is(err, syscall.EWOULDBLOCK):
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(lockPollInterval):
		}
	}
}

// command builds one embedpg subprocess. Every exec in this package goes
// through it, because the environment here is a security property and not a
// convenience: initdb starts a cluster, pg_ctl starts the postmaster, and that
// postmaster outlives the command that started it — its environment stays
// readable (ps eww, /proc/<pid>/environ) for as long as it runs, and it outlives
// every command that touches it until an explicit stop or permitted restart.
// By the time Ensure runs, rafikid has already been started with
// RAFIKI_SECRETS_KEY and its provider API keys in its own environment, so
// handing a child os.Environ() would keep those alive in the process that
// lives longest.
func command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = execEnv()
	return cmd
}

// execEnv is the whole environment an embedpg subprocess gets: PATH, so the
// binaries resolve their own helpers, HOME, and TMPDIR and TZ when they are set.
// It is a whitelist rather than a filtered copy of os.Environ() on purpose — a
// new variable appearing in the daemon's environment cannot widen it by
// accident. TZ is not a secret and initdb reads it for the cluster's timezone,
// so dropping it would quietly give the server the system's zone instead of the
// daemon's. The cluster's locale is fixed by initdb's --locale=C, so no
// LANG/LC_* is needed, and a postmaster has no use for anything else here.
func execEnv() []string {
	env := make([]string, 0, 4)
	for _, name := range []string{"PATH", "HOME", "TMPDIR", "TZ"} {
		if v := os.Getenv(name); v != "" {
			env = append(env, name+"="+v)
		}
	}
	return env
}

// checkDataDir refuses a data directory that is not absolute. Postgres resolves
// a relative unix_socket_directories against its own data directory, so the
// socket would not be where the length check below thinks it is.
func (s Server) checkDataDir() error {
	if !filepath.IsAbs(s.DataDir) {
		return fmt.Errorf("embedpg: data dir %q is not absolute; set XDG_DATA_HOME to an absolute path", s.DataDir)
	}
	return s.checkSocketPath()
}

// socketPath is the unix socket file the server creates in the data directory.
func (s Server) socketPath() string {
	return filepath.Join(s.DataDir, ".s.PGSQL."+strconv.Itoa(Port))
}

// socketPathLimit is the longest sun_path value the platform accepts, leaving
// room for the terminating NUL: 104 bytes on macOS, 108 elsewhere.
func socketPathLimit() int {
	if runtime.GOOS == "darwin" {
		return 103
	}
	return 107
}

// checkSocketPath refuses a data directory whose socket path would not fit in
// sun_path. The remedy is the one the caller can act on: a shorter XDG_DATA_HOME.
func (s Server) checkSocketPath() error {
	sock := s.socketPath()
	limit := socketPathLimit()
	if len(sock) > limit {
		return fmt.Errorf("embedpg: socket path %s is %d bytes; the limit is %d; set XDG_DATA_HOME to a shorter directory",
			sock, len(sock), limit)
	}
	return nil
}

// initIfNeeded creates the data directory with initdb the first time. A data
// directory is built under DataDir+".init" and renamed into place, so a
// half-built one is never mistaken for a usable one, and a leftover from a
// crashed run is discarded before initdb sees it.
func (s Server) initIfNeeded(ctx context.Context) error {
	if _, err := os.Stat(filepath.Join(s.DataDir, "PG_VERSION")); err == nil {
		return nil
	}
	if err := s.refuseFreshInitBesideARestore(); err != nil {
		return err
	}
	staging := s.DataDir + ".init"
	if err := os.RemoveAll(staging); err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(s.DataDir), 0o700); err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}

	initdb := filepath.Join(s.BinDir, "bin", "initdb")
	out, err := command(ctx, initdb,
		"-D", staging,
		"-U", "rafiki",
		"--auth-local=trust",
		"--auth-host=reject",
		"-E", "UTF8",
		"--locale=C",
	).CombinedOutput()
	if err != nil {
		os.RemoveAll(staging)
		return fmt.Errorf("embedpg: %s failed: %w: %s", initdb, err, strings.TrimSpace(string(out)))
	}

	// Everything this package owns lives in rafiki.conf, which Ensure rewrites
	// on every start; postgresql.conf stays as initdb wrote it apart from this
	// one include, so a later version of that file can be reasoned about.
	conf, err := os.OpenFile(filepath.Join(staging, "postgresql.conf"), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		os.RemoveAll(staging)
		return fmt.Errorf("embedpg: %w", err)
	}
	_, werr := conf.WriteString(includeLine)
	cerr := conf.Close()
	if werr != nil || cerr != nil {
		os.RemoveAll(staging)
		return fmt.Errorf("embedpg: %w", errors.Join(werr, cerr))
	}

	// initdb creates the directory with the umask's permissions; the data
	// directory is the access control for this server, so it is narrowed here
	// rather than left to whatever the caller's umask happens to be.
	if err := os.Chmod(staging, 0o700); err != nil {
		os.RemoveAll(staging)
		return fmt.Errorf("embedpg: %w", err)
	}
	if err := os.Rename(staging, s.DataDir); err != nil {
		os.RemoveAll(staging)
		return fmt.Errorf("embedpg: %w", err)
	}
	return nil
}

// The names `rafikid db restore` leaves beside a data directory while it
// replaces it. They live here because the init path below has to recognise them,
// and a command and this package spelling them differently would be a guard that
// never fires.
const (
	// RestoreInProgressSuffix names the marker file a restore creates before it
	// moves the live directory aside and removes once the server is back up.
	RestoreInProgressSuffix = ".restore-in-progress"
	// ReplacedDataDirPrefix prefixes the directory a restore moved the previous
	// data directory to: `<data dir>.replaced-<unix>`.
	ReplacedDataDirPrefix = ".replaced-"
)

// RestoreInProgressPath is the marker `rafikid db restore` creates beside the
// data directory before it moves the live one aside, and removes once the server
// is up on the restored copy. Its presence means "between the two renames":
// there may be no data directory, and one is on its way in.
func (s Server) RestoreInProgressPath() string {
	return s.DataDir + RestoreInProgressSuffix
}

// refuseFreshInitBesideARestore refuses to initdb a missing data directory while
// a restore's marker or a replaced directory is beside it.
//
// A missing data directory next to a preserved one is never a fresh install: it
// is a restore interrupted between moving the old directory aside and putting the
// new one in place (two rename(2) calls, and nothing can run a rollback for a
// SIGKILL or a power loss there — rafikid's SIGINT/SIGTERM/SIGHUP handling
// covers only an orderly interrupt), or an operator who put a backup next to the
// install. initdb'ing an EMPTY cluster there would start a database that
// looks perfectly healthy while every row the operator has sits in the directory
// beside it — the worst outcome this package can produce — so it refuses, names
// what it found, and leaves the decision to a person.
func (s Server) refuseFreshInitBesideARestore() error {
	preserved := make([]string, 0, 2)
	if _, err := os.Lstat(s.RestoreInProgressPath()); err == nil {
		preserved = append(preserved, s.RestoreInProgressPath())
	}
	if matches, err := filepath.Glob(s.DataDir + ReplacedDataDirPrefix + "*"); err == nil {
		preserved = append(preserved, matches...)
	}
	if len(preserved) == 0 {
		return nil
	}
	return fmt.Errorf("embedpg: refusing to initialise a data directory at %s: %s is beside it. "+
		"A missing data directory next to a preserved one is an interrupted restore, not a fresh "+
		"install, and creating an empty cluster here would serve an empty database while the real "+
		"one stays on disk. Move the preserved directory back into place to use it again, or remove "+
		"it deliberately",
		s.DataDir, strings.Join(preserved, ", "))
}

// checkVersion refuses a data directory written by another major version.
// There is no upgrade path here: pg_upgrade is not something a background start
// can do, and opening an 17 cluster with 18 binaries does not work.
func (s Server) checkVersion() error {
	b, err := os.ReadFile(filepath.Join(s.DataDir, "PG_VERSION"))
	if err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	if got := strings.TrimSpace(string(b)); got != MajorVersion {
		return fmt.Errorf("embedpg: data dir %s is PostgreSQL %s; these binaries are %s (major upgrades are not supported)",
			s.DataDir, got, MajorVersion)
	}
	return nil
}

// prepareDataDir writes everything this package owns inside a data directory
// that already exists: rafiki.conf, and the include in postgresql.conf that is
// the only way rafiki.conf takes effect. Ensure calls it on every start, after
// the version check and before the server is started, so a directory it did not
// create — an upgrade, a restored backup, one built by hand — gets the same
// treatment as one initdb made here. Without it Postgres ignores rafiki.conf
// entirely and falls back to its own defaults, which listen on TCP localhost.
//
// The 0700 mode is re-asserted here for the same reason: initIfNeeded narrows a
// directory it just created, and nothing else re-checks a mode that has drifted
// since (a copy, a restore, a chmod by hand). The data directory is the access
// control for this server — it is also the socket directory, and pg_hba is
// `trust` for local — so a group-readable one admits group members as superuser.
func (s Server) prepareDataDir() error {
	if err := os.Chmod(s.DataDir, 0o700); err != nil {
		return fmt.Errorf("embedpg: data dir %s: %w", s.DataDir, err)
	}
	if err := s.writeRafikiConf(); err != nil {
		return err
	}
	return s.ensureInclude()
}

// includeLine is the one line rafiki.conf is reachable through.
const includeLine = "\ninclude 'rafiki.conf'\n"

const (
	rafikiConfName  = "rafiki.conf"
	startedConfName = "rafiki.conf.started"
)

// writeRafikiConf writes the desired settings, not the running server's copy.
func (s Server) writeRafikiConf() error {
	for _, setting := range s.Settings {
		if !validSettingName(setting.Name) {
			return fmt.Errorf("embedpg: invalid or reserved PostgreSQL setting name %q", setting.Name)
		}
	}
	if err := writeConfFile(filepath.Join(s.DataDir, rafikiConfName), []byte(s.rafikiConfBody())); err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	return nil
}

func validSettingName(name string) bool {
	switch name {
	case "", "listen_addresses", "port", "unix_socket_directories", "unix_socket_permissions", "shared_preload_libraries":
		return false
	case "include", "include_if_exists", "include_dir":
		// PostgreSQL accepts these directives even with an equals sign.
		return false
	}
	for _, c := range name {
		if c != '_' && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

func (s Server) rafikiConfBody() string {
	var body strings.Builder
	body.WriteString(s.fixedRafikiConfBody())
	for _, setting := range s.Settings {
		fmt.Fprintf(&body, "%s = '%s'\n", setting.Name, quoteConf(setting.Value))
	}
	return body.String()
}

// fixedRafikiConfBody is also the on-disk format used to validate rollback
// snapshots. A change must recognize or safely migrate snapshots from older
// releases and handle their fixed-only legacy configs on running clusters.
func (s Server) fixedRafikiConfBody() string {
	return "# Written by rafikid on every start; edits are overwritten.\n" +
		"listen_addresses = ''\n" +
		"port = " + strconv.Itoa(Port) + "\n" +
		"unix_socket_directories = '" + quoteConf(s.DataDir) + "'\n" +
		// The socket inherits the data directory's mode by default, but the
		// setting is what makes the guarantee independent of the directory's
		// mode on disk; 0700 is octal, as postgresql.conf reads it.
		"unix_socket_permissions = 0700\n" +
		// pg_textsearch hooks the planner at load time, so CREATE EXTENSION alone
		// leaves its BM25 index unusable. Every artifact ships it
		// (build/embedpg), and rafiki.conf is rewritten on every start, so a data
		// directory created before it was preloaded picks it up too.
		"shared_preload_libraries = 'pg_textsearch'\n"
}

// readRegularConf refuses symlinks and special files. Nonblocking open keeps
// a misplaced named pipe from hanging Ensure while it holds the server lock.
func readRegularConf(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return io.ReadAll(f)
}

// writeConfFile replaces a config atomically with a fresh 0600 file.
func writeConfFile(path string, body []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, werr := f.Write(body)
	if err := errors.Join(werr, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

var confEscapes = strings.NewReplacer(`\`, `\\`, "'", "''", "\n", `\n`, "\r", `\r`)

// quoteConf escapes a single-quoted postgresql.conf value and keeps it on one
// physical line for change reporting.
func quoteConf(v string) string {
	return confEscapes.Replace(v)
}

// ensureInclude makes postgresql.conf include rafiki.conf. initIfNeeded adds it
// to a data directory it just created; a directory that already has a
// PG_VERSION never went through that path, hence the scan. Idempotent, because
// prepareDataDir runs on every Ensure.
func (s Server) ensureInclude() error {
	path := filepath.Join(s.DataDir, "postgresql.conf")
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	if includesRafikiConf(b) {
		return nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	_, werr := f.WriteString(includeLine)
	cerr := f.Close()
	if werr != nil || cerr != nil {
		return fmt.Errorf("embedpg: %w", errors.Join(werr, cerr))
	}
	return nil
}

func includesRafikiConf(body []byte) bool {
	for line := range strings.SplitSeq(string(body), "\n") {
		if strings.TrimSpace(line) == "include 'rafiki.conf'" {
			return true
		}
	}
	return false
}

// Status reports whether the server is running, WITHOUT starting it.
//
// It is exported because a caller that has to stop the server (rafikid's
// physical backup and restore) must know whether it owes a restart, and
// Server.Ensure is the wrong question for that: Ensure STARTS a server that was
// down, so asking it would change the very thing the caller is trying not to
// change. pg_ctl's exit codes are the interface: 0 means running, 3 means not
// running, anything else is a failure worth reporting.
//
// It takes no lock: it reads the postmaster's pid file and changes nothing.
func (s Server) Status(ctx context.Context) (bool, error) {
	pgctl := filepath.Join(s.BinDir, "bin", "pg_ctl")
	out, err := command(ctx, pgctl, "status", "-D", s.DataDir).CombinedOutput()
	if err == nil {
		return true, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 3 {
		return false, nil
	}
	return false, fmt.Errorf("embedpg: %s status failed: %w: %s", pgctl, err, strings.TrimSpace(string(out)))
}

// SyncTree flushes every file under dir to disk with initdb --sync-only, the
// call PostgreSQL itself makes to trust a directory's contents. A restore
// unpacks a data directory out of an archive and starts a server on it with NO
// crash recovery to replay, so a file still in the page cache when the power
// goes leaves a cluster that starts and is corrupt.
func (s Server) SyncTree(ctx context.Context, dir string) error {
	initdb := filepath.Join(s.BinDir, "bin", "initdb")
	out, err := command(ctx, initdb, "--sync-only", "-D", dir).CombinedOutput()
	if err != nil {
		return fmt.Errorf("embedpg: initdb --sync-only %s: %w: %s", dir, err,
			strings.TrimSpace(string(out)))
	}
	return nil
}

// StopTimeout covers pg_ctl's own -t wait plus grace for a late shutdown.
// A separate, short deadline covers the final status check after a stop error.
const (
	stopWaitSeconds = 60
	StopTimeout     = (stopWaitSeconds + 30) * time.Second
)

// Lock takes the exclusive flock that serialises every state change on the
// server — Ensure's download/initdb/start, Stop, and a backup's whole
// stop → copy → start — and returns the release. Holding it is what lets a
// caller know no other rafikid process will start the server under its feet:
// a physical backup takes it precisely so a concurrent `rafikid db psql` cannot
// run Ensure and restart the postmaster halfway through the archive.
//
// The release is idempotent and safe to defer from the moment Lock returns.
func (s Server) Lock(ctx context.Context) (release func(), err error) {
	lock, err := s.acquireLock(ctx)
	if err != nil {
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
			_ = lock.Close()
		})
	}, nil
}

// acquireLock opens LockPath and takes the flock on it, creating the directory
// the lock lives in. It is the ONE lock implementation: Ensure, Stop and Lock
// all reach it.
func (s Server) acquireLock(ctx context.Context) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(s.LockPath), 0o700); err != nil {
		return nil, fmt.Errorf("embedpg: %w", err)
	}
	lock, err := os.OpenFile(s.LockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("embedpg: %w", err)
	}
	if err := lockFile(ctx, lock); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("embedpg: locking %s: %w", s.LockPath, err)
	}
	return lock, nil
}

// Stop shuts the server down with pg_ctl stop -m fast, under the package's
// flock. A server that is not running is not an error: there is nothing to
// stop, which is the state the caller asked for.
//
// Lock acquisition is cancelable; once shutdown starts it runs to its own
// deadline so a canceled caller cannot abandon a signaled postmaster.
func (s Server) Stop(ctx context.Context) error {
	release, err := s.Lock(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.StopLocked(ctx)
}

// StopLocked is Stop for a caller that ALREADY holds Lock. A backup needs it:
// it must hold the flock across stop → copy → start, and taking it twice from
// one process would deadlock against itself. Calling this without the lock is
// safe only when nobody else can touch the server — reach for Stop instead.
func (s Server) StopLocked(ctx context.Context) error {
	return s.stopLocked(ctx, StopTimeout)
}

func (s Server) stopLocked(ctx context.Context, budget time.Duration) error {
	pgctl := filepath.Join(s.BinDir, "bin", "pg_ctl")
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	out, err := command(stopCtx, pgctl, "stop", "-m", "fast", "-w",
		"-t", strconv.Itoa(stopWaitSeconds), "-D", s.DataDir).CombinedOutput()
	if err == nil {
		return nil
	}

	// "Nothing to stop" is success, and pg_ctl gives it no reliable signal: on
	// the pinned 18.3 a stop with no server prints
	//   pg_ctl: PID file "<data dir>/postmaster.pid" does not exist
	//   Is server running?
	// and exits 1, while "no server running" is what STATUS prints (exit 3).
	// Matching text would therefore pin an implementation detail of one
	// release, so the answer comes from Status instead: a server that really is
	// down is the state the caller wanted, whatever pg_ctl said on its way
	// there, and a server that is still up is a failure worth reporting.
	// Even an early pg_ctl failure can leave a signaled postmaster shutting
	// down. Status can report running during that window, so only a down
	// result settles the stop before its deadline.
	for stopCtx.Err() == nil {
		running, statusErr := s.Status(stopCtx)
		if statusErr == nil && !running {
			return nil
		}
		select {
		case <-stopCtx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	// The stop deadline must not also cancel the final state check.
	verify, cancelVerify := context.WithTimeout(context.WithoutCancel(ctx), stateCheckTimeout)
	defer cancelVerify()
	running, serr := s.Status(verify)
	if serr == nil && !running {
		return nil
	}
	stopErr := fmt.Errorf("embedpg: %s stop failed: %w: %s", pgctl, err, strings.TrimSpace(string(out)))
	if serr != nil {
		return errors.Join(stopErr, serr)
	}
	return errors.Join(stopErr, errors.New("embedpg: PostgreSQL was still running at the final shutdown check"))
}

// start runs pg_ctl start, which waits for the server to accept connections
// (-w) up to 60 seconds. A failure is reported with the server's own log tail,
// since pg_ctl itself usually says only that the server did not start.
func (s Server) start(ctx context.Context) error {
	// Read the actual config, not the desired body: a rollback starts with the
	// restored file. The caller's lock keeps it stable through pg_ctl start.
	body, err := os.ReadFile(filepath.Join(s.DataDir, rafikiConfName))
	if err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(s.LogPath), 0o700); err != nil {
		return fmt.Errorf("embedpg: %w", err)
	}
	pgctl := filepath.Join(s.BinDir, "bin", "pg_ctl")
	out, err := command(ctx, pgctl,
		"start", "-w", "-t", "60", "-D", s.DataDir, "-l", s.LogPath,
	).CombinedOutput()
	if err != nil {
		// A killed pg_ctl can return an exit error rather than the context error.
		startErr := fmt.Errorf("embedpg: %s start failed: %w: %s\n%s",
			pgctl, err, strings.TrimSpace(string(out)), tailLines(s.LogPath, 20))
		if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(startErr, ctxErr) {
			return errors.Join(startErr, ctxErr)
		}
		return startErr
	}
	if err := writeConfFile(filepath.Join(s.DataDir, startedConfName), body); err != nil {
		return fmt.Errorf("embedpg: server started but recording its settings failed: %w", err)
	}
	return nil
}

// tailLines is the last n lines of the file at path, or "" when it cannot be
// read. Used only to make a failed start legible.
func tailLines(path string, n int) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return "last " + strconv.Itoa(len(lines)) + " log lines:\n" + strings.Join(lines, "\n")
}
