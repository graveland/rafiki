package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/store"
)

// ─── daemon harness: stderr capture and the proxy face's port ─────────────

// stderrBuf is a mutex-guarded stderr sink: the daemon writes from its own
// process while the test goroutine polls the buffer for the proxy face's
// announced port (or just for a failure tail), and a plain bytes.Buffer is
// not safe for that.
type stderrBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *stderrBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *stderrBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// tail returns the last n bytes, for failure messages.
func (b *stderrBuf) tail(n int) string {
	s := b.String()
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

// proxyListenLog matches the daemon's "proxy face listening" startup line,
// whose addr field is the only place the kernel-picked port (bootDaemonDB
// boots every daemon with RAFIKI_PROXY_LISTEN=127.0.0.1:0) is ever announced.
// The TCP control listener and the broadcast receiver also log an addr, but
// only when RAFIKI_CONTROL_LISTEN / the broadcast port are set, which no test
// daemon does — this is the only 127.0.0.1 addr in a test boot.
var proxyListenLog = regexp.MustCompile(`addr=127\.0\.0\.1:(\d+)`)

// waitProxyListen polls a captured stderr for the proxy face's listen
// announcement and returns the resolved loopback URL, failing the test with
// the stderr tail if the face never announces. A daemon whose face failed to
// bind passes the control-UDS wait and comes up degraded, so this wait is
// what actually gates the face's existence.
func waitProxyListen(t *testing.T, stderr *stderrBuf) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if m := proxyListenLog.FindStringSubmatch(stderr.String()); m != nil {
			return "http://127.0.0.1:" + m[1]
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("proxy face never announced a listen address\nstderr:\n%s", stderr.tail(4000))
	return ""
}

// bootDaemonDB is bootDaemon with a RAFIKI_DB and RAFIKI_DAEMON_ID, the
// database migrated first (the daemon does not migrate on startup), the
// daemon's stderr captured, and BOTH readiness waits run before returning:
// the control UDS accepting, and the proxy face announcing its ephemeral
// port. extraEnv entries are appended last, so ("KEY=value") after
// os.Environ() overrides whatever the ambient shell set for KEY (exec.Cmd.Env:
// "If Env contains duplicate environment keys, only the last value ... is
// used") — including RAFIKI_PROXY_LISTEN, which this boot defaults to an
// ephemeral loopback port so parallel daemons never fight over a fixed one
// and a developer's own `rafiki serve` on :8035 cannot degrade this one.
// bootDaemonDB never removes homeDir, so a test can restart the daemon
// against the same tree; callers without a restart remove it themselves.
func bootDaemonDB(t *testing.T, daemonID string, extraEnv ...string) *daemon {
	t.Helper()
	c := assert.NewAborting(t)

	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}

	// Ensure migrations are applied.
	pool, err := pgxpool.New(context.Background(), dsn)
	c.NoError(err, "pool")
	if err := store.Migrate(context.Background(), pool); err != nil {
		pool.Close()
		t.Fatalf("migrate: %v", err)
	}
	pool.Close()

	dropDaemonRows(t, daemonID)

	base := ""
	if runtime.GOOS == "darwin" {
		base = "/tmp"
	}
	homeDir, err := os.MkdirTemp(base, "rafiki-it-db")
	c.NoError(err, "mkdirtemp")

	appDir := filepath.Join(homeDir, "rafiki")
	socketPath := filepath.Join(appDir, "controller.sock")
	if len(socketPath) > 100 {
		os.RemoveAll(homeDir)
		t.Fatalf("socket path too long (%d bytes) for UDS: %s", len(socketPath), socketPath)
	}

	// stderr is captured for every boot: it is the only place the proxy face
	// announces its port, and the only place a degraded boot's real cause is
	// written — the failure messages below carry its tail.
	stderr := &stderrBuf{}
	cmd := exec.Command(daemonBinary())
	cmd.Stderr = stderr
	cmd.Env = append(os.Environ(),
		"HOME="+homeDir,
		"XDG_RUNTIME_DIR="+homeDir,
		"XDG_STATE_HOME="+homeDir,
		"XDG_DATA_HOME="+homeDir,
		"RAFIKI_DB="+dsn,
		// Executors stay off for the suite's plain spawns: a DB-backed daemon
		// builds an executor pool by default (no RAFIKI_CONTROL_LISTEN, so
		// executorsEnabled defaults on), and while a top-level empty-selector
		// spawn against a zero-live pool now STARTS UNBOUND (with a spawn
		// warning) rather than being refused, these tests still want no
		// executor plane: a child under test must not probe or bind one.
		// Every test that wants the executor plane enrolls one and passes
		// RAFIKI_EXECUTORS_ENABLED=1 in extraEnv, which appends last and
		// overrides this default.
		"RAFIKI_EXECUTORS_ENABLED=0",
		// Ephemeral loopback port: parallel daemons must never fight over a
		// fixed one. The real port is read back from the startup log below;
		// an extraEnv entry still overrides it.
		"RAFIKI_PROXY_LISTEN=127.0.0.1:0",
		"RAFIKI_PPROF_LISTEN=off",
		"RAFIKI_DAEMON_ID="+daemonID,
	)
	// No real provider credentials by default (see bootDaemon); a test that
	// needs a key passes it in extraEnv, which appends last and wins.
	cmd.Env = append(cmd.Env, daemonFixtureEnv(t, homeDir)...)
	cmd.Env = append(cmd.Env, extraEnv...)

	if err := cmd.Start(); err != nil {
		os.RemoveAll(homeDir)
		t.Fatalf("start daemon: %v", err)
	}

	d := &daemon{
		socketPath: socketPath,
		proc:       cmd,
		homeDir:    homeDir,
		logsDir:    filepath.Join(appDir, "logs"),
		stderr:     stderr,
	}
	// Registered before the waits so a failed boot still stops the process.
	t.Cleanup(d.stopDaemonNoRemove)
	// Don't auto-remove homeDir so we can restart the daemon against the same dir.

	// Wait for the control UDS exactly the way bootDaemon does: dialing, not
	// stat-ing, is the only proof something is behind the socket file.
	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := net.Dial("unix", socketPath)
		if err == nil {
			_ = conn.Close()
			lastErr = nil
			break
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	c.NoError(lastErr, "daemon never accepted on %s: %v\nstderr:\n%s", socketPath, lastErr, stderr.tail(4000))

	// The proxy face announces itself on stderr once it is serving.
	d.proxyURL = waitProxyListen(t, stderr)
	return d
}

func (d *daemon) stopDaemonNoRemove() {
	if d.proc != nil && d.proc.Process != nil {
		_ = d.proc.Process.Signal(syscall.SIGTERM)
		_ = d.proc.Wait()
	}
}

// TestDBChildState_RestartSurvivesWipedStateDir is the core acceptance test.
// It spawns a fundi child, stops the daemon, wipes the state directory, restarts
// with the same daemon id, and verifies the child is still present.
func TestDBChildState_RestartSurvivesWipedStateDir(t *testing.T) {
	ck := assert.NewAborting(t)
	if os.Getenv("RAFIKI_TEST_DSN") == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}

	daemonID := "test-daemon-1"

	// 1. Start daemon, spawn a fundi child.
	d1 := bootDaemonDB(t, daemonID)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("first daemon stderr:\n%s", d1.stderr.String())
		}
	})
	childID := d1.spawnChild(t)

	// Send a message to create a conversation.
	sendTurn(t, d1, childID)

	// 2. Stop the daemon.
	_ = d1.proc.Process.Signal(syscall.SIGTERM)
	_ = d1.proc.Wait()

	// 3. Wipe the state directory.
	stateDir := filepath.Join(d1.homeDir, "rafiki", "state")
	ck.NoError(os.RemoveAll(stateDir), "remove state dir")

	// 4. Restart with the same daemon id and home dir.
	cmd := exec.Command(daemonBinary())
	cmd.Env = d1.proc.Environ()
	ck.NoError(cmd.Start(), "start second daemon")
	d2 := &daemon{
		socketPath: d1.socketPath,
		proc:       cmd,
		homeDir:    d1.homeDir,
		logsDir:    d1.logsDir,
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.Dial("unix", d2.socketPath)
		if err == nil {
			conn.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Cleanup(func() {
		_ = d2.proc.Process.Signal(syscall.SIGTERM)
		_ = d2.proc.Wait()
		os.RemoveAll(d2.homeDir)
	})

	// 5. Assert the child is still listed.
	var found *rafikiv1.ChildSummary
	for _, c := range listChildren(t, d2.control(t)) {
		if c.GetChildId() == childID {
			found = c
		}
	}
	ck.NotNil(found, "child not found after restart with wiped state dir")

	// 6. Clean up: kill, then forget.
	killAndForget(t, d2, childID)
}

// TestDBChildState_ChildRowVisibleAfterRestart verifies that a child row
// inserted directly into conversations.child is loaded by the daemon on
// restart — it appears in ListChildren as exited.
func TestDBChildState_ChildRowVisibleAfterRestart(t *testing.T) {
	ck := assert.NewCollecting(t)
	if os.Getenv("RAFIKI_TEST_DSN") == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}

	dsn := os.Getenv("RAFIKI_TEST_DSN")
	pool, err := pgxpool.New(context.Background(), dsn)
	ck.Require().NoError(err, "pool")
	defer pool.Close()
	ck.Require().NoError(store.Migrate(context.Background(), pool), "migrate")

	convID := insertTestConversation(t, pool)

	childID := fmt.Sprintf("c_%s", time.Now().Format("150405.000000"))
	configJSON, _ := json.Marshal(childstore.ChildConfig{})
	labelsJSON, _ := json.Marshal(map[string]string{})
	_, err = pool.Exec(context.Background(), `
		INSERT INTO conversations.child
		    (child_id, kind, status, last_status, spawned_at, workspace_mode, conversation_id, config, labels)
		VALUES ($1, $2, $3, $4, $5, $6, $7::uuid, $8, $9)`,
		childID, protocol.KindFundi, string(protocol.StatusExited), "idle",
		time.Now(), "ephemeral", convID, configJSON, labelsJSON)
	ck.Require().NoError(err, "insert child row")
	// A fresh pool: the one above is closed by this function's defer, which
	// runs BEFORE cleanups, so reusing it deletes nothing and — because the
	// error is discarded — says nothing about it either. The row carries no
	// daemon_id (it was written here, not by a daemon), so dropDaemonRows
	// cannot sweep it.
	t.Cleanup(func() {
		p, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Logf("drop child row %s: pool: %v", childID, err)
			return
		}
		defer p.Close()
		if _, err := p.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE child_id = $1`, childID); err != nil {
			t.Logf("drop child row %s: %v", childID, err)
		}
	})

	d := bootDaemonDB(t, "test-visible-daemon")

	found := false
	for _, c := range listChildren(t, d.control(t)) {
		if c.GetChildId() == childID {
			found = true
			ck.Eq(string(protocol.StatusExited), c.GetStatus(), "recovered child status = %q, want %q", c.GetStatus(), protocol.StatusExited)
			break
		}
	}
	ck.True(found, "child row not found in ListChildren — recovery did not load it")

	d.stopDaemonNoRemove()
	os.RemoveAll(d.homeDir)
}

func insertTestConversation(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(),
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by)
		 VALUES ('test','server') RETURNING id::text`).Scan(&id)
	assert.NewAborting(t).NoError(err, "insert conversation")
	return id
}

// ─── helpers for crash/recovery tests ─────────────────────────────────────────

// sendTurn sends one raw get_state frame to the child, which creates a
// conversation for it without needing a real model turn.
func sendTurn(t *testing.T, d *daemon, childID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err := d.control(t).SendFrame(ctx, connect.NewRequest(&rafikiv1.SendFrameRequest{
		ChildId:   childID,
		FrameJson: `{"type":"get_state","id":"u1"}`,
	}))
	assert.NewAborting(t).NoError(err, "SendFrame failed")
}

// killAndForget stops a recovered child and forgets it, tolerating the race
// against recovery's auto-resume.
//
// A child whose last_status says it was alive when the daemon stopped is
// auto-resumed by loadChildren, on a goroutine, so a test that has only waited
// for the control socket can arrive at any point in that sequence: the child
// may still be exited (kill answers child_exited), may be mid-resume, or may
// already be running (forget answers not_exited). Neither verb alone is
// therefore conclusive, and asserting on one reading of a state that is still
// moving is what made this cleanup flaky. Retrying the pair until forget
// succeeds converges on the one state both agree about.
func killAndForget(t *testing.T, d *daemon, childID string) {
	t.Helper()
	c := assert.NewAborting(t)
	client := d.control(t)

	var last error
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		// Kill returns only once the child reads as exited (it waits for
		// cm.Remove), so a success here needs no poll before the close. The one
		// tolerated failure is the exited refusal — read exactly, the same way
		// the Close leg below reads its own refusal.
		kctx, kcancel := context.WithTimeout(context.Background(), 15*time.Second)
		_, killErr := client.Kill(kctx, connect.NewRequest(&rafikiv1.KillRequest{ChildId: childID}))
		kcancel()
		c.False(killErr != nil && rpcreason.Reason(killErr) != protocol.ErrChildExited, "Kill failed: %v", killErr)

		// Close maps its refusals through ConnectErr, so the precise reason
		// rides the error as a rafiki-domain detail — the same code the framed
		// plane's error body carried, read here with rpcreason.Reason.
		cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
		_, closeErr := client.Close(cctx, connect.NewRequest(&rafikiv1.CloseRequest{ChildId: childID}))
		ccancel()
		if closeErr == nil {
			return
		}
		last = closeErr
		c.Eq(protocol.ErrNotExited, rpcreason.Reason(closeErr), "Close failed: %v", closeErr)
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("Close never succeeded; last error: %v", last)
}

// itDaemonSeq numbers the daemons this suite boots.
//
// RAFIKI_DAEMON_ID must be unique per RUNNING daemon: LeaseStore.Acquire lets a
// daemon reclaim its own leases by id, so two live daemons sharing one would
// reclaim each other's and reproduce the split brain the lease exists to
// prevent. Several tests boot more than one daemon, so the id cannot be
// derived from the test name alone.
var itDaemonSeq atomic.Int64

func nextDaemonID() string {
	return fmt.Sprintf("it-%d-%d", os.Getpid(), itDaemonSeq.Add(1))
}

// itNameSeq makes uniqueSuffix unique within this process.
var itNameSeq atomic.Uint64

// uniqueSuffix returns a suffix unique within this process AND across runs.
//
// The clock alone is not enough: the tests run in PARALLEL, and macOS truncates
// time.Now().UnixNano() to microseconds, so two tests can read the same value
// and mint the same name. Against the shared disposable database a duplicate
// name is refused ("already taken"), which is how this bit
// TestScriptChildFromTheCLI: two parallel tests minted the same operator
// username and the second `user create` failed. The counter supplies the
// within-run uniqueness the clock cannot; the clock keeps names distinct across
// runs.
func uniqueSuffix() string {
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), itNameSeq.Add(1))
}

// dropDaemonRows deletes, on cleanup, the child rows a test daemon wrote.
//
// The whole suite shares one database, and a daemon recovers EVERY row in
// conversations.child at startup regardless of which daemon wrote it — child
// rows are shared by design. So a child left behind is resurrected and
// auto-resumed by every subsequent daemon boot, in this run and in every run
// after it. Unchecked, that residue compounds until each boot is resuming
// dozens of dead fundi engines; at around forty it made the recovery tests
// fail outright. Deleting by daemon_id keeps the sweep to rows this test's
// own daemon created.
func dropDaemonRows(t *testing.T, daemonID string) {
	t.Helper()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" || daemonID == "" {
		return
	}
	t.Cleanup(func() {
		pool, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Logf("drop rows for daemon %s: pool: %v", daemonID, err)
			return
		}
		defer pool.Close()
		if _, err := pool.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE daemon_id = $1`, daemonID); err != nil {
			t.Logf("drop rows for daemon %s: %v", daemonID, err)
		}
	})
}

func openPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	assert.NewAborting(t).NoError(err, "pool")
	return pool
}

// fixtureAnthropicKey is an obviously fake credential for the fixture
// anthropic provider. The provider declares api_key_env = ANTHROPIC_API_KEY,
// so it takes a key and the daemon refuses a spawn on it when no key resolves;
// this constant lets existing fixtures spawn their anthropic-model children
// without giving the fixture daemon a real account. It is non-empty and set
// explicitly so a developer's real key is still overridden.
const fixtureAnthropicKey = "rafiki-fixture-not-a-key"

// noRealProviderEnv returns exec.Cmd.Env overrides that keep a daemon under
// test away from any real, live service, belt-and-suspenders against whatever
// the developer running this suite happens to have exported.
//
// ANTHROPIC_API_KEY is set to fixtureAnthropicKey so the fixture anthropic
// provider has a central key and spawns on it pass the spawn-time key check;
// OPENROUTER_API_KEY stays blank because a non-empty one would switch on
// OpenRouter failover, catalog and background calls these fixtures do not
// expect. A fixture whose subject is a missing key must blank
// ANTHROPIC_API_KEY in its own environment.
//
// RAFIKI_URL/ANTHROPIC_BASE_URL blanked because a developer's .env commonly
// points both at a real, live rafiki deployment (self-hosted, but still a
// real service with its own auth and traces) rather than api.anthropic.com
// directly, and this suite must not depend on, or leave a trace on, whatever
// that happens to be. Blanking ANTHROPIC_BASE_URL restores the default
// (api.anthropic.com); fixtures that get fixtureAnthropicKey without
// daemonFixtureEnv's closed proxy must not make an LLM call.
//
// Later entries win for a duplicate exec.Cmd.Env key, so appending these
// after os.Environ() overrides whatever the ambient shell exported.
func noRealProviderEnv() []string {
	return []string{
		"ANTHROPIC_API_KEY=" + fixtureAnthropicKey, "OPENROUTER_API_KEY=",
		"RAFIKI_URL=", "ANTHROPIC_BASE_URL=",
	}
}

// ─── crash recovery test ────────────────────────────────────────────────────

// TestDBChildState_ResumesAfterDaemonCrash is the regression test for the
// defect that broke the design's motivating scenario.
func TestDBChildState_ResumesAfterDaemonCrash(t *testing.T) {
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}

	daemonID := "daemon-crash"

	// Ensure migrations.
	{
		pool, err := pgxpool.New(context.Background(), dsn)
		ck.NoError(err, "pool")
		ck.NoError(store.Migrate(context.Background(), pool), "migrate")
		pool.Close()
	}

	d1 := bootDaemonDB(t, daemonID)
	childID := d1.spawnChild(t)
	sendTurn(t, d1, childID)

	// SIGKILL — handleChildExit never runs.
	_ = d1.proc.Process.Signal(syscall.SIGKILL)
	_ = d1.proc.Wait()

	// Verify last_status is NULL (the test is exercising a crash).
	pool := openPool(t, dsn)
	defer pool.Close()
	var lastStatus *string
	ck.NoError(pool.QueryRow(context.Background(),
		`SELECT last_status FROM conversations.child WHERE child_id = $1`, childID).Scan(&lastStatus), "read last_status")
	if lastStatus != nil && *lastStatus != "" {
		t.Fatalf("last_status = %q; the test is not exercising a crash", *lastStatus)
	}

	// Restart with the same daemon id and home dir.
	cmd := exec.Command(daemonBinary())
	cmd.Env = d1.proc.Environ()
	ck.NoError(cmd.Start(), "start second daemon")
	d2 := &daemon{socketPath: d1.socketPath, proc: cmd, homeDir: d1.homeDir}
	t.Cleanup(func() {
		_ = d2.proc.Process.Signal(syscall.SIGTERM)
		_ = d2.proc.Wait()
		os.RemoveAll(d2.homeDir)
	})

	dl := time.Now().Add(10 * time.Second)
	for time.Now().Before(dl) {
		conn, err := net.Dial("unix", d2.socketPath)
		if err == nil {
			conn.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Check the child is listed — that proves recovery ran.
	for _, c := range listChildren(t, d2.control(t)) {
		if c.GetChildId() == childID {
			return // found
		}
	}
	t.Fatal("child not found after crash recovery")
}

// ─── recovery replay (design §8 test #1) ───────────────────────────────────

// TestDBChildState_InboxReplaysUnconfirmedMessageAfterCrash pins design §8's
// test #1 at the level it was written for: "kill the daemon between a
// worker's settle and the coordinator's next turn; assert the coordinator
// receives the settle after restart." This is the headline bug the whole
// durable-inbox phase exists to close, and unit tests alone cannot pin the
// wiring: a unit test that calls Controller.replayInbox directly proves the
// function works but not that recoverOne ever calls it — and removing that
// call site left the unit suite green (see task-10-report.md).
//
// It reuses TestDBChildState_ResumesAfterDaemonCrash's fixture (a real,
// in-process fundi child) rather than hand-inserting a conversations.child
// row the way TestDBChildState_ChildRowVisibleAfterRestart does: a
// hand-inserted row has no Model/Cwd/provider config behind it, so
// resolveSpawnPlan fails and the child resumes as "exited" — which proves
// nothing about replay. A real spawn is what gives recoverOne's
// resumeWithAutoRecovery a snapshot it can actually resume, which is the
// precondition replayInbox's call site requires (it only runs after that
// resume succeeds).
//
// The agent_inbox row itself is seeded with a direct SQL INSERT in state
// 'sent' — the state a message written to a child but never confirmed is
// left in (see the column's own comment in migration 0024). Driving a real
// coordinator/worker settle through the wire to produce that row would mean
// standing up a second agent for no added coverage of the code path under
// test.
func TestDBChildState_InboxReplaysUnconfirmedMessageAfterCrash(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}

	daemonID := "daemon-inbox-replay"
	noRealCreds := noRealProviderEnv()

	{
		pool, err := pgxpool.New(context.Background(), dsn)
		c.NoError(err, "pool")
		c.NoError(store.Migrate(context.Background(), pool), "migrate")
		pool.Close()
	}

	d1 := bootDaemonDB(t, daemonID, noRealCreds...)
	childID := d1.spawnChild(t)
	sendTurn(t, d1, childID)

	pool := openPool(t, dsn)
	defer pool.Close()

	// Seed one durable inbox row in the state a message written to a child
	// but never confirmed is left in.
	rowID := fmt.Sprintf("it-inbox-%s-%d", childID, time.Now().UnixNano())
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO conversations.agent_inbox
		    (id, child_id, mode, source, coalesce_key, body, state)
		VALUES ($1, $2, 'prompt', '', '', $3, 'sent')`,
		rowID, childID, "integration test: replay probe",
	); err != nil {
		t.Fatalf("seed agent_inbox row: %v", err)
	}
	// The shared test database makes this run's residue a load-bearing input
	// to the next one — clean up the row this test seeded regardless of
	// outcome. dropDaemonRows (armed by bootDaemonDB) only ever reaches
	// conversations.child; agent_inbox carries no daemon_id and needs its
	// own cleanup.
	t.Cleanup(func() {
		p, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Logf("drop inbox row %s: pool: %v", rowID, err)
			return
		}
		defer p.Close()
		if _, err := p.Exec(context.Background(),
			`DELETE FROM conversations.agent_inbox WHERE id = $1`, rowID); err != nil {
			t.Logf("drop inbox row %s: %v", rowID, err)
		}
	})

	// SIGKILL — handleChildExit never runs, so nothing resets or drops the
	// row before the daemon dies. This is the crash the whole design exists
	// for.
	_ = d1.proc.Process.Signal(syscall.SIGKILL)
	_ = d1.proc.Wait()

	var state string
	c.NoError(pool.QueryRow(context.Background(),
		`SELECT state FROM conversations.agent_inbox WHERE id = $1`, rowID).Scan(&state), "read seeded row state before restart")
	c.Eq("sent", state, "seeded row state")

	// Restart with the same daemon id and home dir — the recovery path under
	// test.
	cmd := exec.Command(daemonBinary())
	cmd.Env = d1.proc.Environ()
	stderr2 := &stderrBuf{}
	cmd.Stderr = stderr2
	c.NoError(cmd.Start(), "start second daemon")
	d2 := &daemon{socketPath: d1.socketPath, proc: cmd, homeDir: d1.homeDir, stderr: stderr2}
	t.Cleanup(func() {
		_ = d2.proc.Process.Signal(syscall.SIGTERM)
		_ = d2.proc.Wait()
		os.RemoveAll(d2.homeDir)
	})

	dl := time.Now().Add(10 * time.Second)
	for time.Now().Before(dl) {
		conn, err := net.Dial("unix", d2.socketPath)
		if err == nil {
			conn.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 'consumed' is the strongest assertion available and it is not flaky:
	// Engine.consume runs synchronously, on the turn worker, immediately
	// BEFORE the model is ever called (pkg/fundi/engine.go's own comment on
	// the ack point), so reaching 'consumed' does not require — and is not
	// racing — an actual model response. It only requires the resumed
	// engine's worker to dequeue the redelivered prompt, which follows
	// directly from recoverOne's resume goroutine calling replayInbox.
	//
	// 'no longer sent' was considered and rejected as the weaker option: a
	// fundi delivery re-marks a row 'sent' as soon as it hands the frame to
	// the engine, before the engine's own ack lands, so a poll landing in
	// that (short but real) window would see 'sent' again even after a
	// fully successful replay. That makes '!= sent' racy in the FAILING
	// direction — a slow poll could read a false negative on a working
	// replay — without being any less racy than 'consumed' in the passing
	// direction, so it buys nothing.
	deadline := time.Now().Add(15 * time.Second)
	for {
		c.NoError(pool.QueryRow(context.Background(),
			`SELECT state FROM conversations.agent_inbox WHERE id = $1`, rowID).Scan(&state), "poll seeded row state")
		if state == "consumed" {
			break
		}
		if time.Now().After(deadline) {
			t.Logf("d2 stderr:\n%s", stderr2.tail(12000))
			t.Fatalf("seeded row state = %q after restart, want 'consumed' — "+
				"the recovery replay never redelivered the row into a turn", state)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ─── recovery replay: the multi-daemon trap ────────────────────────────────

// TestDBChildState_InboxReplayDoesNotCrossDaemons is the bug live
// verification found in recoverOne's resume-success path: loadChildren lists
// EVERY child row in the table, including rows a DIFFERENT, still-live
// daemon owns. A restarting daemon walking one of those rows takes the
// resume path, and resumeWithAutoRecovery can report SUCCESS even though the
// in-process engine build's lease acquisition was REFUSED — see holdsLease's
// doc comment in cmd/rafikid/lease_renew.go: Runner.Start returns before
// Build completes, and activateLiveChild's Idle-or-5s-timeout select cannot
// tell "became idle" apart from "the build already failed, including on a
// refused lease". Without a check gating replayInbox on actually holding the
// lease, this flips the OWNING daemon's live child's 'sent' row to 'pending'
// and strands it there — the owning daemon never asked for a reset and has
// no reason of its own to redeliver it.
//
// Two real daemons, one database, different daemon ids. "owner" spawns a
// real fundi child and gets a seeded 'sent' inbox row, same fixture as
// TestDBChildState_InboxReplaysUnconfirmedMessageAfterCrash — but "owner" is
// NEVER killed. It stays alive and holding its lease for the whole test,
// which is what makes "other"'s resume attempt genuinely contend for a lease
// already held elsewhere, rather than an uncontested one nobody is using.
// "other" then boots fresh against the same database; its own loadChildren
// lists the whole table, including owner's live child — whose last_status is
// still NULL because the child has never exited — and decides to auto-resume
// it.
//
// The assertion is that the row must never leave 'sent', not merely "ends up
// back at sent": a reset-then-failed-redeliver strands the row at 'pending'
// forever (nobody will ever retry it), which is exactly the bug, so any
// transition away from 'sent' at any point during the poll is a failure —
// not just whatever it settles on by the end.
func TestDBChildState_InboxReplayDoesNotCrossDaemons(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}

	var rowID, childID string
	// Registered FIRST so it runs LAST (t.Cleanup is LIFO): an independent
	// residue check after every other cleanup below — both daemons'
	// dropDaemonRows, both daemons' stopDaemonNoRemove, and the inbox row's
	// own cleanup — has already run. Database hygiene is verified here, not
	// assumed: a stray row fails the test rather than passing silently.
	t.Cleanup(func() {
		p, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Logf("post-test residue check: pool: %v", err)
			return
		}
		defer p.Close()
		if rowID != "" {
			var n int
			if err := p.QueryRow(context.Background(),
				`SELECT count(*) FROM conversations.agent_inbox WHERE id = $1`, rowID).Scan(&n); err != nil {
				t.Logf("post-test residue check (inbox row): %v", err)
			} else if n > 0 {
				t.Errorf("agent_inbox row %s survived its own cleanup", rowID)
				if _, derr := p.Exec(context.Background(),
					`DELETE FROM conversations.agent_inbox WHERE id = $1`, rowID); derr != nil {
					t.Logf("post-test residue cleanup (inbox row): %v", derr)
				}
			}
		}
		if childID != "" {
			var n int
			if err := p.QueryRow(context.Background(),
				`SELECT count(*) FROM conversations.child WHERE child_id = $1`, childID).Scan(&n); err != nil {
				t.Logf("post-test residue check (child row): %v", err)
			} else if n > 0 {
				// A daemon_id corrupted by the very defect under test (see
				// the test's own doc comment) could leave this row matched
				// by neither daemon's own dropDaemonRows cleanup, so check
				// directly by child_id rather than trust those two.
				t.Errorf("conversations.child row %s survived both daemons' cleanup", childID)
				if _, derr := p.Exec(context.Background(),
					`DELETE FROM conversations.child WHERE child_id = $1`, childID); derr != nil {
					t.Logf("post-test residue cleanup (child row): %v", derr)
				}
			}
		}
	})

	{
		pool, err := pgxpool.New(context.Background(), dsn)
		c.NoError(err, "pool")
		c.NoError(store.Migrate(context.Background(), pool), "migrate")
		pool.Close()
	}

	noRealCreds := noRealProviderEnv()

	dOwner := bootDaemonDB(t, "daemon-inbox-owner", noRealCreds...)
	childID = dOwner.spawnChild(t)
	sendTurn(t, dOwner, childID)
	// dOwner is deliberately never killed — it stays alive, holding its
	// lease, for the rest of this test. dOwner's own t.Cleanup (armed by
	// bootDaemonDB) stops it afterwards, in the correct order relative to
	// the residue check above (LIFO: stop the process, then drop its rows,
	// then finally verify).

	pool := openPool(t, dsn)
	defer pool.Close()

	rowID = fmt.Sprintf("it-inbox-cross-%s-%d", childID, time.Now().UnixNano())
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO conversations.agent_inbox
		    (id, child_id, mode, source, coalesce_key, body, state)
		VALUES ($1, $2, 'prompt', '', '', $3, 'sent')`,
		rowID, childID, "integration test: cross-daemon replay probe",
	); err != nil {
		t.Fatalf("seed agent_inbox row: %v", err)
	}
	t.Cleanup(func() {
		p, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Logf("drop inbox row %s: pool: %v", rowID, err)
			return
		}
		defer p.Close()
		if _, err := p.Exec(context.Background(),
			`DELETE FROM conversations.agent_inbox WHERE id = $1`, rowID); err != nil {
			t.Logf("drop inbox row %s: %v", rowID, err)
		}
	})

	// Boot "other" against the SAME database, a different daemon id. Its own
	// recovery pass will see childID's row — loadChildren lists the whole
	// table, not just rows it wrote — and, since the row's last_status is
	// still empty (the child has never exited), decide to auto-resume it:
	// contending for a lease "owner" already holds.
	_ = bootDaemonDB(t, "daemon-inbox-other", noRealCreds...)

	// Poll comfortably longer than activateLiveChild's fixed 5s stall
	// timeout plus the DB round trips on either side of it (lease acquire
	// attempt, then this test's own query). Fail the instant the row is
	// anything but 'sent' — a transient 'pending' on the way to somewhere
	// else is exactly as much evidence of the bug as a permanent one.
	deadline := time.Now().Add(12 * time.Second)
	for {
		var state string
		c.NoError(pool.QueryRow(context.Background(),
			`SELECT state FROM conversations.agent_inbox WHERE id = $1`, rowID).Scan(&state), "poll seeded row state")
		c.Eq("sent", state, "seeded row state")
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestDaemonServicePGPasswordStaysOutOfChild(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	stripped, pw, hasPassword, err := rafikidconfig.SplitDSNPassword(dsn)
	c.NoError(err)
	if !hasPassword || pw == "" {
		pw = "synthetic-pg-password"
	}
	t.Setenv("PGPASSWORD", "")
	c.NoError(os.Unsetenv("PGPASSWORD"))
	dir, dumps := t.TempDir(), t.TempDir()
	env := filepath.Join(dir, "service.env")
	_, err = paths.SetEnvFile(env, map[string]string{"PGPASSWORD": pw}, "integration fixture")
	c.NoError(err)
	d := bootDaemonDB(t, nextDaemonID(), "RAFIKI_DB="+stripped, "RAFIKI_ENV_FILE="+env,
		"RAFIKI_PROXY_KINDS=claude", "CLAUDE_BINARY="+fakeClaudeBin(t), "FAKE_CLAUDE_DIR="+dumps)
	t.Cleanup(func() { _ = os.RemoveAll(d.homeDir) })
	id := spawnClaudeChild(t, d)
	dump := waitClaudeDump(t, d, dumps, id)
	for _, entry := range dump.env {
		name, _, _ := strings.Cut(entry, "=")
		if name == "PGPASSWORD" || name == paths.DB {
			t.Errorf("child inherited %s", name)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	c.NoError(err)
	defer pool.Close()
	var saved string
	c.NoError(pool.QueryRow(ctx, "SELECT child_id FROM conversations.child WHERE child_id = $1", id).Scan(&saved), "daemon wrote its child row using the external database")
	c.Eq(id, saved)
}
