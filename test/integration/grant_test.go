package integration_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"maps"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// grantDaemon boots the daemon with an executor listener wired to the test
// postgres, and returns it plus the executor store (for minting enrollment
// tokens) and the TLS cert fingerprint (for --pin-cert).
type grantDaemon struct {
	*daemon
	store       executors.Store
	fingerprint string
	listenAddr  string
}

// requireExecutorDB requires an explicit disposable test database. Never fall
// back to RAFIKI_DB: the fixtures write to and may migrate this database.
func requireExecutorDB(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN is not set; executor integration tests require postgres")
	}
	return dsn
}

// grantCert writes a self-signed TLS cert + key to disk and returns the cert
// path, key path, and the leaf certificate's SHA-256 fingerprint (hex).
func grantCert(t *testing.T, dir string) (certPath, keyPath, fingerprint string) {
	t.Helper()
	c := assert.NewAborting(t)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	c.NoError(err, "generate key")
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	c.NoError(err, "serial")
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	c.NoError(err, "create cert")
	certPath = filepath.Join(dir, "executor.crt")
	keyPath = filepath.Join(dir, "executor.key")
	c.NoError(os.WriteFile(certPath, pemEncodeCert(der), 0o600), "write cert")
	keyDER, err := x509.MarshalECPrivateKey(key)
	c.NoError(err, "marshal key")
	c.NoError(os.WriteFile(keyPath, pemEncodeKey(keyDER), 0o600), "write key")
	sum := sha256.Sum256(der)
	return certPath, keyPath, hex.EncodeToString(sum[:])
}

func pemEncodeCert(der []byte) []byte {
	return []byte("-----BEGIN CERTIFICATE-----\n" + chunk64(der) + "-----END CERTIFICATE-----\n")
}
func pemEncodeKey(der []byte) []byte {
	return []byte("-----BEGIN EC PRIVATE KEY-----\n" + chunk64(der) + "-----END EC PRIVATE KEY-----\n")
}

// chunk64 base64-wraps b at 64 columns, PEM-style.
func chunk64(b []byte) string {
	s := base64.StdEncoding.EncodeToString(b)
	var out strings.Builder
	for len(s) > 0 {
		n := 64
		if len(s) < n {
			n = len(s)
		}
		out.WriteString(s[:n])
		out.WriteByte('\n')
		s = s[n:]
	}
	return out.String()
}

// newGrantDaemonCommand constructs the grant fixture launch without starting it.
func newGrantDaemonCommand(t *testing.T, binary, homeDir, dsn, daemonID, listenAddr, certPath, keyPath string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(binary)
	cmd.Dir = homeDir // Do not launch from a checkout that may contain a .env.
	// Preserve executable discovery (including fixture tools on PATH), not
	// ambient settings or credentials. In particular, an inherited
	// RAFIKI_ENV_FILE would bypass even a private XDG_CONFIG_HOME.
	cmd.Env = append([]string{
		"PATH=" + os.Getenv("PATH"),
		"TMPDIR=" + homeDir,
		"RAFIKI_PROFILE=",
		"HOME=" + homeDir,
		"XDG_RUNTIME_DIR=" + homeDir,
		"XDG_STATE_HOME=" + homeDir,
		"XDG_DATA_HOME=" + homeDir,
		"RAFIKI_DB=" + dsn,
		"RAFIKI_DAEMON_ID=" + daemonID,
		"RAFIKI_EXECUTORS_ENABLED=1",
		"RAFIKI_CONTROL_LISTEN=" + listenAddr,
		"RAFIKI_CONTROL_TLS_CERT=" + certPath,
		"RAFIKI_CONTROL_TLS_KEY=" + keyPath,
		"RAFIKI_PROXY_LISTEN=127.0.0.1:0",
		"RAFIKI_PPROF_LISTEN=off",
	}, daemonFixtureEnv(t, homeDir)...)
	return cmd
}

// bootGrantDaemon starts rafikid with the executor listener wired to postgres.
func bootGrantDaemon(t *testing.T, dsn string) *grantDaemon {
	t.Helper()

	// The daemon does not migrate at startup. Apply the schema before it,
	// the executor store, or row cleanup can touch it. Migrate is idempotent
	// and serializes concurrent calls with a PostgreSQL advisory lock.
	pool := openPool(t, dsn)
	if err := store.Migrate(t.Context(), pool); err != nil {
		pool.Close()
		t.Fatalf("migrate grant fixture database: %v", err)
	}
	t.Cleanup(pool.Close)

	base := ""
	if runtime.GOOS == "darwin" {
		base = "/tmp"
	}
	homeDir, err := os.MkdirTemp(base, "rafiki-grant")
	assert.NewAborting(t).NoError(err, "mkdirtemp")
	t.Cleanup(func() { os.RemoveAll(homeDir) })
	certPath, keyPath, fp := grantCert(t, homeDir)

	appDir := filepath.Join(homeDir, "rafiki")
	socketPath := filepath.Join(appDir, "controller.sock")
	if len(socketPath) > 100 {
		t.Fatalf("socket path too long: %s", socketPath)
	}

	// A free port for the executor listener.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	listenAddr := fmt.Sprintf("127.0.0.1:%d", port)

	// Named so its child rows can be swept on cleanup — see dropDaemonRows.
	daemonID := nextDaemonID()
	dropDaemonRows(t, daemonID)

	// The proxy face is captured so its stderr can be waited on — and its
	// listen is an ephemeral loopback port (the daemon logs the real port),
	// so two grant daemons in one suite never fight over the fixed default.
	stderr := &stderrBuf{}
	cmd := newGrantDaemonCommand(t, daemonBinary(), homeDir, dsn, daemonID, listenAddr, certPath, keyPath)
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start daemon: %v", err)
	}

	d := &daemon{
		socketPath: socketPath,
		proc:       cmd,
		homeDir:    homeDir,
		logsDir:    filepath.Join(appDir, "logs"),
		stderr:     stderr,
	}
	// Poll until the daemon accepts, same as bootDaemon.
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
	if lastErr != nil {
		d.stopDaemon()
		t.Fatalf("daemon never accepted on %s: %v\nstderr:\n%s", socketPath, lastErr, stderr.tail(4000))
	}
	t.Cleanup(d.stopDaemon)

	// The proxy face announces itself on stderr once it is serving; the
	// Connect-plane tests (script children on executors) dial it.
	d.proxyURL = waitProxyListen(t, stderr)

	return &grantDaemon{daemon: d, store: executorsdb.NewPostgresStore(pool), fingerprint: fp, listenAddr: listenAddr}
}

// enrollExecutor mints a token and launches a native `rafiki executor serve`
// subprocess that reverse-dials the daemon with it. Native executors need no
// docker. Returns the enrolled executor's ID.
func (g *grantDaemon) enrollExecutor(t *testing.T, labels map[string]string) string {
	t.Helper()
	return g.enrollExecutorExtra(t, labels)
}

// enrollExecutorExtra is enrollExecutor with additional `rafiki executor serve`
// flags (--mcp-command, say): the flags an executor's OPERATOR declares are
// what a via_executor entry is resolved against, so a test that needs one has to
// enroll with it.
func (g *grantDaemon) enrollExecutorExtra(t *testing.T, labels map[string]string, extra ...string) string {
	t.Helper()
	c := assert.NewAborting(t)

	// A label unique to THIS enrollment, so the row can be identified by the
	// enrollment that created it rather than by the caller's labels.
	//
	// Matching on the caller's labels was wrong and silently so: the test
	// database accumulates executor rows across runs, every one of them left
	// with env=home and a non-zero LastSeenAt, so the loop below returned
	// whichever stale row came first. Tests that only inspected refusal MESSAGES
	// never noticed; the moment a test asserted on placement identity, it
	// compared against a row from a run an hour earlier.
	marker := "t" + uniqueSuffix()
	labels = maps.Clone(labels)
	labels["test-run"] = marker

	token, err := g.store.MintToken(context.Background(), executors.NewToken{
		Labels:        labels,
		Isolation:     "none",
		WorkspaceMode: "pinned",
		ExpiresAt:     time.Now().Add(time.Hour),
	})
	c.NoError(err, "mint token")

	root := t.TempDir()
	credFile := filepath.Join(t.TempDir(), "cred")
	argv := []string{
		"--connect", g.listenAddr,
		"--enroll-token", token,
		"--credential-file", credFile,
		"--pin-cert", g.fingerprint,
		"--root", root,
	}
	argv = append(argv, extra...)
	cmd := newTestExecutorCommand(t.TempDir(), nil, argv...)
	c.NoError(cmd.Start(), "start executor")
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Kill)
		_ = cmd.Wait()
	})

	// Wait for the executor to be enrolled and live: its row appears with
	// LastSeenAt set once the pool's Describe/Health handshake completes.
	deadline := time.Now().Add(10 * time.Second)
	var enrolledID string
	for time.Now().Before(deadline) {
		execs, _ := g.store.List(context.Background())
		for _, e := range execs {
			if e.Labels["test-run"] == marker && !e.LastSeenAt.IsZero() {
				enrolledID = e.ID
				break
			}
		}
		if enrolledID != "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.NotEq("", enrolledID, "executor %v never enrolled and became live", labels)
	return enrolledID
}

// waitForLiveExecutors polls until the daemon's pool reports n live executors.
//
// The live set is only observable through selection, so this drives a throwaway
// spawn whose selector matches nothing and reads the count out of the
// refusal: a selector that matches no executor in the spawner's set is refused
// at spawn, and the refusal carries selection's own authored text ("N live
// executor(s), …"). It is that count (never "the spawn failed") that ends the
// wait: a spawn that reports no count keeps polling until the deadline.
func (g *grantDaemon) waitForLiveExecutors(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := g.grantSpawnResp(t, "", "env=definitely-not-a-match", "anthropic/claude-x")
		if spawnReportsLiveCount(resp.GetWarnings(), err, want) {
			return
		}
		if err == nil {
			// A probe that was not refused matched something; it has served its
			// purpose, so stop it rather than accumulate children.
			killChildren(t, g.control(t), resp.GetChildId())
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("executors never became live (%d expected)", want)
}

// spawnReportsLiveCount reports whether a probe spawn's refusal (or, for a spawn
// that started unbound, any warning) carries selection's live-executor count for
// want. explainNoMatch's authored text is
// "N live executor(s), M in your parent's set: …", so an off-by-one in the pool
// still fails a wait that wanted exactly N: the count is asserted, not "some
// error or warning exists".
func spawnReportsLiveCount(warnings []string, err error, want int) bool {
	needle := fmt.Sprintf("%d live executor(s)", want)
	if err != nil {
		return strings.Contains(err.Error(), needle)
	}
	for _, w := range warnings {
		if strings.Contains(w, needle) {
			return true
		}
	}
	return false
}

// grantSpawn spawns a fundi child with a parent and selector over Connect and
// returns the child id plus the spawn error, so callers can assert on both the
// success path and the refusal text.
func (g *grantDaemon) grantSpawn(t *testing.T, parent, selector, model string) (string, error) {
	t.Helper()
	resp, err := g.grantSpawnResp(t, parent, selector, model)
	if err != nil {
		return "", err
	}
	return resp.GetChildId(), nil
}

// grantSpawnResp is grantSpawn returning the whole response, so a caller can
// read the NON-FATAL warnings of a spawn that started unbound (no home, or no
// executor reachable at all) — the only place selection's text is forwarded now
// that such a spawn succeeds.
func (g *grantDaemon) grantSpawnResp(t *testing.T, parent, selector, model string) (*rafikiv1.SpawnResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := g.control(t).Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:              t.TempDir(),
		Kind:             "fundi",
		Model:            model,
		NoSession:        true,
		ParentChildId:    parent,
		ExecutorSelector: selector,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// TestGrantDaemonCommandIsolatesEnvironment checks what Start would use,
// without starting a daemon or executor, binding a port, or opening a database.
func TestGrantDaemonCommandIsolatesEnvironment(t *testing.T) {
	host := t.TempDir()
	home := t.TempDir()
	for _, key := range []string{
		"HOME", "TMPDIR", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR",
		"RAFIKI_PROFILE", "RAFIKI_CONFIG", "RAFIKI_PROVIDERS", "RAFIKI_DB", "RAFIKI_DAEMON_ID",
		"RAFIKI_EXECUTORS_ENABLED", "RAFIKI_CONTROL_LISTEN", "RAFIKI_CONTROL_TLS_CERT", "RAFIKI_CONTROL_TLS_KEY",
		"RAFIKI_PROXY_LISTEN", "RAFIKI_PPROF_LISTEN", "RAFIKI_URL", "ANTHROPIC_BASE_URL",
		"ANTHROPIC_API_KEY", "OPENROUTER_API_KEY", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
	} {
		t.Setenv(key, filepath.Join(host, key))
	}
	t.Setenv("RAFIKI_ENV_FILE", filepath.Join(host, ".env"))
	for _, key := range []string{"ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_CUSTOM_HEADERS", "OPENAI_API_KEY", "PGPASSWORD", "BASH_ENV", "https_proxy"} {
		t.Setenv(key, "host-value")
	}
	toolPath := filepath.Join(host, "fixture-bin")
	t.Setenv("PATH", toolPath)

	binary := filepath.Join(home, "unused-daemon")
	dsn := "postgres://fixture@127.0.0.1:1/grant_test?sslmode=disable"
	certPath, keyPath := filepath.Join(home, "executor.crt"), filepath.Join(home, "executor.key")
	cmd := newGrantDaemonCommand(t, binary, home, dsn, "grant-fixture-id", "127.0.0.1:12345", certPath, keyPath)
	c := assert.NewAborting(t)
	c.Eq(home, cmd.Dir, "daemon must not start in the checkout")
	c.Eq(binary, cmd.Path, "use the supplied harness binary")
	c.EqDeep([]string{binary}, cmd.Args, "start the daemon with no subcommand or flags")
	cache := filepath.Join(home, "cache")
	want := map[string]string{
		"PATH": toolPath, "TMPDIR": home, "HOME": home,
		"XDG_CONFIG_HOME": home, "XDG_CACHE_HOME": cache,
		"XDG_DATA_HOME": home, "XDG_STATE_HOME": home, "XDG_RUNTIME_DIR": home,
		"RAFIKI_PROFILE": "", "RAFIKI_CONFIG": "", "RAFIKI_PROVIDERS": "",
		"ANTHROPIC_API_KEY": fixtureAnthropicKey, "OPENROUTER_API_KEY": "", "ANTHROPIC_BASE_URL": "", "RAFIKI_URL": "",
		"HTTP_PROXY": "http://127.0.0.1:0", "HTTPS_PROXY": "http://127.0.0.1:0", "NO_PROXY": "localhost,127.0.0.1,::1",
		"RAFIKI_DB": dsn, "RAFIKI_DAEMON_ID": "grant-fixture-id", "RAFIKI_EXECUTORS_ENABLED": "1",
		"RAFIKI_CONTROL_LISTEN": "127.0.0.1:12345", "RAFIKI_CONTROL_TLS_CERT": certPath, "RAFIKI_CONTROL_TLS_KEY": keyPath,
		"RAFIKI_PROXY_LISTEN": "127.0.0.1:0", "RAFIKI_PPROF_LISTEN": "off", "RAFIKI_EXECUTOR_STARTUP_WAIT": "0",
	}
	got := testProcessEnvValues(cmd.Environ())
	// Do not print values from a regressed environment: they may be secrets.
	for key, value := range want {
		actual, ok := got[key]
		if !ok || actual != value {
			t.Errorf("missing or incorrect grant daemon setting: %s", key)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("unexpected grant daemon environment key: %s", key)
		}
	}
	catalog, err := os.ReadFile(filepath.Join(cache, "rafiki", "openrouter_catalog.json"))
	c.NoError(err, "read private model catalog")
	c.StrContains(string(catalog), "anthropic/claude-sonnet-4.6", "synthetic model for offline resolution")
}

// TestGrantFixtureMigratesFreshDatabase uses a database no other test can
// migrate. Minting a token exercises the original failure without starting an
// executor or spawning an agent.
func TestGrantFixtureMigratesFreshDatabase(t *testing.T) {
	seed := requireExecutorDB(t)
	admin := openPool(t, seed)
	t.Cleanup(admin.Close)
	_, dsn := scratchDatabase(t, admin, seed, "grant_fixture", "template0")
	t.Setenv("RAFIKI_TEST_DSN", dsn) // dropDaemonRows must target the same database.
	g := bootGrantDaemon(t, dsn)

	_, err := g.store.MintToken(t.Context(), executors.NewToken{
		Isolation:     "none",
		WorkspaceMode: "pinned",
		ExpiresAt:     time.Now().Add(time.Hour),
	})
	assert.NewAborting(t).NoError(err, "mint token on a fresh database")
}

// TestGrant_NativeNarrowing drives the join over the wire with native
// executors (no docker): a coordinator confined to env=home spawns a worker
// naming env=work, and the refusal names the excluded executor.
func TestGrant_NativeNarrowing(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := requireExecutorDB(t)
	g := bootGrantDaemon(t, dsn)

	g.enrollExecutor(t, map[string]string{"env": "home"})
	g.enrollExecutor(t, map[string]string{"env": "work"})

	// Wait for both executors to be LIVE in the daemon's pool, not merely
	// enrolled. Enrollment's TouchSeen precedes the pool's live-map insert, so
	// a spawn racing it sees "0 live executors" and fails for the wrong reason.
	g.waitForLiveExecutors(t, 2)

	// The coordinator is a top-level agent (empty parent) that lands on env=home.
	coordID, err := g.grantSpawn(t, "", "env=home", "anthropic/claude-x")
	c.NoError(err, "coordinator spawn failed")

	// A worker under the coordinator naming env=work is REFUSED: the selector is
	// resolved once, at spawn, against the coordinator's set, and nothing in
	// that set matches, so the worker would hold an empty set. The refusal
	// names the spawner's set as the reason.
	_, err = g.grantSpawn(t, coordID, "env=work", "anthropic/claude-x")
	c.Require().Error(err, "a worker outside its parent's set must be refused")
	c.StrContains(err.Error(), `no executor satisfies "env=work"`, "the refusal must be the selector one, not another set refusal: %v", err)

	// A worker naming env=home — inside the set — lands, and the child's
	// store record carries the executor it landed on (the same label phase 09
	// prompt visibility reads).
	okID, err := g.grantSpawn(t, coordID, "env=home", "anthropic/claude-x")
	c.NoError(err, "a worker inside the parent's set was refused")
	snap := getChild(t, g.control(t), okID)
	landedID := snap.GetLabels()["rafiki/executor"]
	c.NotEq("", landedID, "worker did not record the executor it landed on (labels %v)", snap.GetLabels())
	// The worker must have landed on an executor bearing the env=home label —
	// which, given multiple test runs, may be any such row, not one specific id.
	landed, err := g.store.Get(context.Background(), landedID)
	c.NoError(err, "worker landed on unknown executor %q", landedID)
	c.Eq("home", landed.Labels["env"], "worker landed on env=%q, want env=home (%v)", landed.Labels["env"], landed.Labels)
}
