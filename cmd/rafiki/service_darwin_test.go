//go:build darwin

package main

import (
	"encoding/xml"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/paths"

	"github.com/multigres/testkit/assert"
)

// testSpec returns a minimal serviceSpec for template rendering tests.
func testSpec() serviceSpec {
	return serviceSpec{
		DaemonBinary: "/usr/local/bin/rafikid",
		HomeEnv:      "/Users/testuser",
		LogPath:      "/Users/testuser/.local/state/rafiki/controller.log",
		PathEnv:      "/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin",
	}
}

func TestRenderPlist_ContainsSpecFields(t *testing.T) {
	c := assert.NewCollecting(t)
	content, err := renderServiceConfig(testSpec(), launchdLabel)
	c.Require().NoError(err, "renderServiceConfig")

	for _, want := range []string{
		"/usr/local/bin/rafikid",
		"/Users/testuser",
		"/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin",
		"controller.log",
	} {
		c.StrContains(content, want, "plist missing")
	}
}

func TestRenderPlist_Format(t *testing.T) {
	ck := assert.NewCollecting(t)
	content, err := renderServiceConfig(testSpec(), launchdLabel)
	ck.Require().NoError(err, "renderServiceConfig")

	checks := []string{
		"<?xml version=\"1.0\"",
		"<plist version=\"1.0\">",
		"dev.graveland.rafiki",
		"<key>Label</key>",
		"<key>RunAtLoad</key>",
		"<true/>",
		"<key>KeepAlive</key>",
		"<key>StandardOutPath</key>",
		"<key>StandardErrorPath</key>",
		"<key>EnvironmentVariables</key>",
		"<key>HOME</key>",
		"<key>PATH</key>",
	}
	for _, c := range checks {
		ck.StrContains(content, c, "plist missing")
	}
}

func TestRenderPlist_IncludesCapturedEnv(t *testing.T) {
	c := assert.NewCollecting(t)
	spec := testSpec()
	spec.ExtraEnv = map[string]string{
		"RAFIKI_URL":    "postgres://postgres@localhost:5432/rafiki?sslmode=disable",
		"RAFIKI_SOCKET": "/tmp/rafiki.sock",
	}
	out, err := renderServiceConfig(spec, launchdLabel)
	c.Require().NoError(err, "renderServiceConfig")
	for _, want := range []string{
		"<key>RAFIKI_URL</key>",
		"<string>postgres://postgres@localhost:5432/rafiki?sslmode=disable</string>",
		"<key>RAFIKI_SOCKET</key>",
	} {
		c.StrContains(out, want, "plist missing")
	}
}

// A unit value routinely carries a query string, so an unescaped ampersand
// would produce a plist launchd refuses to parse — the service would become
// uninstallable over the very variable this mechanism exists to carry.
func TestRenderPlist_EscapesXML(t *testing.T) {
	c := assert.NewCollecting(t)
	spec := testSpec()
	spec.ExtraEnv = map[string]string{
		"RAFIKI_URL": "postgres://h/db?sslmode=disable&application_name=rafiki<1>",
	}
	out, err := renderServiceConfig(spec, launchdLabel)
	c.Require().NoError(err, "renderServiceConfig")
	c.NotStrContains(out, "&application_name", "raw ampersand emitted; the plist would not parse")
	c.StrContains(out, "&amp;application_name", "ampersand not escaped\n---\n")
	c.NotStrContains(out, "rafiki<1>", "raw angle brackets emitted")
	// The real check: it must actually parse as XML.
	if err := xml.Unmarshal([]byte(out), new(any)); err != nil {
		t.Errorf("rendered plist is not well-formed XML: %v\n---\n%s", err, out)
	}
}

// Reinstalling with an unchanged environment must produce a byte-identical
// plist; a map ranged directly would reorder keys at random and make every
// reinstall look like a change.
func TestRenderPlist_Deterministic(t *testing.T) {
	c := assert.NewAborting(t)
	spec := testSpec()
	spec.ExtraEnv = map[string]string{
		"RAFIKI_URL": "url", "RAFIKI_SOCKET": "/s", "RAFIKI_PI_BINARY": "/pi",
		"RAFIKI_DEFAULT_MODEL": "m", "RAFIKI_MCP_CONFIG": "/c",
	}
	first, err := renderServiceConfig(spec, launchdLabel)
	c.NoError(err, "renderServiceConfig")
	for range 20 {
		again, err := renderServiceConfig(spec, launchdLabel)
		c.NoError(err, "renderServiceConfig")
		c.Eq(first, again, "plist rendering is not deterministic")
	}
}

// The plist is 0644. Whatever else changes, a DSN must never appear in it.
func TestRenderServiceConfig_NeverContainsADSN(t *testing.T) {
	c := assert.NewCollecting(t)
	unit, secret, _ := captureDaemonEnv([]string{
		"RAFIKI_DB=postgres://u:hunter2@localhost/rafiki",
		"PGSSLPASSWORD=tls-unit-marker",
		"RAFIKI_DEFAULT_MODEL=anthropic/opus-latest",
		"RAFIKI_PROXY_LISTEN=:8035",
		"RAFIKI_PROXY_KINDS=claude,fundi",
		"RAFIKI_URL=https://example.test",
		"RAFIKI_SOCKET=/tmp/test.sock",
	})
	out, err := renderServiceConfig(serviceSpec{
		DaemonBinary: "/usr/local/bin/rafikid",
		PathEnv:      "/usr/bin",
		HomeEnv:      "/Users/test",
		LogPath:      "/tmp/rafiki.log",
		ExtraEnv:     unit,
		SecretEnv:    secret,
	}, launchdLabel)
	c.Require().NoError(err, "renderServiceConfig")
	for _, forbidden := range []string{"hunter2", "tls-unit-marker", "PGSSLPASSWORD", "postgres://", "RAFIKI_DB", "RAFIKI_DEFAULT_MODEL", "RAFIKI_PROXY_LISTEN", "RAFIKI_PROXY_KINDS", "RAFIKI_URL"} {
		c.NotStrContains(out, forbidden, "rendered plist contains")
	}
	c.StrContains(out, "RAFIKI_SOCKET", "a non-secret variable stopped being baked into the plist")
}

// No captured environment must still render a valid plist — the pre-existing
// HOME/PATH-only shape.
func TestRenderPlist_EmptyExtraEnv(t *testing.T) {
	c := assert.NewCollecting(t)
	out, err := renderServiceConfig(testSpec(), launchdLabel)
	c.Require().NoError(err, "renderServiceConfig")
	c.NotStrContains(out, "RAFIKI_", "unexpected RAFIKI_ key with no captured env\n---\n")
	c.NoError(xml.Unmarshal([]byte(out), new(any)), "not well-formed XML")
}

// The regression this guards: `launchctl bootstrap` fails against a job that
// is already loaded (a reinstall), and in that failure it does NOT replace
// the running job's definition — the legacy `load` fallback is equally a
// no-op against an already-loaded job. Verified on a real machine: without a
// bootout first, the plist on disk showed a fresh definition while
// `launchctl print` on the live job still showed the OLD one. Install must
// bootout (best-effort) before bootstrap so a reinstall actually replaces the
// running job, not just the file on disk.
func TestDarwinInstall_BootsOutBeforeBootstrappingSoAReinstallActuallyReloads(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()

	var calls [][]string
	runOSCmd = func(name string, args ...string) (string, error) {
		calls = append(calls, append([]string{name}, args...))
		// Every call, including `print`, reports success/loaded: bootstrap
		// succeeds, the legacy load fallback is never reached, and the
		// post-install verification print sees the job present.
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	spec := testSpec()
	spec.LogPath = filepath.Join(home, "controller.log")

	c.Require().NoError(b.Install(spec), "Install")

	var bootoutIdx, bootstrapIdx = -1, -1
	for i, call := range calls {
		if len(call) < 2 {
			continue
		}
		switch call[1] {
		case "bootout":
			bootoutIdx = i
		case "bootstrap":
			bootstrapIdx = i
		}
	}
	c.Require().NotEq(-1, bootoutIdx, "Install never called launchctl bootout; calls: %v", calls)
	c.Require().NotEq(-1, bootstrapIdx, "Install never called launchctl bootstrap; calls: %v", calls)
	c.Less(bootstrapIdx, bootoutIdx, "bootout (call %d) did not run before bootstrap (call %d): %v", bootoutIdx, bootstrapIdx, calls)
}

// Install must still succeed when bootout fails — the expected, unproblematic
// case on a clean machine where the job was never loaded in the first place.
func TestDarwinInstall_SucceedsWhenBootoutFailsBecauseNotLoaded(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	var printCallsBeforeBootstrap int
	var sawBootstrap bool
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "bootout" {
			return "Could not find service", errors.New("exit status 3")
		}
		if len(args) > 0 && args[0] == "bootstrap" {
			sawBootstrap = true
		}
		if len(args) > 0 && args[0] == "print" && !sawBootstrap {
			printCallsBeforeBootstrap++
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	spec := testSpec()
	spec.LogPath = filepath.Join(home, "controller.log")
	c.Require().NoError(b.Install(spec), "Install")
	_, err := os.Stat(filepath.Join(home, "Library", "LaunchAgents", launchdLabel+".plist"))
	c.NoError(err, "plist was not written")
	c.Eq(0, printCallsBeforeBootstrap, "expected the poll to be skipped on the bootout-not-found fast path, but launchctl print was called")
}

// The regression this guards, verified twice on real hardware: bootout is
// async and returns before the old job is gone; bootstrap then races it and
// fails; the legacy `load` fallback returns exit 0 without loading anything;
// and a naive Install would return nil while `launchctl list` shows the
// service completely unloaded and the daemon dead. Install must not trust
// bootstrap/load exit codes — it must verify via `launchctl print` and
// return a real error when that verification shows the job never loaded.
func TestDarwinInstall_LyingLoadExitZeroStillReportsErrorWhenVerificationFindsNothingLoaded(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "bootout":
			return "Could not find service", errors.New("exit status 3")
		case "bootstrap":
			return "service already loaded", errors.New("exit status 1")
		case "load":
			// The lying fallback: exit 0 without having loaded anything.
			return "", nil
		case "print":
			return "Could not find service", errors.New("exit status 3")
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	spec := testSpec()
	spec.LogPath = filepath.Join(home, "controller.log")
	err := b.Install(spec)
	c.Require().Error(err, "Install: got nil error, want a real error — the service verifiably did not load")
	c.StrContains(err.Error(), "not loaded", "Install error")
}

// bootout succeeding means a job really was loaded and is (asynchronously)
// on its way out. Install must poll `launchctl print` until it reports gone
// before bootstrapping, and stop polling as soon as it does — it must not
// always burn the full cap.
func TestDarwinInstall_PollsUntilUnloadedThenBootstraps(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	origSleep := sleepFn
	var sleeps int
	sleepFn = func(time.Duration) { sleeps++ }
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()

	var printCalls, printCallsBeforeBootstrap int
	var sawBootstrap bool
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "bootout":
			return "", nil // succeeds: the job was loaded
		case "bootstrap":
			sawBootstrap = true
			return "", nil
		case "print":
			printCalls++
			if !sawBootstrap {
				printCallsBeforeBootstrap = printCalls
			}
			// Still loaded for the first two polls, gone on the third —
			// and loaded again once bootstrap has run (post-install
			// verification).
			if printCalls <= 2 {
				return "", nil
			}
			if printCalls == 3 {
				return "Could not find service", errors.New("exit status 3")
			}
			return "", nil
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	spec := testSpec()
	spec.LogPath = filepath.Join(home, "controller.log")
	c.Require().NoError(b.Install(spec), "Install")
	c.Require().True(sawBootstrap, "Install never called launchctl bootstrap")
	c.Eq(3, printCallsBeforeBootstrap, "expected the poll to stop as soon as print reported gone (3rd call), got")
	c.NotEq(0, sleeps, "expected the poll to sleep between attempts")
}

// If the job never reports gone, Install must not give up on reloading the
// machine: it still proceeds to bootstrap once the poll cap is exhausted.
func TestDarwinInstall_PollCapExpiryStillAttemptsBootstrap(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	origSleep := sleepFn
	var sleeps int
	sleepFn = func(time.Duration) { sleeps++ }
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()

	var printCallsBeforeBootstrap int
	var sawBootstrap bool
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "bootout":
			return "", nil // succeeds: the job was loaded
		case "bootstrap":
			sawBootstrap = true
			return "", nil
		case "print":
			if !sawBootstrap {
				printCallsBeforeBootstrap++
			}
			return "", nil // never reports gone
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	spec := testSpec()
	spec.LogPath = filepath.Join(home, "controller.log")
	c.Require().NoError(b.Install(spec), "Install")
	c.Require().True(sawBootstrap, "Install never called launchctl bootstrap after the poll cap expired")
	wantAttempts := int(installPollCap / installPollInterval)
	c.Eq(wantAttempts, printCallsBeforeBootstrap, "expected the poll to exhaust its full cap of")
	c.Eq(wantAttempts, sleeps, "expected")
}

// Controller-review regression: bootout succeeds (a job WAS loaded) but the
// poll cap expires without ever confirming it gone; bootstrap then fails
// (because the stale job is still bootstrapped); the legacy load fallback
// lies with exit 0; and launchctl print afterward reports something loaded.
// That "loaded" cannot be trusted -- it may be the fresh plist, or it may be
// the exact stale job bootout exists to replace, still running under its
// old environment. Since the poll never confirmed the old job was gone AND
// bootstrap itself failed (we fell back to the fallback that lies), Install
// must not report success here.
func TestDarwinInstall_UnconfirmedUnloadWithFailedBootstrapIsAnError(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "bootout":
			return "", nil // succeeds: a job WAS loaded
		case "bootstrap":
			return "service already bootstrapped", errors.New("exit status 1")
		case "load":
			// The lying fallback: exit 0 without having (re)loaded anything.
			return "", nil
		case "print":
			// Always reports loaded: the poll never confirms the old job
			// gone, and the post-install verification also sees "loaded" --
			// indistinguishable from the stale job still being the live one.
			return "", nil
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	spec := testSpec()
	spec.LogPath = filepath.Join(home, "controller.log")
	err := b.Install(spec)
	assert.NewAborting(t).Error(err, "Install: got nil error, want a real error -- the poll never confirmed the stale job was gone, bootstrap failed, and the lying legacy load cannot be trusted to have replaced it")
}

// --- Restart tests ---
//
// Restart no longer goes through bootout+bootstrap (see the doc comment on
// darwinBackend.Restart) — it signals the pid directly via signalProcess and
// waits for Status to report a new pid, so these tests fake signalProcess
// and the "print" arm of runOSCmd rather than the launchctl verb sequence.

// Happy path: the process is running, it exits on its own once signalled
// (simulating a clean SIGTERM shutdown), and launchd respawns it under a new
// pid — which Restart must wait for and treat as success without ever
// escalating to SIGKILL.
func TestDarwinRestart_SignalsAndWaitsForRespawn(t *testing.T) {
	c := assert.NewCollecting(t)
	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	origSignal := signalProcess
	defer func() { signalProcess = origSignal }()

	pid := 100
	var sigterms, sigkills int
	signalProcess = func(p int, sig syscall.Signal) error {
		switch sig {
		case syscall.SIGTERM:
			sigterms++
			pid = 0 // simulate the process exiting promptly on SIGTERM
			return nil
		case syscall.SIGKILL:
			sigkills++
			return nil
		case 0:
			if pid == 0 {
				return syscall.ESRCH
			}
			return nil
		}
		return nil
	}

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	printCalls := 0
	runOSCmd = func(name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "print" {
			printCalls++
			if printCalls == 1 {
				return "state = running\n\tpid = 100\n", nil // Restart's initial Status()
			}
			return "state = running\n\tpid = 200\n", nil // respawned under a new pid
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath(), restartGrace: 5 * time.Second}
	c.Require().NoError(b.Restart(), "Restart")
	c.Eq(1, sigterms, "expected exactly one SIGTERM, got")
	c.Eq(0, sigkills, "expected no SIGKILL when the process exits on its own, got")
}

// The process ignores SIGTERM entirely. Restart must wait out restartGrace
// and then escalate to SIGKILL rather than hanging forever or giving up.
func TestDarwinRestart_EscalatesToSIGKILLWhenProcessWontDie(t *testing.T) {
	c := assert.NewCollecting(t)
	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	origSignal := signalProcess
	defer func() { signalProcess = origSignal }()

	var sigterms, sigkills int
	signalProcess = func(_ int, sig syscall.Signal) error {
		switch sig {
		case syscall.SIGTERM:
			sigterms++
		case syscall.SIGKILL:
			sigkills++
		case 0:
			return nil // always still alive until SIGKILL is "sent" above
		}
		return nil
	}

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	printCalls := 0
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "print" {
			printCalls++
			if printCalls == 1 {
				return "state = running\n\tpid = 100\n", nil
			}
			return "state = running\n\tpid = 200\n", nil // respawned after the SIGKILL
		}
		return "", nil
	}

	// restartGrace of 0 makes the very first liveness check see the deadline
	// already passed, forcing escalation without a real sleep in the test.
	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath(), restartGrace: 0}
	c.Require().NoError(b.Restart(), "Restart")
	c.Eq(1, sigterms, "expected one SIGTERM before escalating, got")
	c.Eq(1, sigkills, "expected escalation to SIGKILL when the process never exits, got")
}

// If launchd never respawns the job (KeepAlive disabled, a throttle, …),
// Restart must report a real, actionable error rather than silently
// succeeding.
func TestDarwinRestart_ErrorsWhenLaunchdNeverRespawns(t *testing.T) {
	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	origSignal := signalProcess
	defer func() { signalProcess = origSignal }()
	signalProcess = func(_ int, sig syscall.Signal) error {
		if sig == 0 {
			return syscall.ESRCH // the old process is gone immediately
		}
		return nil
	}

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	printCalls := 0
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "print" {
			printCalls++
			if printCalls == 1 {
				return "state = running\n\tpid = 100\n", nil
			}
			return "Could not find service", errors.New("exit status 3") // never comes back
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath(), restartGrace: time.Millisecond}
	assert.NewAborting(t).Error(b.Restart(), "Restart: got nil error, want an error — launchd never respawned the job")
}

// The service is installed but not currently running (e.g. it crashed and
// launchd is sitting out a throttle). Restart has nothing to signal, so it
// must ask launchd to start it rather than passively waiting.
func TestDarwinRestart_NotRunningKickstarts(t *testing.T) {
	c := assert.NewAborting(t)
	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	var sawKickstart bool
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "print":
			return "state = not running\n", nil // installed, no pid
		case "kickstart":
			sawKickstart = true
			return "", nil
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath(), restartGrace: 5 * time.Second}
	c.NoError(b.Restart(), "Restart")
	c.True(sawKickstart, "Restart did not kickstart a not-currently-running service")
}

// Restart on a service that was never installed must fail rather than
// kickstart or signal anything.
func TestDarwinRestart_NotInstalledIsAnError(t *testing.T) {
	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "print" {
			return "Could not find service", errors.New("exit status 3")
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	assert.NewAborting(t).Error(b.Restart(), "Restart: got nil error, want an error — the service was never installed")
}

// A reload that dies after its bootout leaves the plist on disk with no job in
// launchd. That is installed-but-unloaded, not "not installed": refresh must
// still act on it, and Restart must bootstrap it (kickstart needs a loaded job).
func TestDarwinRestart_UnloadedWithPlistOnDiskBootstraps(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	plistDir := filepath.Join(home, "Library", "LaunchAgents")
	c.Require().NoError(os.MkdirAll(plistDir, 0755))
	c.Require().NoError(os.WriteFile(filepath.Join(plistDir, launchdLabel+".plist"), []byte("<plist/>"), 0644))

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	var calls []string
	loaded := false
	runOSCmd = func(_ string, args ...string) (string, error) {
		calls = append(calls, args[0])
		switch args[0] {
		case "print":
			if !loaded {
				return "Could not find service", errors.New("exit status 113")
			}
			return "pid = 4242", nil
		case "bootout":
			return "Could not find service", errors.New("exit status 3")
		case "bootstrap":
			loaded = true
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	st, err := b.Status()
	c.Require().NoError(err, "Status")
	c.True(st.Installed, "plist on disk must count as installed")
	c.True(st.Unloaded, "no launchd job: Unloaded")
	c.False(st.Running, "Running")

	c.Require().NoError(b.Restart(), "Restart")
	c.True(loaded, "Restart must bootstrap the unloaded job")
	for _, call := range calls {
		c.False(call == "kickstart", "kickstart cannot start an unloaded job")
	}
}

// --- Uninstall tests ---

// Happy path: bootout succeeds, the poll confirms the job gone, and only
// then does Uninstall remove the plist and report success.
func TestDarwinUninstall_ConfirmsUnloadBeforeRemovingPlist(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	plistDir := filepath.Join(home, "Library", "LaunchAgents")
	c.Require().NoError(os.MkdirAll(plistDir, 0755))
	plistPath := filepath.Join(plistDir, launchdLabel+".plist")
	c.Require().NoError(os.WriteFile(plistPath, []byte("<plist/>"), 0644))

	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()

	var printCalls int
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "bootout":
			return "", nil // succeeds: the job was loaded
		case "print":
			printCalls++
			// Still loaded for the first two polls, gone on the third.
			if printCalls <= 2 {
				return "", nil
			}
			return "Could not find service", errors.New("exit status 3")
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	c.Require().NoError(b.Uninstall(), "Uninstall")
	c.GreaterOrEqual(3, printCalls, "expected Uninstall to poll until confirmed gone, got only")
	_, err := os.Stat(plistPath)
	c.True(os.IsNotExist(err), "expected the plist to be removed once unload was confirmed, stat err = %v", err)
}

// The fast path: bootout fails because the job was never loaded in the first
// place. Uninstall must not poll at all, and must still remove the plist (a
// stray plist with no loaded job is exactly the case Uninstall exists to clean
// up).
func TestDarwinUninstall_NeverLoadedSkipsPollAndRemovesPlist(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	plistDir := filepath.Join(home, "Library", "LaunchAgents")
	c.Require().NoError(os.MkdirAll(plistDir, 0755))
	plistPath := filepath.Join(plistDir, launchdLabel+".plist")
	c.Require().NoError(os.WriteFile(plistPath, []byte("<plist/>"), 0644))

	origSleep := sleepFn
	var sleeps int
	sleepFn = func(time.Duration) { sleeps++ }
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		if args[0] == "bootout" {
			return "Could not find service", errors.New("exit status 3")
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	c.Require().NoError(b.Uninstall(), "Uninstall")
	c.Eq(0, sleeps, "expected the never-loaded fast path to skip polling entirely, got")
	_, err := os.Stat(plistPath)
	c.True(os.IsNotExist(err), "expected the plist to be removed, stat err = %v", err)
}

// The regression this task exists to fix: bootout reports success (a job WAS
// loaded) but launchctl print never reports it gone, even after the legacy
// unload fallback. Uninstall must return a real error instead of silently
// reporting success while the process may still be running -- and it must
// NOT delete the plist in that case, since a stray process with no plist at
// all is strictly worse than one still nominally launchd-managed.
func TestDarwinUninstall_UnconfirmedUnloadIsAnErrorAndKeepsThePlist(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	plistDir := filepath.Join(home, "Library", "LaunchAgents")
	c.Require().NoError(os.MkdirAll(plistDir, 0755))
	plistPath := filepath.Join(plistDir, launchdLabel+".plist")
	c.Require().NoError(os.WriteFile(plistPath, []byte("<plist/>"), 0644))

	origSleep := sleepFn
	sleepFn = func(time.Duration) {}
	defer func() { sleepFn = origSleep }()

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) == 0 {
			return "", nil
		}
		switch args[0] {
		case "bootout":
			return "", nil // succeeds: a job WAS loaded
		case "unload":
			return "", nil // legacy fallback "succeeds" too, but print still lies below
		case "print":
			return "", nil // never reports gone, no matter how long we wait
		}
		return "", nil
	}

	b := &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath()}
	err := b.Uninstall()
	c.Require().Error(err, "Uninstall: got nil error, want a real error -- unload was never confirmed")
	_, statErr := os.Stat(plistPath)
	c.NoError(statErr, "expected the plist to survive an unconfirmed uninstall, stat err =")
}

func TestDarwinStopThenStart(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("HOME", t.TempDir())
	b := &darwinBackend{label: launchdLabel}
	plist, err := b.plistPath()
	c.NoError(err)
	c.NoError(os.MkdirAll(filepath.Dir(plist), 0755))
	c.NoError(os.WriteFile(plist, []byte("<plist/>"), 0644))
	orig, origSleep := runOSCmd, sleepFn
	defer func() { runOSCmd, sleepFn = orig, origSleep }()
	sleepFn = func(time.Duration) {}
	loaded, draining := true, false
	runOSCmd = func(_ string, args ...string) (string, error) {
		switch args[0] {
		case "bootout":
			if loaded {
				draining = true
				return "", nil
			}
		case "print":
			if draining {
				draining = false
				loaded = false
				return "state = exiting", nil
			}
			if loaded {
				return "pid = 4242", nil
			}
		case "bootstrap":
			c.EqDeep([]string{"bootstrap", b.domainTarget(), plist}, args)
			loaded = true
			return "", nil
		default:
			t.Fatalf("unexpected launchctl %v", args)
		}
		return "Could not find service", errors.New("exit status 113")
	}
	c.NoError(b.Stop())
	c.False(loaded, "stop returned before the job unloaded")
	c.NoError(b.Stop(), "already stopped")
	st, err := b.Status()
	c.NoError(err)
	c.True(st.Installed && st.Unloaded)
	c.NoError(b.Start())
	c.True(loaded, "start must bootstrap the retained plist")
}

func TestDarwinStopRequiresConfirmedUnload(t *testing.T) {
	orig, origSleep := runOSCmd, sleepFn
	defer func() { runOSCmd, sleepFn = orig, origSleep }()
	sleepFn = func(time.Duration) {}
	runOSCmd = func(_ string, args ...string) (string, error) { return "state = running", nil }
	b := &darwinBackend{label: launchdLabel}
	assert.NewAborting(t).Error(b.Stop(), "a job still registered with launchd is not stopped")
}
