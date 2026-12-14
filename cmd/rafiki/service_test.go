package main

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/paths"

	"github.com/multigres/testkit/assert"
)

// fakeServiceBackend records what it was asked to do, so the install seam can
// be exercised without touching launchd/systemd.
type fakeServiceBackend struct {
	installed serviceSpec
	restarted bool
	repointed string
	stopped   bool
	status    serviceStatus
	// onStop, when set, runs inside Stop so a test can observe what had
	// already happened when the service was stopped.
	onStop func()
}

func (f *fakeServiceBackend) Install(spec serviceSpec) error { f.installed = spec; return nil }
func (f *fakeServiceBackend) Uninstall() error               { return nil }
func (f *fakeServiceBackend) Start() error                   { return nil }
func (f *fakeServiceBackend) Stop() error {
	f.stopped = true
	if f.onStop != nil {
		f.onStop()
	}
	return nil
}
func (f *fakeServiceBackend) Restart() error                 { f.restarted = true; return nil }
func (f *fakeServiceBackend) Repoint(bin string) error       { f.repointed = bin; return nil }
func (f *fakeServiceBackend) Status() (serviceStatus, error) { return f.status, nil }
func (f *fakeServiceBackend) LogPath() string                { return "/tmp/fake-service.log" }

// stubServiceBackend replaces serviceBackendFor for the duration of a test.
func stubServiceBackend(t *testing.T, b serviceBackend) {
	t.Helper()
	orig := serviceBackendFor
	t.Cleanup(func() { serviceBackendFor = orig })
	serviceBackendFor = func() serviceBackend { return b }
}

// serviceEnvFixture isolates the profile and returns the fixture home dir plus
// the path service.env would occupy under it.
func serviceEnvFixture(t *testing.T) (home, envFile string) {
	t.Helper()
	home = t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	for _, name := range []string{paths.DaemonConfig, paths.EnvFile, paths.DB, paths.ProxyListen, paths.ProxyKinds, paths.URL, paths.DefaultModel, paths.Token, anthropicAPIKeyEnv, openrouterAPIKeyEnv} {
		t.Setenv(name, "")
	}
	return home, filepath.Join(home, "config", "rafiki", "service.env")
}

// A daemon binary the install can point its unit at without a real build.
func writeFakeDaemonBinary(t *testing.T, home string) string {
	t.Helper()
	bin := filepath.Join(home, "rafikid")
	if err := os.WriteFile(bin, []byte("fake"), 0755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// TestFindDaemonBinaryFromSibling verifies that a daemon binary sitting next to
// the specified "self" path is returned without falling through to PATH.
func TestFindDaemonBinaryFromSibling(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir()
	sibling := filepath.Join(dir, "rafikid")
	c.Require().NoError(os.WriteFile(sibling, []byte("fake"), 0755))

	got, err := findDaemonBinaryFrom(filepath.Join(dir, "rafiki"))
	c.Require().NoError(err, "expected sibling lookup to succeed")
	c.Eq(sibling, got, "got")
}

// TestFindDaemonBinaryNeverPicksTheClient is the regression test for the one
// way this rename could break silently.
//
// The client is `rafiki` and the daemon is `rafikid`, and `make install` puts
// both in the same directory. A sibling lookup for the wrong name therefore
// always succeeds — it finds the client — and `service install` writes a unit
// pointing the service at the CLI. Nothing fails until launchd or systemd
// actually starts it, long after the command that caused it returned 0.
func TestFindDaemonBinaryNeverPicksTheClient(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir()
	client := filepath.Join(dir, "rafiki")
	c.Require().NoError(os.WriteFile(client, []byte("fake client"), 0755))

	// Only the client exists. The lookup must not settle for it — it either
	// finds a real rafikid on PATH or fails.
	got, err := findDaemonBinaryFrom(client)
	c.Require().False(err == nil && got == client, "findDaemonBinaryFrom returned the client binary %q as the daemon", got)
	c.False(err == nil && filepath.Base(got) != "rafikid", "resolved daemon %q is not named rafikid", got)
}

// TestFindDaemonBinaryPrefersDaemonWhenBothPresent covers the layout `make
// install` actually produces: both binaries side by side in one directory.
// That is the arrangement nearly every real user ends up with, so it is the
// one the lookup most has to get right.
func TestFindDaemonBinaryPrefersDaemonWhenBothPresent(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir()
	client := filepath.Join(dir, "rafiki")
	daemon := filepath.Join(dir, "rafikid")
	for _, p := range []string{client, daemon} {
		c.Require().NoError(os.WriteFile(p, []byte("fake"), 0755))
	}

	got, err := findDaemonBinaryFrom(client)
	c.Require().NoError(err, "expected sibling lookup to succeed")
	c.Eq(daemon, got, "got")
}

// TestFindDaemonBinaryNoSibling verifies that when no sibling exists, the
// function either succeeds via PATH or returns a clear "not found" error.
func TestFindDaemonBinaryNoSibling(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir() // empty — no daemon binary here

	got, err := findDaemonBinaryFrom(filepath.Join(dir, "rafiki"))
	if err != nil {
		// Expected when the daemon is not on PATH.
		c.StrContains(err.Error(), "not found", "unexpected error message: %v", err)
		return
	}
	// If it succeeded (the daemon is on PATH), the result must be absolute.
	c.True(filepath.IsAbs(got), "expected absolute path, got %s", got)
}

// TestFindDaemonBinaryEmptySelf confirms that an empty self path falls
// through cleanly to PATH lookup rather than panicking.
func TestFindDaemonBinaryEmptySelf(t *testing.T) {
	_, err := findDaemonBinaryFrom("")
	// Either finds via PATH (nil error) or returns a useful error. Either is fine.
	assert.NewCollecting(t).False(err != nil && !strings.Contains(err.Error(), "not found"), "unexpected error: %v", err)
}

// TestBuildPathEnvContainsStandardPaths verifies standard directories are present.
func TestBuildPathEnvContainsStandardPaths(t *testing.T) {
	c := assert.NewCollecting(t)
	result := buildPathEnv()

	for _, want := range []string{"/usr/bin", "/bin"} {
		c.StrContains(result, want, "buildPathEnv() missing")
	}

	parts := strings.Split(result, ":")
	c.GreaterOrEqual(3, len(parts), "buildPathEnv() too few entries (%d): %q", len(parts), result)
}

// TestBuildPathEnvNoDuplicates verifies no directory appears twice.
func TestBuildPathEnvNoDuplicates(t *testing.T) {
	result := buildPathEnv()
	parts := strings.Split(result, ":")
	seen := make(map[string]bool)
	for _, p := range parts {
		assert.NewCollecting(t).False(seen[p], "buildPathEnv() has duplicate entry %q in %q", p, result)
		seen[p] = true
	}
}

// TestNewServiceBackend verifies the factory returns a non-nil backend with
// a valid log path.
func TestNewServiceBackend(t *testing.T) {
	c := assert.NewCollecting(t)
	b := newServiceBackend()
	c.Require().NotNil(b, "newServiceBackend() returned nil")

	lp := b.LogPath()
	c.NotEq("", lp, "LogPath() returned empty string")
	c.Eq("controller.log", filepath.Base(lp), "LogPath() base")
	c.True(filepath.IsAbs(lp), "LogPath() should be absolute, got %s", lp)
}

// ─── daemon environment capture ────────────────────────────────────────────────

func TestCaptureDaemonEnv_PicksDaemonScopedVars(t *testing.T) {
	got, _, _ := captureDaemonEnv([]string{
		"RAFIKI_SOCKET=/tmp/rafiki.sock",
		"RAFIKI_DEFAULT_MODEL=anthropic/opus-latest",
		"PATH=/usr/bin",
		"UNRELATED=x",
	})
	want := map[string]string{
		"RAFIKI_SOCKET": "/tmp/rafiki.sock",
	}
	assert.NewCollecting(t).True(maps.Equal(got, want), "got %v, want %v", got, want)
}

// RAFIKI_CHILD_ID must never be baked into the unit: the daemon sets it per
// child and `rafikid agent` uses it as the default --ref, so a service-wide
// value would collide every child onto one conversation.
func TestCaptureDaemonEnv_ExcludesChildID(t *testing.T) {
	unit, secret, _ := captureDaemonEnv([]string{"RAFIKI_CHILD_ID=c_123", "RAFIKI_DB=x"})
	if _, ok := unit["RAFIKI_CHILD_ID"]; ok {
		t.Error("RAFIKI_CHILD_ID was captured into the unit")
	}
	_, ok := secret["RAFIKI_CHILD_ID"]
	assert.NewCollecting(t).False(ok, "RAFIKI_CHILD_ID was captured into service.env")
}

// Credentials and tokens all take the same route.
func TestCaptureDaemonEnv_RoutesCredentialsToSecrets(t *testing.T) {
	c := assert.NewCollecting(t)
	unit, secret, _ := captureDaemonEnv([]string{
		"ANTHROPIC_API_KEY=sk-ant",
		"OPENROUTER_API_KEY=sk-or",
		"RAFIKI_TOKEN=client",
	})
	c.Empty(unit, "credentials reached the unit")
	for _, k := range []string{"ANTHROPIC_API_KEY", "OPENROUTER_API_KEY", "RAFIKI_TOKEN"} {
		_, ok := secret[k]
		c.True(ok, "%s was not routed to service.env", k)
	}
}

// The newline restriction is a unit-file limitation, not a general one:
// service.env quotes and escapes, so a secret carrying a newline is written
// rather than skipped.
func TestCaptureDaemonEnv_SecretsAreNotNewlineRestricted(t *testing.T) {
	c := assert.NewCollecting(t)
	_, secret, skipped := captureDaemonEnv([]string{"RAFIKI_TOKEN=token\n"})
	c.Empty(skipped, "skipped")
	c.NotEq("", secret[paths.Token], "a secret with a newline was dropped")
}

// RAFIKI_ENV_FILE is a path override for paths.ServiceEnvFile, not a secret,
// and must be in the unit: otherwise an operator with it exported gets
// secrets written to the custom path at install time while the daemon —
// which never sees the installing shell's environment — falls back to the
// default service.env and finds nothing there, with no warning at all.
func TestCaptureDaemonEnv_CapturesEnvFileOverrideIntoTheUnit(t *testing.T) {
	c := assert.NewCollecting(t)
	unit, secret, _ := captureDaemonEnv([]string{"RAFIKI_ENV_FILE=/custom/service.env"})
	c.Eq("/custom/service.env", unit[paths.EnvFile], "unit[%s] = %q, want the override path", paths.EnvFile, unit[paths.EnvFile])
	_, ok := secret[paths.EnvFile]
	c.False(ok, "RAFIKI_ENV_FILE was treated as a credential")
}

func TestCaptureDaemonEnv_SkipsEmpty(t *testing.T) {
	unit, secret, _ := captureDaemonEnv([]string{"RAFIKI_TOKEN=", "RAFIKI_SOCKET="})
	if len(secret) != 0 || len(unit) != 0 {
		t.Fatal("empty variables were captured")
	}
}

func TestSortedEnv_IsDeterministic(t *testing.T) {
	c := assert.NewCollecting(t)
	m := map[string]string{"RAFIKI_SOCKET": "/s", "RAFIKI_DB": "db", "RAFIKI_PI_BINARY": "/pi"}
	first := sortedEnv(m)
	for range 20 { // map iteration order varies per range; the output must not
		c.Require().EqDiff(first, sortedEnv(m), "sortedEnv is not deterministic across calls")
	}
	c.Eq("RAFIKI_DB", first[0].Key, "not sorted by key: %v", first)
}

// No unit file can carry a newline: systemd's Environment= is line-based, and
// carrying it only on launchd would give a service that installs on one
// platform and not the other. Such values must be skipped and reported, not
// written into a unit that then fails to parse.
func TestCaptureDaemonEnv_SkipsNewlineValues(t *testing.T) {
	c := assert.NewCollecting(t)
	captured, _, skipped := captureDaemonEnv([]string{
		"RAFIKI_DEFAULT_LABELS=a=1\nb=2",
		"RAFIKI_SOCKET=/tmp/rafiki.sock",
	})
	_, ok := captured["RAFIKI_DEFAULT_LABELS"]
	c.False(ok, "a newline-bearing value was written into the unit")
	c.Contains(skipped, "RAFIKI_DEFAULT_LABELS", "skipped")
	// Skipping one must not cost the others.
	c.Eq("/tmp/rafiki.sock", captured["RAFIKI_SOCKET"], "an unrelated variable was lost alongside the skipped one")
}

// `logs` prints and exits; `tail` is the one that follows. The default on
// --follow is the whole distinction, so it is worth pinning.
func TestServiceLogsPrintsAndExitsByDefault(t *testing.T) {
	c := assert.NewCollecting(t)
	f := newServiceLogsCmd().Flags().Lookup("follow")
	c.Require().NotNil(f, "--follow not registered on service logs")
	c.Eq("false", f.DefValue, "--follow default")
	c.Eq("f", f.Shorthand, "--follow shorthand = %q, want \"f\"", f.Shorthand)
}

func TestServiceTailIsRegistered(t *testing.T) {
	ck := assert.NewCollecting(t)
	var found bool
	for _, c := range newServiceCmd().Commands() {
		if c.Name() == "tail" {
			found = true
			ck.Nil(c.Flags().Lookup("follow"), "service tail should always follow, not carry a --follow flag")
		}
	}
	ck.True(found, "service tail not registered")
}

func TestInstallReport_ListsEachDestination(t *testing.T) {
	c := assert.NewCollecting(t)
	spec := serviceSpec{
		ExtraEnv:  map[string]string{"RAFIKI_SOCKET": "pi,claude"},
		SecretEnv: map[string]string{"OPENROUTER_API_KEY": "sk-or", "ANTHROPIC_API_KEY": "sk-ant"},
	}
	res := paths.MergeResult{
		Added:    []string{"ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"},
		Existing: []string{"RAFIKI_SAMPLE_SECRET"},
		Defined:  []string{"RAFIKI_SAMPLE_SECRET"},
	}

	out := installReport(spec, "/cfg/service.env", res, nil)

	for _, want := range []string{"RAFIKI_SOCKET", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY", "RAFIKI_SAMPLE_SECRET", "/cfg/service.env"} {
		c.StrContains(out, want, "report does not mention")
	}
	// The secret's VALUE must never be printed to a terminal or a scrollback.
	for _, secret := range []string{"sk-or", "sk-ant"} {
		c.NotStrContains(out, secret, "report leaked a secret value")
	}
}

// "Left alone" without this note quietly discards what the operator just
// exported, which is the confusing outcome this whole command exists to avoid.
func TestInstallReport_FlagsAConflictingValue(t *testing.T) {
	c := assert.NewCollecting(t)
	spec := serviceSpec{SecretEnv: map[string]string{"OPENROUTER_API_KEY": "sk-new"}}
	res := paths.MergeResult{Conflict: []string{"OPENROUTER_API_KEY"}, Defined: []string{"OPENROUTER_API_KEY"}}

	out := installReport(spec, "/cfg/service.env", res, nil)

	c.Require().StrContains(out, "OPENROUTER_API_KEY", "report does not mention the conflicting key:\n")
	c.StrContains(out, "differs", "report does not say the file's value differs from this shell's:\n")
}

// The missing-DSN warning is about the actual failure condition: no DSN
// anywhere. A DSN already in service.env is not a problem to warn about.
func TestInstallReport_NoDSNWarningWhenTheFileAlreadyHasOne(t *testing.T) {
	spec := serviceSpec{SecretEnv: map[string]string{}} // nothing in this shell
	res := paths.MergeResult{Defined: []string{paths.DB}}

	assert.NewCollecting(t).NotStrContains(installReport(spec, "/cfg/service.env", res, nil), "No database configured", "warned about a missing DSN that service.env already defines:\n")
}

func TestInstallReport_WarnsWhenNoDSNAnywhere(t *testing.T) {
	out := installReport(serviceSpec{SecretEnv: map[string]string{}}, "/cfg/service.env", paths.MergeResult{}, nil)
	assert.NewCollecting(t).StrContains(out, "No database configured", "no missing-DSN warning when neither the shell nor the file has one:\n")
}

// A service.env write failure must be loud but must not look like the install
// itself failed — by then the unit is written and the service is running.
func TestInstallReport_SurfacesAMergeError(t *testing.T) {
	c := assert.NewCollecting(t)
	spec := serviceSpec{SecretEnv: map[string]string{"OPENROUTER_API_KEY": "sk-or"}}
	out := installReport(spec, "/cfg/service.env", paths.MergeResult{}, errors.New("permission denied"))

	c.StrContains(out, "permission denied", "report does not surface the write error:\n")
	c.StrContains(out, "OPENROUTER_API_KEY", "report does not name what failed to reach the file:\n")
}

// MergeEnvFile categorizes into Added/Existing/Conflict BEFORE it ever attempts
// the write, so a write failure (permission denied, disk full, ...) only ever
// costs the keys in Added — Existing and Conflict were already correctly
// persisted from a prior run. The merge-error branch must not claim an
// already-persisted key "did NOT reach the daemon's environment": that is
// false, and it invites an operator to hand-edit a file that is already
// correct.
func TestInstallReport_MergeErrorOnlyNamesTheKeysThatFailed(t *testing.T) {
	c := assert.NewCollecting(t)
	spec := serviceSpec{SecretEnv: map[string]string{
		"OPENROUTER_API_KEY": "sk-or",
		"RAFIKI_TOKEN":       "tok",
	}}
	res := paths.MergeResult{Existing: []string{"RAFIKI_TOKEN"}, Added: []string{"OPENROUTER_API_KEY"}}

	out := installReport(spec, "/cfg/service.env", res, errors.New("disk full"))

	var failedLine string
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "These did NOT reach") {
			failedLine = line
		}
	}
	c.Require().NotEq("", failedLine, "no failed-keys line in report:\n%s", out)
	c.StrContains(failedLine, "OPENROUTER_API_KEY", "failed-keys line does not name the key that actually failed to write:\n")
	c.NotStrContains(failedLine, "RAFIKI_TOKEN", "failed-keys line wrongly claims an already-persisted key failed to reach the file:\n")
}

// The regression this test guards: b.Install bootstraps the launchd job (or
// runs `systemctl enable --now`), either of which spawns the daemon
// immediately, and the daemon reads service.env exactly once, at startup. If
// runServiceInstall merged secrets into service.env AFTER calling b.Install,
// a freshly installed daemon on a clean machine would read the file before
// this call ever wrote it and fail to start without a database. This stubs runOSCmd (the seam
// every backend's Install uses to actually start the daemon) and checks that
// by the time ANY such command runs, service.env already holds the secret.
func TestRunServiceInstall_WritesSecretsBeforeStartingTheDaemon(t *testing.T) {
	c := assert.NewAborting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	t.Setenv("RAFIKI_ENV_FILE", "")
	t.Setenv("RAFIKI_DB", "postgres://u:hunter2@localhost/rafiki")

	envFile := filepath.Join(home, "config", "rafiki", "service.env")

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	var sawSecretBeforeAnyOSCommand, sawBootstrap bool
	runOSCmd = func(_ string, args ...string) (string, error) {
		b, err := os.ReadFile(envFile)
		if err == nil && strings.Contains(string(b), "hunter2") {
			sawSecretBeforeAnyOSCommand = true
		}
		if len(args) > 0 {
			switch args[0] {
			case "bootstrap":
				sawBootstrap = true
			case "print":
				// On darwin, Install polls `launchctl print` after a
				// successful bootout to wait for the old job to drain
				// before bootstrapping. Report "gone" immediately so that
				// poll resolves on its first attempt instead of burning
				// the full ~2s cap in this test — the ordering this test
				// actually cares about is unaffected either way. Report
				// loaded again for the post-bootstrap verification print.
				if !sawBootstrap {
					return "Could not find service", errors.New("exit status 3")
				}
			}
		}
		return "", nil
	}

	daemonBin := filepath.Join(home, "rafikid")
	c.NoError(os.WriteFile(daemonBin, []byte("fake"), 0755))

	cmd := newServiceInstallCmd()
	c.NoError(cmd.Flags().Set("daemon-binary", daemonBin))
	c.NoError(cmd.Flags().Set("path-env", "/usr/bin"))

	c.NoError(runServiceInstall(cmd, nil), "runServiceInstall")
	if !sawSecretBeforeAnyOSCommand {
		t.Error("a daemon-starting OS command ran before service.env held the secret; " +
			"a freshly installed daemon would come up with no DSN")
	}
	if got, err := os.ReadFile(envFile); err != nil || !strings.Contains(string(got), "hunter2") {
		t.Fatalf("service.env does not hold the secret after install: %v, %q", err, got)
	}
}

// The regression this guards: on an Install failure, runServiceInstall used
// to return before installReport ever ran — discarding the record of a
// service.env write (or a chmod tightening) that had already happened on
// disk by the time the reload itself failed. The operator must still see
// that report, and must not see the success banner.
func TestRunServiceInstall_PrintsReportEvenWhenInstallFails(t *testing.T) {
	c := assert.NewCollecting(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	t.Setenv("RAFIKI_ENV_FILE", "")
	t.Setenv(openrouterAPIKeyEnv, "hunter2")

	orig := runOSCmd
	defer func() { runOSCmd = orig }()
	runOSCmd = func(_ string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "bootout" {
			// Fast path: skip any darwin unload poll, straight to a
			// failing bootstrap/load, so this test stays platform-neutral
			// and fast regardless of which backend runs it.
			return "Could not find service", errors.New("exit status 3")
		}
		return "boom", errors.New("exit status 1")
	}

	daemonBin := filepath.Join(home, "rafikid")
	c.Require().NoError(os.WriteFile(daemonBin, []byte("fake"), 0755))

	cmd := newServiceInstallCmd()
	c.Require().NoError(cmd.Flags().Set("daemon-binary", daemonBin))
	c.Require().NoError(cmd.Flags().Set("path-env", "/usr/bin"))

	r, w, err := os.Pipe()
	c.Require().NoError(err)
	origStdout := os.Stdout
	os.Stdout = w
	installErr := runServiceInstall(cmd, nil)
	w.Close()
	os.Stdout = origStdout
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	c.Require().Error(installErr, "runServiceInstall: got nil error, want a failure — every launchctl/systemctl call was stubbed to fail")
	c.StrContains(out, openrouterAPIKeyEnv, "installReport output did not reach the operator on the Install-failure path:\n")
	c.NotStrContains(out, "hunter2", "report leaked a secret VALUE, not just its name")
	c.NotStrContains(out, "rafiki service installed", "success banner printed despite Install failing")
}

// ─── installDaemonService (the setup-facing seam) ───────────────────────────────

// With shell capture off, only config path overrides reach the unit.
func TestInstallDaemonServiceWithoutShellEnvCapturesNothing(t *testing.T) {
	c := assert.NewCollecting(t)
	home, envFile := serviceEnvFixture(t)
	t.Setenv("RAFIKI_ENV_FILE", "")
	t.Setenv("RAFIKI_DB", "postgres://x")
	t.Setenv("RAFIKI_PROXY_LISTEN", "127.0.0.1:1")

	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)

	var out bytes.Buffer
	err := installDaemonService(daemonServiceOptions{
		DaemonBinary: writeFakeDaemonBinary(t, home),
		PathEnv:      "/usr/bin",
	}, &out)
	c.Require().NoError(err, "installDaemonService")

	c.EqDeep(map[string]string{"XDG_CONFIG_HOME": os.Getenv("XDG_CONFIG_HOME")}, fb.installed.ExtraEnv)
	c.Empty(fb.installed.SecretEnv, "SecretEnv captured from the shell despite CaptureShellEnv=false")
	if _, statErr := os.Stat(envFile); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("service.env was created with CaptureShellEnv=false: stat err = %v", statErr)
	}
}

func TestInstallDaemonServiceRecordsShellSettingsInTOML(t *testing.T) {
	c := assert.NewAborting(t)
	home, envFile := serviceEnvFixture(t)
	t.Setenv(paths.EnvFile, "")
	const tlsMarker = "tls-service-marker"
	t.Setenv("PGSSLPASSWORD", tlsMarker)
	want := map[string]string{
		paths.DB:           "postgres://u@localhost/rafiki",
		paths.ProxyListen:  "127.0.0.1:1",
		paths.ProxyKinds:   "claude,fundi",
		paths.URL:          "https://rafiki.example.test",
		paths.DefaultModel: "some/model",
	}
	for key, value := range want {
		t.Setenv(key, value)
	}
	const suppliedDB = "postgres://u:hunter2@localhost/rafiki"
	t.Setenv(paths.DB, suppliedDB)
	t.Setenv(paths.ProxyKinds, " claude , ,fundi,,, ")
	legacy := maps.Clone(want)
	legacy[paths.DB] = suppliedDB
	_, err := paths.SetEnvFile(envFile, legacy, "legacy settings")
	c.NoError(err)
	_, err = paths.SetEnvFile(envFile, map[string]string{"PGSSLPASSWORD": tlsMarker}, "TLS credential")
	c.NoError(err)
	c.NoError(os.Chmod(envFile, 0o644))

	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)
	var out bytes.Buffer
	c.NoError(installDaemonService(daemonServiceOptions{
		DaemonBinary: writeFakeDaemonBinary(t, home), CaptureShellEnv: true,
	}, &out))
	for key, value := range want {
		c.Eq(value, daemonConfigValues(t, key)[key])
		_, baked := fb.installed.ExtraEnv[key]
		c.False(baked, "%s appeared in the unit", key)
	}
	got, err := paths.ReadEnvFile(envFile)
	c.NoError(err)
	c.EqDeep(map[string]string{"PGPASSWORD": "hunter2", "PGSSLPASSWORD": tlsMarker}, got)
	_, baked := fb.installed.ExtraEnv["PGSSLPASSWORD"]
	c.False(baked)
	config, err := os.ReadFile(paths.DaemonConfigFile())
	c.NoError(err)
	c.NotStrContains(string(config), tlsMarker)
	c.NotStrContains(string(config), "hunter2")
	c.NotStrContains(out.String(), tlsMarker)
	fi, err := os.Stat(envFile)
	c.NoError(err)
	c.Eq(os.FileMode(0o600), fi.Mode().Perm())
	c.NotStrContains(out.String(), "hunter2")
	c.NotStrContains(out.String(), "No database configured")
}

// serviceEnvConfigOverride redirects only daemon TOML, leaving the client's
// pre-override config paths (profiles and install state) at the fixture root.
func serviceEnvConfigOverride(t *testing.T, key, envFile string) string {
	t.Helper()
	c := assert.NewAborting(t)
	t.Setenv(paths.EnvFile, envFile)
	value := filepath.Join(t.TempDir(), "override")
	target := value
	if key == "XDG_CONFIG_HOME" {
		home := t.TempDir()
		c.NoError(os.Symlink(os.Getenv(key), filepath.Join(home, ".config")))
		t.Setenv("HOME", home)
		target = filepath.Join(value, "rafiki", "rafikid.toml")
	}
	t.Setenv(key, "") // register restoration before unsetting the override
	c.NoError(os.Unsetenv(key))
	_, err := paths.SetEnvFile(envFile, map[string]string{key: value}, "test fixture")
	c.NoError(err)
	return target
}

func TestInstallDaemonServiceUsesServiceEnvDaemonConfigPath(t *testing.T) {
	for _, key := range []string{paths.DaemonConfig, "XDG_CONFIG_HOME"} {
		t.Run(key, func(t *testing.T) {
			c := assert.NewAborting(t)
			home, envFile := serviceEnvFixture(t)
			fallback := paths.DaemonConfigFile()
			const decoy = "# untouched default config\n"
			c.NoError(os.MkdirAll(filepath.Dir(fallback), 0o700))
			c.NoError(os.WriteFile(fallback, []byte(decoy), 0o600))
			target := serviceEnvConfigOverride(t, key, envFile)
			t.Setenv(paths.DB, "embedded")
			_, err := paths.SetEnvFile(envFile, map[string]string{paths.DB: "embedded", paths.Token: "test-secret"}, "test fixture")
			c.NoError(err)
			fb := &fakeServiceBackend{}
			stubServiceBackend(t, fb)
			var out bytes.Buffer
			c.NoError(installDaemonService(daemonServiceOptions{DaemonBinary: writeFakeDaemonBinary(t, home), CaptureShellEnv: true}, &out))
			values, err := readDaemonTOMLEnv(target, paths.DB)
			c.NoError(err)
			c.Eq("embedded", values[paths.DB])
			got, err := os.ReadFile(fallback)
			c.NoError(err)
			c.Eq(decoy, string(got))
			vars, err := paths.ReadEnvFile(envFile)
			c.NoError(err)
			_, remains := vars[paths.DB]
			c.False(remains, "legacy assignment retired only after writing the effective TOML")
			c.Eq("test-secret", vars[paths.Token])
			c.NotStrContains(out.String(), "test-secret")
			c.NotStrContains(out.String(), "No database configured")
			_, set := os.LookupEnv(key)
			c.False(set, "install must not apply the service override to itself")
		})
	}
}

func TestInstallDaemonServiceActiveEnvConflictDoesNotWrite(t *testing.T) {
	for _, tc := range []struct{ name, env, nameInError string }{
		{"different database", "RAFIKI_DB=postgres://u:old-secret@old/db\nPGPASSWORD=stored-secret\n", paths.DB},
		{"different inline password", "RAFIKI_DB=postgres://u:old-secret@new/db\n", paths.DB},
		{"different stored password", "RAFIKI_DB=postgres://u:shell-secret@new/db\nPGPASSWORD=stored-secret\n", "PGPASSWORD"},
		{"different stored password without legacy DSN", "PGPASSWORD=stored-secret\n", "PGPASSWORD"},
		{"empty active database", "RAFIKI_DB=\n", paths.DB},
		{"other captured setting", "RAFIKI_PROXY_LISTEN=:8035\n", paths.ProxyListen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			home, envFile := serviceEnvFixture(t)
			config := paths.DaemonConfigFile()
			const toml = "# existing daemon config\n"
			c.NoError(os.MkdirAll(filepath.Dir(config), 0o700))
			c.NoError(os.WriteFile(config, []byte(toml), 0o600))
			c.NoError(os.WriteFile(envFile, []byte(tc.env), 0o600))
			c.NoError(os.Chmod(envFile, 0o640))
			t.Setenv(paths.DB, "postgres://u:shell-secret@new/db")
			t.Setenv(paths.ProxyListen, ":8036")
			t.Setenv(paths.Token, "new-token-secret")
			oldUnit := serviceSpec{DaemonBinary: "/existing/rafikid"}
			fb := &fakeServiceBackend{installed: oldUnit}
			stubServiceBackend(t, fb)
			var out bytes.Buffer
			err := installDaemonService(daemonServiceOptions{DaemonBinary: writeFakeDaemonBinary(t, home), CaptureShellEnv: true}, &out)
			c.Error(err)
			c.StrContains(err.Error(), "active "+tc.nameInError+" conflicts")
			for _, secret := range []string{"shell-secret", "stored-secret", "old-secret", "new-token-secret"} {
				c.NotStrContains(err.Error()+out.String(), secret)
			}
			for path, want := range map[string]string{config: toml, envFile: tc.env} {
				got, err := os.ReadFile(path)
				c.NoError(err)
				c.Eq(want, string(got))
			}
			fi, err := os.Stat(envFile)
			c.NoError(err)
			c.Eq(os.FileMode(0o640), fi.Mode().Perm())
			c.EqDeep(oldUnit, fb.installed)
		})
	}
}

func TestInstallDaemonServiceConflictDoesNotWrite(t *testing.T) {
	for _, tc := range []struct{ env, existing, shell, key, a, b string }{
		{paths.DefaultModel, "old/model", "new/model", "proxy.default_model", "old/model", "new/model"},
		{paths.DB, "postgres://u@old/db", "postgres://u:hunter2@new/db", "database.dsn", "postgres://u@old/db", "postgres://u@new/db"},
		{paths.DB, "host=old user=u dbname=db", "host=new password='hunter2' user=u dbname=db", "database.dsn", "host=old user=u dbname=db", "host=new user=u dbname=db"},
		{paths.DB, "embedded", "postgres://u:hunter2@new/db", "database.mode", "embedded", "external"},
		{paths.DB, "postgres://u@old/db", "embedded", "database.mode", "external", "embedded"},
	} {
		t.Run(tc.env, func(t *testing.T) {
			c := assert.NewAborting(t)
			home, envFile := serviceEnvFixture(t)
			if tc.env == paths.DB {
				c.NoError(setDaemonDB(tc.existing))
			} else {
				c.NoError(setDaemonSetting(tc.env, tc.existing))
			}
			t.Setenv(tc.env, tc.shell)
			t.Setenv(paths.ProxyListen, ":8036")
			fb := &fakeServiceBackend{}
			stubServiceBackend(t, fb)
			err := installDaemonService(daemonServiceOptions{
				DaemonBinary: writeFakeDaemonBinary(t, home), CaptureShellEnv: true,
			}, io.Discard)
			c.Error(err)
			for _, part := range []string{tc.key, tc.a, tc.b, "edit rafikid.toml", "unset " + tc.env} {
				c.StrContains(err.Error(), part)
			}
			c.NotStrContains(err.Error(), "hunter2")
			c.Eq("", fb.installed.DaemonBinary, "the service backend ran despite conflict")
			c.Eq("", daemonConfigValues(t, paths.ProxyListen)[paths.ProxyListen])
			_, statErr := os.Stat(envFile)
			c.True(errors.Is(statErr, fs.ErrNotExist))
		})
	}
}

// RAFIKI_ENV_FILE is a path override, not a credential, and stays in the unit
// even without shell capture so the daemon can open the same service.env.
func TestInstallDaemonServiceKeepsEnvFileOverride(t *testing.T) {
	c := assert.NewCollecting(t)
	home, _ := serviceEnvFixture(t)
	t.Setenv("RAFIKI_ENV_FILE", "/custom/service.env")

	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)

	var out bytes.Buffer
	err := installDaemonService(daemonServiceOptions{
		DaemonBinary: writeFakeDaemonBinary(t, home),
		PathEnv:      "/usr/bin",
	}, &out)
	c.Require().NoError(err, "installDaemonService")

	c.Eq("/custom/service.env", fb.installed.ExtraEnv[paths.EnvFile], "RAFIKI_ENV_FILE override did not reach the unit")
}

// The `pi` child kind is retired, so buildPathEnv must not warn about it — this
// warning was the first thing a tester saw on install.
func TestBuildPathEnvNoPiWarning(t *testing.T) {
	c := assert.NewCollecting(t)
	t.Setenv("PATH", "") // nothing on PATH, so any lookup fails silently

	r, w, err := os.Pipe()
	c.Require().NoError(err)
	orig := os.Stderr
	os.Stderr = w
	buildPathEnv()
	w.Close()
	os.Stderr = orig

	var buf bytes.Buffer
	_, copyErr := io.Copy(&buf, r)
	c.Require().NoError(copyErr)
	c.NotStrContains(buf.String(), "pi", "buildPathEnv still warns about the retired `pi` kind:\n%s", buf.String())
}

// Legacy service.env can still supply RAFIKI_DB without shell capture.
func TestInstallDaemonServiceNoWarningWhenEnvFileHasDSN(t *testing.T) {
	c := assert.NewCollecting(t)
	home, envFile := serviceEnvFixture(t)
	t.Setenv("RAFIKI_ENV_FILE", "")
	t.Setenv("RAFIKI_DB", "")
	c.Require().NoError(os.MkdirAll(filepath.Dir(envFile), 0o700))
	c.Require().NoError(os.WriteFile(envFile, []byte("RAFIKI_DB=postgres://u@h/db\n"), 0o600))

	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)

	var out bytes.Buffer
	err := installDaemonService(daemonServiceOptions{
		DaemonBinary: writeFakeDaemonBinary(t, home),
		PathEnv:      "/usr/bin",
	}, &out)
	c.Require().NoError(err, "installDaemonService")
	c.NotStrContains(out.String(), "No database configured", "warned about a DSN that service.env already defines:\n%s", out.String())
}

// The other half: when neither the shell nor service.env has the DSN, the
// warning must still appear.
func TestInstallDaemonServiceWarnsWhenNoDSNAnywhere(t *testing.T) {
	c := assert.NewCollecting(t)
	home, _ := serviceEnvFixture(t)
	t.Setenv("RAFIKI_ENV_FILE", "")
	t.Setenv("RAFIKI_DB", "")

	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)

	var out bytes.Buffer
	err := installDaemonService(daemonServiceOptions{
		DaemonBinary: writeFakeDaemonBinary(t, home),
		PathEnv:      "/usr/bin",
	}, &out)
	c.Require().NoError(err, "installDaemonService")
	c.StrContains(out.String(), "No database configured", "no missing-DSN warning when neither the shell nor the file has it:\n%s", out.String())
}

// ─── setup-facing service helpers ──────────────────────────────────────────────

func TestRestartDaemonServiceDelegates(t *testing.T) {
	c := assert.NewCollecting(t)
	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)

	c.Require().NoError(restartDaemonService(), "restartDaemonService")
	c.True(fb.restarted, "restartDaemonService did not call the backend's Restart")
}

func TestDaemonServiceStatusReportsStatus(t *testing.T) {
	c := assert.NewCollecting(t)
	fb := &fakeServiceBackend{status: serviceStatus{Installed: true, Binary: "/x/rafikid"}}
	stubServiceBackend(t, fb)

	got, err := daemonServiceStatus()
	c.Require().NoError(err, "daemonServiceStatus")
	c.True(got.Installed, "daemonServiceStatus did not surface Installed")
	c.Eq("/x/rafikid", got.Binary)
}

func TestPlistProgramReadsProgramArguments(t *testing.T) {
	c := assert.NewCollecting(t)
	plist := "<dict>\n\t<key>Label</key>\n\t<string>x</string>\n\t<key>ProgramArguments</key>\n\t<array>\n" +
		"\t\t<string>/Users/a&amp;b/bin/rafikid</string>\n\t\t<string>--flag</string>\n\t</array>\n</dict>"
	c.Eq("/Users/a&b/bin/rafikid", plistProgram([]byte(plist)))
	c.Eq("", plistProgram([]byte("<plist/>")))
}

func TestUnitExecStartReadsExecStart(t *testing.T) {
	c := assert.NewCollecting(t)
	unit := "[Service]\nExecStart=/opt/rafikid --flag \"x y\"\nRestart=on-failure\n"
	c.Eq("/opt/rafikid", unitExecStart([]byte(unit)))
	c.Eq("", unitExecStart([]byte("[Service]\n")))
}

func TestSameBinaryFollowsSymlinks(t *testing.T) {
	c := assert.NewCollecting(t)
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	link := filepath.Join(dir, "link")
	c.Require().NoError(os.WriteFile(real, []byte("x"), 0o755))
	c.Require().NoError(os.Symlink(real, link))
	c.True(sameBinary(link, real), "a symlink and its target are the same binary")
	c.False(sameBinary(filepath.Join(dir, "gone"), real), "a missing path is a different binary")
}

func TestReplacePlistProgramKeepsTheRest(t *testing.T) {
	c := assert.NewCollecting(t)
	plist := "<dict>\n\t<key>ProgramArguments</key>\n\t<array>\n\t\t<string>/old/rafiki</string>\n" +
		"\t\t<string>executor</string>\n\t</array>\n\t<key>Label</key>\n\t<string>/old/rafiki</string>\n</dict>"
	got, ok := replacePlistProgram([]byte(plist), "/new & dir/rafiki")
	c.True(ok, "program not found")
	c.Eq("/new & dir/rafiki", plistProgram(got))
	c.StrContains(string(got), "<string>executor</string>")
	c.StrContains(string(got), "<key>Label</key>\n\t<string>/old/rafiki</string>")
	_, ok = replacePlistProgram([]byte("<plist/>"), "/x")
	c.False(ok, "a plist with no program must not be rewritten")
}

func TestReplaceUnitExecStartKeepsArguments(t *testing.T) {
	c := assert.NewCollecting(t)
	unit := "[Service]\nExecStart=/old/rafiki executor serve --root \"/a b\"\nRestart=on-failure\n"
	got, ok := replaceUnitExecStart([]byte(unit), "/new/rafiki")
	c.True(ok, "ExecStart not found")
	c.Eq("[Service]\nExecStart=/new/rafiki executor serve --root \"/a b\"\nRestart=on-failure\n", string(got))
	_, ok = replaceUnitExecStart([]byte("[Service]\n"), "/x")
	c.False(ok, "a unit with no ExecStart must not be rewritten")
}

func TestInstallDaemonServiceBatchRefusalIsAtomic(t *testing.T) {
	c := assert.NewAborting(t)
	home, envFile := serviceEnvFixture(t)
	config := paths.DaemonConfigFile()
	const toml = "[proxy]\n'default_model' = 'some/model'\n"
	c.NoError(os.MkdirAll(filepath.Dir(config), 0o700))
	c.NoError(os.WriteFile(config, []byte(toml), 0o600))
	const env = "RAFIKI_DB=postgres://u:synthetic@new/db\n"
	c.NoError(os.WriteFile(envFile, []byte(env), 0o600))
	t.Setenv(paths.DB, "postgres://u:synthetic@new/db")
	t.Setenv(paths.ProxyListen, ":8081")
	t.Setenv(paths.DefaultModel, "some/model")
	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)
	err := installDaemonService(daemonServiceOptions{DaemonBinary: writeFakeDaemonBinary(t, home), CaptureShellEnv: true}, io.Discard)
	c.Error(err)
	c.StrContains(err.Error(), "proxy.default_model is not a single bare key assignment")
	body, err := os.ReadFile(config)
	c.NoError(err)
	c.Eq(toml, string(body))
	body, err = os.ReadFile(envFile)
	c.NoError(err)
	c.Eq(env, string(body))
	c.Eq("", fb.installed.DaemonBinary)
}

func TestBuildServiceSpecCarriesConfigPathsAndRejectsNewlines(t *testing.T) {
	c := assert.NewAborting(t)
	home, _ := serviceEnvFixture(t)
	opts := daemonServiceOptions{DaemonBinary: writeFakeDaemonBinary(t, home), PathEnv: "/usr/bin"}
	for _, name := range []string{paths.EnvFile, paths.DaemonConfig, "XDG_CONFIG_HOME"} {
		t.Setenv(name, filepath.Join(home, name))
	}
	for _, capture := range []bool{false, true} {
		opts.CaptureShellEnv = capture
		spec, err := buildServiceSpec(opts)
		c.NoError(err)
		for _, name := range []string{paths.EnvFile, paths.DaemonConfig, "XDG_CONFIG_HOME"} {
			c.Eq(os.Getenv(name), spec.ExtraEnv[name])
		}
		for _, name := range []string{paths.EnvFile, paths.DaemonConfig, "XDG_CONFIG_HOME"} {
			old := os.Getenv(name)
			t.Setenv(name, "secret-looking\npath")
			_, err := buildServiceSpec(opts)
			c.Error(err)
			c.StrContains(err.Error(), name+" contains a newline")
			c.NotStrContains(err.Error(), "secret-looking")
			t.Setenv(name, old)
		}
	}
}

func TestInstallReportWarnsWhenDatabaseConfigCannotBeRead(t *testing.T) {
	c := assert.NewAborting(t)
	_, envFile := serviceEnvFixture(t)
	config := paths.DaemonConfigFile()
	c.NoError(os.MkdirAll(envFile, 0o700)) // cannot read a directory as an env file
	c.NoError(os.WriteFile(config, []byte("[database]\nmode = 'not-a-mode'\n"), 0o600))
	report := installReport(serviceSpec{}, envFile, paths.MergeResult{}, nil)
	c.StrContains(report, "Warning: could not read "+envFile)
	c.NotStrContains(report, "No database configured")
	// Once service.env is readable, the TOML path can be checked.
	c.NoError(os.Remove(envFile))
	report = installReport(serviceSpec{}, envFile, paths.MergeResult{}, nil)
	c.StrContains(report, "Warning: could not read "+config)
	c.NotStrContains(report, "No database configured")
}

func TestInstallDaemonServiceRefusesProxyURLUserinfo(t *testing.T) {
	c := assert.NewAborting(t)
	home, _ := serviceEnvFixture(t)
	t.Setenv(paths.URL, "https://hidden-user:hidden-password@proxy.example")
	t.Setenv(paths.DB, "embedded")
	fb := &fakeServiceBackend{}
	stubServiceBackend(t, fb)
	err := installDaemonService(daemonServiceOptions{DaemonBinary: writeFakeDaemonBinary(t, home), CaptureShellEnv: true}, io.Discard)
	c.Error(err)
	c.StrContains(err.Error(), "remove userinfo")
	c.NotStrContains(err.Error(), "hidden-user")
	c.NotStrContains(err.Error(), "hidden-password")
	c.Eq("", fb.installed.DaemonBinary)
	_, err = os.Stat(paths.DaemonConfigFile())
	c.True(errors.Is(err, fs.ErrNotExist))
}
