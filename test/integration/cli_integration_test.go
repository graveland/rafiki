package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/profile"

	"github.com/multigres/testkit/assert"
)

// writeCliProfile writes a minimal profiles.toml + current-profile pointer
// naming a single local profile "it" at socketPath, under configDir's own
// "rafiki" leaf — pkg/paths.ConfigDir() is $XDG_CONFIG_HOME/rafiki, not
// $XDG_CONFIG_HOME itself, and profile.ProfilesFile()/PointerFile() resolve
// through it. This is how these tests aim the real CLI binary at a scratch
// daemon now that --socket is gone (client dialing is entirely profile-driven
// — see pkg/profile and cmd/rafiki's newConnectEndpoint).
func writeCliProfile(t *testing.T, configDir, socketPath string) {
	t.Helper()
	c := assert.NewAborting(t)
	dir := filepath.Join(configDir, "rafiki")
	c.NoError(os.MkdirAll(dir, 0o700), "mkdir %s", dir)
	manifest := fmt.Sprintf("[profile.it]\nsocket = %q\n", socketPath)
	c.NoError(os.WriteFile(filepath.Join(dir, "profiles.toml"), []byte(manifest), 0o600), "write profiles.toml")
	c.NoError(os.WriteFile(filepath.Join(dir, "current-profile"), []byte("it\n"), 0o600), "write current-profile")
}

// cliCmd builds a rafiki invocation with private per-call state and a
// scratch profile targeting d's socket (or a private bootstrap profile if nil).
func cliCmd(t *testing.T, d *daemon, args ...string) *exec.Cmd {
	t.Helper()
	return cliCmdIn(t, d, "", args...)
}

// cliCmdIn is cliCmd with a caller-supplied config dir: for the tests that
// need SEVERAL invocations to share one profile directory — a token file
// written by `rafiki user create` has to survive to the preset/create
// invocations that must run as that user. An empty dir gets a fresh temp dir,
// exactly like cliCmd.
func cliCmdIn(t *testing.T, d *daemon, configDir string, args ...string) *exec.Cmd {
	t.Helper()
	return cliCmdContextIn(context.Background(), t, d, configDir, args...)
}

func cliCmdContextIn(ctx context.Context, t *testing.T, d *daemon, configDir string, args ...string) *exec.Cmd {
	t.Helper()
	if slices.Contains(args, "executor") && slices.Contains(args, "serve") {
		t.Fatal("executor serve must be started by newTestExecutorCommand")
	}
	scratch := t.TempDir()
	if configDir == "" {
		configDir = filepath.Join(scratch, "config")
	}
	if d != nil {
		writeCliProfile(t, configDir, d.socketPath)
	}
	cmd := exec.CommandContext(ctx, cliBinary(), args...)
	// A setup/migrate descendant can retain stdout/stderr after the CLI
	// exits or is killed. Bound the wait for those pipes to close as well.
	cmd.WaitDelay = 2 * time.Second
	// Even if create loses --no-local-executor, its in-process executor
	// must not see operator state. Only explicit test profiles are shared.
	cmd.Env = append(os.Environ(),
		"RAFIKI_URL=", "RAFIKI_TOKEN=", "RAFIKI_SOCKET=",
		"RAFIKI_DEFAULT_MODEL=", "RAFIKI_DEFAULT_PRESET=", "RAFIKI_DEFAULT_LABELS=",
		// RAFIKI_PROFILE is live, not retired, but blanking it matters just as
		// much: an ambient RAFIKI_PROFILE naming a profile that doesn't exist
		// in the scratch manifest above would make mustProfile fail (and, for
		// any RunE path that calls it, os.Exit(2) — killing this whole
		// subprocess rather than just this one command).
		"RAFIKI_PROFILE=",
	)
	cmd.Env = append(cmd.Env, testProcessRoots(scratch, configDir)...)
	if err := checkCLIProcessRoots(scratch, configDir, cmd.Environ()); err != nil {
		t.Fatal(err)
	}
	return cmd
}

// checkCLIProcessRoots checks the effective environment before returning a
// launchable command. A caller-supplied test profile directory is the only
// root allowed outside the fresh scratch. Callers that customize Env must
// preserve this isolation (or supply their own private roots).
func checkCLIProcessRoots(scratch, configDir string, env []string) error {
	values := testProcessEnvValues(env)
	if !filepath.IsAbs(configDir) || filepath.Clean(configDir) != configDir || values["XDG_CONFIG_HOME"] != configDir {
		return fmt.Errorf("unsafe CLI fixture XDG_CONFIG_HOME: want the absolute test profile directory")
	}
	inside := func(path string) bool {
		rel, err := filepath.Rel(scratch, path)
		return err == nil && filepath.IsAbs(path) && filepath.Clean(path) == path && filepath.IsLocal(rel)
	}
	for _, key := range []string{"HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "XDG_CACHE_HOME", "TMPDIR"} {
		if !inside(values[key]) {
			return fmt.Errorf("unsafe CLI fixture %s: outside per-call scratch", key)
		}
	}
	if !inside(paths.DefaultDataDirForEnv(func(key string) string { return values[key] })) {
		return fmt.Errorf("unsafe CLI fixture: resolved data directory outside per-call scratch")
	}
	return nil
}

// No command is started, even though the constructed argv deliberately lacks
// --no-local-executor. Resolve the fixture profiles in-process without dialing.
func TestCLIAndSDKProcessRootIsolation(t *testing.T) {
	outside := t.TempDir()
	for _, key := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "XDG_CACHE_HOME", "TMPDIR"} {
		t.Setenv(key, outside)
	}
	shared := t.TempDir()
	bin := t.TempDir()
	wantPATH := os.Getenv("PATH")
	for _, key := range []string{paths.ExecutorEnvFileEnv, paths.ExecutorOverridesFileEnv} {
		t.Setenv(key, filepath.Join(outside, "host.env"))
	}
	d := &daemon{socketPath: filepath.Join(shared, "test-daemon.sock")}
	bootstrap := cliCmd(t, nil, "create", "would-start-local-executor")
	profileCLI := cliCmdIn(t, d, shared, "create", "would-start-local-executor")
	sdk := &exec.Cmd{Env: sdkDriverEnv(t, shared, bin)}
	sdkBootstrap := &exec.Cmd{Env: sdkDriverEnv(t, "", "")}
	seen := make(map[string]bool)
	for _, tc := range []struct {
		name   string
		cmd    *exec.Cmd
		shared bool
		path   string
	}{
		{"CLI bootstrap", bootstrap, false, wantPATH},
		{"CLI shared profile", profileCLI, true, wantPATH},
		{"SDK shared profile", sdk, true, bin + string(os.PathListSeparator) + wantPATH},
		{"SDK bootstrap", sdkBootstrap, false, wantPATH},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			values := testProcessEnvValues(tc.cmd.Environ())
			home := values["HOME"]
			ck.True(filepath.IsAbs(home) && home != outside && !seen[home], "expected unique fixture HOME, got %q", home)
			seen[home] = true
			config, socket := filepath.Join(home, "config"), filepath.Join(home, "run", "rafiki", "controller.sock")
			if tc.shared {
				config, socket = shared, d.socketPath
			}
			for key, want := range map[string]string{
				"XDG_CONFIG_HOME": config, "XDG_DATA_HOME": filepath.Join(home, "data"),
				"XDG_STATE_HOME": filepath.Join(home, "state"), "XDG_RUNTIME_DIR": filepath.Join(home, "run"),
				"XDG_CACHE_HOME": home, "TMPDIR": home, "PATH": tc.path,
				paths.ExecutorEnvFileEnv:       filepath.Join(home, "unused-executor.env"),
				paths.ExecutorOverridesFileEnv: filepath.Join(home, "unused-executor-overrides.env"),
			} {
				ck.Eq(want, values[key], "%s", key)
				if key != "PATH" {
					t.Setenv(key, values[key])
				}
			}
			t.Setenv("HOME", home)
			dataDir := paths.DefaultDataDirForEnv(func(key string) string { return values[key] })
			ck.Eq(filepath.Join(home, "data", "rafiki"), dataDir)
			resolved, err := profile.Resolve(profile.Selection{})
			ck.NoError(err)
			ck.Eq(socket, resolved.Socket)
		})
	}
}

func TestCLIContextBoundsInheritedOutput(t *testing.T) {
	ck := assert.NewAborting(t)
	read, hold, err := os.Pipe()
	ck.NoError(err)
	defer read.Close()
	defer hold.Close()

	// The descendant inherits the captured output and cannot exit until we
	// close fd 3's writer. The shell itself exits normally. A context deadline
	// alone cannot make CombinedOutput return once the shell has exited.
	cmd := cliCmdContextIn(t.Context(), t, nil, "")
	cmd.Path = "/bin/sh"
	cmd.Args = []string{"sh", "-c", `(read -r _ <&3 || :) & printf 'parent exiting\n'`}
	cmd.Env = []string{}
	cmd.ExtraFiles = []*os.File{read}
	type outcome struct {
		out []byte
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		out, err := cmd.CombinedOutput()
		done <- outcome{out, err}
	}()
	select {
	case result := <-done:
		ck.ErrorIs(result.err, exec.ErrWaitDelay)
		ck.Eq("parent exiting\n", string(result.out))
	case <-time.After(15 * time.Second):
		// Unblock the helper and join it even if WaitDelay was removed.
		_ = hold.Close()
		result := <-done
		t.Fatalf("CombinedOutput waited for the descendant to release the pipe: %v; output: %q", result.err, result.out)
	}
}

// subprocessEnv is the ambient environment with common fixture overrides.
// Use newTestExecutorCommand, not this function, for executor subprocesses.
// It blanks the executor sync variables
// for the same reason cliCmd blanks the retired client ones: the developer's
// shell is not hermetic. In particular RAFIKI_EXECUTOR_PYMODULE_GIT_SYNC is a
// retired spelling that serve now REFUSES at startup, so a subprocess
// inheriting it would exit before enrolling and every executor test would fail
// with "never enrolled". An ambient RAFIKI_PROFILE is blanked for the same
// reason: a developer's own profile name must not reach a test's subprocess.
func subprocessEnv(extra ...string) []string {
	return append(append(os.Environ(),
		"RAFIKI_EXECUTOR_PYMODULE_GIT_SYNC=",
		"RAFIKI_EXECUTOR_REPO_SYNC=",
		"RAFIKI_PROFILE=",
	), extra...)
}

// TestCLI_Version verifies `rafiki version` reports BOTH halves: the client's
// own build and the daemon's, fetched over the control plane. TestMain builds
// both binaries from the same tree with plain `go build` (no ldflags), so both
// read the same VCS stamp — and equality is exactly the check the verb exists
// for: a client/daemon build mismatch shows up as differing lines here.
func TestCLI_Version(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	out, err := cliCmd(t, d, "version").CombinedOutput()
	c.NoError(err, "version failed: %v\noutput: %s", err, out)

	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	c.Eq(2, len(lines), "version printed %d lines, want client+server: %s", len(lines), out)
	client, ok := strings.CutPrefix(lines[0], "client: ")
	c.Require().True(ok, "first line is not \"client: <ver>\": %s", out)
	server, ok := strings.CutPrefix(lines[1], "server: ")
	c.Require().True(ok, "second line is not \"server: <ver>\": %s", out)
	c.NotEq("", client, "client version is empty: %s", out)
	c.Eq(client, server, "client and server versions differ, but both binaries were built from the same tree")
}

// TestCLI_Status verifies that `rafiki status` returns a JSON object containing
// a "version" field.
func TestCLI_Status(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	cmd := cliCmd(t, d, "--output", "json", "status")
	out, err := cmd.CombinedOutput()
	c.NoError(err, "status failed: %v\noutput: %s", err, out)
	c.StrContains(string(out), `"version"`, "status output missing version field: %s", out)
}

// TestCLI_CreateListKillForget exercises the core child lifecycle via the CLI:
// create --detached → list (child present) → stop → poll for exited (still
// listed) → close (gone). `stop` no longer auto-closes on a clean exit — that
// composition moved to `close` — so the two steps are asserted separately.
func TestCLI_CreateListKillForget(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	// create --detached
	var createStderr bytes.Buffer
	createCmd := cliCmd(t, d,
		"--output", "json",
		"create", "smoke",
		"--cwd", "/tmp",
		"--no-session",
		"--model", "anthropic/claude-sonnet-4-5",
		"--no-extensions",
		"--no-local-executor",
		"--detached",
	)
	createCmd.Stderr = &createStderr
	out, err := createCmd.Output() // stdout only
	c.NoError(err, "create --detached failed: %v\nstderr: %s", err, createStderr.String())

	var spawnResp struct {
		ChildID string `json:"childId"`
	}
	if err := json.Unmarshal(out, &spawnResp); err != nil {
		t.Fatalf("decode create response: %v\n%s", err, out)
	}
	childID := spawnResp.ChildID
	c.NotEq("", childID, "create --detached returned empty childId; output: %s", out)

	// list — child should be present
	listCmd := cliCmd(t, d, "--output", "json", "list")
	out, err = listCmd.CombinedOutput()
	c.NoError(err, "list failed: %v\n%s", err, out)
	c.StrContains(string(out), childID, "list missing childId %s: %s", childID, out)

	// stop
	stopCmd := cliCmd(t, d, "stop", "smoke")
	out, err = stopCmd.CombinedOutput()
	c.NoError(err, "stop failed: %v\n%s", err, out)

	// poll until status=exited (up to 5 seconds). `get` renders indented
	// protojson, so the needle carries the space after the colon.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		getCmd := cliCmd(t, d, "--output", "json", "get", "smoke")
		out, _ = getCmd.CombinedOutput()
		if strings.Contains(string(out), `"status": "exited"`) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// `rafiki stop` no longer closes: `smoke` must still be listed, exited.
	// These gets ask for JSON explicitly, which renders indented — hence the space.
	getCmd := cliCmd(t, d, "--output", "json", "get", "smoke")
	out, err = getCmd.CombinedOutput()
	c.False(err != nil || !strings.Contains(string(out), `"status": "exited"`), "expected smoke to still be listed as exited after stop; get output: %s (err=%v)", out, err)

	// close finalizes it.
	closeCmd := cliCmd(t, d, "close", "smoke")
	out, err = closeCmd.CombinedOutput()
	c.NoError(err, "close failed: %v\n%s", err, out)
	getCmd = cliCmd(t, d, "get", "smoke")
	out, _ = getCmd.CombinedOutput()
	c.StrContains(string(out), "no child matches", "expected child to be gone after close; get output: %s", out)

	// close on a LIVE child: stop-first-then-close in one verb. Whatever state
	// the child is in by the time close's stop lands (spawning or streaming),
	// the close must end with the child gone.
	liveCreate := cliCmd(t, d,
		"--output", "json",
		"create", "smoke-live",
		"--cwd", "/tmp",
		"--no-session",
		"--no-extensions",
		"--model", "anthropic/claude-sonnet-4-5",
		"--no-local-executor",
		"--detached",
	)
	if _, err := liveCreate.Output(); err != nil {
		t.Fatalf("create smoke-live failed: %v", err)
	}
	closeLive := cliCmd(t, d, "close", "smoke-live")
	if out, err = closeLive.CombinedOutput(); err != nil {
		t.Fatalf("close of a live child failed: %v\n%s", err, out)
	}
	getLive := cliCmd(t, d, "get", "smoke-live")
	out, _ = getLive.CombinedOutput()
	c.StrContains(string(out), "no child matches", "expected live child to be gone after close; get output: %s", out)
}

// MANUAL SMOKE PROCEDURE (not run in CI):
//
//	# Boot daemon
//	./bin/rafikid &
//	sleep 1
//
//	# Spawn a child interactively (attaches a TUI)
//	./bin/rafiki create demo --cwd /tmp --no-extensions \
//	    --model anthropic/claude-haiku-4-5
//
//	# In the TUI:
//	- Verify the pi welcome screen renders
//	- Type "Say hello" and press Enter
//	- Verify the assistant streams a response
//	- Press Ctrl+D to detach
//
//	# In another shell, verify the child is still alive:
//	./bin/rafiki list
//	# status should be "idle" (the agent finished its turn)
//
//	# Reattach
//	./bin/rafiki attach demo
//	# Verify the TUI re-renders the conversation history
//
//	# Quit with native semantics
//	./bin/rafiki attach demo --kill-on-exit
//	# Press Ctrl+D
//	./bin/rafiki list
//	# demo should now be "exited"
//
//	./bin/rafiki forget demo

// TestCLI_CreateDetached verifies that `rafiki create --detached` spawns a child
// and returns JSON containing a childId, then confirms the child appears in
// `rafiki list`. Cleans up via stop + close (stop no longer auto-closes).
func TestCLI_CreateDetached(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	// create --detached: should spawn the child and print JSON without attaching.
	// The explicit --output json is the wave-4 contract: auto on a pipe now
	// means table, so a consumer unmarshaling stdout must ask for JSON.
	// Capture stdout and stderr separately — rafiki may emit a best-effort warning
	// on stderr (e.g. active-marker directory not found) that we don't want to
	// confuse with the JSON payload on stdout.
	createCmd := cliCmd(t, d,
		"--output", "json",
		"create", "test-detached",
		"--cwd", "/tmp",
		"--no-session",
		"--no-extensions",
		"--model", "anthropic/claude-sonnet-4-5",
		"--no-local-executor",
		"--detached",
	)
	var createStderr bytes.Buffer
	createCmd.Stderr = &createStderr
	out, err := createCmd.Output() // stdout only
	c.NoError(err, "create --detached failed: %v\nstderr: %s", err, createStderr.String())

	var createResp struct {
		ChildID string `json:"childId"`
	}
	if err := json.Unmarshal(out, &createResp); err != nil {
		t.Fatalf("decode create response: %v\noutput: %s", err, out)
	}
	childID := createResp.ChildID
	c.NotEq("", childID, "create --detached returned empty childId; output: %s", out)

	// list — child should appear.
	listCmd := cliCmd(t, d, "--output", "json", "list")
	out, err = listCmd.CombinedOutput()
	c.NoError(err, "list failed: %v\n%s", err, out)
	c.StrContains(string(out), childID, "list missing childId %s: %s", childID, out)

	// stop
	stopCmd := cliCmd(t, d, "stop", "test-detached")
	out, err = stopCmd.CombinedOutput()
	c.NoError(err, "stop failed: %v\n%s", err, out)

	// poll until status=exited (up to 5 seconds).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		getCmd := cliCmd(t, d, "--output", "json", "get", "test-detached")
		out, _ = getCmd.CombinedOutput()
		if strings.Contains(string(out), `"status": "exited"`) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// `rafiki stop` no longer closes: the child must still be listed, exited.
	// These gets ask for JSON explicitly, which renders indented — hence the space.
	getCmd := cliCmd(t, d, "--output", "json", "get", "test-detached")
	out, err = getCmd.CombinedOutput()
	c.False(err != nil || !strings.Contains(string(out), `"status": "exited"`), "expected test-detached to still be listed as exited after stop; get output: %s (err=%v)", out, err)

	// close finalizes it.
	closeCmd := cliCmd(t, d, "close", "test-detached")
	out, err = closeCmd.CombinedOutput()
	c.NoError(err, "close failed: %v\n%s", err, out)
	getCmd = cliCmd(t, d, "get", "test-detached")
	out, _ = getCmd.CombinedOutput()
	c.StrContains(string(out), "no child matches", "expected child to be gone after close; get output: %s", out)
}

// TestCLI_AttachHelp verifies that `rafiki attach --help` exits cleanly and
// documents the --kill-on-exit flag.
func TestCLI_AttachHelp(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)

	cmd := cliCmd(t, nil, "attach", "--help")
	out, err := cmd.CombinedOutput()
	// cobra exits 0 for --help.
	c.NoError(err, "attach --help failed: %v\noutput: %s", err, out)
	c.StrContains(string(out), "--kill-on-exit", "attach --help missing --kill-on-exit flag; output: %s", out)
}

// TestCLI_CreateHelp verifies that `rafiki create --help` exits cleanly and
// documents both --detached and --kill-on-exit flags.
func TestCLI_CreateHelp(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)

	cmd := cliCmd(t, nil, "create", "--help")
	out, err := cmd.CombinedOutput()
	// cobra exits 0 for --help.
	c.NoError(err, "create --help failed: %v\noutput: %s", err, out)
	c.StrContains(string(out), "--detached", "create --help missing --detached flag; output: %s", out)
	c.StrContains(string(out), "--kill-on-exit", "create --help missing --kill-on-exit flag; output: %s", out)
}

// TestCLI_ResolveByPrefix verifies that a child can be addressed by a prefix
// of its name (e.g. "afk" resolves "afk-impl").
func TestCLI_ResolveByPrefix(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	var createStderr bytes.Buffer
	createCmd := cliCmd(t, d,
		"--output", "json",
		"create", "afk-impl",
		"--cwd", "/tmp",
		"--no-session",
		"--no-extensions",
		"--model", "anthropic/claude-sonnet-4-5",
		"--no-local-executor",
		"--detached",
	)
	createCmd.Stderr = &createStderr
	if _, err := createCmd.Output(); err != nil { // stdout only
		t.Fatalf("create --detached failed: %v\nstderr: %s", err, createStderr.String())
	}

	// resolve by prefix "afk"
	getCmd := cliCmd(t, d, "--output", "json", "get", "afk")
	out, err := getCmd.CombinedOutput()
	c.NoError(err, "get with prefix failed: %v\n%s", err, out)
	c.StrContains(string(out), "afk-impl", "expected afk-impl in get output: %s", out)

	// cleanup: kill before test exits to avoid leftover processes
	killCmd := cliCmd(t, d, "kill", "afk-impl")
	_, _ = killCmd.CombinedOutput()
}

// TestCLI_BudgetSet exercises `rafiki budget set` end to end against a real
// daemon: create a detached child, set a cap, read it back through `get`'s
// ChildSummary.max_cost, then clear it with --unlimited (0/unlimited is an
// accepted, intentional value on the operator path).
func TestCLI_BudgetSet(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	// create --detached — no LLM call, just a child row to budget against.
	var createStderr bytes.Buffer
	createCmd := cliCmd(t, d,
		"--output", "json",
		"create", "budget-smoke",
		"--cwd", "/tmp",
		"--no-session",
		"--no-extensions",
		"--model", "anthropic/claude-sonnet-4-5",
		"--no-local-executor",
		"--detached",
	)
	createCmd.Stderr = &createStderr
	out, err := createCmd.Output() // stdout only
	c.NoError(err, "create --detached failed: %v\nstderr: %s", err, createStderr.String())

	var createResp struct {
		ChildID string `json:"childId"`
	}
	if err := json.Unmarshal(out, &createResp); err != nil {
		t.Fatalf("decode create response: %v\noutput: %s", err, out)
	}
	childID := createResp.ChildID
	c.NotEq("", childID, "create --detached returned empty childId; output: %s", out)

	// budget set 5.00
	var setStderr bytes.Buffer
	setCmd := cliCmd(t, d, "budget", "set", childID, "5.00")
	setCmd.Stderr = &setStderr
	setOut, err := setCmd.Output()
	c.NoError(err, "budget set: %v (stderr: %s)", err, setStderr.String())
	c.StrContains(string(setOut), "5.00", "budget set output %q does not mention the new amount", setOut)

	// read the cap back through get — asked for JSON explicitly, which renders
	// indented.
	getCmd := cliCmd(t, d, "--output", "json", "get", childID)
	getOut, err := getCmd.CombinedOutput()
	c.NoError(err, "get: %v\n%s", err, getOut)
	var got struct {
		MaxCost *float64 `json:"maxCost"`
	}
	c.NoError(json.Unmarshal(getOut, &got), "decode get output %q", getOut)
	c.False(got.MaxCost == nil || *got.MaxCost != 5.00, "get after budget set: max_cost = %v, want 5.00", got.MaxCost)

	// budget set --unlimited clears the cap.
	var unlimitedStderr bytes.Buffer
	unlimitedCmd := cliCmd(t, d, "budget", "set", childID, "--unlimited")
	unlimitedCmd.Stderr = &unlimitedStderr
	unlimitedOut, err := unlimitedCmd.Output()
	c.NoError(err, "budget set --unlimited: %v (stderr: %s)", err, unlimitedStderr.String())
	c.StrContains(string(unlimitedOut), "unlimited", "budget set --unlimited output %q does not confirm the clear", unlimitedOut)

	// cleanup: kill to avoid leftover processes
	killCmd := cliCmd(t, d, "kill", "budget-smoke")
	_, _ = killCmd.CombinedOutput()
}

// jsonlTestLabel is the label every child this test creates carries, so the
// list assertions below are immune to children OTHER tests' daemons create
// concurrently: the test daemons share one database and the list is not
// daemon-scoped (childstoredb's listSQL has no WHERE beyond closed_at), so
// an unfiltered `rafiki list` sees the whole shared set and can change between
// two invocations as parallel tests spawn and exit their own children.
const jsonlTestLabel = "cli-tables=jsonl"

// splitJSONLines splits writeJSONL output into one string per record. A
// zero-row payload yields no lines (writeJSONL emits nothing, not "null").
func splitJSONLines(t *testing.T, out []byte) []string {
	t.Helper()
	trimmed := strings.TrimSuffix(string(out), "\n")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

// TestCLI_JSONLAndTextModes pins the other two faces of the three-way output
// contract end to end against a real daemon:
//
//   - -J (JSONL) emits one compact, UNWRAPPED record per line for every
//     list-shaped verb (list, models, get), and its row count agrees with the
//     same verb's -o json envelope;
//   - the DEFAULT mode with piped stdout is now a TABLE, not JSON — the
//     wave-4 flip — proven by `rafiki tasks` with no flags, which no longer
//     parses as JSON and draws pkg/table's border instead;
//   - -j and -J together are a user-input error with an exact message.
//
// Every CLI stdout here is JSON only because a flag or shorthand asked for
// it: auto on a pipe must never be assumed machine-readable again.
func TestCLI_JSONLAndTextModes(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	// Two detached children, both carrying jsonlTestLabel. `--output json` is
	// itself part of the contract under test: the record must be asked for.
	names := []string{"jsonl-a", "jsonl-b"}
	for _, name := range names {
		var stderr bytes.Buffer
		cmd := cliCmd(t, d,
			"--output", "json",
			"create", name,
			"--cwd", "/tmp",
			"--no-session",
			"--no-extensions",
			"--model", "anthropic/claude-sonnet-4-5",
			"--no-local-executor",
			"--detached",
			"--label", jsonlTestLabel,
		)
		cmd.Stderr = &stderr
		out, err := cmd.Output() // stdout only
		c.NoError(err, "create %s failed: %v\nstderr: %s", name, err, stderr.String())
		var resp struct {
			ChildID string `json:"childId"`
		}
		if err := json.Unmarshal(out, &resp); err != nil {
			t.Fatalf("decode create response for %s: %v\noutput: %s", name, err, out)
		}
		c.NotEq("", resp.ChildID, "create %s returned empty childId; output: %s", name, out)
	}
	t.Cleanup(func() {
		for _, name := range names {
			cmd := cliCmd(t, d, "kill", name)
			_, _ = cmd.CombinedOutput()
		}
	})

	// ── list: -J line count == -o json children count ─────────────────────
	// Both faces are the canonical protojson now (camelCase; int64 fields as
	// strings), decoded here with protojson — encoding/json would refuse
	// string-rendered int64s.
	jsonOut, err := cliCmd(t, d, "--output", "json", "list", "--label", jsonlTestLabel).Output()
	c.NoError(err, "list -o json failed")
	var envelope rafikiv1.ListChildrenResponse
	if err := protojson.Unmarshal(jsonOut, &envelope); err != nil {
		t.Fatalf("decode list -o json envelope: %v\noutput: %s", err, jsonOut)
	}
	c.NotEmpty(envelope.GetChildren(), "list -o json returned no children for label %s", jsonlTestLabel)

	jsonlOut, err := cliCmd(t, d, "-J", "list", "--label", jsonlTestLabel).Output()
	c.NoError(err, "list -J failed")
	lines := splitJSONLines(t, jsonlOut)
	c.Len(lines, len(envelope.GetChildren()), "list -J emitted %d lines for %d children in -o json's envelope; JSONL must carry every row", len(lines), len(envelope.GetChildren()))
	for i, line := range lines {
		var ch rafikiv1.ChildSummary
		if err := protojson.Unmarshal([]byte(line), &ch); err != nil {
			t.Fatalf("list -J line %d is not a bare ChildSummary protojson object (JSONL must unwrap the envelope): %v\nline: %s", i, err, line)
		}
		c.NotEq("", ch.GetChildId(), "list -J line %d has an empty childId: %s", i, line)
	}

	// ── models: -J emits one ModelRow per line, none wrapped ─────────────
	modelsOut, err := cliCmd(t, d, "-J", "models").Output()
	c.NoError(err, "models -J failed")
	modelLines := splitJSONLines(t, modelsOut)
	c.NotEmpty(modelLines, "models -J emitted no rows; the builtin source must always serve at least one model")
	for i, line := range modelLines {
		var row struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("models -J line %d is not a ModelRow object: %v\nline: %s", i, err, line)
		}
		c.NotEq("", row.ID, "models -J line %d has an empty id: %s", i, line)
	}

	// ── get: -J with two targets emits two lines ─────────────────────────
	getOut, err := cliCmd(t, d, "-J", "get", names[0], names[1]).Output()
	c.NoError(err, "get -J with two targets failed")
	getLines := splitJSONLines(t, getOut)
	c.Len(getLines, 2, "get -J with two targets emitted %d lines, want 2\noutput: %s", len(getLines), getOut)
	for i, line := range getLines {
		var ch rafikiv1.ChildSummary
		if err := protojson.Unmarshal([]byte(line), &ch); err != nil {
			t.Fatalf("get -J line %d is not a bare ChildSummary protojson object: %v\nline: %s", i, err, line)
		}
		c.NotEq("", ch.GetChildId(), "get -J line %d has an empty childId: %s", i, line)
	}

	// ── get: a failing target never reaches stdout ───────────────────────
	// stdout and stderr must be captured separately — the point is which
	// stream carries the failure. The good sibling's row is still emitted
	// (data is never withheld because a target failed), the failed target is
	// named only on stderr, and the command exits nonzero.
	var badOut, badErrBuf bytes.Buffer
	badCmd := cliCmd(t, d, "-J", "get", names[0], "no-such-child-xyz")
	badCmd.Stdout = &badOut
	badCmd.Stderr = &badErrBuf
	c.Error(badCmd.Run(), "get with a failing target must exit nonzero; stdout: %s", badOut.String())
	if badOut.Len() == 0 || !strings.Contains(badOut.String(), names[0]) {
		t.Fatalf("get -J should still emit the good sibling's row on stdout; got: %q", badOut.String())
	}
	c.NotStrContains(badOut.String(), "no-such-child-xyz", "failing target leaked onto stdout")
	c.StrContains(badErrBuf.String(), "no-such-child-xyz", "failing target's diagnostic missing from stderr")

	// ── tasks with NO flags: the default flip, end to end ─────────────────
	// auto on a pipe used to mean JSON; it now means table. A consumer that
	// pipes `rafiki tasks` and unmarshals must fail — and read a table border.
	tasksOut, err := cliCmd(t, d, "tasks").Output()
	c.NoError(err, "tasks failed")
	var probe any
	c.Error(json.Unmarshal(tasksOut, &probe), "rafiki tasks with no flags must NOT parse as JSON after the default flip; output: %s", tasksOut)
	firstLine := string(tasksOut)
	if i := strings.IndexByte(firstLine, '\n'); i >= 0 {
		firstLine = firstLine[:i]
	}
	if !strings.HasPrefix(firstLine, "┌") {
		t.Fatalf("rafiki tasks text output should start with a table border; first line: %q", firstLine)
	}

	// ── -j and -J together are refused, with the exact message ────────────
	var bothErrBuf bytes.Buffer
	bothCmd := cliCmd(t, d, "-j", "-J", "list")
	bothCmd.Stderr = &bothErrBuf
	c.Error(bothCmd.Run(), "combining -j and -J must fail; output: %s", bothErrBuf.String())
	c.StrContains(bothErrBuf.String(), "cannot combine -j and -J", "-j -J error text changed; got")
}

// operatorName mints a username unique BOTH within the run and across runs.
// The suite shares one disposable database across runs and daemons, so a fixed
// name would collide with the user a previous run created ("username ... is
// already taken"). See uniqueSuffix for why the clock alone is not enough when
// the tests run in parallel.
func operatorName() string {
	return "operator-" + uniqueSuffix()
}

// TestCLI_PresetPutThenCreateOnTheSameProfile is the preset round trip end to
// end: `rafiki preset put` writes the preset (owned by the profile's user —
// presets resolve against the connection's owner), then
// `rafiki create --preset` spawns with it and without a --model flag (a
// preset that did not apply would fail the spawn, not silently pass), and
// `rafiki get` confirms the child actually runs the preset's model.
//
// The user is minted through the CLI itself: `rafiki user create` dials
// TOKEN-LESS (it is the recovery path for a stale token, and must never
// present one), the UDS admits it anonymously because the socket is the trust
// mechanism, and it writes the minted token into the profile's token file,
// which every later invocation in this test then authenticates with. The mint
// also keeps this run's preset owner-scoped to a user no other run shares.
func TestCLI_PresetPutThenCreateOnTheSameProfile(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootDaemon(t)

	// One config dir for the whole flow: the token `user create` writes must
	// still be there when preset put and create resolve the profile.
	configDir := t.TempDir()

	// 1. Mint the daemon's first user; the CLI writes its token into profile
	// "it"'s token file (renderUserCreate) and prints it once on stderr. The
	// dial presents no token (user create is the recovery path for a stale
	// token, and must never present one) and the UDS admits it
	// anonymously — the socket is the trust mechanism, there is no bootstrap
	// window on the framed UDS. When this daemon genuinely has no users yet,
	// the user minted here becomes its admin (UserCreateLocal's zero-users
	// rule); on the suite's shared database other users already exist, so the
	// minted user is an ordinary one — this test does not depend on which.
	userCmd := cliCmdIn(t, d, configDir, "--output", "json", "user", "create", operatorName())
	var userStderr bytes.Buffer
	userCmd.Stderr = &userStderr
	userOut, err := userCmd.Output()
	c.NoError(err, "user create failed: %v\nstdout: %s\nstderr: %s", err, userOut, userStderr.String())
	tokenPath := filepath.Join(configDir, "rafiki", "profiles", "it", "token")
	if b, err := os.ReadFile(tokenPath); err != nil || len(bytes.TrimSpace(b)) == 0 {
		t.Fatalf("user create did not leave a token at %s: %v", tokenPath, err)
	}

	// 2. Write a preset over Connect: the profile's bearer token rides
	// control socket, so the preset is owned by the user minted in step 1.
	presetFile := filepath.Join(t.TempDir(), "review-fixer.json")
	presetJSON := `{"description":"uds-auth regression fixture","kind":"fundi","model":"anthropic/claude-sonnet-4-5"}`
	c.NoError(os.WriteFile(presetFile, []byte(presetJSON), 0o600))
	putOut, err := cliCmdIn(t, d, configDir, "preset", "put", "review:fixer", "-f", presetFile).CombinedOutput()
	c.NoError(err, "preset put failed: %v\noutput: %s", err, putOut)
	c.StrContains(string(putOut), "saved review:fixer", "preset put output missing confirmation: %s", putOut)

	// 3. Create with that preset and NO --model flag on purpose: the preset
	// supplies the model, so a preset that did not apply would fail the
	// spawn, not silently pass.
	var createStderr bytes.Buffer
	createCmd := cliCmdIn(t, d, configDir,
		"--output", "json",
		"create", "preset-bug",
		"--preset", "review:fixer",
		"--cwd", "/tmp",
		"--no-session",
		"--no-extensions",
		"--no-local-executor",
		"--detached",
	)
	createCmd.Stderr = &createStderr
	createOut, err := createCmd.Output()
	c.NoError(err, "create --preset failed: %v\nstderr: %s", err, createStderr.String())
	var spawnResp struct {
		ChildID string `json:"childId"`
	}
	if err := json.Unmarshal(createOut, &spawnResp); err != nil {
		t.Fatalf("decode create response: %v\n%s", err, createOut)
	}
	c.NotEq("", spawnResp.ChildID, "create --preset returned empty childId; output: %s", createOut)
	t.Cleanup(func() {
		cmd := cliCmdIn(t, d, configDir, "kill", "preset-bug")
		_, _ = cmd.CombinedOutput()
	})

	// 4. The round trip's payoff: the child runs the preset's model — the
	// preset resolved in the daemon and the model comes back on `get`.
	getOut, err := cliCmdIn(t, d, configDir, "--output", "json", "get", spawnResp.ChildID).CombinedOutput()
	c.NoError(err, "get after preset create: %v\n%s", err, getOut)
	var child rafikiv1.ChildSummary
	c.NoError(protojson.Unmarshal(getOut, &child), "decode get output %q", getOut)
	c.Eq("anthropic/claude-sonnet-4-5", child.GetModel(), "child created with --preset has model")
}
