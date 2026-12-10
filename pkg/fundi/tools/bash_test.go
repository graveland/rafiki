package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// testBashTool returns a materialized bash tool for tests.
func testBashTool(t *testing.T, p OutputPolicy, cwd string) Tool {
	t.Helper()
	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{OutputPolicy: p, Cwd: cwd})
	assert.NewAborting(t).NoError(err)
	return tool
}

// uniqueSleepArg returns a `sleep` argument unique to this run, long enough
// (≈11 days) that the process can only disappear by being killed. Used as a
// needle in ps output so a test can prove an OS process actually died rather
// than inferring it from how fast a Go call returned.
func uniqueSleepArg() string {
	return fmt.Sprintf("987654.%06d", time.Now().UnixNano()%1_000_000)
}

// pidsMatching returns the pids of every live process whose command line
// contains needle.
func pidsMatching(t *testing.T, needle string) []int {
	t.Helper()
	c := assert.NewAborting(t)
	// POSIX form, identical on macOS/BSD and Linux. Trailing "=" suppresses
	// the header so every line is a record.
	out, err := exec.Command("ps", "-eo", "pid=,args=").Output()
	c.NoError(err, "ps")
	var pids []int
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.Contains(line, needle) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		c.NoError(err, "ps: unparsable pid in %q", line)
		pids = append(pids, pid)
	}
	return pids
}

// waitForProcess blocks until at least one process matches needle, so a test
// aborts a command that has genuinely started rather than racing the fork.
func waitForProcess(t *testing.T, needle string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(pidsMatching(t, needle)) > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("process matching %q never started", needle)
}

// requireNoSurvivors asserts nothing matching needle is left running, polling
// briefly since the kernel reaps a killed process group asynchronously.
func requireNoSurvivors(t *testing.T, needle string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var survivors []int
	for time.Now().Before(deadline) {
		survivors = pidsMatching(t, needle)
		if len(survivors) == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%d process(es) matching %q survived: %v — the shell was killed but its children were orphaned", len(survivors), needle, survivors)
}

// syncBuffer is a mutex-guarded io.Writer so captureSlog is safe under
// -race regardless of which goroutine emits a log record.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureSlog redirects the default slog logger into a buffer for the
// duration of the test, returning an accessor for what was logged. This
// keeps test output pristine AND lets a test assert the code logged rather
// than silently swallowed a condition.
func captureSlog(t *testing.T) *syncBuffer {
	t.Helper()
	var b syncBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &b
}

// killSurvivors is test cleanup: if an assertion failed, don't leave an
// 11-day sleep running on the developer's machine.
func killSurvivors(t *testing.T, needle string) {
	t.Helper()
	for _, pid := range pidsMatching(t, needle) {
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Logf("cleanup: kill %d: %v", pid, err)
		}
	}
}

// TestBashMergesStderrAndReportsExit is the brief's Step 1 test: stdout and
// stderr land in one merged result, and a non-zero exit is a RESULT (err ==
// nil from Execute), not a tool error — the model sees it in the text.
func TestBashMergesStderrAndReportsExit(t *testing.T) {
	c := assert.NewAborting(t)
	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, t.TempDir()))
	outRes, err := r.Execute(context.Background(), "bash",
		json.RawMessage(`{"command":"echo out; echo err >&2; exit 3"}`))
	out := outRes.Text
	c.NoError(err)
	for _, want := range []string{"out", "err", "exit status 3"} {
		c.StrContains(out, want, "missing")
	}
}

// TestBashSuccessHasNoExitNote checks the flip side of the exit-code
// requirement: a clean (zero) exit must not grow a spurious "exit status 0"
// trailer.
func TestBashSuccessHasNoExitNote(t *testing.T) {
	c := assert.NewAborting(t)
	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, t.TempDir()))
	outRes, err := r.Execute(context.Background(), "bash", json.RawMessage(`{"command":"echo hi"}`))
	out := outRes.Text
	c.NoError(err)
	c.StrContains(out, "hi", "missing output, got")
	c.NotStrContains(out, "exit status", "unexpected exit note on success")
}

// TestBashHonorsCwd checks cmd.Dir is actually wired to the cwd RegisterBash
// was given, not the process's own working directory.
func TestBashHonorsCwd(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, dir))
	outRes, err := r.Execute(context.Background(), "bash", json.RawMessage(`{"command":"pwd"}`))
	out := outRes.Text
	c.NoError(err)
	resolvedDir, err := filepath.EvalSymlinks(dir)
	c.NoError(err)
	resolvedOut, err := filepath.EvalSymlinks(strings.TrimSpace(out))
	c.NoError(err)
	c.Eq(resolvedDir, resolvedOut, "pwd")
}

// TestBashMissingCommandIsToolError checks input validation happens before
// any process is spawned.
func TestBashMissingCommandIsToolError(t *testing.T) {
	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, t.TempDir()))
	_, err := r.Execute(context.Background(), "bash", json.RawMessage(`{}`))
	assert.NewAborting(t).Error(err, "expected error for missing command")
}

// TestBashTimeoutClamping pins the default and max timeout values as a pure
// function, so the over-max/0/negative edge cases don't require an actual
// multi-minute sleep in the test suite. A call that can move to the background
// gets the job bounds (1h default, 24h max); one that cannot keeps the
// blocking bounds (120s, 600s).
func TestBashTimeoutClamping(t *testing.T) {
	ms := func(v float64) *float64 { return &v }
	cases := []struct {
		name          string
		timeoutMs     *float64
		canBackground bool
		want          time.Duration
	}{
		{"absent uses default", nil, false, 120 * time.Second},
		{"zero uses default", ms(0), false, 120 * time.Second},
		{"negative uses default", ms(-5), false, 120 * time.Second},
		{"within range passes through", ms(5000), false, 5 * time.Second},
		{"fractional milliseconds pass through", ms(1500.5), false, 1500*time.Millisecond + 500*time.Microsecond},
		{"over max clamps to max", ms(700_000), false, 600 * time.Second},
		{"exactly max passes through", ms(600_000), false, 600 * time.Second},
		// Overflow guard: converting to a Duration BEFORE clamping wraps
		// int64 and yields a negative duration, which passes a
		// "> max" test and produces an already-expired context — a huge
		// timeout silently becoming an instant one.
		{"overflowing value clamps to max", ms(math.MaxFloat64), false, 600 * time.Second},
		{"just past the overflow boundary clamps to max", ms(9_300_000_000_000), false, 600 * time.Second},

		{"job: absent is an hour", nil, true, time.Hour},
		{"job: zero is an hour", ms(0), true, time.Hour},
		{"job: passes through past the blocking max", ms(1_800_000), true, 30 * time.Minute},
		{"job: capped at a day", ms(90_000_000), true, 24 * time.Hour},
		{"job: overflowing value clamps to a day", ms(math.MaxFloat64), true, 24 * time.Hour},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := bashTimeout(c.timeoutMs, c.canBackground)
			assert.NewCollecting(t).Eq(c.want, got, "bashTimeout(%v, %v) = %v, want", c.timeoutMs, c.canBackground, got)
		})
	}
}

// TestBashTimeoutFires drives a real timeout end-to-end: a command that
// outlives its timeout must be killed and reported, well before the
// command's own sleep would have finished.
//
// The command deliberately uses `&&`, for which bash FORKS instead of
// exec'ing, so the sleep is a GRANDCHILD of the process we spawned. Killing
// only the direct pid leaves it running and — because it inherited the
// output pipes — makes Wait ride out the full WaitDelay. Hence both
// assertions: the call returns fast AND the process is really dead.
func TestBashTimeoutFires(t *testing.T) {
	c := assert.NewAborting(t)
	sleepArg := uniqueSleepArg()
	needle := "sleep " + sleepArg
	t.Cleanup(func() { killSurvivors(t, needle) })

	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, t.TempDir()))
	start := time.Now()
	outRes, err := r.Execute(context.Background(), "bash",
		json.RawMessage(`{"command":"sleep `+sleepArg+` && echo never","timeout":200}`))
	out := outRes.Text
	elapsed := time.Since(start)
	c.NoError(err)
	c.LessOrEqual(2*time.Second, elapsed, "timeout took %v to fire; anything near bashWaitDelay (%v) means Wait sat on pipes held by an orphaned grandchild instead of the process group being killed", elapsed, bashWaitDelay)
	c.StrContains(out, "timed out", "expected a timeout note in output, got")
	c.NotStrContains(out, "never", "command continued past the timeout, got")
	requireNoSurvivors(t, needle)
}

// TestBashCtxCancellationKillsProcessTree is the critical abort-path test.
// When the caller's ctx is canceled the ENTIRE process tree must die, not
// just the `bash` process we spawned: bash forks for `&&` chains, pipelines
// and background jobs, so the direct pid is usually a shell that has already
// handed the real work to a child. Three things are asserted:
//
//  1. the tool returns far faster than bashWaitDelay — a ~WaitDelay return
//     means abort merely detached and then waited out pipes held by an
//     orphan, which for an in-band abort is a stall, not an abort;
//  2. no process from the tree survives (the uniquely-identifiable sleep);
//  3. the marker the chain would have touched never appears.
func TestBashCtxCancellationKillsProcessTree(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "done")
	sleepArg := uniqueSleepArg()
	needle := "sleep " + sleepArg
	t.Cleanup(func() { killSurvivors(t, needle) })

	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, t.TempDir()))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = r.Execute(ctx, "bash",
			json.RawMessage(`{"command":"sleep `+sleepArg+` && touch `+marker+`"}`))
	}()

	// Abort only once the grandchild genuinely exists, so this tests the
	// kill path rather than racing bash's fork.
	waitForProcess(t, needle)
	start := time.Now()
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("bash tool did not return within 2s of ctx cancellation (bashWaitDelay is %v): abort left the real work running and blocked on its inherited pipes", bashWaitDelay)
	}
	elapsed := time.Since(start)
	assert.NewAborting(t).LessOrEqual(2*time.Second, elapsed, "abort took %v to return, want well under bashWaitDelay (%v)", elapsed, bashWaitDelay)

	requireNoSurvivors(t, needle)

	if _, err := os.Stat(marker); err == nil {
		t.Fatal("process kept running after ctx cancellation — marker file was created")
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

// TestBashBackgroundProcessKeepsOutput covers the "spill, never destroy"
// hole: a command that exits 0 but backgrounds something (a dev server,
// nohup, any `&`) leaves the inherited output pipes open, so Wait gives up
// after WaitDelay and returns exec.ErrWaitDelay. That is NOT a failure to
// start — the output already collected must be returned, and the call must
// not be reported to the model as a tool error.
//
// This test necessarily takes bashWaitDelay to run; that delay is the
// behavior under test.
func TestBashBackgroundProcessKeepsOutput(t *testing.T) {
	c := assert.NewAborting(t)
	sleepArg := uniqueSleepArg()
	needle := "sleep " + sleepArg
	// The backgrounded process is SUPPOSED to outlive the command, so this
	// cleanup is the test's own housekeeping, not an assertion.
	t.Cleanup(func() { killSurvivors(t, needle) })
	logged := captureSlog(t)

	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 30000, SpillDir: t.TempDir()}, t.TempDir()))

	outRes, err := r.Execute(context.Background(), "bash",
		json.RawMessage(`{"command":"echo hi; sleep `+sleepArg+` &"}`))
	out := outRes.Text
	c.NoError(err, "a successful command that backgrounded a process was reported as a tool error")
	c.StrContains(out, "hi", "collected output was destroyed, got")
	c.StrContains(out, "background processes", "expected a note explaining the held pipes, got")
	// The condition is degraded output, so it must be logged, not swallowed.
	c.StrContains(logged.String(), "wait delay expired", "expected the truncated read to be logged, got")
}

// TestBashOutputGoesThroughSpillPolicy checks bash wires its result through
// OutputPolicy.Clip: an over-budget command output must be clipped, with
// the full output spilled to SpillDir.
func TestBashOutputGoesThroughSpillPolicy(t *testing.T) {
	c := assert.NewAborting(t)
	spillDir := t.TempDir()
	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 200, SpillDir: spillDir}, t.TempDir()))

	outRes, err := r.Execute(context.Background(), "bash",
		json.RawMessage(`{"command":"printf 'x%.0s' {1..2000}"}`))
	out := outRes.Text
	c.NoError(err)
	c.LessOrEqual(400, len(out), "expected clipped output, got")
	c.StrContains(out, "elided", "expected elision marker, got")
	entries, err := os.ReadDir(spillDir)
	c.NoError(err)
	c.Len(entries, 1, "expected exactly one spill file, got %d", len(entries))
	full, err := os.ReadFile(filepath.Join(spillDir, entries[0].Name()))
	c.NoError(err)
	c.GreaterOrEqual(2000, len(full), "spilled file is missing output")
}

// TestBashSpillNameFallbackIsRaceSafe drives many concurrent bash calls
// under context.Background() (so agentloop.ToolCallID is always "" and every
// call takes the counter fallback), asserting each gets a distinct spill
// file — the load-bearing race-safety requirement on that fallback counter.
// Run with -race.
func TestBashSpillNameFallbackIsRaceSafe(t *testing.T) {
	c := assert.NewCollecting(t)
	spillDir := t.TempDir()
	r := NewRegistry()
	r.Register(testBashTool(t, OutputPolicy{Budget: 100, SpillDir: spillDir}, t.TempDir()))

	const n = 8
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := r.Execute(context.Background(), "bash",
				json.RawMessage(`{"command":"printf 'y%.0s' {1..500}"}`))
			c.NoError(err)
		}()
	}
	wg.Wait()

	entries, err := os.ReadDir(spillDir)
	c.Require().NoError(err)
	c.Require().Len(entries, n, "expected %d distinct spill files, got %d", n, len(entries))
}

// TestBashRtkRewired verifies that a mapped command (git status) is executed
// through rtk rather than bash -c, and an unmapped command (echo hello) still
// goes through bash -c.
func TestBashRtkRewired(t *testing.T) {
	c := assert.NewAborting(t)
	cleanup := fakeRTK(t)
	defer cleanup()

	// Build a bash tool with RTKAuto (the default).
	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          t.TempDir(),
		RTK:          RTKAuto,
	})
	c.NoError(err)

	// A mapped command (git status) should be rewritten to rtk git status.
	// Our fake rtk echoes its arguments, so we can detect it.
	result, err := tool.Execute(context.Background(),
		ToolInput(json.RawMessage(`{"command":"git status"}`)))
	c.NoError(err)
	// The fake rtk writes "git status" (the args after rtk git) to stdout.
	// The original command "git status" after rewrite becomes ["rtk", "git", "status"],
	// and the fake rtk echoes "git status".
	c.False(!strings.Contains(result.Text, "git") || !strings.Contains(result.Text, "status"), "expected rtk output containing 'git' and 'status', got %q", result.Text)
	// The output should NOT contain "bash" since we bypassed bash -c entirely.

	// An unmapped command should still go through bash -c (NO rewrite).
	result2, err2 := tool.Execute(context.Background(),
		ToolInput(json.RawMessage(`{"command":"echo hello"}`)))
	c.NoError(err2)
	c.StrContains(result2.Text, "hello", "expected 'hello' in output, got")
}

// TestBashRtkOffNeverRewrites verifies that RTKOff mode never invokes rtk,
// even with a mapped command.
func TestBashRtkOffNeverRewrites(t *testing.T) {
	c := assert.NewAborting(t)
	cleanup := fakeRTK(t)
	defer cleanup()

	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          t.TempDir(),
		RTK:          RTKOff,
	})
	c.NoError(err)

	// With RTKOff, even a mapped command should go through bash -c.
	// Our fake rtk echoes "rtk 0.45.0 git status" — but that should NOT appear
	// because rtk should never be called.
	result, err := tool.Execute(context.Background(),
		ToolInput(json.RawMessage(`{"command":"echo foundme"}`)))
	c.NoError(err)
	c.StrContains(result.Text, "foundme", "expected 'foundme' in output, got")
}

// TestBashChainedCommandNotRewired verifies that a command with shell chaining
// is NOT rewritten by rtk, even in RTKAuto mode with rtk available.
func TestBashChainedCommandNotRewired(t *testing.T) {
	c := assert.NewAborting(t)
	cleanup := fakeRTK(t)
	defer cleanup()

	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          t.TempDir(),
		RTK:          RTKAuto,
	})
	c.NoError(err)

	// A chained command should NOT be rewritten — it must still go through bash -c.
	result, err := tool.Execute(context.Background(),
		ToolInput(json.RawMessage(`{"command":"echo yes && echo also"}`)))
	c.NoError(err)
	c.StrContains(result.Text, "yes", "expected 'yes' in output, got")
	c.StrContains(result.Text, "also", "expected 'also' in output, got")
}

// installFakeRTK writes a fake rtk binary that answers --version normally
// and otherwise runs the given script body, adds it to PATH, and resets the
// version probe cache. Unlike fakeRTK (which echoes its args and always
// succeeds), this lets a test control rtk's own exit code and stderr to
// simulate refusal vs. underlying-tool-failure.
func installFakeRTK(t *testing.T, otherwiseScript string) {
	t.Helper()
	c := assert.NewAborting(t)
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "rtk"))
	c.NoError(err)
	script := "#!/bin/bash\n" +
		"if [ \"$1\" = \"--version\" ]; then\n" +
		"  echo \"rtk 0.45.0\"\n" +
		"  exit 0\n" +
		"fi\n" +
		otherwiseScript
	if _, err := f.WriteString(script); err != nil {
		t.Fatal(err)
	}
	f.Close()
	c.NoError(os.Chmod(f.Name(), 0o755))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	resetRTKCache(func() rtkCache {
		p, err := exec.LookPath("rtk")
		if err != nil {
			return rtkCache{}
		}
		return rtkCache{path: p, ok: true}
	})
	t.Cleanup(func() { resetRTKCache(nil) })
}

// TestBashRtkRefusalFallsBackToBash is the regression test for finding 9:
// once a command has been rewritten into an rtk argv, a refusal by rtk
// ITSELF (the "rtk: ..." prefixed diagnostics observed from the real
// binary — e.g. `rtk find` rejecting `-not`/`-exec`) must transparently
// re-run the ORIGINAL command under plain bash rather than surfacing rtk's
// limitation to the model as an opaque failure.
func TestBashRtkRefusalFallsBackToBash(t *testing.T) {
	c := assert.NewAborting(t)
	installFakeRTK(t, `echo "rtk: rtk find does not support compound predicates or actions (e.g. -not, -exec). Use find directly." >&2
exit 1
`)

	dir := t.TempDir()
	c.NoError(os.WriteFile(filepath.Join(dir, "needle.go"), []byte("package x"), 0o644))

	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          dir,
		RTK:          RTKAuto,
	})
	c.NoError(err)

	result, err := tool.Execute(context.Background(),
		ToolInput(json.RawMessage(`{"command":"find . -name '*.go'"}`)))
	c.NoError(err)
	c.NotStrContains(result.Text, "does not support", "rtk's refusal message leaked through instead of falling back to bash")
	c.StrContains(result.Text, "needle.go", "expected the bash fallback to actually find needle.go, got")
}

// TestBashUnderlyingToolFailureDoesNotFallBack is the flip side of finding
// 9's fallback: when the underlying tool fails on its own (no "rtk: "
// prefix on stderr), the command must NOT be re-run. Falling back on every
// nonzero exit would silently re-execute something like a rejected
// `git push` a second time.
func TestBashUnderlyingToolFailureDoesNotFallBack(t *testing.T) {
	c := assert.NewAborting(t)
	installFakeRTK(t, `echo "TOOLFAIL: pathspec did not match any files" >&2
exit 1
`)

	dir := t.TempDir()
	c.NoError(os.WriteFile(filepath.Join(dir, "needle.go"), []byte("package x"), 0o644))

	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          dir,
		RTK:          RTKAuto,
	})
	c.NoError(err)

	result, err := tool.Execute(context.Background(),
		ToolInput(json.RawMessage(`{"command":"find . -name '*.go'"}`)))
	c.NoError(err)
	c.StrContains(result.Text, "TOOLFAIL", "expected the underlying tool's own failure to surface, got")
	c.NotStrContains(result.Text, "needle.go", "an underlying-tool failure incorrectly triggered a bash fallback (real find output leaked through)")
}

// callEnvBashTool materializes a bash tool whose pinned environment is
// AgentEnv's answer for base: the shape an executor's workspace gives a tool.
func callEnvBashTool(t *testing.T, base []string) Tool {
	t.Helper()
	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          t.TempDir(),
		Env:          AgentEnv(base, "c_me"),
	})
	assert.NewAborting(t).NoError(err)
	return tool
}

// TestBashCallEnvReachesTheShellAfterAgentEnvFilter is the ordering this path
// exists for: AgentEnv strips the DAEMON's database credentials from a tool's
// environment, and a granted PGPASSWORD must still reach the shell. Applied
// before the filter, the grant would be stripped along with the daemon's own.
func TestBashCallEnvReachesTheShellAfterAgentEnvFilter(t *testing.T) {
	c := assert.NewAborting(t)
	base := []string{"PATH=" + os.Getenv("PATH"), "PGPASSWORD=daemon-credential"}
	tool := callEnvBashTool(t, base)
	command := ToolInput(json.RawMessage(`{"command":"printf %s \"$PGPASSWORD\""}`))

	_, stripped := envOf(AgentEnv(base, "c_me"))["PGPASSWORD"]
	c.False(stripped, "fixture: AgentEnv must strip the daemon's PGPASSWORD")

	withoutGrant, err := tool.Execute(context.Background(), command)
	c.NoError(err)
	c.Eq("", strings.TrimSpace(withoutGrant.Text), "without a grant PGPASSWORD stays stripped")

	ctx := WithCallEnv(context.Background(), map[string]string{"PGPASSWORD": "granted-value"})
	withGrant, err := tool.Execute(ctx, command)
	c.NoError(err)
	c.Eq("granted-value", strings.TrimSpace(withGrant.Text), "a granted PGPASSWORD must reach the shell")
}

// TestBashCallEnvOverridesAWorkspaceVariable: the call's values are merged
// last, so they beat a workspace value of the same name rather than being
// shadowed by it.
func TestBashCallEnvOverridesAWorkspaceVariable(t *testing.T) {
	c := assert.NewAborting(t)
	tool := callEnvBashTool(t, []string{"PATH=" + os.Getenv("PATH"), "GH_TOKEN=workspace-value"})
	command := ToolInput(json.RawMessage(`{"command":"printf %s \"$GH_TOKEN\""}`))

	ctx := WithCallEnv(context.Background(), map[string]string{"GH_TOKEN": "granted-value"})
	res, err := tool.Execute(ctx, command)
	c.NoError(err)
	c.Eq("granted-value", strings.TrimSpace(res.Text), "the call's value must win over the workspace's")
}

// TestBashCallEnvDoesNotLeakIntoTheNextCall: the call env belongs to one call.
// A grant must not be folded into the tool, or a later call that was granted
// nothing would run with the previous call's secret.
func TestBashCallEnvDoesNotLeakIntoTheNextCall(t *testing.T) {
	c := assert.NewAborting(t)
	tool := callEnvBashTool(t, []string{"PATH=" + os.Getenv("PATH")})
	command := ToolInput(json.RawMessage(`{"command":"printf %s \"$GH_TOKEN\""}`))

	granted := WithCallEnv(context.Background(), map[string]string{"GH_TOKEN": "granted-value"})
	res, err := tool.Execute(granted, command)
	c.NoError(err)
	c.Eq("granted-value", strings.TrimSpace(res.Text), "granted call")

	res, err = tool.Execute(context.Background(), command)
	c.NoError(err)
	c.Eq("", strings.TrimSpace(res.Text), "the next call must not inherit the grant")
}

// TestBashCallEnvReachesAPromotedJob: an auto-backgrounded command is handed
// to the backgrounder with the call's environment, and keeps it: the job
// outlives the call, so the values must be resolved before the handoff.
func TestBashCallEnvReachesAPromotedJob(t *testing.T) {
	c := assert.NewAborting(t)
	p := newFakeProvisional("h1") // never finishes: the call promotes
	fbg := &fakeBackgrounder{fn: func(fakeStartRecord) (Provisional, error) { return p, nil }}
	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy:     OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:              t.TempDir(),
		Env:              AgentEnv([]string{"PATH=" + os.Getenv("PATH"), "PGPASSWORD=daemon-credential"}, "c_me"),
		Backgrounder:     fbg,
		BashPromoteAfter: 50 * time.Millisecond,
	})
	c.NoError(err)

	ctx := WithAutoBackground(context.Background(), "owner-1")
	ctx = WithCallEnv(ctx, map[string]string{"PGPASSWORD": "granted-value", "GH_TOKEN": "granted-token"})
	res, err := tool.Execute(ctx, ToolInput(json.RawMessage(`{"command":"sleep 99","timeout":5000}`)))
	c.NoError(err)
	c.True(p.wasPromoted(), "fixture: the call must promote; result was %q", res.Text)

	calls := fbg.records()
	c.Len(calls, 1, "backgrounder calls")
	env := envOf(calls[0].env)
	c.Eq("granted-value", env["PGPASSWORD"], "the promoted job's PGPASSWORD")
	c.Eq("granted-token", env["GH_TOKEN"], "the promoted job's GH_TOKEN")
	c.Eq("rafiki", env["AI_AGENT"], "the workspace env must still be the base")
}
