package daraja

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

const restartFreshArgvEnd = "<end of fake claude argv>"

// startRestartFreshHost consumes the entire initial argv dump before returning,
// so subsequent stdout can only come from the replacement process. The fake
// waits on stdin (and exits on EOF) rather than sleeping or racing the test.
func startRestartFreshHost(t *testing.T) (*Host, ChildSpec) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	old := ChildSpec{
		Kind:               KindClaude,
		Model:              "claude-sonnet-5",
		ResumeSession:      "sess-old",
		AppendSystemPrompt: "old appendix",
	}
	h := NewHost(HostOptions{
		Binary: testChildBinary(t, `printf '%s\n' "$@" '`+restartFreshArgvEnd+`'
if IFS= read -r command && [ "$command" = crash ]; then
    exit 7
fi`),
		Spec:           old,
		RespawnLimit:   1,
		RespawnBackoff: time.Millisecond,
	})
	assert.NewAborting(t).NoError(h.Start(), "Start")
	t.Cleanup(func() { _, _, _ = h.Shutdown(time.Second) })
	assertPair(t, collectRestartFreshArgv(t, h), "--resume", "sess-old")

	fresh := old
	fresh.ResumeSession = ""
	fresh.AppendSystemPrompt = "fresh appendix\nwith a second line"
	return h, fresh
}

func collectRestartFreshArgv(t *testing.T, h *Host) []string {
	t.Helper()
	out := collectStdout(t, h, restartFreshArgvEnd+"\n", 5*time.Second)
	argv, _, _ := strings.Cut(out, "\n"+restartFreshArgvEnd+"\n")
	return strings.Split(argv, "\n")
}

func assertRestartFreshArgv(t *testing.T, argv []string, fresh ChildSpec) {
	t.Helper()
	c := assert.NewAborting(t)
	for _, arg := range argv {
		c.False(arg == "--resume" || strings.HasPrefix(arg, "--resume="), "unexpected resume flag in argv %q", argv)
	}
	assertPair(t, argv, "--model", fresh.Model)
	i := slices.Index(argv, "--append-system-prompt-file")
	if i < 0 || i+1 >= len(argv) {
		t.Fatalf("missing staged appendix path in argv %q", argv)
	}
	content, err := os.ReadFile(argv[i+1])
	c.NoError(err, "read staged appendix")
	c.Eq(fresh.AppendSystemPrompt, string(content), "staged appendix")
}

func nextRestartFreshEvent(t *testing.T, h *Host, want string) Event {
	t.Helper()
	select {
	case ev := <-h.Events():
		return ev
	case <-h.Done():
		t.Fatalf("host stopped waiting for %s", want)
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", want)
	}
	return Event{}
}

func TestRestartFreshSpecOmitsResume(t *testing.T) {
	h, fresh := startRestartFreshHost(t)
	_, err := h.Restart(fresh, time.Second)
	assert.NewAborting(t).NoError(err, "fresh Restart")
	assertRestartFreshArgv(t, collectRestartFreshArgv(t, h), fresh)
}

func TestRestartFreshEmitsRestartedBeforeNewStdout(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	ready := filepath.Join(dir, "replacement-ready")
	const output = "replacement stdout\n"
	h := NewHost(HostOptions{
		Binary: testChildBinary(t, `case " $* " in
    *" --resume sess-old "*) ;;
    *) printf 'replacement stdout\n' && : > "$REPLACEMENT_READY" || exit 1 ;;
esac
IFS= read -r command || :`),
		Env:         []string{"REPLACEMENT_READY=" + ready},
		EnvOverride: true,
		Spec:        ChildSpec{Kind: KindClaude, ResumeSession: "sess-old"},
	})
	c := assert.NewAborting(t)
	// Neither the silent old process nor the test's consumer produces a free
	// slot. Restart cannot publish its marker until we explicitly drain.
	for range cap(h.events) {
		h.events <- Event{}
	}
	c.NoError(h.Start(), "Start")

	type restartResult struct {
		pid int
		err error
	}
	result := make(chan restartResult, 1)
	restartDone := make(chan struct{})
	go func() {
		defer close(restartDone)
		pid, err := h.Restart(ChildSpec{Kind: KindClaude}, time.Second)
		result <- restartResult{pid, err}
	}()
	t.Cleanup(func() {
		// Release a blocked send on failure before joining Restart and reaping
		// the child. Shutdown alone could run before Restart has acquired mu.
		h.doneOnce.Do(func() { close(h.done) })
		select {
		case <-restartDone:
		case <-time.After(5 * time.Second):
			t.Error("Restart did not stop during cleanup")
		}
		_, _, _ = h.Shutdown(time.Second)
	})

	// A ready child alone is not enough: if both senders are blocked, the
	// marker may have queued first even with the pump started too early.
	// Inspect the goroutines while publication is impossible instead. Once
	// Restart is in emit, a pump started ahead of it must already exist (even
	// if not scheduled yet) and cannot finish: its child stays alive and
	// the event channel is full.
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		_, err := os.Stat(ready)
		if err == nil {
			parked, prematurePump := restartPumpBeforePublication()
			if parked {
				if prematurePump {
					t.Fatal("replacement stdout pump started before Restarted was published")
				}
				break
			}
		} else if !os.IsNotExist(err) {
			t.Fatalf("check replacement readiness: %v", err)
		}
		select {
		case r := <-result:
			t.Fatalf("Restart returned before draining events: %+v", r)
		case <-deadline.C:
			t.Fatal("timed out waiting for replacement readiness and blocked Restarted publication")
		case <-tick.C:
		}
	}

	for range cap(h.events) {
		<-h.Events() // discard only the placeholders
	}
	// The fixture is silent on stderr; this orders only replacement stdout.
	ev := nextRestartFreshEvent(t, h, "fresh restart marker")
	if ev.Restarted == nil || len(ev.Stdout) != 0 {
		t.Fatalf("first event after backpressure = %+v (stdout %q); want Restarted before any new stdout", ev, ev.Stdout)
	}
	select {
	case r := <-result:
		c.NoError(r.err, "fresh Restart")
		c.Eq(r.pid, *ev.Restarted, "restart marker PID")
	case <-deadline.C:
		t.Fatal("timed out waiting for Restart to return")
	}
	collectStdout(t, h, output, 5*time.Second)
}

// restartPumpBeforePublication uses one runtime stack snapshot to identify the
// Restart goroutine at emit and any goroutine it created directly in restart.
// startLocked creates the stderr pump and exit watcher, so neither is matched.
func restartPumpBeforePublication() (atEmit, pumpStarted bool) {
	const host = "go.graveland.dev/rafiki/pkg/daraja.(*Host)."
	for size := 16 << 10; ; size *= 2 {
		buf := make([]byte, size)
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			continue // a truncated dump cannot prove absence
		}
		dump := string(buf[:n])
		for stack := range strings.SplitSeq(dump, "\n\n") {
			if !strings.Contains(stack, "\n"+host+"emit(") || !strings.Contains(stack, "\n"+host+"restart(") {
				continue
			}
			id, _, _ := strings.Cut(strings.TrimPrefix(stack, "goroutine "), " ")
			return true, strings.Contains(dump, "\ncreated by "+host+"restart in goroutine "+id+"\n")
		}
		return false, false
	}
}

func TestRestartFreshCrashRespawnReusesFreshSpec(t *testing.T) {
	h, fresh := startRestartFreshHost(t)
	c := assert.NewAborting(t)
	_, err := h.Restart(fresh, time.Second)
	c.NoError(err, "fresh Restart")
	collectRestartFreshArgv(t, h)

	c.NoError(h.WriteStdin([]byte("crash\n")), "trigger crash after fresh launch")
	ev := nextRestartFreshEvent(t, h, "crash exit")
	if ev.Exited == nil {
		t.Fatalf("event after crash command = %+v; want Exited", ev)
	}
	c.Eq(7, ev.Exited.ExitCode, "crash exit code")
	ev = nextRestartFreshEvent(t, h, "crash respawn marker")
	if ev.Restarted == nil {
		t.Fatalf("event after crash exit = %+v; want Restarted", ev)
	}
	assertRestartFreshArgv(t, collectRestartFreshArgv(t, h), fresh)
}
