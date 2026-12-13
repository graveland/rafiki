package daraja

import (
	"os"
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
	h, fresh := startRestartFreshHost(t)
	c := assert.NewAborting(t)
	pid, err := h.Restart(fresh, time.Second)
	c.NoError(err, "fresh Restart")

	ev := nextRestartFreshEvent(t, h, "fresh restart marker")
	if ev.Restarted == nil || len(ev.Stdout) != 0 {
		t.Fatalf("first event after Restart = %+v (stdout %q); want Restarted before any new stdout", ev, ev.Stdout)
	}
	c.Eq(pid, *ev.Restarted, "restart marker PID")
	collectRestartFreshArgv(t, h) // Also require stdout from the replacement.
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
