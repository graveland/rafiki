package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

func TestIsAbortFrame(t *testing.T) {
	cases := []struct {
		name  string
		frame string
		want  bool
	}{
		{"abort", `{"type":"abort"}`, true},
		{"abort with id", `{"type":"abort","id":"x"}`, true},
		{"prompt", `{"type":"prompt","message":"hi"}`, false},
		{"steer", `{"type":"steer","message":"hi"}`, false},
		{"new_session", `{"type":"new_session"}`, false},
		{"garbage", `not json`, false},
		{"empty", ``, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := isAbortFrame([]byte(tc.frame))
			assert.NewAborting(t).Eq(tc.want, got, "isAbortFrame(%q) = %v, want", tc.frame, got)
		})
	}
}

// newClaudeTestChild spawns a claude child (using `script` as the claude binary)
// through the controller and waits for it to reach idle.
func newClaudeTestChild(t *testing.T, script string) (*Controller, string) {
	t.Helper()
	ctrl := newTestController(t)
	return ctrl, spawnClaudeTestChild(t, ctrl, script)
}

func spawnClaudeTestChild(t *testing.T, ctrl *Controller, script string) string {
	t.Helper()
	req := protocol.SpawnRequest{
		Kind:      "claude",
		Cwd:       t.TempDir(),
		PiBinary:  script,
		NoSession: true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := ctrl.Spawn(ctx, req, users.Identity{})
	assert.NewAborting(t).NoError(err, "spawn claude")

	// Process-up readiness does not establish a Claude session. Wait for the
	// init from this process before exercising a command that must resume it.
	awaitWithin(t, 5*time.Second, "initial Claude session id", func() bool {
		ch, ok := ctrl.cm.Get(res.ChildID)
		return ok && ch.Metadata().SessionID != ""
	})
	return res.ChildID
}

func TestHandleClaudeAbort_InterruptsAndResumes(t *testing.T) {
	ck := assert.NewAborting(t)
	log := filepath.Join(t.TempDir(), "stdin.log")
	c, childID := newClaudeTestChild(t, loggingClaudeScript(t, log))
	before, ok := c.cm.Get(childID)
	ck.True(ok, "child %s not live before abort", childID)

	ck.NoError(c.Send(childID, []byte(`{"type":"abort"}`)), "send abort")
	assertResumedClaude(t, c, childID, before, log)
}

// Send(ABORT) is synchronous through replacement registration. Observe the
// replacement's init and its argv, not an idle status that can be transient
// when the abort also resends messages.
func assertResumedClaude(t *testing.T, c *Controller, id string, before *child.Child, log string) *child.Child {
	t.Helper()
	ck := assert.NewAborting(t)
	after, ok := c.cm.Get(id)
	ck.True(ok, "no replacement registered under child id %s", id)
	ck.NotEq(before.PID(), after.PID(), "abort must replace the process")
	select {
	case <-before.Done():
	default:
		t.Fatal("the original process is still running after abort")
	}
	awaitWithin(t, 5*time.Second, "replacement Claude init", func() bool {
		return after.Metadata().SessionID != ""
	})
	args, err := os.ReadFile(log + ".resume")
	ck.Require().NoError(err, "replacement records its --resume argument before emitting init")
	ck.Eq("fresh\n", string(args), "--resume argument")
	ck.Eq("fresh", after.Metadata().SessionID, "replacement must report the same session id")
	select {
	case <-after.Done():
		t.Fatal("replacement exited after abort")
	default:
	}
	return after
}

// TestBuildDarajaAbortSpec_UsesFreshSessionNotOriginalLaunch proves the whole
// reason handleDarajaClaudeAbort cannot pass spec=nil to Pool.Restart: nil
// tells daraja to reuse the ORIGINAL launch's ChildSpec, whose
// resume_session is empty for a fresh conversation. This spec must carry the
// freshly-sniffed session id instead, or the restarted process silently
// starts a brand-new conversation and discards history.
func TestBuildDarajaAbortSpec_UsesFreshSessionNotOriginalLaunch(t *testing.T) {
	c := assert.NewCollecting(t)
	snap := childstore.Snapshot{
		Model:         "claude-sonnet-5",
		ResumeSession: "", // the ORIGINAL launch's spec — empty for a fresh spawn
	}
	spec := buildDarajaAbortSpec(snap, "sess-live-sniffed")

	c.Require().Eq(darajapb.Kind_KIND_CLAUDE, spec.Kind, "Kind")
	c.Require().NotNil(spec.Claude, "Claude params must not be nil")
	c.Eq("claude-sonnet-5", spec.Claude.Model, "Model")
	c.Eq("sess-live-sniffed", spec.Claude.ResumeSession, "ResumeSession")
	c.Eq("bypassPermissions", spec.Claude.PermissionMode, "PermissionMode")
}

// TestHandleClaudeAbort_DarajaChildTakesTheRestartBranch proves the branch
// predicate: a child whose snapshot carries rafiki/executor (set only by
// claudeRunner's daraja path, never the local-subprocess fallback) must be
// refused for lack of a wired daraja pool rather than silently falling
// through to the local-subprocess Interrupt()+wait+Resume dance, which would
// hang forever waiting on a process that will never report Exited the way a
// daraja-routed child's relay stream does.
func TestHandleClaudeAbort_DarajaChildTakesTheRestartBranch(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	dir := t.TempDir()
	script := filepath.Join(dir, "fakeclaude.sh")
	c.NoError(os.WriteFile(script, []byte("#!/bin/bash\nprintf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"sess-1\",\"model\":\"claude-sonnet-5\"}'\ncat >/dev/null\n"), 0o755), "write fake claude")

	req := protocol.SpawnRequest{Kind: "claude", Cwd: t.TempDir(), PiBinary: script, NoSession: true}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := ctrl.Spawn(ctx, req, users.Identity{})
	c.NoError(err, "spawn claude")
	// Stamp the label a real daraja launch would have set (claudeRunner), on
	// a child that is actually a local subprocess — sufficient to drive the
	// branch predicate without standing up a real executor+daraja stack.
	c.NoError(ctrl.st.Update(res.ChildID, func(s *childstore.Session) {
		if s.Labels == nil {
			s.Labels = map[string]string{}
		}
		s.Labels["rafiki/executor"] = "01test0000000000000000000"
	}), "stamp label")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ch, ok := ctrl.cm.Get(res.ChildID); ok && ch.Metadata().SessionID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	err = ctrl.Send(res.ChildID, []byte(`{"type":"abort"}`))
	c.Error(err, "want an error: no daraja pool is wired in this test controller")
	c.Eq("daraja pool not wired", err.Error(), "err")
}

// TestBuildDarajaAbortSpec_CarriesArgvShapedRestartFields pins the
// argv-shaped restart fields the abort spec must round-trip from the snapshot:
// daraja rebuilds the child's argv from this spec on every Restart, so
// dropping AppendSystemPrompt, ExtraArgs or WorkspaceTools here silently
// restarts the child without the system-prompt appendix, the operator flags or
// the workspace-tools mode it was launched with — and a rafiki-mode child
// restarted native gets its built-in file and shell tools back while its MCP
// replacements stay served, which nothing reports. (The launch-only block —
// proxy URL/token, passthrough, auto-compact, record-requests — stays
// deliberately omitted: Restart never rebuilds the environment, only argv;
// ENABLE_TOOL_SEARCH=false is an environment decision for the same reason.)
func TestBuildDarajaAbortSpec_CarriesArgvShapedRestartFields(t *testing.T) {
	c := assert.NewCollecting(t)
	snap := childstore.Snapshot{
		Model:              "claude-sonnet-5",
		AppendSystemPrompt: "be terse",
		ExtraArgs:          []string{"--foo", "bar"},
		WorkspaceTools:     protocol.WorkspaceToolsRafiki,
	}
	spec := buildDarajaAbortSpec(snap, "sess-live-sniffed")

	c.Require().NotNil(spec.Claude, "Claude params must not be nil")
	c.Eq("be terse", spec.Claude.AppendSystemPrompt, "AppendSystemPrompt")
	c.EqDiff([]string{"--foo", "bar"}, spec.Claude.ExtraArgs, "ExtraArgs")
	c.Eq(protocol.WorkspaceToolsRafiki, spec.Claude.WorkspaceTools, "WorkspaceTools")
}

// loggingClaudeScript logs "<pid> <stdin line>" without echoing any user
// message, keeping the delivery unacknowledged. A resume reports the same
// session id, and records the actual --resume argument before emitting init
// so tests can distinguish resuming from a second cold spawn.
func loggingClaudeScript(t *testing.T, log string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fakeclaude.sh")
	body := "#!/bin/bash\n" +
		"SID=fresh\nprev=\n" +
		"for a in \"$@\"; do\n" +
		"  if [ \"$prev\" = \"--resume\" ]; then\n" +
		"    SID=$a\n" +
		"    printf '%s\\n' \"$SID\" > '" + log + ".resume'\n" +
		"  fi\n" +
		"  prev=$a\n" +
		"done\n" +
		"printf '%s\\n' \"{\\\"type\\\":\\\"system\\\",\\\"subtype\\\":\\\"init\\\",\\\"session_id\\\":\\\"$SID\\\",\\\"model\\\":\\\"claude-opus-4-8\\\"}\"\n" +
		"while IFS= read -r line; do printf '%s %s\\n' \"$$\" \"$line\" >> '" + log + "'; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script
}

// logLinesFrom returns the logged stdin lines written by the process with pid.
func logLinesFrom(t *testing.T, log string, pid int) []string {
	t.Helper()
	raw, err := os.ReadFile(log)
	if os.IsNotExist(err) {
		return nil
	}
	assert.NewAborting(t).NoError(err, "read stdin log")
	prefix := strconv.Itoa(pid) + " "
	var out []string
	for _, l := range strings.Split(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(l, prefix); ok {
			out = append(out, rest)
		}
	}
	return out
}

// TestClaudeAbortResendsMessagesTheChildNeverTookIntoAContext: a message queued
// behind a running turn is consumed on its stdin write, so the abort's
// interrupt-and-resume would otherwise throw it away with the dead process.
// The messages go back as ONE prompt to the resumed child, each labelled.
func TestClaudeAbortResendsMessagesTheChildNeverTookIntoAContext(t *testing.T) {
	ck := assert.NewAborting(t)
	log := filepath.Join(t.TempDir(), "stdin.log")
	ctrl := newTestController(t)
	ctrl.inbox = ctrl.newInboxQueue(inbox.NewMemory())
	childID := spawnClaudeTestChild(t, ctrl, loggingClaudeScript(t, log))

	before, ok := ctrl.cm.Get(childID)
	ck.True(ok, "child %s not live", childID)
	pidBefore := before.PID()

	ctx := context.Background()
	for _, text := range []string{"queued-one", "queued-two"} {
		_, err := ctrl.acceptAndDeliver(ctx, inbox.Inbound{ChildID: childID, Mode: inbox.ModeSteer, Text: text})
		ck.NoError(err, "send %s", text)
	}
	awaitWithin(t, 5*time.Second, "both messages reach the first process", func() bool {
		return len(logLinesFrom(t, log, pidBefore)) == 2
	})

	ck.NoError(ctrl.Send(childID, []byte(`{"type":"abort"}`)), "send abort")

	after := assertResumedClaude(t, ctrl, childID, before, log)

	var got []string
	awaitWithin(t, 5*time.Second, "the resumed process receives the undelivered messages", func() bool {
		got = logLinesFrom(t, log, after.PID())
		return len(got) > 0
	})
	ck.Eq(1, len(got), "undelivered messages must arrive as ONE frame, got %v", got)
	for _, want := range []string{"queued-one", "queued-two", string(inject.KindUndelivered)} {
		ck.True(strings.Contains(got[0], want), "resent frame lacks %q: %s", want, got[0])
	}
	ck.True(strings.Index(got[0], "queued-one") < strings.Index(got[0], "queued-two"), "order lost: %s", got[0])
}

// TestClaudeAbortWithNothingOutstandingSendsNothing: an abort with no undelivered
// message must not invent a prompt for the resumed child.
func TestClaudeAbortWithNothingOutstandingSendsNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	log := filepath.Join(t.TempDir(), "stdin.log")
	ctrl := newTestController(t)
	rec := &acceptRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)
	childID := spawnClaudeTestChild(t, ctrl, loggingClaudeScript(t, log))

	before, ok := ctrl.cm.Get(childID)
	ck.True(ok, "child %s not live", childID)
	ck.NoError(ctrl.Send(childID, []byte(`{"type":"abort"}`)), "send abort")

	after := assertResumedClaude(t, ctrl, childID, before, log)
	// Any resend has to queue its row before the synchronous abort returns.
	ck.Empty(rec.accepted(), "abort with no outstanding messages must queue nothing")
	ck.Empty(logLinesFrom(t, log, after.PID()), "resumed child was sent an unrequested prompt")
}

// awaitWithin fails the test unless cond turns true within d.
func awaitWithin(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", d, what)
}
