package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui/session"
	"go.graveland.dev/rafiki/pkg/users"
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
		snap, exists := ctrl.st.Get(res.ChildID)
		return ok && exists && snap.SessionID != "" && ch.Metadata().SessionID == snap.SessionID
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
	after := assertClaudeReplacement(t, c, childID, before, log)
	ck.Eq("resume probe", promptClaudeReplacement(t, c, after, log))
}

// Send(abort) returns after registration, not after init: a resumed Claude
// is ready on spawn but does not emit init until it reads a prompt.
func assertClaudeReplacement(t *testing.T, c *Controller, id string, before *child.Child, log string) *child.Child {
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
	var args []byte
	awaitWithin(t, 5*time.Second, "replacement records its --resume argument", func() bool {
		var err error
		args, err = os.ReadFile(log + ".resume")
		if !os.IsNotExist(err) {
			ck.NoError(err)
		}
		return len(args) > 0
	})
	ck.Eq("fresh", before.Metadata().SessionID, "initial Claude session id")
	ck.Eq("--resume fresh\n", string(args), "exact resume argv")
	return after
}

func promptClaudeReplacement(t *testing.T, c *Controller, after *child.Child, log string) string {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Empty(after.Metadata().SessionID, "replacement must not init without a prompt")
	ck.Empty(logLinesFrom(t, log, after.PID()), "replacement was sent an unrequested prompt")
	ck.NoError(c.Send(after.ID, []byte(`{"type":"prompt","message":"resume probe"}`)))
	return firstClaudePromptAndInit(t, after, log)
}

// The process's own ordered trace witnesses the stdin read before init, not
// merely the controller's enqueue or an eventual session-id snapshot.
func firstClaudePromptAndInit(t *testing.T, after *child.Child, log string) string {
	t.Helper()
	ck := assert.NewAborting(t)
	awaitWithin(t, 5*time.Second, "replacement Claude init after reading its first prompt", func() bool {
		return after.Metadata().SessionID != ""
	})
	lines := logLinesFrom(t, log, after.PID())
	ck.Require().Eq(2, len(lines), "want exactly one stdin frame followed by init, got %v", lines)
	ck.Eq("init", lines[1], "replacement must emit init after reading the prompt")
	ck.Eq("fresh", after.Metadata().SessionID, "replacement must report the same session id")
	select {
	case <-after.Done():
		t.Fatal("replacement exited after abort")
	default:
	}
	var frame struct {
		Type    string `json:"type"`
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"message"`
	}
	ck.Require().NoError(json.Unmarshal([]byte(lines[0]), &frame), "decode the actual stdin frame")
	ck.Eq("user", frame.Type)
	ck.Eq("user", frame.Message.Role)
	return frame.Message.Content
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

// loggingClaudeScript records stdin and init in process order. It never echoes
// a user message back, so a prompt on the interrupted launch stays unacknowledged.
func loggingClaudeScript(t *testing.T, log string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fakeclaude.sh")
	body := `#!/bin/bash
set -e
log=` + "'" + strings.ReplaceAll(log, "'", "'\\''") + "'" + `
SID=fresh
resumed=false
while (($#)); do
  if [[ $1 == --resume ]]; then
    SID=$2
    printf '%s %s\n' "$1" "$2" >> "$log.resume"
    resumed=true
    shift
  fi
  shift
done
emit_init() {
  printf '%s init\n' "$$" >> "$log"
  printf '{"type":"system","subtype":"init","session_id":"%s","model":"claude-opus-4-8"}\n' "$SID"
}
if ! $resumed; then emit_init; fi
while IFS= read -r line; do
  printf '%s %s\n' "$$" "$line" >> "$log"
  if $resumed; then
    emit_init
    resumed=false
  fi
done
`
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script
}

// logLinesFrom returns the stdin frames and init marker for one process.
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

	before := sendClaudeAbortInputs(t, ctrl, childID, log)
	ck.NoError(ctrl.Send(childID, []byte(`{"type":"abort"}`)), "send abort")
	after := assertClaudeReplacement(t, ctrl, childID, before, log)
	assertClaudeAbortResend(t, firstClaudePromptAndInit(t, after, log))
}

func sendClaudeAbortInputs(t *testing.T, ctrl *Controller, id, log string) *child.Child {
	t.Helper()
	ck := assert.NewAborting(t)
	before, ok := ctrl.cm.Get(id)
	ck.True(ok, "child %s not live", id)
	for _, text := range []string{"queued-one", "queued-two"} {
		_, err := ctrl.acceptAndDeliver(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModeSteer, Text: text})
		ck.NoError(err, "send %s", text)
	}
	awaitWithin(t, 5*time.Second, "both messages reach the first process", func() bool {
		return len(logLinesFrom(t, log, before.PID())) == 3 // initial init + two messages
	})
	return before
}

func assertClaudeAbortResend(t *testing.T, got string) {
	t.Helper()
	ck := assert.NewAborting(t)
	kind, body, ok := inject.Classify(got)
	ck.Require().True(ok, "resent frame must carry an injection envelope: %s", got)
	ck.Eq(inject.KindUndelivered, kind)
	for _, want := range []string{"queued-one", "queued-two"} {
		ck.True(strings.Contains(body, want), "resent frame lacks %q: %s", want, got)
	}
	ck.True(strings.Index(body, "queued-one") < strings.Index(body, "queued-two"), "order lost: %s", got)
}

// abortChildStore observes the guard without substituting its answer. The
// seam runs on the abort caller's stack, after the interrupted launch was
// removed and while Resume holds the lifecycle claim.
type abortChildStore struct {
	*childstoredb.Store
	check func(context.Context, string) (bool, error)
}

func (s *abortChildStore) IsClosed(ctx context.Context, id string) (bool, error) {
	return s.check(ctx, id)
}

func TestClaudeAbortWithDurableChildStore(t *testing.T) {
	pool := scratchPool(t)
	for _, mode := range []string{"open", "closed", "read-error"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := newTestController(t)
			ctrl.daemonID = newChildID()
			store := childstoredb.New(pool)
			children := &abortChildStore{Store: store, check: store.IsClosed}
			ctrl.children = children
			db := inboxdb.New(pool)
			ctrl.inbox = ctrl.newInboxQueue(db)
			log := filepath.Join(t.TempDir(), "stdin.log")
			id := spawnClaudeTestChild(t, ctrl, loggingClaudeScript(t, log))
			before := sendClaudeAbortInputs(t, ctrl, id, log)

			var checks []string
			children.check = func(ctx context.Context, childID string) (bool, error) {
				checks = append(checks, childID)
				_, live := ctrl.cm.Get(id)
				ck.False(live, "tombstone guard must run after the interrupted launch is removed")
				var status, session string
				ck.Require().NoError(pool.QueryRow(ctx, `SELECT status, session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&status, &session))
				ck.Eq(string(protocol.StatusExited), status)
				ck.Eq("fresh", session)
				switch mode {
				case "closed":
					// Model a committed tombstone still unknown to the controller.
					ck.Require().NoError(store.Delete(ctx, id))
				case "read-error":
					// Fail the real store call, without disabling inbox writes.
					canceled, cancel := context.WithCancel(ctx)
					cancel()
					ctx = canceled
				}
				return store.IsClosed(ctx, childID)
			}

			err := ctrl.Send(id, []byte(`{"type":"abort"}`))
			ck.EqDeep([]string{id}, checks, "abort must check this child's durable tombstone")
			closed, readErr := store.IsClosed(t.Context(), id)
			ck.Require().NoError(readErr)
			ck.Eq(mode == "closed", closed)
			pending, pendingErr := db.Pending(t.Context(), id)
			ck.Require().NoError(pendingErr)
			if mode == "open" {
				ck.Require().NoError(err, "abort and resume with an open row")
				after := assertClaudeReplacement(t, ctrl, id, before, log)
				assertClaudeAbortResend(t, firstClaudePromptAndInit(t, after, log))
				ck.Empty(pending, "successful resend consumes the durable inbox row")
				return
			}
			if mode == "closed" {
				refusal := controllerError(t, err)
				ck.Eq(protocol.ErrNotResumable, refusal.Code)
				ck.Eq("child has been closed: "+id, refusal.Message)
			} else {
				ck.True(errors.Is(err, context.Canceled), "abort must surface the failed tombstone read: %v", err)
			}
			_, live := ctrl.cm.Get(id)
			ck.False(live, "a refused relaunch must not register a replacement")
			ck.Eq(protocol.StatusExited, mustSnapshot(t, ctrl, id).Status)
			_, statErr := os.Stat(log + ".resume")
			ck.True(os.IsNotExist(statErr), "no replacement may run: %v", statErr)
			ck.Require().Eq(1, len(pending), "a refused relaunch must park one durable resend")
			ck.Eq(inbox.ModePrompt, pending[0].Mode)
			assertClaudeAbortResend(t, pending[0].Text)
		})
	}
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

	after := assertClaudeReplacement(t, ctrl, childID, before, log)
	// Any resend has to queue its row before the synchronous abort returns.
	ck.Empty(rec.accepted(), "abort with no outstanding messages must queue nothing")
	ck.Eq("resume probe", promptClaudeReplacement(t, ctrl, after, log))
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

// A real stdout init has reached live Metadata but has not been accepted by
// the controller. Exercise both dispatch branches at that precise boundary.
func TestClaudeAbortRefusesUnconfirmedLiveSession(t *testing.T) {
	for _, transport := range []string{"local", "hosted"} {
		t.Run(transport, func(t *testing.T) {
			f := newClaudeRelaunchGuardFixture(t, transport == "hosted", "accepted", "other")
			f.assertRefused(t, f.ctrl.handleClaudeAbort(f.before.ChildID), unconfirmedClaudeSession)
		})
	}
}

func TestClaudeAbortRefusesBeforeSessionEstablished(t *testing.T) {
	for _, transport := range []string{"local", "hosted"} {
		t.Run(transport, func(t *testing.T) {
			f := newClaudeRelaunchGuardFixture(t, transport == "hosted", "", "")
			f.assertRefused(t, f.ctrl.handleClaudeAbort(f.before.ChildID), "cannot relaunch claude child before its session is established")
		})
	}
}

func TestClaudeRelaunchSessionRefusesEndingWithMatchingToken(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newClaudeRelaunchGuardFixture(t, false, "accepted", "accepted")
	// A matching token alone ordinarily admits relaunch. Only the ending
	// flag makes the same snapshot and child unsafe to restart.
	token, err := f.ctrl.claudeRelaunchSession(f.ch, f.before)
	ck.NoError(err)
	ck.Eq("accepted", token)
	f.ctrl.sessionIDEnded.Store(f.before.ChildID, struct{}{})
	token, err = f.ctrl.claudeRelaunchSession(f.ch, f.before)
	ck.Empty(token)
	f.assertRefused(t, err, unconfirmedClaudeSession)
}

func TestClaudeHostedModelRefusesUnconfirmedLiveSession(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newClaudeRelaunchGuardFixture(t, true, "accepted", "other")
	handled, err := f.ctrl.handleSlashCommand(t.Context(), inbox.Inbound{
		ChildID: f.before.ChildID, Mode: inbox.ModePrompt, Text: "/model claude-opus-4-6",
	})
	ck.True(handled, "the slash command must not fall through to the inbox")
	f.assertRefused(t, err, unconfirmedClaudeSession)
}

const unconfirmedClaudeSession = "cannot relaunch claude child with an unconfirmed session id"

// A negative control that reaches local Interrupt must fail immediately. A
// real signal would send the abort path into its exit wait while OnMeta is
// parked by the fixture. No real teardown is needed to test admission.
type claudeRelaunchGuardRunner struct {
	child.Runner
	interrupted bool
}

func (r *claudeRelaunchGuardRunner) Interrupt() error {
	r.interrupted = true
	return errors.New("unexpected interrupt after relaunch admission")
}

type claudeRelaunchGuardFixture struct {
	ctrl   *Controller
	before childstore.Snapshot
	ch     *child.Child
	runner *claudeRelaunchGuardRunner
	writes *recordingChildStore
	gen    uint64
	meta   child.SnifferMetadata
	status protocol.Status
}

func newClaudeRelaunchGuardFixture(t *testing.T, hosted bool, recorded, live string) claudeRelaunchGuardFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	const id = "c_relaunch-guard"
	writes := &recordingChildStore{}
	c := &Controller{st: childstore.New(), cm: newChildManager(), children: writes}
	sess := &childstore.Session{
		ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusIdle, SessionID: recorded,
		Provider: "anthropic", Model: "claude-sonnet-4-6",
		Labels: map[string]string{"rafiki/provider": "anthropic", "rafiki/model": "claude-sonnet-4-6"},
	}
	if hosted {
		sess.Labels["rafiki/executor"] = "fixture"
		// No relay: reaching Restart would retire the pending delivery and
		// return a different error, not the admission refusal.
		c.darajaPool = darajapool.New(darajapool.NewRegistry())
	}
	seen, release := make(chan struct{}), make(chan struct{})
	spec := child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), Provider: child.ClaudeProvider{}, PiBinary: "/bin/sh"}
	spec.Argv = []string{"-c", "cat >/dev/null"}
	if live != "" {
		spec.Argv = []string{"-c", `printf '{"type":"system","subtype":"init","session_id":"%s"}\n' "$1"; cat >/dev/null`, "fixture", live}
		spec.OnMeta = func(child.SnifferMetadata) {
			close(seen)
			<-release
		}
	}
	process, err := child.NewProcessRunner(spec)
	ck.NoError(err)
	runner := &claudeRelaunchGuardRunner{Runner: process}
	spec.Runner = runner
	ch, err := child.Spawn(t.Context(), spec)
	ck.NoError(err)
	t.Cleanup(func() {
		close(release)
		_, _ = ch.Shutdown(time.Second, time.Second)
	})
	if live != "" {
		select {
		case <-seen:
		case <-time.After(5 * time.Second):
			t.Fatal("init never reached metadata hook")
		}
	}
	select {
	case <-ch.Idle():
	case <-time.After(5 * time.Second):
		t.Fatal("Claude fixture did not reach idle")
	}
	ck.Eq(live, ch.Metadata().SessionID)
	sess.PID = ch.PID()
	c.st.Insert(sess)
	c.cm.Add(id, ch)
	gen := c.claudeDeliveries.beginLaunch(id)
	_, ok := c.claudeDeliveries.register(id, "pending-delivery", "row", "pending", nil, false)
	ck.True(ok)
	before, ok := c.st.Get(id)
	ck.True(ok)
	return claudeRelaunchGuardFixture{ctrl: c, before: before, ch: ch, runner: runner, writes: writes, gen: gen, meta: ch.Metadata(), status: ch.Status()}
}

func (f claudeRelaunchGuardFixture) assertRefused(t *testing.T, err error, message string) {
	t.Helper()
	ck := assert.NewAborting(t)
	id := f.before.ChildID
	ck.False(f.runner.interrupted, "refusal must not signal the child")
	writes, writeErr := f.writes.List(t.Context())
	ck.NoError(writeErr)
	ck.Empty(writes, "refusal must not persist child metadata, even transiently before rollback")
	stored, ok := f.ctrl.st.Get(id)
	ck.True(ok)
	ck.EqDeep(f.before, stored, "refusal must leave the child snapshot unchanged")
	live, ok := f.ctrl.cm.Get(id)
	ck.True(ok)
	ck.Eq(f.ch, live, "refusal must not replace the child")
	ck.Eq(f.before.PID, live.PID())
	ck.Eq(f.status, live.Status(), "refusal must not start teardown")
	ck.EqDeep(f.meta, live.Metadata(), "refusal must leave live metadata unchanged")
	select {
	case <-live.Done():
		t.Fatal("refusal must leave the original process running")
	default:
	}
	f.ctrl.claudeDeliveries.mu.Lock()
	outstanding := f.ctrl.claudeDeliveries.outstandingLocked(id, f.gen).messages
	aborting := f.ctrl.claudeDeliveries.aborting[id]
	f.ctrl.claudeDeliveries.mu.Unlock()
	ck.False(aborting, "refusal must not arm abort")
	ck.EqDeep([]undelivered{{text: "pending", rowID: "row"}}, outstanding, "refusal must not retire outstanding deliveries")
	ck.Eq(protocol.ErrInvalidArgs, controllerError(t, err).Code)
	ck.Eq(message, err.Error())
}

// Pause the real first controller abort inside Interrupt, not at a sampled
// status. Let a second abort reach the same controller and verify no second
// signal and no change to the first carry, then allow the first to finish.
func TestClaudeConcurrentLocalAbortRefusesAndKeepsCarry(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	r := &gatedAbortRunner{clearBlockedInput: clearBlockedInput{writing: make(chan struct{})}, entered: make(chan struct{}), release: make(chan struct{}, 1)}
	defer close(r.release)
	id := newChildID()
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, SessionID: "A", Status: protocol.StatusIdle, Cwd: t.TempDir()})
	spec := child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), Runner: r, Provider: child.ClaudeProvider{}}
	gen := c.installChildHooks(&spec, protocol.KindClaude)
	ch, err := child.Spawn(t.Context(), spec)
	ck.Require().NoError(err)
	defer func() { _ = r.Terminate(); _, _ = ch.Shutdown(time.Second, time.Second); c.cm.Remove(id) }()
	c.cm.Add(id, ch)
	c.claudeDeliveries.attach(ch, gen)
	first := make(chan error, 1)
	go func() { first <- c.handleClaudeAbort(id) }()
	select {
	case <-r.entered:
	case <-time.After(time.Second):
		t.Fatal("first abort never reached Interrupt")
	}
	c.claudeDeliveries.register(id, "u", "row", "ordinary", nil, false)
	c.claudeDeliveries.endLaunch(id, ch) // teardown captured input while first abort waits
	err = c.handleClaudeAbort(id)
	ck.Eq(protocol.ErrInvalidArgs, controllerError(t, err).Code)
	ck.Eq("Claude abort already in progress", err.Error())
	ck.Eq(1, r.interrupts.Load())
	c.claudeDeliveries.mu.Lock()
	got := c.claudeDeliveries.carried[id]
	c.claudeDeliveries.mu.Unlock()
	ck.EqDeep([]undelivered{{rowID: "row", text: "ordinary"}}, got.messages)
	r.release <- struct{}{}
	ck.ErrorIs(<-first, errInterruptedFixture)
}

var errInterruptedFixture = errors.New("fixture interrupt refused")

type gatedAbortRunner struct {
	clearBlockedInput
	entered, release chan struct{}
	interrupts       atomic.Int32
}

func (r *gatedAbortRunner) Interrupt() error {
	if r.interrupts.Add(1) == 1 {
		close(r.entered)
		<-r.release
	}
	return errInterruptedFixture
}

func TestClaudeExitClearDiagnosticAppendsBeforeMarkExited(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	r := &clearBlockedInput{writing: make(chan struct{})}
	ch := installClearRunner(t, c, r)
	c.claudeDeliveries.register(ch.ID, "u", "row", "/clear", nil, true)
	logs := &observedClearExitAppend{Memory: eventlog.NewMemory(), status: make(chan protocol.Status, 1), c: c}
	c.evlog = logs
	ck.NoError(r.Terminate())
	select {
	case <-ch.Done():
	case <-time.After(time.Second):
		t.Fatal("runner still alive")
	}
	c.handleChildExit(ch.ID, ch)
	select {
	case status := <-logs.status:
		ck.NotEq(protocol.StatusExited, status, "diagnostic appends before MarkExited")
	default:
		t.Fatal("no diagnostic append")
	}
}

type observedClearExitAppend struct {
	*eventlog.Memory
	status chan protocol.Status
	c      *Controller
}

func (s *observedClearExitAppend) Append(ctx context.Context, id string, ev *rafikiv1.Event) (int32, error) {
	if ev.GetError().GetCode() == "claude_clear_outcome_unknown" {
		snap, _ := s.c.st.Get(id)
		s.status <- snap.Status
	}
	return s.Memory.Append(ctx, id, ev)
}

func TestClaudeHostedRetirementPrecedesRestartAndSuccessorDisplay(t *testing.T) {
	for _, restartFailed := range []bool{false, true} {
		t.Run(strconv.FormatBool(restartFailed), func(t *testing.T) {
			ck := assert.NewAborting(t)
			const id = "c_hosted"
			h := newClaudeDeliveryHarness(t, id)
			h.launch(t, id)
			h.c.claudeDeliveries.register(id, "u", "clear-row", "/clear", nil, true)
			display := session.New(id)
			restartErr := errors.New("fixture restart rejected")
			err := h.c.restartAfterClaudeRetirement(id, func() error {
				rows, err := h.evlog.Read(t.Context(), id, -1, 10)
				ck.NoError(err)
				ck.Require().Len(rows, 1, "durable diagnostic must precede restart")
				ev, err := rows[0].Decode()
				ck.NoError(err)
				ck.Eq("claude_clear_outcome_unknown", ev.GetError().GetCode())
				ck.True(strings.Contains(ev.GetError().GetMessage(), "execution is unknown after retirement during abort"))
				if restartFailed {
					return restartErr
				}
				// Model an eager successor's first UI event before the RPC returns.
				h.c.publishEvent(id, &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_TurnStart{TurnStart: &rafikiv1.TurnStart{}}})
				return nil
			})
			if restartFailed {
				ck.ErrorIs(err, restartErr)
			} else {
				ck.NoError(err)
			}
			for _, ev := range h.drain() {
				display.Apply(ev)
			}
			if !restartFailed {
				ck.Require().Len(display.Blocks, 2)
				ck.Eq(session.KindAssistant, display.Blocks[1].Kind)
				ck.False(display.Blocks[1].Settled(), "diagnostic must not settle the successor's turn")
			} else {
				ck.Len(display.Blocks, 1, "failed restart must not claim successor or clear completion")
			}
		})
	}
}

func TestClaudeLocalAbortClearDiagnosticBlocksResume(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	c := newTestController(t)
	c.daemonID = newChildID()
	c.children = childstoredb.New(pool)
	c.inboxStore = inboxdb.New(pool)
	c.inbox = c.newInboxQueue(c.inboxStore)
	log := &blockingClearAppend{Store: eventlogdb.New(pool), entered: make(chan struct{}, 1), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(log.release) })
	defer release()
	c.evlog = log
	stdin := filepath.Join(t.TempDir(), "stdin.log")
	id := spawnClaudeTestChild(t, c, loggingClaudeScript(t, stdin))
	old := sendClaudeAbortInputs(t, c, id, stdin)
	row, err := c.acceptAndDeliver(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/clear"})
	ck.Require().NoError(err)
	awaitWithin(t, 5*time.Second, "clear reached dying process", func() bool { return len(logLinesFrom(t, stdin, old.PID())) == 4 })
	done := make(chan error, 1)
	go func() { done <- c.handleClaudeAbort(id) }()
	select {
	case <-log.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("abort never attempted diagnostic append")
	}
	ck.NotEq(protocol.StatusExited, mustSnapshot(t, c, id).Status, "local abort diagnostic must block MarkExited")
	if mustSnapshot(t, c, id).Status != protocol.StatusExited {
		_, err = c.Resume(t.Context(), id, "")
		ck.Eq(protocol.ErrNotResumable, controllerError(t, err).Code, "concurrent resume cannot start while append is blocked")
	}
	release()
	select {
	case err := <-done:
		ck.Require().NoError(err)
	case <-time.After(10 * time.Second):
		t.Fatal("abort did not finish")
	}
	replacement := assertClaudeReplacement(t, c, id, old, stdin)
	got := firstClaudePromptAndInit(t, replacement, stdin)
	assertClaudeAbortResend(t, got)
	ck.False(strings.Contains(got, "/clear"))
	rows, err := log.Read(t.Context(), id, -1, 100)
	ck.Require().NoError(err)
	diagnostic, exit, count := int32(-1), int32(-1), 0
	for _, r := range rows {
		ev, err := r.Decode()
		ck.Require().NoError(err)
		ck.NotEq(row, ev.GetMessageDelivered().GetMessageId())
		if ev.GetError().GetCode() == "claude_clear_outcome_unknown" {
			count++
			diagnostic = r.Ordinal
			ck.True(strings.Contains(ev.GetError().GetMessage(), row))
		}
		if ev.GetChildExited() != nil {
			exit = r.Ordinal
		}
	}
	ck.Eq(1, count)
	ck.True(diagnostic >= 0 && diagnostic < exit, "durable diagnostic precedes exit")
}

type blockingClearAppend struct {
	*eventlogdb.Store
	entered chan struct{}
	release chan struct{}
}

func (s *blockingClearAppend) Append(ctx context.Context, id string, ev *rafikiv1.Event) (int32, error) {
	if ev.GetError().GetCode() == "claude_clear_outcome_unknown" {
		s.entered <- struct{}{}
		select {
		case <-s.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return s.Store.Append(ctx, id, ev)
}

func TestClaudeDarajaAbortDiagnosticPrecedesRestartRPC(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	pool := scratchPool(t)
	log := eventlogdb.New(pool)
	c.evlog = log
	id := newChildID()
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusIdle, SessionID: "A", Labels: map[string]string{"rafiki/executor": "hosted"}})
	type observed struct {
		rows []eventlog.Record
		err  error
	}
	atRPC := make(chan observed, 1)
	dir := t.TempDir()
	bin := filepath.Join(dir, "claude")
	ck.Require().NoError(os.WriteFile(bin, []byte("#!/bin/sh\ncat >/dev/null\n"), 0o700))
	runner := initDaraja(t, c, id, bin, dir, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == darajapbconnect.DarajaServiceRestartProcedure {
				rows, err := log.Read(r.Context(), id, -1, 20)
				atRPC <- observed{rows, err}
			}
			next.ServeHTTP(w, r)
		})
	})
	spec := child.SpawnSpec{ChildID: id, Cwd: dir, Runner: runner, Provider: child.ClaudeProvider{}}
	gen := c.installChildHooks(&spec, protocol.KindClaude)
	ch, err := child.Spawn(t.Context(), spec)
	ck.Require().NoError(err)
	defer func() { _, _ = ch.Shutdown(time.Second, time.Second); c.cm.Remove(id) }()
	c.cm.Add(id, ch)
	c.claudeDeliveries.attach(ch, gen)
	c.claudeDeliveries.register(id, "u", "clear-row", "/clear", nil, true)
	ck.Require().NoError(c.handleDarajaClaudeAbort(id, ch, mustSnapshot(t, c, id)))
	select {
	case got := <-atRPC:
		ck.Require().NoError(got.err)
		ck.Require().Len(got.rows, 1, "durable diagnostic must precede real Restart RPC")
		ev, err := got.rows[0].Decode()
		ck.Require().NoError(err)
		ck.Eq("claude_clear_outcome_unknown", ev.GetError().GetCode())
	default:
		t.Fatal("actual Restart RPC was not observed")
	}
}
