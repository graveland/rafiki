package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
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
	spec := buildDarajaAbortSpec(snap, "sess-live-sniffed", nil)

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
	spec := buildDarajaAbortSpec(snap, "sess-live-sniffed", nil)

	c.Require().NotNil(spec.Claude, "Claude params must not be nil")
	c.Eq("be terse", spec.Claude.AppendSystemPrompt, "AppendSystemPrompt")
	c.EqDiff([]string{"--foo", "bar"}, spec.Claude.ExtraArgs, "ExtraArgs")
	c.Eq(protocol.WorkspaceToolsRafiki, spec.Claude.WorkspaceTools, "WorkspaceTools")
}

// TestDarajaClaudeAbortSpecCarriesTheLaunchedToolSelection pins the wave 3
// review's finding: an abort restart rebuilds argv from a fresh ChildSpec, so
// dropping the resolved tool selection silently restores every Claude Code
// server and built-in the launch denied. The selection is the one the process
// was actually launched with, read from the controller's record, and abort
// never runs a new listing to rebuild it.
func TestDarajaClaudeAbortSpecCarriesTheLaunchedToolSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	listed := 0
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		listed++
		return &claudetools.Inventory{Servers: []claudetools.Server{{Name: "claude_ai_Linear"}}}, nil
	}
	tools := []string{"Skill", "WebSearch"}
	sel := &protocol.ClaudeLaunchTools{
		Tools:     &tools,
		StrictMCP: true,
		Deny:      []string{"mcp__claude_ai_Linear", "mcp__notion__search"},
	}
	ctrl.noteLaunchedClaudeTools("c_abort", sel)
	snap := childstore.Snapshot{Model: "claude-sonnet-5", Cwd: t.TempDir(), ClaudeMCPServers: []string{"linear/get_issue"}, ClaudeTools: tools}

	spec := ctrl.darajaClaudeAbortSpec("c_abort", snap, "sess-live-sniffed")
	ck.Require().NotNil(spec.Claude, "Claude params must not be nil")
	ts := spec.Claude.GetToolSelection()
	ck.Require().NotNil(ts, "an abort restart must carry the launched tool selection")
	ck.Require().NotNil(ts.GetTools(), "the tools allowlist must stay present")
	ck.EqDiff(tools, ts.GetTools().GetNames(), "tools")
	ck.True(ts.GetStrictMcp(), "strict mcp config")
	ck.EqDiff([]string{"mcp__claude_ai_Linear", "mcp__notion__search"}, ts.GetDeny(), "deny")
	ck.Eq(0, listed, "an abort restart must never run a new listing")

	// A launch that carried no selection clears the record, so an abort cannot
	// resurrect a previous launch's flags.
	ctrl.noteLaunchedClaudeTools("c_abort", nil)
	ck.Nil(ctrl.launchedClaudeToolSelection("c_abort"), "a nil selection must be recorded as none")
	ck.Nil(ctrl.darajaClaudeAbortSpec("c_abort", snap, "sess-live-sniffed").Claude.GetToolSelection(),
		"a child that launched with no selection must abort with none")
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
