package main

import (
	"context"

	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// argvLoggingClaude is a fake claude that appends its argv to a log on every
// launch, so a test can read back exactly what a restart ran with.
func argvLoggingClaude(t *testing.T) (script, log string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "fakeclaude.sh")
	log = filepath.Join(dir, "argv.log")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + log + "\n" +
		"SID=fresh MODEL=claude-opus-4-8\n" +
		"for a in \"$@\"; do case \"$prev\" in --resume) SID=$a;; --model) MODEL=$a;; esac; prev=\"$a\"; done\n" +
		"printf '%s\\n' \"{\\\"type\\\":\\\"system\\\",\\\"subtype\\\":\\\"init\\\",\\\"session_id\\\":\\\"$SID\\\",\\\"model\\\":\\\"$MODEL\\\"}\"\n" +
		"while IFS= read -r line; do :; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, log
}

func modelCommand(childID, text string) inbox.Inbound {
	return inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: text}
}

// /model on a claude child rewrites the stored model and relaunches the process
// under the same child id, resuming the same session with the new --model.
func TestSlashModelRestartsClaudeOnTheNewModel(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := argvLoggingClaude(t)
	c, id := newClaudeTestChild(t, script)
	before, _ := c.cm.Get(id)
	pidBefore := before.PID()

	handled, err := c.handleSlashCommand(t.Context(), modelCommand(id, "/model anthropic/claude-sonnet-5"))
	ck.Require().NoError(err, "/model")
	ck.True(handled, "/model is executed here and queues nothing")

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if ch, ok := c.cm.Get(id); ok && ch.PID() != pidBefore && ch.Status() == protocol.StatusIdle {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The store snapshot is written asynchronously, so it can lag the pid change
	// above under load; poll it rather than reading it once.
	var model string
	for modelDeadline := time.Now().Add(8 * time.Second); time.Now().Before(modelDeadline); time.Sleep(20 * time.Millisecond) {
		snap, ok := c.st.Get(id)
		if !ok {
			continue
		}
		if model = snap.Model; model == "claude-sonnet-5" {
			break
		}
	}
	ck.Eq("claude-sonnet-5", model, "the stored model carries the bare id")

	// The fake logs its argv as its first act, which can trail the pid change
	// the loop above waits on.
	var lines []string
	for logDeadline := time.Now().Add(5 * time.Second); time.Now().Before(logDeadline); time.Sleep(20 * time.Millisecond) {
		raw, err := os.ReadFile(argvLog)
		ck.Require().NoError(err, "read argv log")
		lines = strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) >= 2 {
			break
		}
	}
	ck.Require().Len(lines, 2, "launches: spawn + restart")
	ck.StrContains(lines[1], "--model claude-sonnet-5", "the restart runs on the new model")
	ck.StrContains(lines[1], "--resume fresh", "the restart resumes the same session")
}

// Everything a restart cannot carry is refused, naming the fork, and leaves the
// model untouched.
func TestSlashModelRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		line     string
		oldModel string
		ctxID    *server.Identity
		wantCode string
	}{
		"another provider":       {"/model openrouter/z-ai/glm-5.3-flash", "claude-opus-5", nil, protocol.ErrInvalidArgs},
		"tier alias":             {"/model anthropic/opus-latest", "claude-opus-5", nil, protocol.ErrInvalidArgs},
		"no argument":            {"/model", "claude-opus-5", nil, protocol.ErrInvalidArgs},
		"launched non-anthropic": {"/model claude-sonnet-5", "z-ai/glm-5.3-flash", nil, protocol.ErrInvalidArgs},
		"child credential": {"/model claude-sonnet-5", "claude-opus-5",
			&server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_other"}, protocol.ErrPermissionDenied},
	} {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl, rec, _ := slashFixture(t)
			id := spawnTestChild(t, ctrl, nil)
			ck.NoError(ctrl.st.Update(id, func(s *childstore.Session) { s.Model = tc.oldModel }), "seed model")

			ctx := t.Context()
			if tc.ctxID != nil {
				ctx = server.WithIdentity(ctx, tc.ctxID)
			}
			_, err := ctrl.connectInbox().Accept(ctx, modelCommand(id, tc.line))
			var ce *connectapi.ControllerError
			ck.Require().True(errors.As(err, &ce), "Accept(%q) = %v; want a coded error", tc.line, err)
			ck.Eq(tc.wantCode, ce.Code, "error code")
			snap, _ := ctrl.st.Get(id)
			ck.Eq(tc.oldModel, snap.Model, "a refused /model leaves the model alone")
			ck.Empty(rec.accepted(), "a refused /model queues nothing")
		})
	}
}

// A restart that cannot start puts the old model back: the stored model must
// stay the one the process last ran on.
func TestSlashModelRestoresTheModelWhenTheRestartFails(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, _, _ := slashFixture(t)
	ctrl.st.Insert(&childstore.Session{ChildID: "c_gone", Kind: protocol.KindClaude, Status: protocol.StatusIdle, Model: "claude-opus-5"})

	_, err := ctrl.connectInbox().Accept(t.Context(), modelCommand("c_gone", "/model claude-sonnet-5"))
	ck.Error(err, "no live process to restart")
	snap, _ := ctrl.st.Get("c_gone")
	ck.Eq("claude-opus-5", snap.Model, "model restored after a failed restart")
}

// A fundi child has no in-place switch: the cockpit forks it instead.
func TestSlashModelIsRefusedForFundi(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, rec, _ := slashFixture(t)
	id := spawnFundiChild(t, ctrl)

	_, err := ctrl.connectInbox().Accept(t.Context(), modelCommand(id, "/model claude-sonnet-5"))
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "want a coded error, got %v", err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.Empty(rec.accepted(), "nothing queued")
}

// silentClaude logs its argv and then prints nothing until it is prompted, like
// a claude child resumed after a daemon restart: no system/init, so the live
// process has announced no session id yet.
func silentClaude(t *testing.T) (script, log string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "silentclaude.sh")
	log = filepath.Join(dir, "argv.log")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> " + log + "\n" +
		"while IFS= read -r line; do :; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake")
	return script, log
}

func spawnSilentClaude(t *testing.T, script string) (*Controller, string) {
	t.Helper()
	ctrl := newTestController(t)
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
	}, users.Identity{})
	assert.NewAborting(t).NoError(err, "spawn claude")
	return ctrl, res.ChildID
}

// A child that has not announced a session this run still resumes the one the
// store recorded: /model must not demand a live id the process cannot have yet.
func TestSlashModelResumesTheRecordedSessionWhenNoneIsLive(t *testing.T) {
	ck := assert.NewAborting(t)
	script, argvLog := silentClaude(t)
	c, id := spawnSilentClaude(t, script)
	ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.SessionID = "recorded-sess" }), "record session")
	// Interrupting before the script has run its first line would leave no
	// launch to count.
	for d := time.Now().Add(5 * time.Second); time.Now().Before(d); time.Sleep(10 * time.Millisecond) {
		if raw, _ := os.ReadFile(argvLog); len(raw) > 0 {
			break
		}
	}

	_, err := c.handleSlashCommand(t.Context(), modelCommand(id, "/model claude-sonnet-5"))
	ck.Require().NoError(err, "/model")

	var lines []string
	for d := time.Now().Add(5 * time.Second); time.Now().Before(d); time.Sleep(20 * time.Millisecond) {
		raw, rerr := os.ReadFile(argvLog)
		if os.IsNotExist(rerr) {
			continue
		}
		ck.Require().NoError(rerr, "read argv log")
		lines = strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) >= 2 {
			break
		}
	}
	ck.Require().Len(lines, 2, "launches: spawn + restart")
	ck.StrContains(lines[1], "--resume recorded-sess", "the recorded session is resumed")
	ck.StrContains(lines[1], "--model claude-sonnet-5", "on the new model")
}

// With no session anywhere there is nothing to carry over; say so in /model's
// own words, and leave the model alone.
func TestSlashModelRefusesAChildWithNoSessionAtAll(t *testing.T) {
	ck := assert.NewAborting(t)
	script, _ := silentClaude(t)
	c, id := spawnSilentClaude(t, script)
	before, _ := c.st.Get(id)

	_, err := c.handleSlashCommand(t.Context(), modelCommand(id, "/model claude-sonnet-5"))
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "want a coded error, got %v", err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.StrContains(ce.Message, "no session yet", "message")
	after, _ := c.st.Get(id)
	ck.Eq(before.Model, after.Model, "model untouched")
}

func TestSlashModelConcurrentKillStopsReplacement(t *testing.T) {
	ck := assert.NewAborting(t)
	binary, launches := argvLoggingClaude(t)
	// The old process ignores the interrupt long enough to admit a Kill
	// during model's actual claimed stop. Both paths use the real owned Wait.
	raw, err := os.ReadFile(binary)
	ck.NoError(err)
	ck.NoError(os.WriteFile(binary, []byte(strings.Replace(string(raw), "#!/bin/bash\n", "#!/bin/bash\ntrap '' INT\n", 1)), 0o755))
	c, id := newClaudeTestChild(t, binary)
	old, _ := c.cm.Get(id)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	model := make(chan error, 1)
	go func() { _, err := c.handleSlashCommand(ctx, modelCommand(id, "/model claude-sonnet-5")); model <- err }()
	for old.Status() != protocol.StatusShuttingDown {
		select {
		case err := <-model:
			t.Fatalf("model returned before Kill could overlap: %v", err)
		case <-ctx.Done():
			t.Fatal("never observed shutting_down")
		case <-time.After(5 * time.Millisecond):
		}
	}
	killed := make(chan error, 1)
	go func() { _, err := c.Kill(ctx, id, time.Second, time.Second); killed <- err }()
	select {
	case err := <-model:
		ck.NoError(err)
	case <-ctx.Done():
		t.Fatal("model blocked while Kill contended")
	}
	select {
	case err := <-killed:
		ck.NoError(err)
	case <-ctx.Done():
		t.Fatal("operator Kill did not reconcile replacement")
	}
	_, live := c.cm.Get(id)
	ck.False(live)
	snap, _ := c.st.Get(id)
	ck.Eq(protocol.StatusExited, snap.Status)
	ck.Eq("claude-sonnet-5", snap.Model)
	launched, err := os.ReadFile(launches)
	ck.NoError(err)
	lines := strings.Split(strings.TrimSpace(string(launched)), "\n")
	ck.Len(lines, 2, "the replacement actually ran before Kill ended it")
	ck.StrContains(lines[1], "--model claude-sonnet-5")
}
