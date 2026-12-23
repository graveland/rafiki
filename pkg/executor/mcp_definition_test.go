// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/sandbox"

	"github.com/multigres/testkit/assert"
)

// mcpTestStream is an in-memory mcpStdioStream: one start message, then EOF,
// and every response frame recorded.
type mcpTestStream struct {
	mu    sync.Mutex
	inbox []*executorpb.MCPStdioRequest
	sent  []*executorpb.MCPStdioResponse
}

func (s *mcpTestStream) Receive() (*executorpb.MCPStdioRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.inbox) == 0 {
		return nil, io.EOF
	}
	m := s.inbox[0]
	s.inbox = s.inbox[1:]
	return m, nil
}

func (s *mcpTestStream) Send(m *executorpb.MCPStdioResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func (s *mcpTestStream) frames() (started *executorpb.MCPStdioStarted, stdout []byte, exit *executorpb.MCPStdioExit) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.sent {
		switch {
		case m.GetStarted() != nil:
			started = m.GetStarted()
		case m.GetStdout() != nil:
			stdout = append(stdout, m.GetStdout().GetData()...)
		case m.GetExit() != nil:
			exit = m.GetExit()
		}
	}
	return started, stdout, exit
}

func mcpStartStream(start *executorpb.MCPStdioStart) *mcpTestStream {
	return &mcpTestStream{inbox: []*executorpb.MCPStdioRequest{{
		Msg: &executorpb.MCPStdioRequest_Start{Start: start},
	}}}
}

func TestMCPDefinitionStartValidation(t *testing.T) {
	srv := NewServer(Options{Root: t.TempDir()})

	cases := []struct {
		name  string
		start *executorpb.MCPStdioStart
		want  string
	}{
		{"both forms", &executorpb.MCPStdioStart{Name: "fixture", Argv: []string{"echo"}}, "exactly one of name and argv"},
		{"neither form", &executorpb.MCPStdioStart{}, "exactly one of name and argv"},
		{"empty argv0", &executorpb.MCPStdioStart{Argv: []string{""}, BudgetKey: "k"}, "argv[0] must not be empty"},
		{"no budget key", &executorpb.MCPStdioStart{Argv: []string{"echo"}}, "requires a budget_key"},
		{"bad env name", &executorpb.MCPStdioStart{Argv: []string{"echo"}, BudgetKey: "k", Env: map[string]string{"bad-name": "SUPER-SECRET-VALUE"}}, "bad-name"},
		{"reserved env name", &executorpb.MCPStdioStart{Argv: []string{"echo"}, BudgetKey: "k", Env: map[string]string{"PATH": "/evil"}}, "PATH"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cc := assert.NewCollecting(t)
			_, err := srv.resolveMCPStart(tc.start)
			cc.Require().Error(err, "accepted %+v", tc.start)
			cc.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
			cc.StrContains(err.Error(), tc.want, "error")
			if tc.name == "bad env name" {
				cc.NotStrContains(err.Error(), "SUPER-SECRET-VALUE")
			}
		})
	}
}

func TestMCPDeclaredOnlyRefusesArgvForm(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{
		Root:            t.TempDir(),
		MCPDeclaredOnly: true,
		MCPCommands:     map[string][]string{"fixture": {"echo", "hi"}},
	})
	_, err := srv.resolveMCPStart(&executorpb.MCPStdioStart{Argv: []string{"echo"}, BudgetKey: "k"})
	c.Require().Error(err, "argv form accepted on a declared-only executor")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.Eq("this executor runs only MCP servers declared on its command line", err.(*connect.Error).Message(), "message")

	// The declared form still works.
	plan, err := srv.resolveMCPStart(&executorpb.MCPStdioStart{Name: "fixture"})
	c.NoError(err, "declared name refused on a declared-only executor")
	c.EqDeep(plan.argv, []string{"echo", "hi"}, "argv")
	c.Eq(plan.budgetKey, "name:fixture", "budget key")
}

func TestMCPDefinitionEnvDropsReservedAndAddsDefinitionEnv(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{
		Root: t.TempDir(),
		Env: []string{
			"KEEP_ME=kept",
			"OVERRIDE_ME=from-executor",
			"RAFIKI_TOKEN=executor-token",
			sandbox.CredentialEnv + "=executor-credential",
			"ANTHROPIC_API_KEY=provider-key",
			"OPENROUTER_API_KEY=provider-key-2",
			"PGPASSWORD=db-password",
		},
	})
	env := srv.definitionEnv(map[string]string{
		"OVERRIDE_ME": "from-definition",
		"ADDED":       "added-value",
	})
	got := map[string]string{}
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		c.True(ok, "malformed entry %q", kv)
		_, dup := got[k]
		c.False(dup, "duplicate env key %q", k)
		got[k] = v
	}
	c.Eq("kept", got["KEEP_ME"], "KEEP_ME")
	c.Eq("from-definition", got["OVERRIDE_ME"], "definition overrides executor value")
	c.Eq("added-value", got["ADDED"], "ADDED")
	for _, reserved := range []string{"RAFIKI_TOKEN", sandbox.CredentialEnv, "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY", "PGPASSWORD"} {
		_, present := got[reserved]
		c.False(present, "reserved variable %s reached the definition process", reserved)
	}
}

func TestMCPDefinitionArgvArrivesLiterallyAndEnvReachesTheProcess(t *testing.T) {
	c := assert.NewAborting(t)
	echo, err := exec.LookPath("echo")
	c.Require().NoError(err, "echo on PATH")
	sentinel := filepath.Join(t.TempDir(), "shell-expanded")
	srv := NewServer(Options{
		Root: t.TempDir(),
		Env: []string{
			"BASE_VAR=from-executor",
			"RAFIKI_TOKEN=executor-secret",
			sandbox.CredentialEnv + "=executor-credential",
		},
	})
	stream := mcpStartStream(&executorpb.MCPStdioStart{
		Argv:      []string{echo, "a b", `"quoted"`, "$(touch " + sentinel + ")"},
		Env:       map[string]string{"BASE_VAR": "from-definition"},
		BudgetKey: "def-1",
	})
	err = srv.mcpStdio(t.Context(), stream, os.Pipe, (*exec.Cmd).Wait)
	c.NoError(err, "mcpStdio")
	started, stdout, exit := stream.frames()
	c.Require().True(started != nil, "started frame missing")
	c.Eq(echo, started.GetProgram(), "program")
	c.Require().True(exit != nil, "exit frame missing")
	c.Eq(int32(0), exit.GetCode(), "exit code")
	out := string(stdout)
	for _, want := range []string{"a b", `"quoted"`, "$(touch " + sentinel + ")"} {
		c.StrContains(out, want, "argv literal")
	}
	_, statErr := os.Stat(sentinel)
	c.True(errors.Is(statErr, os.ErrNotExist), "$(...) was expanded through a shell: %v", statErr)

	// Run env next: the process sees the definition's env and not the reserved.
	envBin, err := exec.LookPath("env")
	c.Require().NoError(err, "env on PATH")
	stream2 := mcpStartStream(&executorpb.MCPStdioStart{
		Argv:      []string{envBin},
		Env:       map[string]string{"BASE_VAR": "from-definition", "DEF_VAR": "added"},
		BudgetKey: "def-1",
	})
	err = srv.mcpStdio(t.Context(), stream2, os.Pipe, (*exec.Cmd).Wait)
	c.NoError(err, "mcpStdio env")
	_, envOut, envExit := stream2.frames()
	c.Require().True(envExit != nil, "exit frame missing")
	c.Eq(int32(0), envExit.GetCode(), "exit code")
	for _, want := range []string{"BASE_VAR=from-definition", "DEF_VAR=added"} {
		c.StrContains(string(envOut), want, "process environment")
	}
	for _, forbidden := range []string{"RAFIKI_TOKEN=", sandbox.CredentialEnv + "="} {
		c.NotStrContains(string(envOut), forbidden, "reserved variable reached the definition process")
	}
}

func TestMCPDefinitionCommandNotFoundNamesTheProgram(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{Root: t.TempDir()})
	const missing = "rafiki-no-such-program-4f2a"
	stream := mcpStartStream(&executorpb.MCPStdioStart{Argv: []string{missing}, BudgetKey: "def-1"})
	err := srv.mcpStdio(t.Context(), stream, os.Pipe, (*exec.Cmd).Wait)
	c.Require().Error(err, "a missing program was accepted")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.Eq(`"`+missing+`" was not found on this machine; use an absolute path`, err.(*connect.Error).Message(), "message")
	started, _, _ := stream.frames()
	c.True(started == nil, "a started frame was sent for a missing program")
}

// The declared form keeps its original Unavailable answer: only a user
// definition's argv is reported as "was not found on this machine".
func TestMCPDeclaredCommandNotFoundKeepsUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	const missing = "rafiki-no-such-program-5c8b"
	srv := NewServer(Options{
		Root:        t.TempDir(),
		MCPCommands: map[string][]string{"missing": {missing}},
	})
	stream := mcpStartStream(&executorpb.MCPStdioStart{Name: "missing"})
	err := srv.mcpStdio(t.Context(), stream, os.Pipe, (*exec.Cmd).Wait)
	c.Require().Error(err, "a missing declared program was accepted")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	c.StrContains(err.(*connect.Error).Message(), `mcp stdio: spawning "`+missing+`"`, "message")
	c.NotStrContains(err.Error(), "was not found on this machine", "declared form message changed")
	started, _, _ := stream.frames()
	c.True(started == nil, "a started frame was sent for a missing program")
}

// A failed chdir into --root is also os.ErrNotExist, and must not be reported
// as the program being missing.
func TestMCPDefinitionBadRootIsNotAMissingProgram(t *testing.T) {
	c := assert.NewAborting(t)
	envBin, err := exec.LookPath("env")
	c.Require().NoError(err, "env on PATH")
	srv := NewServer(Options{Root: filepath.Join(t.TempDir(), "no-such-root")})
	stream := mcpStartStream(&executorpb.MCPStdioStart{Argv: []string{envBin}, BudgetKey: "def-bad-root"})
	err = srv.mcpStdio(t.Context(), stream, os.Pipe, (*exec.Cmd).Wait)
	c.Require().Error(err, "a missing working directory was accepted")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	c.StrContains(err.(*connect.Error).Message(), `mcp stdio: spawning`, "message")
	c.NotStrContains(err.Error(), "was not found on this machine", "chdir failure reported as a missing program")
	started, _, _ := stream.frames()
	c.True(started == nil, "a started frame was sent")
}

func TestMCPDefinitionBudgetsAreSeparateAndBounded(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{Root: t.TempDir()})

	// A definition allows 64 concurrent streams.
	releases := make([]func(), 0, mcpMaxStreamsPerDefinition)
	for i := 0; i < mcpMaxStreamsPerDefinition; i++ {
		_, release, err := srv.acquireMCPStream("def:one", "one")
		c.Require().NoError(err, "definition stream %d", i+1)
		releases = append(releases, release)
	}
	_, _, err := srv.acquireMCPStream("def:one", "one")
	c.Require().Error(err, "the 65th concurrent definition stream was admitted")
	c.StrContains(err.Error(), "already has 64 live streams", "error")
	for _, release := range releases {
		release()
	}

	// A declared name keeps its cap of 8, under its own key.
	nameReleases := make([]func(), 0, mcpMaxStreamsPerName)
	for i := 0; i < mcpMaxStreamsPerName; i++ {
		_, release, err := srv.acquireMCPStream("name:one", "one")
		c.Require().NoError(err, "declared stream %d", i+1)
		nameReleases = append(nameReleases, release)
	}
	_, _, err = srv.acquireMCPStream("name:one", "one")
	c.Require().Error(err, "the 9th concurrent declared stream was admitted")
	c.StrContains(err.Error(), "already has 8 live streams", "error")
	for _, release := range nameReleases {
		release()
	}
}

func TestMCPDefinitionBudgetIsolationAndPruning(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{Root: t.TempDir()})

	// Keep one definition active and one with a failure in the window.
	_, releaseBusy, err := srv.acquireMCPStream("def:busy", "busy")
	c.Require().NoError(err, "acquire busy")
	defer releaseBusy()
	budgetFail, releaseFail, err := srv.acquireMCPStream("def:fail", "fail")
	c.Require().NoError(err, "acquire fail")
	releaseFail()
	for i := 0; i < mcpCrashLoopThreshold; i++ {
		budgetFail.noteFailure("boom")
	}

	// One crash-looping budget does not affect a sibling definition.
	_, _, err = srv.acquireMCPStream("def:fail", "fail")
	c.Require().Error(err, "a crash-looping definition was admitted")
	_, releaseSibling, err := srv.acquireMCPStream("def:sibling", "sibling")
	c.NoError(err, "a sibling definition was affected by another's crash loop")
	releaseSibling()

	// An idle definition with no failures is dropped when a new budget is made.
	_, releaseTemp, err := srv.acquireMCPStream("def:temp", "temp")
	c.Require().NoError(err, "acquire temp")
	releaseTemp()
	_, releaseNew, err := srv.acquireMCPStream("def:new", "new")
	c.Require().NoError(err, "acquire new")
	releaseNew()

	srv.mcpBudgetsMu.Lock()
	_, hasTemp := srv.mcpBudgets["def:temp"]
	_, hasBusy := srv.mcpBudgets["def:busy"]
	_, hasFail := srv.mcpBudgets["def:fail"]
	_, hasNew := srv.mcpBudgets["def:new"]
	srv.mcpBudgetsMu.Unlock()
	c.False(hasTemp, "an idle definition budget was not pruned")
	c.True(hasBusy, "an active definition budget was pruned")
	c.True(hasFail, "a failing definition budget was pruned")
	c.True(hasNew, "the new budget is missing")
}

func TestMCPDefinitionBudgetsDifferFromDeclaredNameBudgets(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{Root: t.TempDir()})
	_, releaseName, err := srv.acquireMCPStream("name:shared", "shared")
	c.Require().NoError(err, "acquire name:shared")
	defer releaseName()
	_, releaseDef, err := srv.acquireMCPStream("def:shared", "shared")
	c.Require().NoError(err, "acquire def:shared")
	defer releaseDef()
	srv.mcpBudgetsMu.Lock()
	n := len(srv.mcpBudgets)
	srv.mcpBudgetsMu.Unlock()
	c.Eq(2, n, "the two forms shared one budget")
}

// A definition's env values are secrets the executor applied, so every byte
// that can leave the handler (stderr frames, the exit tail and the cool-off
// refusal's last error) is scrubbed of them, and the crash-loop record never
// holds the raw value.
func TestMCPDefinitionStderrAndCoolOffScrubEnvValues(t *testing.T) {
	c := assert.NewAborting(t)
	var logBuf bytes.Buffer
	captureSlog(t, &logBuf)
	const secretValue = "SUPER-SECRET-TOKEN-VALUE"
	srv := NewServer(Options{Root: t.TempDir()})
	start := &executorpb.MCPStdioStart{
		Argv:      []string{"/bin/sh", "-c", "echo leak=$TOKEN >&2; echo stdout=$TOKEN; exit 1"},
		Env:       map[string]string{"TOKEN": secretValue},
		BudgetKey: "scrub-def/1",
	}

	run := func() *mcpTestStream {
		stream := mcpStartStream(start)
		err := srv.mcpStdio(context.Background(), stream, os.Pipe, (*exec.Cmd).Wait)
		if err != nil {
			t.Fatalf("mcpStdio: %v", err)
		}
		return stream
	}

	for attempt := 0; attempt < mcpCrashLoopThreshold; attempt++ {
		stream := run()
		stream.mu.Lock()
		for _, msg := range stream.sent {
			if stderr := msg.GetStderr(); stderr != nil {
				c.NotStrContains(string(stderr.GetData()), secretValue, "stderr frame leaked the env value")
			}
			if exit := msg.GetExit(); exit != nil {
				c.NotStrContains(exit.GetStderrTail(), secretValue, "exit tail leaked the env value")
				c.StrContains(exit.GetStderrTail(), "[redacted]", "exit tail was scrubbed")
			}
		}
		stream.mu.Unlock()
	}

	// The fourth spawn is refused with the cool-off's last error, scrubbed.
	stream := mcpStartStream(start)
	err := srv.mcpStdio(context.Background(), stream, os.Pipe, (*exec.Cmd).Wait)
	c.Require().Error(err, "a crash-looping definition was admitted")
	c.StrContains(err.Error(), "refusing new spawns", "cool-off refusal")
	c.NotStrContains(err.Error(), secretValue, "the cool-off detail leaked the env value")
	c.StrContains(err.Error(), "[redacted]", "the cool-off detail was scrubbed")
	c.NotStrContains(logBuf.String(), secretValue, "an executor log line leaked the env value")
}

// A secret split across two stderr reads is redacted as one occurrence before
// any byte of it is emitted or cut by the 4 KiB ring.
func TestMCPDefinitionStderrScrubsSplitSecret(t *testing.T) {
	c := assert.NewAborting(t)
	const secretValue = "SUPER-SECRET-TOKEN-VALUE"
	srv := NewServer(Options{Root: t.TempDir()})
	script := `printf "SUPER-SEC" >&2; sleep 0.05; printf "RET-TOKEN-VALUE\n" >&2; exit 1`
	stream := mcpStartStream(&executorpb.MCPStdioStart{
		Argv:      []string{"/bin/sh", "-c", script},
		Env:       map[string]string{"TOKEN": secretValue},
		BudgetKey: "split-def/1",
	})
	err := srv.mcpStdio(context.Background(), stream, os.Pipe, (*exec.Cmd).Wait)
	c.NoError(err, "mcpStdio")

	var frames strings.Builder
	var exitTail string
	stream.mu.Lock()
	for _, msg := range stream.sent {
		if stderr := msg.GetStderr(); stderr != nil {
			frames.Write(stderr.GetData())
		}
		if exit := msg.GetExit(); exit != nil {
			exitTail = exit.GetStderrTail()
		}
	}
	stream.mu.Unlock()
	c.NotStrContains(frames.String(), secretValue, "split stderr frames leaked the secret")
	c.StrContains(frames.String(), "[redacted]", "the split secret was redacted")
	c.NotStrContains(exitTail, secretValue, "exit tail leaked the split secret")
	c.StrContains(exitTail, "[redacted]", "exit tail was redacted")

	// The 4 KiB ring cut cannot expose a suffix either: bytes are redacted
	// before they reach the ring.
	cutStream := mcpStartStream(&executorpb.MCPStdioStart{
		Argv:      []string{"/bin/sh", "-c", `dd if=/dev/zero bs=4096 count=1 2>/dev/null | tr '\0' x >&2; printf "%s" "$TOKEN" >&2; exit 1`},
		Env:       map[string]string{"TOKEN": secretValue},
		BudgetKey: "cut-def/1",
	})
	err = srv.mcpStdio(context.Background(), cutStream, os.Pipe, (*exec.Cmd).Wait)
	c.NoError(err, "mcpStdio ring cut")
	var cutTail string
	cutStream.mu.Lock()
	for _, msg := range cutStream.sent {
		if exit := msg.GetExit(); exit != nil {
			cutTail = exit.GetStderrTail()
		}
	}
	cutStream.mu.Unlock()
	c.NotStrContains(cutTail, secretValue, "the ring cut leaked the secret suffix")
	c.StrContains(cutTail, "[redacted]", "the ring cut tail was redacted")
}

// A short env value that is a prefix of a longer one (or a one-character value
// prefixing a secret) must not redact early and leak the longer value's suffix
// across two writes.
func TestMCPDefinitionStderrScrubsShortPrefixOfLongerValue(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{Root: t.TempDir()})
	run := func(start *executorpb.MCPStdioStart) (frames, tail string) {
		stream := mcpStartStream(start)
		if err := srv.mcpStdio(context.Background(), stream, os.Pipe, (*exec.Cmd).Wait); err != nil {
			t.Fatalf("mcpStdio: %v", err)
		}
		var b strings.Builder
		stream.mu.Lock()
		defer stream.mu.Unlock()
		for _, msg := range stream.sent {
			if stderr := msg.GetStderr(); stderr != nil {
				b.Write(stderr.GetData())
			}
			if exit := msg.GetExit(); exit != nil {
				tail = exit.GetStderrTail()
			}
		}
		return b.String(), tail
	}

	frames, tail := run(&executorpb.MCPStdioStart{
		Argv:      []string{"/bin/sh", "-c", `printf "sk-live" >&2; sleep 0.05; printf "-XYZ-ok\n" >&2; exit 1`},
		Env:       map[string]string{"SHORT": "sk-live", "LONG": "sk-live-XYZ"},
		BudgetKey: "prefix-long/1",
	})
	for _, got := range []string{frames, tail} {
		c.NotStrContains(got, "sk-live", "short value leaked")
		c.NotStrContains(got, "XYZ", "longer value's suffix leaked")
		c.StrContains(got, "[redacted]", "redacted marker")
	}

	frames, tail = run(&executorpb.MCPStdioStart{
		Argv:      []string{"/bin/sh", "-c", `printf "s" >&2; sleep 0.05; printf "uper-secret\n" >&2; exit 1`},
		Env:       map[string]string{"A": "s", "SECRET": "super-secret"},
		BudgetKey: "one-char-prefix/1",
	})
	for _, got := range []string{frames, tail} {
		c.NotStrContains(got, "uper-secret", "one-character value leaked the rest of the secret")
		c.NotStrContains(got, "super-secret", "secret leaked")
		c.StrContains(got, "[redacted]", "redacted marker")
	}
}

// Normal stderr text with no value-prefix suffix is emitted immediately; only
// a proper prefix of an env value is carried to the next read.
func TestMCPStderrStreamEmitsNormalTextWithoutWaiting(t *testing.T) {
	c := assert.NewAborting(t)
	stream := &mcpStderrStream{values: []string{"SUPER-SECRET-VALUE"}}
	c.Eq("normal line\n", string(stream.feed([]byte("normal line\n"))), "ordinary stderr must not be held")
	c.Eq("prefix ", string(stream.feed([]byte("prefix SUPER-SEC"))), "text before the held prefix is emitted immediately")
	c.Eq("", string(stream.feed(nil)), "a value prefix stays held with no new bytes")
	c.Eq("[redacted]\n", string(stream.feed([]byte("RET-VALUE\n"))), "the split secret is redacted when it completes")
}
