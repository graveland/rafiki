// SPDX-License-Identifier: Apache-2.0

package claudetools_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/claudetools"
)

// The test binary doubles as the fake claude each listing test drives: the
// package's TestMain sees this variable before the testing flags are parsed,
// so the binary behaves as Claude Code does: it writes a stream-json init
// line, posts a request to ANTHROPIC_BASE_URL, and waits.
const fakeClaudeEnv = "CLAUDETOOLS_FAKE_CLAUDE"

// Tool objects as Claude Code sends them. fakeSkill carries whitespace on
// purpose: its size must be the compact JSON's length, not the raw text's.
const (
	fakeSkill   = `{ "name": "Skill", "description": "do skills" }`
	fakeListIss = `{"name":"mcp__claude_ai_Linear__list_issues","description":"list issues"}`
	fakeSearch  = `{"name":"mcp__plugin_linear_linear__search","description":"search"}`
	fakeNotion  = `{"name":"mcp__notion__search","description":"notion search"}`
	fakeWaitMCP = `{"name":"WaitForMcpServers"}`
)

const secretToken = "sentinelsecret"

func TestMain(m *testing.M) {
	if mode := os.Getenv(fakeClaudeEnv); mode != "" {
		os.Exit(fakeClaude(mode))
	}
	os.Exit(m.Run())
}

type fakeServer struct {
	Name   string `json:"name"`
	Status string `json:"status"`
}

func fakeInitLine(servers ...fakeServer) string {
	line := struct {
		Type       string       `json:"type"`
		Subtype    string       `json:"subtype"`
		MCPServers []fakeServer `json:"mcp_servers"`
	}{Type: "system", Subtype: "init", MCPServers: servers}
	b, err := json.Marshal(line)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func fakeBody(tools ...string) string {
	return `{"model":"claude-test","messages":[{"role":"user","content":"hi"}],"tools":[` +
		strings.Join(tools, ",") + `]}`
}

func fakeRequest(base, body, auth string) {
	req, err := http.NewRequest(http.MethodPost,
		strings.TrimRight(base, "/")+"/v1/messages", strings.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// recordInvocation writes what the fake was launched with, before it does
// anything else, so a test can read the argv after a kill that interrupts the
// run.
func recordInvocation() {
	path := os.Getenv("CLAUDETOOLS_FAKE_REPORT")
	if path == "" {
		return
	}
	var b strings.Builder
	if wd, err := os.Getwd(); err == nil {
		fmt.Fprintf(&b, "cwd=%s\n", wd)
	}
	// stdin is /dev/null in a listing: reading it returns EOF at once. A test
	// that hangs here would mean stdin was left open.
	got, err := io.ReadAll(os.Stdin)
	if err == nil && len(got) == 0 {
		b.WriteString("stdin=eof\n")
	} else {
		fmt.Fprintf(&b, "stdin=%s\n", got)
	}
	for _, a := range os.Args[1:] {
		fmt.Fprintf(&b, "arg=%s\n", a)
	}
	_ = os.WriteFile(path, []byte(b.String()), 0o600)
}

// bumpRuns counts this run in CLAUDETOOLS_FAKE_STATE and returns how many runs
// preceded it.
func bumpRuns() int {
	path := os.Getenv("CLAUDETOOLS_FAKE_STATE")
	if path == "" {
		return 0
	}
	prior, _ := os.ReadFile(path)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err == nil {
		_, _ = f.WriteString("x")
		_ = f.Close()
	}
	return len(prior)
}

func fakeClaude(mode string) int {
	recordInvocation()
	base := os.Getenv("ANTHROPIC_BASE_URL")
	switch mode {
	case "ok":
		fmt.Println(fakeInitLine(
			fakeServer{Name: "claude_ai_Linear", Status: "connected"},
			fakeServer{Name: "plugin_linear_linear", Status: "connected"},
		))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss, fakeSearch, fakeNotion), "")
		return 1
	case "pending":
		status := "pending"
		if bumpRuns() > 0 {
			status = "connected"
		}
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: status}))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss), "")
		return 1
	case "waiting":
		bumpRuns()
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: "connected"}))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss, fakeWaitMCP), "")
		return 1
	case "keep":
		fmt.Println(fakeInitLine(
			fakeServer{Name: "claude_ai_Linear", Status: "connected"},
			fakeServer{Name: "plugin_empty", Status: "connected"},
		))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss), "")
		return 1
	case "group":
		if marker := os.Getenv("CLAUDETOOLS_FAKE_MARKER"); marker != "" {
			// A grandchild in this process group that writes its marker only
			// if it outlives the listing. Killing the group kills it first.
			g := exec.Command("sh", "-c", `sleep 1; echo alive > "$0"`, marker)
			_ = g.Start()
		}
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: "connected"}))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss), "")
		return 1
	case "timeout":
		time.Sleep(2 * time.Minute)
		return 0
	case "leak":
		fmt.Printf("Authorization: Bearer %s\n", secretToken)
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: "connected"}))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss), "Bearer "+secretToken)
		return 1
	case "leakfail":
		fmt.Printf("Authorization: Bearer %s\n", secretToken)
		fmt.Fprintf(os.Stderr, "ANTHROPIC_AUTH_TOKEN=%s\n", secretToken)
		return 2
	case "notools":
		// A clean exit with no request at all.
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: "connected"}))
		return 0
	case "noinit":
		// Tools, but no init line: the servers that sent no tools are unknown.
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss), "")
		return 1
	case "selfexit":
		fakeSpawnHoldingStdout(false, 30)
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: "connected"}))
		return 0
	case "escaped":
		fakeSpawnHoldingStdout(true, 8)
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: "connected"}))
		return 0
	case "hangafter":
		status := "pending"
		if bumpRuns() > 0 {
			time.Sleep(2 * time.Minute)
		}
		fmt.Println(fakeInitLine(fakeServer{Name: "claude_ai_Linear", Status: status}))
		fakeRequest(base, fakeBody(fakeSkill, fakeListIss), "")
		return 1
	}
	return 3
}

// fakeSpawnHoldingStdout starts a descendant that inherits stdout and outlives
// the fake. With escape set it leaves the process group, so only closing the
// read end can free a listing waiting on it.
func fakeSpawnHoldingStdout(escape bool, seconds int) {
	marker := os.Getenv("CLAUDETOOLS_FAKE_MARKER")
	if marker == "" {
		return
	}
	g := exec.Command("sh", "-c", fmt.Sprintf(`sleep %d; echo alive > "$0"`, seconds), marker)
	g.Stdout = os.Stdout
	if escape {
		g.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	}
	_ = g.Start()
}

// fakeList runs List against this test binary as the fake claude, returning
// the inventory, the error and the base URL the fake was handed.
func fakeList(ctx context.Context, mode, cwd string, extra ...string) (*claudetools.Inventory, error, string) {
	var base string
	env := func(baseURL string) []string {
		base = baseURL
		out := []string{
			fakeClaudeEnv + "=" + mode,
			"ANTHROPIC_BASE_URL=" + baseURL,
		}
		if p := os.Getenv("PATH"); p != "" {
			out = append(out, "PATH="+p)
		}
		return append(out, extra...)
	}
	inv, err := claudetools.List(ctx, claudetools.ListOptions{
		Binary: os.Args[0],
		Cwd:    cwd,
		Env:    env,
		Model:  "claude-test",
	})
	return inv, err, base
}

// compactLen is the length of a JSON value with its whitespace removed: what a
// tool's size means.
func compactLen(t *testing.T, raw string) int64 {
	t.Helper()
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(raw)); err != nil {
		t.Fatalf("compact %q: %v", raw, err)
	}
	return int64(buf.Len())
}

func runCount(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return len(b)
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
}

func TestListNamesAndSizes(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	report := filepath.Join(dir, "report.txt")

	inv, err, base := fakeList(context.Background(), "ok", dir, "CLAUDETOOLS_FAKE_REPORT="+report)
	c.NoError(err, "list")
	c.StrContains(base, "http://127.0.0.1:", "the stand-in API is on loopback")

	// The exact argv, cwd and a closed stdin the brief calls for.
	realDir, err := filepath.EvalSymlinks(dir)
	c.NoError(err, "resolve temp dir")
	realDir, err = filepath.Abs(realDir)
	c.NoError(err, "abs temp dir")
	c.EqDiff([]string{
		"cwd=" + realDir,
		"stdin=eof",
		"arg=-p",
		"arg=--output-format",
		"arg=stream-json",
		"arg=--verbose",
		"arg=--no-session-persistence",
		"arg=--settings",
		`arg={"disableAllHooks":true}`,
		"arg=--model",
		"arg=claude-test",
		"arg=hi",
	}, readLines(t, report), "invocation")

	c.EqDiff([]claudetools.Server{
		{
			Name:   "claude_ai_Linear",
			Status: "connected",
			Tools:  []claudetools.Tool{{Name: "list_issues", Bytes: compactLen(t, fakeListIss)}},
		},
		{
			Name:   "plugin_linear_linear",
			Status: "connected",
			Tools:  []claudetools.Tool{{Name: "search", Bytes: compactLen(t, fakeSearch)}},
		},
		{
			// Seen only in a tool name, never on the init line.
			Name:   "notion",
			Status: "connected",
			Tools:  []claudetools.Tool{{Name: "search", Bytes: compactLen(t, fakeNotion)}},
		},
	}, inv.Servers, "servers")
	c.EqDiff([]claudetools.Tool{
		{Name: "Skill", Bytes: compactLen(t, fakeSkill)},
	}, inv.Builtins, "builtins")
	c.NotEq(compactLen(t, fakeSkill), int64(len(fakeSkill)), "the Skill fixture must measure compactly")
}

func TestListRetriesWhilePending(t *testing.T) {
	c := assert.NewAborting(t)

	dir := t.TempDir()
	state := filepath.Join(dir, "runs")
	inv, err, _ := fakeList(context.Background(), "pending", dir, "CLAUDETOOLS_FAKE_STATE="+state)
	c.NoError(err, "list")
	c.Eq(2, runCount(t, state), "a pending server causes one retry")
	c.EqDiff([]claudetools.Server{
		{
			Name:   "claude_ai_Linear",
			Status: "connected",
			Tools:  []claudetools.Tool{{Name: "list_issues", Bytes: compactLen(t, fakeListIss)}},
		},
	}, inv.Servers, "the last listing is returned")
	c.EqDiff([]claudetools.Tool{
		{Name: "Skill", Bytes: compactLen(t, fakeSkill)},
	}, inv.Builtins, "builtins")

	// WaitForMcpServers marks the listing incomplete every time: the first run
	// and at most three re-runs, and the built-in is never part of the result.
	state2 := filepath.Join(dir, "runs-wait")
	inv, err, _ = fakeList(context.Background(), "waiting", dir, "CLAUDETOOLS_FAKE_STATE="+state2)
	c.NoError(err, "list waiting")
	c.Eq(4, runCount(t, state2), "at most three re-runs after the first")
	c.EqDiff([]claudetools.Tool{
		{Name: "Skill", Bytes: compactLen(t, fakeSkill)},
	}, inv.Builtins, "WaitForMcpServers is left out")
	c.EqDiff([]claudetools.Server{
		{
			Name:   "claude_ai_Linear",
			Status: "connected",
			Tools:  []claudetools.Tool{{Name: "list_issues", Bytes: compactLen(t, fakeListIss)}},
		},
	}, inv.Servers, "servers")
}

func TestListKeepsServersWithoutTools(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	inv, err, _ := fakeList(context.Background(), "keep", dir)
	c.NoError(err, "list")
	c.EqDiff([]claudetools.Server{
		{
			Name:   "claude_ai_Linear",
			Status: "connected",
			Tools:  []claudetools.Tool{{Name: "list_issues", Bytes: compactLen(t, fakeListIss)}},
		},
		{
			Name:   "plugin_empty",
			Status: "connected",
			Tools:  []claudetools.Tool{},
		},
	}, inv.Servers, "a server that sent no tools stays with an empty list")
}

func TestListKillsTheProcessGroup(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	marker := filepath.Join(dir, "grandchild.txt")

	inv, err, _ := fakeList(context.Background(), "group", dir,
		"CLAUDETOOLS_FAKE_MARKER="+marker)
	c.NoError(err, "list")
	c.NotEmpty(inv.Servers, "listing returned")

	// The grandchild would write its marker a second after the listing ended.
	// It was in the listing's process group, so the group kill took it too.
	time.Sleep(1500 * time.Millisecond)
	_, statErr := os.Stat(marker)
	c.True(os.IsNotExist(statErr), "grandchild survived the group kill")
}

func TestListTimeout(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()

	start := time.Now()
	inv, err, _ := fakeList(ctx, "timeout", dir)
	elapsed := time.Since(start)

	c.Error(err, "a listing that never answers must fail")
	c.True(inv == nil, "no inventory on failure")
	c.ErrorContains(err, "context deadline exceeded", "the context's reason")
	c.True(elapsed < 10*time.Second, "the call returned when the context did, took %s", elapsed)
}

func TestListLeaksNoCredential(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()

	// The fake sends the bearer and prints it; the listing must return neither.
	inv, err, _ := fakeList(context.Background(), "leak", dir,
		"ANTHROPIC_AUTH_TOKEN="+secretToken)
	c.NoError(err, "list")
	c.NotEmpty(inv.Servers, "listing returned")
	blob, err := json.Marshal(inv)
	c.NoError(err, "marshal inventory")
	c.NotStrContains(string(blob), secretToken, "the result carries the credential")

	// A failing fake prints the credential to stdout and stderr: the error
	// names the exit status alone.
	inv, err, _ = fakeList(context.Background(), "leakfail", dir,
		"ANTHROPIC_AUTH_TOKEN="+secretToken)
	c.Error(err, "a failed listing must fail")
	c.True(inv == nil, "no inventory on failure")
	c.StrContains(err.Error(), "exit status 2", "the error holds the exit status")
	c.NotStrContains(err.Error(), secretToken, "the error carries the credential")
	c.NotStrContains(err.Error(), "ANTHROPIC_AUTH_TOKEN", "the error carries the environment")
}

func TestListNoToolsRequestIsAnError(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	inv, err, _ := fakeList(context.Background(), "notools", dir)
	c.Error(err, "a clean exit with no request is a failed listing")
	c.True(inv == nil, "no inventory without a request")
	c.ErrorContains(err, "sent no tools request", "the reason")
}

func TestListMissingInitLineIsAnError(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	inv, err, _ := fakeList(context.Background(), "noinit", dir)
	c.Error(err, "a run without an init line is a failed listing")
	c.True(inv == nil, "no inventory without an init line")
	c.ErrorContains(err, "printed no init line", "the reason")
}

func TestListSelfExitKillsDescendants(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	marker := filepath.Join(dir, "descendant.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	start := time.Now()
	inv, err, _ := fakeList(ctx, "selfexit", dir, "CLAUDETOOLS_FAKE_MARKER="+marker)
	elapsed := time.Since(start)

	c.Error(err, "a run that exited with no request is a failed listing")
	c.True(inv == nil, "no inventory")
	c.ErrorContains(err, "sent no tools request", "the reason")
	c.True(elapsed < 5*time.Second, "the listing must not wait on a descendant holding stdout, took %s", elapsed)

	// The descendant inherited stdout and was in the child's process group: it
	// must have been killed with it rather than outliving the listing.
	time.Sleep(1500 * time.Millisecond)
	_, statErr := os.Stat(marker)
	c.True(os.IsNotExist(statErr), "descendant survived the listing's exit")
}

func TestListEscapedDescendantDoesNotBlock(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	marker := filepath.Join(dir, "escaped.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	start := time.Now()
	inv, err, _ := fakeList(ctx, "escaped", dir, "CLAUDETOOLS_FAKE_MARKER="+marker)
	elapsed := time.Since(start)

	c.Error(err, "a run that exited with no request is a failed listing")
	c.True(inv == nil, "no inventory")
	c.ErrorContains(err, "sent no tools request", "the reason")
	// The descendant left the process group, so only closing the read end
	// frees the listing: it must not wait for the descendant's eight seconds.
	c.True(elapsed < 4*time.Second, "the listing waited on a descendant outside its group, took %s", elapsed)
}

func TestListNilEnvIsRefused(t *testing.T) {
	c := assert.NewAborting(t)
	inv, err := claudetools.List(context.Background(), claudetools.ListOptions{
		Binary: filepath.Join(t.TempDir(), "no-such-claude"),
		Cwd:    t.TempDir(),
		Env:    nil,
		Model:  "claude-test",
	})
	c.Error(err, "no environment means no base URL")
	c.True(inv == nil, "no inventory")
	c.ErrorContains(err, "Env", "the reason")
}

func TestListKeepsLastListingWhenARerunFails(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	state := filepath.Join(dir, "runs")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	inv, err, _ := fakeList(ctx, "hangafter", dir, "CLAUDETOOLS_FAKE_STATE="+state)
	c.NoError(err, "the earlier listing stands when the re-run fails")
	c.NotEmpty(inv.Servers, "an inventory is returned")
	c.Eq(2, runCount(t, state), "the pending first run caused one re-run")
	c.EqDiff([]claudetools.Server{
		{
			Name:   "claude_ai_Linear",
			Status: "pending",
			Tools:  []claudetools.Tool{{Name: "list_issues", Bytes: compactLen(t, fakeListIss)}},
		},
	}, inv.Servers, "the first run's inventory")
	c.EqDiff([]claudetools.Tool{
		{Name: "Skill", Bytes: compactLen(t, fakeSkill)},
	}, inv.Builtins, "builtins")
}
