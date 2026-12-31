package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/spf13/cobra"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"

	"github.com/multigres/testkit/assert"
)

// daraja is a SUBCOMMAND of rafiki, not a third binary: this repo ships exactly
// two artifacts and cmd/rafiki-executor was deleted to keep it that way.
func TestDarajaIsRegisteredOnRoot(t *testing.T) {
	root := newRootCmd()
	for _, c := range root.Commands() {
		if strings.HasPrefix(c.Use, "daraja") {
			return
		}
	}
	t.Fatal("daraja is not registered on the root command")
}

func TestDarajaServeRequiresConnectAndBinary(t *testing.T) {
	ck := assert.NewCollecting(t)
	cmd := newDarajaCmd()
	var serve *cobra.Command
	for _, c := range cmd.Commands() {
		if c.Use == "serve" {
			serve = c
			break
		}
	}
	ck.Require().NotNil(serve, "darja has no `serve` subcommand")
	for _, flag := range []string{"connect-socket", "binary", "child-id", "append-system-prompt", "append-system-prompt-file", "tool-selection"} {
		ck.NotNil(serve.Flags().Lookup(flag), "daraja serve is missing the --%s flag", flag)
	}
	// The old --socket flag must be gone.
	ck.Nil(serve.Flags().Lookup("socket"), "daraja serve still has the deprecated --socket flag")
}

// resolveAppendPrompt picks the appendix from whichever flag was given — the
// executor stages it to a file and passes --append-system-prompt-file so the
// text never rides the host process's ps-visible argv; a hand-run
// `rafiki daraja serve` may still pass it inline. Each row fails if its branch
// is deleted.
func TestResolveAppendPrompt(t *testing.T) {
	c := assert.NewCollecting(t)
	file := filepath.Join(t.TempDir(), "appendix.md")
	c.Require().NoError(os.WriteFile(file, []byte("from a file"), 0o600), "seed file")

	tests := []struct {
		name         string
		inline, file string
		want         string
	}{
		{"inline only", "from argv", "", "from argv"},
		{"file only", "", file, "from a file"},
		{"both empty", "", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveAppendPrompt(tt.inline, tt.file)
			c.Require().NoError(err, "resolveAppendPrompt")
			c.Eq(tt.want, got, "resolveAppendPrompt")
		})
	}

	t.Run("file missing", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "absent.md")
		_, err := resolveAppendPrompt("", missing)
		c.Require().Error(err, "resolveAppendPrompt")
		c.StrContains(err.Error(), missing, "the error must name the unreadable path")
	})
}

// The two append flags are mutually exclusive at the flag layer — the executor
// stages the text and passes the file, a human passes the inline text, but both
// together would leave daraja guessing which won.
func TestDarajaServeRejectsBothAppendPromptFlags(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd := newDarajaServeCmd()
	cmd.SetArgs([]string{"--append-system-prompt", "inline", "--append-system-prompt-file", "appendix.md"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	err := cmd.Execute()
	c.Require().Error(err, "both --append-system-prompt and --append-system-prompt-file")
	c.StrContains(err.Error(), "append-system-prompt", "the error must name the conflicting flags")
}

// The executor's Launch appends a bare "--" before the spec's ExtraArgs (see
// TestLaunchCarriesAppendSystemPromptAndExtraArgs). pflag must treat that
// separator as end-of-flags and hand the rest back as POSITIONAL args — a
// flag-shaped extra parsed as a serve flag would mangle the flags Launch maps
// or die on an unknown one, which is exactly what the separator exists to
// prevent. pflag (v1.0.9) drops the separator itself, so Flags().Args() is
// exactly the positionals.
func TestDarajaServeDropsTheSeparatorAndKeepsThePositionals(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newDarajaServeCmd()
	c.NoError(cmd.ParseFlags([]string{"--", "--foo", "bar"}), "ParseFlags")
	got := cmd.Flags().Args()
	c.EqDiff([]string{"--foo", "bar"}, got, "Flags().Args()")
}

// resolveWorkspaceTools is the one place --workspace-tools becomes the two
// things it shapes, and each fails silently if dropped: the spec's mode is ARGV
// (rebuilt on every Restart, carrying the disallow list and the workspace
// paragraph), while deferTools is the daraja process's fixed tool-search
// setting: a rafiki child runs with tool search on, the MCP face marks which
// tools may be deferred, and proxyenv keeps a non-Anthropic model fully loaded.
// A value claudeargv does not know must be refused here — Build would ignore it
// and launch a native child.
func TestResolveWorkspaceTools(t *testing.T) {
	c := assert.NewCollecting(t)
	tests := []struct {
		raw        string
		mode       string
		deferTools bool
	}{
		{"", "", false},
		{"native", "", false},
		{"rafiki", "rafiki", true},
	}
	for _, tt := range tests {
		mode, deferTools, err := resolveWorkspaceTools(tt.raw)
		c.Require().NoError(err, "resolveWorkspaceTools(%q)", tt.raw)
		c.Eq(tt.mode, mode, "resolveWorkspaceTools(%q): mode", tt.raw)
		c.Eq(tt.deferTools, deferTools, "resolveWorkspaceTools(%q): deferTools", tt.raw)
	}

	_, _, err := resolveWorkspaceTools("claude-native")
	c.Require().Error(err, "resolveWorkspaceTools(unknown)")
	c.StrContains(err.Error(), "claude-native", "the refusal must name the value it rejected")
}

// --tool-selection carries the resolved claude tool selection across the
// executor hop as JSON: {"tools":[...],"strict_mcp":true,"deny":[...]}, with
// tools left out when absent. Empty means no selection was resolved; any other
// value that does not decode is refused at startup rather than launching a
// child whose flags were silently dropped.
func TestDarajaResolveToolSelection(t *testing.T) {
	c := assert.NewCollecting(t)
	got, err := resolveToolSelection("")
	c.Require().NoError(err, "empty value")
	c.True(got == nil, "empty value must mean no selection")

	empty := []string{}
	raw, err := json.Marshal(&protocol.ClaudeLaunchTools{
		Tools: &empty, StrictMCP: true, Deny: []string{"mcp__notion__search"},
	})
	c.Require().NoError(err, "Marshal")
	c.Eq(`{"tools":[],"strict_mcp":true,"deny":["mcp__notion__search"]}`, string(raw), "wire shape")

	back, err := resolveToolSelection(string(raw))
	c.Require().NoError(err, "resolveToolSelection")
	c.Require().NotNil(back, "parsed selection")
	c.Require().NotNil(back.Tools, "an empty tools list must survive the round trip")
	c.Empty(*back.Tools, "tools")
	c.True(back.StrictMCP, "strict_mcp")
	c.EqDiff([]string{"mcp__notion__search"}, back.Deny, "deny")

	// tools is LEFT OUT when absent, so "no choice" stays distinct from "none".
	raw, err = json.Marshal(&protocol.ClaudeLaunchTools{StrictMCP: true})
	c.Require().NoError(err, "Marshal")
	c.Eq(`{"strict_mcp":true}`, string(raw), "wire shape with no tools")
	back, err = resolveToolSelection(string(raw))
	c.Require().NoError(err, "resolveToolSelection without tools")
	c.True(back.Tools == nil, "an absent tools list must stay absent")

	_, err = resolveToolSelection("{not json")
	c.Require().Error(err, "an unparsable value must be refused")
	c.StrContains(err.Error(), "tool-selection", "the refusal must name the flag")
}

// The fake Claude reports its actual process environment before the fake
// daemon refuses the relay ticket and daraja shuts the child down.
func TestDarajaManagedClaudeDisablesAutoMemory(t *testing.T) {
	for _, tc := range []struct{ name, proxy string }{
		{"unproxied", ""}, {"proxied", "http://example.test"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			t.Setenv("CLAUDE_CODE_DISABLE_AUTO_MEMORY", "0")
			t.Setenv("RAFIKI_DARAJA_TICKET", "test-ticket")
			dir, err := os.MkdirTemp("/tmp", "rafiki-daraja-")
			ck.NoError(err)
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			fifo := filepath.Join(dir, "probe")
			ck.NoError(unix.Mkfifo(fifo, 0600))
			t.Setenv("DARAJA_TEST_PROBE", fifo)
			fd, err := unix.Open(fifo, unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
			ck.NoError(err)
			probe := os.NewFile(uintptr(fd), fifo)
			t.Cleanup(func() { _ = probe.Close() })
			binary := filepath.Join(dir, "claude")
			ck.NoError(os.WriteFile(binary, []byte(`#!/bin/sh
printf '%s\n' "${CLAUDE_CODE_DISABLE_AUTO_MEMORY-unset}" > "$DARAJA_TEST_PROBE"
read -r line
`), 0700))
			socket := filepath.Join(dir, "daemon.sock")
			ln, err := net.Listen("unix", socket)
			ck.NoError(err)
			values := make(chan string, 1)
			srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				value, _ := bufio.NewReader(probe).ReadString('\n')
				values <- value
				w.WriteHeader(http.StatusUnauthorized)
			})}
			t.Cleanup(func() { _ = srv.Close() })
			go func() { _ = srv.Serve(ln) }()
			ck.NoError(probe.SetReadDeadline(time.Now().Add(5 * time.Second)))

			cmd := newDarajaServeCmd()
			cmd.SetArgs([]string{"--connect-socket", socket, "--child-id", "c_env", "--binary", binary, "--proxy-url", tc.proxy})
			ck.NoError(cmd.Execute())
			select {
			case got := <-values:
				ck.Eq("1\n", got, "flag received by actual Claude subprocess")
			default:
				t.Fatal("managed Claude never reached the probe handler")
			}
		})
	}
}

// A terminal refusal is also a process-lifecycle signal: the real CLI loop
// must stop the hosted process, not merely give up on reconnecting.
func TestDarajaLaunchGenerationRefusalStopsHost(t *testing.T) {
	c := assert.NewAborting(t)
	var refused atomic.Bool
	httpSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer retired" {
			t.Error("expected the old reconnect credential")
		}
		refused.Store(true)
		http.Error(w, "retired launch", http.StatusUnauthorized)
	}))
	defer httpSrv.Close()

	// The fixture ignores Claude's arguments and stays alive until shutdown
	// closes stdin. Its stdout marker confirms the subprocess has started.
	dir := t.TempDir()
	binary := filepath.Join(dir, "claude")
	c.NoError(os.WriteFile(binary, []byte(`#!/bin/sh
printf 'ready\n'
while read -r line; do :; done
`), 0700))
	host := daraja.NewHost(daraja.HostOptions{Binary: binary, Cwd: dir,
		Spec: daraja.ChildSpec{Kind: daraja.KindClaude}})
	c.NoError(host.Start())
	t.Cleanup(func() { _, _, _ = host.Shutdown(0) })
	select {
	case ev := <-host.Events():
		if len(ev.Stdout) == 0 {
			t.Fatalf("expected fake Claude readiness on stdout, got %+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fake Claude did not become ready")
	}
	srv := daraja.NewServer(host)
	_, handler := srv.Routes()
	// A refusal that stopped being terminal would retry. The test deadline
	// names that regression and cancels reconnects on cleanup.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	loopErr := make(chan error, 1)
	go func() {
		loopErr <- serveDarajaConnection(ctx, cancel, nil, nil, host, srv, daraja.ConnectOptions{
			Addr:    strings.TrimPrefix(httpSrv.URL, "https://"),
			PinCert: fmt.Sprintf("%x", sha256.Sum256(httpSrv.Certificate().Raw)),
			ChildID: "c-retired", Credential: "retired", Handler: handler,
		}, time.After, (&darajaHostStop{host: host}).stop)
	}()
	select {
	case err := <-loopErr:
		c.NoError(err)
	case <-time.After(15 * time.Second):
		t.Fatal("connect loop kept running after a terminal refusal")
	}
	c.True(refused.Load(), "the daemon did not receive the reconnect request")
	// A refusal deliberately shuts down the host. Done, not Exited, marks
	// completion; Exited is reserved for an unsolicited subprocess exit.
	select {
	case <-host.Done():
	default:
		t.Fatal("connect loop returned before host shutdown")
	}
	c.False(host.Running(), "terminal refusal did not stop Claude")
}

type mcpEntry struct {
	Type    string            `json:"type"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
}

func decodeMCPConfig(c *assert.C, raw string) map[string]mcpEntry {
	var doc struct {
		MCPServers map[string]mcpEntry `json:"mcpServers"`
	}
	c.Require().NoError(json.Unmarshal([]byte(raw), &doc), "decode MCP config: %s", raw)
	return doc.MCPServers
}

func stagedMCPPath(c *assert.C, argv string) string {
	lines := strings.Split(argv, "\n")
	for i, line := range lines {
		if v, ok := strings.CutPrefix(line, "--mcp-config="); ok {
			return v
		}
		if line == "--mcp-config" && i+1 < len(lines) {
			return lines[i+1]
		}
	}
	c.Require().Fail("no --mcp-config path in child argv: %q", argv)
	return ""
}

func assertMCPConfigEntries(c *assert.C, doc map[string]mcpEntry, base string) {
	c.Require().NotNil(doc["rafiki"], "mcpServers missing rafiki")
	c.Eq(base+"/mcp", doc["rafiki"].URL, "rafiki url")
	for _, name := range []string{"linear_acme", "github"} {
		entry, ok := doc[name]
		c.Require().True(ok, "mcpServers missing %q: %v", name, doc)
		c.Eq("http", entry.Type, "%s type", name)
		c.Eq(base+"/mcp/s/"+name, entry.URL, "%s url", name)
		c.Eq("Bearer ${RAFIKI_MCP_TOKEN}", entry.Headers["Authorization"], "%s Authorization header", name)
	}
	for name, entry := range doc {
		c.StrContains(entry.URL, base+"/", "server %q carries a URL outside the proxy: %s", name, entry.URL)
	}
}

// --mcp-server names repeat into ClaudeOptions.MCPServers, so the injected
// MCP config lists one entry per named server at the proxy's own URL path, and
// the child's argv carries neither a server URL nor a token.
func TestDarajaServeMCPServersReachTheChildConfig(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("RAFIKI_DARAJA_TICKET", "test-ticket")
	dir, err := os.MkdirTemp("/tmp", "rafiki-daraja-mcp-")
	c.NoError(err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	argvPath := filepath.Join(dir, "argv.txt")
	t.Setenv("DARAJA_TEST_ARGV", argvPath)
	binary := filepath.Join(dir, "claude")
	c.NoError(os.WriteFile(binary, []byte(`#!/bin/sh
printf '%s\n' "$@" > "$DARAJA_TEST_ARGV"
echo __END__ >> "$DARAJA_TEST_ARGV"
read -r line
`), 0700))

	socket := filepath.Join(dir, "daemon.sock")
	ln, err := net.Listen("unix", socket)
	c.NoError(err)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if b, err := os.ReadFile(argvPath); err == nil && strings.Contains(string(b), "__END__") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		w.WriteHeader(http.StatusUnauthorized)
	})}
	t.Cleanup(func() { _ = srv.Close() })
	go func() { _ = srv.Serve(ln) }()
	// The child and daraja always launch in this order; the file the fake
	// writes is the observation that the child actually got the flags.
	cmd := newDarajaServeCmd()
	cmd.SetArgs([]string{
		"--connect-socket", socket,
		"--child-id", "c_mcp_servers",
		"--binary", binary,
		"--proxy-url", "http://proxy.example.test",
		"--mcp-server", "linear_acme",
		"--mcp-server", "github",
	})
	c.NoError(cmd.Execute())

	raw, err := os.ReadFile(argvPath)
	c.Require().NoError(err, "read child argv")
	argv := string(raw)
	c.NotStrContains(argv, "/mcp/s/", "child argv leaked a per-server URL: %q", argv)
	c.NotStrContains(argv, "http", "child argv leaked a URL: %q", argv)
	c.NotStrContains(argv, "RAFIKI_MCP_TOKEN", "child argv carried the MCP token placeholder: %q", argv)

	content, err := os.ReadFile(stagedMCPPath(c, argv))
	c.Require().NoError(err, "read staged MCP config")
	assertMCPConfigEntries(c, decodeMCPConfig(c, string(content)), "http://proxy.example.test")
}

// The named servers are launch-only config: a daraja Restart reuses the MCP
// config built at launch, so the replacement child still gets the same entries.
func TestMCPServerNamesSurviveDarajaRestart(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	dir := t.TempDir()
	binary := filepath.Join(dir, "fake-claude")
	c.NoError(os.WriteFile(binary, []byte(`#!/bin/sh
printf '%s\n' "$@"
echo __END__
while read -r line; do :; done
`), 0700))

	_, values := proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{
		URL:        "http://proxy.example.test",
		Token:      "tok",
		MCPServers: []string{"linear_acme", "github"},
	})
	h := daraja.NewHost(daraja.HostOptions{
		Binary:    binary,
		Cwd:       dir,
		Spec:      daraja.ChildSpec{Kind: daraja.KindClaude},
		MCPConfig: values.MCPConfig,
		ModelArgs: values.ModelArgs,
	})
	c.NoError(h.Start(), "Start")
	defer func() { _, _, _ = h.Shutdown(time.Second) }()

	first := collectDarajaStdout(t, h, "__END__", 5*time.Second)
	content, err := os.ReadFile(stagedMCPPath(c, first))
	c.Require().NoError(err, "read launch MCP config")
	assertMCPConfigEntries(c, decodeMCPConfig(c, string(content)), "http://proxy.example.test")

	_, err = h.Restart(daraja.ChildSpec{Kind: daraja.KindClaude, Model: "m2"}, time.Second)
	c.Require().NoError(err, "Restart")
	second := collectDarajaStdout(t, h, "__END__", 5*time.Second)
	c.StrContains(second, "--model\nm2", "restart argv")
	content, err = os.ReadFile(stagedMCPPath(c, second))
	c.Require().NoError(err, "read restart MCP config")
	assertMCPConfigEntries(c, decodeMCPConfig(c, string(content)), "http://proxy.example.test")
}

// collectDarajaStdout drains events until it sees want or the deadline passes.
func collectDarajaStdout(t *testing.T, h *daraja.Host, want string, d time.Duration) string {
	t.Helper()
	deadline := time.After(d)
	var sb strings.Builder
	for {
		select {
		case ev, ok := <-h.Events():
			if !ok {
				t.Fatalf("event channel closed; got %q, want %q", sb.String(), want)
			}
			if len(ev.Stdout) > 0 {
				sb.Write(ev.Stdout)
				if strings.Contains(sb.String(), want) {
					return sb.String()
				}
			}
		case <-deadline:
			t.Fatalf("timeout; got %q, want %q", sb.String(), want)
		}
	}
}
