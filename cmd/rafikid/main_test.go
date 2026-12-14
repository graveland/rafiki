// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

// TestMain isolates the config directory for the whole package.
//
// resolveUpstream loads paths.ProvidersFile(), which resolves under
// XDG_CONFIG_HOME — so without this the tests read the DEVELOPER'S real
// ~/.config/rafiki/providers.toml, and whatever default_provider it names
// decides where an analyze run's request actually goes. That is not
// hypothetical: a providers.toml setting default_provider = "ollama" routed
// TestResolveUpstreamProxyDoesNotLeakAPIKey's send to localhost:11434 instead
// of its own httptest server, so the test reported "proxy server saw 0
// requests" and the two AgentAnalyze tests failed with every model unservable.
// All three pass on a machine with no providers.toml, which is exactly what
// makes the leak easy to miss.
//
// Package-wide, because the coupling is inside resolveUpstream rather than in
// any one test. The handful of tests that set XDG_CONFIG_HOME themselves still
// win: t.Setenv applies after this.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "rafikid-config-")
	if err != nil {
		panic(err)
	}
	os.Setenv("XDG_CONFIG_HOME", dir)
	// XDG_STATE_HOME too: the claude launch path stages the system-prompt
	// appendix and MCP config under paths.StateDir()/prompts (pkg/promptfile),
	// and without this a test that exercises resolveSpawnPlan writes launch
	// files into the developer's real ~/.local/state/rafiki.
	os.Setenv("XDG_STATE_HOME", dir)
	// Bare controllers leave Catalog nil. Fundi warms its fallback catalog
	// via http.DefaultClient, even if no prompt is sent. Keep that client
	// synthetic/loopback-only without overriding explicitly injected clients
	// or http.DefaultTransport (which some isolated tests replace).
	loopback := &http.Transport{DialContext: (&net.Dialer{Control: func(_, addr string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(addr)
		if err != nil || !testLoopbackIP(host) {
			return errUnexpectedTestHTTPHost
		}
		return nil
	}}).DialContext}
	http.DefaultClient.Transport = offlineCatalogTransport{loopback: loopback}
	code := m.Run()
	loopback.CloseIdleConnections()
	os.RemoveAll(dir)
	os.Exit(code)
}

var errUnexpectedTestHTTPHost = errors.New("daemon test default HTTP client refuses non-loopback requests")

type offlineCatalogTransport struct{ loopback http.RoundTripper }

func testLoopbackIP(host string) bool {
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Unmap().IsLoopback()
}

func (tr offlineCatalogTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodGet && r.URL.String() == "https://openrouter.ai/api/v1/models" {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: r,
			Body: io.NopCloser(strings.NewReader(`{"data":[{"id":"fixture/offline-model","context_length":12345}]}`)),
		}, nil
	}
	// This applies to each redirect hop too. The private transport has no
	// proxy and its dialer checks the actual address (including localhost).
	if host := r.URL.Hostname(); !strings.EqualFold(host, "localhost") && !testLoopbackIP(host) {
		return nil, errUnexpectedTestHTTPHost
	}
	return tr.loopback.RoundTrip(r)
}

func TestDefaultModelCatalogIsOffline(t *testing.T) {
	cat := routing.NewModelCatalog(http.DefaultClient, time.Hour, slog.Default())
	got, _, ok := cat.ContextWindow("fixture/offline-model")
	ck := assert.NewAborting(t)
	ck.True(ok, "default in-process catalog must read the synthetic snapshot")
	ck.Eq(12345, got)
}

func TestDefaultHTTPClientRefusesExternalRequests(t *testing.T) {
	ck := assert.NewAborting(t)
	const external = "http://192.0.2.1/unexpected"
	// Make an actual request through DefaultClient, not just a predicate
	// check. A local fixture must work, but its external redirect must not.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, external, http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	get := func(url string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		ck.NoError(err)
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			defer resp.Body.Close()
		}
		return resp, err
	}
	resp, err := get(srv.URL)
	ck.NoError(err)
	ck.Eq(http.StatusNoContent, resp.StatusCode)
	for _, url := range []string{external, "https://openrouter.ai/api/v1/providers", srv.URL + "/redirect"} {
		_, err := get(url)
		ck.True(errors.Is(err, errUnexpectedTestHTTPHost), "expected fixture refusal for %s, got %v", url, err)
	}
}

// TestParseControlListenAddr covers every spelling of RAFIKI_CONTROL_LISTEN
// documented in .env.example, docs/guide/configuration.md, and
// docs/reference/control-protocol.md, plus the already-working host:port
// forms and the failure cases.
func TestParseControlListenAddr(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"documented tcp:port form", "tcp:8036", ":8036"},
		{"bare port, no prefix", "8036", ":8036"},
		{"already all-interfaces", ":8036", ":8036"},
		{"host:port", "1.2.3.4:8036", "1.2.3.4:8036"},
		{"tcp: prefix over an already-colon-prefixed port", "tcp::8036", ":8036"},
		{"empty", "", ""},
		{"genuinely invalid", "1.2.3.4:8036:extra", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(paths.ControlListen, tt.in)
			got := parseControlListenAddr()
			assert.NewCollecting(t).Eq(tt.want, got, "parseControlListenAddr(%q) = %q, want", tt.in, got)
		})
	}
}

// TestExecutorsEnabled covers RAFIKI_EXECUTORS_ENABLED's default, which
// depends on whether a TCP control listener is configured: unset defaults ON
// with no control listener (the only path in is the local UDS socket, same
// trust boundary as the daemon's own control socket) and OFF once one is
// set (that path becomes reachable over the network). Explicit values always
// win, and none of them matter without a database to back the store.
func TestExecutorsEnabled(t *testing.T) {
	tests := []struct {
		name         string
		envVal       string // unset when empty and no explicit case; use hasEnv to force ""
		hasEnv       bool
		controlAddr  string
		dbConfigured bool
		want         bool
	}{
		{"unset, no control listener, db configured: defaults on", "", false, "", true, true},
		{"unset, control listener set, db configured: defaults off", "", false, ":8036", true, false},
		{"unset, no control listener, no db: off regardless", "", false, "", false, false},
		{"explicit 1, control listener set, db configured: on", "1", true, ":8036", true, true},
		{"explicit 1, no db: still off", "1", true, "", false, false},
		{"explicit 0, no control listener, db configured: off", "0", true, "", true, false},
		{"explicit false, control listener set, db configured: off", "false", true, ":8036", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.hasEnv {
				t.Setenv(paths.ExecutorsEnabled, tt.envVal)
			} else {
				t.Setenv(paths.ExecutorsEnabled, "")
			}
			got := executorsEnabled(tt.controlAddr, tt.dbConfigured)
			assert.NewCollecting(t).Eq(tt.want, got, "executorsEnabled(%q, %v) = %v, want", tt.controlAddr, tt.dbConfigured, got)
		})
	}
}

// TestParseLogLevel covers the four level names the --log-level help
// advertises, case-insensitivity, and the refusal of everything else —
// including slog's own offset forms ("INFO+2"), which are more power than
// selecting a daemon's verbosity needs.
func TestParseLogLevel(t *testing.T) {
	tests := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"debug", slog.LevelDebug, false},
		{"INFO", slog.LevelInfo, false},
		{" Warn ", slog.LevelWarn, false},
		{"error", slog.LevelError, false},
		{"", slog.LevelInfo, true},
		{"verbose", slog.LevelInfo, true},
		{"INFO+2", slog.LevelInfo, true},
	}
	for _, tt := range tests {
		got, err := parseLogLevel(tt.in)
		assert.NewCollecting(t).False(got != tt.want || (err != nil) != tt.wantErr, "parseLogLevel(%q) = %v, %v; want %v, err=%v", tt.in, got, err, tt.want, tt.wantErr)
	}
}

// TestResolveLogLevel pins the precedence chain (flag > RAFIKI_LOG_LEVEL >
// info) and the asymmetry between the two sources: an invalid flag fails the
// run, an invalid env value warns and falls back to info.
func TestResolveLogLevel(t *testing.T) {
	if level, err := resolveLogLevel("debug"); err != nil || level != slog.LevelDebug {
		t.Errorf("flag debug = %v, %v; want debug, nil", level, err)
	}
	if _, err := resolveLogLevel("louder"); err == nil {
		t.Error("invalid flag must fail the run, got nil error")
	}

	t.Setenv(paths.LogLevel, "warn")
	if level, err := resolveLogLevel(""); err != nil || level != slog.LevelWarn {
		t.Errorf("env warn = %v, %v; want warn, nil", level, err)
	}
	if level, err := resolveLogLevel("error"); err != nil || level != slog.LevelError {
		t.Errorf("flag must beat env = %v, %v; want error, nil", level, err)
	}

	t.Setenv(paths.LogLevel, "nonsense")
	level, err := resolveLogLevel("")
	assert.NewCollecting(t).False(err != nil || level != slog.LevelInfo, "invalid env = %v, %v; want info fallback, nil error", level, err)

	t.Setenv(paths.LogLevel, "")
	if level, err := resolveLogLevel(""); err != nil || level != slog.LevelInfo {
		t.Errorf("unset everywhere = %v, %v; want info, nil", level, err)
	}
}

// A `--` is POSIX end-of-flags: everything after it is an operand, however it is
// spelled, and rewriting one changes what it means. `rafikid db psql -- -Atc …`
// is exactly that case — psql's combined shorthands are operands here, not
// rafikid flags — and normalizeArg would otherwise hand psql a `--Atc` it
// rejects.
func TestNormalizeArgsForPflagStopsAtDoubleDash(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })
	c := assert.NewAborting(t)

	os.Args = []string{"rafikid", "db", "psql", "--db", "postgres://u@h/db", "--", "-Atc", "select 1"}
	normalizeArgsForPflag()
	c.EqDeep([]string{"rafikid", "db", "psql", "--db", "postgres://u@h/db", "--", "-Atc", "select 1"},
		os.Args, "nothing after the -- may be rewritten, got")

	// Before the -- the single-dash long form is still rewritten for pflag: that
	// half of the contract is unchanged.
	os.Args = []string{"rafikid", "fundi", "-model", "x"}
	normalizeArgsForPflag()
	c.EqDeep([]string{"rafikid", "fundi", "--model", "x"}, os.Args,
		"a long form before the -- must still be normalized, got")

	// A multi-character single-dash flag with a value is the class the guard
	// exists for: rewritten before the --, untouched after it. (A lone `-c` would
	// pass either way — single-char args are never rewritten — so it is not the
	// case that pins this.)
	os.Args = []string{"rafikid", "fundi", "-ab=c"}
	normalizeArgsForPflag()
	c.EqDeep([]string{"rafikid", "fundi", "--ab=c"}, os.Args,
		"a long form with a value before the -- must still be normalized, got")

	os.Args = []string{"rafikid", "db", "psql", "--", "-ab=c"}
	normalizeArgsForPflag()
	c.EqDeep([]string{"rafikid", "db", "psql", "--", "-ab=c"}, os.Args,
		"nothing after the -- may be rewritten, got")
}

// The end of the same path, through cobra: what psql is actually handed. This is
// the test the unit-level ones cannot be — it starts from a realistic os.Args,
// runs the normaliser main() runs, and lets the root command parse it.
func TestNormalizeArgsForPflagReachesPsqlUnchanged(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })
	os.Args = []string{"rafikid", "db", "psql", "--db", "postgres://alice@db.example/app", "--", "-Atc", "select 1"}
	normalizeArgsForPflag()

	// psql has to be findable; it is never run (execProcess records instead).
	t.Setenv("PATH", fakePsqlDir(t))
	origExec := execProcess
	t.Cleanup(func() { execProcess = origExec })
	var argv, env []string
	execProcess = func(_ string, a, e []string) error {
		argv, env = a, e
		return nil
	}

	// No SetArgs: ExecuteC reads os.Args[1:], which is the path main() takes.
	err := newRootCmd().Execute()

	c := assert.NewAborting(t)
	c.NoError(err, "the passthrough returned an error")
	c.EqDeep([]string{"psql", "-Atc", "select 1"}, argv, "psql's argv, got")

	host, ok := envValue(env, "PGHOST")
	c.True(ok, "the connection must still arrive through the environment, got: %v", env)
	c.Eq("db.example", host, "PGHOST, got")
	for _, a := range argv {
		c.NotStrContains(a, "db.example", "argv must carry no DSN part, got: %v", argv)
	}
}
