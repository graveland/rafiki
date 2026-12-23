package integration_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// This launches the real daemon, including its catalog warm on successful
// boots. Run only with a scratch PostgreSQL server in the same network-none
// namespace. The deny witness is a second layer, not network isolation.
func TestProviderRegistryStartup(t *testing.T) {
	if os.Getenv("RAFIKI_TEST_PROVIDER_REGISTRY_STARTUP") != "1" {
		t.Skip("requires isolated network-none scratch; set RAFIKI_TEST_PROVIDER_REGISTRY_STARTUP=1 there")
	}
	ck := assert.NewAborting(t)
	interfaces, err := net.Interfaces()
	ck.NoError(err, "inspect network namespace")
	ck.Eq(1, len(interfaces), "only the loopback interface may exist")
	ck.Eq("lo", interfaces[0].Name, "Linux loopback interface")

	var mu sync.Mutex
	var requests []string
	deny := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.Host)
		mu.Unlock()
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(deny.Close)
	drain := func() []string {
		mu.Lock()
		defer mu.Unlock()
		seen := requests
		requests = nil
		return seen
	}
	proxyEnv := []string{"HTTP_PROXY=" + deny.URL, "HTTPS_PROXY=" + deny.URL, "ALL_PROXY=" + deny.URL,
		"NO_PROXY=", "http_proxy=", "https_proxy=", "all_proxy=", "no_proxy="}

	const secret = "synthetic-registry-canary"
	const valid = "default_provider = 'anthropic'\n[providers.anthropic]\nkind = 'anthropic'\nbase_url = 'http://127.0.0.1:1'\n"
	for _, tc := range []struct {
		name, contents, want string
		makeSpecial          func(string) error
		args                 []string
		implicit             bool
	}{
		{name: "missing", want: "file not found"},
		{name: "standalone fundi missing", want: "file not found", args: []string{"fundi", "--model", "anthropic/claude-test"}},
		{name: "malformed", contents: "default_provider = [\"" + secret, want: "invalid TOML"},
		{name: "invalid", contents: "default_provider = 'anthropic'\n[providers.anthropic]\nkind = '" + secret + "'\n", want: "unknown kind"},
		{name: "bad endpoint", contents: "default_provider = 'anthropic'\n[providers.anthropic]\nkind = 'anthropic'\nbase_url = 'ftp://" + secret + "'\n", want: "base_url must be an absolute HTTP(S) URL"},
		{name: "unreadable", contents: valid, makeSpecial: func(path string) error { return os.Chmod(path, 0) }, want: "cannot open file for reading"},
		{name: "directory", makeSpecial: func(path string) error { return os.Mkdir(path, 0o700) }, want: "not a regular file"},
		{name: "fifo", makeSpecial: func(path string) error { return syscall.Mkfifo(path, 0o600) }, want: "not a regular file"},
		{name: "implicit malformed", contents: "default_provider = [\"" + secret, want: "invalid TOML", implicit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "unreadable" && os.Geteuid() == 0 {
				t.Skip("mode 000 requires a non-root test user")
			}
			ck := assert.NewAborting(t)
			dir := t.TempDir()
			path := filepath.Join(dir, "registry.toml")
			provEnv := "RAFIKI_PROVIDERS=" + path
			if tc.implicit {
				path = filepath.Join(dir, "rafiki", "providers.toml")
				provEnv = "RAFIKI_PROVIDERS="
				ck.NoError(os.MkdirAll(filepath.Dir(path), 0o700), "make implicit config directory")
			}
			if tc.contents != "" {
				ck.NoError(os.WriteFile(path, []byte(tc.contents), 0o600), "write fixture")
			}
			if tc.makeSpecial != nil {
				ck.NoError(tc.makeSpecial(path), "prepare fixture")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			socket := filepath.Join(dir, "state", "control.sock")
			args := tc.args
			if args == nil {
				args = []string{"--listen", "127.0.0.1:0"}
			}
			cmd := exec.CommandContext(ctx, daemonBinary(), args...)
			cmd.Env = append(os.Environ(), "HOME="+dir, "XDG_CONFIG_HOME="+dir,
				"XDG_STATE_HOME="+dir, "XDG_RUNTIME_DIR="+dir, "RAFIKI_CONFIG="+filepath.Join(dir, "rafikid.toml"),
				"RAFIKI_SOCKET="+socket, "RAFIKI_DB=embedded", provEnv)
			cmd.Env = append(cmd.Env, noRealProviderEnv()...)
			cmd.Env = append(cmd.Env, proxyEnv...)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			ck.Eq(true, errors.As(err, &exit), "process must refuse startup: %v\n%s", err, out)
			ck.Eq(1, exit.ExitCode(), "registry refusal must not hit the context timeout: %s", out)
			if tc.implicit {
				ck.StrContains(string(out), "providers: "+path, "implicit failure names the file")
			} else {
				ck.StrContains(string(out), "provider registry (RAFIKI_PROVIDERS=", "explicit failure")
			}
			ck.StrContains(string(out), tc.want, "failure reason")
			ck.NotStrContains(string(out), secret, "diagnostic must redact registry contents")
			ck.NotStrContains(string(out), "listening", "no listen announcement")
			_, err = os.Stat(filepath.Dir(socket))
			ck.Eq(true, errors.Is(err, os.ErrNotExist), "refusal must precede even making the socket directory")
			ck.Eq(0, len(drain()), "no outbound HTTP or CONNECT attempt")
		})
	}

	for _, tc := range []struct{ name, log string }{
		{"valid explicit", `msg="provider registry loaded" providers=[anthropic]` + "\n"},
		{"implicit missing", `msg="provider registry loaded" providers="[anthropic openrouter]"` + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.Eq(true, os.Getenv("RAFIKI_TEST_DSN") != "", "positive boots require scratch Postgres")
			path := ""
			if tc.name == "valid explicit" {
				path = filepath.Join(t.TempDir(), "registry.toml")
				ck.NoError(os.WriteFile(path, []byte(valid), 0o600), "write valid registry")
			}
			configDir := t.TempDir()
			env := append([]string{"XDG_CONFIG_HOME=" + configDir, "RAFIKI_CONFIG=" + filepath.Join(configDir, "rafikid.toml"),
				"RAFIKI_PROVIDERS=" + path}, proxyEnv...)
			d := bootDaemonDB(t, "provider-registry-startup", env...)
			t.Cleanup(func() { _ = os.RemoveAll(d.homeDir) })
			ck.StrContains(d.stderr.String(), tc.log, "registry selection")
			ck.NotStrContains(d.stderr.String(), secret, "startup diagnostics redact registry contents")
			d.stopDaemonNoRemove()
			// Successful starts retain the existing catalog warm, which can
			// attempt a CONNECT but cannot get past our loopback deny witness.
			for _, target := range drain() {
				ck.Eq("CONNECT openrouter.ai:443", target, "only the catalog warm may attempt egress")
			}
		})
	}
}
