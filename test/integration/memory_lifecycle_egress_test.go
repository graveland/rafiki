// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// This is an extra fixture guard, not evidence of Docker configuration. The
// runner must independently verify network mode, routes and mounts.
func requireLifecycleLoopback(t *testing.T) {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil || len(ifaces) != 1 || ifaces[0].Name != "lo" || ifaces[0].Flags&net.FlagLoopback == 0 {
		t.Fatalf("lifecycle fixtures require a verified network-none namespace with only lo: %v (%v)", ifaces, err)
	}
	for _, table := range []string{"/proc/net/route", "/proc/net/ipv6_route"} {
		data, err := os.ReadFile(table)
		if err != nil {
			t.Fatalf("cannot verify lifecycle network namespace: %v", err)
		}
		for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 0 {
				continue
			}
			if table == "/proc/net/route" {
				if i == 0 && fields[0] == "Iface" {
					continue
				}
				if len(fields) < 2 || fields[0] != "lo" || fields[1] == "00000000" {
					t.Fatal("unexpected IPv4 route in lifecycle namespace")
				}
				continue
			}
			if len(fields) != 10 || fields[9] != "lo" {
				t.Fatal("unexpected IPv6 route interface in lifecycle namespace")
			}
			flags, err := strconv.ParseUint(fields[8], 16, 32)
			// Linux can report an inert unreachable default without RTF_UP.
			if err != nil || (fields[1] == "00" && flags&1 != 0) {
				t.Fatal("unexpected IPv6 default route in lifecycle namespace")
			}
		}
	}
}

const (
	catalogConnect   = "openrouter.ai:443"
	anthropicConnect = "api.anthropic.com:443"
)

type lifecycleEgressWitness struct {
	server     *httptest.Server
	mu         sync.Mutex
	connects   map[string]int
	unexpected bool
}

func newLifecycleEgressWitness(t *testing.T, expectFallback bool) *lifecycleEgressWitness {
	t.Helper()
	w := &lifecycleEgressWitness{connects: make(map[string]int)}
	w.server = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.mu.Lock()
		// Never retain a request, headers, URL path/query, body or credentials.
		if r.Method == http.MethodConnect {
			switch r.Host {
			case catalogConnect, anthropicConnect:
				w.connects[r.Host]++
			default:
				w.unexpected = true // discard even the authority for unknown targets
			}
		} else {
			w.unexpected = true
		}
		w.mu.Unlock()
		http.Error(rw, "fixture denies non-loopback egress", http.StatusForbidden)
	}))
	// Registered before daemon startup, so all daemon cleanup runs first.
	t.Cleanup(func() {
		w.server.Close()
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.unexpected {
			t.Error("deny proxy received an unexpected method or target (details discarded)")
		}
		for target, n := range w.connects {
			switch {
			case target == catalogConnect:
				// The background model catalog warms against OpenRouter even when the
				// only configured provider is local. It is denied, not an allowed route.
				t.Logf("deny witness: %d background CONNECT %s", n, target)
			case expectFallback && target == anthropicConnect:
				t.Logf("deny witness: %d sender CONNECT %s", n, target)
			default:
				t.Errorf("deny witness: unexpected CONNECT %s (%d)", target, n)
			}
		}
	})
	return w
}

func (w *lifecycleEgressWitness) count(target string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.connects[target]
}

func (w *lifecycleEgressWitness) env() []string {
	url := w.server.URL
	return []string{"HTTP_PROXY=" + url, "HTTPS_PROXY=" + url, "ALL_PROXY=" + url, "NO_PROXY=", "http_proxy=" + url, "https_proxy=" + url, "all_proxy=" + url, "no_proxy="}
}

func lifecycleRegistry(t *testing.T, baseURL string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "providers.toml")
	assert.NewAborting(t).NoError(os.WriteFile(path, fmt.Appendf(nil, `default_provider = "anthropic"
[providers.anthropic]
kind = "anthropic"
base_url = %q
`, baseURL), 0600))
	return path
}

func requireLifecycleRegistry(t *testing.T, d *daemon) {
	t.Helper()
	for line := range strings.SplitSeq(d.stderr.String(), "\n") {
		if strings.HasSuffix(line, ` msg="provider registry loaded" providers=[anthropic]`) {
			return
		}
	}
	t.Fatal("lifecycle daemon did not report loading exactly [anthropic]")
}

// This contract depends on the explicit-registry product fix. Unlike the
// sender fallback control, neither case may boot or do routing work.
func TestMemoryLifecycleAdmissionExplicitRegistryRefused(t *testing.T) {
	for _, name := range []string{"missing", "invalid"} {
		t.Run(name, func(t *testing.T) {
			pool := lifecycleScratch(t)
			ck := assert.NewAborting(t)
			ck.NoError(pool.Ping(t.Context()))
			w := newLifecycleEgressWitness(t, false)
			home := t.TempDir()
			registry := filepath.Join(home, "providers.toml")
			if name == "invalid" {
				ck.NoError(os.WriteFile(registry, []byte("[providers.anthropic"), 0600))
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, daemonBinary())
			cmd.Env = append(telemetryConfigEnv(t), noRealProviderEnv()...)
			cmd.Env = append(cmd.Env, "HOME="+home, "XDG_RUNTIME_DIR="+home, "XDG_DATA_HOME="+home,
				"XDG_STATE_HOME="+home, "XDG_CACHE_HOME="+home, "RAFIKI_PROVIDERS="+registry,
				"RAFIKI_DB="+os.Getenv("RAFIKI_TEST_DSN"), "RAFIKI_PROXY_LISTEN=127.0.0.1:0",
				"RAFIKI_PROXY_KINDS=claude", "RAFIKI_EXECUTORS_ENABLED=0", "OTEL_SDK_DISABLED=true",
				"RAFIKI_CONTROL_LISTEN=", "RAFIKI_PPROF_LISTEN=off", "ANTHROPIC_AUTH_TOKEN=",
				"OPENAI_API_KEY=", "GEMINI_API_KEY=", "RAFIKI_SECRETS_KEY=")
			cmd.Env = append(cmd.Env, w.env()...)
			out, err := cmd.CombinedOutput()
			ck.NoError(ctx.Err(), "daemon must refuse startup, not time out")
			var exit *exec.ExitError
			ck.True(errors.As(err, &exit), "expected startup refusal: %v", err)
			ck.Eq(1, exit.ExitCode())
			ck.StrContains(string(out), "RAFIKI_PROVIDERS")
			ck.StrContains(string(out), registry)
			ck.False(proxyListenLog.Match(out), "proxy started despite bad explicit registry")
			_, err = os.Lstat(filepath.Join(home, "rafiki", "controller.sock"))
			ck.True(errors.Is(err, os.ErrNotExist), "Control socket should not have been created: %v", err)
			ck.Eq(0, w.count(catalogConnect), "must refuse before catalog warm")
			ck.Eq(0, w.count(anthropicConnect))
		})
	}
}
