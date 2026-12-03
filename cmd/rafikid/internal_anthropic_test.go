// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/providers"
)

type internalAnthropicTransport func(*http.Request) (*http.Response, error)

func (f internalAnthropicTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// Drive a real send from each client, not just the shared sender factory. A
// subprocess isolates the DefaultTransport replacement from other tests and
// from startProxyFace's asynchronous catalog warm. The transport rejects all
// external destinations before dialing, even when this test is run on a host.
func inProviderTestProcess(t *testing.T) bool {
	t.Helper()
	const child = "RAFIKI_TEST_PROVIDER_PROCESS"
	c := assert.NewAborting(t)
	if os.Getenv(child) != "1" {
		exe, err := os.Executable()
		c.NoError(err)
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1")
		out, err := cmd.CombinedOutput()
		c.NoError(err, "%s", out)
		return false
	}
	return true
}

func TestInternalAnthropicEndpoint(t *testing.T) {
	if !inProviderTestProcess(t) {
		return
	}
	const nativeKey = "synthetic-native-key"
	const otherKey = "synthetic-registry-key"
	t.Setenv("OPENROUTER_API_KEY", "")
	t.Setenv("ANTHROPIC_API_KEY", nativeKey)
	t.Setenv("RAFIKI_TEST_REGISTRY_KEY", otherKey)

	type outbound struct{ url, key, auth, session, router string }
	seen := make(chan outbound, 100)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"msg_test","type":"message","role":"assistant","model":"claude-haiku-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer fake.Close()
	loopback := &http.Transport{}
	defer loopback.CloseIdleConnections()
	http.DefaultTransport = internalAnthropicTransport(func(r *http.Request) (*http.Response, error) {
		u := r.URL.String()
		if r.Method != http.MethodPost {
			return nil, fmt.Errorf("test denied background HTTP: %s", u)
		}
		seen <- outbound{u, r.Header.Get("X-Api-Key"), r.Header.Get("Authorization"),
			r.Header.Get("X-Test-Session"), r.Header.Get("X-OpenRouter-Title")}
		if u != fake.URL+"/gateway/v1/messages" {
			return nil, fmt.Errorf("test denied LLM destination: %s", u)
		}
		return loopback.RoundTrip(r)
	})

	for _, tc := range []struct {
		name, kind, base, session, key, router string
		absent, noAmbient                      bool
	}{
		{name: "configured", kind: "anthropic", base: fake.URL + "/gateway/", session: "X-Test-Session", key: otherKey},
		{name: "unspecified registry", key: nativeKey},
		{name: "empty base URL", kind: "anthropic", key: otherKey},
		{name: "anthropic absent", kind: "anthropic", absent: true},
		{name: "nonnative direct without ambient key", kind: "anthropic-openrouter", base: fake.URL + "/gateway/", session: "X-Test-Session", key: otherKey, router: "rafiki", noAmbient: true},
		{name: "non-native kind at anthropic name", kind: "anthropic-openrouter", base: fake.URL + "/gateway/", session: "X-Test-Session", key: otherKey, router: "rafiki"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			path := filepath.Join(t.TempDir(), "providers.toml")
			t.Setenv("RAFIKI_PROVIDERS", "")
			if tc.noAmbient {
				t.Setenv("ANTHROPIC_API_KEY", "")
			}
			var set *providers.Set
			if tc.kind != "" {
				t.Setenv("RAFIKI_PROVIDERS", path)
				toml := fmt.Sprintf(`default_provider = "anthropic"
[providers.anthropic]
kind = %q
base_url = %q
session_header = %q
api_key_env = "RAFIKI_TEST_REGISTRY_KEY"
`, tc.kind, tc.base, tc.session)
				if tc.absent {
					toml = `default_provider = "other"
[providers.other]
kind = "anthropic"
`
				}
				c.NoError(os.WriteFile(path, []byte(toml), 0600))
				var err error
				set, err = providers.Load(path)
				c.NoError(err)
			}
			face, err := startProxyFace(t.Context(), faceOptions{
				Providers: set, Listen: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler),
			})
			c.NoError(err)
			defer face.Close(t.Context())
			cli, _, proxied, err := resolveUpstream("", "")
			c.NoError(err)
			c.False(proxied)

			for _, entry := range []struct {
				name   string
				client *llm.Client
			}{{"proxy face internal client", face.LLM}, {"analyze direct client", cli}} {
				t.Run(entry.name, func(t *testing.T) {
					c := assert.NewAborting(t)
					conv, err := entry.client.Conversation(t.Context(), llm.NewConversation("", "test"),
						llm.Model("anthropic/claude-haiku-4-5"), llm.MaxTokens(1))
					c.NoError(err)
					ctx := llm.WithSessionID(t.Context(), "synthetic-session")
					_, err = conv.Send(ctx, llm.UserText("synthetic probe"))
					if tc.absent {
						if err == nil {
							t.Fatal("missing provider unexpectedly served a request")
						}
						c.StrContains(err.Error(), "unknown provider")
						c.Eq(0, len(seen), "no request for missing provider")
						return
					}
					select {
					case got := <-seen:
						if tc.base == "" {
							c.Eq("https://api.anthropic.com/v1/messages", got.url)
							if err == nil {
								t.Fatal("send to the public default was not denied")
							}
							c.StrContains(err.Error(), "test denied LLM destination")
						} else {
							c.Eq(fake.URL+"/gateway/v1/messages", got.url)
							c.NoError(err)
						}
						c.Eq(nativeOrRegistry(tc.key), nativeOrRegistry(got.key), "selected API credential")
						c.Eq("", got.auth, "must not use bearer auth")
						c.Eq(tc.router, got.router)
						wantSession := ""
						if tc.session != "" {
							wantSession = "synthetic-session"
						}
						c.Eq(wantSession, got.session, "configured session header")
					default:
						t.Fatalf("no LLM request observed: %v", err)
					}
					c.Eq(0, len(seen), "exactly one outbound request per send")
				})
			}
		})
	}
}

// Only synthetic values are used, but keep credential material out of test logs.
func nativeOrRegistry(key string) string {
	switch key {
	case "synthetic-native-key":
		return "native"
	case "synthetic-registry-key":
		return "registry"
	default:
		return "unknown"
	}
}
