// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestProxyFaceRegistryOpenRouter(t *testing.T) {
	if !inProviderTestProcess(t) {
		return
	}
	// The face's HTTP handlers use their own transports. Deny external URLs
	// through a loopback proxy there and through a pre-dial guard for llm.Client.
	var denied atomic.Int32
	deny := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		denied.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer deny.Close()
	for _, name := range []string{"HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"} {
		t.Setenv(name, deny.URL)
	}
	t.Setenv("NO_PROXY", "127.0.0.1")
	t.Setenv("no_proxy", "127.0.0.1")
	t.Setenv("OPENROUTER_API_KEY", "synthetic-ambient-openrouter")
	t.Setenv("ANTHROPIC_API_KEY", "synthetic-ambient-anthropic")
	t.Setenv("RAFIKI_TEST_ROUTER_KEY", "synthetic-registry-openrouter")
	t.Setenv("RAFIKI_TEST_NATIVE_KEY", "synthetic-registry-anthropic")
	var nativeCalls, routerCalls atomic.Int32
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nativeCalls.Add(1)
		if r.URL.Path != "/native/v1/messages" || r.Header.Get("x-api-key") != "synthetic-registry-anthropic" || r.Header.Get("Authorization") != "" {
			t.Error("native request has wrong path or credential shape")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API."}}`)
	}))
	defer native.Close()
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := routerCalls.Add(1)
		validAuth := r.Header.Get("Authorization") == "Bearer synthetic-registry-openrouter" && r.Header.Get("x-api-key") == ""
		if call == 1 { // internal Anthropic-dialect sender uses x-api-key
			validAuth = r.Header.Get("Authorization") == "" && r.Header.Get("x-api-key") == "synthetic-registry-openrouter"
		}
		if (r.URL.Path != "/router/v1/messages" && r.URL.Path != "/router/v1/chat/completions") || !validAuth {
			t.Error("OpenRouter request has wrong path or credential shape")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_test","type":"message","role":"assistant","model":"test/model","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer router.Close()
	rt := &http.Transport{}
	defer rt.CloseIdleConnections()
	http.DefaultTransport = internalAnthropicTransport(func(r *http.Request) (*http.Response, error) {
		u := r.URL.String()
		if strings.HasPrefix(u, "http://127.0.0.1:") {
			return rt.RoundTrip(r)
		}
		if r.Method == http.MethodPost {
			denied.Add(1)
		}
		return nil, fmt.Errorf("test denied non-loopback request")
	})
	for _, name := range []string{"configured", "absent", "wrong kind", "configured key unset"} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			nativeCalls.Store(0)
			routerCalls.Store(0)
			denied.Store(0)
			set := &providers.Set{DefaultProvider: "anthropic", Providers: map[string]providers.Provider{
				"anthropic": {Name: "anthropic", Kind: providers.KindAnthropic, BaseURL: native.URL + "/native/", APIKeyEnv: "RAFIKI_TEST_NATIVE_KEY"},
			}}
			switch name {
			case "configured", "configured key unset":
				set.Providers["openrouter"] = providers.Provider{Name: "openrouter", Kind: providers.KindAnthropicOpenRouter, BaseURL: router.URL + "/router/", APIKeyEnv: "RAFIKI_TEST_ROUTER_KEY"}
				if name != "configured" {
					t.Setenv("RAFIKI_TEST_ROUTER_KEY", "")
				}
			case "wrong kind":
				set.Providers["openrouter"] = providers.Provider{Name: "openrouter", Kind: providers.KindOpenAI, BaseURL: router.URL + "/wrong/"}
			}
			face, err := startProxyFace(t.Context(), faceOptions{Providers: set, Listen: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler)})
			c.NoError(err)
			defer face.Close(t.Context())
			post := func(path, model string) int {
				body := fmt.Sprintf(`{"model":%q,"max_tokens":2,"messages":[{"role":"user","content":"synthetic"}]}`, model)
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, face.URL+path, strings.NewReader(body))
				c.NoError(err)
				req.Header.Set("Authorization", "Bearer "+face.Token)
				req.Header.Set("Content-Type", "application/json")
				rsp, err := http.DefaultClient.Do(req)
				c.NoError(err)
				defer rsp.Body.Close()
				_, err = io.Copy(io.Discard, rsp.Body)
				c.NoError(err)
				return rsp.StatusCode
			}
			if name == "configured" {
				conv, err := face.LLM.Conversation(t.Context(), llm.NewConversation("", "test"), llm.Model("openrouter/test/model"))
				c.NoError(err)
				_, err = conv.Send(t.Context(), llm.UserText("synthetic"))
				c.NoError(err)
				c.Eq(int32(1), routerCalls.Load(), "one internal send")
				c.Eq(http.StatusOK, post("/v1/messages", "test/model"), "slash route")
				c.Eq(int32(2), routerCalls.Load(), "one slash send")
				c.Eq(http.StatusOK, post("/v1/messages", "claude-haiku-4-5"), "credit failure uses configured fallback")
				c.Eq(int32(3), routerCalls.Load(), "one fallback send")
				c.Eq(http.StatusOK, post("/v1/chat/completions", "test/model"), "chat uses same OpenRouter entry")
				c.Eq(int32(4), routerCalls.Load(), "one chat send")
			} else {
				c.Eq(http.StatusBadGateway, post("/v1/messages", "test/model"), "unconfigured slash route must refuse")
				c.Eq(http.StatusBadRequest, post("/v1/messages", "claude-haiku-4-5"), "native rejection without failover")
				c.Eq(int32(0), routerCalls.Load(), "no OpenRouter request")
			}
			c.Eq(int32(1), nativeCalls.Load(), "only the native request hits the native gateway")
			c.Eq(int32(0), denied.Load(), "no attempted non-loopback generation request")
		})
	}
}

// Drive the mounted face with both auth modes, so refusing by accident at the
// auth layer or after a failed dial does not satisfy the regression.
func TestProxyFaceRefusesUnavailableNativeRegistryRoute(t *testing.T) {
	if !inProviderProcessWithDenyWitness(t) {
		return
	}
	// A regressed path may classify the intentionally denied CONNECT as a
	// transport error. Don't wait through production passthrough backoffs.
	routing.RetryBackoffs = nil
	t.Setenv("ANTHROPIC_API_KEY", "synthetic-ambient-key")
	t.Setenv("OPENROUTER_API_KEY", "")
	// Block catalog metadata at its separate default transport so the CONNECT
	// witness below only sees attempts made by the mounted face handlers.
	rt := &http.Transport{}
	defer rt.CloseIdleConnections()
	http.DefaultTransport = internalAnthropicTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Hostname() == "127.0.0.1" {
			return rt.RoundTrip(r)
		}
		return nil, fmt.Errorf("test denied catalog traffic")
	})
	var wrongCalls atomic.Int32
	wrong := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wrongCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer wrong.Close()
	for _, name := range []string{"absent", "wrong kind"} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			set := &providers.Set{DefaultProvider: "local", Providers: map[string]providers.Provider{
				"local": {Name: "local", Kind: providers.KindOpenAI, BaseURL: wrong.URL},
			}}
			if name == "wrong kind" {
				set.Providers["anthropic"] = providers.Provider{Name: "anthropic", Kind: providers.KindAnthropicOpenRouter, BaseURL: wrong.URL}
			}
			face, err := startProxyFace(t.Context(), faceOptions{Providers: set, Listen: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler), Users: fakeUserStore{token: "rfk_sentinel", id: users.Identity{UserID: "test-user"}}})
			c.Require().NoError(err)
			defer face.Close(t.Context())
			for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens", "/api/hello"} {
				for _, passthrough := range []bool{false, true} {
					method := http.MethodPost
					if path == "/api/hello" {
						method = http.MethodHead
					}
					req, err := http.NewRequestWithContext(t.Context(), method, face.URL+path, strings.NewReader(`{"model":"claude-haiku-4-5","max_tokens":2,"messages":[{"role":"user","content":"synthetic"}]}`))
					c.Require().NoError(err)
					req.Header.Set("Content-Type", "application/json")
					if passthrough {
						req.Header.Set("X-Rafiki-Token", "rfk_sentinel")
						req.Header.Set("Authorization", "Bearer synthetic-caller-oauth")
					} else {
						req.Header.Set("Authorization", "Bearer "+face.Token)
					}
					resp, err := http.DefaultClient.Do(req)
					c.Require().NoError(err)
					body, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					c.NoError(err)
					c.Eq(http.StatusBadGateway, resp.StatusCode, "%s passthrough=%t", path, passthrough)
					if method != http.MethodHead {
						c.StrContains(string(body), "native Anthropic Messages route requires", "%s passthrough=%t", path, passthrough)
					}
				}
			}
			c.Eq(int32(0), wrongCalls.Swap(0), "no request to a mismatched dialect")
		})
	}
}

func TestProxyFaceWarnsForMissingConfiguredNativeKey(t *testing.T) {
	t.Setenv("RAFIKI_TEST_GATEWAY_KEY", "")
	t.Setenv("ANTHROPIC_API_KEY", "synthetic-ambient-key")
	for _, keyEnv := range []string{"RAFIKI_TEST_GATEWAY_KEY", ""} {
		c := assert.NewAborting(t)
		var logs syncBuffer
		set := &providers.Set{DefaultProvider: "anthropic", Providers: map[string]providers.Provider{
			"anthropic": {Name: "anthropic", Kind: providers.KindAnthropic, APIKeyEnv: keyEnv, BaseURL: "http://127.0.0.1:1"},
		}}
		face, err := startProxyFace(t.Context(), faceOptions{Providers: set, Listen: "127.0.0.1:0", Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		c.NoError(err)
		face.Close(t.Context())
		if keyEnv != "" {
			c.StrContains(logs.String(), "level=WARN msg=\"native Anthropic key is unset", "actionable startup warning")
			c.StrContains(logs.String(), "api_key_env="+keyEnv)
		} else {
			c.NotStrContains(logs.String(), "native Anthropic", "configured keyless gateway doesn't warn")
		}
		c.NotStrContains(logs.String(), "synthetic-ambient-key")
	}
}

// Inherit proxy settings before the subprocess's first ProxyFromEnvironment
// call. A regressed face must not reach a real upstream even on a normal host.
func inProviderProcessWithDenyWitness(t *testing.T) bool {
	t.Helper()
	if os.Getenv("RAFIKI_TEST_PROVIDER_PROCESS") != "1" {
		var denied atomic.Int32
		deny := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			denied.Add(1)
			w.WriteHeader(http.StatusForbidden)
		}))
		t.Cleanup(deny.Close)
		t.Cleanup(func() { assert.NewCollecting(t).Eq(int32(0), denied.Load(), "no public CONNECT attempts") })
		for _, name := range []string{"HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"} {
			t.Setenv(name, deny.URL)
		}
		t.Setenv("NO_PROXY", "127.0.0.1")
		t.Setenv("no_proxy", "127.0.0.1")
		inProviderTestProcess(t)
		return false
	}
	return true
}

func TestProxyFacePassthroughOnlyTrustsConfiguredEndpoint(t *testing.T) {
	if !inProviderProcessWithDenyWitness(t) {
		return
	}
	t.Setenv("ANTHROPIC_API_KEY", "synthetic-daemon-key")
	t.Setenv("OPENROUTER_API_KEY", "")
	// Catalog metadata is unrelated to generation; deny it before a dial.
	rt := &http.Transport{}
	defer rt.CloseIdleConnections()
	http.DefaultTransport = internalAnthropicTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Hostname() == "127.0.0.1" {
			return rt.RoundTrip(r)
		}
		return nil, fmt.Errorf("test denied catalog request")
	})
	var targetCalls, redirectedCalls atomic.Int32
	redirected := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectedCalls.Add(1)
		if r.Header.Get("Authorization") != "" {
			t.Error("redirect destination received a credential")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer redirected.Close()
	var redirect atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetCalls.Add(1)
		if r.URL.Path != "/trusted/v1/messages" && r.URL.Path != "/trusted/v1/messages/count_tokens" {
			t.Error("wrong upstream path")
		}
		if r.Header.Get("Authorization") != "Bearer synthetic-caller-oauth" || r.Header.Get("x-api-key") != "" || r.Header.Get("X-Rafiki-Token") != "" {
			t.Error("wrong upstream credential shape")
		}
		if redirect.Load() {
			// Same hostname, different port: Go's default would forward Authorization.
			w.Header().Set("Location", redirected.URL+"/untrusted")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/count_tokens") {
			_, _ = io.WriteString(w, `{"input_tokens":2}`)
		} else {
			_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn","usage":{"output_tokens":1}}`)
		}
	}))
	defer target.Close()
	set := providers.Default()
	p := set.Providers["anthropic"]
	p.BaseURL = target.URL + "/trusted/"
	set.Providers["anthropic"] = p
	face, err := startProxyFace(t.Context(), faceOptions{Providers: set, Listen: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler), Users: fakeUserStore{token: "rfk_sentinel", id: users.Identity{UserID: "test-user"}}})
	c := assert.NewCollecting(t)
	c.Require().NoError(err)
	defer face.Close(t.Context())
	for _, redirecting := range []bool{false, true} {
		redirect.Store(redirecting)
		for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens"} {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, face.URL+path, strings.NewReader(`{"model":"claude-haiku-4-5","max_tokens":2,"messages":[{"role":"user","content":"synthetic"}]}`))
			c.Require().NoError(err)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Rafiki-Token", "rfk_sentinel")
			req.Header.Set("Authorization", "Bearer synthetic-caller-oauth")
			client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			resp, err := client.Do(req)
			c.Require().NoError(err)
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			c.NoError(err)
			if redirecting {
				c.Eq(http.StatusBadGateway, resp.StatusCode)
				c.Eq("", resp.Header.Get("Location"))
				c.StrContains(string(body), "configure its final base_url")
			} else {
				c.Eq(http.StatusOK, resp.StatusCode)
			}
		}
	}
	c.Eq(int32(4), targetCalls.Load(), "one request to the configured endpoint per call")
	c.Eq(int32(0), redirectedCalls.Load(), "redirect target must not be contacted")
}

func TestProxyFaceWarnsIfCustomRegistryDisablesNativeRoute(t *testing.T) {
	for _, kind := range []providers.Kind{"", providers.KindAnthropicOpenRouter} {
		var logs syncBuffer
		set := providers.Default()
		set.DefaultProvider = "openrouter"
		delete(set.Providers, "anthropic")
		if kind != "" {
			set.Providers["anthropic"] = providers.Provider{Name: "anthropic", Kind: kind}
		}
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		cat := routing.NewModelCatalog(&http.Client{Transport: internalAnthropicTransport(func(*http.Request) (*http.Response, error) { return nil, fmt.Errorf("test denies catalog request") })}, 0, logger)
		face, err := startProxyFace(t.Context(), faceOptions{Providers: set, Listen: "127.0.0.1:0", Logger: logger, Catalog: cat})
		c := assert.NewAborting(t)
		c.NoError(err)
		face.Close(t.Context())
		c.StrContains(logs.String(), "level=WARN msg=\"native Anthropic Messages and Claude subscription passthrough are disabled")
		c.StrContains(logs.String(), "add [providers.anthropic] with kind=anthropic")
	}
}
