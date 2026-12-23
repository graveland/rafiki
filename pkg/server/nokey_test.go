// SPDX-License-Identifier: Apache-2.0

package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/routing"
)

// A fallback nothing holds a key for is not sent the prompt, and the caller
// sees the primary's own failure.
func TestMessagesProxyDoesNotFailOverWithoutAFallbackKey(t *testing.T) {
	c := assert.NewCollecting(t)
	saved := routing.RetryBackoffs
	routing.RetryBackoffs = nil
	defer func() { routing.RetryBackoffs = saved }()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"primary down"}}`)
	}))
	defer upstream.Close()
	var fallbackHits atomic.Int32
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackHits.Add(1)
		anthropicOK(w, r)
	}))
	defer fallback.Close()

	p := NewMessagesProxy(nil, ContextAuthenticator{}, "", upstream.URL, "", nil, discardLogger())
	p.SetFallback("", fallback.URL, nil)
	p.SetProviderKeyResolver(newFakeKeyResolver(map[string]resolvedKey{
		"anthropic":  {value: "sk-user-key", id: "u1/anthropic/mine"},
		"openrouter": {id: "central"},
	}))
	p.SetBreakers(routing.NewBreakerSet(0))

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`)))

	c.Eq(http.StatusServiceUnavailable, rec.Code, "body=%s", rec.Body.String())
	c.Eq(int32(0), fallbackHits.Load(), "fallback hits")
}

func TestMessagesProxySaysHowToAddAKeyWhenAnUnkeyedRequestIsRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"authentication_error","message":"no key"}}`)
	}))
	defer upstream.Close()

	p := NewMessagesProxy(nil, ContextAuthenticator{}, "", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(newFakeKeyResolver(map[string]resolvedKey{
		"anthropic": {id: "central"},
	}))

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`)))

	c.Eq(http.StatusUnauthorized, rec.Code, "status")
	c.StrContains(rec.Body.String(), "rafiki key add anthropic/", "body names the fix")
	c.StrContains(rec.Body.String(), "--key anthropic/", "and how to fix a running agent")
}

// Both the slash-model route and the chat face send with no key and must say so
// to the caller.
func TestUnkeyedRefusalsOnTheOtherRoutesNameTheFix(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"message":"no key"}}`)
	}))
	defer upstream.Close()
	resolver := newFakeKeyResolver(map[string]resolvedKey{"openrouter": {id: "central"}})

	messages := NewMessagesProxy(nil, ContextAuthenticator{}, "", upstream.URL, "", nil, discardLogger())
	messages.SetFallback("", upstream.URL, nil)
	messages.SetProviderKeyResolver(resolver)
	rec := httptest.NewRecorder()
	messages.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[]}`)))
	c.Eq(http.StatusUnauthorized, rec.Code, "slash route status")
	c.StrContains(rec.Body.String(), "rafiki key add openrouter/", "slash route body")

	chat := NewChatCompletionsProxy(nil, ContextAuthenticator{},
		[]OpenAIUpstream{{Name: "openrouter", BaseURL: upstream.URL}}, nil, "openrouter", discardLogger())
	chat.SetProviderKeyResolver(resolver)
	rec = httptest.NewRecorder()
	chat.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hi"}]}`)))
	c.Eq(http.StatusUnauthorized, rec.Code, "chat status")
	c.StrContains(rec.Body.String(), "rafiki key add openrouter/", "chat body")
}

// An unauthenticated 401 says nothing about the primary, so it must not close a
// breaker that keyed callers opened under the shared central id.
func TestUnkeyedRefusalLeavesTheSharedBreakerOpen(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer upstream.Close()
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "", upstream.URL, "", nil, discardLogger())
	p.SetFallback("", upstream.URL, nil)
	p.SetProviderKeyResolver(newFakeKeyResolver(map[string]resolvedKey{
		"anthropic":  {id: "central"},
		"openrouter": {value: "sk-or", id: "central"},
	}))
	breakers := routing.NewBreakerSet(time.Hour)
	p.SetBreakers(breakers)
	b := breakers.For("anthropic", "central")
	b.RecordResult(time.Now().Add(-2*time.Hour), true)
	c.Require().True(b.Open(), "breaker open before the request")

	p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`)))
	c.True(b.Open(), "breaker still open")
}
