// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

type resolvedKeyCall struct {
	caller   KeyCaller
	provider string
}

type notedConversationKey struct {
	ownerUserID string
	convID      string
	provider    string
	keyID       string
}

// fakeProviderKeyResolver answers ProxyKey from a table keyed by provider and
// records every caller it saw. A provider with no entry is a MissingError.
type fakeProviderKeyResolver struct {
	mu    sync.Mutex
	keys  map[string]resolvedKey
	calls []resolvedKeyCall
	notes []notedConversationKey
	// failCall, when true, fails every ProxyKey: a test that asserts the
	// resolver is never consulted for passthrough fails if it is called.
	failCall bool
}

type resolvedKey struct {
	value string
	id    string
	err   error
}

func newFakeKeyResolver(keys map[string]resolvedKey) *fakeProviderKeyResolver {
	return &fakeProviderKeyResolver{keys: keys}
}

func (f *fakeProviderKeyResolver) ProxyKey(_ context.Context, caller KeyCaller, provider string) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, resolvedKeyCall{caller: caller, provider: provider})
	if f.failCall {
		return "", "", errors.New("resolver must not be called")
	}
	return f.lookupLocked(provider)
}

func (f *fakeProviderKeyResolver) lookupLocked(provider string) (string, string, error) {
	k, ok := f.keys[provider]
	if !ok {
		return "", "", &providerkeys.MissingError{Provider: provider}
	}
	return k.value, k.id, k.err
}

func (f *fakeProviderKeyResolver) NoteConversation(_ context.Context, ownerUserID, convID, provider, keyID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notes = append(f.notes, notedConversationKey{ownerUserID: ownerUserID, convID: convID, provider: provider, keyID: keyID})
}

func (f *fakeProviderKeyResolver) callsFor() []resolvedKeyCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]resolvedKeyCall(nil), f.calls...)
}

func (f *fakeProviderKeyResolver) noted() []notedConversationKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]notedConversationKey(nil), f.notes...)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

func anthropicOK(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"type":"message","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
}

func childAuth(t *testing.T, proof ChildTokenProofLookup) *UserTokenAuth {
	t.Helper()
	st := &stubStore{tokens: map[string]users.Identity{
		"rfk_user": {UserID: "u1", Username: "alice"},
	}}
	a := NewUserTokenAuth(st, "boot-secret", time.Second)
	a.SetChildTokenProofLookup(proof)
	return a
}

func TestParseProviderKeyHeader(t *testing.T) {
	c := assert.NewAborting(t)

	got, err := ParseProviderKeyHeader("openrouter/acme,anthropic/personal")
	c.NoError(err, "valid header")
	c.EqDeep(map[string]string{"openrouter": "acme", "anthropic": "personal"}, got, "parsed selection")

	got, err = ParseProviderKeyHeader("  openrouter/central ")
	c.NoError(err, "central is a valid selection")
	c.EqDeep(map[string]string{"openrouter": "central"}, got, "central")

	got, err = ParseProviderKeyHeader("   ")
	c.NoError(err, "empty header")
	c.Nil(got, "empty header has no selection")

	for _, bad := range []string{
		"openrouter", "openrouter/ACME", "/acme", "openrouter/",
		"openrouter/acme,", "openrouter/acme,openrouter/other",
	} {
		_, err := ParseProviderKeyHeader(bad)
		c.Error(err, "malformed header %q", bad)
	}
}

func TestUserAuthChildTokenProof(t *testing.T) {
	t.Run("unknown token is 401", func(t *testing.T) {
		c := assert.NewAborting(t)
		a := childAuth(t, func(token string) (string, string, bool, error) {
			return "", "", false, nil
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set("Authorization", "Bearer boot-secret")
		req.Header.Set(proxyenv.ChildTokenHeader, "not-a-secret")
		rec, _ := serve(a, req)
		c.Eq(http.StatusUnauthorized, rec.Code, "status")
	})

	t.Run("lookup outage is 503", func(t *testing.T) {
		c := assert.NewAborting(t)
		a := childAuth(t, func(token string) (string, string, bool, error) {
			return "", "", false, errors.New("child store down")
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set("Authorization", "Bearer boot-secret")
		req.Header.Set(proxyenv.ChildTokenHeader, "secret")
		rec, _ := serve(a, req)
		c.Eq(http.StatusServiceUnavailable, rec.Code, "status")
		c.NotStrContains(rec.Body.String(), "child store down", "lookup error text leaked")
	})

	t.Run("mismatched session is 403", func(t *testing.T) {
		c := assert.NewAborting(t)
		a := childAuth(t, func(token string) (string, string, bool, error) {
			return "c_A", "u_A", true, nil
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set("Authorization", "Bearer boot-secret")
		req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
		req.Header.Set("X-Rafiki-Session", "c_B")
		rec, _ := serve(a, req)
		c.Eq(http.StatusForbidden, rec.Code, "status")
	})

	t.Run("verified child does not change Identity.Via", func(t *testing.T) {
		c := assert.NewAborting(t)
		a := childAuth(t, func(token string) (string, string, bool, error) {
			return "c_A", "u_A", true, nil
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set("Authorization", "Bearer boot-secret")
		req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
		req.Header.Set("X-Rafiki-Session", "c_A")
		var got *Identity
		var verified VerifiedChild
		var hasVerified bool
		h := a.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			got = IdentityFromContext(r.Context())
			verified, hasVerified = VerifiedChildFrom(r.Context())
		}))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		c.Eq(http.StatusOK, rec.Code, "status")
		c.True(got != nil && got.Via != ProvenanceUser, "a per-boot identity keeps its non-user provenance: %+v", got)
		c.True(hasVerified, "verified child must be recorded")
		c.Eq("c_A", verified.ChildID, "child")
		c.Eq("u_A", verified.OwnerUserID, "owner")
	})

	t.Run("verified child differing from session header is 403 even with a user token", func(t *testing.T) {
		c := assert.NewAborting(t)
		a := childAuth(t, func(token string) (string, string, bool, error) {
			return "c_A", "u_A", true, nil
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set("Authorization", "Bearer rfk_user")
		req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
		req.Header.Set("X-Rafiki-Session", "c_B")
		rec, _ := serve(a, req)
		c.Eq(http.StatusForbidden, rec.Code, "status")
	})
}

func TestMessagesProxyVerifiedChildSpendsItsOwnKey(t *testing.T) {
	c := assert.NewAborting(t)
	var gotKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic": {value: "sk-user-a", id: "u_A/anthropic/acme"},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.store = &fakeProxyStore{}
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		if token == "secret-A" {
			return "c_A", "u_A", true, nil
		}
		return "", "", false, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status = %d body=%s", rec.Code, rec.Body.String())
	c.Eq("sk-user-a", gotKey, "upstream key")
	c.Len(resolver.noted(), 0, "a verified child's request records no conversation key")
	calls := resolver.callsFor()
	var sawAnthropic *resolvedKeyCall
	for i := range calls {
		if calls[i].provider == "anthropic" {
			sawAnthropic = &calls[i]
		}
	}
	c.Require().True(sawAnthropic != nil, "resolver called for anthropic")
	c.Eq("c_A", sawAnthropic.caller.ChildID, "caller child")
	c.Eq("u_A", sawAnthropic.caller.OwnerUserID, "caller owner")
	c.Eq("", sawAnthropic.caller.Requested, "a verified child's Requested is ignored")
}

func TestMessagesProxyChildWithAnotherChildsSessionIs403(t *testing.T) {
	c := assert.NewAborting(t)
	called := false
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic": {value: "sk-user-a", id: "u_A/anthropic/acme"},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		if token == "secret-A" {
			return "c_A", "u_A", true, nil
		}
		return "", "", false, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_B")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Eq(http.StatusForbidden, rec.Code, "status")
	c.False(called, "upstream must not be called")
	c.Len(resolver.callsFor(), 0, "resolver must not be called")
}

func TestMessagesProxyPerBootTokenAloneUsesCentralOnly(t *testing.T) {
	c := assert.NewAborting(t)
	var gotKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic": {value: "central-key", id: "central"},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.store = &fakeProxyStore{}
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "", "", false, nil
	})
	// Model production: the per-boot token plus a session attributes the
	// child's owner (ProvenanceChildAttributed), which must still resolve to
	// the central key only and never select a user key.
	auth.SetChildOwnerLookup(func(string) (string, bool) { return "u_B", true })
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set("X-Rafiki-Session", "c_B")
	req.Header.Set(proxyenv.ProviderKeyHeader, "anthropic/personal")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status = %d", rec.Code)
	c.Eq("central-key", gotKey, "the per-boot token alone spends central")
	calls := resolver.callsFor()
	c.Require().Greater(0, len(calls), "resolver called")
	for _, call := range calls {
		c.Eq("", call.caller.ChildID, "no verified child")
		c.Eq("", call.caller.OwnerUserID, "no user token owner")
		c.Eq("", call.caller.Requested, "Requested ignored without a user token")
		c.False(call.caller.UserToken, "per-boot attribution is not a user token")
	}
	c.Len(resolver.noted(), 0, "the per-boot token alone records no conversation key")
}

func TestMessagesProxyMissingPrimaryKeyIs401NamingTheKey(t *testing.T) {
	c := assert.NewAborting(t)
	called := false
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic": {err: &providerkeys.MissingError{Provider: "anthropic", Name: "acme"}},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	auth := childAuth(t, nil)
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Eq(http.StatusUnauthorized, rec.Code, "status")
	c.StrContains(rec.Body.String(), `provider key "acme" for anthropic does not exist`, "MissingError text")
	c.False(called, "no upstream request without a key")
}

// A key rejection from the primary names the selected key and provider in the
// turn error, and never carries the key's value.
func TestMessagesProxyUpstreamKeyRejectionNamesTheSelectedKey(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusPaymentRequired} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			c := assert.NewAborting(t)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`)
			}))
			defer upstream.Close()

			resolver := newFakeKeyResolver(map[string]resolvedKey{
				"anthropic": {value: "sk-user-secret", id: "u_A/anthropic/acme"},
			})
			p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
			p.SetProviderKeyResolver(resolver)
			auth := childAuth(t, func(token string) (string, string, bool, error) {
				return "c_A", "u_A", true, nil
			})
			h := auth.Middleware(p)

			req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
			req.Header.Set("Authorization", "Bearer boot-secret")
			req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
			req.Header.Set("X-Rafiki-Session", "c_A")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			c.Eq(status, rec.Code, "upstream status surfaced")
			body := rec.Body.String()
			c.StrContains(body, `provider key \"acme\" for anthropic`, "the turn error names the key")
			c.NotStrContains(body, "sk-user-secret", "the key value never reaches the response")
		})
	}
}

// A slash model with a selected OpenRouter key that is now missing answers 401
// with the MissingError text naming the key, never a generic 502.
func TestMessagesProxySlashModelMissingSelectedKeyIs401NamingTheKey(t *testing.T) {
	c := assert.NewAborting(t)
	called := false
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"openrouter": {err: &providerkeys.MissingError{Provider: "openrouter", Name: "acme"}},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "c_A", "u_A", true, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"openai/gpt-4o","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Eq(http.StatusUnauthorized, rec.Code, "status")
	c.StrContains(rec.Body.String(), `provider key "acme" for openrouter does not exist`, "MissingError names the key")
	c.False(called, "no upstream request without a key")
}

func TestMessagesProxyVerifiedChildSpendsOwnKeyOnFailover(t *testing.T) {
	c := assert.NewAborting(t)
	var primaryKey, orAuth string
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryKey = r.Header.Get("x-api-key")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API."}}`)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orAuth = r.Header.Get("Authorization")
		anthropicOK(w, r)
	}))
	defer orSrv.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic":  {value: "sk-a-anthropic", id: "u_A/anthropic/acme"},
		"openrouter": {value: "sk-a-or", id: "u_A/openrouter/acme"},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", primary.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.SetFallback("", orSrv.URL, nil)
	p.SetBreakers(routing.NewBreakerSet(15 * time.Minute))
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "c_A", "u_A", true, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status = %d body=%s", rec.Code, rec.Body.String())
	c.Eq("sk-a-anthropic", primaryKey, "primary key")
	c.Eq("Bearer sk-a-or", orAuth, "failover key")
}

func TestMessagesProxyBreakerIsPerKey(t *testing.T) {
	c := assert.NewAborting(t)
	var mu sync.Mutex
	var primaryKeys []string
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("x-api-key")
		mu.Lock()
		primaryKeys = append(primaryKeys, key)
		mu.Unlock()
		if key == "sk-a-anthropic" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPaymentRequired)
			_, _ = io.WriteString(w, `{"type":"error","error":{"message":"insufficient credits"}}`)
			return
		}
		anthropicOK(w, r)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		anthropicOK(w, r)
	}))
	defer orSrv.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic":  {value: "sk-a-anthropic", id: "u_A/anthropic/acme"},
		"openrouter": {value: "sk-a-or", id: "u_A/openrouter/acme"},
	})
	breakers := routing.NewBreakerSet(15 * time.Minute)
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", primary.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.SetFallback("", orSrv.URL, nil)
	p.SetBreakers(breakers)
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		if token == "secret-A" {
			return "c_A", "u_A", true, nil
		}
		if token == "secret-B" {
			return "c_B", "u_B", true, nil
		}
		return "", "", false, nil
	})
	h := auth.Middleware(p)

	do := func(child, secret string) {
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
		req.Header.Set("Authorization", "Bearer boot-secret")
		req.Header.Set(proxyenv.ChildTokenHeader, secret)
		req.Header.Set("X-Rafiki-Session", child)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		c.Require().Eq(http.StatusOK, rec.Code, "%s status = %d body=%s", child, rec.Code, rec.Body.String())
	}
	do("c_A", "secret-A")
	c.True(breakers.For("anthropic", "u_A/anthropic/acme").Open(), "A's key breaker opens")

	// B's request must still reach the primary with B's own key.
	resolver.mu.Lock()
	resolver.keys["anthropic"] = resolvedKey{value: "sk-b-anthropic", id: "u_B/anthropic/acme"}
	resolver.mu.Unlock()
	do("c_B", "secret-B")
	c.False(breakers.For("anthropic", "u_B/anthropic/acme").Open(), "B's key breaker stays closed")
	mu.Lock()
	defer mu.Unlock()
	c.EqDeep([]string{"sk-a-anthropic", "sk-b-anthropic"}, primaryKeys, "primary keys tried")
}

func TestMessagesProxyPrimaryFailureWithNoFallbackKeyReturnsPrimaryResponse(t *testing.T) {
	c := assert.NewAborting(t)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API."}}`)
	}))
	defer primary.Close()
	orCalled := false
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orCalled = true
		anthropicOK(w, r)
	}))
	defer orSrv.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic":  {value: "sk-a-anthropic", id: "u_A/anthropic/acme"},
		"openrouter": {err: &providerkeys.MissingError{Provider: "openrouter", Name: "acme"}},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", primary.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.SetFallback("", orSrv.URL, nil)
	p.SetBreakers(routing.NewBreakerSet(15 * time.Minute))
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "c_A", "u_A", true, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Eq(http.StatusBadRequest, rec.Code, "the primary's own response")
	c.False(orCalled, "no fallback key, no failover")
}

func TestMessagesProxyPassthroughResolvesNoKey(t *testing.T) {
	c := assert.NewAborting(t)
	var gotAuth, gotAPIKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAPIKey = r.Header.Get("x-api-key")
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{})
	resolver.failCall = true
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.store = &fakeProxyStore{}
	st := &stubStore{tokens: map[string]users.Identity{"rfk_user": {UserID: "u1"}}}
	auth := NewUserTokenAuth(st, "boot-secret", time.Second)
	auth.SetChildTokenProofLookup(func(string) (string, string, bool, error) { return "", "", false, nil })
	auth.SetChildOwnerLookup(func(id string) (string, bool) {
		if id == "c_child" {
			return "u1", true
		}
		return "", false
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("X-Rafiki-Token", "rfk_user")
	req.Header.Set("Authorization", "Bearer sk-ant-oat-client")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status = %d body=%s", rec.Code, rec.Body.String())
	c.Eq("Bearer sk-ant-oat-client", gotAuth, "caller credential forwarded")
	c.Eq("", gotAPIKey, "daemon key not attached")
	c.Len(resolver.callsFor(), 0, "resolver never consulted for passthrough")
	notes := resolver.noted()
	c.Require().Len(notes, 1, "a passthrough user-token session records its empty selection")
	c.Eq("u1", notes[0].ownerUserID, "noted owner")
	c.Eq("conv-1", notes[0].convID, "noted conversation")
	c.Eq("", notes[0].provider, "no provider for a passthrough session")
	c.Eq("", notes[0].keyID, "no key for a passthrough session")

	bootReq := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	bootReq.Header.Set("X-Rafiki-Token", "boot-secret")
	bootReq.Header.Set("Authorization", "Bearer sk-ant-oat-client")
	bootReq.Header.Set("X-Rafiki-Session", "c_child")
	bootRec := httptest.NewRecorder()
	h.ServeHTTP(bootRec, bootReq)
	c.Require().Eq(http.StatusOK, bootRec.Code, "per-boot passthrough status = %d body=%s", bootRec.Code, bootRec.Body.String())
	c.Len(resolver.noted(), 1, "a per-boot passthrough request writes no conversation key")
}

func TestMessagesProxyUserTokenPassesRequestedKeyAndMalformedIs400(t *testing.T) {
	c := assert.NewAborting(t)
	var gotKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic":  {value: "sk-user-key", id: "u1/anthropic/personal"},
		"openrouter": {err: &providerkeys.MissingError{Provider: "openrouter"}},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	p.store = &fakeProxyStore{}
	auth := childAuth(t, nil)
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer rfk_user")
	req.Header.Set(proxyenv.ProviderKeyHeader, "openrouter/central,anthropic/personal")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	c.Require().Eq(http.StatusOK, rec.Code, "status = %d body=%s", rec.Code, rec.Body.String())
	c.Eq("sk-user-key", gotKey, "user key")
	calls := resolver.callsFor()
	c.Require().Greater(0, len(calls), "resolver called")
	c.Eq("u1", calls[0].caller.OwnerUserID, "user owner")
	c.Eq("openrouter/central,anthropic/personal", calls[0].caller.Requested, "Requested forwarded for a user token")
	c.Eq("", calls[0].caller.ChildID, "no child")
	notes := resolver.noted()
	c.Require().Len(notes, 1, "a no-child request notes the key it used")
	c.Eq("u1", notes[0].ownerUserID, "noted owner")
	c.Eq("conv-1", notes[0].convID, "noted conversation")
	c.Eq("anthropic", notes[0].provider, "noted provider")
	c.Eq("u1/anthropic/personal", notes[0].keyID, "noted key")

	bad := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	bad.Header.Set("Authorization", "Bearer rfk_user")
	bad.Header.Set(proxyenv.ProviderKeyHeader, "openrouter/ACME")
	rec2 := httptest.NewRecorder()
	before := len(resolver.callsFor())
	h.ServeHTTP(rec2, bad)
	c.Eq(http.StatusBadRequest, rec2.Code, "malformed header is 400")
	c.Eq(before, len(resolver.callsFor()), "resolver not called for a malformed header")
	c.Len(resolver.noted(), 1, "a refused request records no conversation key")
}

// buildAndDo builds the upstream request from a fixed header set; the proof
// header and the provider-key selection header must never be copied onto it.
func TestBuildAndDoNeverForwardsChildTokenOrProviderKey(t *testing.T) {
	c := assert.NewAborting(t)
	var gotChild, gotProviderKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotChild = r.Header.Get(proxyenv.ChildTokenHeader)
		gotProviderKey = r.Header.Get(proxyenv.ProviderKeyHeader)
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	req, err := anthropicreq.Parse([]byte(`{"model":"claude-haiku-4-5","messages":[]}`))
	c.Require().NoError(err, "parse request")
	inbound := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	inbound.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	inbound.Header.Set(proxyenv.ProviderKeyHeader, "anthropic/acme")

	resp, err := p.buildAndDo(context.Background(), upstream.URL, "sk-key", "/v1/messages", false, req, inbound, false, "")
	c.Require().NoError(err, "buildAndDo")
	resp.Body.Close()
	c.Eq("", gotChild, "child token reached the upstream")
	c.Eq("", gotProviderKey, "provider key header reached the upstream")
	c.Eq("sk-key", resp.Request.Header.Get("x-api-key"), "the resolved key was sent")
}

// A keyless provider sends no Authorization at all on the bearer path.
func TestBuildAndDoKeylessBearerSendsNoAuthorization(t *testing.T) {
	c := assert.NewAborting(t)
	var gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	p := NewMessagesProxy(nil, ContextAuthenticator{}, "", upstream.URL, "", nil, discardLogger())
	req, err := anthropicreq.Parse([]byte(`{"model":"openai/gpt-4o","messages":[]}`))
	c.Require().NoError(err, "parse request")
	resp, err := p.buildAndDo(context.Background(), upstream.URL, "", "/v1/messages", true, req, httptest.NewRequest(http.MethodPost, "/v1/messages", nil), false, "")
	c.Require().NoError(err, "buildAndDo")
	resp.Body.Close()
	c.Eq("", gotAuth, "no Authorization header for a keyless provider")
}

func TestMessagesProxyNeverForwardsOrStoresTheChildToken(t *testing.T) {
	c := assert.NewAborting(t)
	var gotChild, gotProviderKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotChild = r.Header.Get(proxyenv.ChildTokenHeader)
		gotProviderKey = r.Header.Get(proxyenv.ProviderKeyHeader)
		anthropicOK(w, r)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"anthropic": {value: "sk-a", id: "u_A/anthropic/acme"},
	})
	p := NewMessagesProxy(nil, ContextAuthenticator{}, "central-key", upstream.URL, "", nil, discardLogger())
	p.SetProviderKeyResolver(resolver)
	rec := &fakeRawTrace{}
	p.SetRawTrace(rec, true)
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "c_A", "u_A", true, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","messages":[]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	req.Header.Set(proxyenv.ProviderKeyHeader, "anthropic/acme")
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, req)

	c.Require().Eq(http.StatusOK, recorder.Code, "status = %d body=%s", recorder.Code, recorder.Body.String())
	c.Eq("", gotChild, "child token reached the upstream")
	c.Eq("", gotProviderKey, "provider key header reached the upstream")
	c.Require().Len(rec.inserted, 1, "raw trace recorded")
	headers := string(rec.inserted[0].ReqHeaders)
	c.NotStrContains(headers, proxyenv.ChildTokenHeader, "raw trace stored the child token header")
	c.NotStrContains(headers, "secret-A", "raw trace stored the child token value")
	c.NotStrContains(headers, proxyenv.ProviderKeyHeader, "raw trace stored the provider key header")
}

func TestChatCompletionsProxyResolvesKeyAndNeverForwardsTheChildToken(t *testing.T) {
	c := assert.NewAborting(t)
	var gotAuth, gotChild, gotProviderKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotChild = r.Header.Get(proxyenv.ChildTokenHeader)
		gotProviderKey = r.Header.Get(proxyenv.ProviderKeyHeader)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"cc-1","model":"openai/gpt-4o",`+
			`"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],`+
			`"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"openrouter": {value: "sk-chat", id: "u1/openrouter/acme"},
	})
	p := NewChatCompletionsProxy(nil, ContextAuthenticator{},
		[]OpenAIUpstream{{Name: "openrouter", BaseURL: upstream.URL, APIKey: "central-or"}},
		nil, "openrouter", discardLogger())
	p.SetProviderKeyResolver(resolver)
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "c_A", "u_A", true, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	req.Header.Set(proxyenv.ProviderKeyHeader, "openrouter/acme")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status = %d body=%s", rec.Code, rec.Body.String())
	c.Eq("Bearer sk-chat", gotAuth, "resolved chat key")
	c.Eq("", gotChild, "child token reached the chat upstream")
	c.Eq("", gotProviderKey, "provider key header reached the chat upstream")
}

func TestChatCompletionsProxyNoKeyIs401NamingTheProvider(t *testing.T) {
	c := assert.NewAborting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("upstream must not be called without a key")
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"openrouter": {err: &providerkeys.MissingError{Provider: "openrouter"}},
	})
	p := NewChatCompletionsProxy(nil, ContextAuthenticator{},
		[]OpenAIUpstream{{Name: "openrouter", BaseURL: upstream.URL}},
		nil, "openrouter", discardLogger())
	p.SetProviderKeyResolver(resolver)
	auth := childAuth(t, nil)
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Eq(http.StatusUnauthorized, rec.Code, "status")
	c.StrContains(rec.Body.String(), "no API key for openrouter", "MissingError names the provider")
}

// note: fakeProviderKeyResolver is defined at the top of this file; the tests
// below exercise it through the two proxy faces.

// An upstream key rejection on the OpenAI face names the selected key in the
// failed turn, and never carries the key's value.
func TestChatCompletionsProxyUpstreamKeyRejectionNamesTheKey(t *testing.T) {
	c := assert.NewAborting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusPaymentRequired)
		_, _ = io.WriteString(w, `{"error":{"message":"insufficient credits"}}`)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"openrouter": {value: "sk-chat-secret", id: "u_A/openrouter/acme"},
	})
	p := NewChatCompletionsProxy(nil, ContextAuthenticator{},
		[]OpenAIUpstream{{Name: "openrouter", BaseURL: upstream.URL, APIKey: "central-or"}},
		nil, "openrouter", discardLogger())
	fs := &fakeProxyStore{}
	p.store = fs
	p.SetProviderKeyResolver(resolver)
	auth := childAuth(t, func(token string) (string, string, bool, error) {
		return "c_A", "u_A", true, nil
	})
	h := auth.Middleware(p)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer boot-secret")
	req.Header.Set(proxyenv.ChildTokenHeader, "secret-A")
	req.Header.Set("X-Rafiki-Session", "c_A")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	c.Eq(http.StatusPaymentRequired, rec.Code, "status")
	c.StrContains(fs.lastFailMsg, `provider key "acme" for openrouter failed`, "the failed turn names the key")
	c.NotStrContains(fs.lastFailMsg, "sk-chat-secret", "the key value never reaches the turn error")
}

// NoteConversation runs for a real user token on the OpenAI face, never for a
// per-boot request whose attribution owner is non-empty.
func TestChatCompletionsProxyNotesOnlyUserTokens(t *testing.T) {
	c := assert.NewAborting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"cc-1","model":"openai/gpt-4o",`+
			`"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],`+
			`"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer upstream.Close()

	resolver := newFakeKeyResolver(map[string]resolvedKey{
		"openrouter": {value: "sk-chat", id: "u1/openrouter/acme"},
	})
	p := NewChatCompletionsProxy(nil, ContextAuthenticator{},
		[]OpenAIUpstream{{Name: "openrouter", BaseURL: upstream.URL, APIKey: "central-or"}},
		nil, "openrouter", discardLogger())
	p.store = &fakeProxyStore{}
	p.SetProviderKeyResolver(resolver)
	st := &stubStore{tokens: map[string]users.Identity{
		"rfk_user": {UserID: "u1", Username: "alice"},
	}}
	auth := NewUserTokenAuth(st, "boot-secret", time.Second)
	auth.SetChildOwnerLookup(func(id string) (string, bool) {
		if id == "c_child" {
			return "u1", true
		}
		return "", false
	})
	h := auth.Middleware(p)

	userReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	userReq.Header.Set("Authorization", "Bearer rfk_user")
	userReq.Header.Set("X-Rafiki-Session", "sess-user")
	userRec := httptest.NewRecorder()
	h.ServeHTTP(userRec, userReq)
	c.Require().Eq(http.StatusOK, userRec.Code, "user request status = %d body=%s", userRec.Code, userRec.Body.String())
	notes := resolver.noted()
	c.Require().Len(notes, 1, "a user token records the key it used")
	c.Eq("u1", notes[0].ownerUserID, "noted owner")
	c.Eq("conv-1", notes[0].convID, "noted conversation")
	c.Eq("openrouter", notes[0].provider, "noted provider")
	c.Eq("u1/openrouter/acme", notes[0].keyID, "noted key")

	bootReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	bootReq.Header.Set("Authorization", "Bearer boot-secret")
	bootReq.Header.Set("X-Rafiki-Session", "c_child")
	bootRec := httptest.NewRecorder()
	h.ServeHTTP(bootRec, bootReq)
	c.Require().Eq(http.StatusOK, bootRec.Code, "per-boot request status = %d body=%s", bootRec.Code, bootRec.Body.String())
	c.Len(resolver.noted(), 1, "a per-boot request writes no conversation key")
}
