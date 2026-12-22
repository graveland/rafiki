// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

type keysourceTestKey struct{}

func keysourceParseSet(t *testing.T, toml string) *providers.Set {
	t.Helper()
	set, err := providers.Parse([]byte(toml))
	assert.NewAborting(t).NoError(err, "Parse providers set")
	return set
}

func keysourceAnthropicServer(t *testing.T, onRequest func(*http.Request) (int, string)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status, body := onRequest(r)
		if body == "" {
			body = anthropicOK
		}
		if status == 0 {
			status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestKeyChangesBetweenSendsOnOneClient(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var seen []string
	srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		mu.Lock()
		seen = append(seen, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
	var calls atomic.Int32
	ks := KeySource(func(context.Context, string) (Credential, error) {
		n := calls.Add(1)
		return Credential{Value: fmt.Sprintf("key-%d", n), ID: fmt.Sprintf("owner/p/key-%d", n)}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	for i := range 2 {
		if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	mu.Lock()
	got := append([]string(nil), seen...)
	mu.Unlock()
	c.EqDeep([]string{"key-1", "key-2"}, got, "each request must spend the key its source returned")
	c.Eq(int32(2), calls.Load(), "the key source runs once per request, not once for the client and once for the sender")
}

func TestUnavailableKeyMakesZeroHTTPRequests(t *testing.T) {
	c := assert.NewCollecting(t)
	var hits atomic.Int32
	srv := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		hits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
	ks := KeySource(func(context.Context, string) (Credential, error) {
		return Credential{}, &KeyUnavailableError{
			Provider: "p",
			Err:      errors.New(`provider key "acme" for p does not exist; add it or change this agent's key`),
		}
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil)
	c.Require().Error(err, "an unavailable key must fail the send")
	var keyErr *KeyUnavailableError
	c.True(errors.As(err, &keyErr), "error %T must carry a *KeyUnavailableError", err)
	c.StrContains(err.Error(), "acme", "the error must name the missing key")
	c.Eq(int32(0), hits.Load(), "no HTTP request may be made when the key is unavailable")
}

func TestUnavailableFallbackReturnsPrimaryError(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, backupHits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		primaryHits.Add(1)
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"upstream unavailable"}}`
	})
	backup := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		backupHits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_PRIMARY"
fallback = ["backup"]

[providers.backup]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_BACKUP"
`, primary.URL, backup.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "backup" {
			return Credential{}, &KeyUnavailableError{
				Provider: "backup",
				Err:      errors.New(`provider key "acme" for backup does not exist`),
			}
		}
		return Credential{Value: "primary-key", ID: "owner/primary/acme"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Require().Error(err, "the primary's failure must reach the caller")
	var apiErr *msg.APIError
	c.True(errors.As(err, &apiErr), "error %T must be the primary's *msg.APIError", err)
	if apiErr != nil {
		c.Eq(http.StatusServiceUnavailable, apiErr.Status, "primary status")
	}
	c.False(errors.As(err, new(*KeyUnavailableError)), "the fallback's key error must not replace the primary's error")
	c.Eq(int32(1), primaryHits.Load(), "primary hits")
	c.Eq(int32(0), backupHits.Load(), "a fallback with no key must never be contacted")
	c.True(client.Breakers().For("primary", "owner/primary/acme").Open(), "the primary's own breaker must have tripped")
}

func TestUnavailableFallbackIsSkippedForTheNextFallback(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, missingHits, goodHits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		primaryHits.Add(1)
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"upstream unavailable"}}`
	})
	missing := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		missingHits.Add(1)
		return http.StatusOK, ""
	})
	good := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		goodHits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_PRIMARY"
fallback = ["missing", "good"]

[providers.missing]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_MISSING"

[providers.good]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_GOOD"
`, primary.URL, missing.URL, good.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "missing" {
			return Credential{}, &KeyUnavailableError{Provider: "missing", Err: errors.New("missing key")}
		}
		return Credential{Value: provider + "-key", ID: "owner/" + provider + "/key"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	resp, err := client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Require().NoError(err, "the second fallback must serve the request")
	c.NotNil(resp, "response")
	c.Eq(int32(1), primaryHits.Load(), "primary hits")
	c.Eq(int32(0), missingHits.Load(), "a fallback with no key must be skipped without a request")
	c.Eq(int32(1), goodHits.Load(), "good fallback hits")
}

func TestKeyA402DoesNotOpenKeyBBreaker(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var primaryKeys []string
	primary := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		key := r.Header.Get("X-Api-Key")
		mu.Lock()
		primaryKeys = append(primaryKeys, key)
		mu.Unlock()
		if key == "key-a" {
			return http.StatusPaymentRequired, `{"type":"error","error":{"type":"invalid_request_error","message":"Insufficient credits"}}`
		}
		return http.StatusOK, ""
	})
	var backupHits atomic.Int32
	backup := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		backupHits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_PRIMARY"
fallback = ["backup"]

[providers.backup]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_BACKUP"
`, primary.URL, backup.URL))
	ks := KeySource(func(ctx context.Context, _ string) (Credential, error) {
		kind, _ := ctx.Value(keysourceTestKey{}).(string)
		if kind == "a" {
			return Credential{Value: "key-a", ID: "owner/primary/a"}, nil
		}
		return Credential{Value: "key-b", ID: "owner/primary/b"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")

	ctxA := context.WithValue(context.Background(), keysourceTestKey{}, "a")
	if _, err := client.send(ctxA, SendMeta{}, userTextRequest("primary/m"), nil); err != nil {
		t.Fatalf("send with key A: %v", err)
	}
	breakers := client.Breakers()
	c.True(breakers.For("primary", "owner/primary/a").Open(), "key A's 402 must open key A's breaker")
	c.False(breakers.For("primary", "owner/primary/b").Open(), "key A's 402 must not open key B's breaker")
	c.Eq(int32(1), backupHits.Load(), "key A's 402 must fail over once")

	ctxB := context.WithValue(context.Background(), keysourceTestKey{}, "b")
	if _, err := client.send(ctxB, SendMeta{}, userTextRequest("primary/m"), nil); err != nil {
		t.Fatalf("send with key B: %v", err)
	}
	c.False(breakers.For("primary", "owner/primary/b").Open(), "key B's success leaves its breaker closed")
	c.Eq(int32(1), backupHits.Load(), "key B must stay on the primary instead of failing over")
	mu.Lock()
	got := append([]string(nil), primaryKeys...)
	mu.Unlock()
	c.EqDeep([]string{"key-a", "key-b"}, got, "primary requests")
}

func TestConcurrentSendsWithTwoKeysNeverMixThem(t *testing.T) {
	c := assert.NewCollecting(t)
	var hits, mismatches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		key := r.Header.Get("X-Api-Key")
		var body struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			mismatches.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ok := (body.Model == "alpha" && key == "key-alpha") || (body.Model == "beta" && key == "key-beta")
		if !ok {
			mismatches.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, anthropicOK)
	}))
	defer srv.Close()
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
	ks := KeySource(func(ctx context.Context, _ string) (Credential, error) {
		kind, _ := ctx.Value(keysourceTestKey{}).(string)
		switch kind {
		case "alpha":
			return Credential{Value: "key-alpha", ID: "owner/p/alpha"}, nil
		case "beta":
			return Credential{Value: "key-beta", ID: "owner/p/beta"}, nil
		default:
			return Credential{}, errors.New("missing test context")
		}
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")

	const perKey = 200
	var wg sync.WaitGroup
	errs := make(chan error, perKey*2)
	for _, tc := range []struct{ kind, model string }{{"alpha", "p/alpha"}, {"beta", "p/beta"}} {
		tc := tc
		ctx := context.WithValue(context.Background(), keysourceTestKey{}, tc.kind)
		for range perKey {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := client.send(ctx, SendMeta{}, userTextRequest(tc.model), nil); err != nil {
					errs <- err
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		c.NoError(err, "concurrent send")
	}
	c.Eq(int32(2*perKey), hits.Load(), "requests")
	c.Eq(int32(0), mismatches.Load(), "requests whose key header did not match the body's key")
}

func TestSenderForSourceKeylessNeverCallsKeySource(t *testing.T) {
	c := assert.NewAborting(t)
	var ksCalls atomic.Int32
	ks := KeySource(func(context.Context, string) (Credential, error) {
		ksCalls.Add(1)
		return Credential{}, errors.New("keyless provider must not resolve a key")
	})
	var gotKey, gotAuth atomic.Value
	srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		gotKey.Store(r.Header.Get("X-Api-Key"))
		gotAuth.Store(r.Header.Get("Authorization"))
		return http.StatusOK, ""
	})
	p := providers.Provider{Name: "a", Kind: providers.KindAnthropic, BaseURL: srv.URL}
	sender, err := SenderForSource(p, ks, nil)
	c.NoError(err, "SenderForSource(keyless)")
	got, ok := sender.(*httpSender)
	c.Require().True(ok, "SenderForSource returned %T, want *httpSender", sender)
	want, err := SenderForKey(p, "", nil)
	c.NoError(err, "SenderForKey(keyless)")
	wantSender, ok := want.(*httpSender)
	c.Require().True(ok, "SenderForKey returned %T, want *httpSender", want)
	c.True(got.auth == nil && wantSender.auth == nil, "both keyless senders must carry no auth")
	c.Eq(wantSender.baseURL, got.baseURL, "base URL")
	c.Eq(wantSender.codec.path, got.codec.path, "path")
	if _, err := sender.Send(context.Background(), userTextRequest("m"), msg.EncodeOptions{}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	c.Eq(int32(0), ksCalls.Load(), "keyless SenderForSource must never call the key source")
	c.Eq("", gotKey.Load(), "keyless provider must send no x-api-key")
	c.Eq("", gotAuth.Load(), "keyless provider must send no Authorization")
}

func TestSenderForSourceChatGPTRefused(t *testing.T) {
	c := assert.NewAborting(t)
	ks := KeySource(func(context.Context, string) (Credential, error) {
		return Credential{Value: "k", ID: "id"}, nil
	})
	p := providers.Provider{Name: "chatgpt", Kind: providers.KindOpenAIResponsesChatGPT}
	sender, err := SenderForSource(p, ks, nil)
	c.Nil(sender, "SenderForSource(openai-responses-chatgpt) returned a sender")
	c.ErrorIs(err, ErrNeedsOwnerSender, "SenderForSource(openai-responses-chatgpt) must carry ErrNeedsOwnerSender")
}

func TestSenderForSourceKeyErrorMakesNoRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind providers.Kind
	}{
		{"anthropic", providers.KindAnthropic},
		{"anthropic-openrouter", providers.KindAnthropicOpenRouter},
		{"openai", providers.KindOpenAI},
		{"openai-responses", providers.KindOpenAIResponses},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, anthropicOK)
			}))
			defer srv.Close()
			ks := KeySource(func(context.Context, string) (Credential, error) {
				return Credential{}, &KeyUnavailableError{Provider: "p", Err: errors.New("missing key")}
			})
			p := providers.Provider{Name: "p", Kind: tc.kind, BaseURL: srv.URL, APIKeyEnv: "KEYS_ONE"}
			sender, err := SenderForSource(p, ks, nil)
			c.NoError(err, "SenderForSource")
			_, err = sender.Send(context.Background(), userTextRequest("gpt-4o"), msg.EncodeOptions{})
			c.Require().Error(err, "Send must fail when the key source fails")
			var keyErr *KeyUnavailableError
			c.True(errors.As(err, &keyErr), "error %T must carry a *KeyUnavailableError", err)
			c.Eq(int32(0), hits.Load(), "no HTTP request may be made when the key source fails")
		})
	}
}

func TestResponsesSenderForcedRetryRereadsKey(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var auths []string
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"message":"invalid key"}}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"resp_1","model":"m","status":"completed","output":[]}`)
	}))
	defer srv.Close()
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "oa"

[providers.oa]
kind = "openai-responses"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
	var calls atomic.Int32
	ks := KeySource(func(context.Context, string) (Credential, error) {
		n := calls.Add(1)
		return Credential{Value: fmt.Sprintf("key-%d", n), ID: fmt.Sprintf("owner/oa/key-%d", n)}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("oa/gpt"), nil); err != nil {
		t.Fatalf("send: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), auths...)
	mu.Unlock()
	c.EqDeep([]string{"Bearer key-1", "Bearer key-2"}, got, "the forced retry after a 401 must reread the key")
	c.Eq(int32(2), calls.Load(), "first attempt uses the client's resolved key; the forced retry rereads it once")
}

func TestKeyUnavailableIsNotProviderHealthEvidence(t *testing.T) {
	c := assert.NewCollecting(t)
	apiErr := func(status int, kind msg.ErrorKind) error {
		return &msg.APIError{Status: status, Kind: kind, Dialect: msg.DialectAnthropic}
	}
	keyErr := &KeyUnavailableError{Provider: "p", Err: errors.New("missing key")}
	cases := []struct {
		name   string
		err    error
		pinned bool
		want   routing.FailureKind
	}{
		{"key unavailable", keyErr, true, routing.FailureNotProvider},
		{"wrapped key unavailable", fmt.Errorf("send: %w", keyErr), false, routing.FailureNotProvider},
		{"401", apiErr(http.StatusUnauthorized, msg.ErrOther), true, routing.FailureNotProvider},
		{"402", apiErr(http.StatusPaymentRequired, msg.ErrOther), true, routing.FailureNotProvider},
		{"403", apiErr(http.StatusForbidden, msg.ErrOther), true, routing.FailureNotProvider},
		{"403 even with a transient kind", apiErr(http.StatusForbidden, msg.ErrTransient), true, routing.FailureNotProvider},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c.Eq(tc.want, failureKind(tc.err, tc.pinned), "failureKind(%v, pinned=%v)", tc.err, tc.pinned)
		})
	}
}

func TestKeyUnavailableIsNotRecordedInABreakerOrFailedOver(t *testing.T) {
	c := assert.NewAborting(t)
	now := time.Now()
	breaker := routing.NewBreaker(15 * time.Minute)
	recordPrimaryResult(breaker, now, &KeyUnavailableError{Provider: "p", Err: errors.New("missing key")})
	c.False(breaker.Open(), "a key-unavailable error must not trip a breaker")

	set := keysourceParseSet(t, `
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = "http://localhost:1"
api_key_env = "KEYS_PRIMARY"
fallback = ["backup"]

[providers.backup]
kind = "anthropic"
base_url = "http://localhost:2"
api_key_env = "KEYS_BACKUP"
`)
	keyErr := &KeyUnavailableError{Provider: "primary", Err: errors.New(`provider key "acme" for primary does not exist`)}
	primary := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){respondErr(keyErr)}}
	backup := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){respondText("backup")}}
	ks := KeySource(func(context.Context, string) (Credential, error) {
		return Credential{Value: "k", ID: "owner/primary/acme"}, nil
	})
	client, err := NewClient(
		WithProviders(set),
		WithKeySource(ks),
		WithProviderSender("primary", primary),
		WithProviderSender("backup", backup),
		WithBreaker(15*time.Minute),
		WithLogger(testLogger(t)),
	)
	c.NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Require().Error(err, "the send must fail")
	c.True(errors.As(err, new(*KeyUnavailableError)), "error %T must carry a *KeyUnavailableError", err)
	c.Eq(1, primary.calls, "primary calls")
	c.Eq(0, backup.calls, "a key-unavailable primary failure must not fail over")
	c.False(client.Breakers().For("primary", "owner/primary/acme").Open(), "the primary's breaker must stay closed")
}

func TestChatSpanCarriesKeyIDNotKeyValue(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "sk-live-secret-value"
	client, rec := tracingClient(t, &tracingSender{resp: tracingMessage("m", "end_turn", 1, 1, 0, 0)},
		WithKeySource(func(context.Context, string) (Credential, error) {
			return Credential{Value: secret, ID: "owner/p/acme"}, nil
		}))
	if _, err := client.send(context.Background(), SendMeta{}, chatParams(), nil); err != nil {
		t.Fatalf("send: %v", err)
	}
	span := endedSpan(t, rec, "chat m")
	v, ok := attrValue(span, "rafiki.key")
	c.True(ok, "rafiki.key missing")
	if ok {
		c.Eq("owner/p/acme", v.AsString(), "rafiki.key")
	}
	for _, kv := range span.Attributes() {
		if kv.Value.Type() == attribute.STRING {
			c.NotStrContains(kv.Value.AsString(), secret, "span attribute %q must not carry the key value", kv.Key)
		}
	}
}
