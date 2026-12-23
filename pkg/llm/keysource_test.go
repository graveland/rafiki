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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

type keysourceTestKey struct{}

// sourceMarkedSender wraps a Sender and reports itself as resolving its
// credential from a KeySource per request, so the client resolves that key for
// the breaker and span.
type sourceMarkedSender struct{ inner Sender }

func (s sourceMarkedSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	return s.inner.Send(ctx, req, opts)
}

func (s sourceMarkedSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	return s.inner.Stream(ctx, req, opts)
}

func (s sourceMarkedSender) usesKeySource() bool { return true }

// keysourceStreamSSE is a complete single-text-block Anthropic stream.
const keysourceStreamSSE = `event: message_start
data: {"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","model":"m","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}

event: message_stop
data: {"type":"message_stop"}

`

func keysourceConversation(t *testing.T, client *Client, model string) *Conversation {
	t.Helper()
	conv, err := client.Conversation(context.Background(), NewConversation("", "test"), Model(model), SystemText("sys"))
	assert.NewAborting(t).NoError(err, "Conversation")
	return conv
}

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
	// Bound simultaneous connections so the test server's listen backlog cannot
	// reset a request under load; both keys still run concurrently.
	sem := make(chan struct{}, 32)
	var wg sync.WaitGroup
	errs := make(chan error, perKey*2)
	for _, tc := range []struct{ kind, model string }{{"alpha", "p/alpha"}, {"beta", "p/beta"}} {
		tc := tc
		ctx := context.WithValue(context.Background(), keysourceTestKey{}, tc.kind)
		for range perKey {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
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
	primaryInner := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){respondErr(keyErr)}}
	primary := sourceMarkedSender{inner: primaryInner}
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
	c.Eq(1, primaryInner.calls, "primary calls")
	c.Eq(0, backup.calls, "a key-unavailable primary failure must not fail over")
	c.False(client.Breakers().For("primary", "owner/primary/acme").Open(), "the primary's breaker must stay closed")
}

func TestChatSpanCarriesKeyIDNotKeyValue(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "sk-live-secret-value"
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	set := &providers.Set{
		DefaultProvider: "anthropic",
		Providers: map[string]providers.Provider{
			"anthropic": {Name: "anthropic", Kind: providers.KindAnthropic, APIKeyEnv: "KEYS_ONE"},
		},
	}
	client, err := NewClient(
		WithProviders(set),
		WithProviderSender("anthropic", sourceMarkedSender{inner: &tracingSender{resp: tracingMessage("m", "end_turn", 1, 1, 0, 0)}}),
		WithTracerProvider(tp),
		WithKeySource(func(context.Context, string) (Credential, error) {
			return Credential{Value: secret, ID: "owner/p/acme"}, nil
		}),
		WithLogger(testLogger(t)),
	)
	c.NoError(err, "NewClient")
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

func TestOpenBreakerBypassesToPrimaryWhenNoFallbackHasAKey(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, backupHits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		n := primaryHits.Add(1)
		if n <= 2 {
			return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"upstream unavailable"}}`
		}
		return http.StatusOK, ""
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
			return Credential{}, &KeyUnavailableError{Provider: "backup", Err: errors.New("missing backup key")}
		}
		return Credential{Value: "primary-key", ID: "owner/primary/acme"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	breaker := client.Breakers().For("primary", "owner/primary/acme")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var firstErr *msg.APIError
	c.True(errors.As(err, &firstErr), "send 0: error %T must be the primary's *msg.APIError", err)
	if firstErr != nil {
		c.Eq(http.StatusServiceUnavailable, firstErr.Status, "send 0 status")
	}
	c.True(breaker.Open(), "send 0's primary failure must open the breaker")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var secondErr *msg.APIError
	c.Require().True(errors.As(err, &secondErr), "send 1: error %T must be the primary's *msg.APIError", err)
	c.Eq(http.StatusServiceUnavailable, secondErr.Status, "send 1 must return the primary's error")
	c.False(errors.As(err, new(*KeyUnavailableError)), "send 1 must not return the fallback's key error")
	c.True(breaker.Open(), "a failed bypass attempt keeps the breaker open")

	resp, err := client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Require().NoError(err, "send 2: a successful bypass must succeed")
	c.NotNil(resp, "send 2 response")
	c.False(breaker.Open(), "a successful bypass must close the breaker")
	c.Eq(int32(3), primaryHits.Load(), "primary requests")
	c.Eq(int32(0), backupHits.Load(), "a fallback with no key must never be contacted")
}

func TestOpenBreakerBypassesToPrimaryWhenNoFallbackHasAKeyStreamed(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, backupHits atomic.Int32
	var succeed atomic.Bool
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		if !succeed.Load() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"type":"error","error":{"type":"api_error","message":"upstream unavailable"}}`)
			return
		}
		if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, keysourceStreamSSE)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, anthropicOK)
	}))
	defer primary.Close()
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
			return Credential{}, &KeyUnavailableError{Provider: "backup", Err: errors.New("missing backup key")}
		}
		return Credential{Value: "primary-key", ID: "owner/primary/acme"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	breaker := client.Breakers().For("primary", "owner/primary/acme")
	handler := func(*msg.Response) {}

	conv := keysourceConversation(t, client, "primary/m")
	_, err = conv.Send(context.Background(), UserText("hi"), WithStreamHandler(handler))
	var firstErr *msg.APIError
	c.True(errors.As(err, &firstErr), "send 0: error %T must be the primary's *msg.APIError", err)
	if firstErr != nil {
		c.Eq(http.StatusServiceUnavailable, firstErr.Status, "send 0 status")
	}
	c.True(breaker.Open(), "send 0's primary failure must open the breaker")

	before := primaryHits.Load()
	conv = keysourceConversation(t, client, "primary/m")
	_, err = conv.Send(context.Background(), UserText("hi"), WithStreamHandler(handler))
	var secondErr *msg.APIError
	c.Require().True(errors.As(err, &secondErr), "send 1: error %T must be the primary's *msg.APIError", err)
	c.Eq(http.StatusServiceUnavailable, secondErr.Status, "send 1 must return the primary's error")
	c.False(errors.As(err, new(*KeyUnavailableError)), "send 1 must not return the fallback's key error")
	c.True(primaryHits.Load() > before, "send 1 must still call the primary")

	succeed.Store(true)
	conv = keysourceConversation(t, client, "primary/m")
	resp, err := conv.Send(context.Background(), UserText("hi"), WithStreamHandler(handler))
	c.Require().NoError(err, "send 2: a successful bypass must succeed")
	c.NotNil(resp, "send 2 response")
	c.False(breaker.Open(), "a successful bypass must close the breaker")
	c.Eq(int32(0), backupHits.Load(), "a fallback with no key must never be contacted")
}

func TestOpenBreakerUsesKeyedFallbackInsteadOfPrimary(t *testing.T) {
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
		return Credential{Value: provider + "-key", ID: "owner/" + provider + "/key"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil); err != nil {
		t.Fatalf("send 0: %v", err)
	}
	c.True(client.Breakers().For("primary", "owner/primary/key").Open(), "send 0 opens the primary breaker")
	if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	c.Eq(int32(1), primaryHits.Load(), "a keyed fallback keeps the open primary skipped")
	c.Eq(int32(2), backupHits.Load(), "the keyed fallback serves both sends")
}

func TestSkippedKeyFallbackDoesNotReplaceFailure(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, b1Hits, b2Hits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		primaryHits.Add(1)
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"primary unavailable"}}`
	})
	b1 := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		b1Hits.Add(1)
		return http.StatusBadGateway, `{"type":"error","error":{"type":"api_error","message":"bad gateway"}}`
	})
	b2 := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		b2Hits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_PRIMARY"
fallback = ["b1", "b2"]

[providers.b1]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_B1"

[providers.b2]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_B2"
`, primary.URL, b1.URL, b2.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "b2" {
			return Credential{}, &KeyUnavailableError{Provider: "b2", Err: errors.New("missing b2 key")}
		}
		return Credential{Value: provider + "-key", ID: "owner/" + provider + "/key"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var firstErr *msg.APIError
	c.Require().True(errors.As(err, &firstErr), "send 0: error %T must be b1's *msg.APIError", err)
	c.Eq(http.StatusBadGateway, firstErr.Status, "send 0 must report b1's failure")
	c.False(errors.As(err, new(*KeyUnavailableError)), "send 0 must not report b2's key error")
	c.Eq(int32(1), primaryHits.Load(), "send 0 primary hits")
	c.Eq(int32(1), b1Hits.Load(), "send 0 b1 hits")
	c.Eq(int32(0), b2Hits.Load(), "send 0 b2 hits")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var secondErr *msg.APIError
	c.Require().True(errors.As(err, &secondErr), "send 1: error %T must be b1's *msg.APIError", err)
	c.Eq(http.StatusBadGateway, secondErr.Status, "send 1 must report b1's failure")
	c.False(errors.As(err, new(*KeyUnavailableError)), "send 1 must not report b2's key error")
	c.Eq(int32(1), primaryHits.Load(), "send 1 must skip the open primary")
	c.Eq(int32(2), b1Hits.Load(), "send 1 b1 hits")
	c.Eq(int32(0), b2Hits.Load(), "send 1 b2 hits")
}

func TestKeyFallbackSkippedBeforeFailingFallback(t *testing.T) {
	c := assert.NewCollecting(t)
	var b1Hits, b2Hits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"primary unavailable"}}`
	})
	b1 := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		b1Hits.Add(1)
		return http.StatusOK, ""
	})
	b2 := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		b2Hits.Add(1)
		return http.StatusBadGateway, `{"type":"error","error":{"type":"api_error","message":"bad gateway"}}`
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_PRIMARY"
fallback = ["b1", "b2"]

[providers.b1]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_B1"

[providers.b2]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_B2"
`, primary.URL, b1.URL, b2.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "b1" {
			return Credential{}, &KeyUnavailableError{Provider: "b1", Err: errors.New("missing b1 key")}
		}
		return Credential{Value: provider + "-key", ID: "owner/" + provider + "/key"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var apiErr *msg.APIError
	c.Require().True(errors.As(err, &apiErr), "error %T must be b2's *msg.APIError", err)
	c.Eq(http.StatusBadGateway, apiErr.Status, "b2's failure must reach the caller")
	c.Eq(int32(0), b1Hits.Load(), "b1 hits")
	c.Eq(int32(1), b2Hits.Load(), "b2 hits")
}

func TestPrimaryCredentialSkipsKeySourceForKeylessAndChatGPT(t *testing.T) {
	t.Run("keyless provider", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var ksCalls, hits atomic.Int32
		var mu sync.Mutex
		var keys []string
		srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
			hits.Add(1)
			mu.Lock()
			keys = append(keys, r.Header.Get("X-Api-Key"))
			mu.Unlock()
			return http.StatusOK, ""
		})
		set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
`, srv.URL))
		ks := KeySource(func(context.Context, string) (Credential, error) {
			ksCalls.Add(1)
			return Credential{}, &KeyUnavailableError{Provider: "p", Err: errors.New("no key")}
		})
		client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
		c.Require().NoError(err, "NewClient")
		if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil); err != nil {
			t.Fatalf("send: %v", err)
		}
		c.Eq(int32(0), ksCalls.Load(), "a keyless provider must not consult the key source")
		c.Eq(int32(1), hits.Load(), "requests")
		mu.Lock()
		got := append([]string(nil), keys...)
		mu.Unlock()
		c.EqDeep([]string{""}, got, "keyless provider sends no key header")
	})
	t.Run("ChatGPT kind", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var ksCalls atomic.Int32
		set := keysourceParseSet(t, `
default_provider = "chatgpt"

[providers.chatgpt]
kind = "openai-responses-chatgpt"
`)
		ks := KeySource(func(context.Context, string) (Credential, error) {
			ksCalls.Add(1)
			return Credential{}, &KeyUnavailableError{Provider: "chatgpt", Err: errors.New("no key")}
		})
		sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){respondText("hi")}}
		client, err := NewClient(WithProviders(set), WithProviderSender("chatgpt", sender), WithKeySource(ks), WithLogger(testLogger(t)))
		c.Require().NoError(err, "NewClient")
		if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("chatgpt/m"), nil); err != nil {
			t.Fatalf("send: %v", err)
		}
		c.Eq(int32(0), ksCalls.Load(), "the ChatGPT kind must not consult the key source")
	})
}

func TestFixedOverrideSenderNeverConsultsKeySource(t *testing.T) {
	c := assert.NewCollecting(t)
	var ksCalls atomic.Int32
	set := keysourceParseSet(t, `
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = "http://localhost:1"
api_key_env = "KEYS_ONE"
`)
	ks := KeySource(func(context.Context, string) (Credential, error) {
		ksCalls.Add(1)
		return Credential{}, &KeyUnavailableError{Provider: "p", Err: errors.New("no key")}
	})
	sender := &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){respondText("fixed")}}
	client, err := NewClient(WithProviders(set), WithProviderSender("p", sender), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	resp, err := client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil)
	c.Require().NoError(err, "a fixed override sender must not be blocked by a failing key source")
	c.Eq("fixed", firstText(t, resp), "response")
	c.Eq(int32(0), ksCalls.Load(), "a fixed override sender must not consult the key source")
}

func TestSourceBackedOverrideResolvesThroughClientKeySource(t *testing.T) {
	t.Run("working client key source", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var mu sync.Mutex
		var seen []string
		srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
			mu.Lock()
			seen = append(seen, r.Header.Get("X-Api-Key"))
			mu.Unlock()
			return http.StatusOK, ""
		})
		p := providers.Provider{Name: "p", Kind: providers.KindAnthropic, BaseURL: srv.URL, APIKeyEnv: "KEYS_ONE"}
		set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
		var overrideCalls atomic.Int32
		overrideSource := KeySource(func(context.Context, string) (Credential, error) {
			overrideCalls.Add(1)
			return Credential{Value: "override-key", ID: "owner/p/override"}, nil
		})
		overrideSender, err := SenderForSource(p, overrideSource, nil)
		c.Require().NoError(err, "SenderForSource")
		var clientCalls atomic.Int32
		clientKS := KeySource(func(context.Context, string) (Credential, error) {
			clientCalls.Add(1)
			return Credential{Value: "client-key", ID: "owner/p/client"}, nil
		})
		client, err := NewClient(WithProviders(set), WithProviderSender("p", overrideSender), WithKeySource(clientKS), WithLogger(testLogger(t)))
		c.Require().NoError(err, "NewClient")
		if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil); err != nil {
			t.Fatalf("send: %v", err)
		}
		mu.Lock()
		got := append([]string(nil), seen...)
		mu.Unlock()
		c.EqDeep([]string{"client-key"}, got, "the source-backed override must spend the client-resolved key")
		c.Eq(int32(1), clientCalls.Load(), "client key source calls")
		c.Eq(int32(0), overrideCalls.Load(), "override sender key source calls")
	})
	t.Run("failing client key source", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var hits atomic.Int32
		srv := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
			hits.Add(1)
			return http.StatusOK, ""
		})
		p := providers.Provider{Name: "p", Kind: providers.KindAnthropic, BaseURL: srv.URL, APIKeyEnv: "KEYS_ONE"}
		set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
		var overrideCalls atomic.Int32
		overrideSource := KeySource(func(context.Context, string) (Credential, error) {
			overrideCalls.Add(1)
			return Credential{Value: "override-key", ID: "owner/p/override"}, nil
		})
		overrideSender, err := SenderForSource(p, overrideSource, nil)
		c.Require().NoError(err, "SenderForSource")
		var clientCalls atomic.Int32
		clientKS := KeySource(func(context.Context, string) (Credential, error) {
			clientCalls.Add(1)
			return Credential{}, &KeyUnavailableError{Provider: "p", Err: errors.New("missing user key")}
		})
		client, err := NewClient(WithProviders(set), WithProviderSender("p", overrideSender), WithKeySource(clientKS), WithLogger(testLogger(t)))
		c.Require().NoError(err, "NewClient")
		_, err = client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil)
		c.Require().Error(err, "a failing client key source must block a source-backed primary")
		c.True(errors.As(err, new(*KeyUnavailableError)), "error %T must carry a *KeyUnavailableError", err)
		c.True(clientCalls.Load() > 0, "the client key source must be consulted")
		c.Eq(int32(0), overrideCalls.Load(), "override sender key source calls")
		c.Eq(int32(0), hits.Load(), "no HTTP request may be made")
	})
}

func TestKeyUnavailableErrorIsNotReportedToErrorObserver(t *testing.T) {
	keyErr := &KeyUnavailableError{Provider: "p", Err: errors.New("missing key")}
	ctx := context.Background()
	req := userTextRequest("m")

	t.Run("send", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var rep reports
		o := &observedSender{
			inner:    &scriptedSender{scripts: []func(*msg.Request) (*msg.Response, error){respondErr(keyErr)}},
			provider: "p",
			observe:  rep.observe,
		}
		_, err := o.Send(ctx, req, msg.EncodeOptions{})
		c.True(errors.As(err, new(*KeyUnavailableError)), "error %T must carry a *KeyUnavailableError", err)
		c.Eq(0, len(rep.all()), "unavailable key must not be reported on Send")
	})
	t.Run("stream open", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var rep reports
		o := &observedSender{inner: &streamSender{openErr: keyErr}, provider: "p", observe: rep.observe}
		_, err := o.Stream(ctx, req, msg.EncodeOptions{})
		c.True(errors.As(err, new(*KeyUnavailableError)), "error %T must carry a *KeyUnavailableError", err)
		c.Eq(0, len(rep.all()), "unavailable key must not be reported on Stream")
	})
	t.Run("stream decoder", func(t *testing.T) {
		c := assert.NewCollecting(t)
		var rep reports
		o := &observedSender{
			inner:    &streamSender{dec: &failingDecoder{err: keyErr}},
			provider: "p",
			observe:  rep.observe,
		}
		dec, err := o.Stream(ctx, req, msg.EncodeOptions{})
		c.NoError(err, "stream open")
		_, err = dec.Next()
		c.True(errors.As(err, new(*KeyUnavailableError)), "error %T must carry a *KeyUnavailableError", err)
		c.Eq(0, len(rep.all()), "unavailable key must not be reported by the stream decoder")
	})
}

func TestStreamedSendSpendsClientResolvedKeyOnce(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var keys []string
	var handlerFired atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, keysourceStreamSSE)
	}))
	defer srv.Close()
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
		return Credential{Value: fmt.Sprintf("stream-key-%d", n), ID: fmt.Sprintf("owner/p/key-%d", n)}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	conv := keysourceConversation(t, client, "p/m")
	_, err = conv.Send(context.Background(), UserText("hi"), WithStreamHandler(func(*msg.Response) { handlerFired.Store(true) }))
	c.Require().NoError(err, "streamed send")
	c.True(handlerFired.Load(), "stream handler must fire")
	c.Eq(int32(1), calls.Load(), "one key source call per streamed request")
	mu.Lock()
	got := append([]string(nil), keys...)
	mu.Unlock()
	c.EqDeep([]string{"stream-key-1"}, got, "the streamed request must carry the client-resolved key")
}

func TestStreamedPerKeyBreakerDoesNotStopKeyB(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var primaryKeys []string
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Api-Key")
		mu.Lock()
		primaryKeys = append(primaryKeys, key)
		mu.Unlock()
		if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, keysourceStreamSSE)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, anthropicOK)
	}))
	defer primary.Close()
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
	ks := KeySource(func(ctx context.Context, provider string) (Credential, error) {
		kind, _ := ctx.Value(keysourceTestKey{}).(string)
		return Credential{Value: kind + "-" + provider + "-key", ID: "owner/" + provider + "/" + kind}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	breakers := client.Breakers()
	now := time.Now()
	breakers.For("primary", centralKeyID).RecordResult(now, true)
	breakers.For("primary", "owner/primary/a").RecordResult(now, true)

	ctxA := context.WithValue(context.Background(), keysourceTestKey{}, "a")
	convA := keysourceConversation(t, client, "primary/m")
	var firedA atomic.Bool
	respA, err := convA.Send(ctxA, UserText("hi"), WithStreamHandler(func(*msg.Response) { firedA.Store(true) }))
	c.Require().NoError(err, "key A must use the keyed fallback")
	c.NotNil(respA, "key A response")
	c.False(firedA.Load(), "key A must step aside from streaming")
	c.Eq(int32(1), backupHits.Load(), "key A must use the fallback")

	ctxB := context.WithValue(context.Background(), keysourceTestKey{}, "b")
	convB := keysourceConversation(t, client, "primary/m")
	var firedB atomic.Bool
	respB, err := convB.Send(ctxB, UserText("hi"), WithStreamHandler(func(*msg.Response) { firedB.Store(true) }))
	c.Require().NoError(err, "key B must stream on the primary")
	c.NotNil(respB, "key B response")
	c.True(firedB.Load(), "key B must stream, not step aside")
	c.Eq(int32(1), backupHits.Load(), "key B must not use the fallback")
	mu.Lock()
	got := append([]string(nil), primaryKeys...)
	mu.Unlock()
	c.EqDeep([]string{"b-primary-key"}, got, "the primary must see only key B's streamed request")
}

func TestSenderForSourceNilKeySourceUsesCentralEnvKey(t *testing.T) {
	c := assert.NewAborting(t)
	const envName = "RAFIKI_TEST_KEYS_CENTRAL"
	t.Setenv(envName, "env-central-key")
	var mu sync.Mutex
	var seen []string
	srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		mu.Lock()
		seen = append(seen, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		return http.StatusOK, ""
	})
	p := providers.Provider{Name: "p", Kind: providers.KindAnthropic, BaseURL: srv.URL, APIKeyEnv: envName}
	sender, err := SenderForSource(p, nil, nil)
	c.NoError(err, "SenderForSource(nil key source)")
	if _, err := sender.Send(context.Background(), userTextRequest("m"), msg.EncodeOptions{}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), seen...)
	mu.Unlock()
	c.EqDeep([]string{"env-central-key"}, got, "nil key source must use the provider's env key")
	chatgpt := providers.Provider{Name: "chatgpt", Kind: providers.KindOpenAIResponsesChatGPT}
	s2, err := SenderForSource(chatgpt, nil, nil)
	c.Nil(s2, "SenderForSource(chatgpt, nil) returned a sender")
	c.ErrorIs(err, ErrNeedsOwnerSender, "SenderForSource(chatgpt, nil) must still refuse")
}

func TestSourceBackedOverrideOnClientWithoutKeySourceUsesItsOwnSource(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var seen []string
	srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		mu.Lock()
		seen = append(seen, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		return http.StatusOK, ""
	})
	p := providers.Provider{Name: "p", Kind: providers.KindAnthropic, BaseURL: srv.URL, APIKeyEnv: "KEYS_ONE"}
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_ONE"
`, srv.URL))
	var sourceCalls atomic.Int32
	overrideSource := KeySource(func(context.Context, string) (Credential, error) {
		sourceCalls.Add(1)
		return Credential{Value: "override-key", ID: "owner/p/override"}, nil
	})
	overrideSender, err := SenderForSource(p, overrideSource, nil)
	c.Require().NoError(err, "SenderForSource")
	client, err := NewClient(WithProviders(set), WithProviderSender("p", overrideSender), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil); err != nil {
		t.Fatalf("send: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), seen...)
	mu.Unlock()
	c.EqDeep([]string{"override-key"}, got, "the override must spend its own key")
	c.Eq(int32(1), sourceCalls.Load(), "the override's own key source must be called")
}

func TestErrorObserverWrappedSourceSenderResolvesKey(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var primaryKeys []string
	primary := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		mu.Lock()
		primaryKeys = append(primaryKeys, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"primary unavailable"}}`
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
	ks := KeySource(func(context.Context, string) (Credential, error) {
		return Credential{Value: "user-key", ID: "owner/p/acme"}, nil
	})
	var rep reports
	client, err := NewClient(
		WithProviders(set),
		WithKeySource(ks),
		WithErrorObserver(rep.observe),
		WithBreaker(15*time.Minute),
		WithLogger(testLogger(t)),
	)
	c.Require().NoError(err, "NewClient")
	if _, err := client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil); err != nil {
		t.Fatalf("send: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), primaryKeys...)
	mu.Unlock()
	c.EqDeep([]string{"user-key"}, got, "the observer-wrapped primary must carry the user's key")
	breakers := client.Breakers()
	c.True(breakers.For("primary", "owner/p/acme").Open(), "the primary's user-key breaker must be open")
	c.False(breakers.For("primary", centralKeyID).Open(), "the central breaker must not be used")
	c.Eq(int32(1), backupHits.Load(), "fallback hits")
}

func TestOpenBreakerBypassesWithUnconfiguredAndKeylessFallbacks(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, backupHits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		n := primaryHits.Add(1)
		if n == 1 {
			return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"primary unavailable"}}`
		}
		return http.StatusOK, ""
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
fallback = ["ghost", "backup"]

[providers.ghost]
kind = "openai-responses-chatgpt"

[providers.backup]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_BACKUP"
`, primary.URL, backup.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "backup" {
			return Credential{}, &KeyUnavailableError{Provider: "backup", Err: errors.New("missing backup key")}
		}
		return Credential{Value: "primary-key", ID: "owner/primary/acme"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	breaker := client.Breakers().For("primary", "owner/primary/acme")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Error(err, "send 0 must fail on the primary")
	c.True(breaker.Open(), "send 0 must open the primary breaker")
	c.Eq(int32(1), primaryHits.Load(), "send 0 primary hits")

	resp, err := client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Require().NoError(err, "send 1 must bypass the open breaker when no fallback was contacted")
	c.NotNil(resp, "send 1 response")
	c.False(breaker.Open(), "a successful bypass must close the breaker")
	c.Eq(int32(2), primaryHits.Load(), "send 1 must call the primary")
	c.Eq(int32(0), backupHits.Load(), "the keyless fallback must not be contacted")
}

func TestOpenBreakerBypassesWithTranslationErrorFallback(t *testing.T) {
	c := assert.NewCollecting(t)
	var primaryHits, transHits, backupHits atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"message":"unavailable","type":"server_error"}}`)
	}))
	defer primary.Close()
	trans := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		transHits.Add(1)
		return http.StatusOK, ""
	})
	backup := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		backupHits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "openai"
base_url = %q
api_key_env = "KEYS_PRIMARY"
fallback = ["trans", "backup"]

[providers.trans]
kind = "anthropic-openrouter"
base_url = %q
api_key_env = "KEYS_TRANS"

[providers.backup]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_BACKUP"
`, primary.URL, trans.URL, backup.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "backup" {
			return Credential{}, &KeyUnavailableError{Provider: "backup", Err: errors.New("missing backup key")}
		}
		return Credential{Value: provider + "-key", ID: "owner/" + provider + "/key"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	breaker := client.Breakers().For("primary", "owner/primary/key")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Error(err, "send 0 must fail")
	c.True(breaker.Open(), "send 0 must open the primary breaker")
	c.Eq(int32(1), primaryHits.Load(), "send 0 primary hits")

	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var apiErr *msg.APIError
	c.Require().True(errors.As(err, &apiErr), "send 1: error %T must be the primary's *msg.APIError", err)
	c.Eq(http.StatusServiceUnavailable, apiErr.Status, "send 1 must return the primary's error")
	c.Eq(int32(2), primaryHits.Load(), "send 1 must call the primary")
	c.Eq(int32(0), transHits.Load(), "the translation-error fallback must not be contacted")
	c.Eq(int32(0), backupHits.Load(), "the keyless fallback must not be contacted")
}

func TestKeyA429DoesNotDelayKeyB(t *testing.T) {
	c := assert.NewCollecting(t)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("X-Api-Key") == "key-a" {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"type":"error","error":{"type":"rate_limit_error","message":"rate limited"}}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, anthropicOK)
	}))
	defer primary.Close()
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
api_key_env = "KEYS_PRIMARY"
`, primary.URL))
	ks := KeySource(func(ctx context.Context, _ string) (Credential, error) {
		kind, _ := ctx.Value(keysourceTestKey{}).(string)
		if kind == "a" {
			return Credential{Value: "key-a", ID: "owner/primary/a"}, nil
		}
		return Credential{Value: "key-b", ID: "owner/primary/b"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")

	ctxA := context.WithValue(context.Background(), keysourceTestKey{}, "a")
	if _, err := client.send(ctxA, SendMeta{}, userTextRequest("primary/m"), nil); err == nil {
		t.Fatalf("key A's 429 must fail the send")
	}

	start := time.Now()
	ctxB := context.WithValue(context.Background(), keysourceTestKey{}, "b")
	if _, err := client.send(ctxB, SendMeta{}, userTextRequest("primary/m"), nil); err != nil {
		t.Fatalf("send with key B: %v", err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("key B's send waited %v behind key A's 429; the model gate must be keyed per credential", d)
	}
}
