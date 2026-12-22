// SPDX-License-Identifier: Apache-2.0

package embed_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.graveland.dev/rafiki/pkg/embed"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"

	"github.com/multigres/testkit/assert"
)

func startServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

type sentBody struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions"`
}

func outOfOrderData(w http.ResponseWriter) {
	_, _ = w.Write([]byte(`{"data":[` +
		`{"index":1,"embedding":[4,5,6]},` +
		`{"index":0,"embedding":[1,2,3]}]}`))
}

func TestEmbedOrdersByIndexAndSendsBearer(t *testing.T) {
	t.Setenv("EMBED_TEST_API_KEY", "sekrit")
	ck := assert.NewCollecting(t)
	var mu sync.Mutex
	var gotAuth, gotCT string
	var gotBody sentBody
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		ck.NoError(json.NewDecoder(r.Body).Decode(&gotBody), "decode request body")
		outOfOrderData(w)
	})
	c := embed.New(providers.EmbeddingsConfig{
		URL:        srv.URL,
		APIKeyEnv:  "EMBED_TEST_API_KEY",
		Model:      "bge-large",
		Dimensions: 3,
	}, nil)
	vecs, err := c.Embed(context.Background(), []string{"a", "b"})
	ck.Require().NoError(err, "Embed")
	ck.False(len(vecs) != 2 || vecs[0][0] != 1 || vecs[0][2] != 3 || vecs[1][0] != 4 || vecs[1][2] != 6, "vecs = %v, want [[1 2 3] [4 5 6]] (ordered by the server's index field)", vecs)
	mu.Lock()
	defer mu.Unlock()
	ck.Eq("Bearer sekrit", gotAuth, "Authorization")
	ck.Eq("application/json", gotCT, "Content-Type")
	ck.False(gotBody.Model != "bge-large" || len(gotBody.Input) != 2 ||
		gotBody.Input[0] != "a" || gotBody.Input[1] != "b" || gotBody.Dimensions != 3, "request body = %+v, want model bge-large, input [a b], dimensions 3", gotBody)
}

// Authorization must be present iff a credential resolves: no header at all
// for an empty api_key_env, and none for a named-but-unset variable (an unset
// key surfaces as an upstream 401, not a client-side error).
func TestEmbedOmitsAuthorizationWithoutKey(t *testing.T) {
	cases := []struct {
		name      string
		apiKeyEnv string
	}{
		{name: "empty api_key_env"},
		{name: "named env unset", apiKeyEnv: "EMBED_TEST_UNSET_KEY"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			var gotAuth string
			srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
				gotAuth = r.Header.Get("Authorization")
				_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
			})
			c := embed.New(providers.EmbeddingsConfig{
				URL: srv.URL, APIKeyEnv: tc.apiKeyEnv, Model: "m", Dimensions: 1,
			}, nil)
			_, err := c.Embed(context.Background(), []string{"x"})
			ck.Require().NoError(err, "Embed")
			ck.Eq("", gotAuth, "Authorization")
		})
	}
}

func TestEmbedRejectsWrongDimensions(t *testing.T) {
	ck := assert.NewCollecting(t)
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1,2,3]}]}`))
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 2}, nil)
	_, err := c.Embed(context.Background(), []string{"x"})
	ck.Require().Error(err, "Embed succeeded, want a dimensions error")
	ck.StrContains(err.Error(), "dimensions", "error = %q, want it to name the dimension mismatch", err)
}

func TestEmbedRejectsWrongVectorCount(t *testing.T) {
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1,2]}]}`))
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 2}, nil)
	_, err := c.Embed(context.Background(), []string{"x", "y"})
	assert.NewCollecting(t).False(err == nil || !strings.Contains(err.Error(), "1 vectors for 2 inputs"), "error = %v, want a count mismatch naming both sides", err)
}

// The "fails loudly" contract: a non-2xx error carries the server's status
// AND its body, truncated to the first 512 bytes.
func TestEmbedNon2xxIncludesBody(t *testing.T) {
	const body = "upstream exploded"
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(body))
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1}, nil)
	_, err := c.Embed(context.Background(), []string{"x"})
	assert.NewAborting(t).Error(err, "Embed succeeded, want error")
	if msg := err.Error(); !strings.Contains(msg, "embed: 502") || !strings.Contains(msg, body) {
		t.Errorf("error = %q, want status and body %q", msg, body)
	}
}

func TestEmbedNon2xxBodyTruncated(t *testing.T) {
	ck := assert.NewCollecting(t)
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(strings.Repeat("x", 600)))
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1}, nil)
	_, err := c.Embed(context.Background(), []string{"x"})
	ck.Require().Error(err, "Embed succeeded, want error")
	msg := err.Error()
	ck.StrContains(msg, strings.Repeat("x", 512), "error")
	ck.NotStrContains(msg, strings.Repeat("x", 513), "error")
}

func TestEmbedDecodeFailureIncludesBody(t *testing.T) {
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("not json at all"))
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1}, nil)
	_, err := c.Embed(context.Background(), []string{"x"})
	assert.NewAborting(t).Error(err, "Embed succeeded, want a decode error")
	if msg := err.Error(); !strings.Contains(msg, "decode response") || !strings.Contains(msg, "not json at all") {
		t.Errorf("error = %q, want a decode failure naming the body", msg)
	}
}

func TestEmbedEmptyInputNoRequest(t *testing.T) {
	ck := assert.NewCollecting(t)
	called := false
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1}, nil)
	for _, in := range [][]string{nil, {}} {
		vecs, err := c.Embed(context.Background(), in)
		ck.False(err != nil || vecs != nil, "Embed(%v) = %v, %v; want nil, nil", in, vecs, err)
	}
	ck.False(called, "server received a request for an empty batch")
}

// A gzipped body with Content-Encoding: gzip must decode transparently. The
// transport only gunzips responses it asked to compress itself, so this pins
// the rule that the client never sets Accept-Encoding by hand (which would
// disable decompression and hand the JSON decoder raw gzip bytes).
func TestEmbedGzipResponse(t *testing.T) {
	ck := assert.NewCollecting(t)
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write([]byte(`{"data":[{"index":0,"embedding":[1,2]}]}`))
		ck.NoError(zw.Close(), "gzip close")
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(buf.Bytes())
	})
	c := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 2}, nil)
	vecs, err := c.Embed(context.Background(), []string{"x"})
	ck.Require().NoError(err, "Embed with a gzipped body")
	ck.False(len(vecs) != 1 || vecs[0][0] != 1 || vecs[0][1] != 2, "vecs = %v, want [[1 2]]", vecs)
}

func TestEmbedRefusalIsATypedErrorCarryingStatusAndBody(t *testing.T) {
	c := assert.NewAborting(t)
	srv := startServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":"insufficient_quota"}}`))
	})
	cl := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 3}, nil)

	_, err := cl.Embed(context.Background(), []string{"x"})
	var he *embed.HTTPError
	c.True(errors.As(err, &he), "the refusal is an *HTTPError: %v", err)
	c.Eq(429, he.Status, "status")
	c.StrContains(string(he.Body), "insufficient_quota", "body")
	c.StrContains(err.Error(), "429 Too Many Requests", "the message still names the status line")
	c.StrContains(err.Error(), "insufficient_quota", "and the body the operator needs")
}

func TestEmbedResolvesProviderKeyFromSelection(t *testing.T) {
	c := assert.NewAborting(t)
	var gotAuth string
	var gotProvider, gotOwner, gotName string
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	})
	src := embed.KeySource(func(_ context.Context, provider, owner, name string) (embed.ResolvedKey, error) {
		gotProvider, gotOwner, gotName = provider, owner, name
		return embed.ResolvedKey{Value: "user-key", Name: "acme"}, nil
	})
	cl := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1, Provider: "openrouter"}, nil, src)
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"openrouter": "acme"})
	_, err := cl.Embed(ctx, []string{"x"})
	c.Require().NoError(err, "Embed")
	c.Eq("Bearer user-key", gotAuth, "Authorization")
	c.Eq("openrouter", gotProvider, "provider passed to source")
	c.Eq("owner-1", gotOwner, "owner passed to source")
	c.Eq("acme", gotName, "key name passed to source")
}

func TestEmbedWithoutProviderNeverSendsUserKey(t *testing.T) {
	t.Setenv("EMBED_TEST_ENV_KEY", "env-key")
	c := assert.NewAborting(t)
	var gotAuth string
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	})
	called := false
	src := embed.KeySource(func(context.Context, string, string, string) (embed.ResolvedKey, error) {
		called = true
		return embed.ResolvedKey{Value: "user-key", Name: "acme"}, nil
	})
	cl := embed.New(providers.EmbeddingsConfig{
		URL: srv.URL, APIKeyEnv: "EMBED_TEST_ENV_KEY", Model: "m", Dimensions: 1,
	}, nil, src)
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"openrouter": "acme"})
	_, err := cl.Embed(ctx, []string{"x"})
	c.Require().NoError(err, "Embed")
	c.Eq("Bearer env-key", gotAuth, "only api_key_env is used when provider is unset")
	c.False(called, "the key source must not be consulted without a provider")
}

func TestEmbedKeySourceFailureIsKeyUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	hits := 0
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits++
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	})
	src := embed.KeySource(func(context.Context, string, string, string) (embed.ResolvedKey, error) {
		return embed.ResolvedKey{}, &recall.KeyUnavailableError{Provider: "openrouter", Name: "acme", Err: errors.New("revoked")}
	})
	cl := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1, Provider: "openrouter"}, nil, src)
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"openrouter": "acme"})
	_, err := cl.Embed(ctx, []string{"x"})
	c.Require().Error(err, "Embed error")
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "error %T must be *recall.KeyUnavailableError", err)
	c.Eq("openrouter", keyErr.Provider, "provider")
	c.Eq("acme", keyErr.Name, "key name")
	c.Eq(0, hits, "no request may be sent without a key")

	// An untyped source error is a transient error, not a key-unavailable
	// block: it keeps the plain failure and sends nothing.
	src2 := embed.KeySource(func(context.Context, string, string, string) (embed.ResolvedKey, error) {
		return embed.ResolvedKey{}, errors.New("plain failure")
	})
	cl2 := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1, Provider: "openrouter"}, nil, src2)
	_, err = cl2.Embed(ctx, []string{"x"})
	var keyErr2 *recall.KeyUnavailableError
	c.False(errors.As(err, &keyErr2), "an untyped source error must not become a key-unavailable block")
	c.StrContains(err.Error(), "plain failure", "the original error stays visible")
	c.Eq(0, hits, "no request may be sent without a key")
}

func TestEmbedProviderKeyNameMayBeEmptyForDefault(t *testing.T) {
	c := assert.NewAborting(t)
	var gotName string
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1]}]}`))
	})
	src := embed.KeySource(func(_ context.Context, _, _, name string) (embed.ResolvedKey, error) {
		gotName = name
		return embed.ResolvedKey{Value: "default-key", Name: "default-key"}, nil
	})
	cl := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1, Provider: "openrouter"}, nil, src)
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"openrouter": ""})
	_, err := cl.Embed(ctx, []string{"x"})
	c.Require().NoError(err, "Embed")
	c.Eq("", gotName, "empty key name resolves through the owner's default")
}

func TestEmbedUpstream401IsAKeyFailureNamingTheEffectiveKey(t *testing.T) {
	c := assert.NewAborting(t)
	srv := startServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"bad key"}}`))
	})
	src := embed.KeySource(func(_ context.Context, _, _, name string) (embed.ResolvedKey, error) {
		return embed.ResolvedKey{Value: "sk-user-123456", Name: "default-key"}, nil
	})
	cl := embed.New(providers.EmbeddingsConfig{URL: srv.URL, Model: "m", Dimensions: 1, Provider: "openrouter"}, nil, src)
	ctx := providerkeys.WithSelection(context.Background(), "owner-1", providerkeys.Selection{"openrouter": ""})
	_, err := cl.Embed(ctx, []string{"x"})
	c.Require().Error(err, "Embed error")
	var keyErr *recall.KeyUnavailableError
	c.True(errors.As(err, &keyErr), "a 401 is a *recall.KeyUnavailableError, got %T", err)
	c.Eq("openrouter", keyErr.Provider, "provider")
	c.Eq("default-key", keyErr.Name, "effective key name")
	var he *embed.HTTPError
	c.True(errors.As(err, &he), "the upstream HTTPError stays in the chain")
}
