// SPDX-License-Identifier: Apache-2.0

// Package embed is the HTTP client for a self-contained, OpenAI-shaped
// /embeddings endpoint (the [embeddings] table in providers.toml). It
// implements recall.Embedder: the daemon's indexer feeds it windows,
// summaries and memories in batches and stores the vectors for recall.
package embed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"

	"go.graveland.dev/rafiki/internal/providerhttp"
)

// ResolvedKey is one embeddings credential. Name is the effective key name (a
// stored name or "central") used for blocks and errors, never the value.
type ResolvedKey struct {
	Value string
	Name  string
}

// KeySource resolves the API key for one embeddings request. provider is the
// [embeddings] provider name, owner and name come from the selection stored on
// the context ("" means the owner's default key, then central). An error must
// be a *recall.KeyUnavailableError naming the effective key so background work
// can block it; any other error is wrapped as one.
type KeySource func(ctx context.Context, provider, owner, name string) (ResolvedKey, error)

// Client posts batches of inputs to one OpenAI-shaped /embeddings endpoint.
type Client struct {
	cfg    providers.EmbeddingsConfig
	hc     *http.Client
	source KeySource
}

var _ recall.Embedder = (*Client)(nil)

// New builds a client for cfg. A nil hc means http.DefaultClient. A source is
// required to resolve user keys when cfg.Provider is set; when cfg.Provider is
// empty the endpoint authenticates from api_key_env only, as before, and no
// user key is ever sent to it.
func New(cfg providers.EmbeddingsConfig, hc *http.Client, sources ...KeySource) *Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	c := &Client{cfg: cfg, hc: providerhttp.Guarded(hc)}
	if len(sources) > 0 {
		c.source = sources[0]
	}
	return c
}

// Model is the model id sent with every request.
func (c *Client) Model() string { return c.cfg.Model }

// Provider is the configured provider whose user keys apply ("" when the
// endpoint uses only api_key_env).
func (c *Client) Provider() string { return c.cfg.Provider }

// Dimensions is the vector length every response vector must have.
func (c *Client) Dimensions() int { return c.cfg.Dimensions }

type embedRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions"`
}

type embedResponse struct {
	Data []embedVector `json:"data"`
}

type embedVector struct {
	Index     int       `json:"index"`
	Embedding []float32 `json:"embedding"`
}

// credential resolves the Authorization value for one request. With no
// configured provider it is api_key_env, unchanged and never a user key. With
// a provider it resolves through the key source from the selection stored on
// ctx.
func (c *Client) credential(ctx context.Context) (ResolvedKey, error) {
	if c.cfg.Provider == "" {
		return ResolvedKey{Value: c.cfg.APIKey(), Name: providerkeys.Central}, nil
	}
	owner, sel, _ := providerkeys.SelectionFrom(ctx)
	name := ""
	if sel != nil {
		name = sel[c.cfg.Provider]
	}
	if c.source == nil {
		return ResolvedKey{}, fmt.Errorf("embeddings provider %q has no key source configured", c.cfg.Provider)
	}
	resolved, err := c.source(ctx, c.cfg.Provider, owner, name)
	if err != nil {
		var keyErr *recall.KeyUnavailableError
		if errors.As(err, &keyErr) {
			if keyErr.Name != "" {
				return ResolvedKey{}, err
			}
			copied := *keyErr
			copied.Name = fallbackKeyName(name)
			return ResolvedKey{}, &copied
		}
		// A resolver error the daemon did not classify as a definitive key
		// failure is a transient error: return it as-is so background work
		// stops or counts a failure instead of blocking the key for an hour.
		return ResolvedKey{}, fmt.Errorf("embed: key for provider %q: %w", c.cfg.Provider, err)
	}
	if resolved.Name == "" {
		resolved.Name = fallbackKeyName(name)
	}
	return resolved, nil
}

// isKeyStatus reports an upstream refusal that means the key or its account
// was refused, so the key is blocked rather than retried next tick.
func isKeyStatus(status int) bool {
	return status == 401 || status == 402 || status == 403
}

// fallbackKeyName names the key a resolver error should be attributed to when
// the resolver did not name an effective key: the requested name, else central.
func fallbackKeyName(name string) string {
	if name != "" {
		return name
	}
	return providerkeys.Central
}

// Embed returns one vector per input, ordered by the server's per-vector
// index field. Empty input is a no-op returning (nil, nil): callers batch by
// recall.EmbedBatchSize and an empty batch must not produce a request.
func (c *Client) Embed(ctx context.Context, inputs []string) ([][]float32, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	body, err := json.Marshal(embedRequest{Model: c.cfg.Model, Input: inputs, Dimensions: c.cfg.Dimensions})
	if err != nil {
		return nil, fmt.Errorf("embed: encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("embed: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	// Authorization only when a credential resolves; a keyless endpoint gets
	// no header at all. Accept-Encoding is deliberately NOT set: the transport
	// adds it itself and transparently gunzips, setting it by hand disables
	// that decompression and yields raw gzip bytes with no error.
	key, err := c.credential(ctx)
	if err != nil {
		return nil, err
	}
	if key.Value != "" {
		req.Header.Set("Authorization", "Bearer "+key.Value)
	}
	resp, err := providerhttp.Do(c.hc, req)
	if err != nil {
		return nil, fmt.Errorf("embed: POST %s: %w", c.cfg.URL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		httpErr := &HTTPError{Status: resp.StatusCode, StatusText: resp.Status, Body: b}
		if c.cfg.Provider != "" && isKeyStatus(resp.StatusCode) {
			return nil, &recall.KeyUnavailableError{Provider: c.cfg.Provider, Name: key.Name, Err: httpErr}
		}
		return nil, httpErr
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("embed: read response: %w", err)
	}
	var out embedResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("embed: decode response: %w: %s", err, bodySnippet(raw))
	}
	if len(out.Data) != len(inputs) {
		return nil, fmt.Errorf("embed: response has %d vectors for %d inputs", len(out.Data), len(inputs))
	}
	vecs := make([][]float32, len(inputs))
	for _, v := range out.Data {
		if v.Index < 0 || v.Index >= len(inputs) {
			return nil, fmt.Errorf("embed: vector index %d out of range for %d inputs", v.Index, len(inputs))
		}
		if len(v.Embedding) != c.cfg.Dimensions {
			return nil, fmt.Errorf("embed: vector %d has %d dimensions, want %d", v.Index, len(v.Embedding), c.cfg.Dimensions)
		}
		vecs[v.Index] = v.Embedding
	}
	for i, v := range vecs {
		if v == nil {
			return nil, fmt.Errorf("embed: response missing vector for input %d", i)
		}
	}
	return vecs, nil
}

// HTTPError is the embedding endpoint's refusal. The body it carries is what a
// classifier reads to tell an exhausted account from a transient failure.
type HTTPError struct {
	Status     int
	StatusText string // the response's status line, e.g. "429 Too Many Requests"
	Body       []byte // at most the first 512 bytes
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("embed: %s: %s", e.StatusText, bodySnippet(e.Body))
}

// HTTPStatus reports the refusal's status and body.
func (e *HTTPError) HTTPStatus() (int, []byte) { return e.Status, e.Body }

// bodySnippet returns at most the first 512 bytes of a body, for inclusion in
// errors: the "fails loudly" contract — the operator sees what the server
// actually said rather than a bare status code.
func bodySnippet(b []byte) string {
	if len(b) > 512 {
		return string(b[:512])
	}
	return string(b)
}
