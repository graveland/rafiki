// SPDX-License-Identifier: Apache-2.0

package batch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/version"

	"go.graveland.dev/rafiki/internal/providerhttp"
)

const (
	// DefaultBaseURL is the OpenRouter API root used when NewOpenRouter gets
	// an empty base URL.
	DefaultBaseURL = "https://openrouter.ai/api"
	// messagesEndpoint is the Batch API endpoint each submitted call targets.
	messagesEndpoint = "/v1/messages"
	// batchListLimit is the page size used when listing batches.
	batchListLimit = 100
)

// OpenRouter is a minimal client for the OpenRouter Batch API: submit one
// batch, fetch one batch, and page the batch listing. It carries no state
// machine of its own — the Batcher owns every decision; this type only speaks
// HTTP.
type OpenRouter struct {
	baseURL string
	keys    KeyFunc
	hc      *http.Client
}

// keyError is a key that could not be resolved before any request left. Its
// text is the resolver's own so a failed call reports exactly why its key is
// unavailable.
type keyError struct{ err error }

func (e *keyError) Error() string { return e.err.Error() }
func (e *keyError) Unwrap() error { return e.err }

// resolveKey resolves ref through the client's KeyFunc at call time.
func (o *OpenRouter) resolveKey(ctx context.Context, ref KeyRef) (string, error) {
	if o.keys == nil {
		return "", &keyError{fmt.Errorf("batch: no key resolver configured")}
	}
	key, err := o.keys(ctx, ref)
	if err != nil {
		return "", &keyError{err}
	}
	if key == "" {
		return "", &keyError{fmt.Errorf("no API key named %q for openrouter", ref.Name)}
	}
	return key, nil
}

// NewOpenRouter returns a client rooted at baseURL (DefaultBaseURL when
// empty), authenticating each request with the key keys resolves for its
// KeyRef. hc may be nil, which selects a client with a two-minute timeout;
// every request also carries the caller's ctx.
func NewOpenRouter(baseURL string, keys KeyFunc, hc *http.Client) *OpenRouter {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if hc == nil {
		hc = &http.Client{Timeout: 2 * time.Minute}
	}
	return &OpenRouter{
		baseURL: strings.TrimRight(baseURL, "/"),
		keys:    keys,
		hc:      providerhttp.Guarded(hc),
	}
}

// BatchRequest is one per-call entry of a submit body.
type BatchRequest struct {
	CustomID string          `json:"custom_id"`
	Body     json.RawMessage `json:"body"`
}

// APIError is the provider's error object, carried both by a failed batch
// (batch level) and by an individual result item.
type APIError struct {
	Code    any    `json:"code,omitempty"`
	Message string `json:"message"`
}

// BatchResponse is the per-result response envelope of a completed batch.
type BatchResponse struct {
	StatusCode int             `json:"status_code"`
	Body       json.RawMessage `json:"body"`
}

// BatchResult is one result entry of a terminal batch. Exactly one of
// Response (a HTTP status plus the Messages-API body) and Error is meaningful.
type BatchResult struct {
	CustomID string         `json:"custom_id"`
	Response *BatchResponse `json:"response,omitempty"`
	Error    *APIError      `json:"error,omitempty"`
}

// Batch is the provider batch object, restricted to the fields the Batcher
// reads.
type Batch struct {
	ID        string        `json:"id"`
	Status    string        `json:"status"`
	CreatedAt int64         `json:"created_at"` // unix seconds
	Error     *APIError     `json:"error,omitempty"`
	Results   []BatchResult `json:"results,omitempty"`
}

// Terminal reports whether the batch has reached a final status:
// completed, failed, expired or cancelled.
func (b Batch) Terminal() bool {
	switch b.Status {
	case "completed", "failed", "expired", "cancelled":
		return true
	}
	return false
}

// BatchList is one page of the batch listing.
type BatchList struct {
	Data    []Batch `json:"data"`
	HasMore bool    `json:"has_more"`
}

// httpStatusError is a non-2xx Batch API response. Status is what the request
// PROVED (e.g. a 429 proves nothing was created; a 422 proves the batch would
// fail identically on every retry); Body is the response body text, which the
// Batcher stores on failed rows and delivers to waiters.
type httpStatusError struct {
	Status int
	Body   string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("batch API returned %d: %s", e.Status, e.Body)
}

// Submit creates one batch from requests under key against batchModel (the
// `:batch` model id) on the /v1/messages endpoint. provider is the raw JSON
// of the NARROWED provider object at the batch envelope's TOP level, next to
// endpoint/model, BEFORE requests, or nil to omit the key. It carries only
// {"only": [...]}: OpenRouter's Batch wire rejects every other provider key
// at submit with 400 "Unrecognized key(s)". A non-2xx response is returned
// as an *httpStatusError carrying the response body text.
func (o *OpenRouter) Submit(ctx context.Context, key KeyRef, batchModel string, provider json.RawMessage, requests []BatchRequest) (Batch, error) {
	payload, err := json.Marshal(struct {
		Endpoint string          `json:"endpoint"`
		Model    string          `json:"model"`
		Provider json.RawMessage `json:"provider,omitempty"`
		Requests []BatchRequest  `json:"requests"`
	}{Endpoint: messagesEndpoint, Model: batchModel, Provider: provider, Requests: requests})
	if err != nil {
		return Batch{}, fmt.Errorf("batch: marshal submit body: %w", err)
	}
	var out Batch
	err = o.do(ctx, key, http.MethodPost, "/v1/batches", payload, &out)
	if err != nil {
		return Batch{}, err
	}
	return out, nil
}

// Batch fetches one batch by provider id under key.
func (o *OpenRouter) Batch(ctx context.Context, key KeyRef, id string) (Batch, error) {
	var out Batch
	err := o.do(ctx, key, http.MethodGet, "/v1/batches/"+url.PathEscape(id), nil, &out)
	if err != nil {
		return Batch{}, err
	}
	return out, nil
}

// List fetches one page of the key's batch listing, newest first. after
// continues the page at (exclusive of) the given batch id; limit is the page
// size (batchListLimit when <= 0).
func (o *OpenRouter) List(ctx context.Context, key KeyRef, after string, limit int) (BatchList, error) {
	if limit <= 0 {
		limit = batchListLimit
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	if after != "" {
		q.Set("after", after)
	}
	var out BatchList
	err := o.do(ctx, key, http.MethodGet, "/v1/batches?"+q.Encode(), nil, &out)
	if err != nil {
		return BatchList{}, err
	}
	return out, nil
}

// do performs one authenticated request under key (resolved per call) and
// decodes the 2xx body into out.
func (o *OpenRouter) do(ctx context.Context, key KeyRef, method, path string, body []byte, out any) error {
	apiKey, err := o.resolveKey(ctx, key)
	if err != nil {
		return err
	}
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, o.baseURL+path, rd)
	if err != nil {
		return fmt.Errorf("batch: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	// The same identity every other outbound client sends: OpenRouter's Batch
	// API is as able to reject Go's default "Go-http-client/2.0" as the
	// Messages API is.
	req.Header.Set("User-Agent", version.UserAgent())
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err := providerhttp.Do(o.hc, req)
	if err != nil {
		// Transport error, no response: the caller cannot know whether the
		// request landed (Submit relies on this distinction).
		return fmt.Errorf("batch: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("batch: read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &httpStatusError{Status: resp.StatusCode, Body: string(raw)}
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("batch: decode %s %s: %w", method, path, err)
	}
	return nil
}
