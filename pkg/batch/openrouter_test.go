// SPDX-License-Identifier: Apache-2.0

package batch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/version"
)

func TestOpenRouterDefaultsToPublicBase(t *testing.T) {
	c := assert.NewCollecting(t)
	o := NewOpenRouter("", centralKeyFunc("sk-test"), nil)
	c.Eq(DefaultBaseURL, o.baseURL, "baseURL")
	o = NewOpenRouter("https://example.org/api/", centralKeyFunc("sk-test"), nil)
	c.Eq("https://example.org/api", o.baseURL, "trailing slash not trimmed")
}

func TestOpenRouterSubmit(t *testing.T) {
	c := assert.NewCollecting(t)
	var gotPath, gotMethod, gotAuth string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod, gotAuth = r.URL.Path, r.Method, r.Header.Get("Authorization")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"batch-1","status":"in_progress","created_at":1700000000}`))
	}))
	defer srv.Close()

	o := NewOpenRouter(srv.URL, centralKeyFunc("sk-test"), srv.Client())
	batch, err := o.Submit(context.Background(), CentralKey, "vendor/m:batch", nil, []BatchRequest{
		{CustomID: "conv-1", Body: json.RawMessage(`{"max_tokens":16}`)},
	})
	c.Require().NoError(err, "Submit")
	c.False(gotMethod != http.MethodPost || gotPath != "/v1/batches", "request = %s %s, want POST /v1/batches", gotMethod, gotPath)
	c.Eq("Bearer sk-test", gotAuth, "Authorization =")
	var body struct {
		Endpoint string         `json:"endpoint"`
		Model    string         `json:"model"`
		Requests []BatchRequest `json:"requests"`
	}
	c.Require().NoError(json.Unmarshal(gotBody, &body), "decode submit body")
	c.False(body.Endpoint != messagesEndpoint || body.Model != "vendor/m:batch" || len(body.Requests) != 1 ||
		body.Requests[0].CustomID != "conv-1" || string(body.Requests[0].Body) != `{"max_tokens":16}`, "submit body = %+v", body)
	c.False(batch.ID != "batch-1" || batch.Status != "in_progress" || batch.CreatedAt != 1700000000, "decoded batch = %+v", batch)
}

func TestOpenRouterSubmitNon2xxCarriesBody(t *testing.T) {
	c := assert.NewCollecting(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"slow down"}}`))
	}))
	defer srv.Close()

	o := NewOpenRouter(srv.URL, centralKeyFunc("sk-test"), srv.Client())
	_, err := o.Submit(context.Background(), CentralKey, "vendor/m:batch", nil, nil)
	var he *httpStatusError
	c.Require().False(err == nil || !errors.As(err, &he), "Submit: want *httpStatusError, got %v", err)
	c.False(he.Status != http.StatusTooManyRequests || !strings.Contains(he.Body, "slow down"), "httpStatusError = %+v", he)
	if !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "slow down") {
		t.Errorf("Error() = %q, want status and body text", err.Error())
	}
}

func TestOpenRouterBatchGet(t *testing.T) {
	c := assert.NewCollecting(t)
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"id":"batch-7","status":"completed","created_at":1700000000,"results":[{"custom_id":"conv-1","response":{"status_code":200,"body":{"id":"msg_1"}}}]}`))
	}))
	defer srv.Close()

	o := NewOpenRouter(srv.URL, centralKeyFunc("sk-test"), srv.Client())
	b, err := o.Batch(context.Background(), CentralKey, "batch-7")
	c.Require().NoError(err, "Batch")
	c.Eq("/v1/batches/batch-7", gotPath, "path =")
	c.Eq("Bearer sk-test", gotAuth, "Authorization =")
	c.False(b.Status != "completed" || !b.Terminal() || len(b.Results) != 1 ||
		b.Results[0].CustomID != "conv-1" || b.Results[0].Response.StatusCode != 200, "decoded batch = %+v", b)
}

// TestOpenRouterSendsARealUserAgent pins that the Batch API carries the same
// rafiki identity every other outbound client sends. Go's default
// "Go-http-client/2.0" is exactly the string a bot filter rejects, and a
// rejection there reads like an authentication failure.
func TestOpenRouterSendsARealUserAgent(t *testing.T) {
	c := assert.NewCollecting(t)
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("User-Agent")
		_, _ = w.Write([]byte(`{"id":"batch-1","status":"in_progress"}`))
	}))
	defer srv.Close()

	o := NewOpenRouter(srv.URL, centralKeyFunc("sk-test"), srv.Client())
	_, err := o.Batch(context.Background(), CentralKey, "batch-1")
	c.Require().NoError(err, "Batch")
	c.Eq(version.UserAgent(), got, "User-Agent")
	c.False(strings.HasPrefix(got, "Go-http-client"), "User-Agent is Go's default: %q", got)
}

func TestOpenRouterListPagingParams(t *testing.T) {
	c := assert.NewCollecting(t)
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		_, _ = w.Write([]byte(`{"data":[{"id":"batch-9","status":"in_progress","created_at":1700000000}],"has_more":true}`))
	}))
	defer srv.Close()

	o := NewOpenRouter(srv.URL, centralKeyFunc("sk-test"), srv.Client())
	list, err := o.List(context.Background(), CentralKey, "batch-3", 0)
	c.Require().NoError(err, "List")
	c.Eq("after=batch-3&limit=100", gotQuery, "query =")
	c.False(!list.HasMore || len(list.Data) != 1 || list.Data[0].ID != "batch-9", "decoded list = %+v", list)
}

func TestOpenRouterTerminalStatuses(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, st := range []string{"completed", "failed", "expired", "cancelled"} {
		c.True((Batch{Status: st}).Terminal(), "status %q should be terminal", st)
	}
	for _, st := range []string{"", "validating", "in_progress", "queued"} {
		c.False((Batch{Status: st}).Terminal(), "status %q should not be terminal", st)
	}
}

// TestBatchRoutingEnvelopeCarriesProviderOnly pins the parked call's wire
// shape (Task 0.1's probe): the provider object rides the submit ENVELOPE's
// top level — next to endpoint/model, BEFORE requests (the stream-parser
// returns 400 when requests appears first) — narrowed to {"only": [...]},
// never the live path's full prefs (sort, data_collection, zdr, ignore are
// each a submit-time 400 "Unrecognized key"), and per-call bodies carry no
// provider key. A nil provider omits the key entirely.
func TestBatchRoutingEnvelopeCarriesProviderOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"batch-1","status":"in_progress","created_at":1700000000}`))
	}))
	defer srv.Close()

	o := NewOpenRouter(srv.URL, centralKeyFunc("sk-test"), srv.Client())
	batch, err := o.Submit(context.Background(), CentralKey, "vendor/m:batch", json.RawMessage(`{"only":["deepinfra"]}`), []BatchRequest{
		{CustomID: "conv-1", Body: json.RawMessage(`{"max_tokens":16}`)},
	})
	c.Require().NoError(err, "Submit")
	c.Eq("batch-1", batch.ID, "batch decoded")

	// Key order: provider BEFORE requests, so the stream-parser never sees
	// requests first.
	raw := string(gotBody)
	idxProvider := strings.Index(raw, `"provider"`)
	idxRequests := strings.Index(raw, `"requests"`)
	c.True(idxProvider >= 0 && idxRequests > idxProvider,
		"provider must precede requests in the submit body: %s", raw)

	var envelope struct {
		Endpoint string         `json:"endpoint"`
		Model    string         `json:"model"`
		Provider map[string]any `json:"provider"`
		Requests []BatchRequest `json:"requests"`
	}
	c.Require().NoError(json.Unmarshal(gotBody, &envelope), "decode submit envelope")
	c.Len(envelope.Provider, 1, "provider carries exactly one key, got %v", envelope.Provider)
	var onlyList []any
	onlyList = append(onlyList, envelope.Provider["only"].([]any)...)
	c.EqDiff([]any{"deepinfra"}, onlyList, "the only list")
	c.False(strings.Contains(string(envelope.Requests[0].Body), "provider"),
		"the per-call body must carry no provider key: %s", envelope.Requests[0].Body)

	// Nil provider: the key is omitted, not an empty object.
	_, err = o.Submit(context.Background(), CentralKey, "vendor/m:batch", nil, []BatchRequest{
		{CustomID: "conv-2", Body: json.RawMessage(`{"max_tokens":16}`)},
	})
	c.Require().NoError(err, "Submit (nil provider)")
	c.NotStrContains(string(gotBody), `"provider"`, "nil provider omits the key entirely: %s", gotBody)
}

// centralKeyFunc is a test KeyFunc that resolves only the daemon's central key.
func centralKeyFunc(key string) KeyFunc {
	return func(_ context.Context, ref KeyRef) (string, error) {
		if ref != CentralKey {
			return "", fmt.Errorf("no API key named %q", ref.Name)
		}
		return key, nil
	}
}

// TestOpenRouterResolvesKeyPerCall pins that Submit, Batch and List resolve
// the KeyRef they are handed at call time: the Authorization header is the
// resolved key's value, not a value fixed at construction, and a resolver
// failure returns the resolver's error text without sending a request.
func TestOpenRouterResolvesKeyPerCall(t *testing.T) {
	c := assert.NewCollecting(t)
	userKey := KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	var auths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auths = append(auths, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"data":[],"has_more":false}`))
	}))
	defer srv.Close()
	keys := func(_ context.Context, ref KeyRef) (string, error) {
		switch ref {
		case CentralKey:
			return "sk-central", nil
		case userKey:
			return "sk-work", nil
		}
		return "", fmt.Errorf("no API key named %q", ref.Name)
	}
	o := NewOpenRouter(srv.URL, keys, srv.Client())
	_, err := o.Submit(context.Background(), userKey, "vendor/m:batch", nil, nil)
	c.Require().NoError(err, "Submit with user key")
	_, err = o.Batch(context.Background(), CentralKey, "batch-1")
	c.Require().NoError(err, "Batch with central key")
	_, err = o.List(context.Background(), userKey, "", 0)
	c.Require().NoError(err, "List with user key")
	c.EqDiff([]string{"Bearer sk-work", "Bearer sk-central", "Bearer sk-work"}, auths, "Authorization headers per call")

	missing := KeyRef{Owner: userKey.Owner, Name: "deleted"}
	_, err = o.Submit(context.Background(), missing, "vendor/m:batch", nil, nil)
	c.Require().Error(err, "Submit with unresolvable key")
	c.Eq(`no API key named "deleted"`, err.Error(), "resolver error text")
	c.Len(auths, 3, "no request sent for an unresolvable key")
}
