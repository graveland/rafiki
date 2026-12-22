// SPDX-License-Identifier: Apache-2.0

package batch

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestBatchRedirectRetainsAmbiguousPostAndRecoversAfterCorrection(t *testing.T) {
	c := assert.NewAborting(t)
	var posts, foreignCalls atomic.Int32
	var corrected atomic.Bool
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { foreignCalls.Add(1); w.WriteHeader(500) }))
	defer foreign.Close()
	created := time.Unix(1700000000, 0)
	success := json.RawMessage(`{"type":"message","content":[]}`)
	orig := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			posts.Add(1)
			body, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(body), "synthetic-prompt") {
				t.Error("initial submit missing synthetic prompt")
			}
		}
		if r.Method == http.MethodPost || !corrected.Load() {
			// Model an accepted POST whose response nevertheless redirects.
			w.Header().Set("Location", foreign.URL+"/hop?synthetic-location-secret")
			w.WriteHeader(307)
			return
		}
		_ = json.NewEncoder(w).Encode(BatchList{Data: []Batch{{ID: "accepted", Status: "completed", CreatedAt: created.Unix(), Results: []BatchResult{{CustomID: "job-test", Response: &BatchResponse{StatusCode: 200, Body: success}}}}}})
	}))
	defer orig.Close()
	now := created
	clock := func() time.Time { return now }
	store := NewMemStoreWithClock(clock)
	var logs bytes.Buffer
	b := New(store, NewOpenRouter(orig.URL, centralKeyFunc("synthetic-key"), nil), Options{Now: clock, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	ctx := t.Context()
	_, err := store.Insert(ctx, Row{CustomID: "job-test", Model: "synthetic-model", Key: CentralKey, State: StateQueued, Request: json.RawMessage(`{"messages":[{"role":"user","content":"synthetic-prompt"}]}`)})
	c.NoError(err)
	b.flushQueued(ctx)
	now = now.Add(submitGraceWindow + time.Second)
	for range 4 {
		b.recoverSubmitting(ctx)
		b.flushQueued(ctx)
	}
	pending, ok, err := store.Live(ctx, "job-test")
	c.NoError(err)
	c.True(ok)
	c.Eq(StateSubmitting, pending.State)
	c.Eq("", pending.Error)
	c.Eq(int32(1), posts.Load(), "no replay while outcome is unknown")
	c.Eq(int32(0), foreignCalls.Load(), "no redirected POST or list")
	c.Eq(1, strings.Count(logs.String(), "batch submit redirect blocked"))
	c.Eq(1, strings.Count(logs.String(), "batch reconciliation listing redirect blocked"), "rate-limited across sweeps")
	for _, marker := range []string{"synthetic-location-secret", "synthetic-prompt", "synthetic-key", foreign.URL, orig.URL, "job-test"} {
		c.NotStrContains(logs.String(), marker)
	}
	corrected.Store(true)
	b.recoverSubmitting(ctx)
	b.flushQueued(ctx)
	row, ok, err := store.Live(ctx, "job-test")
	c.NoError(err)
	c.True(ok)
	c.Eq(StateCompleted, row.State)
	c.Eq("accepted", row.ProviderBatchID)
	c.Eq(string(success), string(row.Response))
	c.Eq(int32(1), posts.Load())
	c.Eq(int32(0), foreignCalls.Load())
}

func TestBatchRedirectRequeuesOnlyAfterEvidenceNoBatchLanded(t *testing.T) {
	c := assert.NewAborting(t)
	var posts, foreignCalls atomic.Int32
	var blockList, corrected atomic.Bool
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { foreignCalls.Add(1); w.WriteHeader(500) }))
	defer foreign.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			posts.Add(1)
		}
		if (r.Method == http.MethodPost && !corrected.Load()) || (r.Method == http.MethodGet && blockList.Load()) {
			w.Header().Set("Location", foreign.URL+"/synthetic-private-location")
			w.WriteHeader(307)
			return
		}
		if r.Method == http.MethodPost {
			_, _ = io.WriteString(w, `{"id":"accepted-after-correction","status":"in_progress"}`)
			return
		}
		if corrected.Load() && strings.HasSuffix(r.URL.Path, "/accepted-after-correction") {
			_, _ = io.WriteString(w, `{"id":"accepted-after-correction","status":"completed","results":[{"custom_id":"job-test","response":{"status_code":200,"body":{"type":"message"}}}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":[],"has_more":false}`)
	}))
	defer origin.Close()
	now := time.Unix(1700000000, 0)
	clock := func() time.Time { return now }
	store := NewMemStoreWithClock(clock)
	var logs bytes.Buffer
	b := New(store, NewOpenRouter(origin.URL, centralKeyFunc("synthetic-key"), nil), Options{Now: clock, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	ctx := t.Context()
	_, err := store.Insert(ctx, Row{CustomID: "job-test", Model: "test-model", Key: CentralKey, State: StateQueued, Request: json.RawMessage(`{"prompt":"synthetic-prompt"}`)})
	c.NoError(err)
	check := func(state State, postCount int32) {
		t.Helper()
		row, ok, err := store.Live(ctx, "job-test")
		c.NoError(err)
		c.True(ok)
		c.Eq(state, row.State)
		c.Eq("", row.Error)
		c.Eq(postCount, posts.Load())
		c.Eq(int32(0), foreignCalls.Load())
	}
	b.flushQueued(ctx)
	b.recoverSubmitting(ctx)
	b.flushQueued(ctx)
	check(StateSubmitting, 1) // an empty list alone is not yet proof
	now = now.Add(submitGraceWindow + time.Second)
	blockList.Store(true)
	for range 4 {
		b.recoverSubmitting(ctx)
		b.flushQueued(ctx)
	}
	check(StateSubmitting, 1) // failed listing makes no disposition even after grace
	blockList.Store(false)
	b.recoverSubmitting(ctx)
	check(StateQueued, 1) // only the successful empty list now proves no batch exists
	b.flushQueued(ctx)
	check(StateSubmitting, 2) // provider still redirects
	b.recoverSubmitting(ctx)
	b.flushQueued(ctx)
	check(StateSubmitting, 2) // the new attempt has its own grace window
	c.Eq(2, strings.Count(logs.String(), "batch submit redirect blocked"))
	c.Eq(1, strings.Count(logs.String(), "batch reconciliation listing redirect blocked"), "repeated failed sweeps warn once")
	for _, marker := range []string{origin.URL, foreign.URL, "synthetic-private-location", "synthetic-prompt", "synthetic-key", "job-test"} {
		c.NotStrContains(logs.String(), marker)
	}
	corrected.Store(true)
	now = now.Add(submitGraceWindow + time.Second)
	b.recoverSubmitting(ctx)
	check(StateQueued, 2)
	b.flushQueued(ctx)
	check(StateSubmitted, 3)
	b.pollSubmitted(ctx)
	check(StateCompleted, 3)
}
