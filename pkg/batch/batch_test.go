// SPDX-License-Identifier: Apache-2.0

package batch_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batch "go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/batch/batchtest"
	"go.graveland.dev/rafiki/pkg/msg"

	"github.com/multigres/testkit/assert"
)

// This file is the EXTERNAL test package (batch_test) because it runs the
// batchtest conformance suite against the in-memory store: batchtest imports
// pkg/batch, so an in-package test file importing it would be an import
// cycle. Everything the tests need is on the exported surface; the fake
// store's clock is injected through batch.NewMemStoreWithClock.

// fakeClock is the injected clock shared by the batcher and the store, so the
// recovery sweep's window math lines up with the row timestamps it reads.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

// submitRecord is one captured POST /v1/batches. batchID is the id the fake
// server answered with ("" when the response carried no batch, e.g. an error
// status) — the request body cannot contain it.
type submitRecord struct {
	endpoint string
	model    string
	auth     string
	requests []batch.BatchRequest
	raw      []byte
	batchID  string
}

// harness wires a Batcher to an in-memory store and a fake OpenRouter server.
// Endpoints answer with sane defaults (submit → fresh in_progress batch,
// GET → the same batch still in_progress, list → empty) and tests override
// behavior per case; every field access is guarded, because handlers run on
// the server's goroutines.
type harness struct {
	t      *testing.T
	clock  *fakeClock
	ms     *batch.MemStore
	srv    *httptest.Server
	api    *batch.OpenRouter
	b      *batch.Batcher
	ctx    context.Context
	cancel context.CancelFunc

	mu          sync.Mutex
	submits     []submitRecord
	gets        []string
	getAuths    []string
	listAuths   []string
	lists       int
	nextBatchID int
	keys        map[batch.KeyRef]string
	keyErrs     map[batch.KeyRef]error

	submitFn func(raw []byte) (int, string)
	getFn    func(id string) (int, string)
	listFn   func(auth string) (int, string)
	postHook func(raw []byte)
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{t: t, clock: newFakeClock(), keys: make(map[batch.KeyRef]string), keyErrs: make(map[batch.KeyRef]error)}
	h.ms = batch.NewMemStoreWithClock(h.clock.Now)
	h.srv = httptest.NewServer(http.HandlerFunc(h.serve))
	t.Cleanup(h.srv.Close)
	h.api = batch.NewOpenRouter(h.srv.URL, h.resolveKey, h.srv.Client())
	h.ctx, h.cancel = context.WithCancel(context.Background())
	t.Cleanup(h.cancel)
	h.b = batch.New(h.ms, h.api, batch.Options{Window: 15 * time.Millisecond, Poll: 15 * time.Millisecond, Now: h.clock.Now})
	return h
}

func (h *harness) start() {
	h.t.Helper()
	go h.b.Start(h.ctx)
}

func (h *harness) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/batches":
		h.serveSubmit(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/batches":
		h.serveList(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/batches/"):
		h.serveGet(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *harness) serveSubmit(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	auth := r.Header.Get("Authorization")
	h.mu.Lock()
	if h.postHook != nil {
		h.postHook(raw)
	}
	fn := h.submitFn
	h.mu.Unlock()

	status, body := http.StatusOK, ""
	switch {
	case fn != nil:
		status, body = fn(raw)
	default:
		h.mu.Lock()
		h.nextBatchID++
		body = h.batchBodyLocked(fmt.Sprintf("batch-%d", h.nextBatchID), "in_progress")
		h.mu.Unlock()
	}

	h.mu.Lock()
	var parsed struct {
		Endpoint string               `json:"endpoint"`
		Model    string               `json:"model"`
		Requests []batch.BatchRequest `json:"requests"`
	}
	_ = json.Unmarshal(raw, &parsed)
	var respID struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal([]byte(body), &respID)
	h.submits = append(h.submits, submitRecord{
		endpoint: parsed.Endpoint,
		model:    parsed.Model,
		auth:     auth,
		requests: parsed.Requests,
		raw:      raw,
		batchID:  respID.ID,
	})
	h.mu.Unlock()

	w.WriteHeader(status)
	if body != "" {
		_, _ = io.WriteString(w, body)
	}
}

func (h *harness) serveGet(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/batches/")
	h.mu.Lock()
	h.gets = append(h.gets, id)
	h.getAuths = append(h.getAuths, r.Header.Get("Authorization"))
	fn := h.getFn
	h.mu.Unlock()

	status, body := http.StatusOK, ""
	switch {
	case fn != nil:
		status, body = fn(id)
	default:
		h.mu.Lock()
		body = h.batchBodyLocked(id, "in_progress")
		h.mu.Unlock()
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func (h *harness) serveList(w http.ResponseWriter, r *http.Request) {
	auth := r.Header.Get("Authorization")
	h.mu.Lock()
	h.lists++
	h.listAuths = append(h.listAuths, auth)
	fn := h.listFn
	h.mu.Unlock()

	status, body := http.StatusOK, `{"data":[],"has_more":false}`
	if fn != nil {
		status, body = fn(auth)
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// batchBodyLocked renders a batch object; callers hold h.mu.
func (h *harness) batchBodyLocked(id, status string) string {
	b, err := json.Marshal(batch.Batch{ID: id, Status: status, CreatedAt: h.clock.Now().Unix()})
	if err != nil {
		return `{"id":"` + id + `","status":"` + status + `"}`
	}
	return string(b)
}

func (h *harness) setSubmit(fn func(raw []byte) (int, string)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.submitFn = fn
}

func (h *harness) setGet(fn func(id string) (int, string)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.getFn = fn
}

func (h *harness) setListFn(fn func(auth string) (int, string)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.listFn = fn
}

// resolveKey is the harness KeyFunc: a configured entry wins (a key error
// before a value), the central key defaults to "sk-test", and any other ref
// is refused.
func (h *harness) resolveKey(_ context.Context, ref batch.KeyRef) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err, ok := h.keyErrs[ref]; ok {
		return "", err
	}
	if key, ok := h.keys[ref]; ok {
		return key, nil
	}
	if ref == batch.CentralKey {
		return "sk-test", nil
	}
	return "", fmt.Errorf("no API key named %q", ref.Name)
}

func (h *harness) setKey(ref batch.KeyRef, key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.keys[ref] = key
	delete(h.keyErrs, ref)
}

func (h *harness) setKeyError(ref batch.KeyRef, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.keyErrs[ref] = err
}

func (h *harness) getAuthsSnapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.getAuths...)
}

func (h *harness) listAuthsSnapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.listAuths...)
}

// setListJSON makes the listing return exactly these batches, one page.
func (h *harness) setListJSON(batches []batch.Batch) {
	payload, err := json.Marshal(batch.BatchList{Data: batches})
	if err != nil {
		h.t.Fatalf("marshal list: %v", err)
	}
	h.setListFn(func(string) (int, string) { return http.StatusOK, string(payload) })
}

func (h *harness) setBatchJSON(id string, b batch.Batch) {
	payload, err := json.Marshal(b)
	if err != nil {
		h.t.Fatalf("marshal batch: %v", err)
	}
	h.setGet(func(got string) (int, string) {
		if got == id {
			return http.StatusOK, string(payload)
		}
		return http.StatusNotFound, "no such batch"
	})
}

// nextSubmitBody allocates a fresh batch id and returns its in_progress body.
func (h *harness) nextSubmitBody() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.nextBatchID++
	return h.batchBodyLocked(fmt.Sprintf("batch-%d", h.nextBatchID), "in_progress")
}

func (h *harness) completeBatch(id string, results ...batch.BatchResult) {
	h.setBatchJSON(id, batch.Batch{ID: id, Status: "completed", CreatedAt: h.clock.Now().Unix(), Results: results})
}

func (h *harness) failBatch(id, status, msg string) {
	h.setBatchJSON(id, batch.Batch{ID: id, Status: status, CreatedAt: h.clock.Now().Unix(), Error: &batch.APIError{Message: msg}})
}

func (h *harness) submitCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.submits)
}

func (h *harness) submitsSnapshot() []submitRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]submitRecord(nil), h.submits...)
}

func (h *harness) listCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lists
}

type parkRes struct {
	body json.RawMessage
	err  error
}

func (h *harness) park(customID, model string) <-chan parkRes {
	return h.parkBody(customID, model, testBody(model))
}

func (h *harness) parkBody(customID, model string, body json.RawMessage) <-chan parkRes {
	return h.parkCtx(h.ctx, customID, model, body)
}

func (h *harness) parkCtx(ctx context.Context, customID, model string, body json.RawMessage) <-chan parkRes {
	return h.parkKeyCtx(ctx, batch.CentralKey, customID, model, body)
}

func (h *harness) parkKey(key batch.KeyRef, customID, model string) <-chan parkRes {
	return h.parkKeyCtx(h.ctx, key, customID, model, testBody(model))
}

func (h *harness) parkKeyCtx(ctx context.Context, key batch.KeyRef, customID, model string, body json.RawMessage) <-chan parkRes {
	ch := make(chan parkRes, 1)
	go func() {
		raw, err := h.b.ParkFor(ctx, key, customID, model, body, nil)
		ch <- parkRes{body: raw, err: err}
	}()
	return ch
}

func (h *harness) await(t *testing.T, ch <-chan parkRes, d time.Duration) parkRes {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(d):
		t.Fatalf("park did not return within %v", d)
		return parkRes{}
	}
}

// waitSubmits blocks until at least n submits are recorded, then returns the
// snapshot. All parks under test insert their rows BEFORE h.start, so every
// window tick sees the full group.
func (h *harness) waitSubmits(t *testing.T, n int, d time.Duration) []submitRecord {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if h.submitCount() >= n {
			return h.submitsSnapshot()
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("only %d submits within %v, want %d", h.submitCount(), d, n)
	return nil
}

func (h *harness) waitInState(t *testing.T, st batch.State, n int, d time.Duration) []batch.Row {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		rows, err := h.ms.InState(context.Background(), st)
		if err == nil && len(rows) >= n {
			return rows
		}
		time.Sleep(2 * time.Millisecond)
	}
	rows, _ := h.ms.InState(context.Background(), st)
	t.Fatalf("only %d rows in state %q within %v", len(rows), st, d)
	return nil
}

// seedSubmitting inserts a row already in batch.StateSubmitting, as if the previous
// process died between MarkSubmitting and MarkSubmitted.
func (h *harness) seedSubmitting(t *testing.T, customID, model string) batch.Row {
	t.Helper()
	return h.seedSubmittingKey(t, batch.CentralKey, customID, model)
}

// seedSubmittingKey inserts a row already in batch.StateSubmitting billed to key.
func (h *harness) seedSubmittingKey(t *testing.T, key batch.KeyRef, customID, model string) batch.Row {
	t.Helper()
	c := assert.NewAborting(t)
	row, err := h.ms.Insert(context.Background(), batch.Row{
		CustomID:  customID,
		Model:     model,
		Key:       key,
		State:     batch.StateQueued,
		Request:   json.RawMessage(`{"max_tokens":32}`),
		CreatedAt: h.clock.Now(),
		UpdatedAt: h.clock.Now(),
	})
	c.NoError(err, "seed Insert")
	c.NoError(h.ms.MarkSubmitting(context.Background(), []int64{row.ID}), "seed MarkSubmitting")
	return row
}

// seedSubmitted continues the seeding to batch.StateSubmitted with a batch id.
func (h *harness) seedSubmitted(t *testing.T, customID, model, batchID string) batch.Row {
	t.Helper()
	return h.seedSubmittedKey(t, batch.CentralKey, customID, model, batchID)
}

// seedSubmittedKey continues the seeding to batch.StateSubmitted billed to key.
func (h *harness) seedSubmittedKey(t *testing.T, key batch.KeyRef, customID, model, batchID string) batch.Row {
	t.Helper()
	row := h.seedSubmittingKey(t, key, customID, model)
	assert.NewAborting(t).NoError(h.ms.MarkSubmitted(context.Background(), []int64{row.ID}, batchID), "seed MarkSubmitted")
	return row
}

// testBody is the per-call body a caller hands Park: an already-encoded
// Messages-API request for model.
func testBody(model string) json.RawMessage {
	return json.RawMessage(`{"model":"` + model + `","max_tokens":32,` +
		`"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}`)
}

// testBodyWithExtras is testBody carrying the keys the batch envelope owns
// elsewhere (stream, provider) and one extra it does NOT own ("reasoning"):
// requestJSON must strip the first three and keep the rest.
func testBodyWithExtras(model string) json.RawMessage {
	return json.RawMessage(`{"model":"` + model + `","max_tokens":32,"stream":false,` +
		`"provider":{"order":["vendor"]},"reasoning":{"effort":"high"},` +
		`"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}`)
}

// parkID reads a parked result's message id, "" for an absent or id-less body.
func parkID(t *testing.T, body json.RawMessage) string {
	t.Helper()
	if len(body) == 0 {
		return ""
	}
	var m struct {
		ID string `json:"id"`
	}
	assert.NewAborting(t).NoError(json.Unmarshal(body, &m), "decode parked response")
	return m.ID
}

// msgBody is a minimal Messages-API response body for message id.
func msgBody(id string) json.RawMessage {
	return json.RawMessage(`{"id":"` + id + `","type":"message","role":"assistant","model":"vendor/m",` +
		`"content":[{"type":"text","text":"hi from ` + id + `"}],"stop_reason":"end_turn",` +
		`"stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1}}`)
}

func TestMemStoreConformance(t *testing.T) {
	batchtest.Run(t, func(t *testing.T) batch.Store { return batch.NewMemStore() })
}

func TestBatchCoalescesPerModel(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const (
		modelA = "vendor/a:batch"
		modelB = "vendor/b:batch"
	)
	_ = h.park("conv-1", modelA)
	_ = h.park("conv-2", modelA)
	_ = h.park("conv-3", modelB)
	// All three rows must be queued before the loop starts, so the first
	// window coalesces them.
	h.waitInState(t, batch.StateQueued, 3, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 2, 5*time.Second)
	c.Require().Len(submits, 2, "submits = %d, want 2 (one per model)", len(submits))
	perModel := map[string]int{}
	for _, s := range submits {
		c.Eq("/v1/messages", s.endpoint, "submit endpoint")
		perModel[s.model] += len(s.requests)
	}
	c.Require().False(perModel[modelA] != 2 || perModel[modelB] != 1, "requests per model = %v, want %s:2 %s:1", perModel, modelA, modelB)
}

func TestBatchSubmittingBeforePost(t *testing.T) {
	h := newHarness(t)
	ids := []string{"conv-1", "conv-2"}
	for _, id := range ids {
		_ = h.park(id, "vendor/m:batch")
	}
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.mu.Lock()
	h.postHook = func(raw []byte) {
		var parsed struct {
			Requests []batch.BatchRequest `json:"requests"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			t.Errorf("post hook: %v", err)
			return
		}
		for _, req := range parsed.Requests {
			row, ok, err := h.ms.Live(context.Background(), req.CustomID)
			if err != nil || !ok {
				t.Errorf("live(%s): ok=%v err=%v", req.CustomID, ok, err)
				continue
			}
			assert.NewCollecting(t).Eq(batch.StateSubmitting, row.State, "row %s state = %q at POST time, want submitting", req.CustomID, row.State)
		}
	}
	h.mu.Unlock()
	h.start()
	h.waitSubmits(t, 1, 5*time.Second)
}

func TestBatchBodyShape(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	_ = h.parkBody("conv-1", model, testBodyWithExtras(model))
	h.waitInState(t, batch.StateQueued, 1, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	var body struct {
		Endpoint string `json:"endpoint"`
		Model    string `json:"model"`
		Requests []struct {
			CustomID string          `json:"custom_id"`
			Body     json.RawMessage `json:"body"`
		} `json:"requests"`
	}
	c.Require().NoError(json.Unmarshal(submits[0].raw, &body), "decode submit body")
	c.Eq("/v1/messages", body.Endpoint, "endpoint")
	c.Eq(model, body.Model, "batch model")
	c.Require().False(len(body.Requests) != 1 || body.Requests[0].CustomID != "conv-1", "requests = %+v", body.Requests)
	var callBody map[string]any
	c.Require().NoError(json.Unmarshal(body.Requests[0].Body, &callBody), "decode call body")
	for _, banned := range []string{"model", "stream", "provider"} {
		_, ok := callBody[banned]
		c.False(ok, "call body contains %q", banned)
	}
	for _, kept := range []string{"max_tokens", "messages", "reasoning"} {
		_, ok := callBody[kept]
		c.True(ok, "call body lost %q", kept)
	}
}

func TestBatchResultsOutOfOrder(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	ch1 := h.park("conv-1", "vendor/m:batch")
	ch2 := h.park("conv-2", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	batchID := submits[0].batchID
	// Results arrive reversed: conv-2 first.
	h.completeBatch(batchID,
		batch.BatchResult{CustomID: "conv-2", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_2")}},
		batch.BatchResult{CustomID: "conv-1", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_1")}},
	)
	res1 := h.await(t, ch1, 5*time.Second)
	res2 := h.await(t, ch2, 5*time.Second)
	c.False(res1.err != nil || parkID(t, res1.body) != "msg_1", "conv-1: body=%s err=%v", res1.body, res1.err)
	c.False(res2.err != nil || parkID(t, res2.body) != "msg_2", "conv-2: body=%s err=%v", res2.body, res2.err)
}

func TestBatchWholeBatchFailureFansOut(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	ch1 := h.park("conv-1", "vendor/m:batch")
	ch2 := h.park("conv-2", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	h.failBatch(submits[0].batchID, "failed", "upstream exploded")
	for i, ch := range []<-chan parkRes{ch1, ch2} {
		res := h.await(t, ch, 5*time.Second)
		var be *batch.Error
		c.Require().True(errors.As(res.err, &be), "waiter %d: err %v (%T) is not *batch.Error", i, res.err, res.err)
		c.StrContains(res.err.Error(), "upstream exploded", "waiter %d: error = %q, want the batch error message", i, res.err.Error())
	}
}

func TestBatchPerRequestErrorIsolated(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	ch1 := h.park("conv-1", "vendor/m:batch")
	ch2 := h.park("conv-2", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	h.completeBatch(submits[0].batchID,
		batch.BatchResult{CustomID: "conv-1", Error: &batch.APIError{Message: "quota exceeded"}},
		batch.BatchResult{CustomID: "conv-2", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_2")}},
	)
	res1 := h.await(t, ch1, 5*time.Second)
	res2 := h.await(t, ch2, 5*time.Second)
	var be *batch.Error
	c.False(!errors.As(res1.err, &be) || !strings.Contains(res1.err.Error(), "quota exceeded"), "conv-1: err = %v, want *batch.Error with the item's error", res1.err)
	c.False(res2.err != nil || parkID(t, res2.body) != "msg_2", "conv-2: body=%s err=%v, want the successful result", res2.body, res2.err)
}

func TestBatchAdoptSubmitted(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	h.seedSubmitted(t, "conv-1", "vendor/m:batch", "batch-9")
	h.completeBatch("batch-9",
		batch.BatchResult{CustomID: "conv-1", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_9")}},
	)
	ch := h.park("conv-1", "vendor/m:batch")
	h.start()
	res := h.await(t, ch, 5*time.Second)
	c.Require().False(res.err != nil || parkID(t, res.body) != "msg_9", "park: body=%s err=%v", res.body, res.err)
	c.Eq(0, h.submitCount(), "submits")
}

func TestBatchAdoptCompleted(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	row := h.seedSubmitted(t, "conv-1", "vendor/m:batch", "batch-9")
	c.Require().NoError(h.ms.Complete(context.Background(), row.ID, msgBody("msg_9")), "seed Complete")
	h.start()
	body, err := h.b.Park(h.ctx, "conv-1", "vendor/m:batch", testBody("vendor/m:batch"), nil)
	c.Require().NoError(err, "Park")
	c.Eq("msg_9", parkID(t, body), "Park returned %s, want the stored message", body)
	c.Eq(0, h.submitCount(), "submits")
}

func TestBatchFailedRowRetries(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	row, err := h.ms.Insert(context.Background(), batch.Row{
		CustomID:  "conv-1",
		Model:     "vendor/m:batch",
		Key:       batch.CentralKey,
		State:     batch.StateQueued,
		Request:   json.RawMessage(`{"max_tokens":32}`),
		CreatedAt: h.clock.Now(),
		UpdatedAt: h.clock.Now(),
	})
	c.Require().NoError(err, "seed Insert")
	c.Require().NoError(h.ms.MarkSubmitting(context.Background(), []int64{row.ID}), "seed MarkSubmitting")
	c.Require().NoError(h.ms.Fail(context.Background(), row.ID, "boom"), "seed Fail")
	ch := h.park("conv-1", "vendor/m:batch")
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	c.Eq(1, h.submitCount(), "submits")
	h.waitInState(t, batch.StateSubmitted, 1, 5*time.Second)
	failed, _ := h.ms.InState(context.Background(), batch.StateFailed)
	c.Empty(failed, "InState(failed)")
	submitted, _ := h.ms.InState(context.Background(), batch.StateSubmitted)
	c.False(len(submitted) != 1 || submitted[0].CustomID != "conv-1" || submitted[0].ID == row.ID, "InState(submitted) = %+v, want one fresh row for conv-1", submitted)
	h.completeBatch(submits[0].batchID,
		batch.BatchResult{CustomID: "conv-1", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_new")}},
	)
	res := h.await(t, ch, 5*time.Second)
	c.False(res.err != nil || parkID(t, res.body) != "msg_new", "park: body=%s err=%v", res.body, res.err)
}

func TestBatchRecoverySubmittingMatched(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	h.seedSubmitting(t, "conv-1", "vendor/m:batch")
	h.setListJSON([]batch.Batch{{
		ID:        "batch-7",
		Status:    "completed",
		CreatedAt: h.clock.Now().Unix(),
		Results: []batch.BatchResult{{
			CustomID: "conv-1",
			Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_7")},
		}},
	}})
	h.clock.Advance(10 * time.Second)
	ch := h.park("conv-1", "vendor/m:batch")
	h.start()
	res := h.await(t, ch, 5*time.Second)
	c.Require().False(res.err != nil || parkID(t, res.body) != "msg_7", "park: body=%s err=%v", res.body, res.err)
	rows, _ := h.ms.InState(context.Background(), batch.StateCompleted)
	c.False(len(rows) != 1 || rows[0].ProviderBatchID != "batch-7", "InState(completed) = %+v, want the row adopted onto batch-7", rows)
	c.Eq(0, h.submitCount(), "submits")
}

func TestBatchRecoverySubmittingNeverLanded(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	h.seedSubmitting(t, "conv-1", "vendor/m:batch")
	// Past the grace window with an empty listing: the POST never landed.
	h.clock.Advance(400 * time.Second)
	_ = h.park("conv-1", "vendor/m:batch")
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	rows := h.waitInState(t, batch.StateSubmitted, 1, 5*time.Second)
	c.False(len(rows) != 1 || rows[0].ProviderBatchID != submits[0].batchID, "InState(submitted) = %+v, want the requeued row submitted once", rows)
	// One POST only: the requeue must not have resubmitted a phantom batch.
	time.Sleep(60 * time.Millisecond)
	c.Eq(1, h.submitCount(), "submits")
}

func TestBatchRecoverySubmittingWaitsOnNonTerminal(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	h.seedSubmitting(t, "conv-1", "vendor/m:batch")
	h.setListJSON([]batch.Batch{{
		ID:        "batch-3",
		Status:    "in_progress",
		CreatedAt: h.clock.Now().Unix(),
		Results: []batch.BatchResult{{
			CustomID: "conv-1",
			Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_3")},
		}},
	}})
	h.clock.Advance(10 * time.Second)
	_ = h.park("conv-1", "vendor/m:batch")
	h.start()
	time.Sleep(80 * time.Millisecond) // several poll+recovery cycles
	rows, _ := h.ms.InState(context.Background(), batch.StateSubmitting)
	c.False(len(rows) != 1 || rows[0].CustomID != "conv-1", "InState(submitting) = %+v, want the row still waiting", rows)
	c.GreaterOrEqual(1, h.listCount(), "list calls")
	c.Eq(0, h.submitCount(), "submits")
}

func TestBatchPost429Requeues(t *testing.T) {
	h := newHarness(t)
	_ = h.park("conv-1", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 1, 5*time.Second)
	var calls atomic.Int32
	h.setSubmit(func(raw []byte) (int, string) {
		if calls.Add(1) == 1 {
			return http.StatusTooManyRequests, "rate limited"
		}
		return http.StatusOK, h.nextSubmitBody()
	})
	h.start()
	submits := h.waitSubmits(t, 2, 5*time.Second)
	rows := h.waitInState(t, batch.StateSubmitted, 1, 5*time.Second)
	assert.NewCollecting(t).False(len(rows) != 1 || rows[0].ProviderBatchID != submits[1].batchID, "InState(submitted) = %+v, want the row on the second POST's batch", rows)
}

func TestBatchPost4xxFailsRows(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	ch1 := h.park("conv-1", "vendor/m:batch")
	ch2 := h.park("conv-2", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.setSubmit(func(raw []byte) (int, string) {
		return http.StatusUnprocessableEntity, `{"error":{"message":"bad custom_id"}}`
	})
	h.start()
	res1 := h.await(t, ch1, 5*time.Second)
	res2 := h.await(t, ch2, 5*time.Second)
	for i, res := range []parkRes{res1, res2} {
		var be *batch.Error
		c.False(!errors.As(res.err, &be) || !strings.Contains(res.err.Error(), "bad custom_id"), "waiter %d: err = %v, want *batch.Error with the response body text", i, res.err)
	}
	time.Sleep(60 * time.Millisecond)
	c.Eq(1, h.submitCount(), "submits")
	failed, _ := h.ms.InState(context.Background(), batch.StateFailed)
	c.Len(failed, 2, "InState(failed)")
}

func TestBatchPost5xxLeavesSubmitting(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	_ = h.park("conv-1", "vendor/m:batch")
	_ = h.park("conv-2", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.setSubmit(func(raw []byte) (int, string) {
		return http.StatusInternalServerError, "boom"
	})
	h.start()
	h.waitSubmits(t, 1, 5*time.Second)
	time.Sleep(60 * time.Millisecond) // several windows
	c.Eq(1, h.submitCount(), "submits")
	rows, _ := h.ms.InState(context.Background(), batch.StateSubmitting)
	c.Len(rows, 2, "InState(submitting)")
}

func TestBatchCtxCancelKeepsRow(t *testing.T) {
	c := assert.NewAborting(t)
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := h.parkCtx(ctx, "conv-1", "vendor/m:batch", testBody("vendor/m:batch"))
	h.waitInState(t, batch.StateQueued, 1, 5*time.Second)
	cancel()
	res := h.await(t, ch, 5*time.Second)
	c.ErrorIs(res.err, context.Canceled, "Park err")
	rows, _ := h.ms.InState(context.Background(), batch.StateQueued)
	c.False(len(rows) != 1 || rows[0].CustomID != "conv-1", "InState(queued) = %+v, want the row kept for a resumed child", rows)
}

func TestBatchErrorIsPlain(t *testing.T) {
	c := assert.NewAborting(t)
	h := newHarness(t)
	ch := h.park("conv-1", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 1, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	h.failBatch(submits[0].batchID, "failed", "upstream exploded")
	res := h.await(t, ch, 5*time.Second)
	var be *batch.Error
	c.True(errors.As(res.err, &be), "delivered error %v (%T) does not satisfy errors.As(*batch.Error)", res.err, res.err)
	var ae *msg.APIError
	c.False(errors.As(res.err, &ae), "delivered error masquerades as *msg.APIError (agentloop would retry it): %v", res.err)
	c.False(errors.Is(res.err, context.DeadlineExceeded) || errors.Is(res.err, context.Canceled), "delivered error wraps a context error: %v", res.err)
}

func TestBatchParkRejectsInvalidCustomID(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	invalid := []string{
		"",                      // empty
		"conv:1",                // ":" — the separator the constraint forbids
		"conv id",               // space
		"conv/1",                // slash
		"conv.1",                // dot
		"héllo",                 // non-ASCII
		strings.Repeat("a", 65), // too long
	}
	for _, id := range invalid {
		// Park returns before any store interaction, so the call is
		// synchronous and must fail fast with a plain *batch.Error.
		body, err := h.b.Park(h.ctx, id, "vendor/m:batch", testBody("vendor/m:batch"), nil)
		c.Require().Error(err, "Park(%q): expected a rejection, got body=%s", id, body)
		var be *batch.Error
		c.True(errors.As(err, &be), "Park(%q): err %v (%T) is not *batch.Error", id, err, err)
		c.StrContains(err.Error(), "custom_id", "Park(%q): err = %q, want it to name custom_id", id, err.Error())
		c.Nil(body, "Park(%q): returned a body with the error", id)
	}
	// Nothing durable, nothing sent.
	for _, st := range []batch.State{
		batch.StateQueued, batch.StateSubmitting, batch.StateSubmitted,
		batch.StateCompleted, batch.StateFailed,
	} {
		rows, _ := h.ms.InState(context.Background(), st)
		c.Empty(rows, "InState(%q) = %+v, want none for rejected ids", st, rows)
	}
	c.Eq(0, h.submitCount(), "submits")
	c.Eq(0, h.listCount(), "list calls")
	// Boundary: exactly 64 valid characters IS accepted and lands a row.
	_ = h.park(strings.Repeat("a", 64), "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 1, 5*time.Second)
}

func TestBatchContradictoryResultFails(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	ch1 := h.park("conv-1", "vendor/m:batch")
	ch2 := h.park("conv-2", "vendor/m:batch")
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	// conv-1's result item contradicts itself: a non-null error beside a
	// 200 response with a body. The error is the provider's last word: the
	// call fails, and the 200 body must not be stored as a success.
	h.completeBatch(submits[0].batchID,
		batch.BatchResult{
			CustomID: "conv-1",
			Error:    &batch.APIError{Message: "upstream said error"},
			Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_1")},
		},
		batch.BatchResult{
			CustomID: "conv-2",
			Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_2")},
		},
	)
	res1 := h.await(t, ch1, 5*time.Second)
	res2 := h.await(t, ch2, 5*time.Second)
	var be *batch.Error
	c.False(!errors.As(res1.err, &be) || !strings.Contains(res1.err.Error(), "upstream said error"), "conv-1: err = %v, want *batch.Error with the item's error", res1.err)
	c.Nil(res1.body, "conv-1: completed despite the contradictory error item")
	c.False(res2.err != nil || parkID(t, res2.body) != "msg_2", "conv-2: body=%s err=%v, want the clean sibling unaffected", res2.body, res2.err)
	rows, _ := h.ms.InState(context.Background(), batch.StateFailed)
	c.False(len(rows) != 1 || rows[0].CustomID != "conv-1", "InState(failed) = %+v, want conv-1 failed", rows)
	completed, _ := h.ms.InState(context.Background(), batch.StateCompleted)
	c.False(len(completed) != 1 || completed[0].CustomID != "conv-2", "InState(completed) = %+v, want conv-2 completed", completed)
}

// TestBatchGroupsByModelAndProvider pins the flushQueued group key: the
// parked call's provider object (its only-list) is a function of the parking
// CLIENT, so rows parking the same model with DIFFERENT providers must
// submit as distinct batches — never one row's pin imposed on another's
// calls. Rows with the same model and no provider still coalesce into one
// batch.
func TestBatchGroupsByModelAndProvider(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"

	// Two distinct pins and one nil, all on the same model.
	for id, provider := range map[string]json.RawMessage{
		"conv-a": json.RawMessage(`{"only":["a-host"]}`),
		"conv-b": json.RawMessage(`{"only":["b-host"]}`),
		"conv-c": nil,
		"conv-d": nil,
	} {
		row, err := h.ms.Insert(h.ctx, batch.Row{
			CustomID: id, Model: model, Key: batch.CentralKey, State: batch.StateQueued,
			Request: json.RawMessage(`{"max_tokens":16}`), Provider: provider,
			CreatedAt: h.clock.Now(), UpdatedAt: h.clock.Now(),
		})
		c.Require().NoError(err, "seed %s", id)
		_ = row
	}
	h.waitInState(t, batch.StateQueued, 4, 5*time.Second)
	h.start()

	// Three groups -> three submits. The custom_ids are invalid-free
	// ("conv-x" matches the charset), so nothing else splits them.
	submits := h.waitSubmits(t, 3, 5*time.Second)
	c.Require().Len(submits, 3, "submits, want 3 (one per distinct provider)")

	var withProvider, without []submitRecord
	var pins []string
	for _, s := range submits {
		var envelope struct {
			Model    string          `json:"model"`
			Provider json.RawMessage `json:"provider"`
		}
		c.Require().NoError(json.Unmarshal(s.raw, &envelope), "decode submit envelope")
		if len(envelope.Provider) == 0 {
			without = append(without, s)
			continue
		}
		var obj struct {
			Only []string `json:"only"`
		}
		c.Require().NoError(json.Unmarshal(envelope.Provider, &obj), "decode provider")
		pins = append(pins, strings.Join(obj.Only, ","))
		withProvider = append(withProvider, s)
	}
	c.Require().Len(withProvider, 2, "submits carrying a provider object")
	c.Require().Len(without, 1, "submits without a provider object")
	c.Eq(2, len(without[0].requests), "the nil-provider batch carries both unpinned rows")
	sort.Strings(pins)
	c.EqDiff([]string{"a-host", "b-host"}, pins, "each pinned row submitted with its OWN only-list")
}

// TestBatchGroupsByKey pins the flushQueued group key: two parked calls for
// one model billed to different keys submit as two batches, each carrying its
// own key's Authorization header and only its own call.
func TestBatchGroupsByKey(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	keyA := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	keyB := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "work"}
	h.setKey(keyA, "sk-a")
	h.setKey(keyB, "sk-b")
	_ = h.parkKey(keyA, "conv-a", model)
	_ = h.parkKey(keyB, "conv-b", model)
	h.waitInState(t, batch.StateQueued, 2, 5*time.Second)
	h.start()
	submits := h.waitSubmits(t, 2, 5*time.Second)
	c.Require().Len(submits, 2, "submits, want one per key")
	got := map[string][]string{}
	for _, s := range submits {
		for _, req := range s.requests {
			got[s.auth] = append(got[s.auth], req.CustomID)
		}
	}
	c.EqDiff([]string{"conv-a"}, got["Bearer sk-a"], "key A's batch")
	c.EqDiff([]string{"conv-b"}, got["Bearer sk-b"], "key B's batch")
}

// TestBatchRecoverySubmittingUsesEachRowsKey pins that recovery lists once
// per distinct key among submitting rows with that key, however many rows
// share the key, and matches only that key's rows: key A's listing carries
// conv-b's custom_id in its results, which must not complete key B's row.
func TestBatchRecoverySubmittingUsesEachRowsKey(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	keyA := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	keyB := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "work"}
	h.setKey(keyA, "sk-a")
	h.setKey(keyB, "sk-b")
	h.seedSubmittingKey(t, keyA, "conv-a", model)
	h.seedSubmittingKey(t, keyA, "conv-a2", model)
	h.seedSubmittingKey(t, keyB, "conv-b", model)
	created := h.clock.Now().Unix()
	aList, err := json.Marshal(batch.BatchList{Data: []batch.Batch{{
		ID:        "batch-a",
		Status:    "completed",
		CreatedAt: created,
		Results: []batch.BatchResult{
			{CustomID: "conv-a", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_a")}},
			{CustomID: "conv-a2", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_a2")}},
			{CustomID: "conv-b", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_b_from_a")}},
		},
	}}})
	c.Require().NoError(err, "marshal list A")
	bList, err := json.Marshal(batch.BatchList{Data: []batch.Batch{{
		ID:        "batch-b",
		Status:    "completed",
		CreatedAt: created,
		Results: []batch.BatchResult{
			{CustomID: "conv-b", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_b")}},
		},
	}}})
	c.Require().NoError(err, "marshal list B")
	h.setListFn(func(auth string) (int, string) {
		switch auth {
		case "Bearer sk-a":
			return http.StatusOK, string(aList)
		case "Bearer sk-b":
			return http.StatusOK, string(bList)
		}
		return http.StatusOK, `{"data":[],"has_more":false}`
	})
	h.clock.Advance(10 * time.Second)
	// Window and Poll are an hour: only Start's initial recovery sweep runs.
	b := batch.New(h.ms, h.api, batch.Options{Window: time.Hour, Poll: time.Hour, Now: h.clock.Now, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	go b.Start(ctx)

	want := map[string]string{
		"conv-a":  "batch-a",
		"conv-a2": "batch-a",
		"conv-b":  "batch-b",
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		allDone := true
		for id, batchID := range want {
			row, ok, err := h.ms.Live(h.ctx, id)
			c.Require().NoError(err, "Live %s", id)
			if !ok || row.State != batch.StateCompleted || row.ProviderBatchID != batchID {
				allDone = false
			}
		}
		if allDone {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rows did not complete in the recovery sweep")
		}
		time.Sleep(2 * time.Millisecond)
	}
	// The sweep is finished only after the last key's list returns and its
	// row completes; now there can be no further List in this sweep.
	gotB, _, err := h.ms.Live(h.ctx, "conv-b")
	c.Require().NoError(err, "Live conv-b")
	c.NotStrContains(string(gotB.Response), "msg_b_from_a", "conv-b must take key B's result, not key A's batch")
	c.StrContains(string(gotB.Response), "msg_b", "conv-b response")
	auths := h.listAuthsSnapshot()
	sort.Strings(auths)
	c.EqDiff([]string{"Bearer sk-a", "Bearer sk-b"}, auths, "one listing per distinct key, even with two rows under key A")
}

// TestBatchDeletedKeyFailsQueuedKeepsSubmittedAndOthers pins the failure
// semantics of an unresolvable key: its queued row fails with the resolver's
// error text, its submitting and submitted rows stay in those states, and the
// other key's rows are still submitted and polled.
func TestBatchDeletedKeyFailsQueuedKeepsSubmittedAndOthers(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	keyA := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	keyB := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "work"}
	h.setKey(keyB, "sk-b")
	keyGone := errors.New(`key "work" is deleted`)
	h.setKeyError(keyA, keyGone)
	now := h.clock.Now()
	for _, row := range []batch.Row{
		{CustomID: "conv-qa", Model: model, Key: keyA, State: batch.StateQueued, Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now},
		{CustomID: "conv-qb", Model: model, Key: keyB, State: batch.StateQueued, Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now},
	} {
		_, err := h.ms.Insert(h.ctx, row)
		c.Require().NoError(err, "insert %s", row.CustomID)
	}
	h.seedSubmittedKey(t, keyA, "conv-sa", model, "batch-sa")
	h.seedSubmittedKey(t, keyB, "conv-sb", model, "batch-sb")
	h.seedSubmittingKey(t, keyA, "conv-ua", model)

	h.start()
	deadline := time.Now().Add(5 * time.Second)
	for {
		qa, ok1, err1 := h.ms.Live(h.ctx, "conv-qa")
		qb, ok2, err2 := h.ms.Live(h.ctx, "conv-qb")
		c.Require().False(err1 != nil || err2 != nil, "Live queued rows")
		if ok1 && ok2 && qa.State == batch.StateFailed && qb.State == batch.StateSubmitted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued rows did not settle: qa = %+v, qb = %+v", qa, qb)
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Let several poll sweeps observe the deleted key's rows and the live one.
	time.Sleep(80 * time.Millisecond)

	gotQA, ok, err := h.ms.Live(h.ctx, "conv-qa")
	c.Require().False(err != nil || !ok, "Live conv-qa: %v", err)
	c.Eq(batch.StateFailed, gotQA.State, "deleted key's queued row state")
	c.Eq(keyGone.Error(), gotQA.Error, "failed row error")
	gotQB, ok, err := h.ms.Live(h.ctx, "conv-qb")
	c.Require().False(err != nil || !ok, "Live conv-qb: %v", err)
	c.Eq(batch.StateSubmitted, gotQB.State, "the other key's queued row still submitted")
	submits := h.submitsSnapshot()
	c.Require().Len(submits, 1, "submits, only the resolvable key's group")
	c.Eq("Bearer sk-b", submits[0].auth, "submit header")

	gotUA, ok, err := h.ms.Live(h.ctx, "conv-ua")
	c.Require().False(err != nil || !ok, "Live conv-ua: %v", err)
	c.Eq(batch.StateSubmitting, gotUA.State, "deleted key's submitting row stays submitting")
	gotSA, ok, err := h.ms.Live(h.ctx, "conv-sa")
	c.Require().False(err != nil || !ok, "Live conv-sa: %v", err)
	c.Eq(batch.StateSubmitted, gotSA.State, "deleted key's submitted row stays submitted")
	gotSB, ok, err := h.ms.Live(h.ctx, "conv-sb")
	c.Require().False(err != nil || !ok, "Live conv-sb: %v", err)
	c.Eq(batch.StateSubmitted, gotSB.State, "the other key's submitted row still polled")
	gets := h.getAuthsSnapshot()
	c.Require().NotEmpty(gets, "poll requests")
	for _, auth := range gets {
		c.Eq("Bearer sk-b", auth, "poll used only the resolvable key's header")
	}
}

// TestBatchParkForRefusesZeroKeyRef pins that the zero KeyRef is refused
// before any row exists.
func TestBatchParkForRefusesZeroKeyRef(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	body, err := h.b.ParkFor(h.ctx, batch.KeyRef{}, "conv-1", "vendor/m:batch", testBody("vendor/m:batch"), nil)
	c.Require().Error(err, "ParkFor with zero KeyRef")
	var be *batch.Error
	c.True(errors.As(err, &be), "err %v (%T) is not *batch.Error", err, err)
	c.StrContains(err.Error(), "key", "err = %q, want it to name the key", err.Error())
	c.Nil(body, "body with the error")
	rows, err := h.ms.InState(h.ctx, batch.StateQueued)
	c.Require().NoError(err, "InState")
	c.Empty(rows, "no row persisted for a refused KeyRef")
}

// TestBatchParkForRekeysAQueuedRowFromAnotherKey pins that a queued row
// parked on a different key is re-keyed to the caller's key and submitted
// with that key's header.
func TestBatchParkForRekeysAQueuedRowFromAnotherKey(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	keyOld := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "old"}
	keyNew := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "new"}
	h.setKey(keyOld, "sk-old")
	h.setKey(keyNew, "sk-new")
	now := h.clock.Now()
	_, err := h.ms.Insert(h.ctx, batch.Row{
		CustomID: "conv-1", Model: model, Key: keyOld, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
	})
	c.Require().NoError(err, "seed Insert")

	ch := h.parkKey(keyNew, "conv-1", model)
	deadline := time.Now().Add(5 * time.Second)
	for {
		row, ok, err := h.ms.Live(h.ctx, "conv-1")
		c.Require().NoError(err, "Live")
		if ok && row.Key == keyNew {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("row was not re-keyed: key = %+v", row.Key)
		}
		time.Sleep(2 * time.Millisecond)
	}
	h.start()
	submits := h.waitSubmits(t, 1, 5*time.Second)
	c.Require().Len(submits, 1, "submits")
	c.Eq("Bearer sk-new", submits[0].auth, "submit uses the re-keyed row's key")
	h.completeBatch(submits[0].batchID,
		batch.BatchResult{CustomID: "conv-1", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_1")}},
	)
	res := h.await(t, ch, 5*time.Second)
	c.False(res.err != nil || parkID(t, res.body) != "msg_1", "park: body=%s err=%v", res.body, res.err)
}

// TestBatchParkForRejectsADifferentKeyOnAnInFlightRow pins that a submitting
// or submitted row parked on another key fails this caller naming the provider
// and the old key's name, leaves the row on its own key and submits nothing.
func TestBatchParkForRejectsADifferentKeyOnAnInFlightRow(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	keyOld := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "old"}
	keyNew := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "new"}
	h.setKey(keyOld, "sk-old")
	h.setKey(keyNew, "sk-new")
	h.seedSubmittingKey(t, keyOld, "conv-submitting", model)
	h.seedSubmittedKey(t, keyOld, "conv-submitted", model, "batch-a")
	wantState := map[string]batch.State{
		"conv-submitting": batch.StateSubmitting,
		"conv-submitted":  batch.StateSubmitted,
	}
	for id, want := range wantState {
		body, err := h.b.ParkFor(h.ctx, keyNew, id, model, testBody(model), nil)
		c.Require().Error(err, "ParkFor(%s) with a different key", id)
		c.Nil(body, "ParkFor(%s) returned a body with the error", id)
		var be *batch.Error
		c.True(errors.As(err, &be), "ParkFor(%s): err %v (%T) is not *batch.Error", id, err, err)
		c.StrContains(err.Error(), "openrouter", "ParkFor(%s) error", id)
		c.StrContains(err.Error(), `"old"`, "ParkFor(%s): error names the old key", id)
		c.NotStrContains(err.Error(), "sk-old", "ParkFor(%s) error leaks a key value", id)
		c.NotStrContains(err.Error(), "sk-new", "ParkFor(%s) error leaks a key value", id)
		got, ok, lerr := h.ms.Live(h.ctx, id)
		c.Require().NoError(lerr, "Live %s", id)
		c.Require().True(ok, "row %s", id)
		c.Eq(want, got.State, "row %s state", id)
		c.Eq(keyOld, got.Key, "row %s stays on its old key", id)
	}
	c.Empty(h.submitsSnapshot(), "submits")
}

// TestBatchUserKeyUpstreamRefusalNamesTheKey pins that a 401/402/403 submit on
// a user key fails the row naming the provider and the key's name, never the
// key's value.
func TestBatchUserKeyUpstreamRefusalNamesTheKey(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	key := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	h.setKey(key, "sk-user-secret")
	h.setSubmit(func([]byte) (int, string) {
		return http.StatusUnauthorized, `{"error":{"message":"invalid api key"}}`
	})
	ch := h.parkKey(key, "conv-1", model)
	h.waitInState(t, batch.StateQueued, 1, 5*time.Second)
	h.start()
	res := h.await(t, ch, 5*time.Second)
	c.Require().Error(res.err, "park error")
	var be *batch.Error
	c.Require().True(errors.As(res.err, &be), "err %v (%T) is not *batch.Error", res.err, res.err)
	for _, want := range []string{"openrouter", `"work"`, "invalid api key"} {
		c.StrContains(res.err.Error(), want, "waiter error")
	}
	c.NotStrContains(res.err.Error(), "sk-user-secret", "waiter error leaks the key value")
	rows, err := h.ms.InState(h.ctx, batch.StateFailed)
	c.Require().NoError(err, "InState(failed)")
	c.Require().Len(rows, 1, "failed rows")
	for _, want := range []string{"openrouter", `"work"`, "invalid api key"} {
		c.StrContains(rows[0].Error, want, "stored row error")
	}
	c.NotStrContains(rows[0].Error, "sk-user-secret", "stored row error leaks the key value")
}

// TestBatchRecoveryKeyFailureDoesNotStopLaterKey pins that one key's resolver
// failure leaves its submitting row in place and still lets a later-sorting
// key's submitting row complete in the same recovery sweep.
func TestBatchRecoveryKeyFailureDoesNotStopLaterKey(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	keyA := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "a"}
	keyB := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "b"}
	h.setKey(keyB, "sk-b")
	h.setKeyError(keyA, errors.New(`key "a" is deleted`))
	h.seedSubmittingKey(t, keyA, "conv-a", model)
	h.seedSubmittingKey(t, keyB, "conv-b", model)
	created := h.clock.Now().Unix()
	bList, err := json.Marshal(batch.BatchList{Data: []batch.Batch{{
		ID:        "batch-b",
		Status:    "completed",
		CreatedAt: created,
		Results: []batch.BatchResult{
			{CustomID: "conv-b", Response: &batch.BatchResponse{StatusCode: 200, Body: msgBody("msg_b")}},
		},
	}}})
	c.Require().NoError(err, "marshal list B")
	h.setListFn(func(auth string) (int, string) {
		if auth == "Bearer sk-b" {
			return http.StatusOK, string(bList)
		}
		return http.StatusOK, `{"data":[],"has_more":false}`
	})
	h.clock.Advance(10 * time.Second)
	b := batch.New(h.ms, h.api, batch.Options{Window: time.Hour, Poll: time.Hour, Now: h.clock.Now, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	go b.Start(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for {
		row, ok, err := h.ms.Live(h.ctx, "conv-b")
		c.Require().NoError(err, "Live conv-b")
		if ok && row.State == batch.StateCompleted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("conv-b did not complete: %+v", row)
		}
		time.Sleep(2 * time.Millisecond)
	}
	gotA, ok, err := h.ms.Live(h.ctx, "conv-a")
	c.Require().False(err != nil || !ok, "Live conv-a: %v", err)
	c.Eq(batch.StateSubmitting, gotA.State, "the failed key's row stays submitting")
}

// claimSpy counts Store transitions used to claim queued rows.
type claimSpy struct {
	batch.Store
	mu     sync.Mutex
	claims int
}

func (s *claimSpy) ClaimSubmitting(ctx context.Context, ids []int64, key batch.KeyRef) ([]int64, error) {
	s.mu.Lock()
	s.claims++
	s.mu.Unlock()
	return s.Store.ClaimSubmitting(ctx, ids, key)
}

func (s *claimSpy) MarkSubmitting(ctx context.Context, ids []int64) error {
	s.mu.Lock()
	s.claims++
	s.mu.Unlock()
	return s.Store.MarkSubmitting(ctx, ids)
}

func (s *claimSpy) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.claims
}

// TestBatchUnresolvableKeyFailsQueuedRowWithoutClaiming pins that a group's
// key is resolved before any row is marked submitting: a resolver failure
// fails the queued row with its error text and claims nothing.
func TestBatchUnresolvableKeyFailsQueuedRowWithoutClaiming(t *testing.T) {
	c := assert.NewCollecting(t)
	h := newHarness(t)
	const model = "vendor/m:batch"
	key := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	keyErr := errors.New(`key "work" is deleted`)
	h.setKeyError(key, keyErr)
	now := h.clock.Now()
	_, err := h.ms.Insert(h.ctx, batch.Row{
		CustomID: "conv-1", Model: model, Key: key, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
	})
	c.Require().NoError(err, "seed Insert")
	spy := &claimSpy{Store: h.ms}
	b := batch.New(spy, h.api, batch.Options{Window: 10 * time.Millisecond, Poll: time.Hour, Now: h.clock.Now, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	go b.Start(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for {
		row, ok, err := h.ms.Live(h.ctx, "conv-1")
		c.Require().NoError(err, "Live")
		if ok && row.State == batch.StateFailed {
			c.Eq(keyErr.Error(), row.Error, "failed row error text")
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued row did not fail: %+v", row)
		}
		time.Sleep(2 * time.Millisecond)
	}
	c.Eq(0, spy.count(), "no row may be claimed or marked submitting when key resolution fails")
	c.Len(h.submitsSnapshot(), 0, "submits")
}

// syncBuffer is a mutex-guarded log sink safe to read while the Batcher logs.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestBatchUnresolvableKeyWarnsRateLimited pins that poll and recovery log a
// rate-limited warning naming the key owner and key name, never a key value or
// the resolver's error text.
func TestBatchUnresolvableKeyWarnsRateLimited(t *testing.T) {
	c := assert.NewCollecting(t)
	const (
		pollMsg    = "batch poll skipped submitted rows whose key cannot be resolved"
		recoverMsg = "batch recovery skipped submitting rows whose key cannot be resolved"
	)
	key := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "work"}
	store := batch.NewMemStore()
	keys := func(_ context.Context, ref batch.KeyRef) (string, error) {
		if ref == key {
			return "", errors.New(`key "work" is deleted`)
		}
		return "sk-central", nil
	}
	api := batch.NewOpenRouter("http://127.0.0.1:1", keys, nil)
	var logs syncBuffer
	b := batch.New(store, api, batch.Options{
		Window: time.Hour,
		Poll:   10 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	now := time.Now()
	submitted, err := store.Insert(context.Background(), batch.Row{
		CustomID: "conv-s", Model: "vendor/m:batch", Key: key, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
	})
	c.Require().NoError(err, "insert submitted row")
	c.Require().NoError(store.MarkSubmitting(context.Background(), []int64{submitted.ID}), "MarkSubmitting")
	c.Require().NoError(store.MarkSubmitted(context.Background(), []int64{submitted.ID}, "batch-1"), "MarkSubmitted")
	submitting, err := store.Insert(context.Background(), batch.Row{
		CustomID: "conv-u", Model: "vendor/m:batch", Key: key, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
	})
	c.Require().NoError(err, "insert submitting row")
	c.Require().NoError(store.MarkSubmitting(context.Background(), []int64{submitting.ID}), "MarkSubmitting")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.Start(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for !(strings.Contains(logs.String(), pollMsg) && strings.Contains(logs.String(), recoverMsg)) {
		if time.Now().After(deadline) {
			t.Fatalf("warnings not logged: %s", logs.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(60 * time.Millisecond)
	out := logs.String()
	c.Eq(1, strings.Count(out, pollMsg), "poll warning count")
	c.Eq(1, strings.Count(out, recoverMsg), "recovery warning count")
	c.StrContains(out, key.Owner, "owner attribute")
	c.StrContains(out, "key=work", "key name attribute")
	c.NotStrContains(out, "sk-central", "central key value leaked")
	c.NotStrContains(out, "deleted", "resolver error text logged")
}

// TestBatchRefusedStoredKeyWarnsWithoutStallingSilently pins that an upstream
// 401 on a poll GET or 403 on a recovery List logs a rate-limited warning
// naming the provider and key owner/name (never a value or upstream body)
// while the row and its waiter remain pending.
func TestBatchRefusedStoredKeyWarnsWithoutStallingSilently(t *testing.T) {
	c := assert.NewCollecting(t)
	const (
		pollMsg    = "batch poll skipped submitted rows after openrouter refused the key"
		recoverMsg = "batch recovery skipped submitting rows after openrouter refused the key"
	)
	key := batch.KeyRef{Owner: "33333333-3333-3333-3333-333333333333", Name: "refused"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/batches" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"message":"forbidden-upstream"}}`))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"unauthorized-upstream"}}`))
	}))
	defer srv.Close()
	keys := func(_ context.Context, ref batch.KeyRef) (string, error) {
		if ref == key {
			return "sk-refused-secret", nil
		}
		return "sk-central", nil
	}
	api := batch.NewOpenRouter(srv.URL, keys, srv.Client())
	store := batch.NewMemStore()
	var logs syncBuffer
	b := batch.New(store, api, batch.Options{
		Window: time.Hour,
		Poll:   10 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	now := time.Now()
	submitted, err := store.Insert(context.Background(), batch.Row{
		CustomID: "conv-s", Model: "vendor/m:batch", Key: key, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
	})
	c.Require().NoError(err, "insert submitted row")
	c.Require().NoError(store.MarkSubmitting(context.Background(), []int64{submitted.ID}), "MarkSubmitting")
	c.Require().NoError(store.MarkSubmitted(context.Background(), []int64{submitted.ID}, "batch-s"), "MarkSubmitted")
	submitting, err := store.Insert(context.Background(), batch.Row{
		CustomID: "conv-u", Model: "vendor/m:batch", Key: key, State: batch.StateQueued,
		Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
	})
	c.Require().NoError(err, "insert submitting row")
	c.Require().NoError(store.MarkSubmitting(context.Background(), []int64{submitting.ID}), "MarkSubmitting")

	parkCtx, parkCancel := context.WithCancel(context.Background())
	defer parkCancel()
	waiterErr := make(chan error, 1)
	go func() {
		_, err := b.ParkFor(parkCtx, key, "conv-s", "vendor/m:batch", json.RawMessage(`{"max_tokens":16}`), nil)
		waiterErr <- err
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.Start(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for !(strings.Contains(logs.String(), pollMsg) && strings.Contains(logs.String(), recoverMsg)) {
		if time.Now().After(deadline) {
			t.Fatalf("warnings not logged: %s", logs.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	select {
	case err := <-waiterErr:
		t.Fatalf("waiter resolved while its key was refused: %v", err)
	default:
	}
	out := logs.String()
	c.Eq(1, strings.Count(out, pollMsg), "poll refusal warning count")
	c.Eq(1, strings.Count(out, recoverMsg), "recovery refusal warning count")
	for _, want := range []string{"provider=openrouter", key.Owner, "key=refused"} {
		c.StrContains(out, want, "warning log")
	}
	c.NotStrContains(out, "sk-refused-secret", "key value leaked")
	c.NotStrContains(out, "forbidden-upstream", "upstream body logged")
	c.NotStrContains(out, "unauthorized-upstream", "upstream body logged")

	parkCancel()
	select {
	case err := <-waiterErr:
		c.ErrorIs(err, context.Canceled, "waiter error after cancel")
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not return after context cancellation")
	}
	gotS, ok, err := store.Live(context.Background(), "conv-s")
	c.Require().False(err != nil || !ok, "Live conv-s: %v", err)
	c.Eq(batch.StateSubmitted, gotS.State, "submitted row stays submitted")
	gotU, ok, err := store.Live(context.Background(), "conv-u")
	c.Require().False(err != nil || !ok, "Live conv-u: %v", err)
	c.Eq(batch.StateSubmitting, gotU.State, "submitting row stays submitting")
}

// TestBatchUnresolvableKeysWarnOncePerKey pins that key warnings are
// rate-limited per key: two distinct broken keys each get one warning per
// operation instead of sharing a single timestamp.
func TestBatchUnresolvableKeysWarnOncePerKey(t *testing.T) {
	c := assert.NewCollecting(t)
	const (
		pollMsg    = "batch poll skipped submitted rows whose key cannot be resolved"
		recoverMsg = "batch recovery skipped submitting rows whose key cannot be resolved"
	)
	keyA := batch.KeyRef{Owner: "11111111-1111-1111-1111-111111111111", Name: "a"}
	keyB := batch.KeyRef{Owner: "22222222-2222-2222-2222-222222222222", Name: "b"}
	store := batch.NewMemStore()
	keys := func(_ context.Context, ref batch.KeyRef) (string, error) {
		if ref == keyA || ref == keyB {
			return "", fmt.Errorf("key %q is deleted", ref.Name)
		}
		return "sk-central", nil
	}
	api := batch.NewOpenRouter("http://127.0.0.1:1", keys, nil)
	var logs syncBuffer
	b := batch.New(store, api, batch.Options{
		Window: time.Hour,
		Poll:   10 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	now := time.Now()
	for _, item := range []struct {
		key batch.KeyRef
		id  string
	}{
		{keyA, "conv-a"},
		{keyB, "conv-b"},
	} {
		submitted, err := store.Insert(context.Background(), batch.Row{
			CustomID: item.id + "-s", Model: "vendor/m:batch", Key: item.key, State: batch.StateQueued,
			Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
		})
		c.Require().NoError(err, "insert submitted %s", item.id)
		c.Require().NoError(store.MarkSubmitting(context.Background(), []int64{submitted.ID}), "MarkSubmitting")
		c.Require().NoError(store.MarkSubmitted(context.Background(), []int64{submitted.ID}, "batch-"+item.id), "MarkSubmitted")
		submitting, err := store.Insert(context.Background(), batch.Row{
			CustomID: item.id + "-u", Model: "vendor/m:batch", Key: item.key, State: batch.StateQueued,
			Request: json.RawMessage(`{"max_tokens":16}`), CreatedAt: now, UpdatedAt: now,
		})
		c.Require().NoError(err, "insert submitting %s", item.id)
		c.Require().NoError(store.MarkSubmitting(context.Background(), []int64{submitting.ID}), "MarkSubmitting")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.Start(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for strings.Count(logs.String(), pollMsg) < 2 || strings.Count(logs.String(), recoverMsg) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("warnings for two keys not logged: %s", logs.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(60 * time.Millisecond)
	out := logs.String()
	c.Eq(2, strings.Count(out, pollMsg), "poll warning count across two broken keys")
	c.Eq(2, strings.Count(out, recoverMsg), "recovery warning count across two broken keys")
	c.StrContains(out, keyA.Owner, "key A owner")
	c.StrContains(out, keyB.Owner, "key B owner")
	c.StrContains(out, "key=a", "key A name")
	c.StrContains(out, "key=b", "key B name")
	c.NotStrContains(out, "sk-central", "key value leaked")
}
