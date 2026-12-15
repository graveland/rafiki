// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

const captureBootToken = "test-boot-token"

type captureSQLTrace func(context.Context, string)

func (f captureSQLTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	f(ctx, d.SQL)
	return ctx
}
func (f captureSQLTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type failCaptureAttachmentTrace struct{ failed atomic.Bool }

func (f *failCaptureAttachmentTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "SELECT request_head_id::text") && f.failed.CompareAndSwap(false, true) {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		return ctx
	}
	return ctx
}
func (*failCaptureAttachmentTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type captureHTTPTag struct{}

func captureBarrier(t *testing.T) (entered <-chan struct{}, enter func(), release func()) {
	t.Helper()
	arrival, leave := make(chan struct{}), make(chan struct{})
	var used atomic.Bool
	release = func() {
		if used.CompareAndSwap(false, true) {
			close(leave)
		}
	}
	t.Cleanup(release)
	return arrival, func() { close(arrival); <-leave }, release
}

func captureAwait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(8 * time.Second):
		t.Fatal("capture barrier timed out")
		var v T
		return v
	}
}

func captureMounted(t *testing.T, c *Controller, cs *capture.CaptureStore, upstream func(int, *http.Request), auth func(*server.UserTokenAuth)) (http.Handler, *atomic.Int32) {
	t.Helper()
	calls := new(atomic.Int32)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		if upstream != nil {
			upstream(n, r)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_%d\",\"role\":\"assistant\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":9}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n", n)
	}))
	t.Cleanup(up.Close)
	p := server.NewMessagesProxy(cs, nil, "local-test-key", up.URL, "", nil, slog.Default())
	p.SetCaptureSink(c)
	p.SetRateLimitObserver(c)
	a := server.NewUserTokenAuth(nil, captureBootToken, time.Second)
	if auth != nil {
		auth(a)
	}
	mux := http.NewServeMux()
	(&server.Handler{Messages: p}).Mount(mux, a.Middleware)
	return mux, calls
}

func captureHTTPRequest(ctx context.Context, child, prev, text string, tools bool, ids ...string) *http.Request {
	return captureHTTPRequestMessages(ctx, child, prev, []map[string]any{{"role": "user", "content": text}}, tools, ids...)
}

func captureHTTPRequestMessages(ctx context.Context, child, prev string, messages []map[string]any, tools bool, ids ...string) *http.Request {
	body := map[string]any{"model": "claude-test", "stream": true, "messages": messages}
	if tools {
		body["tools"] = []any{map[string]any{"name": "Bash", "input_schema": map[string]string{"type": "object"}}}
	}
	if prev != "" {
		body["diagnostics"] = map[string]string{"previous_message_id": prev}
	}
	raw, _ := json.Marshal(body)
	r := httptest.NewRequestWithContext(ctx, "POST", "/v1/messages", strings.NewReader(string(raw)))
	r.Header.Set("Authorization", "Bearer "+captureBootToken)
	r.Header.Set("X-Rafiki-Session", child)
	if ids != nil {
		r.Header["X-Claude-Code-Session-Id"] = ids
	}
	return r
}

func captureServe(h http.Handler, r *http.Request) int {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}

type captureDisconnect struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
	writes int
}

func (w *captureDisconnect) Write([]byte) (int, error) {
	w.writes++
	w.cancel()
	return 0, io.ErrClosedPipe
}

func captureTracedStore(t *testing.T, trace pgx.QueryTracer) *capture.CaptureStore {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("RAFIKI_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Tracer = trace
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return capture.NewCaptureStore(pool)
}

func TestCaptureMountedPairsSetupRefusalPanicDisconnectAndSuccess(t *testing.T) {
	openTestPool(t) // migrate the private fixture DB via the test harness
	for _, mode := range []string{"success", "setup-refusal", "setup-panic", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			h := newCaptureHarness(t)
			child := "c_" + uuid.NewString()
			h.c.st.Insert(&childstore.Session{ChildID: child, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var countAtFirst atomic.Int32
			cs := captureTracedStore(t, captureSQLTrace(func(_ context.Context, q string) {
				if strings.Contains(q, "SELECT coalesce(t.thread_id") {
					h.c.captureFlights.mu.Lock()
					n := h.c.captureFlights.flight(child).count
					h.c.captureFlights.mu.Unlock()
					countAtFirst.Store(int32(n))
				}
			}))
			entered, enter, release := captureBarrier(t)
			defer release()
			gateEntered, enterGate, releaseGate := captureBarrier(t)
			defer releaseGate()
			var writes atomic.Int32
			panicSentinel := errors.New("setup panic sentinel")
			cs = cs.WithUsageWriteHook(func(string) func() {
				if writes.Add(1) == 1 {
					enter()
					switch mode {
					case "setup-panic":
						panic(panicSentinel)
					case "setup-refusal":
						cancel()
					}
				}
				return func() {}
			})
			h.c.gateLookup = func(string) (heldEventReleaser, bool) { enterGate(); return recordingGate{h}, true }
			mux, calls := captureMounted(t, h.c, cs, nil, nil)
			r := captureHTTPRequest(ctx, child, "msg_miss", "prompt", true, captureOld)
			w := &captureDisconnect{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
			done := make(chan any, 1)
			go func() {
				defer func() { done <- recover() }()
				if mode == "disconnect" {
					mux.ServeHTTP(w, r)
				} else {
					mux.ServeHTTP(w.ResponseRecorder, r)
				}
			}()
			captureAwait(t, entered)
			ck.Eq(int32(1), countAtFirst.Load(), "reservation preceded first capture store query")
			// Deadline reopens while the mounted request is still in setup.
			_, err := h.c.closeCaptureIntake(t.Context(), child, captureOld, time.Millisecond)
			ck.ErrorIs(err, context.DeadlineExceeded)
			release()
			if mode != "setup-panic" {
				captureAwait(t, gateEntered)
				_, err = h.c.closeCaptureIntake(t.Context(), child, captureOld, time.Millisecond)
				ck.ErrorIs(err, context.DeadlineExceeded, "report/gate is still inside the reservation")
				releaseGate()
			}
			got := captureAwait(t, done)
			switch mode {
			case "setup-panic":
				ck.Eq(any(panicSentinel), got)
				ck.Eq(int32(0), calls.Load())
			case "setup-refusal":
				ck.Nil(got)
				ck.Eq(http.StatusServiceUnavailable, w.Code)
				ck.Eq(int32(0), calls.Load())
			case "disconnect":
				ck.Nil(got)
				ck.Eq(1, w.writes)
				ck.Eq(int32(1), calls.Load())
				snap, _ := h.c.st.Get(child)
				ck.StrContains(snap.LastTurnError, "client disconnected")
			default:
				ck.Nil(got)
				ck.Eq(http.StatusOK, w.Code)
				ck.Eq(int32(1), calls.Load())
			}
			h.c.captureFlights.mu.Lock()
			n := h.c.captureFlights.flight(child).count
			h.c.captureFlights.mu.Unlock()
			ck.Eq(0, n, "exactly one retirement")
			cut, err := h.c.closeCaptureIntake(t.Context(), child, captureOld, time.Second)
			ck.NoError(err)
			ck.True(h.c.bumpCaptureGeneration(cut, captureHandoverSpec{}))
			ck.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "late", true, captureOld)))
		})
	}
}

func TestCaptureHandoverWitnessOwnTurnAndLateOldRequests(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := openTestPool(t)
	h := newCaptureHarness(t)
	child := "c_" + uuid.NewString()
	h.c.st.Insert(&childstore.Session{ChildID: child, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
	h.gate[child] = recordingGate{h: h}
	h.c.captureStore = capture.NewCaptureStore(pool)
	h.c.convs = h.c.captureStore.ConvStore()
	h.c.evlog = eventlogdb.New(pool)
	handoverRead, enterRead, releaseRead := captureBarrier(t)
	defer releaseRead()
	unrelatedUpstream, enterUpstream, releaseUpstream := captureBarrier(t)
	defer releaseUpstream()
	var gated atomic.Bool
	var attachmentReads atomic.Int32
	cs := captureTracedStore(t, captureSQLTrace(func(ctx context.Context, q string) {
		if strings.Contains(q, "SELECT request_head_id::text") {
			attachmentReads.Add(1)
		}
		if ctx.Value(captureHTTPTag{}) == "handover" && strings.Contains(q, "created_at >= $2") && gated.CompareAndSwap(false, true) {
			enterRead()
		}
	}))
	mux, calls := captureMounted(t, h.c, cs, func(n int, _ *http.Request) {
		if n == 3 {
			enterUpstream()
		}
	}, func(a *server.UserTokenAuth) {
		a.SetChildTokenLookup(func(token string) (string, string, bool) {
			return "c_other", uuid.Nil.String(), token == "another-child-key"
		})
	})
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "old root", true, captureOld)))
	var convID, head string
	var pending bool
	var nodes, turns int
	read := func() {
		ck.NoError(pool.QueryRow(t.Context(), `SELECT id::text, head_id::text, clear_pending, node_count, (SELECT count(*) FROM conversations.conversation_turn WHERE conversation_id=c.id) FROM conversations.conversation c WHERE external_ref=$1`, child).Scan(&convID, &head, &pending, &nodes, &turns))
	}
	read()
	oldHead, oldNodes, oldTurns := head, nodes, turns
	text := compactionEnvelope(compactops.Op{ID: "cop_capture_test", HandoverSource: "text"}, "take over")
	cut, err := h.c.closeCaptureIntake(t.Context(), child, captureOld, time.Second)
	ck.NoError(err)
	ck.True(h.c.bumpCaptureGeneration(cut, captureHandoverSpec{Conversation: convID, PreviousHead: head, Text: text}))
	ck.NoError(cs.MarkClearPending(t.Context(), child))
	ck.True(h.c.bindCaptureReplacement(cut, captureNew))
	for _, tc := range []struct {
		prev string
		ids  []string
	}{
		{"", []string{captureOld}}, {"msg_1", []string{captureOld}}, {"msg_unresolved", []string{captureOld}},
		{"", nil}, {"", []string{"invalid"}}, {"", []string{captureNew, captureNew}}, {"", []string{captureNew + "," + captureOld}}, {"", []string{uuid.NewString()}},
	} {
		ck.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), child, tc.prev, "late", true, tc.ids...)), "reject predecessor %q sessions %v", tc.prev, tc.ids)
	}
	r := captureHTTPRequest(t.Context(), child, "", text, true, captureNew)
	r.Header.Set("Authorization", "Bearer another-child-key")
	ck.Eq(http.StatusServiceUnavailable, captureServe(mux, r), "another child's valid credential is not this session")
	r = captureHTTPRequest(t.Context(), child, "", text, true, captureNew)
	r.Header.Add("X-Rafiki-Session", "ambiguous")
	ck.Eq(http.StatusServiceUnavailable, captureServe(mux, r))
	read()
	ck.True(pending)
	ck.Eq(oldHead, head)
	ck.Eq(oldNodes, nodes)
	ck.Eq(oldTurns, turns)
	ck.Eq(int32(1), calls.Load())
	// Real helper without a thread marker must not consume the main clear or
	// release/link the replacement's gate, even with identical handover text.
	seedBound(t, &h.c.claudeDeliveries, child, "msg_2", claudeDelivery{rowID: "helper-row", text: text})
	h.drain()
	oldLooks := len(h.looked)
	oldEvents := len(h.got)
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", text, false, captureNew)))
	read()
	ck.True(pending)
	ck.Eq(oldHead, head)
	ck.Eq(oldNodes, nodes)
	ck.Eq(oldTurns, turns)
	ck.Eq(oldLooks, len(h.looked))
	ck.Eq(1, h.c.claudeDeliveries.acceptedCount(child))
	_, ok := h.c.captureWitness(cut)
	ck.False(ok)
	// The unrelated intent predates the handover write but completes after it.
	// Its broad MessagesSince sees the pair; its committed request path doesn't.
	unrelated := make(chan int, 1)
	go func() {
		unrelated <- captureServe(mux, captureHTTPRequest(t.Context(), child, "msg_1", "unrelated branch", true, captureNew))
	}()
	captureAwait(t, unrelatedUpstream)
	blocks := captureCorpusHandover(t, text)
	witnessed := make(chan int, 1)
	go func() {
		ctx := context.WithValue(t.Context(), captureHTTPTag{}, "handover")
		witnessed <- captureServe(mux, captureHTTPRequestMessages(ctx, child, "", []map[string]any{{"role": "user", "content": blocks}}, true, captureNew))
	}()
	captureAwait(t, handoverRead)
	releaseUpstream()
	ck.Eq(http.StatusOK, captureAwait(t, unrelated))
	_, ok = h.c.captureWitness(cut)
	ck.False(ok, "overlapping read-back is not request membership")
	h.drain()
	compactOrdinal := int32(-1)
	for _, ev := range h.got[oldEvents:] {
		if ev.GetCompactionBoundary().GetTrigger() == "compact" {
			compactOrdinal = ev.GetOrdinal()
		}
	}
	ck.True(compactOrdinal >= 0, "earliest overlapping publisher projects the committed compact boundary")
	releaseRead()
	ck.Eq(http.StatusOK, captureAwait(t, witnessed))
	proof, ok := h.c.captureWitness(cut)
	ck.True(ok)
	attachment, err := cs.CompletedRequestAttachment(t.Context(), convID, proof.Turn, proof.CreatedAt)
	ck.NoError(err)
	boundary, user := attachment.HandoverNodes(text, oldHead)
	ck.NotNil(boundary)
	ck.NotNil(user)
	ck.Eq(proof.Boundary, boundary.ID)
	ck.Eq(proof.Handover, user.ID)
	var storedBlocks []map[string]any
	ck.NoError(json.Unmarshal(user.Content, &storedBlocks))
	ck.EqDeep(blocks, storedBlocks, "all recorded Claude blocks and fields are preserved")
	ck.Eq(proof.RequestHead, attachment.HeadID)
	_, err = cs.CompletedRequestAttachment(t.Context(), convID, proof.Turn, proof.CreatedAt.Add(time.Second))
	ck.ErrorIs(err, pgx.ErrNoRows, "turn timestamp is part of the durable lookup key")
	_, err = cs.CompletedRequestAttachment(t.Context(), uuid.NewString(), proof.Turn, proof.CreatedAt)
	ck.ErrorIs(err, pgx.ErrNoRows, "a turn cannot prove a different conversation")
	read()
	ck.False(pending)
	newHead, newNodes, newTurns := head, nodes, turns
	ck.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), child, "msg_1", "late after new head", true, captureOld)))
	read()
	ck.Eq(newHead, head)
	ck.Eq(newNodes, nodes)
	ck.Eq(newTurns, turns)
	h.drain()
	var count int
	for i, ev := range h.got {
		if ev.GetCompactionBoundary().GetTrigger() == "compact" {
			count++
			if i+1 >= len(h.got) {
				t.Fatal("missing paired handover")
			}
			ck.Eq(ev.GetOrdinal()+1, h.got[i+1].GetOrdinal())
			ck.NotNil(h.got[i+1].GetUserMessage())
		}
	}
	ck.Eq(1, count, "boundary replay deduplicated with monotonically assigned event ordinals")
	wrong := proof
	wrong.Turn = uuid.NewString()
	ck.False(h.c.finishCaptureCut(cut, wrong))
	ck.True(h.c.finishCaptureCut(cut, proof))
	ck.False(h.c.resetCaptureIntake(cut), "finish alone does not lift the retired fence")
	ck.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "late", true, captureOld)))
	reads := attachmentReads.Load()
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "ordinary main", true, captureNew)))
	ck.Eq(reads, attachmentReads.Load(), "no attachment walks after finish")
	read()
	beforeHelper := turns
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "ordinary helper", false, captureNew)))
	read()
	ck.Eq(beforeHelper+1, turns, "unmarked helper uses ordinary routing, not a minted branch")
	h.drain()
	ck.True(slices.Contains(h.log, "persisted:msg_6"), "ordinary release-only response drives its own gate")

	clear, err := h.c.closeCaptureIntake(t.Context(), child, captureNew, time.Second)
	ck.NoError(err)
	ck.NoError(cs.MarkClearPending(t.Context(), child))
	ck.True(h.c.armCaptureClear(clear))
	ck.False(h.c.resetCaptureIntake(clear), "cannot lift a fence with ordinary clear armed")
	h.c.reopenCaptureIntake(clear)
	ck.False(h.c.rebindCaptureAfterClear(clear, captureOld))
	adopted := uuid.NewString()
	ck.True(h.c.rebindCaptureAfterClear(clear, adopted))
	for _, retired := range []string{captureOld, captureNew} {
		ck.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "old", true, retired)))
	}
	read()
	ck.True(pending)
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "after ordinary clear", true, adopted)))
	read()
	ck.False(pending)
	ck.Eq(reads, attachmentReads.Load())
	failedClear, err := h.c.closeCaptureIntake(t.Context(), child, adopted, time.Second)
	ck.NoError(err)
	ck.NoError(cs.MarkClearPending(t.Context(), child))
	ck.True(h.c.armCaptureClear(failedClear))
	ck.NoError(h.c.abortCaptureClear(t.Context(), failedClear, time.Second))
	read()
	ck.False(pending, "failed ordinary clear must disarm before restoring the prior binding")
	ck.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "retired", true, captureOld)))
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "after aborted /clear", true, adopted)))
	resume, err := h.c.closeCaptureIntake(t.Context(), child, adopted, time.Second)
	ck.NoError(err)
	ck.True(h.c.resetCaptureIntake(resume))
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "ordinary Resume", true)))

}

func captureCorpusHandover(t *testing.T, text string) []map[string]any {
	t.Helper()
	ck := assert.NewAborting(t)
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "claude-capture", "000020-request.http"))
	ck.NoError(err)
	_, body, ok := strings.Cut(string(raw), "\r\n\r\n")
	ck.True(ok)
	var req struct {
		Messages []struct {
			Role    string
			Content []map[string]any
		}
	}
	ck.NoError(json.Unmarshal([]byte(body), &req))
	ck.Eq("user", req.Messages[0].Role)
	blocks := req.Messages[0].Content
	ck.Eq(8, len(blocks))
	ck.Eq("Reply with exactly one word: fresh", blocks[len(blocks)-1]["text"])
	blocks[len(blocks)-1]["text"] = text
	return blocks
}

type captureCutFixture struct {
	http.Handler
	c                            *Controller
	store                        *capture.CaptureStore
	pool                         *pgxpool.Pool
	cut                          *captureCut
	child, convID, text, oldHead string
}

func newCaptureCutFixture(t *testing.T, h *captureHarness, trace pgx.QueryTracer, mark bool, body ...string) captureCutFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	pool := openTestPool(t)
	cs := capture.NewCaptureStore(pool)
	if trace != nil {
		cs = captureTracedStore(t, trace)
	}
	h.c.captureStore = cs
	child := "c_" + uuid.NewString()
	h.c.st.Insert(&childstore.Session{ChildID: child, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
	h.gate[child] = recordingGate{h: h}
	mux, _ := captureMounted(t, h.c, cs, nil, nil)
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), child, "", "old", true, captureOld)))
	var convID, oldHead string
	ck.NoError(pool.QueryRow(t.Context(), `SELECT id::text, head_id::text FROM conversations.conversation WHERE external_ref=$1`, child).Scan(&convID, &oldHead))
	cut, err := h.c.closeCaptureIntake(t.Context(), child, captureOld, time.Second)
	ck.NoError(err)
	message := "take over"
	if len(body) > 0 {
		message = body[0]
	}
	text := compactionEnvelope(compactops.Op{ID: "cop_capture_fixture", HandoverSource: "text"}, message)
	ck.True(h.c.bumpCaptureGeneration(cut, captureHandoverSpec{Conversation: convID, PreviousHead: oldHead, Text: text}))
	if mark {
		ck.NoError(cs.MarkClearPending(t.Context(), child))
	}
	return captureCutFixture{mux, h.c, cs, pool, cut, child, convID, text, oldHead}
}

func (f captureCutFixture) state(t *testing.T) (pending bool, head string) {
	t.Helper()
	assert.NewAborting(t).NoError(f.pool.QueryRow(t.Context(), `SELECT clear_pending, head_id::text FROM conversations.conversation WHERE id=$1`, f.convID).Scan(&pending, &head))
	return pending, head
}

func TestCaptureHandoverWitnessRejectsAmbiguousCorpusEnvelope(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newCaptureCutFixture(t, newCaptureHarness(t), nil, true)
	ck.True(f.c.bindCaptureReplacement(f.cut, captureNew))
	blocks := captureCorpusHandover(t, f.text)
	block := func(text string) map[string]any { return map[string]any{"type": "text", "text": text} }
	user := func(content any) map[string]any { return map[string]any{"role": "user", "content": content} }
	other := compactionEnvelope(compactops.Op{ID: "cop_other", HandoverSource: "text"}, "take over")
	for name, messages := range map[string][]map[string]any{
		"wrong-role":         {{"role": "assistant", "content": blocks}},
		"wrong-message":      {user("earlier user"), user(blocks)},
		"wrong-position":     {user(append(slices.Clone(blocks), block("not the envelope")))},
		"duplicate-block":    {user(append([]map[string]any{block(f.text)}, blocks...))},
		"duplicate-message":  {user(blocks), user(f.text)},
		"other-envelope":     {user(append(slices.Clone(blocks[:7]), block(other)))},
		"competing-envelope": {user(append([]map[string]any{block(other)}, blocks...))},
		"wrapped":            {user(append(slices.Clone(blocks[:7]), block("prefix "+f.text)))},
	} {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.Eq(http.StatusOK, captureServe(f, captureHTTPRequestMessages(t.Context(), f.child, "", messages, true, captureNew)))
			pending, head := f.state(t)
			ck.True(pending, "unqualified request consumed the clear")
			ck.Eq(f.oldHead, head)
			_, ok := f.c.captureWitness(f.cut)
			ck.False(ok)
		})
	}
}

func TestCaptureWitnessReadFailureKeepsPersistedGate(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newCaptureHarness(t)
	trace := &failCaptureAttachmentTrace{}
	f := newCaptureCutFixture(t, h, trace, true)
	ck.True(f.c.bindCaptureReplacement(f.cut, captureNew))
	h.drain()
	before := len(h.log)
	ck.Eq(http.StatusOK, captureServe(f, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
	ck.True(trace.failed.Load(), "fault reached exactly the attachment read")
	var status string
	ck.NoError(f.pool.QueryRow(t.Context(), `SELECT status FROM conversations.conversation_turn WHERE conversation_id=$1 AND response_message_id='msg_2'`, f.convID).Scan(&status))
	ck.Eq("complete", status)
	_, ok := h.c.captureWitness(f.cut)
	ck.False(ok)
	h.drain()
	log := h.log[before:]
	ck.True(slices.Contains(log, "persisted:msg_2"))
	ck.False(slices.Contains(log, "error:capture_not_persisted"))
	ck.False(slices.Contains(log, "released"))
}

func TestCaptureCutRollbackClearsBeforeReopening(t *testing.T) {
	for _, phase := range []string{"before-mark", "unbound", "bound", "after-clear"} {
		t.Run(phase, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := newCaptureCutFixture(t, newCaptureHarness(t), nil, phase != "before-mark")
			if phase == "bound" || phase == "after-clear" {
				ck.True(f.c.bindCaptureReplacement(f.cut, captureNew))
			}
			if phase == "after-clear" {
				ck.Eq(http.StatusOK, captureServe(f, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
			}
			pending, head := f.state(t)
			ck.Eq(phase == "unbound" || phase == "bound", pending)
			ck.False(f.c.resetCaptureIntake(f.cut))
			f.c.reopenCaptureIntake(f.cut)
			ck.Eq(http.StatusServiceUnavailable, captureServe(f, captureHTTPRequest(t.Context(), f.child, "", "late", true, captureOld)))

			if phase == "bound" {
				permit, ok := f.c.ReserveCapture(t.Context(), server.CaptureIntake{Session: f.child, ClaudeSession: captureNew, Authenticated: true, HasStore: true})
				ck.True(ok)
				defer permit.Done()
				ck.ErrorIs(f.c.rollbackCaptureCut(t.Context(), f.cut, time.Millisecond), context.DeadlineExceeded)
				ck.Eq(http.StatusServiceUnavailable, captureServe(f, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
				stillPending, _ := f.state(t)
				ck.True(stillPending, "abort did not clear the marker under a running writer")
				permit.Done()
			}
			// Lock the conversation row so the cleanup UPDATE deterministically
			// times out; intake must stay sealed even after that failure.
			tx, err := f.pool.Begin(t.Context())
			ck.NoError(err)
			defer func() { _ = tx.Rollback(t.Context()) }()
			_, err = tx.Exec(t.Context(), `SELECT id FROM conversations.conversation WHERE id=$1 FOR UPDATE`, f.convID)
			ck.NoError(err)
			ck.ErrorIs(f.c.rollbackCaptureCut(t.Context(), f.cut, 100*time.Millisecond), context.DeadlineExceeded)
			ck.False(f.c.bindCaptureReplacement(f.cut, captureNew))
			ck.Eq(http.StatusServiceUnavailable, captureServe(f, captureHTTPRequest(t.Context(), f.child, "", "late", true, captureOld)))
			ck.NoError(tx.Rollback(t.Context()))
			ck.NoError(f.c.rollbackCaptureCut(t.Context(), f.cut, time.Second))
			pending, after := f.state(t)
			ck.False(pending)
			ck.Eq(head, after, "cleanup never moves a stored head")
			ck.Eq(http.StatusOK, captureServe(f, captureHTTPRequest(t.Context(), f.child, "", "ordinary after cleanup", true, captureOld)))
		})
	}
}
