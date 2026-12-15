// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// parsed decodes a request body the way ServeHTTP does, for the tests that call
// a request-taking helper directly.
func parsed(t *testing.T, body []byte) *anthropicreq.Request {
	t.Helper()
	req, err := anthropicreq.Parse(body)
	if err != nil {
		t.Fatalf("test request body does not parse: %v", err)
	}
	return req
}

type fakeProxyStore struct {
	convTokens []capture.ModelTokens

	lastIntentPrefixKey      string
	lastIntentPrefixHash     string
	lastCompletionPrefixHash string
	lastFallbackPrefixKey    string
	lastCompletionPrefixKey  string

	intents              int
	completes            int
	fails                int
	lastStop             string
	lastOut              int64
	lastUpstream         string
	lastLatencyMS        int
	lastIntentModel      string
	lastIntentSource     string
	lastIntentAuthorKind string
	lastFailMsg          string             // errMsg passed to the last FailTurn
	decomposes           int                // DecomposeRequest call count
	headID               string             // what DecomposeRequest answers as the request head (default head-1)
	lastDecomposePrev    string             // prevMessageID the last DecomposeRequest received
	lastAppendParent     string             // parentID the last AppendResponseMessage received
	lastAppendMsgID      string             // provider message id the last AppendResponseMessage stored
	completeErr          error              // when set, CompleteTurn returns it (to exercise the FailTurn fallback)
	threads              int                // RecordThread call count
	lastSession          string             // session passed to the last RecordThread
	lastPrevMsg          string             // prevMessageID passed to the last RecordThread
	lastOwnMsg           string             // ownMessageID passed to the last RecordThread
	lastIsSubagent       bool               // isSubagent passed to the last RecordThread
	threadErr            error              // when set, RecordThread returns it (to exercise the swallow)
	appendErr            error              // when set, AppendResponseMessage returns it (to exercise the FailTurn path)
	decomposeErr         error              // when set, DecomposeRequest returns it (to exercise the FailTurn path)
	decomposeErrOnce     error              // when set, the FIRST DecomposeRequest returns it and then it is cleared
	failCompleted        int                // FailCompletedTurn call count
	failCompletedErr     error              // when set, FailCompletedTurn returns it (to exercise the FailTurn fallback)
	failCompletedErrOnce error              // when set, the FIRST FailCompletedTurn returns it and then it is cleared
	lastFailCompleted    capture.TurnResult // the TurnResult the last FailCompletedTurn received
	failMsgs             []string           // every errMsg passed to FailTurn or FailCompletedTurn, in order
	calls                []string           // store methods the proxy invoked directly, in order

	// threadID, when non-empty, is the thread id ThreadOfPredecessorInSession
	// answers with, standing in for a request on a Claude Code subagent thread.
	// Empty (the default) is a root-thread request.
	threadID        string
	familyExists    bool   // what SessionFamilyExists answers (default false: a fresh session)
	familyErr       error  // when set, SessionFamilyExists returns it
	lastThreadID    string // threadID the last ResolveThreadConversation received
	lastResolvedRef string // external_ref the last ResolveThreadConversation received
	lastIntentConv  string // conversation the last InsertTurnIntent landed on
	lastIntentID    string // TurnIntent.ID the last InsertTurnIntent received (a pre-minted founding turn)

	resolveErr error        // when set, ResolveThreadConversation returns it
	intentErr  error        // when set, InsertTurnIntent returns it
	sinceErr   error        // when set, MessagesSince returns it
	sinceRows  []*conv.Node // what MessagesSince answers
	sinceCalls int          // MessagesSince call count
	lastSince  time.Time    // since passed to the last MessagesSince
}

func (f *fakeProxyStore) EnsureConversationByExternalRef(ctx context.Context, ref capture.ConversationRef) (string, error) {
	return "conv-1", nil
}
func (s *fakeProxyStore) ResolveThreadConversation(ctx context.Context, ref capture.ConversationRef, threadID string) (string, error) {
	s.lastThreadID = threadID
	if s.resolveErr != nil {
		return "", s.resolveErr
	}
	// Model the store's contract: the effective external_ref is the session
	// value suffixed with the thread id, which the real method applies inside.
	effective := ref.ExternalRef
	if threadID != "" && effective != "" {
		effective = effective + ":" + threadID
	}
	s.lastResolvedRef = effective
	if threadID != "" {
		return "conv-branch", nil
	}
	return s.EnsureConversationByExternalRef(ctx, ref)
}

func (s *fakeProxyStore) ThreadOfPredecessorInSession(ctx context.Context, session, prevMessageID string) (string, error) {
	_ = session
	_ = prevMessageID
	return s.threadID, nil
}

// SessionFamilyExists models the real store's discriminator. Implementing it
// on the fake keeps the default FALSE: a fresh session, the main-thread
// founding case, which is what every pre-existing test assumes.
func (s *fakeProxyStore) SessionFamilyExists(ctx context.Context, session string) (bool, error) {
	_ = ctx
	_ = session
	return s.familyExists, s.familyErr
}

func (f *fakeProxyStore) InsertTurnIntent(ctx context.Context, t capture.TurnIntent) (string, time.Time, error) {
	f.intents++
	f.lastIntentConv = t.ConversationID
	f.lastIntentID = t.ID
	if f.intentErr != nil {
		return "", time.Time{}, f.intentErr
	}
	f.lastIntentModel = t.Model
	f.lastIntentPrefixKey = t.PrefixKey
	f.lastIntentPrefixHash = t.PrefixHash
	f.lastIntentSource = t.Source
	f.lastIntentAuthorKind = t.AuthorKind
	return "turn-1", time.Unix(0, 0), nil
}

func (f *fakeProxyStore) CompleteTurn(ctx context.Context, r capture.TurnResult) error {
	f.completes++
	f.lastStop = r.StopReason
	f.lastOut = r.OutputTokens
	f.lastUpstream = r.Upstream
	f.lastLatencyMS = r.LatencyMS
	return f.completeErr
}

// CompleteCapturedTurn models the real store's one-transaction completion as the
// writes it replaces, so every assertion written against the store's separate
// methods still holds. Thread classification is best-effort there too, so its
// error is dropped.
func (f *fakeProxyStore) CompleteCapturedTurn(ctx context.Context, c capture.TurnCompletion) error {
	f.lastCompletionPrefixKey = c.PrefixKey
	f.lastCompletionPrefixHash = c.PrefixHash
	f.calls = append(f.calls, "CompleteCapturedTurn")
	if err := f.CompleteTurn(ctx, c.TurnResult); err != nil {
		return err
	}
	_ = f.recordThread(ctx, c.Session, c.ConversationID, c.TurnID, c.CreatedAt, c.PrevMessageID, c.OwnMessageID, c.IsSubagent, false)
	head, err := f.decomposeRequest(ctx, c.ConversationID, c.TurnID, c.CreatedAt, c.Req, c.PrevMessageID, false)
	if err != nil {
		return err
	}
	return f.AppendResponseMessage(ctx, c.ConversationID, c.TurnID, c.CreatedAt, head, c.Canonical, c.InputTokens, c.OutputTokens, c.StopReason)
}

// recordFail is the bookkeeping a failed turn records, shared by FailTurn and
// FailCompletedTurn so both fill the same counters and reason history.
func (f *fakeProxyStore) recordFail(errMsg string) {
	f.fails++
	f.lastFailMsg = errMsg
	f.failMsgs = append(f.failMsgs, errMsg)
}

func (f *fakeProxyStore) FailTurn(ctx context.Context, turnID string, createdAt time.Time, errMsg string) error {
	f.calls = append(f.calls, "FailTurn")
	f.recordFail(errMsg)
	return nil
}

func (f *fakeProxyStore) FailCompletedTurn(ctx context.Context, r capture.TurnResult, errMsg string) error {
	f.calls = append(f.calls, "FailCompletedTurn")
	f.failCompleted++
	f.lastFailCompleted = r
	f.recordFail(errMsg)
	if f.failCompletedErrOnce != nil {
		err := f.failCompletedErrOnce
		f.failCompletedErrOnce = nil
		return err
	}
	return f.failCompletedErr
}

func (f *fakeProxyStore) DecomposeRequest(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string, req *anthropicreq.Request, prevMessageID string) (string, error) {
	f.lastFallbackPrefixKey = prefixKey
	return f.decomposeRequest(ctx, convID, turnID, createdAt, req, prevMessageID, true)
}

// decomposeRequest is DecomposeRequest with the call log made optional, so a
// delegation from CompleteCapturedTurn logs only the outer completion.
func (f *fakeProxyStore) decomposeRequest(ctx context.Context, convID, turnID string, createdAt time.Time, req *anthropicreq.Request, prevMessageID string, logCall bool) (string, error) {
	if logCall {
		f.calls = append(f.calls, "DecomposeRequest")
	}
	f.decomposes++
	f.lastDecomposePrev = prevMessageID
	if f.decomposeErr != nil {
		return "", f.decomposeErr
	}
	if f.decomposeErrOnce != nil {
		err := f.decomposeErrOnce
		f.decomposeErrOnce = nil
		return "", err
	}
	if f.headID != "" {
		return f.headID, nil
	}
	return "head-1", nil
}

func (f *fakeProxyStore) AppendResponseMessage(ctx context.Context, convID, turnID string, createdAt time.Time, parentID string, canonical []byte, in, out int64, stopReason string) error {
	f.lastAppendParent = parentID
	f.lastAppendMsgID = capture.MessageIDFromCanonical(canonical)
	return f.appendErr
}

func (f *fakeProxyStore) RecordThread(ctx context.Context, session, convID, turnID string, createdAt time.Time, prevMessageID, ownMessageID string, isSubagent bool) error {
	return f.recordThread(ctx, session, convID, turnID, createdAt, prevMessageID, ownMessageID, isSubagent, true)
}

// recordThread is RecordThread with the call log made optional, so a delegation
// from CompleteCapturedTurn logs only the outer completion.
func (f *fakeProxyStore) recordThread(ctx context.Context, session, convID, turnID string, createdAt time.Time, prevMessageID, ownMessageID string, isSubagent, logCall bool) error {
	if logCall {
		f.calls = append(f.calls, "RecordThread")
	}
	f.threads++
	f.lastSession = session
	f.lastPrevMsg = prevMessageID
	f.lastOwnMsg = ownMessageID
	f.lastIsSubagent = isSubagent
	return f.threadErr
}

func TestMessagesProxyStreamsAndCaptures(t *testing.T) {
	c := assert.NewCollecting(t)
	// Fake Anthropic upstream returns a minimal SSE stream.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.Eq("real-key", r.Header.Get("x-api-key"), "upstream missing real key, got")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs // inject fake

	rec := httptest.NewRecorder()
	const body = `{"model":"claude","stream":true,"system":[{"type":"text","text":"x-anthropic-billing-header: cch=abc;"}],"max_tokens":9007199254740993}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set("X-Rafiki-Session", "sess-1")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status =")
	c.StrContains(rec.Body.String(), "message_stop", "client did not receive the streamed body")
	if fs.intents != 1 || fs.completes != 1 {
		t.Errorf("capture: intents=%d completes=%d, want 1/1", fs.intents, fs.completes)
	}
	if fs.lastStop != "end_turn" || fs.lastOut != 9 {
		t.Errorf("captured stop=%q out=%d, want end_turn/9", fs.lastStop, fs.lastOut)
	}
	c.Eq("claude", fs.lastIntentModel, "captured intent model")
	parsed, err := anthropicreq.Parse([]byte(body))
	c.Require().NoError(err)
	wantHash := parsed.PrefixHash()
	c.NotEmpty(wantHash)
	c.Eq(wantHash, fs.lastIntentPrefixHash, "proxy intent preserves the routing hash")
	c.Eq(wantHash, fs.lastCompletionPrefixHash, "proxy completion preserves the routing hash")
	c.NotEmpty(fs.lastIntentPrefixKey, "intent records the comparison key")
	c.Eq(fs.lastIntentPrefixKey, fs.lastCompletionPrefixKey, "completion reuses the intent key")
	// No X-Rafiki-Source header → source defaults to "claude"; interactive proxy
	// turns are human-authored.
	if fs.lastIntentSource != "claude" || fs.lastIntentAuthorKind != "human" {
		t.Errorf("captured provenance source=%q author_kind=%q, want claude/human", fs.lastIntentSource, fs.lastIntentAuthorKind)
	}
	c.GreaterOrEqual(0, fs.lastLatencyMS, "captured latency_ms")
}

func TestMessagesProxySourceHeaderOverridesEntrypoint(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn","usage":{"output_tokens":1}}`)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude"}`))
	req.Header.Set("X-Rafiki-Source", "slack")
	p.ServeHTTP(rec, req)

	assert.NewCollecting(t).Eq("slack", fs.lastIntentSource, "source")
}

func TestMessagesProxyCompleteTurnFailureFallsBackToFailTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	// A successful stream whose completion write fails must not strand the turn
	// as 'pending'; the proxy falls back to FailCompletedTurn so it lands as
	// 'error' with the call's usage.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{completeErr: errors.New("boom: jsonb write failed")}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cfail")
	p.ServeHTTP(rec, req)

	c.Eq(1, fs.completes, "CompleteTurn should have been attempted once, got")
	c.Eq(1, fs.fails, "FailCompletedTurn fallback should fire on completion failure, got fails=")
}

func TestMessagesProxyAppendFailureFallsBackToFailTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	// A successful stream whose completion transaction fails must not strand the
	// turn as 'pending'; the proxy falls back to FailCompletedTurn so it lands as
	// 'error'.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{appendErr: fmt.Errorf("append response: conversation c: %w", store.ErrLeaseLost)}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cappend")
	p.ServeHTTP(rec, req)

	c.Eq(1, fs.fails, "FailCompletedTurn fallback should fire on a completion failure, got fails=")
	c.StrContains(fs.lastFailMsg, "capture completion failed:", "fail message")
}

// A DecomposeRequest failure reaches the turn as an errored turn, not a log
// line.
func TestMessagesProxyDecomposeCollisionFailsTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{decomposeErr: fmt.Errorf("decompose: attach: %w", store.ErrLeaseLost)}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cdecomp")
	p.ServeHTTP(rec, req)

	c.Eq(1, fs.fails, "FailCompletedTurn calls")
	c.StrContains(fs.lastFailMsg, "capture completion failed:", "fail message")
	c.StrContains(fs.lastFailMsg, store.ErrLeaseLost.Error(), "fail message carries the capture error")
}

// A completion transaction that fails loses the call's record, so the failure
// path must keep what cannot be re-derived: the usage the provider billed, the
// thread identity, and the request nodes (the last call of a session has no
// later call to re-send them).
func TestMessagesProxyCompletionFailureKeepsUsageThreadAndPrompt(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	// The first DecomposeRequest is the completion's own; it fails, so the
	// completion fails. The failure path's second call succeeds, which is what
	// makes the request nodes' fate visible in the call log rather than an
	// instant second failure.
	fs := &fakeProxyStore{decomposeErrOnce: errors.New("db down")}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cpartial")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Eq(1, fs.failCompleted, "FailCompletedTurn calls")
	c.Eq(int64(5), fs.lastFailCompleted.InputTokens, "usage recorded on the failed completion, input tokens")
	c.Eq(int64(9), fs.lastFailCompleted.OutputTokens, "usage recorded on the failed completion, output tokens")
	c.StrContains(fs.lastFailMsg, "capture completion failed:", "fail message")
	c.EqDeep([]string{"FailCompletedTurn", "RecordThread", "DecomposeRequest"}, tailOf(fs.calls, 3), "failure path order")
	c.NotEmpty(fs.lastIntentPrefixKey)
	c.Eq(fs.lastIntentPrefixKey, fs.lastFallbackPrefixKey, "completion failure preserves the intent key")
}

// The failed completion's own fallback: a FailCompletedTurn that cannot write
// still leaves the turn errored through FailTurn.
func TestMessagesProxyCompletionFailureFallsBackToFailTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{
		appendErr:        errors.New("append: lease lost"),
		failCompletedErr: errors.New("fail-completed-turn: row gone"),
	}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cfallback")
	p.ServeHTTP(rec, req)

	// The usage-bearing write is retried before anything falls back, so a
	// permanently failing store reaches the status-only write twice over.
	c.Eq(2, fs.failCompleted, "FailCompletedTurn calls, calls = %v", fs.calls)
	c.True(indexOf(fs.calls, "FailTurn") > indexOf(fs.calls, "FailCompletedTurn"),
		"FailTurn must follow FailCompletedTurn, calls = %v", fs.calls)
}

// A transient failure of the usage-bearing write is retried: usage is the one
// thing a status-only fallback would silently lose, and the provider billed it.
func TestMessagesProxyCompletionFailureRetriesTheUsageWrite(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{
		appendErr:            errors.New("append: lease lost"),
		failCompletedErrOnce: errors.New("fail-completed-turn: transient"),
	}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cretry")
	p.ServeHTTP(rec, req)

	c.Eq(2, fs.failCompleted, "the usage write is retried")
	c.Eq(int64(5), fs.lastFailCompleted.InputTokens, "and the retry carries the usage")
	c.Eq(0, countOf(fs.calls, "FailTurn"), "no status-only fallback once the retry lands, calls = %v", fs.calls)
}

// The success tail writes the whole call once: one completion, no failure
// write of any kind.
func TestMessagesProxySuccessIsOneCompletionCall(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-cone")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Eq(1, countOf(fs.calls, "CompleteCapturedTurn"), "completion calls, calls = %v", fs.calls)
	c.Eq(0, countOf(fs.calls, "FailCompletedTurn"), "failed completion calls, calls = %v", fs.calls)
	c.Eq(0, countOf(fs.calls, "FailTurn"), "failed turn calls, calls = %v", fs.calls)
}

// countOf reports how many times name appears in calls.
func countOf(calls []string, name string) int {
	n := 0
	for _, c := range calls {
		if c == name {
			n++
		}
	}
	return n
}

// indexOf reports the first position of name in calls, or -1.
func indexOf(calls []string, name string) int {
	for i, c := range calls {
		if c == name {
			return i
		}
	}
	return -1
}

// tailOf returns the last n entries of calls (all of them when it is shorter).
func tailOf(calls []string, n int) []string {
	if len(calls) <= n {
		return calls
	}
	return calls[len(calls)-n:]
}

// An upstream-failed turn whose request rows cannot be stored keeps the
// upstream reason and adds the capture failure to the turn error.
func TestMessagesProxyUpstreamErrorDecomposeFailureReachesTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"nope"}}`))
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{decomposeErr: fmt.Errorf("decompose: attach: %w", store.ErrLeaseLost)}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-uedecomp")
	p.ServeHTTP(rec, req)

	c.NotEmpty(fs.lastIntentPrefixKey)
	c.Eq(fs.lastIntentPrefixKey, fs.lastFallbackPrefixKey, "HTTP error decomposition preserves the intent key")
	c.Require().Eq(2, fs.fails, "FailTurn calls: upstream reason, then the capture failure")
	c.StrContains(fs.lastFailMsg, "upstream status 400", "final reason keeps the upstream failure")
	c.StrContains(fs.lastFailMsg, "decompose request failed:", "final reason names the capture failure")
}

func TestMessagesProxyFailsTurnOnUpstreamError(t *testing.T) {
	c := assert.NewCollecting(t)
	// Upstream returns a non-2xx with no failover configured: the turn must be
	// recorded as failed, never completed.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"api_error"}}`)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs // inject fake

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-err")
	p.ServeHTTP(rec, req)

	c.Eq(http.StatusInternalServerError, rec.Code, "status")
	// A non-envelope error body must reach the client byte-for-byte unmangled
	// (surfaceProviderError returns false → passthrough).
	c.Eq(`{"type":"error","error":{"type":"api_error"}}`, rec.Body.String(), "client body")
	if fs.fails != 1 || fs.completes != 0 {
		t.Errorf("capture: fails=%d completes=%d, want 1/0", fs.fails, fs.completes)
	}
	// The failure reason must carry the upstream error body, not just the status,
	// so a failed turn is diagnosable from the capture store alone.
	c.StrContains(fs.lastFailMsg, "upstream status 500", "fail msg")
	c.StrContains(fs.lastFailMsg, `"api_error"`, "fail msg")
	// The request is decomposed even on failure, so the messages that triggered
	// the error are recorded.
	c.Eq(1, fs.decomposes, "decomposes")
}

func TestMessagesProxyMalformedSuccessBecomes502(t *testing.T) {
	c := assert.NewCollecting(t)
	// The OpenRouter shared-pool failure that motivated the guard: a streaming
	// request gets HTTP 200 with a plain-text gateway error body. Forwarding
	// that hands the client an unparseable "success" it cannot retry — surface
	// it as the upstream failure it is, with the body preserved everywhere.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "error code: 521")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs // inject fake

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	p.ServeHTTP(rec, req)

	c.Eq(http.StatusBadGateway, rec.Code, "status")
	// The client gets an Anthropic-style error envelope whose message carries
	// the upstream body, so the failure is displayable and diagnosable.
	body := rec.Body.String()
	c.False(!strings.Contains(body, `"type":"error"`) || !strings.Contains(body, "error code: 521"), "client body = %q, want an error envelope containing the upstream body", body)
	c.StrContains(rec.Header().Get("Content-Type"), "application/json", "content-type")
	if fs.fails != 1 || fs.completes != 0 {
		t.Errorf("capture: fails=%d completes=%d, want 1/0", fs.fails, fs.completes)
	}
	if !strings.Contains(fs.lastFailMsg, "text/plain") || !strings.Contains(fs.lastFailMsg, "error code: 521") {
		t.Errorf("fail msg = %q, want the content type and the upstream body", fs.lastFailMsg)
	}
}

func TestMessagesProxyNonStreamJSON200PassesThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	// The guard must not mangle a legitimate non-streaming response: no
	// "stream" in the request → a JSON 200 is the expected shape.
	msg := `{"id":"msg_1","type":"message","role":"assistant","model":"claude","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, msg)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude"}`))
	p.ServeHTTP(rec, req)

	c.Eq(http.StatusOK, rec.Code, "status")
	c.Eq(msg, rec.Body.String(), "body mutated:\n got")
}

func TestBoundedErrorBody(t *testing.T) {
	c := assert.NewCollecting(t)
	c.Eq("", boundedErrorBody([]byte("   ")), "blank body =>")
	c.Eq(`{"e":1}`, boundedErrorBody([]byte(`{"e":1}`)), "small body =>")
	// An oversized body whose byte cut lands mid multi-byte rune must still be
	// valid UTF-8 (3-byte '€' guarantees the 8 KiB offset splits a rune).
	out := boundedErrorBody([]byte(strings.Repeat("€", 3000)))
	c.True(utf8.ValidString(out), "truncated output is not valid UTF-8")
	if !strings.HasSuffix(out, "…(truncated)") {
		t.Errorf("want truncation marker, got tail %q", out[len(out)-16:])
	}
}

func TestSurfaceProviderError(t *testing.T) {
	innerRaw := `{"error":{"message":"Unsupported value: 'high' is not supported with the 'gpt-5-codex' model. Supported values are: 'medium'.","param":"text.verbosity","code":"unsupported_value"}}`
	envelope, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message":  "Provider returned error",
		"metadata": map[string]any{"raw": innerRaw, "provider_name": "OpenAI"},
	}})
	rawNotJSON, _ := json.Marshal(map[string]any{"error": map[string]any{
		"metadata": map[string]any{"raw": "not json"},
	}})

	cases := []struct {
		name         string
		in           []byte
		wantOK       bool
		wantContains string
	}{
		{"openrouter envelope", envelope, true, "OpenAI: Unsupported value: 'high'"},
		{"plain anthropic error", []byte(`{"type":"error","error":{"type":"api_error","message":"overloaded"}}`), false, ""},
		{"no metadata.raw", []byte(`{"error":{"message":"x","metadata":{"provider_name":"OpenAI"}}}`), false, ""},
		{"malformed body", []byte(`not json`), false, ""},
		{"raw not json", rawNotJSON, false, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			out, ok := surfaceProviderError(c.in)
			ck.Require().Eq(c.wantOK, ok, "ok")
			ck.False(ok && !strings.Contains(string(out), c.wantContains), "out = %s, want it to contain %q", out, c.wantContains)
		})
	}
}

func TestMessagesProxySurfacesProviderErrorToClient(t *testing.T) {
	c := assert.NewCollecting(t)
	// OpenRouter buries the provider's real error in error.metadata.raw and shows
	// only "Provider returned error" at the top level. The proxy must lift the
	// real message so a client displaying error.message (Claude Code) sees it.
	innerRaw := `{"error":{"message":"Unsupported value: 'high' is not supported with the 'gpt-5-codex' model. Supported values are: 'medium'.","param":"text.verbosity","code":"unsupported_value"}}`
	envBytes, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message":  "Provider returned error",
		"code":     400,
		"metadata": map[string]any{"raw": innerRaw, "provider_name": "OpenAI"},
	}})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(envBytes)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "sess-surface")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusBadRequest, rec.Code, "status")
	var got struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	c.Require().NoError(json.Unmarshal(rec.Body.Bytes(), &got), "client body not JSON")
	c.False(!strings.Contains(got.Error.Message, "OpenAI:") || !strings.Contains(got.Error.Message, "gpt-5-codex"), "client error.message = %q, want the provider detail surfaced", got.Error.Message)
	// Content-Length must match the rewritten body, not the upstream's.
	cl := rec.Header().Get("Content-Length")
	c.Eq(fmt.Sprint(rec.Body.Len()), cl, "Content-Length = %q, want %d", cl, rec.Body.Len())
	// Capture still records the failure (with the original raw body) and
	// decomposes the request.
	if fs.fails != 1 || fs.decomposes != 1 {
		t.Errorf("fails=%d decomposes=%d, want 1/1", fs.fails, fs.decomposes)
	}
	c.StrContains(fs.lastFailMsg, "unsupported_value", "fail msg")
}

func TestHandleUpstreamErrorContentEncoding(t *testing.T) {
	// A rewritten (surfaced) error body is plaintext, so an upstream
	// Content-Encoding must be dropped or the client mis-decodes it; a passthrough
	// (non-envelope) body keeps upstream's encoding. `br` is used because Go's
	// transport passes it through untouched (it only auto-decodes the gzip it
	// requests), so the strip logic is what's exercised.
	innerRaw := `{"error":{"message":"boom","code":"unsupported_value"}}`
	envBytes, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message":  "Provider returned error",
		"metadata": map[string]any{"raw": innerRaw, "provider_name": "OpenAI"},
	}})

	cases := []struct {
		name         string
		body         []byte
		wantEncoding string // expected client-facing Content-Encoding
	}{
		{"surfaced rewrite drops encoding", envBytes, ""},
		{"passthrough preserves encoding", []byte(`{"type":"error","error":{"type":"api_error"}}`), "br"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "br")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write(tc.body)
			}))
			defer upstream.Close()

			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
			p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
			p.store = &fakeProxyStore{}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
			p.ServeHTTP(rec, req)

			c.Require().Eq(http.StatusBadRequest, rec.Code, "status")
			c.Eq(tc.wantEncoding, rec.Header().Get("Content-Encoding"), "Content-Encoding")
		})
	}
}

func TestMessagesProxyFailsOverToOpenRouter(t *testing.T) {
	c := assert.NewCollecting(t)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(529) // overloaded
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// OpenRouter authenticates via Authorization: Bearer, not x-api-key.
		c.Eq("Bearer or-key", r.Header.Get("Authorization"), "OR auth")
		c.Eq("", r.Header.Get("x-api-key"), "OR should not receive x-api-key, got")
		c.Eq("https://github.com/graveland/rafiki", r.Header.Get("Referer"), "OR Referer")
		c.Eq("rafiki", r.Header.Get("X-Openrouter-Title"), "OR X-OpenRouter-Title")
		c.NotEq("", r.Header.Get("x-session-id"), "OR x-session-id is empty")
		// Source defaults to "claude" when unset → no categories.
		c.Eq("", r.Header.Get("X-Openrouter-Categories"), "OR X-OpenRouter-Categories")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs
	p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	p.ServeHTTP(rec, req)

	c.StrContains(rec.Body.String(), "message_stop", "client did not get the OR stream")
	c.Eq("openrouter", fs.lastUpstream, "captured upstream")

	// rafiki-claude source → categories header expected.
	catsSeen := false
	orSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Openrouter-Categories"); got == "cli-agent" {
			catsSeen = true
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_stop\n"+
			`data: {"type":"message_stop"}`+"\n\n")
	})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	req2.Header.Set("X-Rafiki-Source", "rafiki-claude")
	p.ServeHTTP(rec2, req2)
	c.True(catsSeen, "OR X-OpenRouter-Categories missing; want cli-agent when source is rafiki-claude")
}

// A retryable primary failure (5xx/429) is retried against the primary per
// routing.RetryBackoffs before failing over; a primary that recovers within
// the retry budget never reaches OpenRouter.
func TestMessagesProxyRetriesPrimaryBeforeFailover(t *testing.T) {
	c := assert.NewCollecting(t)
	orig := routing.RetryBackoffs
	routing.RetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	defer func() { routing.RetryBackoffs = orig }()

	var primaryCalls int
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCalls++
		if primaryCalls < 3 {
			w.WriteHeader(529) // overloaded — retryable
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("openrouter must not be called when the primary recovers within the retry budget")
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs
	p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	p.ServeHTTP(rec, req)

	c.Eq(3, primaryCalls, "primary calls")
	c.StrContains(rec.Body.String(), "message_stop", "client did not get the primary's stream")
	c.Eq("anthropic", fs.lastUpstream, "captured upstream")
}

// A primary that stays down through the entire retry budget still fails over
// to OpenRouter, after exhausting all configured retries.
func TestMessagesProxyFailsOverAfterExhaustingRetries(t *testing.T) {
	c := assert.NewCollecting(t)
	orig := routing.RetryBackoffs
	routing.RetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	defer func() { routing.RetryBackoffs = orig }()

	var primaryCalls int
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCalls++
		w.WriteHeader(529) // overloaded — retryable, never recovers
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs
	p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	p.ServeHTTP(rec, req)

	c.Eq(1+len(routing.RetryBackoffs), primaryCalls, "primary calls = %d, want %d (1 initial + %d retries)", primaryCalls, 1+len(routing.RetryBackoffs), len(routing.RetryBackoffs))
	c.StrContains(rec.Body.String(), "message_stop", "client did not get the OR stream")
	c.Eq("openrouter", fs.lastUpstream, "captured upstream")
}

// An out-of-credit primary (a 400, so not retryable by status) fails over to
// OpenRouter immediately — no retry burst against an account that cannot pay
// for the request — and trips the breaker so the next request skips the
// primary entirely.
func TestMessagesProxyFailsOverWhenPrimaryOutOfCredit(t *testing.T) {
	c := assert.NewCollecting(t)
	orig := routing.RetryBackoffs
	routing.RetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	defer func() { routing.RetryBackoffs = orig }()

	var primaryCalls int
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCalls++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}`)
	}))
	defer primary.Close()
	var orCalls int
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		orCalls++
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs
	breaker := routing.NewBreaker(15 * time.Minute)
	p.SetFallback("or-key", orSrv.URL, breaker)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	p.ServeHTTP(rec, req)

	c.Eq(1, primaryCalls, "primary calls")
	c.StrContains(rec.Body.String(), "message_stop", "client did not get the OR stream")
	c.Eq("openrouter", fs.lastUpstream, "captured upstream")
	c.True(breaker.Open(), "breaker must be open after an out-of-credit primary rejection")

	// Breaker now open: the next request skips the primary entirely.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	p.ServeHTTP(rec2, req2)
	c.Eq(1, primaryCalls, "primary calls")
	c.Eq(2, orCalls, "openrouter calls")
}

// The failover answers the turn, so the primary running out of credit never
// reaches a failed-turn site: it must still be counted, because it is exactly
// the failure an operator has to be told about.
func TestMessagesProxyCountsAMaskedOutOfCreditPrimary(t *testing.T) {
	c := assert.NewAborting(t)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}`)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "", nil, logger)
	p.store = &fakeProxyStore{}
	p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))
	m := NewMetrics(prometheus.NewRegistry())
	p.metrics = m

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`)))

	c.StrContains(rec.Body.String(), "message_stop", "the failover answered the client")
	c.Eq(1.0, testutil.ToFloat64(m.llmErrors.WithLabelValues("proxy", "anthropic", "usage_limit")), "the masked primary failure is counted")
	c.Eq(0.0, testutil.ToFloat64(m.turns.WithLabelValues("openrouter", "error", "anthropic")), "and the turn itself succeeded")
}

// A refused key is surfaced to the client verbatim (it is not failover-worthy)
// and counted as an auth failure.
func TestMessagesProxyCountsARefusedKeyAsAuth(t *testing.T) {
	c := assert.NewAborting(t)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`)
	}))
	defer primary.Close()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "", nil, logger)
	p.store = &fakeProxyStore{}
	m := NewMetrics(prometheus.NewRegistry())
	p.metrics = m

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`)))

	c.Eq(http.StatusUnauthorized, rec.Code, "surfaced verbatim")
	c.Eq(1.0, testutil.ToFloat64(m.llmErrors.WithLabelValues("proxy", "anthropic", "auth")), "counted as auth")
}

// An ordinary 400 is neither retryable nor failover-worthy: it is the caller's
// own bad request, so it must be surfaced verbatim rather than re-sent to a
// second provider that would reject it identically.
func TestMessagesProxyOrdinaryBadRequestDoesNotFailOver(t *testing.T) {
	c := assert.NewCollecting(t)
	const badReq = `{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: must be greater than or equal to 1"}}`
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, badReq)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("openrouter must not be called for an ordinary bad request")
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs
	breaker := routing.NewBreaker(15 * time.Minute)
	p.SetFallback("or-key", orSrv.URL, breaker)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5-20251001","stream":true}`))
	p.ServeHTTP(rec, req)

	c.Eq(http.StatusBadRequest, rec.Code, "status")
	// The body must survive the classification peek intact.
	c.Eq(badReq, rec.Body.String(), "client body")
	c.False(breaker.Open(), "breaker must stay closed on a caller-caused 400")
}

func TestMessagesProxySlashRoutesDirectToOpenRouter(t *testing.T) {
	c := assert.NewCollecting(t)
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("primary must not be called for slash model")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// OpenRouter authenticates via Authorization: Bearer, not x-api-key.
		c.Eq("Bearer or-key", r.Header.Get("Authorization"), "OR auth")
		c.Eq("", r.Header.Get("x-api-key"), "OR should not receive x-api-key, got")
		orBody, _ := io.ReadAll(r.Body)
		c.Eq("openai/gpt-4o", modelOf(t, orBody), "OR received model")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"marker":"from-openrouter","type":"message","stop_reason":"end_turn","usage":{"output_tokens":3}}`)
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", primary.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs
	p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
		`{"model":"openai/gpt-4o","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer client-token")
	p.ServeHTTP(rec, req)

	c.StrContains(rec.Body.String(), "from-openrouter", "client did not get the OR response")
	c.Eq("openrouter", fs.lastUpstream, "captured upstream")
}

// No model line is pinned by the daemon any more: a caller-supplied provider
// object reaches OpenRouter exactly as written, and a request that carries
// none gets no provider object invented for it.
func TestMessagesProxyCallerProviderReachesOpenRouter(t *testing.T) {
	c := assert.NewCollecting(t)
	var orBodies [][]byte
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		orBodies = append(orBodies, b)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn","usage":{"output_tokens":3}}`)
	}))
	defer orSrv.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", "http://unused-primary", "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = &fakeProxyStore{}
	p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))

	send := func(body string) {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer client-token")
		p.ServeHTTP(rec, req)
	}
	send(`{"model":"z-ai/glm-5.2","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`)
	send(`{"model":"z-ai/glm-5.2","provider":{"only":["baseten"]},"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`)
	send(`{"model":"openai/gpt-4o","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`)
	c.Require().Len(orBodies, 3, "OpenRouter received %d requests, want 3", len(orBodies))

	providerOf := func(body []byte) map[string]any {
		t.Helper()
		var payload map[string]any
		c.Require().NoError(json.Unmarshal(body, &payload), "unmarshal OR body")
		prov, _ := payload["provider"].(map[string]any)
		return prov
	}
	c.Nil(providerOf(orBodies[0]), "no caller provider and no built-in pin: only=%v", providerOf(orBodies[0]))
	if prov := providerOf(orBodies[1]); fmt.Sprintf("%v", prov["only"]) != "[baseten]" {
		t.Errorf("caller-supplied provider must pass through, got %v", prov)
	}
	c.Nil(providerOf(orBodies[2]), "undeclared model must carry no provider, got")
}

// TestDoOpenRouterMergesIgnoreList proves an ejected provider reaches the wire
// as provider.ignore, AND that it survives a caller-supplied provider object.
// The union is deliberate: a budget guard any caller can switch off by sending
// its own provider block is not a guard. Contrast with the caller/spec layers,
// where an explicit `only` legitimately skips the merge — the guard's ignore
// list is not a preference and must not be switchable off the same way.
func TestDoOpenRouterMergesIgnoreList(t *testing.T) {
	g := routing.NewProviderGuard(routing.DefaultEjectTTL, slog.New(slog.DiscardHandler))
	now := time.Now()
	for range 6 {
		g.Observe(now, routing.Observation{
			Provider: "CoreWeave", Model: "deepseek/deepseek-v4-pro", Conversation: "c1",
			PrefixHash: "h1", InputTokens: 50000, CacheReadTokens: 0,
		})
	}

	for _, tc := range []struct {
		name string
		body string
	}{
		{"no caller provider block", `{"model":"deepseek/deepseek-v4-pro","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`},
		{"caller supplied provider block", `{"model":"deepseek/deepseek-v4-pro","provider":{"only":["novita"]},"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			var got map[string]any
			orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewDecoder(r.Body).Decode(&got)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"type":"message","model":"deepseek/deepseek-v4-pro","stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1},"provider":"Novita"}`)
			}))
			defer orSrv.Close()

			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
			p := NewMessagesProxy(nil, nil, "real-key", "http://unused-primary", "" /*defaultModel*/, nil /*catalog*/, logger)
			p.store = &fakeProxyStore{}
			p.SetFallback("or-key", orSrv.URL, routing.NewBreaker(15*time.Minute))
			p.SetProviderGuard(g)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer client-token")
			p.ServeHTTP(rec, req)

			prov, _ := got["provider"].(map[string]any)
			ignore, _ := prov["ignore"].([]any)
			c.False(len(ignore) != 1 || ignore[0] != "coreweave", "provider.ignore = %v, want [coreweave]; full provider block = %v", ignore, prov)
			if strings.Contains(tc.name, "caller supplied") {
				only, _ := prov["only"].([]any)
				c.False(len(only) != 1 || only[0] != "novita", "caller-supplied provider fields must survive the merge, got %v", prov)
			}
		})
	}
}

// A slash model on a proxy with no OpenRouter key returns 502 AND must resolve
// the turn it began, or the row is stranded 'pending' forever (a false orphan).
func TestMessagesProxySlashWithoutOpenRouterFailsTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", "http://unused", "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs // capturing, but no setFallback -> orKey == ""

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
		`{"model":"openai/gpt-4o","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer client-token")
	p.ServeHTTP(rec, req)

	c.Eq(http.StatusBadGateway, rec.Code, "status")
	c.StrContains(rec.Body.String(), "openai/gpt-4o", "body should name the model, got")
	if fs.intents != 1 || fs.fails != 1 || fs.completes != 0 {
		t.Errorf("intents=%d fails=%d completes=%d, want 1/1/0 (turn must be failed, not stranded)", fs.intents, fs.fails, fs.completes)
	}
}

func TestProxyResolveModel(t *testing.T) {
	c := assert.NewCollecting(t)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	cat := routing.NewModelCatalog(nil, time.Minute, logger)
	p := &MessagesProxy{logger: logger, catalog: cat, defaultModel: "anthropic/haiku-latest"}
	// Seed the catalog via its test hook instead of the network:
	cat.SeedForTest([]routing.CatalogEntry{
		{ID: "anthropic/claude-haiku-4.5", Created: 1},
		{ID: "anthropic/claude-sonnet-5", Created: 2},
		{ID: "moonshotai/kimi-k3", Created: 3},
	})

	// empty model -> default (anthropic/haiku-latest) -> concrete anthropic id
	body, resolved, _, err := p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), parsed(t, []byte(`{"max_tokens":1,"messages":[]}`)))
	c.Require().NoError(err, "empty->default errored")
	c.Eq("claude-haiku-4-5", modelOf(t, body.Raw()), "empty->default")
	c.Eq("claude-haiku-4-5", resolved, "empty->default resolved")
	// explicit anthropic/sonnet-latest -> concrete
	body, resolved, _, err = p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), parsed(t, []byte(`{"model":"anthropic/sonnet-latest","max_tokens":1}`)))
	c.Require().NoError(err, "anthropic/sonnet-latest errored")
	c.Eq("claude-sonnet-5", modelOf(t, body.Raw()), "anthropic/sonnet-latest")
	c.Eq("claude-sonnet-5", resolved, "anthropic/sonnet-latest resolved")
	// concrete id -> untouched
	body, resolved, _, err = p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), parsed(t, []byte(`{"model":"claude-opus-4-8"}`)))
	c.Require().NoError(err, "concrete errored")
	c.Eq("claude-opus-4-8", modelOf(t, body.Raw()), "concrete")
	c.Eq("claude-opus-4-8", resolved, "concrete resolved")
	// a short name is not a built-in alias: it passes through untouched even
	// though the catalog contains the model line it spells
	body, resolved, _, err = p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), parsed(t, []byte(`{"model":"kimi-k3","max_tokens":1}`)))
	c.Require().NoError(err, "kimi-k3 errored")
	c.Eq("kimi-k3", modelOf(t, body.Raw()), "kimi-k3")
	c.Eq("kimi-k3", resolved, "kimi-k3 resolved")
	// a "<family>-latest" the catalog can't resolve -> error (no hardcoded fallback)
	if _, _, _, err = p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), parsed(t, []byte(`{"model":"anthropic/opus-latest"}`))); err == nil {
		t.Error("anthropic/opus-latest absent from catalog must error")
	}
	// malformed body -> best-effort passthrough, no error. Parse still answers a
	// usable Request for it, which is what keeps the forward path intact.
	garbage := []byte(`not json`)
	unparsable, perr := anthropicreq.Parse(garbage)
	c.Require().Error(perr, "a malformed body must report its decode failure")
	body, resolved, _, err = p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), unparsable)
	c.False(err != nil || resolved != "" || string(body.Raw()) != string(garbage), "malformed body = (%q,%q,%v), want passthrough+empty+nil", body.Raw(), resolved, err)
}

// A rewritten body keeps every field it did not touch byte-exact in value:
// the rewrite decodes only the top-level keys, so an integer past 2^53 is not
// rounded through float64 and nested content comes back unchanged.
func TestProxyResolveModelPreservesUntouchedFields(t *testing.T) {
	c := assert.NewCollecting(t)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	cat := routing.NewModelCatalog(nil, time.Minute, logger)
	p := &MessagesProxy{logger: logger, catalog: cat, defaultModel: "anthropic/haiku-latest"}
	cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-sonnet-5", Created: 2}})

	in := `{"model":"anthropic/sonnet-latest","seed":9007199254740993,"metadata":{"user_id":"u"},` +
		`"messages":[{"role":"user","content":[{"type":"text","text":"a < b & \"c\""}]}]}`
	body, resolved, _, err := p.resolveAndAdapt(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), parsed(t, []byte(in)))
	c.Require().NoError(err, "resolveAndAdapt")
	c.Eq("claude-sonnet-5", resolved, "resolved")
	c.StrContains(string(body.Raw()), `"seed":9007199254740993`, "an integer past 2^53 must survive")

	var got, want map[string]any
	c.Require().NoError(json.Unmarshal(body.Raw(), &got), "decode rewritten body")
	c.Require().NoError(json.Unmarshal([]byte(in), &want), "decode input")
	want["model"] = "claude-sonnet-5"
	c.EqDeep(want, got, "only the model changes")
}

// End-to-end: a real proxied turn decomposes into conversation_message rows
// (user + assistant) and records one turn row beside them, instead of a turn
// carrying the bulky full-request JSONB.
func TestProxy_DecomposesConversation(t *testing.T) {
	c := assert.NewCollecting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Require().Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is")
		t.Skip("RAFIKI_TEST_DSN not set; skipping integration test")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	c.Require().NoError(err)
	t.Cleanup(admin.Close)
	name := fmt.Sprintf("rafiki_decompose_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)") })
	cfg, err := pgxpool.ParseConfig(dsn)
	c.Require().NoError(err)
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	c.Require().NoError(err)
	t.Cleanup(pool.Close)
	c.Require().NoError(store.Migrate(ctx, pool))

	cs := capture.NewCaptureStore(pool)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"role":"assistant","content":[{"type":"text","text":"hi back"}],` +
			`"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}}`))
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(cs, nil, "key", upstream.URL, "claude", nil, logger)

	body := `{"model":"claude","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set("X-Rafiki-Session", "sess-decompose-1")
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, req)
	c.Require().Eq(http.StatusOK, rec.Code, "status = %d, body=%s", rec.Code, rec.Body.String())

	// user message + assistant response decomposed, one turn row beside them
	var msgs int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.conversation_message`).Scan(&msgs))
	c.Eq(2, msgs, "conversation_message count")
	var turns int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.conversation_turn`).Scan(&turns))
	c.Eq(1, turns, "turn count")
}

func modelOf(t *testing.T, body []byte) string {
	t.Helper()
	var m struct {
		Model string `json:"model"`
	}
	assert.NewAborting(t).NoError(json.Unmarshal(body, &m), "unmarshal")
	return m.Model
}

func TestMessagesProxyAdaptsEffort(t *testing.T) {
	cases := []struct {
		name       string
		model      string
		reqEffort  string // "" means no output_config
		wantEffort string // "" means output_config/effort absent on the wire
		rawReqBody string // if set, used verbatim in place of the model/reqEffort construction
	}{
		{"clamp high to medium", "openai/gpt-5-codex", "high", "medium", ""},
		{"already allowed untouched", "openai/gpt-5-codex", "medium", "medium", ""},
		{"strip on empty set", "vendor/rejects-effort", "high", "", ""},
		{"passthrough when absent", "vendor/unmapped", "high", "high", ""},
		{"mapped model, no output_config at all", "openai/gpt-5-codex", "", "", ""},
		{"mapped model, output_config present without effort key", "openai/gpt-5-codex", "", "", `{"model":"openai/gpt-5-codex","stream":true,"output_config":{"other_field":true}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			var gotEffort string
			var sawOutputConfig bool
			or := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				var m map[string]any
				_ = json.Unmarshal(body, &m)
				if oc, ok := m["output_config"].(map[string]any); ok {
					sawOutputConfig = true
					gotEffort, _ = oc["effort"].(string)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
			}))
			defer or.Close()

			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
			p := NewMessagesProxy(nil, nil, "real-key", "http://unused.example", "" /*default*/, nil /*catalog*/, logger)
			p.SetFallback("or-key", or.URL, nil) // slash ids route here
			// Pre-seed the runtime cache to exercise proactive clamping (the
			// learn-from-rejection path is covered by TestMessagesProxyEffortRetry).
			p.effortCache.Learn("openai/gpt-5-codex", []string{"medium"})
			p.effortCache.Learn("vendor/rejects-effort", []string{})

			reqBody := tc.rawReqBody
			if reqBody == "" {
				reqBody = `{"model":"` + tc.model + `","stream":true}`
				if tc.reqEffort != "" {
					reqBody = `{"model":"` + tc.model + `","stream":true,"output_config":{"effort":"` + tc.reqEffort + `"}}`
				}
			}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(reqBody))
			p.ServeHTTP(rec, req)

			c.Require().Eq(http.StatusOK, rec.Code, "status = %d, body=%s", rec.Code, rec.Body.String())
			if tc.wantEffort == "" {
				c.False(sawOutputConfig && gotEffort != "", "effort should be stripped, upstream saw %q", gotEffort)
			} else if gotEffort != tc.wantEffort {
				t.Errorf("upstream effort = %q, want %q", gotEffort, tc.wantEffort)
			}
		})
	}
}

// TestMessagesProxyEffortRetry covers the learn-from-rejection path: a cold
// cache sends the client's effort, the upstream rejects it enumerating the
// allowed set, and the proxy learns, clamps, and retries once — then clamps
// proactively on the next request without a second rejection.
func TestMessagesProxyEffortRetry(t *testing.T) {
	innerRaw := `{"error":{"message":"Unsupported value: 'high' is not supported with the 'gpt-5-codex' model. Supported values are: 'medium'.","param":"text.verbosity","code":"unsupported_value"}}`
	envBytes, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message":  "Provider returned error",
		"metadata": map[string]any{"raw": innerRaw, "provider_name": "OpenAI"},
	}})

	var mu sync.Mutex
	var efforts []string // effort seen by the upstream, per request
	or := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(body, &m)
		eff := ""
		if oc, ok := m["output_config"].(map[string]any); ok {
			eff, _ = oc["effort"].(string)
		}
		mu.Lock()
		efforts = append(efforts, eff)
		mu.Unlock()
		if eff == "high" { // reject exactly what the model can't do
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write(envBytes)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer or.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", "http://unused.example", "" /*default*/, nil /*catalog*/, logger)
	p.SetFallback("or-key", or.URL, nil) // slash ids route here

	do := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages",
			strings.NewReader(`{"model":"openai/gpt-5-codex","stream":true,"output_config":{"effort":"high"}}`))
		p.ServeHTTP(rec, req)
		return rec
	}

	if rec := do(); rec.Code != http.StatusOK { // cold: reject -> learn -> clamp -> retry -> 200
		t.Fatalf("first request: status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec := do(); rec.Code != http.StatusOK { // warm: proactively clamped, no rejection
		t.Fatalf("second request: status = %d, body=%s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{"high", "medium", "medium"} // req1 high (rejected), req1-retry medium, req2 medium
	assert.NewCollecting(t).EqDiff(want, efforts, "upstream efforts")
}

// ConversationTokens satisfies proxyStore. Returns a fixed two-model rollup so
// the cost-logging path is exercised with a conversation that changed models
// mid-flight — the case a flat SUM would price wrong.
func (s *fakeProxyStore) ConversationTokens(context.Context, string) ([]capture.ModelTokens, error) {
	return s.convTokens, nil
}

func (s *fakeProxyStore) MessagesSince(_ context.Context, _ string, since time.Time) ([]*conv.Node, error) {
	s.sinceCalls++
	s.lastSince = since
	return s.sinceRows, s.sinceErr
}

// TestCostFieldsPricesTurnAndConversation proves the log line carries both
// numbers, that the running total includes the turn being logged (which is not
// yet in the store when this runs), and that a conversation spanning two models
// prices each at its own rate rather than billing everything at one.
func TestCostFieldsPricesTurnAndConversation(t *testing.T) {
	cat := routing.NewModelCatalog(nil, time.Minute, slog.New(slog.DiscardHandler))
	cat.SeedForTest([]routing.CatalogEntry{
		{ID: "anthropic/claude-sonnet-5", Created: 1, Pricing: &routing.ModelPricing{
			PromptUSD: 0.000003, CompletionUSD: 0.000015, CacheReadUSD: 0.0000003, CacheWriteUSD: 0.00000375,
		}},
		{ID: "deepseek/deepseek-v4-pro", Created: 2, Pricing: &routing.ModelPricing{
			PromptUSD: 0.000001, CompletionUSD: 0.000002,
		}},
	})
	fs := &fakeProxyStore{convTokens: []capture.ModelTokens{
		{Model: "claude-sonnet-5", InputTokens: 1_000_000},           // $3.00
		{Model: "deepseek/deepseek-v4-pro", OutputTokens: 1_000_000}, // $2.00
	}}
	p := &MessagesProxy{store: fs, catalog: cat, logger: slog.New(slog.DiscardHandler)}
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

	// This turn: 1M output on sonnet = $15.00. Total = 15 + 3 + 2 = $20.00.
	got := p.costFields(req, "conv-1", "claude-sonnet-5", routing.CapturedUsage{OutputTokens: 1_000_000})
	want := []any{"cost_turn", "15.000000", "cost_total", "20.00"}
	assert.NewCollecting(t).EqDeep(want, got, "costFields")
}

// TestCostFieldsUnpricedModelIsSilent proves an unpriced model logs no cost at
// all. A confident "cost_turn=0.000000" would read as "this turn was free",
// which is a worse answer than saying nothing.
func TestCostFieldsUnpricedModelIsSilent(t *testing.T) {
	cat := routing.NewModelCatalog(nil, time.Minute, slog.New(slog.DiscardHandler))
	cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-sonnet-5", Created: 1}})
	p := &MessagesProxy{store: &fakeProxyStore{}, catalog: cat, logger: slog.New(slog.DiscardHandler)}
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

	assert.NewCollecting(t).Nil(p.costFields(req, "conv-1", "some/unknown-model", routing.CapturedUsage{OutputTokens: 5}), "costFields for an unpriced model")
}

// responsesProxySet is a provider registry with one Responses-kind provider
// ("oa") beside the shipped defaults, so a bare OpenAI id records the shape
// providers.CatalogModelID rewrites and a catalog-shaped id records the shape
// it leaves alone. No network: the catalog is seeded.
func responsesProxySet(t *testing.T) *providers.Set {
	t.Helper()
	set := providers.Default()
	set.Providers["oa"] = providers.Provider{Name: "oa", Kind: providers.KindOpenAIResponses}
	return set
}

// TestCostFieldsPricesResponsesModelByCatalogID proves a proxied turn on a
// Responses-kind provider is priced, not logged as free. The provider serves
// OpenAI models under bare ids ("gpt-6.1-sol") while the catalog indexes
// "openai/gpt-6.1-sol", so a lookup on the raw id misses, and costFields then
// logs NO cost fields at all, which is indistinguishable from a turn that cost
// nothing.
//
// All three arms are covered, because a stored row may hold any of them:
//   - the turn's own model, bare (a fundi-style row) and provider-qualified
//     ("oa/gpt-6.1-sol", what routing.ResolveModel leaves for a spawn that
//     named its provider);
//   - the conversation rollup, priced per row through the same mapping;
//   - an Anthropic turn, unchanged: the mapping must not reach a kind whose
//     ids are already catalog-shaped.
func TestCostFieldsPricesResponsesModelByCatalogID(t *testing.T) {
	c := assert.NewCollecting(t)
	cat := routing.NewModelCatalog(nil, time.Minute, slog.New(slog.DiscardHandler))
	cat.SeedForTest([]routing.CatalogEntry{
		{ID: "openai/gpt-6.1-sol", Created: 1, Pricing: &routing.ModelPricing{
			PromptUSD: 0.000003, CompletionUSD: 0.000015,
		}},
		{ID: "anthropic/claude-sonnet-5", Created: 2, Pricing: &routing.ModelPricing{
			PromptUSD: 0.000003, CompletionUSD: 0.000015,
		}},
		// A 10x decoy under the OPENAI namespace: if the mapping (or the ordering
		// that tries the raw id first) ever prices an Anthropic id by a
		// prefixed candidate, this is what it would bill.
		{ID: "openai/claude-sonnet-5", Created: 3, Pricing: &routing.ModelPricing{
			PromptUSD: 0.00003, CompletionUSD: 0.00015,
		}},
	})
	fs := &fakeProxyStore{convTokens: []capture.ModelTokens{
		{Model: "gpt-6.1-sol", InputTokens: 1_000_000},     // $3.00  (bare)
		{Model: "oa/gpt-6.1-sol", OutputTokens: 500_000},   // $7.50  (qualified)
		{Model: "claude-sonnet-5", InputTokens: 1_000_000}, // $3.00  (unchanged)
	}}
	p := &MessagesProxy{store: fs, catalog: cat, logger: slog.New(slog.DiscardHandler), providerSet: responsesProxySet(t)}
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

	// The turn: 1M output on gpt-6.1-sol = $15.00; total 15 + 3 + 7.5 + 3 = $28.50.
	want := []any{"cost_turn", "15.000000", "cost_total", "28.50"}
	c.EqDeep(want, p.costFields(req, "conv-1", "gpt-6.1-sol", routing.CapturedUsage{OutputTokens: 1_000_000}),
		"bare Responses id")

	// The same model recorded provider-qualified (a spawn given --model
	// oa/gpt-6.1-sol): the second arm, which the mapping alone cannot reach.
	c.EqDeep(want, p.costFields(req, "conv-1", "oa/gpt-6.1-sol", routing.CapturedUsage{OutputTokens: 1_000_000}),
		"provider-qualified Responses id")

	// Anthropic, on a configuration that DOES have a Responses provider: $15.00
	// from anthropic/claude-sonnet-5, never $150.00 from the openai/ decoy.
	got := p.costFields(req, "conv-1", "claude-sonnet-5", routing.CapturedUsage{OutputTokens: 1_000_000})
	if len(got) != 4 {
		t.Fatalf("costFields for an Anthropic turn = %v, want cost_turn and cost_total", got)
	}
	c.EqDeep([]any{"cost_turn", "15.000000"}, got[:2], "Anthropic turn")
	c.Eq("28.50", got[3], "Anthropic turn cost_total")

	// With no registry (the client-driven path) the raw lookup is all there is,
	// and a Responses id stays unpriced: the pre-fix behaviour, which is why the
	// daemon must call SetProviders.
	bare := &MessagesProxy{store: &fakeProxyStore{}, catalog: cat, logger: slog.New(slog.DiscardHandler)}
	c.Nil(bare.costFields(req, "conv-1", "gpt-6.1-sol", routing.CapturedUsage{OutputTokens: 1}), "costFields without a provider registry")
}

// TestCatalogIDsLeavesCatalogShapedProvidersAlone pins the qualified-id arm's
// guard: "openrouter/deepseek/deepseek-chat" names a provider whose ids are
// ALREADY catalog-shaped, so stripping the prefix would offer
// "deepseek/deepseek-chat" (a different candidate, correctly missing here),
// and pricing it would bill an unpriced model at another provider's rate.
func TestCatalogIDsLeavesCatalogShapedProvidersAlone(t *testing.T) {
	c := assert.NewCollecting(t)
	cat := routing.NewModelCatalog(nil, time.Minute, slog.New(slog.DiscardHandler))
	cat.SeedForTest([]routing.CatalogEntry{
		{ID: "deepseek/deepseek-chat", Created: 1, Pricing: &routing.ModelPricing{
			PromptUSD: 0.000001, CompletionUSD: 0.000002,
		}},
	})
	set := providers.Default()
	set.Providers["openrouter"] = providers.Provider{Name: "openrouter", Kind: providers.KindAnthropicOpenRouter}
	p := &MessagesProxy{catalog: cat, logger: slog.New(slog.DiscardHandler), providerSet: set}

	c.EqDeep([]string{"openrouter/deepseek/deepseek-chat"}, p.catalogIDs("openrouter/deepseek/deepseek-chat"),
		"a catalog-shaped provider must add no stripped candidate")
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Nil(p.costFields(req, "conv-1", "openrouter/deepseek/deepseek-chat", routing.CapturedUsage{OutputTokens: 1}),
		"a provider-qualified catalog-shaped id stays unpriced, as before")
}

// TestMessagesProxyCompactionRebases drives the REAL MessagesProxy over
// ServeHTTP against the REAL (Postgres-backed) *capture.CaptureStore — not the
// fakeProxyStore pattern the fixtures above use — because its whole point is
// the wiring: the proxy passing cr.prevMessageID into DecomposeRequest and
// appending the response under the head DecomposeRequest returns. pkg/capture's
// own tests cover the attach decision directly; this one covers the end-to-end
// path ServeHTTP → streamAndCapture → CompleteCapturedTurn
// for a post-compaction request that names the reply it summarised.
//
// The pre-fix behaviour being guarded against: the proxy used to append the
// response at captureRef.nextOrdinal, a request-message count computed
// I/O-free in beginCapture, which for a two-message post-compaction request
// collided with the compaction_summary boundary row and put the response
// before the history instead of after it.
func TestMessagesProxyCompactionRebases(t *testing.T) {
	c := assert.NewCollecting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Require().Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is — the integration job must provide it")
		t.Skip("RAFIKI_TEST_DSN not set; skipping integration test")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	c.Require().NoError(err, "connect")
	t.Cleanup(pool.Close)

	c.Require().NoError(store.Migrate(ctx, pool), "Migrate")

	// Fake Anthropic upstream: a minimal SSE stream, with a distinct response id
	// per request (message_start carries it, and it is what a later request names
	// as its diagnostics.previous_message_id) and input usage; message_delta the
	// stop reason and cumulative output tokens.
	var served atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		id := fmt.Sprintf("msg_proxy_%d", served.Add(1))
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"`+id+`","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = capture.NewCaptureStore(pool) // the REAL store, unlike the fakeProxyStore fixtures

	// Unique per run: EnsureConversationByExternalRef resolves conversations by
	// (external_ref, driven_by), so a fixed string would collide across runs
	// against the shared test DB.
	session := "compaction-test-" + time.Now().Format(time.RFC3339Nano)

	// Turn 1 — the pre-compaction conversation.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[{"role":"user","content":"hello"}]}`))
	req.Header.Set("X-Rafiki-Session", session)
	p.ServeHTTP(rec, req)
	c.Require().Eq(http.StatusOK, rec.Code, "first request: status = %d, body=%s", rec.Code, rec.Body.String())

	// Turn 2 — the post-compaction request, exactly how Claude Code drives the
	// proxy after its own context compaction: the full history is replaced by a
	// summary, and the request names the reply it summarised. Message 0 is the
	// summary, so the named reply is not at the index it occupies in the
	// request; the summary opens a compaction root derived from it. The summary
	// text is the prose Claude Code's real summaries open with: the classifier
	// requires it, and the bare "[summary text]" fixture this test carried
	// before encoded the mis-tagging bug.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,`+
			`"diagnostics":{"previous_message_id":"msg_proxy_1"},`+
			`"messages":[`+
			`{"role":"user","content":[{"type":"text","text":"This session is being continued from a previous conversation that ran out of context. The conversation is summarized below: Analysis: the user asked about the proxy"}]},`+
			`{"role":"user","content":"continue"}]}`))
	req2.Header.Set("X-Rafiki-Session", session)
	p.ServeHTTP(rec2, req2)
	c.Require().Eq(http.StatusOK, rec2.Code, "second request: status = %d, body=%s", rec2.Code, rec2.Body.String())

	// Resolve the conversation the session header created.
	var convID string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT id::text FROM conversations.conversation WHERE external_ref = $1`,
		session).Scan(&convID), "resolve conversation by external_ref %q", session)

	// The pre-compaction history survives: "hello" is still a root, and turn 1's
	// reply is its child, carrying the response id the next request named.
	var helloID string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT id::text FROM conversations.conversation_message
		  WHERE conversation_id=$1::uuid AND content='"hello"'::jsonb AND parent_id IS NULL`,
		convID).Scan(&helloID), `the original "hello" message is no longer a root — pre-compaction history was lost`)
	var reply1 string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT id::text FROM conversations.conversation_message
		  WHERE conversation_id=$1::uuid AND provider_message_id='msg_proxy_1'`,
		convID).Scan(&reply1), "the first response was not stored with its provider id")
	var reply1Parent string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT coalesce(parent_id::text,'') FROM conversations.conversation_message WHERE id=$1::uuid`,
		reply1).Scan(&reply1Parent), "read the first reply's parent")
	c.Eq(helloID, reply1Parent, "the first reply hangs off the first message")

	// The summary is a compaction root derived from the reply the request named,
	// carrying the size of the context it replaced.
	var (
		summaryID string
		derived   string
		inTok     *int64
	)
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT id::text, coalesce(derived_from_id::text,''), input_tokens
		  FROM conversations.conversation_message
		 WHERE conversation_id=$1::uuid AND kind='compaction_summary' AND parent_id IS NULL`,
		convID).Scan(&summaryID, &derived, &inTok), "no compaction root was recorded for the post-compaction request")
	c.Eq(reply1, derived, "the compaction root is derived from the reply the request named")
	c.NotNil(inTok, "the compaction root carries no input_tokens (the replaced-context size)")

	// The continuation is the summary's child, and turn 2's response is the
	// continuation's child — the response lands AFTER the post-compaction
	// history, not at a request-message count that collides with the root.
	var continuation string
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT id::text FROM conversations.conversation_message
		 WHERE conversation_id=$1::uuid AND parent_id=$2::uuid AND role='user'`,
		convID, summaryID).Scan(&continuation), "the continuation message")
	var (
		reply2       string
		reply2Parent string
	)
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT id::text, coalesce(parent_id::text,'') FROM conversations.conversation_message
		 WHERE conversation_id=$1::uuid AND provider_message_id='msg_proxy_2'`,
		convID).Scan(&reply2, &reply2Parent), "the second response was not stored with its provider id")
	c.Eq(continuation, reply2Parent, "the second response hangs off the continuation")

	var nodes int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.conversation_message WHERE conversation_id=$1::uuid`, convID).Scan(&nodes), "count messages")
	c.Eq(5, nodes, "message count")

	// Each turn recorded its response at its node's ordinal, and its request
	// head at the request's last node: the direct witness that the proxy
	// consumed DecomposeRequest's return value rather than a precomputed count.
	rows, err := pool.Query(ctx, `
		SELECT coalesce(t.response_ordinal, -1), coalesce(t.request_head_id::text, '')
		  FROM conversations.conversation_turn t
		 WHERE t.conversation_id=$1::uuid ORDER BY t.created_at, t.id`, convID)
	c.Require().NoError(err, "read turns")
	defer rows.Close()
	type turnRow struct {
		responseOrdinal int
		requestHead     string
	}
	var turns []turnRow
	for rows.Next() {
		var tr turnRow
		c.Require().NoError(rows.Scan(&tr.responseOrdinal, &tr.requestHead), "scan turn")
		turns = append(turns, tr)
	}
	c.Require().NoError(rows.Err(), "read turns")
	c.Require().Len(turns, 2, "turn count")

	var reply1Ordinal, reply2Ordinal int
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT ordinal FROM conversations.conversation_message WHERE id=$1::uuid`, reply1).Scan(&reply1Ordinal), "read reply 1 ordinal")
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT ordinal FROM conversations.conversation_message WHERE id=$1::uuid`, reply2).Scan(&reply2Ordinal), "read reply 2 ordinal")
	c.Eq(reply1Ordinal, turns[0].responseOrdinal, "turn 1 response_ordinal")
	c.Eq(reply2Ordinal, turns[1].responseOrdinal, "turn 2 response_ordinal")
	c.Eq(helloID, turns[0].requestHead, "turn 1 request head")
	c.Eq(continuation, turns[1].requestHead, "turn 2 request head")
}

type fakeRawTrace struct {
	mu       sync.Mutex
	inserted []rawtrace.RawHTTPRequest
}

func (f *fakeRawTrace) Insert(_ context.Context, r rawtrace.RawHTTPRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inserted = append(f.inserted, r)
	return nil
}

func TestRawTraceRecordsAMalformedSuccess(t *testing.T) {
	c := assert.NewCollecting(t)
	// A 2xx wearing the wrong Content-Type is a gateway error page. It is
	// surfaced to the client as a 502 and, before this, recorded nowhere.
	rec := &fakeRawTrace{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("<html>upstream is unwell</html>"))
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = &fakeProxyStore{} // fake makes the turn capturable; only the trace is asserted
	p.SetRawTrace(rec, true)

	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/messages",
		strings.NewReader(`{"model":"claude-sonnet-5","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	p.ServeHTTP(w, req)

	c.Require().Eq(http.StatusBadGateway, w.Code, "status")
	c.Require().Len(rec.inserted, 1, "raw traces recorded = %d, want 1", len(rec.inserted))
	c.StrContains(string(rec.inserted[0].RespBody), "upstream is unwell", "resp body")
}

func TestRawTraceRecordsATruncatedStream(t *testing.T) {
	c := assert.NewCollecting(t)
	// Upstream dies mid-stream: the partial body is the forensic value, and the
	// trace's Error should name the same read failure the turn reason does.
	rec := &fakeRawTrace{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		conn.Close() // cut the stream before message_stop
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs
	p.SetRawTrace(rec, true)

	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/messages",
		strings.NewReader(`{"model":"claude-sonnet-5","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	p.ServeHTTP(w, req)

	// The bytes streamed before the cut were already forwarded, so the client
	// saw a 200 head; the turn must still be failed and the trace still stored.
	c.Require().Eq(http.StatusOK, w.Code, "status")
	if fs.fails != 1 || !strings.Contains(fs.lastFailMsg, "mid-stream read error") {
		t.Fatalf("fail msg = %q, want the mid-stream read error", fs.lastFailMsg)
	}
	c.Require().Len(rec.inserted, 1, "raw traces recorded = %d, want 1", len(rec.inserted))
	c.StrContains(rec.inserted[0].Error, "mid-stream read error", "trace error")
	c.StrContains(string(rec.inserted[0].RespBody), "message_start", "resp body")
}

func TestRawTraceRecordsACaptureParseFailure(t *testing.T) {
	c := assert.NewCollecting(t)
	// A stream the parser cannot reassemble fails the turn; the stored body
	// prefix is the only forensic record of what the upstream actually sent.
	rec := &fakeRawTrace{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "gateway says: nothing resembling an SSE stream here")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs
	p.SetRawTrace(rec, true)

	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/messages",
		strings.NewReader(`{"model":"claude-sonnet-5","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	p.ServeHTTP(w, req)

	c.Require().Eq(http.StatusOK, w.Code, "status")
	if fs.fails != 1 || !strings.Contains(fs.lastFailMsg, "capture parse failed") {
		t.Fatalf("fail msg = %q, want the capture parse failure", fs.lastFailMsg)
	}
	c.Require().Len(rec.inserted, 1, "raw traces recorded = %d, want 1", len(rec.inserted))
	c.StrContains(rec.inserted[0].Error, "capture parse failed", "trace error")
	c.StrContains(string(rec.inserted[0].RespBody), "nothing resembling an SSE stream", "resp body")
}

// TestCapturePersistsAStreamWithAnUnmodellableEvent pins capture as BEST-EFFORT
// on the proxy path. A stream event the codec does not model yet — here a
// content delta type Anthropic could ship tomorrow — must not discard the turn:
// the client already received its bytes, so failing the capture would lose the
// conversation rows, the token usage and the guard's observation, and record a
// billed turn nowhere. The accumulated turn is stored and the anomaly is logged.
func TestCapturePersistsAStreamWithAnUnmodellableEvent(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_anom","type":"message","role":"assistant","content":[],"model":"claude-sonnet-5","usage":{"input_tokens":11,"output_tokens":1}}}`+"\n\n"+
			"event: content_block_start\n"+
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`+"\n\n"+
			"event: content_block_delta\n"+
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`+"\n\n"+
			"event: content_block_delta\n"+
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"future_delta","text":"x"}}`+"\n\n"+
			"event: content_block_stop\n"+
			`data: {"type":"content_block_stop","index":0}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	fs := &fakeProxyStore{}
	// A named caller so the anomaly line's `user` field is the real one, not the
	// anonymous "<unknown>" that would pass for any value.
	p := NewMessagesProxy(nil, staticAuthenticator{id: &Identity{Username: "brent", Via: ProvenanceUser}}, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-5","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Rafiki-Session", "sess-anom")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Eq(0, fs.fails, "a skipped stream event must not fail the turn")
	c.Eq(1, fs.completes, "the turn is recorded complete")
	c.Eq("end_turn", fs.lastStop, "stop reason")
	c.Eq(int64(7), fs.lastOut, "output tokens from the message_delta")
	c.Eq(1, fs.intents, "turn intents")
	c.Eq(1, fs.decomposes, "the request rows are still written")
	c.Eq("", fs.lastFailMsg, "no failure recorded")

	out := logs.String()
	c.StrContains(out, "capture skipped stream events", "the anomaly is logged")
	c.StrContains(out, "conv-1", "the anomaly names the conversation")
	// The message id and the caller are what make the line actionable: which
	// stored message to look at, and whose turn it was.
	c.StrContains(out, "message=msg_anom", "the anomaly names the message")
	c.StrContains(out, "user=brent", "the anomaly names the user")
	c.StrContains(out, "future_delta", "the anomaly names the reason")
	c.False(strings.Contains(out, "capture-parse failed"), "the turn must not be recorded as an unparseable stream: %s", out)
}

func TestSubagentTurnsAreAttributedToAnAgent(t *testing.T) {
	// 1782 subagent turns in the investigated database are recorded
	// author_kind='human'. Claude Code states which it is in every request.
	for _, tc := range []struct {
		name       string
		systemText string
		wantKind   string
		wantSource string
	}{
		{
			name:       "main thread",
			systemText: "x-anthropic-billing-header: cc_version=2.1.259.b07; cc_entrypoint=cli; cch=42c51;",
			wantKind:   "human",
			wantSource: "claude",
		},
		{
			name:       "task subagent",
			systemText: "x-anthropic-billing-header: cc_version=2.1.267.019; cc_entrypoint=sdk-cli; cch=6d579; cc_is_subagent=true;",
			wantKind:   "agent",
			wantSource: "claude-subagent",
		},
		{
			name:       "not claude code at all",
			systemText: "You are a helpful assistant.",
			wantKind:   "human",
			wantSource: "claude",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			body := mustMarshal(t, map[string]any{
				"model":    "claude-sonnet-5",
				"system":   []any{map[string]any{"type": "text", "text": tc.systemText}},
				"messages": []any{},
			})
			kind, source := authorAttribution(body, "claude")
			c.Eq(tc.wantKind, kind, "author_kind")
			c.Eq(tc.wantSource, source, "source")
		})
	}
}

func TestAuthorAttributionKeepsANonClaudeSourceIntact(t *testing.T) {
	// X-Rafiki-Source is how one proxy serves a TUI, a slack bot and diagnose.
	// A subagent suffix must never overwrite an entrypoint it did not set.
	body := mustMarshal(t, map[string]any{"messages": []any{}})
	_, source := authorAttribution(body, "slack")
	assert.NewCollecting(t).Eq("slack", source, "source")
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	assert.NewAborting(t).NoError(err, "marshal")
	return b
}

// TestProxyRecordsTheThreadAfterAppendingTheResponse pins the one wiring call
// that makes thread observation live: without it, RecordThread exists and its
// store tests pass, and real traffic records nothing, erroring nowhere.
func TestProxyRecordsTheThreadAfterAppendingTheResponse(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_own","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[],
			"diagnostics":{"previous_message_id":"msg_prev"}}`))
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Require().Eq(1, fs.threads, "RecordThread calls")
	c.Eq("msg_prev", fs.lastPrevMsg, "prevMessageID")
	c.Eq("msg_own", fs.lastOwnMsg, "ownMessageID")
	c.Eq("", fs.lastSession, "session")
	c.False(fs.lastIsSubagent, "isSubagent = true, want false (no billing header on the request)")
}

// TestProxyAttachesByTheNamedPredecessor pins the capture wiring this task
// adds: the request's diagnostics.previous_message_id reaches DecomposeRequest
// (which is what attaches the request to the tree), and the response is
// appended under the head DecomposeRequest returned, with its own provider id.
// Drop either half and every turn of a real session attaches as a new root.
func TestProxyAttachesByTheNamedPredecessor(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_own","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{headID: "head-from-decompose"}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[{"role":"user","content":"hi"}],
			"diagnostics":{"previous_message_id":"msg_prev"}}`))
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Require().Eq(1, fs.decomposes, "DecomposeRequest calls")
	c.Eq("msg_prev", fs.lastDecomposePrev, "prevMessageID passed to DecomposeRequest")
	c.Eq("head-from-decompose", fs.lastAppendParent, "the response is appended under the head DecomposeRequest returned")
	c.Eq("msg_own", fs.lastAppendMsgID, "the response's provider id is stored")
}

// TestProxyClassifiesTheThreadFromTheBillingHeader pins the other half of the
// wiring: the X-Rafiki-Session value and the parsed cc_is_subagent flag reach
// RecordThread, because the routing decision depends on both and a proxy that
// drops either one silently routes every turn to the main thread.
func TestProxyClassifiesTheThreadFromTheBillingHeader(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_own","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[],
			"system":[{"type":"text","text":"x-anthropic-billing-header:cc_version=2.1.267.019;cc_entrypoint=sdk-cli;cc_is_subagent=true;cc_prev_req=req_1;cc_prompt_id=p_1"}],
			"diagnostics":{"previous_message_id":"msg_prev"}}`))
	req.Header.Set("X-Rafiki-Session", "c_wiring_test")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Require().Eq(1, fs.threads, "RecordThread calls")
	c.Eq("c_wiring_test", fs.lastSession, "session")
	c.True(fs.lastIsSubagent, "isSubagent = false, want true (cc_is_subagent=true in the billing header)")
}

// TestProxyRoutesTheTurnIntentToTheResolvedThreadRow pins the beginCapture
// seam end to end: the threadID the lookup answers is what selects the
// conversation row the turn intent lands on, and the ref it resolves carries
// the thread suffix. Without this pin, reverting beginCapture to a bare
// EnsureConversationByExternalRef (the pre-3.1 single-row behavior) passes
// the suite silently.
func TestProxyRoutesTheTurnIntentToTheResolvedThreadRow(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_own","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{threadID: "thread-b"}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[],
			"diagnostics":{"previous_message_id":"msg_prev"}}`))
	req.Header.Set("X-Rafiki-Session", "c_route_test")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Eq("thread-b", fs.lastThreadID, "ResolveThreadConversation threadID")
	c.Eq("c_route_test:thread-b", fs.lastResolvedRef, "resolved external_ref")
	c.Eq("conv-branch", fs.lastIntentConv, "turn intent landed on conversation")
}

// TestRecordThreadFailureIsLoggedAndSwallowed: thread observation must never be
// able to fail a turn that otherwise succeeded, so its own write failure is
// logged and dropped rather than routed through failTurn.
func TestRecordThreadFailureIsLoggedAndSwallowed(t *testing.T) {
	c := assert.NewAborting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_own","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{threadErr: errors.New("record thread: update: boom")}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "" /*defaultModel*/, nil /*catalog*/, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[],
			"diagnostics":{"previous_message_id":"msg_prev"}}`))
	p.ServeHTTP(rec, req)

	c.Eq(http.StatusOK, rec.Code, "status")
	c.Eq(0, fs.fails, "FailTurn calls")
}

// stubThreadObserver records what beginCapture told it, so the synthetic
// child-record hook is pinned end to end.
type stubThreadObserver struct {
	calls []string // "parent|thread|conversation" per call
	err   error
}

func (s *stubThreadObserver) EnsureThreadChild(parentChildID, threadID, conversationID string) error {
	s.calls = append(s.calls, parentChildID+"|"+threadID+"|"+conversationID)
	return s.err
}

// TestThreadObserverIsToldAboutNonRootThreads pins the beginCapture hook that
// materializes a child record per captured Claude Code thread. If it silently
// stopped happening, native subagents would fall out of lineage, the rail,
// rafiki list and the cost rollup with nothing erroring anywhere.
//
// Every request here declares a client tool, because the hook fires only for a
// thread that can ACT (TestToolLessFounderForksWithoutASyntheticChild covers
// the other side). The tool is what makes these subagents rather than Claude
// Code's per-tool-call helpers.
func TestThreadObserverIsToldAboutNonRootThreads(t *testing.T) {
	const bodyWithTool = `{"model":"claude","stream":true,
		"tools":[{"name":"Bash","input_schema":{"type":"object"}}]}`

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n"+
			"event: message_stop\n"+`data: {"type":"message_stop"}`+"\n\n")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	t.Run("non-root thread", func(t *testing.T) {
		c := assert.NewCollecting(t)
		obs := &stubThreadObserver{}
		fs := &fakeProxyStore{threadID: "thread-9"}
		p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
		p.store = fs
		p.SetThreadObserver(obs)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(bodyWithTool))
		req.Header.Set("X-Rafiki-Session", "c_parent")
		p.ServeHTTP(rec, req)

		c.Require().Eq(http.StatusOK, rec.Code, "status")
		c.Require().Len(obs.calls, 1, "observer calls = %d, want 1", len(obs.calls))
		c.Eq("c_parent|thread-9|conv-branch", obs.calls[0], "call")
	})

	t.Run("root thread is never observed", func(t *testing.T) {
		obs := &stubThreadObserver{}
		fs := &fakeProxyStore{} // threadID empty: the root thread
		p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
		p.store = fs
		p.SetThreadObserver(obs)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(bodyWithTool))
		req.Header.Set("X-Rafiki-Session", "c_root")
		p.ServeHTTP(rec, req)

		assert.NewCollecting(t).Empty(obs.calls, "observer calls")
	})

	t.Run("observer failure does not fail the turn", func(t *testing.T) {
		c := assert.NewCollecting(t)
		obs := &stubThreadObserver{err: errors.New("parent not found")}
		fs := &fakeProxyStore{threadID: "thread-9"}
		p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
		p.store = fs
		p.SetThreadObserver(obs)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(bodyWithTool))
		req.Header.Set("X-Rafiki-Session", "c_parent")
		p.ServeHTTP(rec, req)

		c.Require().Eq(http.StatusOK, rec.Code, "status")
		c.Eq(0, fs.fails, "FailTurn calls")
	})
}

// newStreamUpstream returns an Anthropic-shaped SSE upstream answering one
// assistant message with the given id, the shape every thread-routing test
// below replays.
func newStreamUpstream(msgID string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"`+msgID+`","usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
			"event: message_delta\n"+
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}`+"\n\n")
	}))
}

// TestMainThreadTurn1OnAFreshSessionKeepsTheBareRef pins routing case 2: a
// request with no resolvable predecessor on a session whose family does not
// exist yet is the session's MAIN founding turn. It keeps the bare session
// external_ref, mints nothing, and never notifies the observer (the root
// thread is already a real child).
func TestMainThreadTurn1OnAFreshSessionKeepsTheBareRef(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := newStreamUpstream("msg_own")
	defer upstream.Close()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	obs := &stubThreadObserver{}
	fs := &fakeProxyStore{familyExists: false}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs
	p.SetThreadObserver(obs)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "c_fresh_main")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Eq("", fs.lastThreadID, "ResolveThreadConversation threadID = %q, want \"\" (main turn 1 keeps the bare ref)", fs.lastThreadID)
	c.Eq("c_fresh_main", fs.lastResolvedRef, "resolved external_ref")
	c.Eq("", fs.lastIntentID, "TurnIntent.ID")
	c.Empty(obs.calls, "observer calls")
}

// TestUnflaggedFoundingOnAnExistingFamilyStaysMainThread pins the
// discriminator's conservative arm: a request with no resolvable predecessor
// on an existing family that does NOT carry cc_is_subagent is a MAIN-thread
// turn, not an independent founder. This is Claude Code's post-compaction
// shape (history replaced by a summary, previous_message_id gone); routing it
// to a branch would strand every later main turn off the root row.
func TestUnflaggedFoundingOnAnExistingFamilyStaysMainThread(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := newStreamUpstream("msg_own")
	defer upstream.Close()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	obs := &stubThreadObserver{}
	fs := &fakeProxyStore{familyExists: true} // family exists, flag absent
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs
	p.SetThreadObserver(obs)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true}`))
	req.Header.Set("X-Rafiki-Session", "c_compacted")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	c.Eq("", fs.lastThreadID, "ResolveThreadConversation threadID")
	c.Eq("c_compacted", fs.lastResolvedRef, "resolved external_ref")
	c.Eq("", fs.lastIntentID, "TurnIntent.ID")
	c.Empty(obs.calls, "observer calls")
}

// TestIndependentFoundingRequestPreMintsItsTurnAndCallsTheObserver pins
// routing case 3, the reviewer's probe scenario: a request with no resolvable
// predecessor on a session whose family ALREADY exists is an independent
// thread's founding request (a Task subagent). The proxy mints the founding
// turn's id in Go, routes the request to the branch named after it from its
// first request, hands that id to InsertTurnIntent, and tells the observer
// HERE, so a single-turn subagent's synthetic child materializes on the
// founding request itself. Landed on the root row instead, the founding
// request's small message count collides with ordinals the main thread
// already occupies, the strict response append fails, and (before the
// pre-mint) the lost response destroyed the thread identity with it.
//
// The tool declaration is load-bearing, not scenery: the observer is called
// only for a founder that can ACT — see
// TestToolLessFounderForksWithoutASyntheticChild.
func TestIndependentFoundingRequestPreMintsItsTurnAndCallsTheObserver(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := newStreamUpstream("msg_own")
	defer upstream.Close()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	obs := &stubThreadObserver{}
	fs := &fakeProxyStore{familyExists: true}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs
	p.SetThreadObserver(obs)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","stream":true,
		"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
		"system":[{"type":"text","text":"x-anthropic-billing-header:cc_version=2.1.267.019;cc_entrypoint=sdk-cli;cc_is_subagent=true"}]}`))
	req.Header.Set("X-Rafiki-Session", "c_found")
	p.ServeHTTP(rec, req)

	c.Require().Eq(http.StatusOK, rec.Code, "status")
	_, err := uuid.Parse(fs.lastIntentID)
	c.Require().NoError(err, "InsertTurnIntent received TurnIntent.ID = %q, want a pre-minted UUID", fs.lastIntentID)
	c.Eq("c_found:"+fs.lastIntentID, fs.lastResolvedRef, "resolved external_ref")
	c.Eq("conv-branch", fs.lastIntentConv, "turn intent landed on conversation")
	if len(obs.calls) != 1 || obs.calls[0] != "c_found|"+fs.lastIntentID+"|conv-branch" {
		t.Errorf("observer calls = %v, want [%s] on the founding request itself (single-turn subagents must still appear)", obs.calls, "c_found|"+fs.lastIntentID+"|conv-branch")
	}
}

// TestToolLessFounderForksWithoutASyntheticChild pins the two halves of the
// WebFetch/WebSearch fix, which pull in opposite directions.
//
// cc_is_subagent means "not the main thread", not "Task subagent": Claude Code
// stamps it on the haiku one-shots it fires to summarize a fetched page and to
// drive a web search. Those still have to FORK — a 2-message request landed on
// the root collides with ordinals the main thread occupies and the strict
// response append rejects it — but they are not agents and must not appear in
// the rail. Without the gate one measured session grew 299 single-turn
// synthetic children against 10 real subagents.
//
// The WebSearch shape is the sharp case: it DOES declare a tool, but a
// server-executed one with no input_schema, so "tools is non-empty" is the
// wrong test and "has a client tool" is the right one.
func TestToolLessFounderForksWithoutASyntheticChild(t *testing.T) {
	for _, tc := range []struct {
		name, tools string
	}{
		{"webfetch summarizer declares no tools at all", `[]`},
		{"websearch helper declares only a server tool",
			`[{"name":"web_search","type":"web_search_20250305","max_uses":8}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			upstream := newStreamUpstream("msg_own")
			defer upstream.Close()
			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
			obs := &stubThreadObserver{}
			fs := &fakeProxyStore{familyExists: true}
			p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
			p.store = fs
			p.SetThreadObserver(obs)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
				`{"model":"claude-haiku-4-5-20251001","stream":true,"tools":`+tc.tools+`,
				"system":[{"type":"text","text":"x-anthropic-billing-header:cc_version=2.1.268.a5d;cc_entrypoint=sdk-cli;cc_is_subagent=true"}]}`))
			req.Header.Set("X-Rafiki-Session", "c_helper")
			p.ServeHTTP(rec, req)

			c.Require().Eq(http.StatusOK, rec.Code, "status")
			_, err := uuid.Parse(fs.lastIntentID)
			c.Require().NoError(err, "TurnIntent.ID = %q, want a pre-minted UUID: the helper still forks", fs.lastIntentID)
			c.Eq("c_helper:"+fs.lastIntentID, fs.lastResolvedRef, "resolved external_ref")
			c.Empty(obs.calls, "observer calls")
		})
	}
}

// TestRecordThreadRunsBeforeAFailedResponseAppend pins the insurance: a capture
// failure after a successful stream must not destroy the thread identity. The
// completion transaction carries it, and when that transaction fails the failure
// path writes it again, so even a founding turn whose response could not be
// stored is stamped and the thread's next turn resolves to the branch instead of
// re-founding.
func TestRecordThreadRunsBeforeAFailedResponseAppend(t *testing.T) {
	c := assert.NewCollecting(t)
	upstream := newStreamUpstream("msg_own")
	defer upstream.Close()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &fakeProxyStore{
		appendErr: fmt.Errorf("append response: conversation c: %w", store.ErrLeaseLost),
	}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages",
		strings.NewReader(`{"model":"claude","stream":true,"messages":[],
			"diagnostics":{"previous_message_id":"msg_prev"}}`))
	p.ServeHTTP(rec, req)

	c.Require().NotEq(0, fs.fails, "FailTurn calls = 0, want the append failure recorded")
	c.Eq("msg_prev", fs.lastPrevMsg, "prevMessageID the surviving thread write carries")
	c.Eq("msg_own", fs.lastOwnMsg, "ownMessageID the surviving thread write carries")
	// The failure path, not the rolled-back completion, is what leaves the thread
	// write standing.
	c.True(indexOf(fs.calls, "RecordThread") > indexOf(fs.calls, "FailCompletedTurn"),
		"the failure path writes the thread, calls = %v", fs.calls)
}

// TestRawTraceCapturesRealHeaders pins the actual bug: upstreamReqHeaders and
// upstreamRespHeaders used to hand-pick a tiny allowlist (Content-Type,
// anthropic-version, anthropic-beta for the request; Content-Type,
// x-request-id for the response) and silently dropped everything else the
// upstream actually sent or received. A raw_http_request row should instead
// show the real credential REDACTED (present, not dropped) and any upstream
// response header at all, neither of which the old allowlist could produce.
func TestRawTraceCapturesRealHeaders(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &fakeRawTrace{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.Eq("real-key", r.Header.Get("x-api-key"), "upstream saw x-api-key")
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Anthropic-Ratelimit-Requests-Remaining", "42")
		_, _ = w.Write([]byte(`{"id":"m","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`))
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = &fakeProxyStore{}
	p.SetRawTrace(rec, true)

	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/messages",
		strings.NewReader(`{"model":"claude-sonnet-5","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	p.ServeHTTP(w, req)

	c.Require().Eq(http.StatusOK, w.Code, "status")
	c.Require().Len(rec.inserted, 1, "raw traces recorded = %d, want 1", len(rec.inserted))

	var reqHeaders map[string]string
	if err := json.Unmarshal(rec.inserted[0].ReqHeaders, &reqHeaders); err != nil {
		t.Fatalf("ReqHeaders not valid JSON: %v (%s)", err, rec.inserted[0].ReqHeaders)
	}
	c.Eq("<redacted>", reqHeaders["X-Api-Key"], "req X-Api-Key")

	var respHeaders map[string]string
	err := json.Unmarshal(rec.inserted[0].RespHeaders, &respHeaders)
	c.Require().NoError(err, "RespHeaders not valid JSON: %v (%s)", err, rec.inserted[0].RespHeaders)
	c.Eq("42", respHeaders["Anthropic-Ratelimit-Requests-Remaining"], "resp Anthropic-Ratelimit-Requests-Remaining")
}

func TestBeginCapturePrefixKeyErrorKeepsUnkeyedIntent(t *testing.T) {
	c := assert.NewAborting(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	p := NewMessagesProxy(nil, nil, "real-key", "", "", nil, logger)
	fs := &fakeProxyStore{}
	p.store = fs
	const body = `{"model":"claude","messages":[{"role":"user","content":"hello"}]}`
	req, err := anthropicreq.Parse([]byte(body))
	c.NoError(err)
	r := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	cr := p.beginCapture(r, req, "claude", func(envelope []byte) (string, error) {
		c.Eq(`{"model":"claude"}`, string(envelope))
		return "", errors.New("key computation failed")
	}, CapturePermit{})
	c.True(cr.on)
	c.Eq(1, fs.intents)
	c.Eq("", cr.prefixKey)
	c.Eq("", fs.lastIntentPrefixKey)
	c.Eq(req.PrefixHash(), fs.lastIntentPrefixHash)
	c.StrContains(logs.String(), "level=WARN")
	c.StrContains(logs.String(), "proxy capture: compute prefix key failed")
	c.StrContains(logs.String(), "key computation failed")
}
