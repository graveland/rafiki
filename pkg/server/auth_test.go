// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/conv"
)

type recordingStore struct {
	lastOwnerUserID  string
	lastAuthorUserID string
}

func (s *recordingStore) EnsureConversationByExternalRef(ctx context.Context, ref capture.ConversationRef) (string, error) {
	s.lastOwnerUserID = ref.OwnerUserID
	return "conv-1", nil
}
func (s *recordingStore) ResolveThreadConversation(ctx context.Context, ref capture.ConversationRef, threadID string) (string, error) {
	return s.EnsureConversationByExternalRef(ctx, ref)
}

func (s *recordingStore) ThreadOfPredecessorInSession(ctx context.Context, session, prevMessageID string) (string, error) {
	_ = session
	_ = prevMessageID
	return "", nil
}

func (s *recordingStore) InsertTurnIntent(ctx context.Context, t capture.TurnIntent) (string, time.Time, error) {
	s.lastAuthorUserID = t.AuthorUserID
	return "turn-1", time.Unix(0, 0), nil
}

func (s *recordingStore) CompleteTurn(ctx context.Context, r capture.TurnResult) error { return nil }
func (s *recordingStore) FailTurn(ctx context.Context, turnID string, createdAt time.Time, errMsg string) error {
	return nil
}
func (s *recordingStore) DecomposeRequest(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string, req *anthropicreq.Request, prevMessageID string) (string, error) {
	return "head-1", nil
}
func (s *recordingStore) CompleteCapturedTurn(ctx context.Context, c capture.TurnCompletion) error {
	return nil
}
func (s *recordingStore) FailCompletedTurn(ctx context.Context, r capture.TurnResult, errMsg string) error {
	return nil
}

func (s *recordingStore) RecordThread(ctx context.Context, session, convID, turnID string, createdAt time.Time, prevMessageID, ownMessageID string, isSubagent bool) error {
	return nil
}

type staticAuthenticator struct{ id *Identity }

func (a staticAuthenticator) Identify(*http.Request) *Identity { return a.id }

// The proxy persists the USER ID, never the username: the username is
// resolved at read time through the users FK, and Identity.Username exists for
// logs and CLI output only.
func TestMessagesProxyAuthenticatorSetsOwnerUserID(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn","usage":{"output_tokens":1}}`)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &recordingStore{}
	p := NewMessagesProxy(nil, staticAuthenticator{id: &Identity{UserID: "9f1c7b2e-0000-4000-8000-000000000001", Username: "brent", Via: ProvenanceUser}}, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude"}`))
	p.ServeHTTP(rec, req)

	const wantID = "9f1c7b2e-0000-4000-8000-000000000001"
	if fs.lastOwnerUserID != wantID || fs.lastAuthorUserID != wantID {
		t.Errorf("owner_user_id=%q author_user_id=%q, want %s for both (from Authenticator)",
			fs.lastOwnerUserID, fs.lastAuthorUserID, wantID)
	}
}

func TestMessagesProxyNilAuthenticatorIsAnonymous(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn","usage":{"output_tokens":1}}`)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	fs := &recordingStore{}
	p := NewMessagesProxy(nil, nil, "real-key", upstream.URL, "", nil, logger)
	p.store = fs

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude"}`))
	p.ServeHTTP(rec, req)

	if fs.lastOwnerUserID != "" || fs.lastAuthorUserID != "" {
		t.Errorf("owner_user_id=%q author_user_id=%q, want empty/empty (anonymous)",
			fs.lastOwnerUserID, fs.lastAuthorUserID)
	}
}

// ConversationTokens satisfies proxyStore. The fake records nothing, so the
// rollup is empty and cost_total reflects only the turn being logged.
func (s *recordingStore) ConversationTokens(context.Context, string) ([]capture.ModelTokens, error) {
	return nil, nil
}

// MessagesSince satisfies proxyStore; this fake reports no stored rows.
func (s *recordingStore) MessagesSince(context.Context, string, time.Time) ([]*conv.Node, error) {
	return nil, nil
}
