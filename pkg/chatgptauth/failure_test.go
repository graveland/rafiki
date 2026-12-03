// SPDX-License-Identifier: Apache-2.0

package chatgptauth

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/internal/providerhttp"
)

func TestIssuerOperationErrorsRedact(t *testing.T) {
	const canary = "synthetic-issuer-private-data"
	var foreignCalls atomic.Int32
	foreign := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		foreignCalls.Add(1)
	}))
	defer foreign.Close()
	for _, op := range []string{"refresh", "revoke"} {
		for _, tc := range []struct {
			name, suffix string
			sentinel     error
		}{
			{name: "malformed-location", suffix: "/%zz?secret=" + canary},
			{name: "blocked-redirect", suffix: "/?secret=" + canary, sentinel: providerhttp.ErrUnsafeRedirect},
			{name: "invalid-endpoint"},
			{name: "canceled", sentinel: context.Canceled},
			{name: "deadline", sentinel: context.DeadlineExceeded},
		} {
			t.Run(op+"/"+tc.name, func(t *testing.T) {
				c := assert.NewCollecting(t)
				var calls atomic.Int32
				issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.Header().Set("Location", foreign.URL+tc.suffix)
					w.WriteHeader(http.StatusTemporaryRedirect)
				}))
				defer issuer.Close()
				client := issuer.Client()
				endpoint := issuer.URL
				wantCalls, wantText := int32(1), op+" request failed"
				switch tc.name {
				case "invalid-endpoint":
					endpoint += "/%zz?secret=" + canary
					wantCalls, wantText = 0, "build "+op+" request"
				case "canceled", "deadline":
					client.Transport = issuerFailureTransport(func(*http.Request) (*http.Response, error) {
						return nil, fmt.Errorf("%s: %w", canary, tc.sentinel)
					})
					wantCalls = 0
				}
				e := NewWithEndpoints(client, issuer.URL, endpoint, endpoint)
				var err error
				if op == "refresh" {
					var tok Tokens
					tok, err = e.Refresh(t.Context(), "synthetic-refresh-token", ReasonForced)
					c.Eq("", tok.RefreshToken)
					c.NotErrorIs(err, ErrRefreshRejected)
					c.NotErrorIs(err, ErrRefreshReused)
				} else {
					err = e.Revoke(t.Context(), "synthetic-refresh-token")
				}
				c.Require().Error(err)
				c.NotStrContains(err.Error(), canary, "issuer diagnostic disclosed its canary")
				c.NotStrContains(err.Error(), foreign.URL)
				c.StrContains(err.Error(), wantText)
				if tc.sentinel != nil {
					c.ErrorIs(err, tc.sentinel)
				}
				c.Eq(wantCalls, calls.Load())
				c.Eq(int32(0), foreignCalls.Load(), "no credential-bearing redirect can leave the origin")
			})
		}
	}
}

func TestRefreshReadFailureRedacts(t *testing.T) {
	c := assert.NewCollecting(t)
	const canary = "synthetic-issuer-body-private-data"
	client := &http.Client{Transport: issuerFailureTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(issuerFailureReader{})}, nil
	})}
	e := NewWithEndpoints(client, "http://127.0.0.1", "http://127.0.0.1", "http://127.0.0.1")
	tok, err := e.Refresh(t.Context(), "synthetic-refresh-token", ReasonForced)
	c.Require().Error(err)
	c.NotStrContains(err.Error(), canary, "refresh read diagnostic disclosed its canary")
	c.StrContains(err.Error(), "read refresh response")
	c.ErrorIs(err, context.DeadlineExceeded)
	c.NotErrorIs(err, ErrRefreshRejected)
	c.Eq("", tok.RefreshToken)
}

type issuerFailureTransport func(*http.Request) (*http.Response, error)

func (f issuerFailureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type issuerFailureReader struct{}

func (issuerFailureReader) Read([]byte) (int, error) {
	return 0, fmt.Errorf("synthetic-issuer-body-private-data: %w", context.DeadlineExceeded)
}
