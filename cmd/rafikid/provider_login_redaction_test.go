// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/chatgptauth"
	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestProviderLoginFailureRedactsThroughControlIngress(t *testing.T) {
	const code = "synthetic-code-canary"
	const details = "synthetic-issuer-description"
	const rawError = "synthetic-issuer-error"
	const redirectPath = "/synthetic-redirect-path"
	const redirectQuery = "synthetic-redirect-query"
	const body = "synthetic-response-body"
	const badEscape = "%zz"
	for _, tc := range []struct {
		name, refusal, want string
		calls               int32
	}{
		{"issuer-refusal", "access_denied", "the issuer refused the login (access_denied)", 0},
		{"unknown-issuer-refusal", rawError, "the issuer refused the login", 0},
		{"malformed-callback", "", "malformed login callback query", 0},
		{"bad-exchange", "", "issuer rejected the request", 1},
		{"bad-exchange-body", "", "issuer unavailable", 1},
		{"malformed-redirect", "", "could not obtain a usable token response", 1},
		{"blocked-redirect", "", providerhttp.ErrUnsafeRedirect.Error(), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			var exchanges, foreignCalls atomic.Int32
			foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				foreignCalls.Add(1)
				w.WriteHeader(http.StatusBadRequest)
			}))
			defer foreign.Close()
			issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				exchanges.Add(1)
				if r.FormValue("code") != code {
					t.Error("exchange did not receive the synthetic callback code")
				}
				switch tc.name {
				case "bad-exchange":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, `{"error":"`+rawError+`","error_description":"`+details+`","other":"`+body+`"}`)
				case "bad-exchange-body":
					w.WriteHeader(http.StatusBadGateway)
					_, _ = io.WriteString(w, body)
				case "malformed-redirect":
					w.Header().Set("Location", foreign.URL+redirectPath+"/%zz?q="+redirectQuery)
					w.WriteHeader(http.StatusTemporaryRedirect)
				case "blocked-redirect":
					w.Header().Set("Location", foreign.URL+redirectPath+"?q="+redirectQuery)
					w.WriteHeader(http.StatusTemporaryRedirect)
				default:
					t.Error("refused callback attempted a token exchange")
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer issuer.Close()

			store := newFakeCredStore()
			issuerEndpoint := issuer.URL + "/token"
			engine := chatgptauth.NewWithEndpoints(issuer.Client(), issuer.URL+"/authorize", issuerEndpoint, issuer.URL+"/revoke")
			creds := newProviderCreds(t.Context(), store, engine, "", chatGPTProviderSet)
			// Even an unexpected success must not start a public directory fetch.
			creds.modelsURL = issuer.URL + "/models"
			creds.modelsClient = issuer.Client()
			t.Cleanup(creds.Wait)
			srv := connectapi.NewServer(nil)
			srv.SetProviderLoginBackend(creds)
			h := &server.Handler{}
			h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
			auth := server.NewUserTokenAuth(fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: ownerA}}, proxyBootToken, server.DefaultAuthCacheTTL)
			mux := http.NewServeMux()
			h.Mount(mux, auth.Middleware)
			d := httptest.NewServer(mux)
			defer d.Close()
			client := rafikiv1connect.NewControlClient(epochClient(d.Client()), d.URL)
			beginReq := connect.NewRequest(&pb.BeginProviderLoginRequest{Provider: chatGPTTestProvider})
			beginReq.Header().Set("Authorization", "Bearer "+proxyUserToken)
			begin, err := client.BeginProviderLogin(t.Context(), beginReq)
			ck.Require().NoError(err)
			authorize, err := url.Parse(begin.Msg.GetAuthorizeUrl())
			ck.Require().NoError(err)
			q := url.Values{"code": {code}, "state": {authorize.Query().Get("state")}}
			if tc.refusal != "" {
				q.Set("error", tc.refusal)
				q.Set("error_description", details)
			}

			var logs providerLoginTestLog
			oldLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(oldLogger) })
			callback := q.Encode()
			if tc.name == "malformed-callback" {
				callback += "&broken=" + badEscape
			}
			complete := connect.NewRequest(&pb.CompleteProviderLoginRequest{LoginId: begin.Msg.GetLoginId(), CallbackQuery: callback})
			complete.Header().Set("Authorization", "Bearer "+proxyUserToken)
			_, err = client.CompleteProviderLogin(t.Context(), complete)
			ck.Require().Error(err)
			ck.Eq(connect.CodeInternal, connect.CodeOf(err), "retain the existing generic wire error")
			ck.Eq(tc.calls, exchanges.Load())
			ck.Eq(int32(0), foreignCalls.Load())
			_, stored := store.row(ownerA, chatGPTTestProvider)
			ck.False(stored, "a failed completion must not install a credential")
			logText := logs.String()
			ck.StrContains(logText, "providerLoginError", "exercise the real daemon error logger")
			ck.StrContains(logText, tc.want, "keep a useful bounded category")
			for _, canary := range []string{code, details, rawError, redirectPath, redirectQuery, body, issuerEndpoint, foreign.URL, q.Get("state"), badEscape} {
				ck.NotStrContains(err.Error(), canary, "client error must not disclose OAuth material")
				ck.NotStrContains(logText, canary, "daemon log must not disclose OAuth material")
			}
		})
	}
}

// The mounted handler writes on a different goroutine from the test assertions.
type providerLoginTestLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *providerLoginTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *providerLoginTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
