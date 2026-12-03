// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/internal/providerhttp"
)

func TestOwnerModelsFetchRedirectPolicy(t *testing.T) {
	const bearer, account, etag = "synthetic-bearer", "synthetic-account", `"synthetic-etag"`
	const privatePath, privateQuery = "/synthetic-private-path", "synthetic-private-query"
	for _, tc := range []struct {
		name, reason string
		callbackErr  error
	}{
		{name: "different-port", reason: providerhttp.ErrUnsafeRedirect.Error()},
		{name: "malformed-location", reason: "HTTP request failed"},
		{name: "canceled", reason: "request canceled", callbackErr: context.Canceled},
		{name: "timed-out", reason: "request timed out", callbackErr: os.ErrDeadlineExceeded},
		{name: "body-read-timeout", reason: "request timed out"},
		{name: "same-origin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			var first, final, foreign, leaked atomic.Int32
			foreignOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				foreign.Add(1)
				if r.Header.Get("Authorization") != "" || r.Header.Get(chatGPTAccountHeader) != "" || r.Header.Get("If-None-Match") != "" {
					leaked.Add(1)
				}
				w.Header().Set("ETag", `"new-etag"`)
				_, _ = io.WriteString(w, ownerBModelsJSON)
			}))
			defer foreignOrigin.Close()
			location := "/final"
			switch tc.name {
			case "different-port":
				location = foreignOrigin.URL + privatePath + "?q=" + privateQuery
			case "malformed-location":
				location = foreignOrigin.URL + privatePath + "%zz?q=" + privateQuery
			case "canceled", "timed-out":
				location += "?q=" + privateQuery
			}
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+bearer || r.Header.Get(chatGPTAccountHeader) != account || r.Header.Get("If-None-Match") != etag {
					t.Error("origin lost a credential or conditional request header")
				}
				if r.Header.Get("X-Test-Transport") != "injected" {
					t.Error("request lost the injected transport")
				}
				if r.URL.Path == "/final" {
					final.Add(1)
					if cookie, err := r.Cookie("redirect-test"); err != nil || cookie.Value != "present" {
						t.Error("same-origin hop lost the injected cookie jar")
					}
					w.Header().Set("ETag", `"new-etag"`)
					_, _ = io.WriteString(w, ownerBModelsJSON)
					return
				}
				first.Add(1)
				if tc.name == "body-read-timeout" {
					w.Header().Set("ETag", `"new-etag"`)
					_, _ = io.WriteString(w, ownerBModelsJSON)
					return
				}
				http.SetCookie(w, &http.Cookie{Name: "redirect-test", Value: "present", Path: "/"})
				w.Header().Set("Location", location)
				w.WriteHeader(http.StatusFound)
			}))
			defer origin.Close()

			store := newFakeCredStore()
			cred := liveCredential(ownerA, chatGPTModelsJSON)
			cred.AccessToken, cred.AccountID, cred.ModelsETag = bearer, account, etag
			store.seed(cred)
			creds := newProviderCreds(t.Context(), store, newFakeIssuer(t).engine(), "", chatGPTProviderSet)
			t.Cleanup(creds.Wait)
			jar, err := cookiejar.New(nil)
			ck.Require().NoError(err)
			rt := &http.Transport{}
			defer rt.CloseIdleConnections()
			var callbacks, attempts int
			creds.modelsURL = origin.URL
			creds.modelsClient = &http.Client{
				Transport: modelsTestTransport(func(req *http.Request) (*http.Response, error) {
					attempts++
					r := req.Clone(req.Context())
					r.Header.Set("X-Test-Transport", "injected")
					resp, err := rt.RoundTrip(r)
					if err == nil && tc.name == "body-read-timeout" {
						resp.Body = modelReadFailure{ReadCloser: resp.Body, err: fmt.Errorf("%s: %w", privateQuery, context.DeadlineExceeded)}
					}
					return resp, err
				}),
				Timeout: 3 * time.Second,
				Jar:     jar,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					callbacks++
					return tc.callbackErr
				},
			}
			var logs bytes.Buffer
			oldLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(oldLogger) })

			creds.refreshModels(t.Context(), ownerA, chatGPTTestProvider)

			stored, ok := store.row(ownerA, chatGPTTestProvider)
			ck.Require().True(ok)
			ck.Eq(int32(1), first.Load(), "one initial request")
			ck.Eq(int32(0), foreign.Load(), "no foreign request")
			ck.Eq(int32(0), leaked.Load(), "no foreign credential headers")
			if tc.reason != "" {
				ck.Eq(1, attempts, "no retry or fallback on fetch failure")
				if tc.callbackErr == nil {
					ck.Eq(0, callbacks, "no caller redirect callback")
				} else {
					ck.Eq(1, callbacks)
				}
				ck.Eq(int32(0), final.Load())
				ck.Eq(etag, stored.ModelsETag)
				ck.Eq(chatGPTModelsJSON, string(stored.ModelsJSON))
				logged := logs.String()
				if tc.name == "body-read-timeout" {
					ck.StrContains(logged, "provider models: read the body failed")
				} else {
					ck.StrContains(logged, "provider models: fetch failed")
				}
				for _, marker := range []string{foreignOrigin.URL, privatePath, privateQuery, bearer, account} {
					ck.False(strings.Contains(logged, marker), "fetch log disclosed a synthetic URL or credential marker")
				}
				ck.StrContains(logged, `reason="`+tc.reason+`"`)
			} else {
				ck.Eq(2, attempts)
				ck.Eq(1, callbacks)
				ck.Eq(int32(1), final.Load())
				ck.Eq(`"new-etag"`, stored.ModelsETag)
				ck.Eq(ownerBModelsJSON, string(stored.ModelsJSON))
			}
		})
	}
}

type modelReadFailure struct {
	io.ReadCloser
	err error
}

func (r modelReadFailure) Read([]byte) (int, error) { return 0, r.err }

type modelsTestTransport func(*http.Request) (*http.Response, error)

func (f modelsTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
