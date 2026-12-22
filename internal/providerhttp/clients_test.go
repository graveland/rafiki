// SPDX-License-Identifier: Apache-2.0

package providerhttp_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/chatgptauth"
	"go.graveland.dev/rafiki/pkg/embed"
	"go.graveland.dev/rafiki/pkg/providers"
)

func TestSensitiveProviderClientsKeepRedirectsOnOrigin(t *testing.T) {
	const marker = "synthetic-private-payload"
	for _, op := range []string{"batch", "embed", "exchange", "refresh", "revoke"} {
		for _, cross := range []bool{false, true} {
			name := op + "/same-origin"
			if cross {
				name = op + "/different-port"
			}
			t.Run(name, func(t *testing.T) {
				c := assert.NewCollecting(t)
				var seen, leaked, allowed, callback atomic.Int32
				foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					seen.Add(1)
					data, _ := io.ReadAll(r.Body)
					if strings.Contains(string(data), marker) {
						leaked.Add(1)
					}
					w.WriteHeader(http.StatusBadRequest)
				}))
				defer foreign.Close()
				location := "/final"
				if cross {
					location = foreign.URL + "/final?synthetic-private-location"
				}
				origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/final" {
						w.Header().Set("Location", location)
						w.WriteHeader(http.StatusPermanentRedirect)
						return
					}
					allowed.Add(1)
					data, _ := io.ReadAll(r.Body)
					if !strings.Contains(string(data), marker) {
						t.Error("same-origin hop lost synthetic payload")
					}
					if r.Header.Get("X-Transport-Proof") != "preserved" {
						t.Error("caller transport was replaced")
					}
					if op == "revoke" {
						w.WriteHeader(http.StatusNoContent)
						return
					}
					// An intentional final response is enough to prove the configured
					// client followed the redirect; only foreign refusals redact Location.
					w.WriteHeader(http.StatusBadRequest)
				}))
				defer origin.Close()
				rt := &http.Transport{}
				defer rt.CloseIdleConnections()
				hc := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
					r = r.Clone(r.Context())
					r.Header.Set("X-Transport-Proof", "preserved")
					return rt.RoundTrip(r)
				}), Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { callback.Add(1); return nil }}
				ctx := t.Context()
				var err error
				switch op {
				case "batch":
					_, err = batch.NewOpenRouter(origin.URL, func(context.Context, batch.KeyRef) (string, error) { return "synthetic-provider-key", nil }, hc).Submit(ctx, batch.CentralKey, "test", nil, []batch.BatchRequest{{CustomID: "test", Body: []byte(`{"prompt":"` + marker + `"}`)}})
				case "embed":
					_, err = embed.New(providers.EmbeddingsConfig{URL: origin.URL, Model: "test", Dimensions: 2}, hc).Embed(ctx, []string{marker})
				default:
					e := chatgptauth.NewWithEndpoints(hc, origin.URL+"/authorize", origin.URL+"/token", origin.URL+"/revoke")
					switch op {
					case "exchange":
						id, raw, beginErr := e.Begin("owner", "chatgpt")
						c.Require().NoError(beginErr)
						u, parseErr := url.Parse(raw)
						c.Require().NoError(parseErr)
						q := url.Values{"state": {u.Query().Get("state")}, "code": {marker}}
						_, _, err = e.Complete(ctx, "owner", id, q.Encode())
					case "refresh":
						_, err = e.Refresh(ctx, marker, chatgptauth.ReasonForced)
					case "revoke":
						err = e.Revoke(ctx, marker)
					}
				}
				if cross {
					c.ErrorContains(err, "provider redirect would leave the configured origin")
					if err != nil {
						c.NotStrContains(err.Error(), "synthetic-private-location")
					}
					c.Eq(int32(0), seen.Load(), "no foreign request")
					c.Eq(int32(0), leaked.Load(), "synthetic body escaped")
					c.Eq(int32(0), callback.Load(), "caller callback cannot override security policy")
				} else {
					c.Eq(int32(1), allowed.Load())
					c.Eq(int32(1), callback.Load())
				}
			})
		}
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGuardedClientPreservesTimeout(t *testing.T) {
	// Context cancellation on the caller-supplied transport proves the copied
	// client actually applies its Timeout rather than merely retaining a field.
	hc := &http.Client{Timeout: 25 * time.Millisecond, Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := embed.New(providers.EmbeddingsConfig{URL: "http://127.0.0.1", Model: "test", Dimensions: 2}, hc).Embed(ctx, []string{"synthetic"})
	assert.NewAborting(t).True(errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil, "client timeout must win over the enclosing context")
}
