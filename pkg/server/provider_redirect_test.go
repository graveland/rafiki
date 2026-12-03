// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/routing"
)

func TestMessagesProviderRedirectsStayOnOrigin(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		for _, mode := range []string{"same origin", "different port", "passthrough same origin"} {
			t.Run(fmt.Sprintf("%d/%s", status, mode), func(t *testing.T) {
				c := assert.NewCollecting(t)
				const key, prompt = "synthetic-daemon-key", "synthetic-raw-prompt"
				wire := `{"model":"claude-haiku-4-5","max_tokens":2,"messages":[{"role":"user","content":"` + prompt + `"}]}`
				var crossed, keyLeaks, promptLeaks, same atomic.Int32
				foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					crossed.Add(1)
					if r.Header.Get("x-api-key") == key {
						keyLeaks.Add(1)
					}
					data, _ := io.ReadAll(r.Body)
					if strings.Contains(string(data), prompt) {
						promptLeaks.Add(1)
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn"}`)
				}))
				defer foreign.Close()
				location := "/canonical"
				if mode == "different port" {
					location = foreign.URL + "/redirect?synthetic-untrusted-location"
				}
				original := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/canonical" {
						same.Add(1)
						data, _ := io.ReadAll(r.Body)
						replay := status == 307 || status == 308
						if (r.Method == http.MethodPost) != replay || strings.Contains(string(data), prompt) != replay || r.Header.Get("x-api-key") != key {
							t.Error("same-origin request lost its redirect semantics")
						}
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, `{"type":"message","stop_reason":"end_turn"}`)
						return
					}
					w.Header().Set("Location", location)
					w.WriteHeader(status)
				}))
				defer original.Close()
				p := NewMessagesProxy(nil, nil, key, original.URL, "", nil, slog.New(slog.DiscardHandler))
				if mode == "different port" {
					p.SetFallback("synthetic-fallback-key", foreign.URL, routing.NewBreaker(0))
				}
				h := newTestUserAuth(map[string]string{"rafiki-token": "cli"}).Middleware(p)
				req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(wire))
				if mode == "passthrough same origin" {
					req.Header.Set("X-Rafiki-Token", "rafiki-token")
					req.Header.Set("Authorization", "Bearer synthetic-caller-oauth")
				} else {
					req.Header.Set("Authorization", "Bearer rafiki-token")
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if mode == "same origin" {
					c.Eq(http.StatusOK, rec.Code)
					c.Eq(int32(1), same.Load())
				} else {
					c.Eq(http.StatusBadGateway, rec.Code)
					c.Eq("", rec.Header().Get("Location"))
					c.NotStrContains(rec.Body.String(), "synthetic-untrusted-location")
					c.Eq(int32(0), same.Load())
				}
				c.Eq(int32(0), crossed.Load(), "no cross-origin redirect request or failover")
				c.Eq(int32(0), keyLeaks.Load(), "synthetic API key escaped")
				c.Eq(int32(0), promptLeaks.Load(), "synthetic prompt escaped")
			})
		}
	}
}

func TestChatProviderRedirectsStayOnOrigin(t *testing.T) {
	for _, cross := range []bool{false, true} {
		c := assert.NewCollecting(t)
		var foreign, same atomic.Int32
		sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { foreign.Add(1); w.WriteHeader(204) }))
		location := "/canonical"
		if cross {
			location = sink.URL + "/hop?synthetic-untrusted-location"
		}
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/canonical" {
				same.Add(1)
				data, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(data), "synthetic-chat-prompt") || r.Header.Get("Authorization") != "Bearer synthetic-chat-key" {
					t.Error("same-origin chat replay lost auth or prompt")
				}
				w.WriteHeader(204)
				return
			}
			w.Header().Set("Location", location)
			w.WriteHeader(308)
		}))
		p := NewChatCompletionsProxy(nil, nil, []OpenAIUpstream{{Name: "test", BaseURL: origin.URL, APIKey: "synthetic-chat-key"}}, nil, "test", slog.New(slog.DiscardHandler))
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"test","messages":[{"role":"user","content":"synthetic-chat-prompt"}]}`))
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if cross {
			c.Eq(502, rec.Code)
			c.Eq("", rec.Header().Get("Location"))
			c.NotStrContains(rec.Body.String(), "synthetic-untrusted-location")
			c.Eq(int32(0), same.Load())
		} else {
			c.Eq(204, rec.Code)
			c.Eq(int32(1), same.Load())
		}
		c.Eq(int32(0), foreign.Load())
		origin.Close()
		sink.Close()
	}
}
