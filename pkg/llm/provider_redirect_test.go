// SPDX-License-Identifier: Apache-2.0

package llm_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providers"
)

func TestProviderSenderRedirectsStayOnOrigin(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		for _, cross := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/cross=%t", status, cross), func(t *testing.T) {
				c := assert.NewCollecting(t)
				const key, prompt = "synthetic-provider-key", "synthetic-llm-prompt"
				const reply = `{"id":"msg_test","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`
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
					_, _ = io.WriteString(w, reply)
				}))
				defer foreign.Close()
				location := "/canonical"
				if cross {
					location = foreign.URL + "/steal?synthetic-untrusted-location"
				}
				original := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/canonical" {
						same.Add(1)
						data, _ := io.ReadAll(r.Body)
						replay := status == 307 || status == 308
						if (r.Method == http.MethodPost) != replay || strings.Contains(string(data), prompt) != replay || r.Header.Get("x-api-key") != key {
							t.Error("same-origin request lost its redirect semantics")
						}
						_, _ = io.WriteString(w, reply)
						return
					}
					w.Header().Set("Location", location)
					w.WriteHeader(status)
				}))
				defer original.Close()
				sender, err := llm.SenderForKey(providers.Provider{Name: "native", Kind: providers.KindAnthropic, BaseURL: original.URL}, key, &http.Transport{})
				c.Require().NoError(err)
				_, err = sender.Send(t.Context(), &msg.Request{Model: "claude-test", MaxTokens: 1, Messages: []msg.Message{{Role: msg.User, Content: []msg.Block{msg.Text{Text: prompt}}}}}, msg.EncodeOptions{})
				if cross {
					c.ErrorContains(err, "provider redirect would leave the configured origin")
					if err != nil {
						c.NotStrContains(err.Error(), "synthetic-untrusted-location")
					}
					c.Eq(int32(0), same.Load())
				} else {
					c.NoError(err)
					c.Eq(int32(1), same.Load())
				}
				c.Eq(int32(0), crossed.Load(), "no cross-origin redirect request")
				c.Eq(int32(0), keyLeaks.Load(), "synthetic API key escaped")
				c.Eq(int32(0), promptLeaks.Load(), "synthetic prompt escaped")
			})
		}
	}
}
