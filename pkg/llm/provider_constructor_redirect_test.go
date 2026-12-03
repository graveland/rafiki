// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providers"
)

func TestAllProviderSenderConstructorsRejectForeignRedirect(t *testing.T) {
	for _, kind := range []string{"anthropic", "anthropic-openrouter", "openai", "openai-responses", "anthropic-bearer", "openai-responses-chatgpt"} {
		t.Run(kind, func(t *testing.T) {
			c := assert.NewCollecting(t)
			var original, foreign atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { foreign.Add(1); w.WriteHeader(204) }))
			defer target.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				original.Add(1)
				w.Header().Set("Location", target.URL+"/hop?synthetic-location")
				w.WriteHeader(308)
			}))
			defer origin.Close()
			rt := &http.Transport{}
			defer rt.CloseIdleConnections()
			p := providers.Provider{Name: "test", Kind: providers.Kind(kind), BaseURL: origin.URL}
			var sender Sender
			var err error
			switch kind {
			case "anthropic-bearer":
				sender = NewAnthropicBearerSender(origin.URL, "synthetic-bearer", rt)
			case "openai-responses-chatgpt":
				sender, err = NewChatGPTResponsesSender(p, StaticToken("synthetic-chatgpt"), nil, rt)
				c.Require().NoError(err)
				sender.(*responsesSender).baseURL = origin.URL // fixed production URL; never dial it in tests
			default:
				sender, err = SenderForKey(p, "synthetic-key", rt)
			}
			c.Require().NoError(err)
			_, err = sender.Send(t.Context(), &msg.Request{Model: "test", MaxTokens: 2, Messages: []msg.Message{{Role: msg.User, Content: []msg.Block{msg.Text{Text: "synthetic prompt"}}}}}, msg.EncodeOptions{})
			c.ErrorContains(err, "provider redirect would leave the configured origin")
			if err != nil {
				c.NotStrContains(err.Error(), "synthetic-location")
			}
			c.Eq(int32(1), original.Load(), "must exercise the constructor's real HTTP sender")
			c.Eq(int32(0), foreign.Load(), "foreign target receives no request")
		})
	}
}
