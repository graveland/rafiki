// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providers"
)

func TestProviderWithoutAPIKeyEnvSpendsAUserKey(t *testing.T) {
	c := assert.NewCollecting(t)
	var got atomic.Value
	srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		got.Store(r.Header.Get("X-Api-Key"))
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
`, srv.URL))
	ks := KeySource(func(context.Context, string) (Credential, error) {
		return Credential{Value: "user-key", ID: "owner/p/mine"}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil)
	c.Require().NoError(err, "send")
	c.Eq("user-key", got.Load(), "the user key must be sent")
}

func TestPrimaryWithNoKeySendsUnauthenticatedAndHintsOn401(t *testing.T) {
	c := assert.NewCollecting(t)
	var hits atomic.Int32
	var got atomic.Value
	srv := keysourceAnthropicServer(t, func(r *http.Request) (int, string) {
		hits.Add(1)
		got.Store(r.Header.Get("X-Api-Key"))
		return http.StatusUnauthorized, `{"type":"error","error":{"type":"authentication_error","message":"no key"}}`
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "p"

[providers.p]
kind = "anthropic"
base_url = %q
`, srv.URL))
	ks := KeySource(func(context.Context, string) (Credential, error) {
		return Credential{ID: centralKeyID}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("p/m"), nil)
	c.Require().Error(err, "a 401 must reach the caller")
	var apiErr *msg.APIError
	c.True(errors.As(err, &apiErr), "error %T must still carry the upstream *msg.APIError", err)
	c.StrContains(err.Error(), "rafiki key add p/<name>", "the error must say how to add a key")
	c.Eq(int32(1), hits.Load(), "hits")
	c.Eq("", got.Load(), "no key header")
}

func TestFallbackWithNoKeyIsNeverContacted(t *testing.T) {
	c := assert.NewCollecting(t)
	var backupHits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"upstream unavailable"}}`
	})
	backup := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		backupHits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
fallback = ["backup"]

[providers.backup]
kind = "anthropic"
base_url = %q
`, primary.URL, backup.URL))
	ks := KeySource(func(_ context.Context, provider string) (Credential, error) {
		if provider == "primary" {
			return Credential{Value: "primary-key", ID: "owner/primary/mine"}, nil
		}
		return Credential{ID: centralKeyID}, nil
	})
	client, err := NewClient(WithProviders(set), WithKeySource(ks), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	c.Require().Error(err, "the primary's failure must reach the caller")
	var apiErr *msg.APIError
	c.True(errors.As(err, &apiErr), "error %T must be the primary's *msg.APIError", err)
	if apiErr != nil {
		c.Eq(http.StatusServiceUnavailable, apiErr.Status, "primary status")
	}
	c.Eq(int32(0), backupHits.Load(), "a fallback with no key must never receive the request")
}

func TestSenderForSourceResolvesAKeyWithoutAPIKeyEnv(t *testing.T) {
	c := assert.NewCollecting(t)
	ks := KeySource(func(context.Context, string) (Credential, error) { return Credential{}, nil })
	sender, err := SenderForSource(providers.Provider{Name: "a", Kind: providers.KindAnthropic, BaseURL: "http://127.0.0.1:1"}, ks, nil)
	c.Require().NoError(err, "SenderForSource")
	c.True(senderUsesKeySource(sender), "a provider without api_key_env must still resolve per request")
}

// A rejected key is the upstream's to explain; only a request that carried none
// is told how to add one.
func TestRejectedKeyGetsNoAddKeyHint(t *testing.T) {
	c := assert.NewCollecting(t)
	srv := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		return http.StatusUnauthorized, `{"type":"error","error":{"type":"authentication_error","message":"bad key"}}`
	})
	for _, kind := range []providers.Kind{providers.KindAnthropic, providers.KindOpenAIResponses} {
		for _, value := range []string{"", "sk-rejected"} {
			sender, err := SenderForSource(providers.Provider{Name: "p", Kind: kind, BaseURL: srv.URL},
				func(context.Context, string) (Credential, error) { return Credential{Value: value}, nil }, nil)
			c.Require().NoError(err, "SenderForSource")
			_, err = sender.Send(context.Background(), userTextRequest("m"), msg.EncodeOptions{})
			c.Require().Error(err, "a 401 is an error")
			if value == "" {
				c.StrContains(err.Error(), "rafiki key add p/", "%s unkeyed", kind)
			} else {
				c.NotStrContains(err.Error(), "rafiki key add", "%s keyed", kind)
			}
		}
	}
}

// A client with no key source must not hand the prompt to a fallback built
// without a key either.
func TestStaticFallbackWithNoKeyIsNeverContacted(t *testing.T) {
	c := assert.NewCollecting(t)
	var backupHits atomic.Int32
	primary := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		return http.StatusServiceUnavailable, `{"type":"error","error":{"type":"api_error","message":"down"}}`
	})
	backup := keysourceAnthropicServer(t, func(*http.Request) (int, string) {
		backupHits.Add(1)
		return http.StatusOK, ""
	})
	set := keysourceParseSet(t, fmt.Sprintf(`
default_provider = "primary"

[providers.primary]
kind = "anthropic"
base_url = %q
fallback = ["backup"]

[providers.backup]
kind = "anthropic"
base_url = %q
`, primary.URL, backup.URL))
	client, err := NewClient(WithProviders(set), WithBreaker(15*time.Minute), WithLogger(testLogger(t)))
	c.Require().NoError(err, "NewClient")
	_, err = client.send(context.Background(), SendMeta{}, userTextRequest("primary/m"), nil)
	var apiErr *msg.APIError
	c.Require().True(errors.As(err, &apiErr), "want the primary's error, got %v", err)
	c.Eq(http.StatusServiceUnavailable, apiErr.Status, "primary status")
	c.Eq(int32(0), backupHits.Load(), "backup hits")
}
