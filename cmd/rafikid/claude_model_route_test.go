package main

import (
	"context"
	"errors"
	"testing"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// proxiedClaude is a controller whose claude children are routed through the
// rafiki proxy, which is the shape the proxy's refusals apply to.
func proxiedClaude(t *testing.T, openrouterKey string) *Controller {
	t.Helper()
	t.Setenv("OPENROUTER_API_KEY", openrouterKey)
	c := &Controller{proxyURL: "http://127.0.0.1:1", proxyToken: "tok"}
	return c
}

func claudeReq(model, passthrough string) protocol.SpawnRequest {
	return protocol.SpawnRequest{Kind: protocol.KindClaude, Model: model, PassthroughAuth: passthrough}
}

func refusal(t *testing.T, err error) *connectapi.ControllerError {
	t.Helper()
	var ce *connectapi.ControllerError
	assert.NewCollecting(t).Require().True(errors.As(err, &ce), "want a ControllerError refusal, got %v", err)
	return ce
}

// The proxy answers a passthrough request for a non-Anthropic model with a 400
// on the child's first turn, and the child sits there. Refuse it at spawn.
func TestClaudeSpawnRefusesPassthroughWithANonAnthropicModel(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := proxiedClaude(t, "or-key")

	err := c.checkClaudeModelRoutable(claudeReq("z-ai/glm-5.3-flash", "on"), nil)

	ck.Require().Error(err, "passthrough on + an OpenRouter model must be refused")
	ce := refusal(t, err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.StrContains(ce.Message, "passthrough", "message")
	ck.StrContains(ce.Message, "z-ai/glm-5.3-flash", "message names the model")
}

// With no OpenRouter key the proxy answers 502 "openrouter not configured",
// which Claude Code retries -- the child looks busy and never answers.
func TestClaudeSpawnRefusesAnOpenRouterModelWithNoOpenRouterKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := proxiedClaude(t, "")

	err := c.checkClaudeModelRoutable(claudeReq("openai/gpt-5.6-sol", ""), nil)

	ck.Require().Error(err, "an OpenRouter model with no key must be refused")
	ce := refusal(t, err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.StrContains(ce.Message, "OPENROUTER_API_KEY", "message")
}

// Everything the proxy CAN serve must still spawn.
func TestClaudeSpawnAdmitsWhatTheProxyCanServe(t *testing.T) {
	cases := []struct {
		name, key, model, passthrough string
	}{
		{"openrouter model, key present", "or-key", "openai/gpt-5.6-sol", ""},
		{"openrouter model, passthrough off", "or-key", "openai/gpt-5.6-sol", "off"},
		{"anthropic id, passthrough on, no key", "", "anthropic/claude-opus-5-5", "on"},
		{"dashed anthropic id", "", "claude-opus-5-5", "on"},
		// A bare name routes to Anthropic: Claude Code's own aliases are bare.
		{"bare alias", "", "sonnet", "on"},
		{"no model", "", "", "on"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := proxiedClaude(t, tc.key)
			assert.NewCollecting(t).NoError(c.checkClaudeModelRoutable(claudeReq(tc.model, tc.passthrough), nil), "admit")
		})
	}
}

// The check models the proxy's refusals, so it only applies to children the
// proxy serves, and only to claude.
func TestClaudeModelCheckOnlyAppliesToProxiedClaudeChildren(t *testing.T) {
	ck := assert.NewCollecting(t)

	unproxied := &Controller{}
	t.Setenv("OPENROUTER_API_KEY", "")
	ck.NoError(unproxied.checkClaudeModelRoutable(claudeReq("openai/gpt-5.6-sol", "on"), nil), "no proxy URL: the child talks to whatever base URL is ambient")

	c := proxiedClaude(t, "")
	fundi := claudeReq("openai/gpt-5.6-sol", "on")
	fundi.Kind = protocol.KindFundi
	ck.NoError(c.checkClaudeModelRoutable(fundi, nil), "fundi is not proxied")
}

// Spawn must run the check before anything is created.
func TestSpawnRefusesAnUnroutableClaudeModel(t *testing.T) {
	c := selectFixture(t, "")
	c.proxyURL, c.proxyToken = "http://127.0.0.1:1", "tok"
	t.Setenv("OPENROUTER_API_KEY", "")
	before := len(c.st.List())

	_, err := c.Spawn(context.Background(), claudeReq("openai/gpt-5.6-sol", ""), users.Identity{})

	ck := assert.NewCollecting(t)
	ck.Require().Error(err, "Spawn must refuse")
	ck.StrContains(err.Error(), "OPENROUTER_API_KEY", "refusal")
	ck.Eq(before, len(c.st.List()), "a refused spawn registers no child")
}

// A custom registry that names no native provider still gets the built-in
// native route, exactly as it did before the registry gained an opinion about
// it. An entry under that name of another kind is not a usable native
// endpoint, so the default takes over there too.
func TestClaudeSpawnAdmitsAnAnthropicIDWithNoAnthropicProvider(t *testing.T) {
	for _, name := range []string{"absent", "wrong kind"} {
		c := proxiedClaude(t, "synthetic-router-key")
		t.Setenv("ANTHROPIC_API_KEY", "synthetic-ambient-key")
		c.providers = providers.Default()
		c.providers.DefaultProvider = "openrouter"
		delete(c.providers.Providers, "anthropic")
		if name == "wrong kind" {
			c.providers.Providers["anthropic"] = providers.Provider{Name: "anthropic", Kind: providers.KindAnthropicOpenRouter}
		}
		ck := assert.NewCollecting(t)
		for _, model := range []string{"claude-opus-4-8", "anthropic/claude-opus-4-8", ""} {
			for _, auth := range []string{"on", "off"} {
				ck.NoError(c.checkClaudeModelRoutable(claudeReq(model, auth), nil), "%s model=%q auth=%q", name, model, auth)
			}
		}
		ck.NoError(c.checkClaudeModelRoutable(claudeReq("openai/gpt-5", "off"), nil), "configured direct slash route remains available")
	}
}

// A native tier spelling requires the native route even when the catalog cannot
// resolve it yet. The built-in native provider supplies that route whether the
// registry names an anthropic entry or not.
func TestClaudeSpawnAdmitsNativeTierWithColdCatalog(t *testing.T) {
	ck := assert.NewAborting(t)
	c := proxiedClaude(t, "synthetic-router-key") // nil catalog
	for _, model := range []string{"anthropic/opus-latest", "~anthropic/claude-opus-latest", "anthropic/opus-latest[sort=price]", "anthropic/claude-opus-latest[nodata]", "~anthropic/claude-opus-latest[sort=price]"} {
		ck.NoError(c.checkClaudeModelRoutable(claudeReq(model, "on"), nil), "native route exists; catalog may still warm")
	}
	c.providers = providers.Default()
	delete(c.providers.Providers, "anthropic")
	c.providers.DefaultProvider = "openrouter"
	for _, model := range []string{"anthropic/opus-latest", "~anthropic/claude-opus-latest", "anthropic/opus-latest[sort=price]", "anthropic/claude-opus-latest[nodata]", "~anthropic/claude-opus-latest[sort=price]"} {
		ck.NoError(c.checkClaudeModelRoutable(claudeReq(model, "on"), nil), "built-in native provider keeps the route")
	}
	ck.NoError(c.checkClaudeModelRoutable(claudeReq("~anthropic/non-tier-model", "off"), nil), "ordinary slash model uses OpenRouter")
}

// The spawn-time check asks whether THIS spawn's selection has an OpenRouter
// entry: a selection that lacks one refuses even when the daemon holds a
// central OpenRouter key, and one that names openrouter admits a slash model
// with no central key at all.
func TestClaudeModelRouteUsesTheSpawnSelection(t *testing.T) {
	c := assert.NewCollecting(t)

	withCentral := proxiedClaude(t, "or-key")
	err := withCentral.checkClaudeModelRoutable(claudeReq("openai/gpt-5.6-sol", ""), providerkeys.Selection{"anthropic": "central"})
	ce := refusal(t, err)
	c.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	c.StrContains(ce.Message, "openrouter", "refusal names openrouter")

	noCentral := proxiedClaude(t, "")
	c.NoError(noCentral.checkClaudeModelRoutable(claudeReq("openai/gpt-5.6-sol", ""), providerkeys.Selection{"openrouter": "acme"}), "a selection naming openrouter admits the slash model")

	perr := noCentral.checkClaudeModelRoutable(claudeReq("z-ai/glm-5.3-flash", "on"), providerkeys.Selection{"openrouter": "acme"})
	ce = refusal(t, perr)
	c.StrContains(ce.Message, "passthrough", "passthrough on a slash model keeps its own refusal")
}
