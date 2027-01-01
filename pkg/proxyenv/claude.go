// SPDX-License-Identifier: Apache-2.0

// Package proxyenv builds the environment that points a Claude Code process at
// a rafiki proxy.
//
// It exists because two callers need byte-identical behaviour and got it wrong
// independently: `rafiki claude` launches Claude Code interactively, and the
// fundi daemon spawns `--kind claude` children. A difference between them shows
// up as a child whose turns land on the wrong conversation, or one that quietly
// bypasses the proxy altogether — neither of which errors.
package proxyenv

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// ChildTokenHeader carries the per-child secret a claude child proves itself
// to the proxy with, for key selection only. ProviderKeyHeader names the user
// provider key a user-token request selects, as "provider/name,...".
const (
	ChildTokenHeader  = "X-Rafiki-Child-Token"
	ProviderKeyHeader = "X-Rafiki-Provider-Key"
)

// Managed are the variables this package sets. They are stripped from the
// inherited environment before being set, so that launching a session from
// inside one does not adopt the outer session's base URL, model or correlation
// header — which would land the child's turns on the parent's conversation and
// make a nested run read as a continuation of the outer one.
var Managed = []string{
	"ANTHROPIC_BASE_URL",
	"ANTHROPIC_AUTH_TOKEN",
	"ANTHROPIC_CUSTOM_HEADERS",
	"ANTHROPIC_CUSTOM_MODEL_OPTION",
	"ANTHROPIC_CUSTOM_MODEL_OPTION_NAME",
	"ANTHROPIC_MODEL",
	"CLAUDE_CODE_AUTO_COMPACT_WINDOW",
	"RAFIKI_MCP_TOKEN",
}

// Credentials must not reach a proxied child. Claude Code presents
// ANTHROPIC_API_KEY as x-api-key, which bypasses the bearer the proxy
// authenticates on and defeats the capture the proxy exists for. The OpenRouter
// key is the server's business and never the client's.
var Credentials = []string{"ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"}

// Defaults are appended only when the inherited environment says nothing about
// them: each asserts a fact about the proxy, and an explicit user setting —
// even a disagreeing one — outranks a default.
var Defaults = []string{
	// Claude Code feeds its 300s stream idle watchdog from raw socket bytes
	// (so SSE keep-alive pings count as activity) only when a byte monitor is
	// attached to the response — and it attaches that monitor only when the
	// base URL host is exactly api.anthropic.com. Through any proxy the
	// monitor is skipped, pings stop counting, and a thinking phase with more
	// than 300s between content events dies with "Response stalled
	// mid-stream" even though bytes flowed the whole time. rafiki's
	// /v1/messages face is a byte-faithful passthrough, so declare it
	// first-party and keep the watchdog fed. (Verified against claude
	// v2.1.220: Yd→d6r→T1e host check gating _chunkTimes via uZc/MRg.)
	"_CLAUDE_CODE_ASSUME_FIRST_PARTY_BASE_URL=1",
}

// toolSearchEnv governs Claude Code's deferred-tool ("tool search") mode: it
// omits most tools from tools[] and sends tool_reference blocks the model
// resolves on demand. Only Anthropic models can call a tool that was omitted,
// so an OpenRouter-routed request carrying them comes back as a hard 400
// ("Deferred custom tools are only supported on Anthropic models") on the
// session's very first turn.
//
// Claude Code disables the mode itself behind a custom base URL — but the
// check is Yd(), the SAME predicate _CLAUDE_CODE_ASSUME_FIRST_PARTY_BASE_URL
// above overrides for the byte watchdog. Setting that variable therefore
// re-enables tool search as a side effect, and the two features cannot be
// separated from the outside: this variable is the only lever over whether
// search is on at all. Which tools stay in tools[] is a separate, per-server
// lever: the `alwaysLoad` key on an MCP server entry (ClaudeOptions.DeferTools)
// or a tool's `anthropic/alwaysLoad` _meta (the MCP face's marking).
// (claude v2.1.220: s3() → `!ENABLE_TOOL_SEARCH && provider==="firstParty" &&
// !Yd()`; a falsy value short-circuits via WKr()==="standard".)
const toolSearchEnv = "ENABLE_TOOL_SEARCH"

// mcpTokenEnv is the variable Claude carries the proxy's own bearer as, for
// the MCP agent-control server's Authorization header. It must be in
// Managed: without stripping, a nested launch from inside a proxied session
// would adopt the outer session's MCP token, exactly as ANTHROPIC_BASE_URL
// would without the same treatment.
const mcpTokenEnv = "RAFIKI_MCP_TOKEN"

// mcpServerName is the JSON key under mcpServers, and — by Claude Code's own
// convention — the prefix every tool it exposes appears under
// (mcp__rafiki__agent_spawn, etc).
const mcpServerName = "rafiki"

// mcpPath is the MCP agent-control surface's mount path. It cannot be
// imported from cmd/rafikid/mcp_face.go's mcpFacePath constant: proxyenv is
// a leaf package used by both the rafiki and rafikid binaries, and
// cmd/rafikid is a main package neither may import. Grep the other side
// before changing either.
const mcpPath = "/mcp"

// mcpServerPath is the per-server MCP mount prefix rafikid serves for a
// claude child: <base>/mcp/s/<name>, authenticated with the same per-child
// token as /mcp.
const mcpServerPath = "/mcp/s/"

// mcpServerNameRe is the only shape an MCP config key may take. The key is
// what Claude Code prefixes tool names with, so rafiki normalizes names to
// this character class before handing them here; anything else (a dash, a
// slash, an empty string) is skipped rather than written into Claude Code's
// config.
var mcpServerNameRe = regexp.MustCompile(`^[a-zA-Z0-9_]{1,64}$`)

// AnthropicModel reports whether model is served by Anthropic, and so can use
// the deferred tools Claude Code would otherwise send to a model that cannot
// call them. `rafiki claude` also uses it to refuse --passthrough-auth against
// a model a Claude subscription cannot buy, before the session starts.
//
// This is a shape test rather than a catalog lookup on purpose: proxyenv is a
// leaf package, the answer is needed before any network is available, and
// being wrong in the "not Anthropic" direction only costs a fatter tools[]
// while being wrong the other way costs the whole session.
//
// Note it is deliberately no substitute for the proxy's own check: a name this
// predicate accepts may still be resolved downstream to an OpenRouter slash id
// (routing.ResolveModel, or a provider declaration's real id), and
// "~anthropic/..." keeps its tilde and routes to OpenRouter even though the
// predicate calls it Anthropic. It is a launch-time courtesy that errs toward
// letting work through; the proxy's 400 remains the authority.
func AnthropicModel(model string) bool {
	if model == "" {
		return true // no override: Claude Code picks one of its own Anthropic ids
	}
	m := strings.ToLower(strings.TrimPrefix(model, "~"))
	m = strings.TrimPrefix(m, "anthropic/")
	if strings.Contains(m, "/") {
		return false // another provider's OpenRouter slash id
	}
	// A "<tier>-latest" name (anthropic/opus-latest, or a bare one the proxy will
	// refuse) is Anthropic's; every other provider is reachable only through a
	// slash id, caught above.
	return strings.HasPrefix(m, "claude") || strings.HasSuffix(m, "-latest")
}

// DeferrableModel reports whether a child on model may be sent deferred
// tools. It is AnthropicModel without the "~" spellings, which route to
// OpenRouter.
func DeferrableModel(model string) bool {
	return !strings.HasPrefix(model, "~") && AnthropicModel(model)
}

// RestartModel reports the bare model id a running claude child can be
// restarted onto in place, and whether model qualifies.
//
// A restart rebuilds argv only: the launch environment (the registered custom
// model option, tool-search) is fixed, and Claude Code rejects a plain --model
// that is not one of its own Anthropic ids. So only a concrete Anthropic id
// ("claude-opus-5", with or without the "anthropic/" prefix the catalog
// spells) qualifies; a "<tier>-latest" name or another provider's slash id
// needs the launch-time registration and goes through a fork instead.
func RestartModel(model string) (string, bool) {
	bare := strings.TrimPrefix(strings.TrimSpace(model), "anthropic/")
	if strings.Contains(bare, "/") || !strings.HasPrefix(strings.ToLower(bare), "claude") {
		return "", false
	}
	return bare, true
}

// ClaudeOptions describes one proxied Claude Code session.
type ClaudeOptions struct {
	// ManagedChild disables native auto-memory for supervised Claude launches.
	ManagedChild bool
	// URL is the rafiki base URL. Empty means "not proxied": Claude sets
	// no proxy settings, so the caller talks to Anthropic directly. Managed
	// children still disable native auto-memory.
	URL string
	// Token is the proxy's bearer. Claude Code requires a non-empty auth token
	// to send anything to a custom base URL at all, so an empty one is
	// replaced with a placeholder rather than omitted.
	Token string
	// MCPToken is the credential the injected MCP config authenticates with.
	// Empty falls back to Token, which is what keeps the interactive path (where
	// the two are the same user token) unchanged. The child paths set it
	// separately because their proxy bearer must stay the per-boot secret for
	// billing attribution while their MCP credential identifies one child.
	MCPToken string
	// PassthroughAuth leaves the client's own upstream credential in charge.
	// ANTHROPIC_AUTH_TOKEN is not set at all — its presence is exactly what
	// makes Claude Code choose API-key auth over its OAuth subscription — and
	// rafiki's own token moves to the X-Rafiki-Token header, where the proxy
	// reads it without colliding with the caller's Authorization.
	PassthroughAuth bool
	// Model may be empty, leaving Claude Code's own default in place.
	Model string
	// AutoCompactWindow of 0 leaves Claude Code's default threshold alone.
	AutoCompactWindow int
	// Headers are sent via ANTHROPIC_CUSTOM_HEADERS. Order is normalised so a
	// respawn with the same inputs produces the same environment.
	Headers map[string]string
	// EagerTools forces Claude Code's tool search OFF by setting
	// ENABLE_TOOL_SEARCH=false, REPLACING any inherited value.
	//
	// It is the opt-in of a caller that must see every tool at once: the tool
	// listings (`pkg/executor/admin.go`, `cmd/rafikid/claude_tools.go`), and any
	// call that sets it beside DeferTools. Replacing rather than deferring to
	// the environment is deliberate: an ambient ENABLE_TOOL_SEARCH would
	// otherwise silently undo the guarantee this option buys.
	EagerTools bool
	// DeferTools turns Claude Code's tool search on for a child whose rafiki
	// server says, tool by tool, which definitions may be deferred. It marks
	// the rafiki server alwaysLoad, so a tool the server does not mark stays
	// loaded and Claude Code waits for the server before the first turn.
	//
	// EagerTools wins when both are set, and a model DeferrableModel refuses
	// is treated as EagerTools: only Anthropic models accept a deferred tool.
	// An inherited falsy ENABLE_TOOL_SEARCH (envFalsy) keeps every tool loaded,
	// which is how an operator turns the feature off on one machine; any other
	// inherited value is replaced.
	DeferTools bool
	// MCPServers names the servers the injected MCP config also points at,
	// each at <base>/mcp/s/<name>. The caller passes NORMALIZED names: Claude
	// Code keeps a dash in a tool name while rafiki's own runtime turns it into
	// an underscore, and both must produce mcp__linear_acme__create_issue. A
	// name outside [a-zA-Z0-9_]{1,64} or equal to "rafiki" is skipped.
	MCPServers []string
}

// mcpServerConfig is one entry of a Claude Code --mcp-config document's
// "mcpServers" map, for the "http" transport.
type mcpServerConfig struct {
	Type    string            `json:"type"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	// AlwaysLoad keeps a server's tools out of deferred tool search: Claude
	// Code loads every one of them before the first turn.
	AlwaysLoad bool `json:"alwaysLoad,omitempty"`
}

// mcpConfigJSON returns the bare inline MCP-server JSON document that wires
// the rafiki agent-control MCP surface into a Claude Code session pointed at
// baseURL, plus one entry per name in servers at baseURL + "/mcp/s/<name>".
// It is the shape claudeargv.Params.MCPConfig expects; Build itself
// prepends the "--mcp-config=" prefix, so rendering the flag belongs to the
// argv producers (claudeargv.Build for daemon-managed children, and the
// caller-side render of Values for anything else), never to this value: a
// caller that feeds the returned string to Params verbatim must get one
// --mcp-config element, not a doubled one. The token travels as a placeholder
// Claude Code expands from the RAFIKI_MCP_TOKEN environment variable at
// connect time, never inline; argv is world-readable via ps on this machine.
// Keys are emitted sorted (encoding/json orders map keys); an empty servers
// list produces a document holding only the rafiki entry.
// alwaysLoad, when set, marks the rafiki entry alone alwaysLoad so its tools
// load eagerly however the server marks them (see ClaudeOptions.DeferTools).
func mcpConfigJSON(baseURL string, servers []string, alwaysLoad bool) string {
	entries := map[string]mcpServerConfig{
		mcpServerName: {
			Type: "http",
			URL:  baseURL + mcpPath,
			Headers: map[string]string{
				"Authorization": "Bearer ${" + mcpTokenEnv + "}",
			},
			AlwaysLoad: alwaysLoad,
		},
	}
	for _, name := range servers {
		if name == mcpServerName || !mcpServerNameRe.MatchString(name) {
			continue
		}
		entries[name] = mcpServerConfig{
			Type: "http",
			URL:  baseURL + mcpServerPath + name,
			Headers: map[string]string{
				"Authorization": "Bearer ${" + mcpTokenEnv + "}",
			},
		}
	}
	doc := struct {
		MCPServers map[string]mcpServerConfig `json:"mcpServers"`
	}{
		MCPServers: entries,
	}
	b, err := json.Marshal(doc)
	if err != nil {
		// doc's only variable content is baseURL and the server names, both
		// ordinary strings; json.Marshal cannot fail on this shape.
		panic("proxyenv: marshaling mcp config: " + err.Error())
	}
	return string(b)
}

// Values are the argv-shaped decisions Claude makes, returned as data so the
// caller can put them in claudeargv.Params instead of appending pre-rendered
// argv. Returning argv is what let two producers emit --model and forced
// daraja to reconcile them by scanning argv at launch.
type Values struct {
	// MCPConfig is the bare inline MCP-server JSON for
	// claudeargv.Params.MCPConfig, which itself prepends the --mcp-config=
	// prefix when it renders argv. This is the bare document, NOT the rendered
	// element — every consumer feeds it to Params verbatim, and a prefix here
	// would come out of Build doubled (--mcp-config=--mcp-config={...}). Empty
	// when no proxy URL is configured.
	MCPConfig string
	// ModelArgs is the custom-model-option --model pair for
	// claudeargv.Params.ModelArgs, or nil when no model override applies.
	ModelArgs []string
}

// envFalsy reports whether v is a value Claude Code reads as off. An empty
// value counts as unset, not off.
func envFalsy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "0", "false", "no", "off":
		return true
	}
	return false
}

// ClaudeEnv returns the proxied environment derived from environ, plus its
// argv decisions as data. It is the package's ONLY entry point: callers that
// need argv render what Values carries (claudeargv.Build prepends the
// --mcp-config= prefix to MCPConfig; ModelArgs is already the --model pair),
// which keeps the env and the argv from being two producers of the same flags.
//
// The returned environment is complete rather than a set of additions, because
// stripping is half the job and you cannot un-set a variable by appending to a
// list.
func ClaudeEnv(environ []string, o ClaudeOptions) ([]string, Values) {
	if o.ManagedChild {
		// Both disable a Claude Code feature a supervised child must not use,
		// and both REPLACE an inherited value so an ambient setting cannot
		// undo them.
		environ = overrideEnv(environ, "CLAUDE_CODE_DISABLE_AUTO_MEMORY", "1")
		environ = overrideEnv(environ, "CLAUDE_CODE_DISABLE_ARTIFACT", "1")
	}
	if o.URL == "" {
		return slices.Clone(environ), Values{} // no proxy settings
	}
	// Tool search is on only when the child asked for it, did not also ask for
	// eager tools, and its model can call a tool that tools[] omitted. An
	// inherited falsy ENABLE_TOOL_SEARCH is an operator turning the feature off
	// on this machine, so it lands on the eager side instead.
	deferTools := o.DeferTools && !o.EagerTools && DeferrableModel(o.Model)
	eager := o.EagerTools || (o.DeferTools && !deferTools)
	if deferTools {
		for _, e := range environ {
			if k, v, _ := strings.Cut(e, "="); k == toolSearchEnv && envFalsy(v) {
				deferTools, eager = false, true
			}
		}
	}

	env := make([]string, 0, len(environ)+8)
	present := make(map[string]bool, len(environ))
	for _, e := range environ {
		k, _, _ := strings.Cut(e, "=")
		if slices.Contains(Managed, k) || slices.Contains(Credentials, k) {
			continue
		}
		// An overridden tool-search setting is dropped with the managed names,
		// not shadowed: the child's environ must carry ENABLE_TOOL_SEARCH
		// exactly once (see ClaudeOptions.EagerTools, ClaudeOptions.DeferTools).
		if (eager || deferTools) && k == toolSearchEnv {
			continue
		}
		present[k] = true
		env = append(env, e)
	}

	env = append(env, "ANTHROPIC_BASE_URL="+o.URL)
	// The MCP agent-control surface's token travels by environment, never
	// inline in argv: argv is world-readable via ps on this machine, and
	// --mcp-config below carries only a placeholder Claude Code expands.
	mcpToken := o.Token
	if o.MCPToken != "" {
		mcpToken = o.MCPToken
	}
	env = append(env, mcpTokenEnv+"="+mcpToken)
	var v Values
	v.MCPConfig = mcpConfigJSON(o.URL, o.MCPServers, deferTools)
	if !o.PassthroughAuth {
		token := o.Token
		if token == "" {
			// Claude Code will not send to a custom base URL without one; a proxy
			// that authenticates by other means (tailnet identity, anonymous dev)
			// still needs the field populated. Under PassthroughAuth the opposite
			// is true: the variable must be absent so Claude Code's own OAuth
			// credential takes over, and the placeholder would defeat the feature.
			token = "rafiki"
		}
		env = append(env, "ANTHROPIC_AUTH_TOKEN="+token)
	}
	for _, d := range Defaults {
		k, _, _ := strings.Cut(d, "=")
		if !present[k] {
			env = append(env, d)
		}
	}

	switch {
	case eager:
		// Unconditional: the eager side's guarantee — a rafiki workspace-tools
		// child gets its tools eagerly — must not be undone by an ambient variable,
		// nor is an Anthropic model an exception (it can call omitted tools, but
		// the child has just had its built-ins removed and needs the replacements
		// in front of it). A DeferTools child lands here too when its model cannot
		// call a tool tools[] omitted, or an operator turned ENABLE_TOOL_SEARCH off.
		env = append(env, toolSearchEnv+"=false")
	case deferTools:
		// Only a DeferrableModel reaches here, and its rafiki server entry is
		// alwaysLoad: tools the MCP face does not mark deferrable stay in
		// tools[] for the first turn.
		env = append(env, toolSearchEnv+"=true")
	case !present[toolSearchEnv] && !AnthropicModel(o.Model):
		env = append(env, toolSearchEnv+"=false")
	}

	headers := o.Headers
	if (o.PassthroughAuth && o.Token != "") || o.MCPToken != "" {
		// Copy rather than mutate: the caller owns this map and may reuse it.
		headers = make(map[string]string, len(o.Headers)+2)
		maps.Copy(headers, o.Headers)
		if o.PassthroughAuth && o.Token != "" {
			headers["X-Rafiki-Token"] = o.Token
		}
		if o.MCPToken != "" {
			// The same per-child secret behind RAFIKI_MCP_TOKEN proves which
			// child is calling the proxy, for key selection only.
			headers[ChildTokenHeader] = o.MCPToken
		}
	}
	if h := FormatHeaders(headers); h != "" {
		env = append(env, "ANTHROPIC_CUSTOM_HEADERS="+h)
	}

	if o.Model != "" {
		// Register the model as a custom /model option rather than setting
		// ANTHROPIC_MODEL or passing a bare --model. Claude Code validates
		// those against a client-side allowlist of Anthropic ids and rejects
		// anything else BEFORE a request leaves, which makes every OpenRouter
		// slash id and every <family>-latest alias unreachable. A registered
		// custom option is sent verbatim, leaving resolution to the proxy —
		// the only side that can do it.
		env = append(env,
			"ANTHROPIC_CUSTOM_MODEL_OPTION="+o.Model,
			"ANTHROPIC_CUSTOM_MODEL_OPTION_NAME=rafiki: "+o.Model,
		)
		v.ModelArgs = []string{"--model", o.Model}
		if o.AutoCompactWindow > 0 {
			// Claude Code assumes a 200K context for a proxied model it cannot
			// verify, so it compacts at the wrong point for the real window.
			env = append(env, fmt.Sprintf("CLAUDE_CODE_AUTO_COMPACT_WINDOW=%d", o.AutoCompactWindow))
		}
	}
	return env, v
}

// overrideEnv drops any inherited copy of key and appends key=value, so the
// environ carries the variable exactly once with the required value.
func overrideEnv(environ []string, key, value string) []string {
	prefix := key + "="
	environ = slices.DeleteFunc(slices.Clone(environ), func(e string) bool {
		return strings.HasPrefix(e, prefix)
	})
	return append(environ, prefix+value)
}

// FormatHeaders renders headers for ANTHROPIC_CUSTOM_HEADERS.
//
// The separator is a literal newline and nothing else. A comma, a semicolon or
// an escaped "\n" each silently collapse into ONE malformed header — no error,
// the correlation simply stops working. That single fact is why the daemon
// needs an environment file at all: systemd's Environment= is line-based and
// cannot carry this value (see paths.ServiceEnvFile).
//
// Keys are emitted in sorted order so the same inputs always produce the same
// string; an environment that differs run to run is needless noise when
// diffing what a child was actually given.
func FormatHeaders(h map[string]string) string {
	if len(h) == 0 {
		return ""
	}
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		// A newline in a value would forge an extra header; a header whose
		// value contains one is malformed anyway, so drop it rather than emit
		// something the proxy would read as two.
		if strings.ContainsAny(h[k], "\n\r") {
			continue
		}
		parts = append(parts, k+": "+h[k])
	}
	return strings.Join(parts, "\n")
}
