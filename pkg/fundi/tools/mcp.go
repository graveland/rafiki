package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// mcpClientName is the Implementation.Name fundi advertises to every MCP
// server it connects to.
const mcpClientName = "fundi"

// MCPServerConfig describes one entry in .mcp.json's "mcpServers" map. A
// stdio server sets Command (and optionally Args/Env); an HTTP server sets
// URL (and optionally Headers). Exactly one of Command/URL is expected to be
// set per the .mcp.json convention.
type MCPServerConfig struct {
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// ViaExecutor, when set, means this server lives on an EXECUTOR's machine
	// rather than this process's: either a process the executor hosts by a
	// name its operator declared (Command), or an HTTP endpoint its operator
	// declared (Proxy). The entry's own command/args/env/url must then be
	// absent — the argv and the environment belong to the machine that holds
	// the credentials, and nothing secret travels to the daemon.
	ViaExecutor *MCPViaExecutor `json:"via_executor,omitempty"`
}

// MCPViaExecutor says where a server reachable only through the executor plane
// lives, and which declared name on that machine serves it.
type MCPViaExecutor struct {
	// Selector picks the executor(s) by label, as every other selector does.
	// A malformed selector EXCLUDES rather than admits.
	Selector string `json:"selector"`
	// Exactly one of Command (a --mcp-command name on the executor) or Proxy
	// (a --proxy name on the executor).
	Command string `json:"command,omitempty"`
	Proxy   string `json:"proxy,omitempty"`
}

// MCPConfig mirrors the standard .mcp.json shape:
//
//	{"mcpServers": {"name": {"command": "...", "args": [...], "env": {...}}}}
//
// or, for an HTTP server, {"url": "...", "headers": {...}}.
type MCPConfig struct {
	MCPServers map[string]MCPServerConfig `json:"mcpServers"`
}

// LoadMCPConfig reads and parses the .mcp.json file at path.
func LoadMCPConfig(path string) (MCPConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return MCPConfig{}, fmt.Errorf("mcp: reading config %s: %w", path, err)
	}
	var cfg MCPConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return MCPConfig{}, fmt.Errorf("mcp: parsing config %s: %w", path, err)
	}
	// A via_executor entry is refused HERE, by name, rather than at dial time:
	// a config error that degrades into "no tools" is invisible, and this one
	// is a deploy mistake, not third-party fragility.
	for name, sc := range cfg.MCPServers {
		if err := sc.validate(name); err != nil {
			return MCPConfig{}, fmt.Errorf("mcp: config %s: %w", path, err)
		}
	}
	return cfg, nil
}

// validate refuses a server whose shape cannot be honoured, naming the server.
//
// via_executor's own command/proxy are SIBLINGS of the entry's top-level
// command/args/env/url, and only one set may be present: the argv and the
// environment live on the executor (they are what the operator declared, and
// what the daemon must not be able to change), so an entry carrying both is
// ambiguous about which machine runs what.
func (sc MCPServerConfig) validate(name string) error {
	ve := sc.ViaExecutor
	if ve == nil {
		return nil
	}
	if sc.Command != "" || len(sc.Args) > 0 || len(sc.Env) > 0 || sc.URL != "" {
		return fmt.Errorf("server %q: via_executor cannot be combined with the entry's own command/args/env/url — the argv and environment live on the executor", name)
	}
	switch {
	case ve.Command == "" && ve.Proxy == "":
		return fmt.Errorf("server %q: via_executor needs exactly one of command (a --mcp-command name on the executor) or proxy (a --proxy name on the executor)", name)
	case ve.Command != "" && ve.Proxy != "":
		return fmt.Errorf("server %q: via_executor sets both command and proxy; exactly one is allowed", name)
	}
	if ve.Selector == "" {
		return fmt.Errorf("server %q: via_executor needs a selector naming the machine the server lives on", name)
	}
	return nil
}

// ViaExecutorNames returns the names of the servers in cfg that reach their
// transport through the executor plane.
func (cfg MCPConfig) ViaExecutorNames() []string {
	var out []string
	for name, sc := range cfg.MCPServers {
		if sc.ViaExecutor != nil {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// FilterMCPServers narrows cfg to the comma-separated allowlist. Empty or "*"
// means all (no filtering, cfg returned as-is); any other value keeps only the
// named servers, dropping the rest before anything is dialled.
//
// Exported because the daemon must apply the SAME allowlist when it resolves
// via_executor entries at spawn: a server this child may not use must not be
// able to refuse its spawn.
func FilterMCPServers(cfg map[string]MCPServerConfig, allowlist string) map[string]MCPServerConfig {
	if allowlist == "" || allowlist == "*" {
		return cfg
	}
	allowed := make(map[string]bool, len(cfg))
	for _, name := range strings.Split(allowlist, ",") {
		allowed[name] = true
	}
	out := make(map[string]MCPServerConfig, len(cfg))
	for name, sc := range cfg {
		if allowed[name] {
			out[name] = sc
		}
	}
	return out
}

// MCPToolOptions carries the per-agent settings ConnectMCP applies to every
// tool it registers.
//
// It is variadic at the call site because the standalone `rafikid fundi`
// runtime, which has no owner to scrub for, keeps its existing call; at most
// one value is read.
type MCPToolOptions struct {
	// Scrub hides known secret values in a tool result before it reaches the
	// model. It is applied BEFORE the output policy clips and spills, so a
	// spilled full output is clean too. Nil means identity.
	Scrub func(string) string
}

// ConnectMCP dials every server in cfg (stdio via Command, HTTP via URL),
// lists each server's tools, and registers each one on r as
// mcp__<server>__<tool>, with every character outside [a-zA-Z0-9_] in both
// the server and tool name normalized to underscore (see NormalizeMCPName).
// Tool results are scrubbed with MCPToolOptions.Scrub (when the caller supplies
// one) and passed through p.Clip before being handed to the model.
//
// ConnectMCP is NewMCPSet plus one Reload over the config file's servers. A
// server that fails to connect, or whose tool list cannot be fetched, is
// logged and skipped unless it has a saved list; MCP servers are third-party
// subprocesses/endpoints and a single broken one must not prevent the rest
// from being usable or take down the agent. ConnectMCP itself therefore does
// not fail for per-server problems; its error return continues to exist for
// conditions that would leave the registry in an inconsistent state (there are
// currently none).
//
// The returned shutdown func closes every client the set owns. It is always
// non-nil and safe to call even if every server was skipped.
//
// dial builds the transport for a via_executor entry and httpFactory the HTTP
// side of a direct-URL one; either may be nil, and each is consulted only for
// the entries it owns (see dialMCPTransport). toolOpts carries the per-agent
// scrub function and is absent for a runtime with no owner.
func ConnectMCP(ctx context.Context, r *Registry, cfg MCPConfig, p OutputPolicy, env []string, dial MCPDialer, httpFactory MCPHTTPFactory, toolOpts ...MCPToolOptions) (func(), error) {
	var opts MCPToolOptions
	if len(toolOpts) > 0 {
		opts = toolOpts[0]
	}
	set := NewMCPSet(r, p, opts.Scrub)
	servers := MCPServersFromConfig(cfg, env, dial, httpFactory)
	for _, warning := range set.Reload(ctx, servers) {
		slog.Warn("agent/tools: mcp", "warning", warning)
	}
	return set.Close, nil
}

// MCPServersFromConfig resolves cfg's entries into the MCPServer list both
// ConnectMCP and the runtime's config path dial, so one config file resolves
// to the same server either way.
func MCPServersFromConfig(cfg MCPConfig, env []string, dial MCPDialer, httpFactory MCPHTTPFactory) []MCPServer {
	servers := make([]MCPServer, 0, len(cfg.MCPServers))
	for name, sc := range cfg.MCPServers {
		servers = append(servers, NewMCPServer(name, sc, env, dial, httpFactory))
	}
	return servers
}

// MCPDialer builds the transport for one via_executor server, resolving the
// machine it lives on. The daemon supplies it because pkg/execpool already
// imports this package, so the dependency cannot run the other way — and the
// resolution happens ONCE, at spawn, with the chosen executor id closed into
// the returned dialer: a child's MCP server cannot hop machines mid-life.
//
// A nil dialer on a via_executor server is an error, never a silent direct
// dial: the daemon's own localhost is not the machine the entry names.
type MCPDialer func(ctx context.Context, name string, sc MCPServerConfig) (mcp.Transport, error)

// MCPHTTPFactory builds the HTTP side of one DIRECT-URL MCP entry: the OAuth
// handler the streamable transport authorizes with, and the guarded client it
// sends through.
//
// It is supplied OUT OF BAND, because none of that may live in a project's
// .mcp.json: MCPServerConfig gains no OAuth field, and an entry needs no
// "oauth" switch. The daemon supplies it from the owner's stored credentials;
// nil means this process has none (the standalone `rafikid fundi`), and a
// direct-URL entry then behaves exactly as it did before this seam existed.
//
// canonicalEndpoint is the entry's url verbatim — canonicalizing it, and
// refusing a URL that is not a canonical HTTP(S) one, belongs to the factory's
// own package. headers is the entry's configured header map, handed over so the
// factory can apply it to the MCP endpoint's requests; it is NOT a licence to
// send those headers to discovery, registration or token URLs.
//
// An error REFUSES that server. It must not be reported as "no credential" and
// retried anonymously: an unreadable credential and a public server are
// different answers, and only one of them may dial with no Authorization.
//
// The handler's Authorize runs on a refused request (401/403) and must be
// passive: it returns an error naming the login command rather than prompting,
// because nothing interactive can run inside a spawn.
//
// Called at DIAL time, once per session, so a reconnected session repeats the
// same owner-bound lookup instead of reusing whatever a previous dial resolved.
// Contract for the returned client: it becomes the MCP endpoint's transport, so
// it must already enforce the destination policy. nil means "no guarded
// client", and the plain default client is used.
type MCPHTTPFactory func(ctx context.Context, serverName, canonicalEndpoint string, headers map[string]string) (auth.OAuthHandler, *http.Client, error)

// MCPServerHealth is the one-method view this package takes of a transport that
// can report an OBSERVED process exit — execpool's MCPStdioTransport is the
// implementation. It is a flag, not an error identity: the SDK wraps and
// unwraps errors on the way up, so an error value would be a rule that
// silently stops holding after an SDK bump.
type MCPServerHealth interface {
	// Exited reports whether the server process was seen to end, and how.
	Exited() (status, tail string, ok bool)
}

// Keepalive: an MCP ping every mcpKeepAlive, closing the session after
// mcpKeepAliveFailures consecutive misses. This catches the one failure the
// executor cannot see — a wedged process that is alive and holding its pipe —
// and closing the session closes the stream, which makes the executor kill it.
const (
	mcpKeepAlive         = 30 * time.Second
	mcpKeepAliveFailures = 2
)

// mcpClientOptions is the ONE set of client options every MCP session uses,
// both transports alike: a wedged server is a wedged server whether it is a
// subprocess or an endpoint. KeepAlive pings every mcpKeepAlive with a 15s
// timeout of its own, tolerates mcpKeepAliveFailures consecutive misses, and
// stops quietly if the peer answers ErrMethodNotFound — an older server, which
// is correct.
func mcpClientOptions() *mcp.ClientOptions {
	return &mcp.ClientOptions{
		KeepAlive:                 mcpKeepAlive,
		KeepAliveFailureThreshold: mcpKeepAliveFailures,
		// The SDK's own diagnostics — a keepalive miss, a session closing —
		// go to this daemon's log rather than to a logger nobody reads. Without
		// it, a wedged server's death is invisible until a tool call fails.
		Logger: slog.Default(),
	}
}

// mcpHTTPClient builds the (handler, client) pair one direct-URL entry dials
// with. It is the ONLY place the HTTP factory is consulted, and the two rules
// it enforces are the whole point of the seam:
//
//   - The factory is asked for a direct url entry whose own headers carry no
//     Authorization key — under ANY capitalization, and even with an empty
//     value. Presence is the switch, because an explicit empty Authorization is
//     still an operator's decision about that entry, and OAuth overwriting it
//     would be the config losing to the daemon.
//   - A factory failure REFUSES the server. Returning a plain client and hoping
//     would turn "the credential store is down" into "this server is public",
//     which is the one confusion that silently downgrades an authenticated
//     endpoint to an anonymous one.
//
// The configured headers are re-attached here rather than trusted from the
// factory, so the endpoint containment below applies to an OAuth-backed entry
// exactly as it does to a standalone one. The base transport stays whatever the
// factory's client used: replacing a guarded transport with DefaultTransport
// would send the bearer token through an unchecked connection.
func mcpHTTPClient(ctx context.Context, name string, sc MCPServerConfig, factory MCPHTTPFactory) (auth.OAuthHandler, *http.Client, error) {
	endpoint, err := url.Parse(sc.URL)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid url %q: %w", sc.URL, err)
	}

	var handler auth.OAuthHandler
	var client *http.Client
	if factory != nil && !hasHeader(sc.Headers, "Authorization") {
		h, c, err := factory(ctx, name, sc.URL, sc.Headers)
		if err != nil {
			return nil, nil, err
		}
		handler = h
		client = c
	}
	if client == nil {
		if factory == nil && handler == nil && len(sc.Headers) == 0 {
			return nil, http.DefaultClient, nil
		}
		client = &http.Client{}
	}
	if handler == nil && len(sc.Headers) == 0 {
		return nil, client, nil
	}
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	wrapped := *client
	wrapped.Transport = headerRoundTripper{endpoint: endpoint, headers: sc.Headers, base: base}
	return handler, &wrapped, nil
}

// hasHeader reports whether headers has key under any capitalization. Headers
// come from a JSON object, so their spelling is the operator's, not Go's.
func hasHeader(headers map[string]string, key string) bool {
	for k := range headers {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	return false
}

// headerRoundTripper injects a configured entry's headers (e.g. a static
// Authorization or an X-API-Key) on requests to exactly ONE endpoint, since
// StreamableClientTransport has no built-in headers field.
//
// "Exactly one endpoint" is the whole rule: scheme, host (port included), path
// and query must all match the configured url. Anything else is not that
// server, whatever the URL came from — and it usually came from a Location
// header, because a redirect is the only way this client asks for a URL the
// entry did not name. Two consequences are deliberate:
//
//   - A redirect hop never receives the configured headers, not even a
//     same-origin one to another path. The entry named one resource; the
//     credential for it is not a credential for whatever answers from
//     elsewhere on the same host.
//   - A hop to a different ORIGIN also loses Authorization, which covers the
//     bearer the SDK itself sets. The HTTP client's own redirect handling
//     copies that header by HOSTNAME, so a redirect to the same name on another
//     port would carry a token the transport did not intend to send — the
//     origin comparison here is what stops it.
//
// base is the transport underneath: the factory's guarded transport when an
// OAuth-backed entry supplied one, http.DefaultTransport for a standalone
// entry. Nothing here re-checks destinations; that stays the base's job, which
// is why it is never replaced by DefaultTransport.
type headerRoundTripper struct {
	// endpoint is the entry's configured url: the only destination headers are
	// attached to.
	endpoint *url.URL
	headers  map[string]string
	base     http.RoundTripper
}

func (t headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	if sameMCPEndpoint(out.URL, t.endpoint) {
		for k, v := range t.headers {
			out.Header.Set(k, v)
		}
		return t.base.RoundTrip(out)
	}
	// Not the configured endpoint. The client may already have copied these
	// headers onto a redirect request, so they are REMOVED here rather than
	// merely not added.
	for k := range t.headers {
		out.Header.Del(k)
	}
	if !sameMCPOrigin(out.URL, t.endpoint) {
		out.Header.Del("Authorization")
	}
	return t.base.RoundTrip(out)
}

// sameMCPEndpoint reports whether u is exactly the configured endpoint: same
// scheme and host (case-insensitive, port included), same escaped path, same
// query string. It is intentionally not "same origin" — see
// headerRoundTripper.
func sameMCPEndpoint(u, endpoint *url.URL) bool {
	if u == nil || endpoint == nil {
		return false
	}
	return strings.EqualFold(u.Scheme, endpoint.Scheme) &&
		strings.EqualFold(u.Host, endpoint.Host) &&
		u.EscapedPath() == endpoint.EscapedPath() &&
		u.RawQuery == endpoint.RawQuery
}

// sameMCPOrigin reports whether u and endpoint share scheme and host (port
// included).
func sameMCPOrigin(u, endpoint *url.URL) bool {
	if u == nil || endpoint == nil {
		return false
	}
	return strings.EqualFold(u.Scheme, endpoint.Scheme) && strings.EqualFold(u.Host, endpoint.Host)
}

// registerMCPServerTools lists client's tools and registers each on r under
// its normalized mcp__<server>__<tool> name. All tools registered by one
// call share a spillCounter, giving each a distinct fallback spill name when
// called outside a real agentloop turn.
//
// registeredNames tracks every name registered so far across the whole
// registration pass (not just this server) so a normalization collision (two
// distinct tools whose names fold to the same mcp__server__tool string) is
// caught and the later one skipped, rather than silently shadowing the
// first via Registry.Register's overwrite semantics.
func registerMCPServerTools(ctx context.Context, r *Registry, serverName string, client *MCPClient, p OutputPolicy, registeredNames map[string]string, scrub func(string) string) error {
	tools, _, err := client.Tools(ctx)
	if err != nil {
		return fmt.Errorf("mcp: listing tools for server %q: %w", serverName, err)
	}
	normServer := NormalizeMCPName(serverName)
	var spillCounter atomic.Int64
	for _, t := range tools {
		name := fmt.Sprintf("mcp__%s__%s", normServer, NormalizeMCPName(t.Name))
		if !anthropicToolNameRE.MatchString(name) {
			slog.Warn("agent/tools: mcp: skipping tool whose normalized name is invalid for the Anthropic API", "server", serverName, "tool", t.Name, "normalized_name", name)
			continue
		}
		if origin, dup := registeredNames[name]; dup {
			slog.Warn("agent/tools: mcp: skipping tool whose normalized name collides with an already-registered tool", "server", serverName, "tool", t.Name, "normalized_name", name, "colliding_with", origin)
			continue
		}
		registeredNames[name] = fmt.Sprintf("server %q, tool %q", serverName, t.Name)
		r.Register(newMCPAdapter(name, t, client, p, &spillCounter, scrub))
	}
	return nil
}

// newMCPAdapter builds the Tool that dispatches one MCP tool through client.
func newMCPAdapter(registeredName string, t MCPTool, client *MCPClient, p OutputPolicy, spillCounter *atomic.Int64, scrub func(string) string) *mcpAdapter {
	return &mcpAdapter{
		name:           registeredName,
		description:    scrubDescription(scrub, t.Description),
		rawSchema:      t.InputSchema,
		client:         client,
		toolName:       t.Name,
		registeredName: registeredName,
		p:              p,
		spillCounter:   spillCounter,
		scrub:          scrub,
	}
}

// scrubDescription hides the owner's secret values in a tool description the
// server supplied. A description becomes part of the model's tool schema, so a
// value in one would reach the prompt and the captured request, and the
// description is fixed for the session, so scrubbing at registration is enough.
func scrubDescription(scrub func(string) string, description string) string {
	if scrub == nil {
		return description
	}
	return scrub(description)
}

// mcpAdapter wraps an MCP tool as a Tool, so it can be registered on a
// Registry via Register().
type mcpAdapter struct {
	name           string
	description    string
	rawSchema      json.RawMessage
	client         *MCPClient
	toolName       string
	registeredName string
	p              OutputPolicy
	spillCounter   *atomic.Int64
	// scrub hides the owner's secret values in a result the server returned.
	// Nil is identity: the standalone runtime has no owner to scrub for.
	scrub func(string) string
}

func (a *mcpAdapter) Name() string        { return a.name }
func (a *mcpAdapter) Description() string { return a.description }
func (a *mcpAdapter) InputSchema() Schema { return SchemaFromRaw(a.rawSchema) }

func (a *mcpAdapter) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var args any
	rawIn := json.RawMessage(input)
	if len(rawIn) > 0 {
		args = rawIn
	}

	res, err := a.client.Call(ctx, &mcp.CallToolParams{Name: a.toolName, Arguments: args})
	if err != nil {
		// A JSON-RPC error response carries text the SERVER wrote, and it
		// reaches the model as a tool error, the capture and the always-exported
		// error span. Scrub it here, the one place a protocol error crosses into
		// the daemon.
		var unavailable *unavailableError
		if errors.As(err, &unavailable) {
			return ToolResult{}, a.scrubError(err)
		}
		return ToolResult{}, a.scrubError(fmt.Errorf("mcp: calling tool %q: %w", a.toolName, err))
	}
	if res == nil {
		return ToolResult{}, fmt.Errorf("mcp: tool %q returned no result", a.toolName)
	}

	var text strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			text.WriteString(tc.Text)
		}
	}

	spillName := toolmeta.ToolCallID(ctx)
	if spillName == "" {
		spillName = fmt.Sprintf("%s_%d", a.registeredName, a.spillCounter.Add(1))
	}
	// Scrub before the policy clips and spills: the full output is written to a
	// spill file, and a token in that file is a leak onto this machine's disk.
	out := a.p.Clip(a.scrubText(text.String()), spillName)

	if res.IsError {
		return ToolResult{}, fmt.Errorf("mcp: tool %q returned an error: %s", a.toolName, out)
	}
	return NewTextResult(out), nil
}

// scrubText hides the owner's secret values in what the server returned. A nil
// scrub is identity.
func (a *mcpAdapter) scrubText(s string) string {
	if a.scrub == nil {
		return s
	}
	return a.scrub(s)
}

// scrubError hides the owner's secret values in a call failure's text, keeping
// the server's own error in the chain so errors.Is/As still see it. A failure
// whose text the scrubber left alone is returned as it came.
func (a *mcpAdapter) scrubError(err error) error {
	if err == nil || a.scrub == nil {
		return err
	}
	text := err.Error()
	if scrubbed := a.scrub(text); scrubbed != text {
		return &scrubbedError{msg: scrubbed, err: err}
	}
	return err
}

// scrubbedError is a call failure whose text was scrubbed. It reports the
// scrubbed message, which is what the model, the capture and the error span
// read, while unwrapping to the server's own error.
type scrubbedError struct {
	msg string
	err error
}

func (e *scrubbedError) Error() string { return e.msg }
func (e *scrubbedError) Unwrap() error { return e.err }

// rawSchemaJSON marshals an MCP tool's input schema to a JSON blob suitable
// for SchemaFromRaw. If the schema is nil, it returns an empty object.
func rawSchemaJSON(schema any) json.RawMessage {
	if schema == nil {
		return json.RawMessage(`{}`)
	}
	b, err := json.Marshal(schema)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(b)
}

// nonTokenChars matches every rune not allowed to appear as-is in a
// normalized MCP name segment. Anthropic tool names must match
// ^[a-zA-Z0-9_-]{1,128}$ (hyphens are technically legal there), but
// third-party MCP tool/server names commonly use other separators too (a
// literal dot is common, e.g. "github.create_issue") which would otherwise
// build an INVALID mcp__ name and 400 the entire tools array. So every
// character outside [a-zA-Z0-9_] - not just hyphen - is folded to
// underscore, which also keeps names consistent with this project's
// dispatch logic (it pattern-matches tool names in their underscore form).
var nonTokenChars = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// anthropicToolNameRE is the exact grammar the Anthropic API enforces for
// tool names. It is checked against the final built mcp__server__tool name
// (not just its segments) because normalization alone doesn't guarantee
// validity - e.g. length: a server or tool name long enough to push the
// combined name past 128 characters is still invalid even though every
// character in it is otherwise legal.
var anthropicToolNameRE = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

// mcpServerEnv builds the environment for a stdio MCP server: the daemon's own,
// minus everything rafiki owns, plus the server's configured values.
//
// An MCP server is a third-party program an operator named in a config file to
// get one tool. Inheriting os.Environ() unfiltered handed it RAFIKI_DB — a
// connection string with credentials — along with RAFIKI_TOKEN and both
// provider API keys.
//
// cmd.Env is set UNCONDITIONALLY, and that is the point. A nil cmd.Env means
// "inherit the parent's environment", which is the unfiltered case this exists
// to prevent — and it was the original bug's exact shape, because the merge
// only ran when the config happened to set a variable of its own.
//
// Configured values are appended last so they win: exec resolves duplicates to
// the final occurrence, which lets an operator point one server at a different
// account without touching the daemon's environment.
func mcpServerEnv(base []string, extra map[string]string) []string {
	if base == nil {
		base = os.Environ()
	}
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		eq := strings.IndexByte(kv, '=')
		if eq <= 0 {
			continue
		}
		if paths.IsReservedEnvKey(kv[:eq]) {
			continue
		}
		out = append(out, kv)
	}
	for k, v := range extra {
		out = append(out, k+"="+v)
	}
	return out
}
