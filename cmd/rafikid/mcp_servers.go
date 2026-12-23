// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/pflag"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/users"
)

// mcpDefsStore is the MCP definition store, or nil on a daemon with no
// database.
func (c *Controller) mcpDefsStore() *mcpdefsdb.Store {
	if c == nil || c.mcpDefs == nil {
		return nil
	}
	return c.mcpDefs.store
}

// mcpLookupTimeout bounds the admin lookup and central-config path resolution a
// scope build does.
const mcpLookupTimeout = 5 * time.Second

// mcpAdminLookupLimit is the page size used to find one user's admin bit. The
// users store exposes list, not lookup by id; the limit is generous enough
// that every live user is in the answer.
const mcpAdminLookupLimit = 1 << 20

// mcpScope is everything resolution needs. It is a value because at spawn the
// child has no stored row yet.
type mcpScope struct {
	Identity   secrets.ChildIdentity // child, root, preset, and the CREDENTIAL owner
	Chain      [][]string
	ConfigPath string // central file; "" = none

	// ignoredConfig is a stored mcp_config path a non-admin row may not use.
	ignoredConfig string
}

// mcpScopeForRow builds the resolution scope for a stored child row. The owner
// is the row's credential owner. A non-admin row that stored a daemon-host path
// has it ignored and warned at resolution.
func (c *Controller) mcpScopeForRow(snap childstore.Snapshot) mcpScope {
	ctx, cancel := context.WithTimeout(c.controlContext(), mcpLookupTimeout)
	defer cancel()
	path, ignored := c.centralMCPConfigPath(ctx, snap.Cwd, snap.MCPConfig, snap.OwnerUserID)
	id := secrets.ChildIdentity{
		ChildID: snap.ChildID,
		Owner:   snap.OwnerUserID,
		Preset:  snap.Labels["rafiki/preset"],
	}
	if c.st != nil {
		id.RootID = c.st.RootOf(snap.ChildID)
	}
	return mcpScope{
		Identity:      id,
		Chain:         snap.EffectiveMCPChain(),
		ConfigPath:    path,
		ignoredConfig: ignored,
	}
}

// mcpScopeForSpawn builds the scope for a fresh spawn, where the child has no
// row yet.
func (c *Controller) mcpScopeForSpawn(req protocol.SpawnRequest, childID, credentialOwner string) mcpScope {
	ctx, cancel := context.WithTimeout(c.controlContext(), mcpLookupTimeout)
	defer cancel()
	explicit := spawnMCPConfigPath(req)
	path, ignored := c.centralMCPConfigPath(ctx, req.Cwd, explicit, credentialOwner)
	id := secrets.ChildIdentity{
		ChildID: childID,
		RootID:  childID,
		Owner:   credentialOwner,
		Preset:  req.Preset,
	}
	if req.ParentChildID != "" && c.st != nil {
		if root := c.st.RootOf(req.ParentChildID); root != "" {
			id.RootID = root
		}
	}
	chain := req.MCPChain
	if chain == nil {
		switch {
		case req.NoMCP:
			chain = [][]string{{}}
		case len(req.MCPServers) > 0:
			chain = [][]string{append([]string{}, req.MCPServers...)}
		default:
			chain = [][]string{{secrets.LiteralPattern}}
		}
	}
	return mcpScope{
		Identity:      id,
		Chain:         chain,
		ConfigPath:    path,
		ignoredConfig: ignored,
	}
}

// mcpServersFor resolves a child's MCP servers: central entries first, then
// the credential owner's definitions, which replace a central entry with the
// same normalized name. Names the chain does not allow are dropped. A
// definitions-store outage answers the last servers resolved for the child, or
// the central entries when there are none, with a warning.
func (c *Controller) mcpServersFor(ctx context.Context, sc mcpScope, env []string) (servers []tools.MCPServer, warnings []string) {
	if sc.ignoredConfig != "" {
		warnings = append(warnings, fmt.Sprintf(
			"mcp_config %s was ignored: only an admin may use a config file on the daemon host; use: rafiki mcp add",
			sc.ignoredConfig))
	}

	type candidate struct {
		name       string
		normalized string
		central    *tools.MCPServerConfig
		def        *mcpdefs.Definition
	}
	var entries []candidate
	if sc.ConfigPath != "" {
		cfg, ws := loadCentralMCPConfigLenient(sc.ConfigPath)
		warnings = append(warnings, ws...)
		names := make([]string, 0, len(cfg.MCPServers))
		for name := range cfg.MCPServers {
			names = append(names, name)
		}
		sort.Strings(names)
		firstByNorm := make(map[string]string, len(names))
		for _, name := range names {
			norm := tools.NormalizeMCPName(name)
			if first, dup := firstByNorm[norm]; dup {
				warnings = append(warnings, fmt.Sprintf(
					"MCP servers %q and %q normalize to the same name %q; keeping %q", first, name, norm, first))
				continue
			}
			firstByNorm[norm] = name
			scEntry := cfg.MCPServers[name]
			entries = append(entries, candidate{name: name, normalized: norm, central: &scEntry})
		}
	}

	store := c.mcpDefsStore()
	owner := sc.Identity.Owner
	if owner != "" && store != nil {
		defs, err := store.List(ctx, owner)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("MCP definitions are unavailable: %v", err))
			if cached, ok := c.lastMCPServers(sc.Identity.ChildID); ok {
				return cached, warnings
			}
		} else {
			sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
			replaced := make(map[string]bool, len(defs))
			for i := range defs {
				replaced[mcpdefs.NormalizeName(defs[i].Name)] = true
			}
			kept := entries[:0]
			for _, e := range entries {
				if !replaced[e.normalized] {
					kept = append(kept, e)
				}
			}
			entries = kept
			for i := range defs {
				entries = append(entries, candidate{
					name:       defs[i].Name,
					normalized: mcpdefs.NormalizeName(defs[i].Name),
					def:        &defs[i],
				})
			}
		}
	}

	allowed := entries[:0]
	for _, e := range entries {
		if secrets.ChainAllows(sc.Chain, e.name) {
			allowed = append(allowed, e)
		}
	}
	entries = allowed
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })

	servers = make([]tools.MCPServer, 0, len(entries))
	for _, e := range entries {
		if e.def != nil {
			servers = append(servers, c.definitionMCPServer(sc.Identity, *e.def, true))
			continue
		}
		servers = append(servers, c.centralMCPServer(sc.Identity, e.name, *e.central, env))
	}
	c.rememberMCPServers(sc.Identity.ChildID, servers)
	return servers, warnings
}

// loadCentralMCPConfigLenient reads a central mcp.json and keeps the entries
// that parse and validate: a malformed file or one bad entry is a warning, not
// a refusal. A missing global file is normal; a missing explicit file warns.
func loadCentralMCPConfigLenient(path string) (tools.MCPConfig, []string) {
	cfg := tools.MCPConfig{MCPServers: map[string]tools.MCPServerConfig{}}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && path == paths.GlobalMCPConfig() {
			return cfg, nil
		}
		return cfg, []string{fmt.Sprintf("MCP config %s could not be read: %v", path, err)}
	}
	var raw struct {
		MCPServers map[string]json.RawMessage `json:"mcpServers"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return cfg, []string{fmt.Sprintf("MCP config %s could not be parsed: %v", path, err)}
	}
	names := make([]string, 0, len(raw.MCPServers))
	for name := range raw.MCPServers {
		names = append(names, name)
	}
	sort.Strings(names)
	var warnings []string
	for _, name := range names {
		var sc tools.MCPServerConfig
		if err := json.Unmarshal(raw.MCPServers[name], &sc); err != nil {
			warnings = append(warnings, fmt.Sprintf("MCP config %s: server %q could not be parsed: %v", path, name, err))
			continue
		}
		if err := validateCentralMCPEntry(sc); err != nil {
			warnings = append(warnings, fmt.Sprintf("MCP config %s: server %q: %v", path, name, err))
			continue
		}
		cfg.MCPServers[name] = sc
	}
	return cfg, warnings
}

// validateCentralMCPEntry applies the entry shape rules the lenient loader
// repeats from pkg/fundi/tools so one bad entry is skipped instead of failing
// the file. It mirrors tools.MCPServerConfig.validate.
func validateCentralMCPEntry(sc tools.MCPServerConfig) error {
	ve := sc.ViaExecutor
	if ve == nil {
		return nil
	}
	if sc.Command != "" || len(sc.Args) > 0 || len(sc.Env) > 0 || sc.URL != "" {
		return errors.New("via_executor cannot be combined with the entry's own command/args/env/url")
	}
	switch {
	case ve.Command == "" && ve.Proxy == "":
		return errors.New("via_executor needs exactly one of command or proxy")
	case ve.Command != "" && ve.Proxy != "":
		return errors.New("via_executor sets both command and proxy; exactly one is allowed")
	}
	if ve.Selector == "" {
		return errors.New("via_executor needs a selector")
	}
	return nil
}

// centralMCPServer builds one central entry's MCPServer. A via_executor entry
// resolves its executor on each dial until one answers, then keeps that id for
// the server's life; no match is a dial error.
func (c *Controller) centralMCPServer(identity secrets.ChildIdentity, name string, sc tools.MCPServerConfig, env []string) tools.MCPServer {
	owner := identity.Owner
	var (
		mu     sync.Mutex
		chosen string
	)
	dial := func(ctx context.Context, dialName string, dialSc tools.MCPServerConfig) (mcp.Transport, error) {
		ve := dialSc.ViaExecutor
		if ve == nil {
			return nil, fmt.Errorf("mcp server %q: not a via_executor entry", dialName)
		}
		mu.Lock()
		id := chosen
		mu.Unlock()
		if id == "" {
			resolved, err := resolveMCPExecutor(dialName, ve, owner, c.execPoolConn)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			if chosen == "" {
				chosen = resolved
			}
			id = chosen
			mu.Unlock()
		}
		return mcpViaExecutorTransport(dialName, *ve, dialSc.Headers, id, c.execPoolConn)
	}
	var httpFactory tools.MCPHTTPFactory
	if c.mcpOAuth != nil {
		httpFactory = c.mcpOAuth.passiveFactory(owner)
	}
	srv := tools.NewMCPServer(name, sc, env, dial, httpFactory)
	srv.Digest = centralMCPDigest(sc)
	srv.Load, srv.Save = c.mcpCacheCallbacks(owner, name, srv.Digest)
	return srv
}

// centralMCPDigest identifies a central entry's configuration with its header
// and env VALUES removed and their names kept, so rotating a token does not
// invalidate the saved tool list.
func centralMCPDigest(sc tools.MCPServerConfig) string {
	stripped := sc
	if len(sc.Headers) > 0 {
		stripped.Headers = make(map[string]string, len(sc.Headers))
		for k := range sc.Headers {
			stripped.Headers[k] = ""
		}
	}
	if len(sc.Env) > 0 {
		stripped.Env = make(map[string]string, len(sc.Env))
		for k := range sc.Env {
			stripped.Env[k] = ""
		}
	}
	b, err := json.Marshal(stripped)
	if err != nil {
		b = []byte(fmt.Sprintf("%+v", stripped))
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// definitionMCPServer builds one user definition's MCPServer.
func (c *Controller) definitionMCPServer(identity secrets.ChildIdentity, def mcpdefs.Definition, withCache bool) tools.MCPServer {
	srv := tools.MCPServer{
		Name:   def.Name,
		Digest: def.Digest(),
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			return c.dialMCPDefinition(ctx, identity, def)
		},
	}
	if withCache {
		srv.Load, srv.Save = c.mcpCacheCallbacks(identity.Owner, def.Name, srv.Digest)
	}
	return srv
}

// mcpCacheCallbacks wires one server's saved tool list in the owner-keyed
// cache. A store-less daemon gets nil callbacks.
func (c *Controller) mcpCacheCallbacks(ownerKey, server, digest string) (func(context.Context) ([]tools.MCPTool, bool), func(context.Context, []tools.MCPTool)) {
	store := c.mcpDefsStore()
	if store == nil {
		return nil, nil
	}
	load := func(ctx context.Context) ([]tools.MCPTool, bool) {
		raw, ok, err := store.LoadTools(ctx, ownerKey, server, digest)
		if err != nil {
			slog.Warn("mcp: reading a server's cached tools failed", "server", server, "error", err)
			return nil, false
		}
		if !ok {
			return nil, false
		}
		var ts []tools.MCPTool
		if err := json.Unmarshal(raw, &ts); err != nil {
			return nil, false
		}
		return ts, true
	}
	save := func(ctx context.Context, ts []tools.MCPTool) {
		raw, err := json.Marshal(ts)
		if err != nil {
			return
		}
		if err := store.SaveTools(ctx, ownerKey, server, digest, raw); err != nil {
			slog.Warn("mcp: saving a server's tools failed", "server", server, "error", err)
		}
	}
	return load, save
}

// dialMCPDefinition connects one user definition: it must still be live, its
// executor (when it has one) must be live, owned by the same owner and not a
// sandbox, its secret references are resolved and rendered, and its transport
// is built for its shape.
func (c *Controller) dialMCPDefinition(ctx context.Context, identity secrets.ChildIdentity, def mcpdefs.Definition) (mcp.Transport, error) {
	store := c.mcpDefsStore()
	if store == nil {
		return nil, fmt.Errorf("mcp server %q: no definitions store", def.Name)
	}
	live, err := store.Live(ctx, identity.Owner, def.ID)
	if err != nil {
		return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
	}
	if !live {
		return nil, fmt.Errorf("mcp server %q: %s was removed", def.Name, def.Name)
	}
	if def.ExecutorID != "" {
		if err := c.checkDefinitionExecutor(def.ExecutorID, identity.Owner); err != nil {
			return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
		}
	}
	refs, err := def.SecretRefs()
	if err != nil {
		return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
	}
	resolved, err := c.resolveSecretFields(ctx, identity, refs)
	if err != nil {
		return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
	}
	lookup := func(ref mcpdefs.SecretRef) (string, error) {
		v, ok := resolved[ref]
		if !ok {
			return "", fmt.Errorf("secret %q has no field %q", ref.Name, ref.Field)
		}
		return v, nil
	}
	headers, err := renderMCPValues(def.Headers, lookup)
	if err != nil {
		return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
	}
	envValues, err := renderMCPValues(def.Env, lookup)
	if err != nil {
		return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
	}

	switch def.Method {
	case mcpdefs.MethodStdio:
		proc := execpool.MCPProcess{
			Label:     def.Name,
			Argv:      append([]string(nil), def.Argv...),
			Env:       envValues,
			BudgetKey: fmt.Sprintf("%s/%d", def.ID, def.Version),
		}
		tr := execpool.NewMCPProcessTransport(c.execPoolConn, def.ExecutorID, proc)
		return c.wrapMCPOwnerTransport(identity.Owner, tr), nil
	case mcpdefs.MethodHTTP:
		var (
			client  *http.Client
			handler auth.OAuthHandler
		)
		if def.ExecutorID != "" {
			client = &http.Client{Transport: execpool.NewMCPTargetTransport(c.execPoolConn, def.ExecutorID, def.URL)}
		} else {
			client = c.mcpOAuth.guardedStreamClient()
			if _, hasAuth := mcpAuthorizationHeader(def.Headers); !hasAuth && c.mcpOAuth != nil {
				if f := c.mcpOAuth.passiveFactory(identity.Owner); f != nil {
					h, _, err := f(ctx, def.Name, def.URL, def.Headers)
					if err != nil {
						return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
					}
					handler = h
				}
			}
		}
		tr, err := tools.NewMCPHTTPTransport(def.URL, headers, handler, client)
		if err != nil {
			return nil, fmt.Errorf("mcp server %q: %w", def.Name, err)
		}
		return c.wrapMCPOwnerTransport(identity.Owner, tr), nil
	default:
		return nil, fmt.Errorf("mcp server %q: unknown method %q", def.Name, def.Method)
	}
}

// renderMCPValues renders every value in vals through mcpdefs.Render.
func renderMCPValues(vals map[string]string, lookup func(mcpdefs.SecretRef) (string, error)) (map[string]string, error) {
	out := make(map[string]string, len(vals))
	for k, v := range vals {
		rendered, err := mcpdefs.Render(v, lookup)
		if err != nil {
			return nil, err
		}
		out[k] = rendered
	}
	return out, nil
}

// checkDefinitionExecutor refuses a definition whose executor is offline, is a
// sandbox, or is not owned by exactly this owner. An unowned executor never
// serves a definition.
func (c *Controller) checkDefinitionExecutor(executorID, owner string) error {
	name := c.mcpExecutorDisplayName(executorID)
	var le execpool.LiveExecutor
	found := false
	if c.execPoolConn != nil {
		for _, candidate := range c.execPoolConn.Live() {
			if candidate.Executor.ID == executorID {
				le, found = candidate, true
				break
			}
		}
	}
	if !found {
		return fmt.Errorf("executor %s is offline", name)
	}
	if isSandboxRow(le.Executor) {
		return fmt.Errorf("executor %s is a sandbox and cannot run an MCP definition", name)
	}
	if c.execPoolConn.OwnerOf(executorID) != owner {
		return fmt.Errorf("executor %s is not owned by this agent's owner", name)
	}
	return nil
}

// mcpExecutorDisplayName names an executor the way an operator sees it.
func (c *Controller) mcpExecutorDisplayName(executorID string) string {
	if name := c.binderDisplayName(executorID); name != "" {
		return name
	}
	return executorID
}

// mcpOwnedTransport tracks every connection a definition's transport opens so
// a user removal can close them, and keeps the MCPServerHealth view the client
// uses to tell an observed process exit from a lost connection.
type mcpOwnedTransport struct {
	c     *Controller
	owner string
	inner mcp.Transport
}

func (t *mcpOwnedTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	oc := &mcpOwnedConn{Connection: conn, c: t.c, owner: t.owner}
	t.c.trackMCPConn(t.owner, oc)
	return oc, nil
}

// Exited delegates to the wrapped transport when it reports observed exits.
// Returning ok=false for a transport that cannot observe one is the contract
// tools.MCPServerHealth documents.
func (t *mcpOwnedTransport) Exited() (status, tail string, ok bool) {
	if h, isHealth := t.inner.(tools.MCPServerHealth); isHealth {
		return h.Exited()
	}
	return "", "", false
}

// mcpOwnedConn is one tracked definition connection. Close untracks itself
// once and closes the underlying connection.
type mcpOwnedConn struct {
	mcp.Connection
	c     *Controller
	owner string
	once  sync.Once
}

func (c *mcpOwnedConn) Close() error {
	err := c.Connection.Close()
	c.once.Do(func() { c.c.untrackMCPConn(c.owner, c) })
	return err
}

// wrapMCPOwnerTransport wraps a definition transport for owner tracking.
func (c *Controller) wrapMCPOwnerTransport(owner string, inner mcp.Transport) mcp.Transport {
	return &mcpOwnedTransport{c: c, owner: owner, inner: inner}
}

// trackMCPConn records one open definition connection under owner.
func (c *Controller) trackMCPConn(owner string, conn *mcpOwnedConn) {
	c.mcpConnsMu.Lock()
	defer c.mcpConnsMu.Unlock()
	if c.mcpConns == nil {
		c.mcpConns = make(map[string]map[*mcpOwnedConn]struct{})
	}
	if c.mcpConns[owner] == nil {
		c.mcpConns[owner] = make(map[*mcpOwnedConn]struct{})
	}
	c.mcpConns[owner][conn] = struct{}{}
}

// untrackMCPConn drops a closed connection from its owner's set.
func (c *Controller) untrackMCPConn(owner string, conn *mcpOwnedConn) {
	c.mcpConnsMu.Lock()
	defer c.mcpConnsMu.Unlock()
	if set := c.mcpConns[owner]; set != nil {
		delete(set, conn)
		if len(set) == 0 {
			delete(c.mcpConns, owner)
		}
	}
}

// closeMCPDefinitionConns closes every open definition connection for owner.
// Called when the user is removed.
func (c *Controller) closeMCPDefinitionConns(owner string) int {
	c.mcpConnsMu.Lock()
	set := c.mcpConns[owner]
	delete(c.mcpConns, owner)
	c.mcpConnsMu.Unlock()
	for conn := range set {
		_ = conn.Close()
	}
	return len(set)
}

// rememberMCPServers caches the last resolution for a child, so a definitions
// store outage can answer it again.
func (c *Controller) rememberMCPServers(childID string, servers []tools.MCPServer) {
	if childID == "" {
		return
	}
	c.mcpLastMu.Lock()
	defer c.mcpLastMu.Unlock()
	if c.mcpLastResolved == nil {
		c.mcpLastResolved = make(map[string][]tools.MCPServer)
	}
	c.mcpLastResolved[childID] = append([]tools.MCPServer(nil), servers...)
}

// lastMCPServers returns the cached resolution for a child.
func (c *Controller) lastMCPServers(childID string) ([]tools.MCPServer, bool) {
	if childID == "" {
		return nil, false
	}
	c.mcpLastMu.Lock()
	defer c.mcpLastMu.Unlock()
	servers, ok := c.mcpLastResolved[childID]
	if !ok {
		return nil, false
	}
	return append([]tools.MCPServer(nil), servers...), true
}

// liveAdminUser reports whether userID is a live admin in the users store. An
// empty id is local socket trust, which is always allowed; a failed lookup
// counts as not admin.
func (c *Controller) liveAdminUser(ctx context.Context, userID string) bool {
	if userID == "" {
		return true
	}
	if c == nil || c.users == nil {
		return false
	}
	rows, err := c.users.List(ctx, false, mcpAdminLookupLimit)
	if err != nil {
		slog.Warn("mcp: admin lookup failed; treating the owner as not admin", "owner", userID, "error", err)
		return false
	}
	for _, u := range rows {
		if u.ID == userID {
			return u.IsAdmin
		}
	}
	return false
}

// centralMCPConfigPath resolves the one central mcp.json a scope reads. A
// daemon-host file (<cwd>/.mcp.json or an explicit mcp_config) is used only for
// an empty credential owner or a live admin; a non-admin gets the global file
// and the explicit path is reported as ignored.
func (c *Controller) centralMCPConfigPath(ctx context.Context, cwd, explicit, ownerUserID string) (path, ignored string) {
	if ownerUserID == "" || c.liveAdminUser(ctx, ownerUserID) {
		if explicit != "" {
			return explicit, ""
		}
		if cwd != "" {
			cwdCfg := filepath.Join(cwd, ".mcp.json")
			if _, err := os.Stat(cwdCfg); err == nil {
				return cwdCfg, ""
			}
		}
		return paths.GlobalMCPConfig(), ""
	}
	if explicit != "" {
		ignored = explicit
	}
	return paths.GlobalMCPConfig(), ignored
}

// extraArgsMCPConfig parses --mcp-config out of ExtraArgs, accepting both
// "--mcp-config x" and "--mcp-config=x" (and the single-dash spellings the
// agent flag set normalizes). Unknown flags are ignored.
func extraArgsMCPConfig(extra []string) string {
	if len(extra) == 0 {
		return ""
	}
	var mcpConfig string
	fs := pflag.NewFlagSet("mcp-config-scan", pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.SetNormalizeFunc(normalizeSingleDash)
	fs.ParseErrorsAllowlist.UnknownFlags = true
	fs.StringVar(&mcpConfig, "mcp-config", "", "")
	_ = fs.Parse(extra)
	return mcpConfig
}

// spawnMCPConfigPath is the explicit config path a spawn request names, either
// in mcp_config or through ExtraArgs (which is appended last and wins).
func spawnMCPConfigPath(req protocol.SpawnRequest) string {
	path := req.MCPConfig
	if v := extraArgsMCPConfig(req.ExtraArgs); v != "" {
		path = v
	}
	return path
}

// resolveSpawnMCPChain validates the request's own and its preset's server sets
// and builds the child's chain: the parent's chain, then the preset's set if it
// has one, then the request's if it has one. Neither stated means {"all"}.
func (c *Controller) resolveSpawnMCPChain(ctx context.Context, req protocol.SpawnRequest, preset *presets.Record, owner users.Identity) ([][]string, error) {
	explicit := spawnMCPConfigPath(req)
	if explicit != "" {
		if owner.UserID == "" || c.liveAdminUser(ctx, owner.UserID) {
			if _, err := tools.LoadMCPConfig(explicit); err != nil {
				return nil, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: fmt.Sprintf("mcp_config %s: %v", explicit, err),
				}
			}
		} else {
			return nil, &connectapi.ControllerError{
				Code:    protocol.ErrPermissionDenied,
				Message: "mcp_config names a file on the daemon host and needs an admin; use: rafiki mcp add",
			}
		}
	}

	presetSet := []string(nil)
	presetStated := false
	if preset != nil && preset.MCPServers != nil {
		presetStated = true
		presetSet = append([]string{}, preset.MCPServers...)
	}
	reqSet := []string(nil)
	reqStated := false
	if req.NoMCP {
		reqStated = true
		reqSet = []string{}
	} else if len(req.MCPServers) > 0 {
		reqStated = true
		reqSet = append([]string{}, req.MCPServers...)
	}
	for _, p := range presetSet {
		if err := mcpdefs.ValidPattern(p); err != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
	}
	for _, p := range reqSet {
		if err := mcpdefs.ValidPattern(p); err != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
	}
	if preset != nil && preset.MCPServers != nil {
		for _, p := range reqSet {
			if !secrets.IsLiteral(p) {
				continue
			}
			if !secrets.SetMatches(presetSet, p) {
				allows := "none"
				if len(presetSet) > 0 {
					allows = strings.Join(presetSet, ", ")
				}
				return nil, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: fmt.Sprintf("mcp_servers %q is not allowed by preset %q (allows: %s)", p, preset.Name, allows),
				}
			}
		}
	}

	declared := append(append([]string{}, presetSet...), reqSet...)
	if err := c.checkMCPLiterals(ctx, owner.UserID, req.Cwd, explicit, declared); err != nil {
		return nil, err
	}

	var chain [][]string
	if req.ParentChildID != "" {
		parent, ok := c.st.Get(req.ParentChildID)
		if !ok {
			return nil, &connectapi.ControllerError{
				Code:    protocol.ErrChildNotFound,
				Message: "parentChildId: no such child: " + req.ParentChildID,
			}
		}
		for _, set := range parent.EffectiveMCPChain() {
			chain = append(chain, append([]string{}, set...))
		}
	}
	if presetStated {
		chain = append(chain, append([]string{}, presetSet...))
	}
	if reqStated {
		chain = append(chain, append([]string{}, reqSet...))
	}
	if !presetStated && !reqStated {
		chain = append(chain, []string{secrets.LiteralPattern})
	}
	return chain, nil
}

// checkMCPLiterals refuses a literal pattern in a declared set that names no
// live definition and no central entry. A glob is never refused, and a
// definitions-store outage skips the check rather than refusing a spawn.
func (c *Controller) checkMCPLiterals(ctx context.Context, ownerUserID, cwd, explicit string, patterns []string) error {
	var literals []string
	for _, p := range patterns {
		if secrets.IsLiteral(p) {
			literals = append(literals, p)
		}
	}
	if len(literals) == 0 {
		return nil
	}
	names := map[string]bool{}
	path, _ := c.centralMCPConfigPath(ctx, cwd, explicit, ownerUserID)
	if path != "" {
		cfg, _ := loadCentralMCPConfigLenient(path)
		for name := range cfg.MCPServers {
			names[name] = true
		}
	}
	if ownerUserID != "" {
		if store := c.mcpDefsStore(); store != nil {
			defs, err := store.List(ctx, ownerUserID)
			if err != nil {
				slog.Warn("mcp: definitions unavailable during spawn-time name check; not refusing", "owner", ownerUserID, "error", err)
				return nil
			}
			for _, d := range defs {
				names[d.Name] = true
			}
		}
	}
	for _, literal := range literals {
		if !names[literal] {
			return &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("no MCP server is named %q; run: rafiki mcp ls", literal),
			}
		}
	}
	return nil
}
