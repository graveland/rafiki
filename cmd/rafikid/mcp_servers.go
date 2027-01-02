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
	"go.graveland.dev/rafiki/pkg/fundi"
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

	// Edited reports that Chain is an operator's edited server list, which
	// replaces the whole chain: a model declaration's mcp_servers default never
	// narrows it.
	Edited bool

	// ignoredConfig is a stored mcp_config path a non-admin row may not use.
	ignoredConfig string
}

// mcpScopeForRow builds the resolution scope for a stored child row. The owner
// is the row's credential owner. A non-admin row that stored a daemon-host path
// has it ignored and warned at resolution.
func (c *Controller) mcpScopeForRow(snap childstore.Snapshot) mcpScope {
	ctx, cancel := context.WithTimeout(c.controlContext(), mcpLookupTimeout)
	defer cancel()
	var path, ignored string
	if snap.Kind == protocol.KindClaude {
		path, ignored = c.centralMCPConfigPathForClaude(ctx, snapshotMCPConfigPath(snap), snap.OwnerUserID)
	} else {
		path, ignored = c.centralMCPConfigPath(ctx, snap.Cwd, snapshotMCPConfigPath(snap), snap.OwnerUserID)
	}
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
		Chain:         mcpChainForRow(snap),
		ConfigPath:    path,
		Edited:        snap.MCPServerSet != nil,
		ignoredConfig: ignored,
	}
}

// mcpChainForRow is the ONE place a stored row's MCP chain is derived. A row
// with a stored chain or an operator's edited server list uses
// EffectiveMCPChain, which prefers the edit and deep-copies either. Only a
// row with neither (a legacy row) derives its own set from the stored fields
// and any flags carried only in ExtraArgs (last flag wins, as agentFlags); its
// patterns are used verbatim for matching, never re-validated and never
// widened to all. Resume persists this resolved chain on the row.
func mcpChainForRow(snap childstore.Snapshot) [][]string {
	if snap.MCPChain != nil || snap.MCPServerSet != nil {
		return snap.EffectiveMCPChain()
	}
	scan := scanMCPFlags(mcpFlagInput{
		config:    snap.MCPConfig,
		servers:   snap.MCPServers,
		noMCP:     snap.NoMCP,
		extraArgs: snap.ExtraArgs,
	})
	return [][]string{legacyOwnSetFromScan(scan)}
}

// snapshotMCPConfigPath is the config path a stored row resolves to: a claude
// row keeps its stored path untouched (Claude Code's own flag), while any other
// kind applies --mcp-config from ExtraArgs last-wins over the stored path.
func snapshotMCPConfigPath(snap childstore.Snapshot) string {
	if snap.Kind == protocol.KindClaude {
		return snap.MCPConfig
	}
	scan := scanMCPFlags(mcpFlagInput{
		config:    snap.MCPConfig,
		servers:   snap.MCPServers,
		noMCP:     snap.NoMCP,
		extraArgs: snap.ExtraArgs,
	})
	if scan.configTouched {
		return scan.configPath
	}
	return snap.MCPConfig
}

// mcpScopeForSpawn builds the scope for a fresh spawn, where the child has no
// row yet.
func (c *Controller) mcpScopeForSpawn(req protocol.SpawnRequest, childID, credentialOwner string) mcpScope {
	ctx, cancel := context.WithTimeout(c.controlContext(), mcpLookupTimeout)
	defer cancel()
	scan := scanSpawnMCPFlags(req)
	explicit := req.MCPConfig
	if req.Kind != protocol.KindClaude {
		explicit = scan.configPath
	}
	var path, ignored string
	if req.Kind == protocol.KindClaude {
		path, ignored = c.centralMCPConfigPathForClaude(ctx, explicit, credentialOwner)
	} else {
		path, ignored = c.centralMCPConfigPath(ctx, req.Cwd, explicit, credentialOwner)
	}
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
		chain = [][]string{legacyOwnSetFromScan(scan)}
	}
	return mcpScope{
		Identity:      id,
		Chain:         chain,
		ConfigPath:    path,
		Edited:        req.MCPServerSet != nil,
		ignoredConfig: ignored,
	}
}

// mcpDefinitionsUnavailablePrefix begins the warning mcpServersFor adds when
// the definitions store could not be read.
const mcpDefinitionsUnavailablePrefix = "MCP definitions are unavailable:"

// mcpResolutionDefinitionsUnavailable reports whether warnings include the
// definitions-store outage.
func mcpResolutionDefinitionsUnavailable(warnings []string) bool {
	for _, w := range warnings {
		if strings.HasPrefix(w, mcpDefinitionsUnavailablePrefix) {
			return true
		}
	}
	return false
}

// mcpScopeWithModelDefault applies a model declaration's mcp_servers default
// as one more narrowing set, read at each launch. It never refuses, and it
// never narrows an operator's edited server list: the edit replaces the whole
// chain.
func (c *Controller) mcpScopeWithModelDefault(scope mcpScope, model string) mcpScope {
	if scope.Edited {
		return scope
	}
	defaults, _ := resolveModelDefaults(providersOrDefault(c.providers), model)
	scope.Chain = mcpChainWithModelDefault(scope.Chain, defaults.MCPServers)
	return scope
}

// mcpScopeForLaunch builds the resolution scope for a child's launch or
// reload: the stored row when one exists, the spawn request before the first
// row is written, the operator's edited server list as the whole chain when
// sel carries one, and the model declaration's default for an unedited chain.
// The owner is always the credential owner, because a relay or a definition
// runs with that user's credentials.
//
// sel is the selection the caller has APPLIED, not the row's newest: a rebuild
// (a compaction or /clear) passes the selection last applied, which may predate
// the first server edit. With sel.MCPServers nil the row's stored edit is
// cleared from the scope, so a rebuild cannot list a server the edit has not
// yet announced (the apply that announces it comes later and sees it).
func (c *Controller) mcpScopeForLaunch(childID string, req protocol.SpawnRequest, credentialOwner, model string, sel fundi.Selection) mcpScope {
	var scope mcpScope
	if c.st != nil {
		if row, ok := c.st.Get(childID); ok {
			if sel.MCPServers == nil {
				row.MCPServerSet = nil
			}
			scope = c.mcpScopeForRow(row)
		} else {
			scope = c.mcpScopeForSpawn(req, childID, credentialOwner)
		}
	} else {
		scope = c.mcpScopeForSpawn(req, childID, credentialOwner)
	}
	scope.Identity.Owner = credentialOwner
	if sel.MCPServers != nil {
		scope.Chain = [][]string{copySetList(*sel.MCPServers)}
		scope.Edited = true
	}
	return c.mcpScopeWithModelDefault(scope, model)
}

// launchOwner is the credential owner a launch resolves MCP servers for: the
// caller's value when it supplied one, otherwise the stored child row's.
func launchOwner(c *Controller, childID string, provided []string) string {
	if len(provided) > 0 {
		return provided[0]
	}
	if c != nil && c.st != nil {
		if snap, ok := c.st.Get(childID); ok {
			return snap.OwnerUserID
		}
	}
	return ""
}

// warnClaudeMCPNoGateway warns once per spawn when a claude child cannot
// reach the MCP gateway because this daemon has no proxy URL, while the owner
// has definitions that would otherwise be served.
func (c *Controller) warnClaudeMCPNoGateway(ctx context.Context, childID, credentialOwner string, warnOut ...*[]string) {
	if c == nil || credentialOwner == "" {
		return
	}
	if url, _ := c.proxyEndpoint(); url != "" {
		return
	}
	store := c.mcpDefsStore()
	if store == nil {
		return
	}
	lookupCtx, cancel := context.WithTimeout(ctx, mcpLookupTimeout)
	defer cancel()
	defs, err := store.List(lookupCtx, credentialOwner)
	if err != nil || len(defs) == 0 {
		return
	}
	msg := "claude agents cannot use your MCP definitions because this daemon has no proxy URL configured"
	if len(warnOut) > 0 {
		c.warnAppend(warnOut[0], msg)
		return
	}
	slog.Warn(msg, "child", childID)
}

// claudeMCPServerNames returns the normalized names of the servers the child's
// chain allows, reachable or not, for a claude launch, together with the
// resolution warnings.
func (c *Controller) claudeMCPServerNames(req protocol.SpawnRequest, childID, credentialOwner string) ([]string, []string) {
	if c == nil || req.NoMCP {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), mcpLookupTimeout)
	defer cancel()
	var scope mcpScope
	model := req.Model
	if c.st != nil {
		if snap, ok := c.st.Get(childID); ok {
			scope = c.mcpScopeForRow(snap)
			if model == "" {
				model = snap.Model
			}
		} else {
			scope = c.mcpScopeForSpawn(req, childID, credentialOwner)
		}
	} else {
		scope = c.mcpScopeForSpawn(req, childID, credentialOwner)
	}
	scope = c.mcpScopeWithModelDefault(scope, model)
	servers, warnings := c.mcpServersFor(ctx, scope, nil)
	names := make([]string, 0, len(servers))
	for _, s := range servers {
		name := tools.NormalizeMCPName(s.Name)
		if name != "" {
			names = append(names, name)
		}
	}
	return names, warnings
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
		cfg, ws, _ := loadCentralMCPConfigLenient(sc.ConfigPath)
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
			warnings = append(warnings, fmt.Sprintf("%s %v", mcpDefinitionsUnavailablePrefix, err))
			if cached, ok := c.lastMCPServers(sc.Identity.ChildID); ok {
				return narrowMCPServers(sc.Chain, cached), warnings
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
		if mcpdefs.ChainAllowsServer(sc.Chain, e.name) {
			allowed = append(allowed, e)
		}
	}
	entries = allowed
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })

	servers = make([]tools.MCPServer, 0, len(entries))
	for _, e := range entries {
		var srv tools.MCPServer
		if e.def != nil {
			srv = c.definitionMCPServer(sc.Identity, *e.def, true)
		} else {
			srv = c.centralMCPServer(sc.Identity, e.name, *e.central, env)
		}
		srv.Allow = mcpdefs.ChainToolFilter(sc.Chain, e.name)
		servers = append(servers, srv)
	}
	c.rememberMCPServers(sc.Identity.ChildID, servers)
	return servers, warnings
}

// narrowMCPServers keeps the servers chain allows and gives each the chain's
// tool filter. A stored resolution carries the filter it was made with, so a
// cached answer is narrowed by the chain in force now.
func narrowMCPServers(chain [][]string, servers []tools.MCPServer) []tools.MCPServer {
	out := make([]tools.MCPServer, 0, len(servers))
	for _, srv := range servers {
		if !mcpdefs.ChainAllowsServer(chain, srv.Name) {
			continue
		}
		srv.Allow = mcpdefs.ChainToolFilter(chain, srv.Name)
		out = append(out, srv)
	}
	return out
}

// loadCentralMCPConfigLenient reads a central mcp.json and keeps the entries
// that parse and validate: a malformed file or one bad entry is a warning, not
// a refusal. A missing global file is normal; a missing explicit file warns.
func loadCentralMCPConfigLenient(path string) (tools.MCPConfig, []string, bool) {
	cfg := tools.MCPConfig{MCPServers: map[string]tools.MCPServerConfig{}}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && path == paths.GlobalMCPConfig() {
			return cfg, nil, true
		}
		return cfg, []string{fmt.Sprintf("MCP config %s could not be read: %v", path, err)}, false
	}
	var raw struct {
		MCPServers map[string]json.RawMessage `json:"mcpServers"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return cfg, []string{fmt.Sprintf("MCP config %s could not be parsed: %v", path, err)}, false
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
	return cfg, warnings, true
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
	srv.Owner = owner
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
		Owner:  identity.Owner,
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			return c.dialMCPDefinition(ctx, identity, def)
		},
		OnConnect: func(sess *mcp.ClientSession) {
			c.trackMCPSession(identity.Owner, sess)
		},
		OnClose: func(sess *mcp.ClientSession) {
			c.untrackMCPSession(identity.Owner, sess)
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
		return execpool.NewMCPProcessTransport(c.execPoolConn, def.ExecutorID, proc), nil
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
		return tr, nil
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

// trackMCPSession records one open definition session under owner. A session
// that arrives for an owner already removed is closed at once, so a dial in
// flight when UserRm runs cannot leave a live session behind.
func (c *Controller) trackMCPSession(owner string, sess *mcp.ClientSession) {
	if owner == "" || sess == nil {
		return
	}
	c.mcpSessionsMu.Lock()
	if _, removed := c.mcpRemovedOwners[owner]; removed {
		c.mcpSessionsMu.Unlock()
		_ = sess.Close()
		return
	}
	if c.mcpSessions == nil {
		c.mcpSessions = make(map[string]map[*mcp.ClientSession]struct{})
	}
	if c.mcpSessions[owner] == nil {
		c.mcpSessions[owner] = make(map[*mcp.ClientSession]struct{})
	}
	c.mcpSessions[owner][sess] = struct{}{}
	c.mcpSessionsMu.Unlock()
}

// untrackMCPSession drops a closed session from its owner's set.
func (c *Controller) untrackMCPSession(owner string, sess *mcp.ClientSession) {
	if owner == "" || sess == nil {
		return
	}
	c.mcpSessionsMu.Lock()
	defer c.mcpSessionsMu.Unlock()
	if set := c.mcpSessions[owner]; set != nil {
		delete(set, sess)
		if len(set) == 0 {
			delete(c.mcpSessions, owner)
		}
	}
}

// closeMCPDefinitionSessions marks owner removed and closes every open
// definition session for them. Called when the user is removed.
func (c *Controller) closeMCPDefinitionSessions(owner string) int {
	if owner == "" {
		return 0
	}
	c.mcpSessionsMu.Lock()
	if c.mcpRemovedOwners == nil {
		c.mcpRemovedOwners = make(map[string]struct{})
	}
	c.mcpRemovedOwners[owner] = struct{}{}
	set := c.mcpSessions[owner]
	delete(c.mcpSessions, owner)
	c.mcpSessionsMu.Unlock()
	for sess := range set {
		_ = sess.Close()
	}
	return len(set)
}

// forgetMCPServers drops a child's cached resolution when the child closes or
// exits.
func (c *Controller) forgetMCPServers(childID string) {
	if childID == "" {
		return
	}
	c.mcpLastMu.Lock()
	delete(c.mcpLastResolved, childID)
	c.mcpLastMu.Unlock()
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

// centralMCPConfigPathForClaude resolves the central file for a claude child:
// the global mcp.json, or an admin's explicit mcp_config, never
// <cwd>/.mcp.json (Claude Code reads a project's own file itself, and serving
// it here would give every server twice).
func (c *Controller) centralMCPConfigPathForClaude(ctx context.Context, explicit, ownerUserID string) (path, ignored string) {
	if ownerUserID == "" || c.liveAdminUser(ctx, ownerUserID) {
		if explicit != "" {
			return explicit, ""
		}
		return paths.GlobalMCPConfig(), ""
	}
	if explicit != "" {
		ignored = explicit
	}
	return paths.GlobalMCPConfig(), ignored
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

// mcpFlagInput is the request fields a flag scan starts from, plus extra_args
// (which are appended last, so their flags win as agentFlags parses them).
type mcpFlagInput struct {
	config    string
	servers   []string
	noMCP     bool
	extraArgs []string
}

// mcpFlagScan is the effective value of the three MCP agent flags after
// extra_args are applied.
type mcpFlagScan struct {
	servers       string
	noMCP         bool
	configPath    string
	configTouched bool
}

// scanMCPFlags parses --mcp-config, --mcp-servers and --no-mcp with the agent
// flag set's single-dash normalization and last-flag-wins semantics. Unknown
// flags are ignored. configTouched is true when mcp_config was set on the
// request OR any --mcp-config occurrence appears in extra_args, even with an
// empty value.
func scanMCPFlags(in mcpFlagInput) mcpFlagScan {
	if in.config == "" && len(in.servers) == 0 && !in.noMCP && len(in.extraArgs) == 0 {
		return mcpFlagScan{}
	}
	var out mcpFlagScan
	fs := pflag.NewFlagSet("mcp-flags-scan", pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.SetNormalizeFunc(normalizeSingleDash)
	fs.ParseErrorsAllowlist.UnknownFlags = true
	fs.StringVar(&out.servers, "mcp-servers", "", "")
	fs.BoolVar(&out.noMCP, "no-mcp", false, "")
	fs.StringVar(&out.configPath, "mcp-config", "", "")
	args := make([]string, 0, len(in.extraArgs)+5)
	if in.config != "" {
		args = append(args, "--mcp-config", in.config)
	}
	if len(in.servers) > 0 {
		args = append(args, "--mcp-servers", strings.Join(in.servers, ","))
	}
	if in.noMCP {
		args = append(args, "--no-mcp")
	}
	args = append(args, in.extraArgs...)
	_ = fs.Parse(args)
	out.configTouched = in.config != "" || fs.Changed("mcp-config")
	return out
}

func scanSpawnMCPFlags(req protocol.SpawnRequest) mcpFlagScan {
	return scanMCPFlags(mcpFlagInput{
		config:    req.MCPConfig,
		servers:   req.MCPServers,
		noMCP:     req.NoMCP,
		extraArgs: req.ExtraArgs,
	})
}

// requestSet is the request's own server set after flags: none when --no-mcp
// is true, the comma-separated list when --mcp-servers names one, otherwise
// not stated.
func (s mcpFlagScan) requestSet() ([]string, bool, error) {
	if s.noMCP {
		return []string{}, true, nil
	}
	trimmed := strings.TrimSpace(s.servers)
	if trimmed == "" {
		return nil, false, nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		p := strings.TrimSpace(part)
		if err := mcpdefs.ValidPattern(p); err != nil {
			return nil, false, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
		out = append(out, p)
	}
	return out, true, nil
}

// legacyOwnSetFromScan is the child's own set from the scanned flags without
// validation: the empty set for --no-mcp, the comma-split list verbatim for
// --mcp-servers, or {"all"} when nothing was stated. A legacy row's invalid or
// unknown pattern is matched verbatim and can therefore never widen to all.
func legacyOwnSetFromScan(s mcpFlagScan) []string {
	if s.noMCP {
		return []string{}
	}
	trimmed := strings.TrimSpace(s.servers)
	if trimmed == "" {
		return []string{secrets.LiteralPattern}
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, strings.TrimSpace(part))
	}
	return out
}

// resolveSpawnMCPChain validates the request's own and its preset's server sets
// and builds the child's chain: the parent's chain, then the preset's set if it
// has one, then the request's if it has one. Neither stated means {"all"}.
func (c *Controller) resolveSpawnMCPChain(ctx context.Context, req protocol.SpawnRequest, preset *presets.Record, owner users.Identity) ([][]string, error) {
	scan := scanSpawnMCPFlags(req)
	admin := owner.UserID == "" || c.liveAdminUser(ctx, owner.UserID)
	claude := req.Kind == protocol.KindClaude
	if scan.configTouched && !admin {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrPermissionDenied,
			Message: "mcp_config names a file on the daemon host and needs an admin; use: rafiki mcp add",
		}
	}
	// A claude child's --mcp-config is Claude Code's own flag; pass it through
	// unchanged for an admin and never load it on the daemon.
	explicit := ""
	if !claude {
		explicit = scan.configPath
		if admin && explicit != "" {
			if _, err := tools.LoadMCPConfig(explicit); err != nil {
				return nil, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: fmt.Sprintf("mcp_config %s: %v", explicit, err),
				}
			}
		}
	}
	// The literal check consults the explicit config file for every kind that
	// uses it: the resolved path for a non-claude child, and for claude only the
	// request's mcp_config (never extra_args --mcp-config, Claude's own flag).
	literalConfig := explicit
	if claude {
		literalConfig = req.MCPConfig
	}

	presetSet := []string(nil)
	presetStated := false
	if preset != nil && preset.MCPServers != nil {
		presetStated = true
		presetSet = append([]string{}, preset.MCPServers...)
	}
	reqSet, reqStated, err := scan.requestSet()
	if err != nil {
		return nil, err
	}
	for _, p := range presetSet {
		if err := mcpdefs.ValidPattern(p); err != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
	}
	if preset != nil && preset.MCPServers != nil {
		presetChain := [][]string{presetSet}
		var known map[string]bool
		for _, p := range reqSet {
			if !secrets.IsLiteral(p) {
				continue
			}
			server, tool := mcpdefs.SplitPattern(p)
			allowed := mcpdefs.ChainAllowsServer(presetChain, server)
			if allowed && tool != "" {
				if filter := mcpdefs.ChainToolFilter(presetChain, server); filter != nil && !filter(tool) {
					allowed = false
				}
			}
			if !allowed && tool != "" {
				// A central server whose own name holds a slash is named whole by
				// an entry that also splits, so the preset is asked about the
				// whole name text as well. Only a known server name takes this
				// path: an ordinary <server>/<tool> entry never widens it.
				if known == nil {
					known, _ = c.mcpKnownServerNames(ctx, owner.UserID, req.Cwd, literalConfig, claude)
				}
				if known[p] && mcpdefs.ChainAllowsServer(presetChain, p) {
					allowed = true
				}
			}
			if !allowed {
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
	if err := c.checkMCPLiterals(ctx, owner.UserID, req.Cwd, literalConfig, claude, declared); err != nil {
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
		for _, set := range mcpChainForRow(parent) {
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

// mcpKnownServerNames returns the server names a spawn-time check can consult:
// the central entries the child is served from and the owner's live
// definitions. ok is false when the answer cannot be established (a malformed
// central file, or the definitions store unavailable), and then nothing about
// MCP refuses the spawn.
func (c *Controller) mcpKnownServerNames(ctx context.Context, ownerUserID, cwd, explicit string, claude bool) (names map[string]bool, ok bool) {
	names = map[string]bool{}
	var path string
	if claude {
		path, _ = c.centralMCPConfigPathForClaude(ctx, explicit, ownerUserID)
	} else {
		path, _ = c.centralMCPConfigPath(ctx, cwd, explicit, ownerUserID)
	}
	if path != "" {
		cfg, _, parsed := loadCentralMCPConfigLenient(path)
		if !parsed {
			// A malformed file is a warning, never a refused spawn (design
			// ruling 6): the name may live in the part that did not parse. A
			// bad ENTRY keeps the check working over the good entries.
			return names, false
		}
		for name := range cfg.MCPServers {
			names[name] = true
		}
	}
	if ownerUserID != "" {
		if store := c.mcpDefsStore(); store != nil {
			defs, err := store.List(ctx, ownerUserID)
			if err != nil {
				slog.Warn("mcp: definitions unavailable during spawn-time name check; not refusing", "owner", ownerUserID, "error", err)
				return names, false
			}
			for _, d := range defs {
				names[d.Name] = true
			}
		}
	}
	return names, true
}

// checkMCPLiterals refuses a literal pattern in a declared set that names no
// live definition and no central entry. A literal that names a known server
// whole is left alone, so a server whose own name holds a slash still
// resolves; any other <server>/<tool> entry is checked by its server half. A
// glob is never refused, and an unknown answer skips the check rather than
// refusing a spawn. The central file consulted is the one the child is
// actually served from: a claude child reads the global mcp.json or the
// admin's explicit mcp_config, never <cwd>/.mcp.json (Claude Code reads a
// project's own file itself).
func (c *Controller) checkMCPLiterals(ctx context.Context, ownerUserID, cwd, explicit string, claude bool, patterns []string) error {
	var literals []string
	for _, p := range patterns {
		if secrets.IsLiteral(p) {
			literals = append(literals, p)
		}
	}
	if len(literals) == 0 {
		return nil
	}
	names, ok := c.mcpKnownServerNames(ctx, ownerUserID, cwd, explicit, claude)
	if !ok {
		return nil
	}
	for _, literal := range literals {
		name := literal
		if !names[name] {
			if server, tool := mcpdefs.SplitPattern(literal); tool != "" {
				name = server
			}
		}
		if !names[name] {
			return &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("no MCP server is named %q; run: rafiki mcp ls", name),
			}
		}
	}
	return nil
}
