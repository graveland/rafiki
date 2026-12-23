// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
)

// centralEntry is one entry of the daemon's global mcp.json as the listing
// shows it: a name and its method, never its URL or argv.
type centralEntry struct {
	Name   string
	Method string
}

// mcpDefinitions is the daemon-side manager for a user's MCP definitions: the
// store, the executor resolution a write does, and the test connection. It
// deliberately does not import the RPC interface; a separate adapter presents
// it to the Connect plane.
type mcpDefinitions struct {
	store *mcpdefsdb.Store
	c     *Controller
}

// Put validates a definition, resolves its executor to an id among the owner's
// own executors, checks that every referenced secret field exists, and refuses
// any input that already carries a secret value.
func (m *mcpDefinitions) Put(ctx context.Context, owner string, d mcpdefs.Definition) (mcpdefs.Definition, error) {
	if m == nil || m.store == nil || m.c == nil {
		return mcpdefs.Definition{}, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	if owner == "" {
		return mcpdefs.Definition{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "an MCP definition needs an owner",
		}
	}
	if err := d.Validate(); err != nil {
		return mcpdefs.Definition{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: err.Error(),
		}
	}
	if d.ExecutorID != "" {
		id, err := m.resolveExecutorForOwner(ctx, owner, d.ExecutorID)
		if err != nil {
			return mcpdefs.Definition{}, err
		}
		d.ExecutorID = id
	}
	refs, err := d.SecretRefs()
	if err != nil {
		return mcpdefs.Definition{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: err.Error(),
		}
	}
	if len(refs) > 0 {
		if m.c.secrets.store == nil {
			return mcpdefs.Definition{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: "secrets are not available on this daemon",
			}
		}
		for _, ref := range refs {
			def, err := m.c.secrets.store.GetLive(ctx, owner, ref.Name)
			if err != nil {
				if errors.Is(err, secretsdb.ErrNotFound) {
					return mcpdefs.Definition{}, &connectapi.ControllerError{
						Code:    protocol.ErrInvalidArgs,
						Message: fmt.Sprintf("secret %q has no field %q", ref.Name, ref.Field),
					}
				}
				return mcpdefs.Definition{}, err
			}
			if _, ok := secretFieldEnv(def, ref.Field); !ok {
				return mcpdefs.Definition{}, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: fmt.Sprintf("secret %q has no field %q", ref.Name, ref.Field),
				}
			}
		}
	}
	for _, text := range definitionInputStrings(d) {
		if err := m.c.refuseSecretInput(owner, text); err != nil {
			return mcpdefs.Definition{}, err
		}
	}
	return m.store.Put(ctx, owner, d)
}

// definitionInputStrings is every URL, header, env and argv string a definition
// writes down, checked against the owner's secret values before storage. The
// URL is included because the scrubber matches its percent-encoded forms too,
// and the refusal names only the secret, never the URL.
func definitionInputStrings(d mcpdefs.Definition) []string {
	out := append([]string{}, d.Argv...)
	out = append(out, d.URL)
	for k, v := range d.Headers {
		out = append(out, k, v)
	}
	for k, v := range d.Env {
		out = append(out, k, v)
	}
	return out
}

// resolveExecutorForOwner resolves a machine name or id among the caller's OWN
// executors, connected or not. A foreign, unowned, unknown or sandbox executor
// gets the same refusal; an ambiguous name lists the ids.
func (m *mcpDefinitions) resolveExecutorForOwner(ctx context.Context, owner, ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	var all []executors.Executor
	switch {
	case m.c.execStore != nil:
		rows, err := m.c.execStore.List(ctx)
		if err != nil {
			return "", fmt.Errorf("list executors: %w", err)
		}
		all = rows
	case m.c.execPool != nil:
		for _, le := range m.c.execPool.Live() {
			all = append(all, le.Executor)
		}
	default:
		return "", &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("no executor of yours is named %q", ref),
		}
	}
	seen := map[string]bool{}
	var matches []executors.Executor
	for _, e := range all {
		if e.OwnerUserID != owner || isSandboxRow(e) {
			continue
		}
		if e.ID != ref && e.Labels["machine"] != ref {
			continue
		}
		if seen[e.ID] {
			continue
		}
		seen[e.ID] = true
		matches = append(matches, e)
	}
	switch len(matches) {
	case 0:
		return "", &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("no executor of yours is named %q", ref),
		}
	case 1:
		return matches[0].ID, nil
	default:
		ids := make([]string, 0, len(matches))
		for _, e := range matches {
			ids = append(ids, e.ID)
		}
		sort.Strings(ids)
		return "", &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("more than one executor of yours is named %q: %s; use the executor id", ref, strings.Join(ids, ", ")),
		}
	}
}

// List returns the owner's live definitions and every cached tool list of the
// owner, keyed by server name.
func (m *mcpDefinitions) List(ctx context.Context, owner string) ([]mcpdefs.Definition, map[string]mcpdefsdb.CachedTools, error) {
	if m == nil || m.store == nil {
		return nil, nil, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	defs, err := m.store.List(ctx, owner)
	if err != nil {
		return nil, nil, err
	}
	cached, err := m.store.ListTools(ctx, owner)
	if err != nil {
		return nil, nil, err
	}
	return defs, cached, nil
}

// Central lists the entries of the global mcp.json by name and method only.
func (m *mcpDefinitions) Central(ctx context.Context) ([]centralEntry, error) {
	cfg, _, _ := loadCentralMCPConfigLenient(paths.GlobalMCPConfig())
	out := make([]centralEntry, 0, len(cfg.MCPServers))
	for name, sc := range cfg.MCPServers {
		out = append(out, centralEntry{Name: name, Method: centralEntryMethod(sc)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// centralEntryMethod is an entry's shape: http when it names a URL or a proxy,
// stdio when it names a command.
func centralEntryMethod(sc tools.MCPServerConfig) string {
	if sc.ViaExecutor != nil {
		if sc.ViaExecutor.Proxy != "" {
			return "http"
		}
		return "stdio"
	}
	if sc.URL != "" {
		return "http"
	}
	if sc.Command != "" {
		return "stdio"
	}
	return ""
}

// Delete tombstones the owner's live definition with that name.
func (m *mcpDefinitions) Delete(ctx context.Context, owner, name string) error {
	if m == nil || m.store == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	return m.store.Delete(ctx, owner, name)
}

// Test connects the owner's live definition once, within 30 seconds, and saves
// the tool list it got. The connection has no child identity.
func (m *mcpDefinitions) Test(ctx context.Context, owner, name string) ([]tools.MCPTool, error) {
	if m == nil || m.store == nil || m.c == nil {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	def, err := m.store.Get(ctx, owner, name)
	if err != nil {
		return nil, err
	}
	identity := secrets.ChildIdentity{Owner: owner}
	srv := m.c.definitionMCPServer(identity, def, false)
	_, save := m.c.mcpCacheCallbacks(owner, def.Name, srv.Digest)
	srv.Save = save
	client := tools.NewMCPClient(srv, m.c.scrubOwnerFunc(owner))
	defer client.Close()
	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ts, _, err := client.Tools(tctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i].Name < ts[j].Name })
	return ts, nil
}

// DeleteOwner tombstones the owner's definitions and deletes their cached tool
// lists, for user removal.
func (m *mcpDefinitions) DeleteOwner(ctx context.Context, owner string) error {
	if m == nil || m.store == nil {
		return nil
	}
	return m.store.DeleteOwner(ctx, owner)
}
