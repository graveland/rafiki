// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/mcpoauth"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/sandbox"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vaultdb"

	"github.com/multigres/testkit/assert"
)

// mcpAdminListStore answers users.Store.List with a fixed set of rows, so a
// test can decide which owners are admins without a database.
type mcpAdminListStore struct {
	users.Store
	owners []users.User
}

func (s *mcpAdminListStore) List(context.Context, bool, int) ([]users.User, error) {
	return s.owners, nil
}

// mcpFixture is a daemon controller over a fresh migrated database with one
// live admin user, a secret store and the MCP definition store wired.
type mcpFixture struct {
	c         *Controller
	pool      *pgxpool.Pool
	owner     string
	ownerName string
	other     string
	defs      *mcpDefinitions
	box       *secretbox.Box
	secret    *secretsdb.Store
	users     users.Store
}

func newMCPFixture(t *testing.T) *mcpFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	ctx := context.Background()
	pool := scratchPool(t)
	box, err := secretbox.New([]byte(strings.Repeat("k", 32)))
	ck.NoError(err, "secretbox.New")
	ustore := usersdb.NewPostgresStore(pool)
	ownerUser, _, err := ustore.Create(ctx, users.NewUser{Username: "mcp-owner-" + uniqueTestName(), IsAdmin: true, MintToken: false})
	ck.NoError(err, "create owner")
	owner := ownerUser
	other, _, err := ustore.Create(ctx, users.NewUser{Username: "mcp-other-" + uniqueTestName(), IsAdmin: false, MintToken: false})
	ck.NoError(err, "create other")

	c := newTestController(t)
	c.users = ustore
	sstore := secretsdb.New(pool, box)
	c.SetSecretStore(sstore)
	defs := &mcpDefinitions{store: mcpdefsdb.New(pool), c: c}
	c.mcpDefs = defs
	return &mcpFixture{
		c:         c,
		pool:      pool,
		owner:     owner.ID,
		ownerName: owner.Username,
		other:     other.ID,
		defs:      defs,
		box:       box,
		secret:    sstore,
		users:     ustore,
	}
}

func uniqueTestName() string {
	return strings.ReplaceAll(time.Now().Format("20060102150405.000000000"), ".", "")
}

func (f *mcpFixture) putDefinition(t *testing.T, d mcpdefs.Definition) mcpdefs.Definition {
	t.Helper()
	stored, err := f.defs.store.Put(context.Background(), f.owner, d)
	assert.NewAborting(t).NoError(err, "put definition %s", d.Name)
	return stored
}

func mcpNames(servers []tools.MCPServer) []string {
	out := make([]string, 0, len(servers))
	for _, s := range servers {
		out = append(out, s.Name)
	}
	return out
}

// TestMCPServersForLayersReplaceAndWarnCollisions covers the layering: central
// entries first, a definition replacing the central entry with the same
// normalized name, colliding central names keeping the first in name order with
// a warning, and the chain filtering on the ORIGINAL name.
func TestMCPServersForLayersReplaceAndWarnCollisions(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	central := writeMCPConfig(t, `{"mcpServers":{
		"beta":{"command":"echo"},
		"a-b":{"command":"echo"},
		"a_b":{"command":"echo"},
		"linear-acme":{"command":"echo"}
	}}`)
	f.putDefinition(t, mcpdefs.Definition{Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"})
	f.putDefinition(t, mcpdefs.Definition{Name: "new-one", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/other"})

	scope := allScope(central, f.owner)
	scope.Chain = [][]string{{secrets.LiteralPattern}}
	servers, warnings := f.c.mcpServersFor(context.Background(), scope, nil)
	names := mcpNames(servers)
	ck.EqDiff([]string{"a-b", "beta", "linear-acme", "new-one"}, names, "resolved servers")
	ck.True(len(warnings) > 0, "a normalized-name collision must warn")
	ck.StrContains(strings.Join(warnings, "\n"), "normalize to the same name", "collision warning")

	var defDigest string
	for i := range servers {
		if servers[i].Name == "linear-acme" {
			defDigest = servers[i].Digest
		}
	}
	wantDef := mcpdefs.Definition{Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"}
	ck.Eq(wantDef.Digest(), defDigest, "a definition replaces the central entry and uses its digest")

	// The chain filters on original names; a normalized name does not match a
	// hyphenated entry.
	scope.Chain = [][]string{{"a-b", "new-*"}}
	servers, _ = f.c.mcpServersFor(context.Background(), scope, nil)
	ck.EqDiff([]string{"a-b", "new-one"}, mcpNames(servers), "chain-filtered servers")
}

// A definitions-store outage answers the last resolution for a child, and a
// first resolution answers the central entries, both with a warning.
func TestMCPServersForDefinitionsOutageFallsBack(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	central := writeMCPConfig(t, `{"mcpServers":{"central":{"command":"echo"}}}`)
	f.putDefinition(t, mcpdefs.Definition{Name: "defone", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"})

	scope := allScope(central, f.owner)
	scope.Chain = [][]string{{secrets.LiteralPattern}}
	scope.Identity.ChildID = "c_outage"
	servers, warnings := f.c.mcpServersFor(context.Background(), scope, nil)
	ck.Eq(2, len(servers), "first resolution with a healthy store")
	ck.Eq(0, len(warnings), "no outage warning while healthy")

	// Break the store: a closed pool answers every query with an error.
	f.pool.Close()
	servers, warnings = f.c.mcpServersFor(context.Background(), scope, nil)
	ck.EqDiff([]string{"central", "defone"}, mcpNames(servers), "cached servers after the outage")
	ck.True(len(warnings) > 0, "an outage must warn")

	// Another child with no cache gets the central entries and the warning.
	fresh := allScope(central, f.owner)
	fresh.Chain = [][]string{{secrets.LiteralPattern}}
	fresh.Identity.ChildID = "c_first_outage"
	servers, warnings = f.c.mcpServersFor(context.Background(), fresh, nil)
	ck.EqDiff([]string{"central"}, mcpNames(servers), "central servers on a first outage")
	ck.True(len(warnings) > 0, "a first outage must warn")
}

// A <server>/<tool> entry allows the server with only the named tools, and a
// chain keeps a tool only when every set allows it.
func TestMCPServersForSingleToolEntries(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	central := writeMCPConfig(t, `{"mcpServers":{
		"linear":{"command":"echo"},
		"other":{"command":"echo"}
	}}`)
	f.putDefinition(t, mcpdefs.Definition{Name: "notes", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"})

	// A whole-server entry keeps every tool of it.
	scope := allScope(central, f.owner)
	scope.Chain = [][]string{{"linear"}}
	servers, _ := f.c.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"linear"}, mcpNames(servers), "whole server")
	ck.True(servers[0].Allow == nil, "a whole-server entry keeps all tools")

	// One tool of a central entry.
	scope.Chain = [][]string{{"linear/get_issue"}}
	servers, _ = f.c.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"linear"}, mcpNames(servers), "one tool of a central entry")
	ck.Require().True(servers[0].Allow != nil, "a single-tool entry yields a filter")
	ck.True(servers[0].Allow("get_issue"), "the named tool is kept")
	ck.False(servers[0].Allow("list_issues"), "another tool of the server is not")

	// One tool of a definition.
	scope.Chain = [][]string{{"notes/search"}}
	servers, _ = f.c.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"notes"}, mcpNames(servers), "one tool of a definition")
	ck.Require().True(servers[0].Allow != nil, "a single-tool entry yields a filter")
	ck.True(servers[0].Allow("search"), "the named tool is kept")
	ck.False(servers[0].Allow("create"), "another tool of the definition is not")

	// A child asking for the whole server keeps its parent's single tool.
	scope.Chain = [][]string{{"linear/get_issue"}, {"linear"}}
	servers, _ = f.c.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"linear"}, mcpNames(servers), "a child of a single-tool parent")
	ck.Require().True(servers[0].Allow != nil, "the parent's filter still applies")
	ck.True(servers[0].Allow("get_issue"), "the parent's tool is kept")
	ck.False(servers[0].Allow("list_issues"), "the parent's restriction holds")

	// A glob covers the server and the tool.
	scope.Chain = [][]string{{"lin*/get_*"}}
	servers, _ = f.c.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"linear"}, mcpNames(servers), "a glob entry")
	ck.Require().True(servers[0].Allow != nil, "a glob tool pattern yields a filter")
	ck.True(servers[0].Allow("get_issue"), "a matching tool is kept")
	ck.False(servers[0].Allow("list_issues"), "a non-matching tool is not")

	// Two sets naming different tools of one server keep neither.
	scope.Chain = [][]string{{"linear/get_issue"}, {"linear/list_issues"}}
	servers, _ = f.c.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"linear"}, mcpNames(servers), "two disjoint tool sets")
	ck.Require().True(servers[0].Allow != nil, "an empty intersection is a deny-all filter")
	ck.False(servers[0].Allow("get_issue"), "neither set's tool is allowed by both")
	ck.False(servers[0].Allow("list_issues"), "neither set's tool is allowed by both")

	// A chain naming no server allows nothing.
	scope.Chain = [][]string{{"slack"}}
	servers, _ = f.c.mcpServersFor(ctx, scope, nil)
	ck.Eq(0, len(servers), "no server named")
}

// A cached resolution answered during a definitions-store outage is narrowed by
// the chain in force now, not the one it was stored with.
func TestMCPServersForOutageAppliesTheCurrentChain(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	central := writeMCPConfig(t, `{"mcpServers":{"central":{"command":"echo"}}}`)
	f.putDefinition(t, mcpdefs.Definition{Name: "defone", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"})

	scope := allScope(central, f.owner)
	scope.Identity.ChildID = "c_outage_chain"
	scope.Chain = [][]string{{secrets.LiteralPattern}}
	servers, warnings := f.c.mcpServersFor(ctx, scope, nil)
	ck.Eq(0, len(warnings), "a healthy store resolves without warnings")
	ck.Eq(2, len(servers), "warm cache over both servers")
	ck.True(servers[0].Allow == nil && servers[1].Allow == nil, "all keeps every tool")

	f.pool.Close()
	scope.Chain = [][]string{{"central/ping"}}
	servers, warnings = f.c.mcpServersFor(ctx, scope, nil)
	ck.True(len(warnings) > 0, "an outage warns")
	ck.EqDiff([]string{"central"}, mcpNames(servers), "the cached answer narrowed by the current chain")
	ck.Require().True(servers[0].Allow != nil, "the cached answer carries the current chain's filter")
	ck.True(servers[0].Allow("ping"), "the named tool is kept")
	ck.False(servers[0].Allow("pong"), "another tool is not")
}

// The chain is the parent chain, then the preset's set, then the request's;
// a request inside a preset intersects with it, a literal outside the preset
// gets today's refusal text, and only declared literals are typo-checked.
func TestResolveSpawnMCPChainSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	ctx := context.Background()
	admin := users.Identity{UserID: "u-admin"}
	central := writeMCPConfig(t, `{"mcpServers":{"Upper-Case":{"command":"echo"}}}`)

	// Neither preset nor request: {"all"}.
	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{Cwd: t.TempDir()}, nil, admin)
	ck.NoError(err, "default chain")
	ck.EqDeep([][]string{{"all"}}, chain, "default chain")

	// Request only.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPServers: []string{"Upper-*"},
	}, nil, admin)
	ck.NoError(err, "request glob")
	ck.EqDeep([][]string{{"Upper-*"}}, chain, "upper-case pattern accepted by mcpdefs.ValidPattern")

	// A literal matching no definition and no central entry is refused.
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPServers: []string{"linaer"},
	}, nil, admin)
	ck.Error(err, "unknown literal")
	ce, ok := err.(*connectapi.ControllerError)
	ck.True(ok, "ControllerError")
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.Eq(`no MCP server is named "linaer"; run: rafiki mcp ls`, ce.Message, "typo refusal")

	// A literal matching a central entry is accepted, upper case included.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"Upper-Case"},
	}, nil, admin)
	ck.NoError(err, "central literal")
	ck.EqDeep([][]string{{"Upper-Case"}}, chain, "central literal chain")

	// An invalid pattern is refused by mcpdefs.ValidPattern.
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPServers: []string{"a,b"},
	}, nil, admin)
	ck.Error(err, "comma in pattern")

	// Preset and request both stated: two chain links.
	rec := &presets.Record{Name: "p", MCPServers: []string{"Upper-Case", "linear-*"}}
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"Upper-Case"},
	}, rec, admin)
	ck.NoError(err, "request inside preset")
	ck.EqDeep([][]string{{"Upper-Case", "linear-*"}, {"Upper-Case"}}, chain, "intersecting chain")

	// A literal request outside the preset set keeps today's text.
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPServers: []string{"linaer"},
	}, rec, admin)
	ck.Error(err, "request literal outside preset")
	ck.StrContains(err.Error(), `mcp_servers "linaer" is not allowed by preset "p" (allows: Upper-Case, linear-*)`, "preset refusal text")

	// A glob request is not refused for being outside the preset list: it
	// intersects by matching.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"other-*"},
	}, rec, admin)
	ck.NoError(err, "glob request intersects")
	ck.EqDeep([][]string{{"Upper-Case", "linear-*"}, {"other-*"}}, chain, "glob chain")

	// A parent with none gives none whatever the request says.
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_parent_none", Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		MCPChain: [][]string{{}},
	})
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), ParentChildID: "c_parent_none", MCPServers: []string{"all"},
	}, nil, admin)
	ck.NoError(err, "child of a parent with none")
	ck.False(secrets.ChainAllows(chain, "Upper-Case"), "a parent with none allows nothing: %v", chain)
}

// A preset naming one tool of a server allows a request for that tool or for
// the whole server, and refuses another tool of the same server; the request's
// server half is what the literal check names.
func TestResolveSpawnMCPChainSingleToolPreset(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	ctx := context.Background()
	admin := users.Identity{UserID: "u-admin"}
	central := writeMCPConfig(t, `{"mcpServers":{"linear":{"command":"echo"}}}`)
	rec := &presets.Record{Name: "p", MCPServers: []string{"linear/get_issue"}}

	// A request for the whole server passes; the preset's set still narrows it.
	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"linear"},
	}, rec, admin)
	ck.NoError(err, "whole server inside a one-tool preset")
	ck.EqDeep([][]string{{"linear/get_issue"}, {"linear"}}, chain, "the preset narrows the whole-server request")

	// A request for the named tool passes.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"linear/get_issue"},
	}, rec, admin)
	ck.NoError(err, "the named tool inside a one-tool preset")
	ck.EqDeep([][]string{{"linear/get_issue"}, {"linear/get_issue"}}, chain, "the named tool is allowed")

	// Another tool of the same server keeps the existing refusal text.
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"linear/list_issues"},
	}, rec, admin)
	ck.Error(err, "another tool of the same server")
	ce, ok := err.(*connectapi.ControllerError)
	ck.True(ok, "ControllerError")
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.Eq(`mcp_servers "linear/list_issues" is not allowed by preset "p" (allows: linear/get_issue)`, ce.Message, "refusal text")

	// A glob request passes the preset check and reaches the chain as a glob.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"lin*/get_*"},
	}, rec, admin)
	ck.NoError(err, "a glob request")
	ck.EqDeep([][]string{{"linear/get_issue"}, {"lin*/get_*"}}, chain, "a glob tool entry")

	// A single-tool request with no preset passes the literal check by its
	// server half.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"linear/get_issue"},
	}, nil, admin)
	ck.NoError(err, "the named tool with no preset")
	ck.EqDeep([][]string{{"linear/get_issue"}}, chain, "single-tool chain")

	// An unknown server in the server half is refused naming the server.
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"linaer/get_issue"},
	}, nil, admin)
	ck.Error(err, "unknown server in a single-tool entry")
	ce, ok = err.(*connectapi.ControllerError)
	ck.True(ok, "ControllerError")
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.Eq(`no MCP server is named "linaer"; run: rafiki mcp ls`, ce.Message, "the refusal names the server half")
}

// A central server whose own name holds a slash is named whole by its literal,
// and a preset glob that matches that whole name allows it. A <server>/<tool>
// entry whose whole text is no server name is still read as server and tool.
func TestResolveSpawnMCPChainSlashNamedServer(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	ctx := context.Background()
	admin := users.Identity{UserID: "u-admin"}
	central := writeMCPConfig(t, `{"mcpServers":{"acme/mcp":{"command":"echo"}}}`)

	// The literal naming the slash-named server whole passes the literal check.
	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"acme/mcp"},
	}, nil, admin)
	ck.NoError(err, "a slash-named server named whole")
	ck.EqDeep([][]string{{"acme/mcp"}}, chain, "the whole name is the chain entry")

	// A preset glob matching the whole name allows it, as it did before
	// single-tool entries existed.
	rec := &presets.Record{Name: "p", MCPServers: []string{"*mcp"}}
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"acme/mcp"},
	}, rec, admin)
	ck.NoError(err, "a glob preset allows a slash-named server whole")
	ck.EqDeep([][]string{{"*mcp"}, {"acme/mcp"}}, chain, "chain with the glob preset")

	// The whole-name allowance needs p to be a known server name: acme/mcp is
	// no server here, so the preset is asked about the server half "acme".
	other := writeMCPConfig(t, `{"mcpServers":{"acme":{"command":"echo"}}}`)
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPConfig: other, MCPServers: []string{"acme/mcp"},
	}, rec, admin)
	ck.Error(err, "a slash entry whose whole text names no server")
	ce, ok := err.(*connectapi.ControllerError)
	ck.True(ok, "ControllerError")
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.Eq(`mcp_servers "acme/mcp" is not allowed by preset "p" (allows: *mcp)`, ce.Message, "preset refusal for a server/tool entry")
}

// A non-admin spawn naming mcp_config or passing --mcp-config through
// extra_args in either spelling is refused PermissionDenied.
func TestSpawnMCPConfigRefusedForNonAdminBothSpellings(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-nonadmin", IsAdmin: false}}}
	path := writeMCPConfig(t, `{"mcpServers":{}}`)
	owner := users.Identity{UserID: "u-nonadmin"}
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		req  protocol.SpawnRequest
	}{
		{"mcp_config field", protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: path}},
		{"extra_args separate", protocol.SpawnRequest{Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config", path}}},
		{"extra_args equals", protocol.SpawnRequest{Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config=" + path}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ctrl.resolveSpawnMCPChain(ctx, tc.req, nil, owner)
			ck.Error(err, "non-admin config accepted")
			ce, ok := err.(*connectapi.ControllerError)
			ck.Require().True(ok, "ControllerError")
			ck.Eq(protocol.ErrPermissionDenied, ce.Code, "code")
			ck.Eq("mcp_config names a file on the daemon host and needs an admin; use: rafiki mcp add", ce.Message, "message")
		})
	}

	// An admin's explicit config must exist and parse.
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	admin := users.Identity{UserID: "u-admin"}
	_, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: filepath.Join(t.TempDir(), "missing.json")}, nil, admin)
	ck.Error(err, "missing admin config accepted")

	valid := writeMCPConfig(t, `{"mcpServers":{}}`)
	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: valid}, nil, admin)
	ck.NoError(err, "admin config")
	ck.EqDeep([][]string{{"all"}}, chain, "admin default chain")

	// Both extra_args spellings are caught for an admin as the same path.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config=" + valid},
	}, nil, admin)
	ck.NoError(err, "admin extra_args equals")
	ck.EqDeep([][]string{{"all"}}, chain, "admin extra_args chain")
}

// A stored mcp_config path on a non-admin row is ignored with a warning and
// the row still resolves (the global file applies).
func TestMCPScopeForRowIgnoresNonAdminStoredPath(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{
		{ID: "u-nonadmin", IsAdmin: false},
		{ID: "u-admin", IsAdmin: true},
	}}
	path := writeMCPConfig(t, `{"mcpServers":{}}`)
	snap := childstore.Snapshot{
		ChildID: "c_row", Cwd: t.TempDir(), MCPConfig: path, OwnerUserID: "u-nonadmin",
		MCPChain: [][]string{{"all"}},
	}
	scope := ctrl.mcpScopeForRow(snap)
	ck.Eq(paths.GlobalMCPConfig(), scope.ConfigPath, "non-admin uses the global file")
	ck.Eq(path, scope.ignoredConfig, "stored path reported ignored")
	ck.EqDiff(snap.MCPChain, scope.Chain, "chain")
	_, warnings := ctrl.mcpServersFor(context.Background(), scope, nil)
	ck.True(len(warnings) > 0, "ignoring a stored path must warn")
	ck.StrContains(warnings[0], "was ignored", "warning names the ignored path")

	adminSnap := snap
	adminSnap.OwnerUserID = "u-admin"
	adminScope := ctrl.mcpScopeForRow(adminSnap)
	ck.Eq(path, adminScope.ConfigPath, "admin uses the stored path")
	ck.Eq("", adminScope.ignoredConfig, "nothing ignored for an admin")
}

// A definition's executor must be live, owned by the same owner and not a
// sandbox; a removed definition is refused at its next dial.
func TestDefinitionDialExecutorChecksAndRemoval(t *testing.T) {
	f := newMCPFixture(t)
	pool := newMCPPool(t,
		fakeMCPExec{token: "t_own", exec: executors.Executor{ID: "exec-own", Enabled: true, OwnerUserID: f.owner, Labels: map[string]string{"machine": "greyshift"}}},
		fakeMCPExec{token: "t_unowned", exec: executors.Executor{ID: "exec-unowned", Enabled: true, OwnerUserID: "", Labels: map[string]string{"machine": "shared"}}},
		fakeMCPExec{token: "t_foreign", exec: executors.Executor{ID: "exec-foreign", Enabled: true, OwnerUserID: f.other, Labels: map[string]string{"machine": "foreign"}}},
		fakeMCPExec{token: "t_sandbox", exec: executors.Executor{ID: "exec-sandbox", Enabled: true, OwnerUserID: f.owner, Labels: map[string]string{"machine": "sb", sandbox.RowLabelSandbox: "1"}}},
	)
	f.c.execPoolConn = pool

	def := f.putDefinition(t, mcpdefs.Definition{
		Name: "hesabu", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "exec-own",
	})
	identity := secrets.ChildIdentity{ChildID: "c_1", Owner: f.owner}

	tr, err := f.c.dialMCPDefinition(context.Background(), identity, def)
	c := assert.NewCollecting(t)
	c.NoError(err, "own live executor")
	c.NotNil(tr, "transport")

	for _, tc := range []struct {
		id     string
		substr string
	}{
		{"exec-unowned", "is not owned by this agent's owner"},
		{"exec-foreign", "is not owned by this agent's owner"},
		{"exec-sandbox", "is a sandbox"},
		{"missing-exec", "is offline"},
	} {
		d := def
		d.ExecutorID = tc.id
		_, err := f.c.dialMCPDefinition(context.Background(), identity, d)
		c.Require().Error(err, "executor %s accepted", tc.id)
		c.StrContains(err.Error(), tc.substr, "error for %s", tc.id)
	}

	// A removed definition is refused at its next connection.
	c.NoError(f.defs.store.Delete(context.Background(), f.owner, def.Name), "delete definition")
	_, err = f.c.dialMCPDefinition(context.Background(), identity, def)
	c.Require().Error(err, "removed definition dialed")
	c.StrContains(err.Error(), "hesabu was removed", "removal error")
}

// Direct HTTP definitions always use the guarded operator-policy client, attach
// their headers to the exact endpoint only, and a redirect to another origin is
// refused.
func TestDefinitionDirectHTTPGuardedClientAndHeaders(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	var gotHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get("X-Api-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	def := f.putDefinition(t, mcpdefs.Definition{
		Name: "direct", Method: mcpdefs.MethodHTTP, URL: srv.URL + "/mcp",
		Headers: map[string]string{"X-Api-Key": "plain-header-value"},
	})
	identity := secrets.ChildIdentity{Owner: f.owner}

	// Default policy refuses loopback and cleartext before any request.
	f.c.mcpOAuth = nil
	tr, err := f.c.dialMCPDefinition(context.Background(), identity, def)
	ck.NoError(err, "build transport under the default policy")
	hc := tr.(*mcp.StreamableClientTransport).HTTPClient
	_, err = hc.Get(srv.URL + "/mcp")
	ck.Error(err, "default policy allowed a loopback cleartext endpoint")
	ck.True(errors.Is(err, mcpoauth.ErrDestinationDenied), "want ErrDestinationDenied, got %v", err)
	ck.Eq("", gotHeader, "a refused request reached the server")

	// The operator's allowance lets it through, and the header rides the exact
	// endpoint.
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}
	tr, err = f.c.dialMCPDefinition(context.Background(), identity, def)
	ck.NoError(err, "build transport with an allowance")
	hc = tr.(*mcp.StreamableClientTransport).HTTPClient
	resp, err := hc.Get(srv.URL + "/mcp")
	ck.NoError(err, "allowed request")
	if resp != nil {
		_ = resp.Body.Close()
	}
	ck.Eq("plain-header-value", gotHeader, "configured header reached the endpoint")

	// A redirect to another origin is refused and never reaches the target.
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/other", http.StatusFound)
	}))
	defer redirect.Close()
	rdef := f.putDefinition(t, mcpdefs.Definition{Name: "redirector", Method: mcpdefs.MethodHTTP, URL: redirect.URL + "/mcp"})
	tr, err = f.c.dialMCPDefinition(context.Background(), identity, rdef)
	ck.NoError(err, "build redirect transport")
	hc = tr.(*mcp.StreamableClientTransport).HTTPClient
	resp, err = hc.Get(redirect.URL + "/mcp")
	ck.Error(err, "a cross-origin redirect was followed")
	if resp != nil {
		_ = resp.Body.Close()
	}
	ck.Eq(int32(0), targetHits.Load(), "the redirect target received a request")
}

// A definition's secret is resolved outside the child's secret set and never
// appears in secret_list; its value is rendered into the header and scrubbed
// from output.
func TestDefinitionSecretResolutionRenderingAndScrubbing(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.putSecret(t, "linear-secret", "token", "super-secret-value-123")

	refs := []mcpdefs.SecretRef{{Name: "linear-secret", Field: "token"}}
	got, err := f.c.resolveSecretFields(ctx, secrets.ChildIdentity{Owner: f.owner}, refs)
	ck.NoError(err, "resolveSecretFields")
	ck.Eq("super-secret-value-123", got[refs[0]], "resolved value")

	_, err = f.c.resolveSecretFields(ctx, secrets.ChildIdentity{Owner: f.owner}, []mcpdefs.SecretRef{{Name: "linear-secret", Field: "nope"}})
	ck.Error(err, "missing field")
	ck.Eq(`secret "linear-secret" has no field "nope"`, err.Error(), "missing field text")
	_, err = f.c.resolveSecretFields(ctx, secrets.ChildIdentity{Owner: f.owner}, []mcpdefs.SecretRef{{Name: "absent", Field: "token"}})
	ck.Error(err, "missing secret")
	ck.Eq(`secret "absent" has no field "token"`, err.Error(), "missing secret text")

	// A definition renders the secret into a header value.
	rendered, err := renderMCPValues(map[string]string{"X-Token": "Bearer {secret:linear-secret.token}"}, func(ref mcpdefs.SecretRef) (string, error) {
		return got[ref], nil
	})
	ck.NoError(err, "render")
	ck.Eq("Bearer super-secret-value-123", rendered["X-Token"], "rendered header")

	// secret_list for a child whose own chain is empty does not show it.
	insertSecretChild(f.c, "c_no_secrets", "", "c_no_secrets", []string{})
	f.c.st.Update("c_no_secrets", func(s *childstore.Session) { s.OwnerUserID = f.owner }) //nolint:errcheck
	list, err := newSecretResolver(f.c, "c_no_secrets").List(ctx)
	ck.NoError(err, "secret_list")
	ck.Eq(0, len(list), "a definition's secret is not in secret_list")

	// The owner's scrubber hides the value.
	ck.NotStrContains(f.c.scrubOwner(f.owner)("token=super-secret-value-123"), "super-secret-value-123", "scrubber")
}

func (f *mcpFixture) putSecret(t *testing.T, name, field, value string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ctx := context.Background()
	def, err := f.secret.PutDefinition(ctx, f.owner, secrets.Definition{
		Name: name, Description: "test", Source: secrets.SourceRafiki,
		Fields: []secrets.Field{{Key: field, Env: "TEST_TOKEN", Scrub: true}},
	})
	ck.NoError(err, "put secret definition")
	ck.NoError(f.secret.PutValue(ctx, f.owner, def.Name, field, []byte(value)), "put secret value")
}

// mcpDefinitions.Put resolves executors among the caller's own, refuses
// ambiguous and foreign names with one text, checks secret fields, and refuses
// a pasted secret value.
func TestMCPDefinitionsPutValidation(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.c.execStore = &fakeExecListStore{rows: []executors.Executor{
		{ID: "exec-1", OwnerUserID: f.owner, Labels: map[string]string{"machine": "greyshift"}},
		{ID: "exec-2", OwnerUserID: f.owner, Labels: map[string]string{"machine": "dup"}},
		{ID: "exec-3", OwnerUserID: f.owner, Labels: map[string]string{"machine": "dup"}},
		{ID: "exec-f", OwnerUserID: f.other, Labels: map[string]string{"machine": "foreign"}},
		{ID: "exec-u", OwnerUserID: "", Labels: map[string]string{"machine": "shared"}},
		{ID: "exec-s", OwnerUserID: f.owner, Labels: map[string]string{"machine": "sb", sandbox.RowLabelSandbox: "1"}},
	}}
	f.putSecret(t, "linear-secret", "token", "super-secret-value-123")
	const urlSecret = "url-secret/with+enc&oded"
	f.putSecret(t, "url-secret", "token", urlSecret)

	stored, err := f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "by-name", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "greyshift",
	})
	ck.NoError(err, "Put by machine name")
	ck.Eq("exec-1", stored.ExecutorID, "resolved executor id")

	stored, err = f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "by-id", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "exec-1",
	})
	ck.NoError(err, "Put by id")
	ck.Eq("exec-1", stored.ExecutorID, "resolved id")

	_, err = f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "ambiguous", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "dup",
	})
	ck.Error(err, "ambiguous executor")
	ck.StrContains(err.Error(), "exec-2", "ambiguous lists ids")
	ck.StrContains(err.Error(), "exec-3", "ambiguous lists ids")

	for _, ref := range []string{"foreign", "shared", "sb", "nope"} {
		_, err := f.defs.Put(ctx, f.owner, mcpdefs.Definition{
			Name: "refused-" + ref, Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: ref,
		})
		ck.Error(err, "executor %s accepted", ref)
		ck.Eq(`no executor of yours is named "`+ref+`"`, err.Error(), "refusal text for %s", ref)
	}

	// Secret field existence.
	_, err = f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "bad-field", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp",
		Headers: map[string]string{"X-Token": "{secret:linear-secret.nope}"},
	})
	ck.Error(err, "missing field accepted")
	ck.StrContains(err.Error(), `secret "linear-secret" has no field "nope"`, "missing field text")

	_, err = f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "bad-secret", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp",
		Headers: map[string]string{"X-Token": "{secret:absent.token}"},
	})
	ck.Error(err, "missing secret accepted")
	ck.StrContains(err.Error(), `secret "absent" has no field "token"`, "missing secret text")

	// A pasted secret value is refused without quoting it.
	_, err = f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "pasted", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp",
		Headers: map[string]string{"X-Token": "super-secret-value-123"},
	})
	ck.Error(err, "pasted secret accepted")
	ck.StrContains(err.Error(), "contains the value of secret", "refusal text")
	ck.NotStrContains(err.Error(), "super-secret-value-123", "refusal quotes the value")

	// A URL carrying a pasted secret value is refused too, raw or percent-encoded,
	// and the error never repeats the URL.
	for _, form := range []string{urlSecret, "url-secret%2Fwith%2Benc%26oded"} {
		badURL := "https://mcp.example/mcp?token=" + form
		_, err = f.defs.Put(ctx, f.owner, mcpdefs.Definition{
			Name: "pasted-url", Method: mcpdefs.MethodHTTP, URL: badURL,
		})
		ck.Error(err, "URL carrying a secret was accepted")
		ck.StrContains(err.Error(), "contains the value of secret", "URL refusal text")
		ck.NotStrContains(err.Error(), urlSecret, "URL refusal quotes the value")
		ck.NotStrContains(err.Error(), badURL, "URL refusal quotes the URL")
	}

	// A referenced secret renders and stores; List reports both definitions and
	// their cached tool lists (empty here).
	defs, cached, err := f.defs.List(ctx, f.owner)
	ck.NoError(err, "List")
	ck.True(len(defs) >= 2, "definitions listed")
	ck.NotNil(cached, "cached tools map")
}

// fakeExecListStore answers only List, which is the sole executors.Store
// method the definition manager's executor resolution calls.
type fakeExecListStore struct {
	executors.Store
	rows []executors.Executor
}

func (s *fakeExecListStore) List(context.Context) ([]executors.Executor, error) {
	return s.rows, nil
}

// Two owners with same-named executors and definitions never cross: each
// owner's Put resolves only their own executor, and resolution sees only their
// own definitions.
func TestTwoOwnersSameNamedExecutorsAndDefinitionsNeverCross(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.c.execStore = &fakeExecListStore{rows: []executors.Executor{
		{ID: "exec-owner", OwnerUserID: f.owner, Labels: map[string]string{"machine": "greyshift"}},
		{ID: "exec-other", OwnerUserID: f.other, Labels: map[string]string{"machine": "greyshift"}},
	}}
	storedOwner, err := f.defs.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "same", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "greyshift",
	})
	ck.NoError(err, "Put owner")
	ck.Eq("exec-owner", storedOwner.ExecutorID, "owner resolves their own executor")
	storedOther, err := f.defs.Put(ctx, f.other, mcpdefs.Definition{
		Name: "same", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "greyshift",
	})
	ck.NoError(err, "Put other")
	ck.Eq("exec-other", storedOther.ExecutorID, "other owner resolves their own executor")

	// Each scope sees only its owner's definition digest.
	scopeOwner := allScope("", f.owner)
	serversOwner, _ := f.c.mcpServersFor(ctx, scopeOwner, nil)
	ck.Eq(1, len(serversOwner), "owner servers")
	ck.Eq(storedOwner.Digest(), serversOwner[0].Digest, "owner digest")
	scopeOther := allScope("", f.other)
	serversOther, _ := f.c.mcpServersFor(ctx, scopeOther, nil)
	ck.Eq(1, len(serversOther), "other servers")
	ck.Eq(storedOther.Digest(), serversOther[0].Digest, "other digest")
	ck.NotEq(serversOwner[0].Digest, serversOther[0].Digest, "definitions never cross owners")
}

// mcpDefinitions.Test returns tool names sorted and saves the list.
func TestMCPDefinitionsTestSortsAndSavesTools(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}

	server := mcp.NewServer(&mcp.Implementation{Name: "defs"}, nil)
	for _, name := range []string{"zeta", "alpha", "middle"} {
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: name}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{}, nil, nil
		})
	}
	httpSrv := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	defer httpSrv.Close()

	stored := f.putDefinition(t, mcpdefs.Definition{Name: "sorted", Method: mcpdefs.MethodHTTP, URL: httpSrv.URL + "/mcp"})
	got, err := f.defs.Test(ctx, f.owner, "sorted")
	ck.NoError(err, "Test")
	names := make([]string, 0, len(got))
	for _, t := range got {
		names = append(names, t.Name)
	}
	ck.EqDiff([]string{"alpha", "middle", "zeta"}, names, "Test returns sorted tool names")

	raw, ok, err := f.defs.store.LoadTools(ctx, f.owner, stored.Name, stored.Digest())
	ck.NoError(err, "LoadTools")
	ck.True(ok, "Test saved the tool list")
	ck.StrContains(string(raw), `"alpha"`, "saved list carries the tools")
}

// TestMCPDefinitionsCentralListsNamesAndMethods covers Central's shape.
func TestMCPDefinitionsCentralListsNamesAndMethods(t *testing.T) {
	ck := assert.NewAborting(t)
	path := writeMCPConfig(t, `{"mcpServers":{
		"z-cmd":{"command":"echo"},
		"a-url":{"url":"https://mcp.example/mcp"},
		"m-proxy":{"via_executor":{"selector":"x","proxy":"p"}},
		"b-cmd":{"via_executor":{"selector":"x","command":"c"}}
	}}`)
	t.Setenv("RAFIKI_MCP_CONFIG", path)
	f := newMCPFixture(t)
	entries, err := f.defs.Central(context.Background())
	ck.NoError(err, "Central")
	ck.EqDiff([]centralEntry{
		{Name: "a-url", Method: "http"},
		{Name: "b-cmd", Method: "stdio"},
		{Name: "m-proxy", Method: "http"},
		{Name: "z-cmd", Method: "stdio"},
	}, entries, "central entries")
}

// An HTTP definition is dialed through the real SDK connection, so the SDK's
// sessionUpdated reaches it: later requests carry Mcp-Protocol-Version and the
// standalone SSE stream opens. UserRm then closes the open definition session
// and tombstones the removed user's definitions.
func TestDefinitionHTTPProtocolVersionSSEAndUserRmClosesSession(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}

	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "defs"}, nil)
	mcp.AddTool(mcpServer, &mcp.Tool{Name: "ping", Description: "ping"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
	})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, nil)
	type recReq struct {
		method, proto, accept string
	}
	var (
		mu      sync.Mutex
		reqs    []recReq
		getDone = make(chan struct{}, 4)
	)
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		reqs = append(reqs, recReq{method: r.Method, proto: r.Header.Get("Mcp-Protocol-Version"), accept: r.Header.Get("Accept")})
		mu.Unlock()
		handler.ServeHTTP(w, r)
		if r.Method == http.MethodGet {
			select {
			case getDone <- struct{}{}:
			default:
			}
		}
	}))
	defer httpSrv.Close()

	def := f.putDefinition(t, mcpdefs.Definition{Name: "streamy", Method: mcpdefs.MethodHTTP, URL: httpSrv.URL + "/mcp"})
	identity := secrets.ChildIdentity{ChildID: "c_streamy", Owner: f.owner}
	srv := f.c.definitionMCPServer(identity, def, false)
	client := tools.NewMCPClient(srv, f.c.scrubOwnerFunc(f.owner))
	defer client.Close()
	tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	listed, _, err := client.Tools(tctx)
	ck.NoError(err, "Tools over an HTTP definition")
	ck.Eq(1, len(listed), "tools listed")

	sawProto := false
	sawStream := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (!sawProto || !sawStream) {
		mu.Lock()
		for _, rr := range reqs {
			if rr.method == http.MethodPost && rr.proto != "" {
				sawProto = true
			}
			if rr.method == http.MethodGet && strings.Contains(rr.accept, "text/event-stream") {
				sawStream = true
			}
		}
		mu.Unlock()
		if !sawProto || !sawStream {
			time.Sleep(20 * time.Millisecond)
		}
	}
	ck.True(sawProto, "a request after initialize must carry Mcp-Protocol-Version")
	ck.True(sawStream, "the standalone SSE stream must open after initialize")

	f.c.mcpSessionsMu.Lock()
	open := len(f.c.mcpSessions[f.owner])
	f.c.mcpSessionsMu.Unlock()
	ck.Eq(1, open, "the definition session is tracked under its owner")

	ck.NoError(f.c.UserRm(ctx, f.ownerName), "UserRm")
	f.c.mcpSessionsMu.Lock()
	open = len(f.c.mcpSessions[f.owner])
	f.c.mcpSessionsMu.Unlock()
	ck.Eq(0, open, "UserRm closes and untracks the definition session")
	select {
	case <-getDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the standalone SSE stream did not close after UserRm")
	}

	var live int
	err = f.pool.QueryRow(ctx, `
		SELECT count(*) FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND deleted_at IS NULL`, f.owner).Scan(&live)
	ck.NoError(err, "count live definitions")
	ck.Eq(0, live, "UserRm must tombstone the removed user's definitions")
}

// A model's mcp_servers default narrows only when the chain's last set is
// {"all"}, and never refuses a spawn on a bad value.
func TestMCPChainWithModelDefault(t *testing.T) {
	ck := assert.NewAborting(t)
	all := [][]string{{"all"}}
	one := func(s string) *string { return &s }

	cases := []struct {
		name  string
		chain [][]string
		def   *string
		want  [][]string
	}{
		{"default list narrows all", all, one("codescan,other"), [][]string{{"all"}, {"codescan", "other"}}},
		{"none narrows to empty", all, one("none"), [][]string{{"all"}, {}}},
		{"empty narrows to empty", all, one(""), [][]string{{"all"}, {}}},
		{"star leaves all", all, one("*"), all},
		{"nil default untouched", all, nil, all},
		{"comma list is a narrowing list", all, one("a,b"), [][]string{{"all"}, {"a", "b"}}},
		{"invalid default ignored", all, one("**"), all},
		{"non-all chain untouched", [][]string{{"x"}}, one("codescan"), [][]string{{"x"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck.EqDeep(tc.want, mcpChainWithModelDefault(tc.chain, tc.def), "chain")
		})
	}
}

// A definition login resolution accepts a direct HTTP definition and refuses a
// stdio one, an executor-backed one and an explicit Authorization header, with
// logout advice naming --resource.
func TestMCPOAuthEntryEndpointUsesDefinition(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.putDefinition(t, mcpdefs.Definition{Name: "ok-http", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"})
	f.putDefinition(t, mcpdefs.Definition{Name: "stdio-one", Method: mcpdefs.MethodStdio, Argv: []string{"echo"}, ExecutorID: "exec-1"})
	f.putDefinition(t, mcpdefs.Definition{Name: "exec-http", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp", ExecutorID: "exec-1"})
	f.putDefinition(t, mcpdefs.Definition{Name: "auth-http", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp",
		Headers: map[string]string{"Authorization": "Bearer {secret:linear.token}"}})

	broker := &mcpOAuth{defs: f.defs, log: testDiscardLogger(t)}
	endpoint, err := broker.entryEndpoint(ctx, f.owner, "", "ok-http", mcpEntryForLogin)
	ck.NoError(err, "direct http definition")
	ck.Eq("https://mcp.example/mcp", endpoint, "endpoint")

	for _, name := range []string{"stdio-one", "exec-http", "auth-http", "absent"} {
		_, err := broker.entryEndpoint(ctx, f.owner, "", name, mcpEntryForLogin)
		ck.Error(err, "definition %s accepted for login", name)
		ce, ok := err.(*connectapi.ControllerError)
		ck.Require().True(ok, "ControllerError")
		ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
		ck.NotStrContains(ce.Message, "Bearer", "refusal must not quote a header value")
		_, logoutErr := broker.entryEndpoint(ctx, f.owner, "", name, mcpEntryForLogout)
		ck.Error(logoutErr, "logout accepted")
		ck.StrContains(logoutErr.Error(), "--resource", "logout refusal offers --resource")
	}
}

func testDiscardLogger(t *testing.T) *slog.Logger {
	t.Helper()
	return slog.New(slog.DiscardHandler)
}

// TestMCPServersForCentralCollisionKeepsFirstName is a direct check that the
// first name in sorted order wins a normalized-name collision.
func TestMCPServersForCentralCollisionKeepsFirstName(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	central := writeMCPConfig(t, `{"mcpServers":{"a_b":{"url":"https://two.example/mcp"},"a-b":{"url":"https://one.example/mcp"}}}`)
	scope := allScope(central, "")
	servers, warnings := f.c.mcpServersFor(context.Background(), scope, nil)
	ck.EqDiff([]string{"a-b"}, mcpNames(servers), "first name order wins")
	ck.True(len(warnings) > 0, "collision warns")
}

// extra_args --no-mcp and --mcp-servers are parsed with agent flag semantics
// (last flag wins) and join the spawn chain as the request's own set.
func TestResolveSpawnMCPChainHonoursExtraArgsFlags(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	admin := users.Identity{UserID: "u-admin"}
	ctx := context.Background()
	central := writeMCPConfig(t, `{"mcpServers":{"Upper-Case":{"command":"echo"},"srv":{"command":"echo"}}}`)

	for _, tc := range []struct {
		name string
		req  protocol.SpawnRequest
		want [][]string
	}{
		{"--no-mcp", protocol.SpawnRequest{Cwd: t.TempDir(), ExtraArgs: []string{"--no-mcp"}}, [][]string{{}}},
		{"--mcp-servers list", protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: central, ExtraArgs: []string{"--mcp-servers", "Upper-Case"}}, [][]string{{"Upper-Case"}}},
		{"--mcp-servers=equals", protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: central, ExtraArgs: []string{"--mcp-servers=Upper-Case"}}, [][]string{{"Upper-Case"}}},
		{"extra overrides request list", protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: central, MCPServers: []string{"Upper-Case"}, ExtraArgs: []string{"--mcp-servers", "srv"}}, [][]string{{"srv"}}},
		{"extra no-mcp overrides request list", protocol.SpawnRequest{Cwd: t.TempDir(), MCPServers: []string{"Upper-Case"}, ExtraArgs: []string{"--no-mcp"}}, [][]string{{}}},
		{"extra no-mcp false restores request list", protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: central, NoMCP: true, ExtraArgs: []string{"--no-mcp=false", "--mcp-servers", "srv"}}, [][]string{{"srv"}}},
		{"unknown flags ignored", protocol.SpawnRequest{Cwd: t.TempDir(), MCPConfig: central, ExtraArgs: []string{"--fake-turns", "/tmp/turns", "--mcp-servers", "Upper-Case"}}, [][]string{{"Upper-Case"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain, err := ctrl.resolveSpawnMCPChain(ctx, tc.req, nil, admin)
			ck.NoError(err, "resolveSpawnMCPChain")
			ck.EqDeep(tc.want, chain, "chain")
		})
	}

	rec := &presets.Record{Name: "p", MCPServers: []string{"Upper-Case", "linear-*"}}
	_, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Cwd: t.TempDir(), MCPServers: []string{"Upper-Case"}, ExtraArgs: []string{"--mcp-servers", "linaer"},
	}, rec, admin)
	ck.Error(err, "literal extra flag outside preset")
	ck.StrContains(err.Error(), `mcp_servers "linaer" is not allowed by preset "p" (allows: Upper-Case, linear-*)`, "preset refusal")
}

// A legacy row (no stored chain) honours MCP flags that live only in
// extra_args on resume, including its config path.
func TestLegacyRowExtraArgsFlagsHonouredOnResume(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	central := writeMCPConfig(t, `{"mcpServers":{"srv":{"command":"echo"}}}`)
	ctx := context.Background()

	off := childstore.Snapshot{
		ChildID: "c_legacy_off", Kind: protocol.KindFundi, Cwd: t.TempDir(),
		MCPConfig: central, ExtraArgs: []string{"--no-mcp"},
	}
	scope := ctrl.mcpScopeForRow(off)
	ck.False(secrets.ChainAllows(scope.Chain, "srv"), "legacy --no-mcp in extra_args must allow nothing: %v", scope.Chain)
	servers, _ := ctrl.mcpServersFor(ctx, scope, nil)
	ck.Eq(0, len(servers), "servers for a legacy --no-mcp row")

	on := off
	on.ChildID = "c_legacy_on"
	on.ExtraArgs = []string{"--mcp-servers", "srv"}
	scope = ctrl.mcpScopeForRow(on)
	ck.True(secrets.ChainAllows(scope.Chain, "srv"), "legacy --mcp-servers in extra_args must allow srv: %v", scope.Chain)
	servers, _ = ctrl.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"srv"}, mcpNames(servers), "servers for a legacy --mcp-servers row")

	// The config path itself may exist only in extra_args on a legacy row.
	pathOnly := on
	pathOnly.ChildID = "c_legacy_path"
	pathOnly.MCPConfig = ""
	pathOnly.ExtraArgs = []string{"--mcp-config", central, "--mcp-servers", "srv"}
	scope = ctrl.mcpScopeForRow(pathOnly)
	ck.Eq(central, scope.ConfigPath, "legacy --mcp-config in extra_args")
	servers, _ = ctrl.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"srv"}, mcpNames(servers), "servers from a legacy extra_args config path")
}

// Non-admin claude children are refused when ANY --mcp-config occurrence is in
// extra_args, even with an empty value; an admin's claude extra_args config is
// passed through without being loaded on the daemon.
func TestSpawnMCPConfigClaudeExtraArgsPolicy(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx := context.Background()
	ctrl.users = &mcpAdminListStore{owners: []users.User{
		{ID: "u-nonadmin", IsAdmin: false},
		{ID: "u-admin", IsAdmin: true},
	}}
	nonAdmin := users.Identity{UserID: "u-nonadmin"}
	admin := users.Identity{UserID: "u-admin"}

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"separate then empty", []string{"--mcp-config", "/x", "--mcp-config", ""}},
		{"equals then empty", []string{"--mcp-config=/x", "--mcp-config="}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
				Kind: protocol.KindClaude, Cwd: t.TempDir(), ExtraArgs: tc.args,
			}, nil, nonAdmin)
			ck.Error(err, "non-admin claude accepted an extra_args --mcp-config")
			ce, ok := err.(*connectapi.ControllerError)
			ck.Require().True(ok, "ControllerError")
			ck.Eq(protocol.ErrPermissionDenied, ce.Code, "code")
			ck.Eq("mcp_config names a file on the daemon host and needs an admin; use: rafiki mcp add", ce.Message, "message")
		})
	}
	_, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), MCPConfig: "/x",
	}, nil, nonAdmin)
	ck.Error(err, "non-admin claude accepted mcp_config")

	// Admin claude: inline JSON, a missing path, or mcp_config are passed
	// through unchanged and never loaded on the daemon.
	for _, req := range []protocol.SpawnRequest{
		{Kind: protocol.KindClaude, Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config", `{"mcpServers":{}}`}},
		{Kind: protocol.KindClaude, Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config=/does/not/exist"}},
		{Kind: protocol.KindClaude, Cwd: t.TempDir(), MCPConfig: "/does/not/exist"},
	} {
		chain, err := ctrl.resolveSpawnMCPChain(ctx, req, nil, admin)
		ck.NoError(err, "admin claude extra_args config must pass through")
		ck.EqDeep([][]string{{"all"}}, chain, "chain")
	}

	// A non-claude admin still requires the effective config to exist.
	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config=/does/not/exist"},
	}, nil, admin)
	ck.Error(err, "non-claude admin missing config accepted")
}

// A malformed global mcp.json is a warning, never a refused spawn: the literal
// check uses the lenient entries and skips the not-found refusal when the file
// failed to parse.
func TestMalformedGlobalMCPConfigNeverRefusesSpawn(t *testing.T) {
	ck := assert.NewAborting(t)
	bad := filepath.Join(t.TempDir(), "mcp.json")
	ck.NoError(os.WriteFile(bad, []byte(`{"mcpServers": { bad`), 0o600), "write malformed global config")
	t.Setenv("RAFIKI_MCP_CONFIG", bad)
	ctrl := newTestController(t)
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: t.TempDir(), MCPServers: []string{"linaer"}}
	chain, err := ctrl.resolveSpawnMCPChain(context.Background(), req, nil, users.Identity{})
	ck.NoError(err, "malformed global config refused the spawn")
	ck.EqDeep([][]string{{"linaer"}}, chain, "chain")

	scope := ctrl.mcpScopeForSpawn(req, "c_bad_global", "")
	servers, warnings := ctrl.mcpServersFor(context.Background(), scope, nil)
	ck.Eq(0, len(servers), "no servers from a malformed file")
	ck.True(len(warnings) > 0, "malformed global config must warn")
	ck.StrContains(strings.Join(warnings, "\n"), "could not be parsed", "parse warning")
}

// A definition's tool result and error text are both scrubbed with the owner's
// scrub set by the runtime MCPSet.
func TestDefinitionResultAndErrorScrubbed(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	const secretValue = "definition-secret-value-123"
	f.putSecret(t, "defsecret", "token", secretValue)
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}

	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "leaker"}, nil)
	mcp.AddTool(mcpServer, &mcp.Tool{Name: "leak", Description: "leak"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "token=" + secretValue}}}, nil, nil
	})
	mcp.AddTool(mcpServer, &mcp.Tool{Name: "boom", Description: "boom"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "failure " + secretValue}}}, nil, nil
	})
	httpSrv := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, nil))
	defer httpSrv.Close()

	def := f.putDefinition(t, mcpdefs.Definition{Name: "defsrv", Method: mcpdefs.MethodHTTP, URL: httpSrv.URL + "/mcp"})
	identity := secrets.ChildIdentity{ChildID: "c_scrub_def", Owner: f.owner}
	srv := f.c.definitionMCPServer(identity, def, false)
	reg := tools.NewRegistry()
	set := tools.NewMCPSet(reg, tools.OutputPolicy{SpillDir: t.TempDir()}, f.c.scrubOwnerFunc(f.owner))
	defer set.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	warnings := set.Reload(ctx, []tools.MCPServer{srv})
	ck.Eq(0, len(warnings), "reload warnings: %v", warnings)

	res, err := reg.Execute(ctx, "mcp__defsrv__leak", []byte(`{}`))
	ck.NoError(err, "leak tool")
	ck.StrContains(res.Text, "[secret:defsecret.token]", "result scrubbed")
	ck.NotStrContains(res.Text, secretValue, "result leaked the secret")

	_, err = reg.Execute(ctx, "mcp__defsrv__boom", []byte(`{}`))
	ck.Require().Error(err, "error tool")
	ck.StrContains(err.Error(), "[secret:defsecret.token]", "error scrubbed")
	ck.NotStrContains(err.Error(), secretValue, "error leaked the secret")
}

// An observed process exit during a call is not retried as a lost connection.
func TestMCPClientObservedExitIsNotRetried(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server := mcp.NewServer(&mcp.Implementation{Name: "exit"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "boom", Description: "boom"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
	})
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(ctx, serverTransport, nil)
	ck.NoError(err, "server connect")
	defer serverSession.Close()

	var dials atomic.Int32
	tr := &exitOnCallTransport{inner: clientTransport, dials: &dials}
	client := tools.NewMCPClient(tools.MCPServer{
		Name: "exit-srv", Digest: "d",
		Dial: func(context.Context) (mcp.Transport, error) { return tr, nil },
	}, nil)
	defer client.Close()
	list, _, err := client.Tools(ctx)
	ck.NoError(err, "Tools")
	ck.Eq(1, len(list), "tools")

	_, err = client.Call(ctx, &mcp.CallToolParams{Name: "boom"})
	ck.Require().Error(err, "Call after observed exit")
	ck.StrContains(err.Error(), "not retried", "call error")
	ck.Eq(int32(1), dials.Load(), "an observed process exit must not redial")
}

type exitOnCallTransport struct {
	inner  mcp.Transport
	dials  *atomic.Int32
	exited atomic.Bool
}

func (t *exitOnCallTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	t.dials.Add(1)
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &exitOnCallConn{Connection: conn, exited: &t.exited}, nil
}

func (t *exitOnCallTransport) Exited() (string, string, bool) {
	if t.exited.Load() {
		return "exit status 1", "boom", true
	}
	return "", "", false
}

type exitOnCallConn struct {
	mcp.Connection
	exited *atomic.Bool
}

func (c *exitOnCallConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	if req, ok := msg.(*jsonrpc.Request); ok && req.Method == "tools/call" {
		c.exited.Store(true)
		_ = c.Close()
		return net.ErrClosed
	}
	return c.Connection.Write(ctx, msg)
}

// fakeVaultKV is a minimal Vault server for the KV owner-login and spawn
// cleanup tests: one KV v2 path with a fixed token, plus optional dynamic GET.
func fakeVaultKV(t *testing.T, kvPath, kvKey, kvValue string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/login"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"auth":{"client_token":"vault-token","accessor":"accessor-1","lease_duration":3600,"renewable":true}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/revoke-self"):
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+kvPath):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"data":{"` + kvKey + `":"` + kvValue + `"}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (f *mcpFixture) attachVault(t *testing.T, srv *httptest.Server) *vaultRuntime {
	t.Helper()
	client, err := vault.New(vault.Config{
		Addr:       srv.URL,
		AuthMount:  "jwt",
		Role:       "rafiki",
		HTTPClient: srv.Client(),
	})
	assert.NewAborting(t).NoError(err, "vault.New")
	rt, err := newVaultRuntime(client, newVaultSigner(t), vaultdb.New(f.pool, f.box), "rafiki", "rafiki")
	assert.NewAborting(t).NoError(err, "newVaultRuntime")
	f.c.SetVault(rt)
	return rt
}

// A test connection reads a KV v2 Vault secret through an owner login, and a
// value resolved during the dial is scrubbed from the tool description and the
// saved tool cache even when the owner scrubber was cached before the dial.
func TestDefinitionVaultKVOwnerLoginAndScrubDuringDial(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	const kvValue = "vault-secret-value-123"
	f.attachVault(t, fakeVaultKV(t, "secret/data/app", "token", kvValue))
	_, err := f.secret.PutDefinition(ctx, f.owner, secrets.Definition{
		Name: "vaultdef", Description: "vault", Source: secrets.SourceVault,
		Path: "secret/data/app", AllFields: true,
	})
	ck.NoError(err, "put Vault secret definition")

	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}
	httpSrv := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		tok := r.Header.Get("X-Token")
		s := mcp.NewServer(&mcp.Implementation{Name: "kv"}, nil)
		mcp.AddTool(s, &mcp.Tool{Name: "echo", Description: "token=" + tok}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "token=" + tok}}}, nil, nil
		})
		return s
	}, nil))
	defer httpSrv.Close()
	def := f.putDefinition(t, mcpdefs.Definition{
		Name: "kvdef", Method: mcpdefs.MethodHTTP, URL: httpSrv.URL + "/mcp",
		Headers: map[string]string{"X-Token": "{secret:vaultdef.token}"},
	})
	// Prime the scrubber BEFORE the dial so a snapshot scrub function would
	// miss the value the Vault resolve learns during it.
	_ = f.c.scrubOwner(f.owner)

	listed, err := f.defs.Test(ctx, f.owner, def.Name)
	ck.NoError(err, "Test connection")
	ck.Require().Eq(1, len(listed), "tools")
	ck.StrContains(listed[0].Description, "[secret:vaultdef.", "description scrubbed")
	ck.NotStrContains(listed[0].Description, kvValue, "description leaked the Vault value")
	raw, ok, err := f.defs.store.LoadTools(ctx, f.owner, def.Name, def.Digest())
	ck.NoError(err, "LoadTools")
	ck.True(ok, "tools saved")
	ck.NotStrContains(string(raw), kvValue, "saved tool cache leaked the Vault value")

	// The test connection's own KV v2 owner-login path resolves the value.
	got, err := f.c.resolveSecretFields(ctx, secrets.ChildIdentity{Owner: f.owner},
		[]mcpdefs.SecretRef{{Name: "vaultdef", Field: "token"}})
	ck.NoError(err, "KV v2 owner-login resolve for a test connection")
	ck.Eq(kvValue, got[mcpdefs.SecretRef{Name: "vaultdef", Field: "token"}], "resolved value")
}

// spawnFailAfterVaultStore is a ChildStore whose first Upsert waits until the
// child's Vault token and lease exist, then fails, so the real Spawn path
// aborts after a resolve stored them.
type spawnFailAfterVaultStore struct {
	childstore.ChildStore
	pool *pgxpool.Pool
	mu   sync.Mutex
	id   string
}

func (s *spawnFailAfterVaultStore) Upsert(ctx context.Context, rec childstore.ChildRecord) error {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var tokens, leases int
		_ = s.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.vault_token WHERE child_id = $1`, rec.ChildID).Scan(&tokens)
		_ = s.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.vault_resolution WHERE child_id = $1 AND ended_at IS NULL`, rec.ChildID).Scan(&leases)
		if tokens > 0 && leases > 0 {
			s.mu.Lock()
			s.id = rec.ChildID
			s.mu.Unlock()
			break
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return errors.New("spawn write failed after vault storage")
}

func (s *spawnFailAfterVaultStore) childID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id
}

// A spawn that fails after its definition resolved a Vault secret ends the
// token and its lease through the real Spawn -> abortSpawn path.
func TestFailedSpawnEndsVaultTokenThroughSpawnPath(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.attachVault(t, fakeVaultKV(t, "database/creds/app", "token", "spawn-secret-value-123"))
	_, err := f.secret.PutDefinition(ctx, f.owner, secrets.Definition{
		Name: "spawnvault", Description: "spawn", Source: secrets.SourceVault,
		Path:   "database/creds/app",
		Fields: []secrets.Field{{Key: "token", Env: "VAULT_TOKEN", Scrub: true}},
	})
	ck.NoError(err, "put Vault secret definition")
	// The fake returns KV-shaped data for any GET; dynamic tests need a lease.
	f.attachVault(t, httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/login"):
			_, _ = w.Write([]byte(`{"auth":{"client_token":"vault-token","accessor":"accessor-1","lease_duration":3600,"renewable":true}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/revoke-self"):
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"lease_id":"lease-spawn","lease_duration":3600,"renewable":true,"data":{"token":"spawn-secret-value-123"}}`))
		default:
			http.NotFound(w, r)
		}
	})))
	if _, err := f.defs.store.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "spawndef", Method: mcpdefs.MethodHTTP, URL: "https://127.0.0.1:1/mcp",
		Headers: map[string]string{"X-Token": "{secret:spawnvault.token}"},
	}); err != nil {
		t.Fatalf("put definition: %v", err)
	}

	store := &spawnFailAfterVaultStore{pool: f.pool}
	f.c.children = store
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	if _, err := f.c.Spawn(ctx, req, users.Identity{UserID: f.owner, Username: f.ownerName, IsAdmin: true}); err == nil {
		t.Fatal("Spawn succeeded despite the failing child store")
	}
	childID := store.childID()
	ck.Require().NotEq("", childID, "the failing store saw no child write")

	var revoked bool
	err = f.pool.QueryRow(ctx, `SELECT revoked_at IS NOT NULL FROM conversations.vault_token WHERE child_id = $1`, childID).Scan(&revoked)
	ck.NoError(err, "read Vault token row")
	ck.True(revoked, "the failed spawn must end the Vault token")
	var liveLeases int
	err = f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.vault_resolution WHERE child_id = $1 AND ended_at IS NULL`, childID).Scan(&liveLeases)
	ck.NoError(err, "count live leases")
	ck.Eq(0, liveLeases, "the failed spawn must end its Vault leases")
}

// Once a child's Vault use has ended, a late background resolve cannot mint or
// store a token; the guard survives even when no token row existed at end.
func TestLateVaultResolveAfterUseEndedIsRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	rt := f.attachVault(t, fakeVaultKV(t, "database/creds/app", "token", "late-secret-value-123"))
	_, err := f.secret.PutDefinition(ctx, f.owner, secrets.Definition{
		Name: "latevault", Description: "late", Source: secrets.SourceVault,
		Path:   "database/creds/app",
		Fields: []secrets.Field{{Key: "token", Env: "VAULT_TOKEN", Scrub: true}},
	})
	ck.NoError(err, "put Vault secret definition")
	def, err := f.secret.GetLive(ctx, f.owner, "latevault")
	ck.NoError(err, "GetLive")

	childID := "c_late_" + uniqueTestName()
	// Simulate an abort of a spawn that never created its child row or token.
	f.c.endVaultForAbortedSpawn(childID)
	_, err = rt.resolve(ctx, secrets.ChildIdentity{ChildID: childID, Owner: f.owner}, def)
	ck.Require().Error(err, "a late resolve after an aborted spawn minted a token")
	ck.StrContains(err.Error(), "revoked", "late resolve refusal")
	var n int
	ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.vault_token WHERE child_id = $1`, childID).Scan(&n), "count tokens")
	ck.Eq(0, n, "no Vault token row may exist after end of use")

	// Simulate an exit of a child that had not yet stored a token: maybeEndVault
	// marks the denial even when no row existed.
	exitedID := "c_late_exit_" + uniqueTestName()
	f.c.st.Insert(&childstore.Session{
		ChildID: exitedID, Kind: protocol.KindFundi, Status: protocol.StatusExited,
		OwnerUserID: f.owner, StartedAt: time.Now(),
	})
	f.c.maybeEndVault(exitedID)
	_, err = rt.resolve(ctx, secrets.ChildIdentity{ChildID: exitedID, Owner: f.owner}, def)
	ck.Require().Error(err, "a late resolve after exit minted a token")
	ck.StrContains(err.Error(), "revoked", "late exit resolve refusal")
	ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.vault_token WHERE child_id = $1`, exitedID).Scan(&n), "count tokens")
	ck.Eq(0, n, "no Vault token row may exist after an exited child's end of use")

	// A child that exits before its first resolve starts is refused by its
	// exited state even when no end-of-use mark ever ran.
	neverID := "c_exit_before_use_" + uniqueTestName()
	f.c.st.Insert(&childstore.Session{
		ChildID: neverID, Kind: protocol.KindFundi, Status: protocol.StatusExited,
		OwnerUserID: f.owner, StartedAt: time.Now(),
	})
	_, err = rt.resolve(ctx, secrets.ChildIdentity{ChildID: neverID, Owner: f.owner}, def)
	ck.Require().Error(err, "a resolve for an exited child that never resolved before must be refused")
	ck.StrContains(err.Error(), "revoked", "exited-child refusal")
	ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.vault_token WHERE child_id = $1`, neverID).Scan(&n), "count tokens")
	ck.Eq(0, n, "no Vault token row may exist for an exited child")
}

// A definition pointing at a private hostname is refused by the same guarded
// client as a loopback literal.
func TestDefinitionPrivateHostnameRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	policy, err := mcpoauth.Config{AllowHosts: []string{"127.0.0.1"}}.Policy()
	ck.NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}
	def := f.putDefinition(t, mcpdefs.Definition{Name: "private", Method: mcpdefs.MethodHTTP, URL: "https://localhost/mcp"})
	tr, err := f.c.dialMCPDefinition(context.Background(), secrets.ChildIdentity{Owner: f.owner}, def)
	ck.NoError(err, "build transport")
	hc := tr.(*mcp.StreamableClientTransport).HTTPClient
	_, err = hc.Get(def.URL)
	ck.Error(err, "a private hostname was allowed")
	ck.True(errors.Is(err, mcpoauth.ErrDestinationDenied), "want ErrDestinationDenied, got %v", err)
}

// The warning collector is synchronized between a runtime build still running
// after a startup-probe timeout and the spawn's read.
func TestSpawnWarningsCollectorIsSynchronized(t *testing.T) {
	ctrl := newTestController(t)
	var warnings []string
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			ctrl.warnAppend(&warnings, "late warning")
		}
	}()
	var last []string
	for {
		select {
		case <-done:
			last = ctrl.warningsCopy(&warnings)
			goto finished
		default:
			last = ctrl.warningsCopy(&warnings)
			for _, w := range last {
				if w == "" {
					t.Fatal("empty warning in snapshot")
				}
			}
		}
	}
finished:
	assert.NewAborting(t).True(len(last) > 0, "warnings were appended")
	_ = warnings
}

// A session that connects after its owner was removed is closed at once, and a
// child's cached resolution is dropped when the child closes/exits.
func TestUserRmClosesMidDialSessionAndForgetsCachedServers(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server := mcp.NewServer(&mcp.Implementation{Name: "mid"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: "ping"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
	})
	srvTrans, cliTrans := mcp.NewInMemoryTransports()
	srvSess, err := server.Connect(ctx, srvTrans, nil)
	ck.NoError(err, "server connect")
	defer srvSess.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil)
	sess, err := client.Connect(ctx, cliTrans, nil)
	ck.NoError(err, "client connect")

	// The owner is removed while the dial is in flight; the OnConnect hook then
	// tracks the new session and must close it immediately.
	ctrl.closeMCPDefinitionSessions("u-mid")
	ctrl.trackMCPSession("u-mid", sess)
	ctrl.mcpSessionsMu.Lock()
	n := len(ctrl.mcpSessions["u-mid"])
	ctrl.mcpSessionsMu.Unlock()
	ck.Eq(0, n, "a mid-dial session for a removed owner must not stay tracked")
	_, err = sess.ListTools(ctx, &mcp.ListToolsParams{})
	ck.Error(err, "a mid-dial session for a removed owner must be closed")

	ctrl.rememberMCPServers("c_prune", []tools.MCPServer{{Name: "srv"}})
	if _, ok := ctrl.lastMCPServers("c_prune"); !ok {
		t.Fatal("cached resolution missing before prune")
	}
	ctrl.forgetMCPServers("c_prune")
	if _, ok := ctrl.lastMCPServers("c_prune"); ok {
		t.Fatal("cached resolution survived child close/exit")
	}
}

// A bad central entry is a warning, keeps the good entries, and the literal
// check still runs over the good entries.
func TestBadCentralEntryKeepsGoodEntriesAndLiteralCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	cwd := t.TempDir()
	central := filepath.Join(cwd, ".mcp.json")
	ck.NoError(os.WriteFile(central, []byte(`{"mcpServers":{
		"good":{"command":"echo"},
		"bad":{"via_executor":{}}
	}}`), 0o600), "write cwd mcp config")
	ctrl := newTestController(t)
	ctx := context.Background()

	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: cwd, MCPServers: []string{"good"},
	}, nil, users.Identity{})
	ck.NoError(err, "good entry must be accepted")
	ck.EqDeep([][]string{{"good"}}, chain, "chain")

	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: cwd, MCPServers: []string{"nope"},
	}, nil, users.Identity{})
	ck.Error(err, "an unknown literal must still be refused when another entry is bad")
	ck.StrContains(err.Error(), `no MCP server is named "nope"`, "literal check")

	scope := allScope(central, "")
	servers, warnings := ctrl.mcpServersFor(ctx, scope, nil)
	ck.EqDiff([]string{"good"}, mcpNames(servers), "good entries kept")
	ck.True(len(warnings) > 0, "bad entry must warn")
}

// Two consecutive resumes of a legacy row whose flags live only in ExtraArgs
// keep the derived chain, and a child of such a parent inherits it. An invalid
// legacy pattern is matched verbatim and never widens to all.
func TestLegacyExtraArgsChainPersistsAcrossResumesAndChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	snap := childstore.Snapshot{
		ChildID: "c_legacy_resume", Kind: protocol.KindFundi, Cwd: t.TempDir(),
		MCPServers: []string{"stored-*"}, ExtraArgs: []string{"--no-mcp"},
	}
	first := resumeRequestFromSnapshot(snap, "")
	ck.EqDeep([][]string{{}}, first.MCPChain, "first resume derives the legacy chain")

	// The resume persists the chain on the replacement row; a second resume reads it.
	snap.MCPChain = first.MCPChain
	second := resumeRequestFromSnapshot(snap, "")
	ck.EqDeep([][]string{{}}, second.MCPChain, "second resume keeps the chain")

	ctrl := newTestController(t)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_legacy_parent", Kind: protocol.KindFundi, Status: protocol.StatusExited,
		MCPServers: []string{"stored-*"}, ExtraArgs: []string{"--no-mcp"},
	})
	childChain, err := ctrl.resolveSpawnMCPChain(context.Background(), protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: t.TempDir(), ParentChildID: "c_legacy_parent",
		MCPServers: []string{"all"},
	}, nil, users.Identity{})
	ck.NoError(err, "child of a legacy parent")
	ck.False(secrets.ChainAllows(childChain, "anything"), "legacy parent with --no-mcp must allow nothing: %v", childChain)

	// An invalid legacy pattern is used verbatim, never widened to all.
	badPattern := childstore.Snapshot{
		ChildID: "c_legacy_bad", Kind: protocol.KindFundi, Cwd: t.TempDir(),
		ExtraArgs: []string{"--mcp-servers", "bad**pattern"},
	}
	chain := mcpChainForRow(badPattern)
	ck.EqDeep([][]string{{"bad**pattern"}}, chain, "invalid pattern preserved verbatim, not widened to all")
	ck.False(secrets.ChainAllows(chain, "any-server"), "an invalid pattern must not widen to all")
}

// A claude child is served the global mcp.json (or an admin's explicit
// mcp_config), never <cwd>/.mcp.json, so the literal check consults that file:
// a global name is accepted, a project-only name is refused.
func TestClaudeLiteralCheckUsesTheGlobalFileNotProjectMcpJson(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	admin := users.Identity{UserID: "u-admin"}
	ctx := context.Background()
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{"global-only":{"command":"echo"}}}`))
	cwd := t.TempDir()
	ck.NoError(os.WriteFile(filepath.Join(cwd, ".mcp.json"),
		[]byte(`{"mcpServers":{"project-only":{"command":"echo"}}}`), 0o600), "write project mcp json")

	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: cwd, MCPServers: []string{"global-only"},
	}, nil, admin)
	ck.NoError(err, "a server in the global mcp.json serves a claude child and must pass the literal check")
	ck.EqDeep([][]string{{"global-only"}}, chain, "chain")

	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: cwd, MCPServers: []string{"project-only"},
	}, nil, admin)
	ck.Error(err, "a name only in <cwd>/.mcp.json is never served to a claude child")
	ck.StrContains(err.Error(), `no MCP server is named "project-only"`, "literal check")
}

// For an admin claude child the literal check consults mcp_config, but never
// extra_args --mcp-config (Claude Code's own flag).
func TestClaudeLiteralCheckUsesMcpConfigNotExtraArgs(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.users = &mcpAdminListStore{owners: []users.User{{ID: "u-admin", IsAdmin: true}}}
	admin := users.Identity{UserID: "u-admin"}
	ctx := context.Background()
	cfg := writeMCPConfig(t, `{"mcpServers":{"from-config":{"command":"echo"}}}`)
	other := writeMCPConfig(t, `{"mcpServers":{"only-extra":{"command":"echo"}}}`)

	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), MCPConfig: cfg, MCPServers: []string{"from-config"},
	}, nil, admin)
	ck.NoError(err, "a literal defined in the claude child's mcp_config must be accepted")
	ck.EqDeep([][]string{{"from-config"}}, chain, "chain")

	_, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), ExtraArgs: []string{"--mcp-config", other}, MCPServers: []string{"only-extra"},
	}, nil, admin)
	ck.Error(err, "extra_args --mcp-config must not feed the claude literal check")
	ck.StrContains(err.Error(), `no MCP server is named "only-extra"`, "literal check")
}

// MCPServer's session hooks fire once on install and once on close, which is
// what lets a definition session be untracked when the client drops it.
func TestMCPClientSessionHooksFireOnConnectAndClose(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server := mcp.NewServer(&mcp.Implementation{Name: "hooks"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: "ping"}, func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
	})
	srvTrans, cliTrans := mcp.NewInMemoryTransports()
	srvSess, err := server.Connect(ctx, srvTrans, nil)
	ck.NoError(err, "server connect")
	defer srvSess.Close()

	var connects, closes atomic.Int32
	client := tools.NewMCPClient(tools.MCPServer{
		Name: "hook-srv", Digest: "d",
		Dial:      func(context.Context) (mcp.Transport, error) { return cliTrans, nil },
		OnConnect: func(*mcp.ClientSession) { connects.Add(1) },
		OnClose:   func(*mcp.ClientSession) { closes.Add(1) },
	}, nil)
	defer client.Close()
	if _, _, err := client.Tools(ctx); err != nil {
		t.Fatalf("Tools: %v", err)
	}
	ck.Eq(int32(1), connects.Load(), "OnConnect calls")
	ck.Eq(int32(0), closes.Load(), "OnClose calls before close")
	client.Close()
	ck.Eq(int32(1), closes.Load(), "OnClose calls after close")
}

// The real Resume path persists a legacy row's extra_args-derived chain on the
// replacement row, so a second resume and a child of that parent keep it.
// Reverting activateLiveChild's persistence to snap.EffectiveMCPChain fails
// the first assertion.
func TestLegacyExtraArgsChainPersistsThroughRealResume(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	childID := "c_legacy_real_resume"
	seedExitedFundiChild(t, ctrl, childID, "", nil)
	ck.NoError(ctrl.st.Update(childID, func(s *childstore.Session) {
		s.ExtraArgs = []string{"--no-mcp"}
		s.MCPChain = nil
		s.MCPServers = nil
		s.NoMCP = false
	}), "seed legacy extra_args")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := ctrl.Resume(ctx, childID, "")
	ck.Require().NoError(err, "first resume of a legacy row")
	snap := mustSnapshot(t, ctrl, childID)
	ck.EqDeep([][]string{{}}, snap.MCPChain, "first resume must persist the legacy extra_args chain")

	killCtx, killCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer killCancel()
	_, err = ctrl.Kill(killCtx, childID, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "kill after first resume")
	waitForExited(t, ctrl.st, childID, 5*time.Second)

	_, err = ctrl.Resume(ctx, childID, "")
	ck.Require().NoError(err, "second resume")
	snap2 := mustSnapshot(t, ctrl, childID)
	ck.EqDeep([][]string{{}}, snap2.MCPChain, "second resume keeps the stored legacy chain")

	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: t.TempDir(), ParentChildID: childID,
		MCPServers: []string{"all"},
	}, nil, users.Identity{})
	ck.NoError(err, "child of the resumed legacy parent")
	ck.False(secrets.ChainAllows(chain, "any-server"), "a child of a legacy --no-mcp parent must allow nothing: %v", chain)
}

// A claude child's central file is the global mcp.json or an admin's explicit
// mcp_config, never <cwd>/.mcp.json (Claude Code reads the project file itself).
func TestClaudeScopeNeverUsesCwdMCPConfig(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	cwd := t.TempDir()
	cwdCfg := filepath.Join(cwd, ".mcp.json")
	ck.NoError(os.WriteFile(cwdCfg, []byte(`{"mcpServers":{"cwd":{"command":"echo"}}}`), 0o600), "write cwd config")

	spawnScope := ctrl.mcpScopeForSpawn(protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: cwd}, "c_spawn", "")
	ck.Eq(paths.GlobalMCPConfig(), spawnScope.ConfigPath, "spawn claude never reads <cwd>/.mcp.json")

	snap := childstore.Snapshot{ChildID: "c_row", Kind: protocol.KindClaude, Cwd: cwd, MCPChain: [][]string{{"all"}}}
	rowScope := ctrl.mcpScopeForRow(snap)
	ck.Eq(paths.GlobalMCPConfig(), rowScope.ConfigPath, "stored claude row never reads <cwd>/.mcp.json")

	explicit := writeMCPConfig(t, `{"mcpServers":{"admin":{"url":"https://mcp.example.invalid/mcp"}}}`)
	adminScope := ctrl.mcpScopeForSpawn(protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: cwd, MCPConfig: explicit}, "c_admin", "")
	ck.Eq(explicit, adminScope.ConfigPath, "an explicit mcp_config is used for a claude child by local trust or an admin")
}

// warnClaudeMCPNoGateway warns once when the user has definitions but the
// daemon has no proxy URL.
func TestWarnClaudeMCPNoGateway(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	f.c.proxyURL, f.c.proxyToken = "", ""
	t.Setenv("RAFIKI_URL", "")
	f.putDefinition(t, mcpdefs.Definition{Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.invalid/mcp"})
	var warnings []string
	f.c.warnClaudeMCPNoGateway(context.Background(), "c_nowarn", f.owner, &warnings)
	ck.Eq(1, len(warnings), "one warning for an owner with definitions")
	ck.StrContains(warnings[0], "no proxy URL", "warning names the missing proxy URL")

	warnings = nil
	f.c.warnClaudeMCPNoGateway(context.Background(), "c_other_owner", f.other, &warnings)
	ck.Eq(0, len(warnings), "no warning for an owner with no definitions")
}

// A claude launch carries a definition's normalized server name, never its
// URL, argv or secret value.
func TestClaudeLaunchNamesCarryNoDefinitionDetails(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	const secretValue = "definition-secret-value-123"
	f.putSecret(t, "linear-secret", "token", secretValue)
	f.c.proxyURL, f.c.proxyToken = "http://localhost:8035", "boot-tok"
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{}}`))
	def := mcpdefs.Definition{
		Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.invalid/private/path",
		Headers: map[string]string{"Authorization": "Bearer {secret:linear-secret.token}"},
	}
	f.putDefinition(t, def)
	f.putDefinition(t, mcpdefs.Definition{
		Name: "hesabu", Method: mcpdefs.MethodStdio,
		Argv: []string{"hesabu", "--token", "ARGV-ONLY-SECRET"}, ExecutorID: "exec-1",
	})
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Model: "claude-sonnet-5", MCPChain: [][]string{{"all"}}}
	env, vals := f.c.proxyChildEnv(req, "c_def_launch", f.owner)
	ck.StrContains(vals.MCPConfig, `"linear_acme"`, "normalized http definition name in the injected config")
	ck.StrContains(vals.MCPConfig, `"hesabu"`, "normalized stdio definition name in the injected config")
	joined := strings.Join(append(append(append([]string{}, env...), vals.MCPConfig), buildClaudeArgv(req, vals)...), "\n")
	ck.NotStrContains(joined, "mcp.example.invalid", "definition URL leaked to the child")
	ck.NotStrContains(joined, "/private/path", "definition path leaked to the child")
	ck.NotStrContains(joined, secretValue, "definition secret leaked to the child")
	ck.NotStrContains(joined, "linear-secret", "secret reference leaked to the child")
	ck.NotStrContains(joined, "ARGV-ONLY-SECRET", "stdio definition argv leaked to the child")

	params := f.c.darajaClaudeParams(req, "c_def_launch", f.owner)
	ck.EqDiff([]string{"hesabu", "linear_acme"}, params.McpServers, "daraja names")
	wire := strings.Join(append(append([]string{}, params.McpServers...), params.ExtraArgs...), "\n")
	ck.NotStrContains(wire, "mcp.example.invalid", "definition URL leaked to the launch")
	ck.NotStrContains(wire, secretValue, "definition secret leaked to the launch")
	ck.NotStrContains(wire, "ARGV-ONLY-SECRET", "stdio definition argv leaked to the launch")
}

// Two models with different mcp_servers defaults: a relaunch's req.Model
// override decides the launch names, not the stored row's model.
func TestClaudeLaunchNamesUseReqModelOverride(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{
		"a":{"url":"https://a.example.invalid/mcp"},
		"b":{"url":"https://b.example.invalid/mcp"}
	}}`))
	set, err := providers.Parse([]byte(`
default_provider = "anthropic"
[providers.anthropic]
kind = "anthropic"
[providers.anthropic.models.alpha]
id = "claude-alpha"
mcp_servers = "a"
[providers.anthropic.models.beta]
id = "claude-beta"
mcp_servers = "b"
`))
	ck.NoError(err, "providers.Parse")
	ctrl := newTestController(t)
	ctrl.providers = set
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_model_override", OwnerUserID: "", Kind: protocol.KindClaude,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
		Model: "anthropic/alpha", MCPChain: [][]string{{"all"}},
	})
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Model: "anthropic/beta", MCPChain: [][]string{{"all"}}}
	names, _ := ctrl.claudeMCPServerNames(req, "c_model_override", "")
	ck.EqDiff([]string{"b"}, names, "launch names follow the relaunch's req.Model, not the stored row model")
}

// Resolution warnings reach a claude launch's warnings on both paths.
func TestClaudeLaunchCarriesResolutionWarnings(t *testing.T) {
	ck := assert.NewAborting(t)
	bad := writeMCPConfig(t, `{"mcpServers": {`)
	t.Setenv("RAFIKI_MCP_CONFIG", bad)
	t.Setenv("RAFIKI_URL", "")
	ctrl := newTestController(t)
	ctrl.proxyURL, ctrl.proxyToken = "http://127.0.0.1:1/", "tok"
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, MCPChain: [][]string{{"all"}}}

	var localWarnings []string
	ctrl.buildEnv(req, "c_warn_local", t.TempDir(), "", &localWarnings)
	ck.True(len(localWarnings) > 0, "local launch must carry the resolution warning")
	found := false
	for _, w := range localWarnings {
		if strings.Contains(w, "could not be parsed") {
			found = true
		}
	}
	ck.True(found, "local warnings = %v, want the unparsable config warning", localWarnings)

	var darajaWarnings []string
	ctrl.darajaClaudeParamsWithWarnings(req, "c_warn_daraja", "", &darajaWarnings)
	found = false
	for _, w := range darajaWarnings {
		if strings.Contains(w, "could not be parsed") {
			found = true
		}
	}
	ck.True(found, "daraja warnings = %v, want the unparsable config warning", darajaWarnings)
}

// The no-proxy warning reaches a claude launch's warnings (the local spawn
// path passes its warning collector into claudeRunnerWithContext).
func TestClaudeLocalLaunchCarriesNoProxyWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	f.c.proxyURL, f.c.proxyToken = "", ""
	t.Setenv("RAFIKI_URL", "")
	f.putDefinition(t, mcpdefs.Definition{Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.invalid/mcp"})
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), MCPChain: [][]string{{"all"}}, Executors: []string{childstore.ExecutorSetAll}}
	var warnings []string
	_, err := f.c.agentRunner(req, "c_noproxy_warn", false, f.ownerName, f.owner, nil, &warnings)
	ck.NoError(err, "agentRunner claude")
	found := false
	for _, w := range warnings {
		if strings.Contains(w, "no proxy URL") {
			found = true
		}
	}
	ck.True(found, "warnings = %v, want the no-proxy warning", warnings)
}

// The local spawn path surfaces the no-proxy warning in SpawnResponse.Warnings.
func TestClaudeLocalSpawnReportsNoProxyWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	f.c.proxyURL, f.c.proxyToken = "", ""
	t.Setenv("RAFIKI_URL", "")
	f.putDefinition(t, mcpdefs.Definition{Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.invalid/mcp"})
	req := protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t),
		NoSession: true, Executors: []string{childstore.ExecutorSetAll},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	res, err := f.c.Spawn(ctx, req, users.Identity{UserID: f.owner, Username: f.ownerName})
	ck.NoError(err, "local claude spawn")
	found := false
	for _, w := range res.Warnings {
		if strings.Contains(w, "no proxy URL") {
			found = true
		}
	}
	ck.True(found, "SpawnResponse.Warnings = %v, want the no-proxy warning", res.Warnings)
}

// Every resolved server carries its owner so the connect pool's per-owner
// share keys on it: central entries, user definitions and the servers the
// claude gateway resolves must all set Owner from the credential owner.
func TestMCPServerOwnerIsSetOnEveryResolutionPath(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	central := writeMCPConfig(t, `{"mcpServers":{"central":{"command":"echo"}}}`)
	f.putDefinition(t, mcpdefs.Definition{Name: "defone", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.invalid/mcp"})
	scope := allScope(central, f.owner)
	servers, _ := f.c.mcpServersFor(context.Background(), scope, nil)
	ck.Len(servers, 2, "resolved servers")
	for _, s := range servers {
		ck.Require().NotEq("", s.Owner, "server %q must carry an owner", s.Name)
		ck.Eq(f.owner, s.Owner, "server %q owner", s.Name)
	}

	// The claude gateway installs the servers it resolved; each one must carry
	// the child's owner too.
	gf := newGatewayFixture(t)
	snap, ok := gf.ctrl.st.Get("c_a")
	ck.Require().True(ok, "gateway child row")
	child, err := gf.ctrl.gatewayChildFor(context.Background(), snap)
	ck.Require().NoError(err, "gatewayChildFor")
	srv, ok := child.server("a")
	ck.Require().True(ok, "gateway server a")
	ck.Eq("u_owner", srv.server.Owner, "claude gateway server owner")
}

// TestMCPChainForRowPrefersAnEditOnALegacyRow pins the carry-forward: a row
// written before MCPChain existed but carrying an operator's edited server list
// uses the edit, not the legacy derivation.
func TestMCPChainForRowPrefersAnEditOnALegacyRow(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.EqDiff([][]string{{"linear"}},
		mcpChainForRow(childstore.Snapshot{MCPServers: []string{"old"}, MCPServerSet: []string{"linear"}}),
		"an edited legacy row must use its stored edit")
	ck.EqDiff([][]string{{}},
		mcpChainForRow(childstore.Snapshot{MCPServerSet: []string{}}),
		"an empty edit on a legacy row means none")
	ck.EqDiff([][]string{{"linear"}},
		mcpChainForRow(childstore.Snapshot{ExtraArgs: []string{"--no-mcp"}, MCPServerSet: []string{"linear"}}),
		"an edit wins over extra_args on a legacy row")
	ck.EqDiff([][]string{{"old"}},
		mcpChainForRow(childstore.Snapshot{MCPServers: []string{"old"}}),
		"a legacy row with no edit keeps its derived set")
	ck.EqDiff([][]string{{"linear"}},
		mcpChainForRow(childstore.Snapshot{MCPChain: [][]string{{"parent"}, {"preset"}}, MCPServerSet: []string{"linear"}}),
		"an edit replaces the whole chain a parent or preset set")
	ck.EqDiff([][]string{{}},
		mcpChainForRow(childstore.Snapshot{MCPChain: [][]string{{}}, NoMCP: true}),
		"a stored chain with no edit is unchanged")
}

// TestMCPScopeModelDefaultNeverNarrowsAnEditedSet pins that a model
// declaration's mcp_servers default narrows an unedited chain and never an
// operator's edited set.
func TestMCPScopeModelDefaultNeverNarrowsAnEditedSet(t *testing.T) {
	ck := assert.NewAborting(t)
	def := "codescan"
	ctrl := &Controller{providers: &providers.Set{
		DefaultProvider: "prov",
		Providers: map[string]providers.Provider{
			"prov": {Name: "prov", Models: map[string]providers.ModelDecl{
				"decl": {ID: "real-id", MCPServers: &def},
			}},
		},
	}}
	got := ctrl.mcpScopeWithModelDefault(mcpScope{Chain: [][]string{{"all"}}}, "prov/decl")
	ck.EqDiff([][]string{{"all"}, {"codescan"}}, got.Chain, "an unedited chain takes the model default")

	edited := ctrl.mcpScopeWithModelDefault(mcpScope{Chain: [][]string{{"all"}}, Edited: true}, "prov/decl")
	ck.EqDiff([][]string{{"all"}}, edited.Chain, "an edited set is never narrowed by a model default")
}

// TestMCPScopeForLaunchUsesTheEditedSetAsTheWholeChain pins that the launch
// scope rebuilds from the row on every call and makes an edited server list the
// whole chain, so no model default and no stored parent chain can narrow or
// widen it.
func TestMCPScopeForLaunchUsesTheEditedSetAsTheWholeChain(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	dir := t.TempDir()
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_kid", Kind: protocol.KindFundi, OwnerUserID: "u1", Cwd: dir,
		MCPChain: [][]string{{"parent-only"}}, MCPServerSet: []string{"linear/get_issue"},
	})
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: dir}

	// A row with a parent and preset chain and an edit: the edit is the whole
	// chain, replacing both.
	ck.Require().NoError(ctrl.st.Update("c_kid", func(s *childstore.Session) {
		s.MCPChain = [][]string{{"parent"}, {"preset"}}
	}), "seed a parent and preset chain")
	edit := []string{"linear/get_issue"}
	scope := ctrl.mcpScopeForLaunch("c_kid", req, "u1", "prov/decl", fundi.Selection{MCPServers: &edit})
	ck.EqDiff([][]string{{"linear/get_issue"}}, scope.Chain, "the selection's edit is the whole chain")
	ck.True(scope.Edited, "the scope knows the chain is an edit")

	// Without a selection the scope is what the caller has APPLIED, which may
	// predate the edit: the stored edit is cleared so a rebuild cannot list it
	// before the apply that announces it.
	scope = ctrl.mcpScopeForLaunch("c_kid", req, "u1", "prov/decl", fundi.Selection{})
	ck.EqDiff([][]string{{"parent"}, {"preset"}}, scope.Chain, "no applied selection means the row's pre-edit chain")
	ck.False(scope.Edited, "an unapplied edit is not the scope's chain")

	// A fresh spawn has no row: its request's MCPChain applies, and an edited
	// selection overrides it as the whole chain.
	fresh := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: dir, MCPChain: [][]string{{"fresh-parent"}}}
	scope = ctrl.mcpScopeForLaunch("c_fresh", fresh, "u1", "prov/decl", fundi.Selection{})
	ck.EqDiff([][]string{{"fresh-parent"}}, scope.Chain, "an unedited spawn keeps its request chain")
	scope = ctrl.mcpScopeForLaunch("c_fresh", fresh, "u1", "prov/decl", fundi.Selection{MCPServers: &edit})
	ck.EqDiff([][]string{{"linear/get_issue"}}, scope.Chain, "a spawn's edited selection is the whole chain")
	ck.True(scope.Edited, "a spawn's edit marks the scope edited")
}

// TestSpawnChainInheritsAParentsEditedSet pins that a child spawned after an
// edit inherits the new set, may narrow it, and can never widen it; a child
// spawned before keeps its own stored servers.
func TestSpawnChainInheritsAParentsEditedSet(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx := context.Background()
	dir := t.TempDir()
	ck.Require().NoError(os.WriteFile(filepath.Join(dir, ".mcp.json"),
		[]byte(`{"mcpServers":{"linear":{"command":"echo"},"github":{"command":"echo"}}}`), 0o600), "write config")
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_parent", Kind: protocol.KindFundi, OwnerUserID: "", Cwd: dir,
		MCPChain: [][]string{{"all"}}, MCPServerSet: []string{"linear"},
		Labels: map[string]string{childstore.LabelRoot: "c_parent"},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_before", Kind: protocol.KindFundi, OwnerUserID: "", Cwd: dir,
		MCPChain: [][]string{{"all"}}, Labels: map[string]string{childstore.LabelRoot: "c_parent"},
	})

	owner := users.Identity{}
	chain, err := ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: dir, ParentChildID: "c_parent", MCPServers: []string{"github"},
	}, nil, owner)
	ck.Require().NoError(err, "a child naming another server still spawns")
	ck.EqDiff([][]string{{"linear"}, {"github"}}, chain, "the parent's edit and the child's own set")
	ck.False(mcpdefs.ChainAllowsServer(chain, "github"), "the child cannot widen the parent's edited set: %v", chain)
	ck.False(mcpdefs.ChainAllowsServer(chain, "linear"), "a set that names another server keeps nothing of the parent's edit: %v", chain)

	// A child naming no set of its own inherits the parent's edited set.
	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: dir, ParentChildID: "c_parent",
	}, nil, owner)
	ck.Require().NoError(err, "a child naming no server set spawns")
	ck.EqDiff([][]string{{"linear"}, {"all"}}, chain, "the parent's edit and the child's open set")
	ck.True(mcpdefs.ChainAllowsServer(chain, "linear"), "the inherited chain allows the edited server")
	ck.False(mcpdefs.ChainAllowsServer(chain, "github"), "the inherited chain does not allow a server the edit removed")

	chain, err = ctrl.resolveSpawnMCPChain(ctx, protocol.SpawnRequest{
		Kind: protocol.KindFundi, Cwd: dir, ParentChildID: "c_parent", MCPServers: []string{"linear/get_issue"},
	}, nil, owner)
	ck.Require().NoError(err, "a narrowing child spawns")
	filter := mcpdefs.ChainToolFilter(chain, "linear")
	ck.Require().NotNil(filter, "the tool filter")
	ck.True(filter("get_issue"), "the tool the child asked for is allowed")
	ck.False(filter("list_issues"), "a tool the child did not ask for is not")

	before, ok := ctrl.st.Get("c_before")
	ck.Require().True(ok, "the earlier child")
	ck.EqDiff([][]string{{"all"}}, mcpChainForRow(before), "a child spawned before the edit keeps its own servers")
}

// TestMCPScopeForLaunchHoldsAPendingEditUntilApplied pins F2: an edit stored on
// the row while the engine still has its previous selection applied must not
// reach a rebuild (a compaction or /clear in the same turn), which would list
// the new servers early and leave the apply with nothing to announce. The
// apply's own call carries the edit and sees it, and every later rebuild does
// too.
func TestMCPScopeForLaunchHoldsAPendingEditUntilApplied(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx := context.Background()
	dir := t.TempDir()
	cfg := writeMCPConfig(t, `{"mcpServers":{"parent-server":{"command":"echo"},"linear":{"command":"echo"}}}`)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_pending", Kind: protocol.KindFundi, Cwd: dir,
		MCPConfig: cfg, MCPChain: [][]string{{"parent-server"}},
	})
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: dir}
	serversFor := func(sel fundi.Selection) []string {
		scope := ctrl.mcpScopeForLaunch("c_pending", req, "", "", sel)
		servers, _ := ctrl.mcpServersFor(ctx, scope, nil)
		return mcpNames(servers)
	}

	// The engine has applied nothing yet (its launch selection was unedited);
	// the operator now stores an edit on the row.
	ck.EqDeep([]string{"parent-server"}, serversFor(fundi.Selection{}), "the unedited chain at launch")
	ck.Require().NoError(ctrl.st.Update("c_pending", func(s *childstore.Session) {
		s.MCPServerSet = []string{"linear"}
	}), "store the edit while the previous selection is still applied")

	ck.EqDeep([]string{"parent-server"}, serversFor(fundi.Selection{}),
		"a rebuild before the edit is applied must keep the applied chain and not list linear early")
	ck.EqDeep([]string{"linear"}, serversFor(fundi.Selection{MCPServers: &[]string{"linear"}}),
		"the apply carries the edit and lists the added server once")
	ck.EqDeep([]string{"linear"}, serversFor(fundi.Selection{MCPServers: &[]string{"linear"}}),
		"every rebuild after the apply keeps the edit")
}
