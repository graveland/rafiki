// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/mcpoauth"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sandbox"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"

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
	hc := tr.(*mcpOwnedTransport).inner.(*mcp.StreamableClientTransport).HTTPClient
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
	hc = tr.(*mcpOwnedTransport).inner.(*mcp.StreamableClientTransport).HTTPClient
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
	hc = tr.(*mcpOwnedTransport).inner.(*mcp.StreamableClientTransport).HTTPClient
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

// The owner-tracking wrapper around a definition transport preserves
// MCPServerHealth so an observed process exit is not retried as a lost
// connection, and a user removal closes what the owner still has open.
func TestMCPOwnerTransportKeepsHealthAndClosesOnRemoval(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	inner := &fakeHealthTransport{status: "exit status 1", tail: "boom", ok: true}
	tr := ctrl.wrapMCPOwnerTransport("u-owner", inner)
	h, isHealth := tr.(tools.MCPServerHealth)
	ck.Require().True(isHealth, "wrapper must expose tools.MCPServerHealth")
	status, tail, ok := h.Exited()
	ck.Eq("exit status 1", status, "status")
	ck.Eq("boom", tail, "tail")
	ck.True(ok, "ok")

	_, err := tr.Connect(context.Background())
	ck.NoError(err, "Connect")
	ctrl.mcpConnsMu.Lock()
	n := len(ctrl.mcpConns["u-owner"])
	ctrl.mcpConnsMu.Unlock()
	ck.Eq(1, n, "connection tracked under its owner")
	ck.Eq(1, ctrl.closeMCPDefinitionConns("u-owner"), "removal closes the owner's connections")
	ck.True(inner.closed.Load(), "inner connection closed")
}

// UserRm tombstones a removed user's definitions and closes the definition
// connections still open for them.
func TestUserRmDeletesDefinitionsAndClosesConnections(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.putDefinition(t, mcpdefs.Definition{Name: "owned", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/mcp"})

	inner := &fakeHealthTransport{}
	tr := f.c.wrapMCPOwnerTransport(f.owner, inner)
	if _, err := tr.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	ck.NoError(f.c.UserRm(ctx, f.ownerName), "UserRm")
	ck.True(inner.closed.Load(), "UserRm closed the removed user's definition connection")

	var live int
	err := f.pool.QueryRow(ctx, `
		SELECT count(*) FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND deleted_at IS NULL`, f.owner).Scan(&live)
	ck.NoError(err, "count live definitions")
	ck.Eq(0, live, "UserRm must tombstone the removed user's definitions")
}

type fakeHealthTransport struct {
	status string
	tail   string
	ok     bool
	closed atomic.Bool
}

func (t *fakeHealthTransport) Connect(context.Context) (mcp.Connection, error) {
	return &fakeHealthConn{t: t}, nil
}

func (t *fakeHealthTransport) Exited() (string, string, bool) {
	return t.status, t.tail, t.ok
}

type fakeHealthConn struct {
	t *fakeHealthTransport
}

func (c *fakeHealthConn) Read(context.Context) (jsonrpc.Message, error) {
	return nil, io.EOF
}
func (c *fakeHealthConn) Write(context.Context, jsonrpc.Message) error { return nil }
func (c *fakeHealthConn) SessionID() string                            { return "" }
func (c *fakeHealthConn) Close() error {
	c.t.closed.Store(true)
	return nil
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
