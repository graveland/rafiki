// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/secretsdb"

	"github.com/multigres/testkit/assert"
)

// fakeSecretPlane is the executor pool view the resolver reads: which owner
// each live executor serves and whether it advertised ExecuteRequest.env.
type fakeSecretPlane struct {
	live    map[string]string // executor id -> owner user id
	callEnv map[string]bool
}

func (p *fakeSecretPlane) Live() []execpool.LiveExecutor {
	out := make([]execpool.LiveExecutor, 0, len(p.live))
	for id, owner := range p.live {
		out = append(out, execpool.LiveExecutor{Executor: executorsRow(id, owner)})
	}
	return out
}

func (p *fakeSecretPlane) OwnerOf(executorID string) string { return p.live[executorID] }

func (p *fakeSecretPlane) SupportsCallEnv(executorID string) bool { return p.callEnv[executorID] }

// secretResolveFixture is a controller whose one child is c_child, owned by a
// fresh owner, with the given secret set and a live secrets store over the
// scratch database. The resolver's executor is e-1 ("laptop"), owned by the
// child's owner and reporting call_env.
type secretResolveFixture struct {
	c     *Controller
	r     *secretResolver
	st    *secretsdb.Store
	pool  *pgxpool.Pool
	owner string
	plane *fakeSecretPlane
}

func newSecretResolveFixture(t *testing.T, set []string) *secretResolveFixture {
	t.Helper()
	pool := openTestPool(t)
	box, err := secretbox.New(bytes.Repeat([]byte{0x4a}, 32))
	assert.NewAborting(t).NoError(err, "secretbox.New")
	st := secretsdb.New(pool, box)
	owner := fmt.Sprintf("secret-resolve-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		// Values reference their definition without a cascade, so they go first:
		// the shared scratch database must not accumulate either table.
		if _, err := pool.Exec(ctx, `
			DELETE FROM conversations.secret_value v
			USING conversations.secret_definition d
			WHERE v.definition_id = d.id AND d.owner = $1`, owner); err != nil {
			t.Logf("cleanup secret values: %v", err)
		}
		if _, err := pool.Exec(ctx,
			`DELETE FROM conversations.secret_definition WHERE owner = $1`, owner); err != nil {
			t.Logf("cleanup secret definitions: %v", err)
		}
		// Vault rows of the same owner, for the tests that resolve through a
		// vaultRuntime over this pool.
		if _, err := pool.Exec(ctx,
			`DELETE FROM conversations.vault_resolution WHERE owner = $1`, owner); err != nil {
			t.Logf("cleanup vault resolutions: %v", err)
		}
		if _, err := pool.Exec(ctx,
			`DELETE FROM conversations.vault_token WHERE owner = $1`, owner); err != nil {
			t.Logf("cleanup vault tokens: %v", err)
		}
	})

	c := secretTestController(st)
	insertSecretChild(c, "c_child", "", "c_child", set)
	assert.NewAborting(t).NoError(c.st.Update("c_child", func(s *childstore.Session) { s.OwnerUserID = owner }),
		"set the child's owner")
	c.lineage = &fakeLineageSource{rows: []childstore.LineageRow{{
		Member: childstore.LineageMember{ChildID: "c_child", SecretSet: set},
		Labels: map[string]string{childstore.LabelRoot: "c_child"},
	}}}

	plane := &fakeSecretPlane{
		live:    map[string]string{"e-1": owner},
		callEnv: map[string]bool{"e-1": true},
	}
	r := newSecretResolver(c, "c_child")
	r.plane = plane
	r.target = func(context.Context, string, string) (string, string, error) {
		return "e-1", "laptop", nil
	}
	return &secretResolveFixture{c: c, r: r, st: st, pool: pool, owner: owner, plane: plane}
}

// putSealedSecret writes one sealed definition of the fixture's owner and its
// values. Every value is at least 8 bytes, the minimum a scrub:true field may
// carry.
func (f *secretResolveFixture) putSealedSecret(t *testing.T, name, description string, fields []secrets.Field, values map[string]string) {
	t.Helper()
	ctx := context.Background()
	_, err := f.st.PutDefinition(ctx, f.owner, secrets.Definition{
		Name:        name,
		Description: description,
		Source:      secrets.SourceRafiki,
		Fields:      fields,
	})
	assert.NewAborting(t).NoError(err, "PutDefinition(%s)", name)
	for key, value := range values {
		assert.NewAborting(t).NoError(f.st.PutValue(ctx, f.owner, name, key, []byte(value)),
			"PutValue(%s.%s)", name, key)
	}
}

// TestSecretResolveUnknownAndUngrantedShareOneText pins the anti-oracle rule:
// a name that does not exist and a name that exists but this agent may not use
// answer with byte-identical text apart from the name itself.
func TestSecretResolveUnknownAndUngrantedShareOneText(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"github"})
	f.putSealedSecret(t, "github", "GitHub token", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.putSealedSecret(t, "npm", "npm token", []secrets.Field{{Key: "token", Env: "NPM_TOKEN", Scrub: true}},
		map[string]string{"token": "npm_secret_value"})

	ctx := context.Background()
	_, _, _, ungranted := f.r.Resolve(ctx, "", []string{"npm"})
	c.Error(ungranted, "a live definition the child's set does not name must be refused")
	_, _, _, unknown := f.r.Resolve(ctx, "", []string{"nope"})
	c.Error(unknown, "an unknown name must be refused")

	ungrantedText := strings.ReplaceAll(ungranted.Error(), `"npm"`, `"nope"`)
	c.Eq(ungrantedText, unknown.Error(),
		"unknown and ungranted must share one text so the error is not an oracle for other names")
	c.StrContains(unknown.Error(), "available: github", "the refusal lists what this child may use")
}

// TestSecretResolveAncestorNarrowingRefuses pins the use-time check: a name the
// child's own set allows is still refused when an ancestor's set does not.
func TestSecretResolveAncestorNarrowingRefuses(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.putSealedSecret(t, "npm", "", []secrets.Field{{Key: "token", Env: "NPM_TOKEN", Scrub: true}},
		map[string]string{"token": "npm_secret_value"})
	// The ancestor allows github only, so the child's `all` is narrowed by it.
	f.c.lineage = &fakeLineageSource{rows: []childstore.LineageRow{
		{Member: childstore.LineageMember{ChildID: "c_root", SecretSet: []string{"github"}},
			Labels: map[string]string{childstore.LabelRoot: "c_root"}},
		{Member: childstore.LineageMember{ChildID: "c_child", SecretSet: []string{"all"}},
			Labels: map[string]string{childstore.LabelParent: "c_root", childstore.LabelRoot: "c_root"}},
	}}
	c.NoError(f.c.st.Update("c_child", func(s *childstore.Session) {
		s.Labels = map[string]string{childstore.LabelParent: "c_root", childstore.LabelRoot: "c_root"}
	}), "reparent the child under the narrowing ancestor")
	insertSecretChild(f.c, "c_root", "", "c_root", []string{"github"})

	ctx := context.Background()
	env, _, _, err := f.r.Resolve(ctx, "", []string{"github"})
	c.NoError(err, "the ancestor allows github")
	c.Eq("ghp_secret_value", env["GH_TOKEN"], "the granted value reaches the call environment")

	_, _, _, err = f.r.Resolve(ctx, "", []string{"npm"})
	c.Error(err, "the ancestor's set does not allow npm, so the child's `all` must not widen past it")
	c.StrContains(err.Error(), `unknown secret "npm"`, "the refusal uses the shared unknown text")
}

// TestSecretResolveHaltedChildRefused pins that a budget-halted child resolves
// no new secret, the same rule that stops its agent work.
func TestSecretResolveHaltedChildRefused(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.c.breaches.mark("c_child")

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"github"})
	c.Error(err, "a halted child must not resolve a secret")
	c.StrContains(err.Error(), "over its budget", "the refusal says why")
}

// TestSecretResolveOtherOwnersExecutorRefused pins the send-time ownership
// re-check: values go only to an executor of the child's own owner, whatever
// selection already decided.
func TestSecretResolveOtherOwnersExecutorRefused(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.plane.live["e-1"] = "u-somebody-else"

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"github"})
	c.Error(err, "another owner's executor must be refused")
	c.StrContains(err.Error(), "executor laptop", "the refusal names the executor")
	c.StrContains(err.Error(), "not owned by this agent's owner", "the refusal says what is wrong")
}

// TestSecretResolveExecutorWithoutCallEnvRefused pins the capability check: an
// executor that did not advertise ExecuteRequest.env would silently drop the
// values and run the command with whatever credential the machine has.
func TestSecretResolveExecutorWithoutCallEnvRefused(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.plane.callEnv["e-1"] = false

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"github"})
	c.Error(err, "an executor without call_env must be refused")
	c.Eq("executor laptop does not support secrets; upgrade it", err.Error(), "the refusal names the executor and the fix")
}

// TestSecretResolveVaultRefused pins Plan A's boundary: a Vault definition is
// a valid definition and is still not resolvable on this daemon.
func TestSecretResolveVaultRefused(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	_, err := f.st.PutDefinition(context.Background(), f.owner, secrets.Definition{
		Name:   "staging-db",
		Source: secrets.SourceVault,
		Path:   "kv/rafiki/staging-db",
		Fields: []secrets.Field{{Key: "user", Env: "PGUSER", Scrub: false}},
	})
	c.NoError(err, "PutDefinition")

	_, _, _, err = f.r.Resolve(context.Background(), "", []string{"staging-db"})
	c.Error(err, "a vault definition must be refused")
	c.Eq(`secret "staging-db" uses Vault, which is not configured on this daemon`, err.Error())
}

// TestSecretResolveEnvConflictRefused pins that two definitions mapping the
// same env name cannot be used in one call: one value would silently win.
func TestSecretResolveEnvConflictRefused(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.putSealedSecret(t, "npm", "", []secrets.Field{{Key: "token", Env: "TOKEN", Scrub: true}},
		map[string]string{"token": "npm_secret_value"})

	_, _, _, err := f.r.Resolve(context.Background(), "", []string{"github", "npm"})
	c.Error(err, "two definitions mapping one env name must be refused")
	c.StrContains(err.Error(), "env TOKEN is mapped by both", "the refusal names the env and both definitions")
}

// TestSecretResolveHeaderExact pins the result header's shape: env names per
// definition in request order, each followed by the definition name.
func TestSecretResolveHeaderExact(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.putSealedSecret(t, "staging-db", "",
		[]secrets.Field{{Key: "user", Env: "PGUSER", Scrub: false}, {Key: "password", Env: "PGPASSWORD", Scrub: true}},
		map[string]string{"user": "rafiki", "password": "pg_secret_value"})

	env, header, _, err := f.r.Resolve(context.Background(), "", []string{"github", "staging-db"})
	c.NoError(err)
	c.Eq("env: GH_TOKEN (github), PGUSER PGPASSWORD (staging-db)", header, "the header names what was set, never a value")
	c.Eq("ghp_secret_value", env["GH_TOKEN"])
	c.Eq("rafiki", env["PGUSER"])
	c.Eq("pg_secret_value", env["PGPASSWORD"])
	for _, v := range env {
		c.NotStrContains(header, v, "no value may appear in the header")
	}
}

// TestSecretResolveCacheDropsOnVersionBumpAndDelete pins the cache's key and
// its pruning: a value write moves the version and the next call sees the new
// value, and a tombstoned definition is refused even though a value is cached.
func TestSecretResolveCacheDropsOnVersionBumpAndDelete(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})

	ctx := context.Background()
	env, _, _, err := f.r.Resolve(ctx, "", []string{"github"})
	c.NoError(err)
	c.Eq("ghp_secret_value", env["GH_TOKEN"], "first resolve")
	c.Eq(1, f.r.cache.len(), "the resolution is cached per (child, definition, version)")

	// A value write bumps the definition's version, so the next call re-reads.
	c.NoError(f.st.PutValue(ctx, f.owner, "github", "token", []byte("ghp_rotated_value")))
	env, _, _, err = f.r.Resolve(ctx, "", []string{"github"})
	c.NoError(err)
	c.Eq("ghp_rotated_value", env["GH_TOKEN"], "a moved version must re-resolve")
	c.Eq(1, f.r.cache.len(), "the superseded entry is dropped, not left beside the new one")

	// A tombstone is refused even with a value cached.
	c.NoError(f.st.DeleteDefinition(ctx, f.owner, "github"))
	_, _, _, err = f.r.Resolve(ctx, "", []string{"github"})
	c.Error(err, "a deleted definition must be refused")
	c.StrContains(err.Error(), `unknown secret "github"`)
	c.Eq(0, f.r.cache.len(), "an entry whose definition is gone is dropped")
}

// TestSecretResolveCacheExpiresOnTTL pins the age bound: a cached resolution
// is reused inside the TTL and re-read once it is older, which is what stops a
// closed child's plaintext from living in this process forever.
func TestSecretResolveCacheExpiresOnTTL(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})

	now := time.Now()
	f.r.cache.now = func() time.Time { return now }

	ctx := context.Background()
	env, _, _, err := f.r.Resolve(ctx, "", []string{"github"})
	c.NoError(err)
	c.Eq("ghp_secret_value", env["GH_TOKEN"])

	// Poison the cached values in place: the resolver hands out the cached map,
	// so a hit is visible as the poisoned value and a re-read as the real one.
	f.r.cache.mu.Lock()
	for _, values := range f.r.cache.values {
		values["GH_TOKEN"] = []byte("poisoned_value")
	}
	f.r.cache.mu.Unlock()

	env, _, _, err = f.r.Resolve(ctx, "", []string{"github"})
	c.NoError(err)
	c.Eq("poisoned_value", env["GH_TOKEN"], "an entry inside the TTL must be reused")

	now = now.Add(secretValueCacheTTL + time.Second)
	env, _, _, err = f.r.Resolve(ctx, "", []string{"github"})
	c.NoError(err)
	c.Eq("ghp_secret_value", env["GH_TOKEN"], "an entry past the TTL must be re-read from the store")
	c.Eq(1, f.r.cache.len(), "the expired entry is replaced, not left beside the new one")
}

// TestSecretValueCacheEvictsTheOldestEntry pins the size bound: a long-lived
// daemon cannot keep every resolution it ever made, so the oldest entry goes
// first and the map stays at the cap.
func TestSecretValueCacheEvictsTheOldestEntry(t *testing.T) {
	c := assert.NewAborting(t)
	now := time.Unix(0, 0)
	cache := &secretValueCache{
		mu:     &sync.Mutex{},
		values: make(map[secretResolveKey]map[string][]byte),
		seen:   make(map[secretResolveKey]time.Time),
		now:    func() time.Time { return now },
	}
	keyFor := func(i int) secretResolveKey {
		return secretResolveKey{ChildID: fmt.Sprintf("c_%d", i), DefinitionID: "d", Version: 1}
	}
	for i := 0; i < secretValueCacheMax; i++ {
		now = now.Add(time.Second)
		cache.put(keyFor(i), map[string][]byte{"TOKEN": []byte("value")})
	}
	c.Eq(secretValueCacheMax, cache.len(), "the cache fills to the cap")

	now = now.Add(time.Second)
	cache.put(keyFor(secretValueCacheMax), map[string][]byte{"TOKEN": []byte("value")})
	c.Eq(secretValueCacheMax, cache.len(), "one more entry must not grow the cache past its cap")
	_, oldest := cache.get(keyFor(0))
	c.False(oldest, "the oldest entry is the one evicted")
	_, newest := cache.get(keyFor(secretValueCacheMax))
	c.True(newest, "the entry just installed is kept")
}

// TestSecretResolveUnknownChildSharesTheRefusalText pins the one refusal for a
// child whose namespace cannot be read at all, and that it names no child.
func TestSecretResolveUnknownChildSharesTheRefusalText(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"all"})
	f.putSealedSecret(t, "github", "", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})

	// No live row, so no owner and no chain: the child id must not reach the text.
	r := newSecretResolver(f.c, "c_never_existed")
	r.plane = f.plane
	r.target = f.r.target

	_, _, _, err := r.Resolve(context.Background(), "", []string{"github"})
	c.Error(err, "an unknown child must be refused")
	c.Eq(`unknown secret "github"; available: none`, err.Error(),
		"the refusal is the shared unknown text and names no child")

	_, listErr := r.List(context.Background())
	c.Error(listErr, "List must refuse an unknown child too")
	c.NotStrContains(listErr.Error(), "c_never_existed", "the refusal names no child")
}

// TestSecretListFiltersByChain pins secret_list's content: only the names the
// child's whole chain allows, with their env names, and a Vault definition
// listed but marked.
func TestSecretListFiltersByChain(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSecretResolveFixture(t, []string{"github", "staging-*"})
	f.putSealedSecret(t, "github", "GitHub token", []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		map[string]string{"token": "ghp_secret_value"})
	f.putSealedSecret(t, "staging-db", "Staging database",
		[]secrets.Field{{Key: "user", Env: "PGUSER", Scrub: false}, {Key: "password", Env: "PGPASSWORD", Scrub: true}},
		map[string]string{"user": "rafiki", "password": "pg_secret_value"})
	f.putSealedSecret(t, "npm", "npm token", []secrets.Field{{Key: "token", Env: "NPM_TOKEN", Scrub: true}},
		map[string]string{"token": "npm_secret_value"})
	_, err := f.st.PutDefinition(context.Background(), f.owner, secrets.Definition{
		Name:   "staging-vault",
		Source: secrets.SourceVault,
		Path:   "kv/rafiki/staging-vault",
		Fields: []secrets.Field{{Key: "user", Env: "VAULT_USER", Scrub: false}},
	})
	c.NoError(err, "PutDefinition(vault)")

	infos, err := f.r.List(context.Background())
	c.NoError(err)
	names := make([]string, 0, len(infos))
	for _, info := range infos {
		names = append(names, info.Name)
	}
	c.EqDiff([]string{"github", "staging-db", "staging-vault"}, names,
		"only the chain's names, sorted, with the Vault one included")

	byName := map[string]tools.SecretInfo{}
	for _, info := range infos {
		byName[info.Name] = info
	}
	c.EqDiff([]string{"PGUSER", "PGPASSWORD"}, byName["staging-db"].Env, "env names in field order")
	c.True(byName["staging-vault"].Vault, "a Vault definition is marked")
	c.False(byName["github"].Vault, "a sealed definition is not")
	c.Eq("GitHub token", byName["github"].Description)
}

// TestMCPFaceBashResolvesSecrets pins the face's wiring: the Claude-shaped
// Bash declares the argument, a call naming a secret reaches the daemon's
// resolver (here refused, because the fixture child has no owner), and the
// executor never runs the command. An ordinary Bash call still reaches it, so
// the decorator cannot be satisfied by breaking every call.
func TestMCPFaceBashResolvesSecrets(t *testing.T) {
	c := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	exec := &fakeExec{id: "e-1"}
	req := mcpWorkspaceChildRequest(t, face, protocol.WorkspaceToolsRafiki, newFakeBinder(exec))
	cs := mcpConnect(t, face.getServer(req))

	byName := mcpToolsByName(t, cs)
	bash, ok := byName["Bash"]
	c.Require().True(ok, "the rafiki-mode child must be served Bash (has %v)", sortedToolNames(byName))
	c.Contains(sortedToolNames(byName), "secret_list", "the face serves secret_list to a child with a resolver")

	raw, err := json.Marshal(bash.InputSchema)
	c.NoError(err, "marshal Bash schema")
	var schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	c.NoError(json.Unmarshal(raw, &schema))
	c.HasKey(schema.Properties, "secrets", "Bash must declare the secrets argument")

	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "Bash",
		Arguments: map[string]any{"command": "echo hi", "secrets": []string{"github"}},
	})
	c.Require().NoError(err, "CallTool")
	c.True(res.IsError, "an unresolvable secret must fail the call: %v", res)
	c.StrContains(mcpErrorText(t, res), `unknown secret "github"`, "the daemon's resolver answered, not the executor")
	c.Eq(0, exec.calls, "nothing may run when the secret cannot be resolved")

	res, err = cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "Bash",
		Arguments: map[string]any{"command": "echo hi"},
	})
	c.Require().NoError(err, "CallTool")
	c.False(res.IsError, "an ordinary Bash call must still run: %v", res)
	c.Eq(1, exec.calls, "the ordinary call reached the executor")
}

// TestSecretResolveFundiChildCarriesTheResolver pins the fundi wiring: a child
// with an executor gets a resolver bound to its own daemon-stamped id, and a
// daemon with no executor pool gets none (there is no bash to use a name, so a
// resolver could only refuse).
func TestSecretResolveFundiChildCarriesTheResolver(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.execPool = &fakePool{}
	ctrl.execStore = &fakeExecStore{execs: map[string]executors.Executor{}}
	req := baseRequest()
	req.Cwd = ""
	var warnings []string
	ro, err := ctrl.agentRuntimeOptionsFor(req, "c1", false, "brent", "", "", "", &warnings)
	c.NoError(err)
	c.NotNil(ro.Executor, "a top-level spawn keeps the workspace tier even unbound")
	c.Require().NotNil(ro.Secrets, "a fundi child with an executor must carry a secret resolver")
	r, ok := ro.Secrets.(*secretResolver)
	c.Require().True(ok, "got %T", ro.Secrets)
	c.Eq("c1", r.childID, "the resolver is bound to the child, never to a tool argument")

	bare := newTestController(t)
	ro, err = bare.agentRuntimeOptionsFor(req, "c1", false, "brent", "", "", "", &warnings)
	c.NoError(err)
	c.Nil(ro.Executor, "no pool means no workspace tier")
	c.Nil(ro.Secrets, "no pool means no resolver")
}

// TestMCPFaceToolFailureIsScrubbed pins the face's half of the failure scrub:
// a tool that fails on this surface hands its text to the model, and the
// owner's values must not ride along. The executor's own response is scrubbed
// by the pool; this is the daemon-side failure the fundi runtime covers through
// Registry.SetScrub and the face needs its own path for.
func TestMCPFaceToolFailureIsScrubbed(t *testing.T) {
	c := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	ctrl := face.controller()
	exec := &fakeExec{id: "e-1", errs: []error{errors.New("command failed with ghp_secret_value in its message")}}
	req := mcpWorkspaceChildRequest(t, face, protocol.WorkspaceToolsRafiki, newFakeBinder(exec))
	ctrl.secrets.scrubbers = map[string]secretScrubEntry{
		"u-owner": {
			scrubber: scrub.New([]scrub.Value{{Name: "github", Field: "token", Value: []byte("ghp_secret_value")}}),
			builtAt:  time.Now(),
		},
	}
	cs := mcpConnect(t, face.getServer(req))

	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "Bash",
		Arguments: map[string]any{"command": "echo hi"},
	})
	c.Require().NoError(err, "CallTool")
	c.True(res.IsError, "the executor's failure must reach the model as an error: %v", res)
	text := mcpErrorText(t, res)
	c.NotStrContains(text, "ghp_secret_value", "the owner's value must not reach the model")
	c.StrContains(text, "[secret:github.token]", "the value is replaced with the scrub marker")
}

// failingProbeTool is a face tool that always fails with err, for the scrub
// decorator's error-chain rules.
type failingProbeTool struct{ err error }

func (t failingProbeTool) Name() string              { return "probe" }
func (t failingProbeTool) Description() string       { return "probe" }
func (t failingProbeTool) InputSchema() tools.Schema { return tools.Schema{Type: "object"} }
func (t failingProbeTool) Execute(context.Context, tools.ToolInput) (tools.ToolResult, error) {
	return tools.ToolResult{}, t.err
}

// TestMCPFaceScrubbedFailureKeepsTheErrorChain pins the decorator's contract:
// a failure the scrubber left alone is the tool's own error, unchanged, and a
// scrubbed one still unwraps to it.
func TestMCPFaceScrubbedFailureKeepsTheErrorChain(t *testing.T) {
	c := assert.NewAborting(t)
	sentinel := errors.New("executor failed")
	scrubber := func(s string) string {
		return strings.ReplaceAll(s, "ghp_secret_value", "[secret:github.token]")
	}

	unchanged := scrubbedFailureTool{Tool: failingProbeTool{err: sentinel}, scrub: scrubber}
	_, err := unchanged.Execute(context.Background(), nil)
	c.True(errors.Is(err, sentinel), "an untouched failure must come back as the tool's own error")
	c.Eq("executor failed", err.Error(), "and with its own text")

	changed := scrubbedFailureTool{
		Tool:  failingProbeTool{err: fmt.Errorf("run failed with ghp_secret_value: %w", sentinel)},
		scrub: scrubber,
	}
	_, err = changed.Execute(context.Background(), nil)
	c.Require().NotNil(err, "a scrubbed failure is still an error")
	c.NotStrContains(err.Error(), "ghp_secret_value", "the value must not reach the model")
	c.StrContains(err.Error(), "[secret:github.token]", "the scrubbed text is the message")
	c.True(errors.Is(err, sentinel), "the chain still reaches the tool's own error")
}

// executorsRow is one live executor row for the fake plane.
func executorsRow(id, owner string) executors.Executor {
	return executors.Executor{ID: id, OwnerUserID: owner}
}

// A definition secret resolution with no child identity (a test connection)
// refuses a dynamic Vault path before any Vault work, naming the fix.
func TestResolveSecretFieldsRefusesDynamicVaultForTestConnection(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newSecretResolveFixture(t, nil)
	f.c.secrets.vault = &vaultRuntime{}
	_, err := f.st.PutDefinition(context.Background(), f.owner, secrets.Definition{
		Name: "dyn", Description: "dynamic", Source: secrets.SourceVault,
		Path: "database/creds/staging", AllFields: true,
	})
	ck.NoError(err, "put Vault secret definition")
	_, err = f.c.resolveSecretFields(context.Background(), secrets.ChildIdentity{Owner: f.owner},
		[]mcpdefs.SecretRef{{Name: "dyn", Field: "password"}})
	ck.Require().Error(err, "a dynamic Vault secret was resolved for a test connection")
	ck.Eq("this server uses a dynamic Vault secret; start an agent to test it", err.Error(), "refusal text")
}
