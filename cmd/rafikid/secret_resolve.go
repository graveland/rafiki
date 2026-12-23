// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/vault"
)

// secretUnavailable is the one refusal for a child whose secret namespace
// cannot be read at all: an unknown child, an ownerless child, a child with no
// live root row, and a daemon with no secret store. It names neither the child
// nor the reason, because the model has no use for either and the difference
// is not its business.
const secretUnavailable = "secrets are not available to this agent"

// secretExecutorPlane is the part of the executor pool the secrets path reads.
// It is deliberately narrow: the resolver asks who an executor serves and
// whether it applies a call's environment, and nothing else about the pool.
type secretExecutorPlane interface {
	Live() []execpool.LiveExecutor
	OwnerOf(executorID string) string
	SupportsCallEnv(executorID string) bool
}

// secretResolver is the daemon's tools.SecretResolver. It is bound to ONE
// child at construction, the same rule every other per-child binding follows
// (the spawner, the parent reporter, the schedule binding): the child id is
// daemon-stamped and never arrives as a tool argument, so a model cannot name
// somebody else's namespace.
type secretResolver struct {
	c       *Controller
	childID string
	plane   secretExecutorPlane
	// cache holds this daemon's resolved values. It is shared by every
	// resolver of the same Controller, so a value resolved for one child is
	// visible only under that child's own key.
	cache *secretValueCache
	// target resolves the executor a call names. nil means the controller's own
	// resolution through the child's binding, which is the production path; a
	// test supplies its own so the resolver's rules can be read without a
	// binder.
	target func(ctx context.Context, childID, named string) (id, name string, err error)
}

var _ tools.SecretResolver = (*secretResolver)(nil)

// newSecretResolver binds the daemon's resolver to one child. A nil Controller
// or a nil pool leaves the resolver refusing rather than panicking: a daemon
// without an executor pool can never deliver a value, so every call that names
// a secret must fail there.
func newSecretResolver(c *Controller, childID string) *secretResolver {
	r := &secretResolver{c: c, childID: childID, plane: c.secretExecutorPlane()}
	if c != nil {
		r.cache = c.secretValueCache()
	}
	return r
}

// secretExecutorPlane returns the pool view the resolver needs, or nil when
// this daemon has no pool.
func (c *Controller) secretExecutorPlane() secretExecutorPlane {
	if c == nil {
		return nil
	}
	if c.execPoolConn != nil {
		return c.execPoolConn
	}
	if p, ok := c.execPool.(secretExecutorPlane); ok {
		return p
	}
	return nil
}

// Resolve turns the names one bash call named into that call's environment.
//
// Every refusal happens BEFORE anything runs: a command that starts with an
// empty credential fails in a way the model reads as a broken tool rather than
// as a name it may not use.
func (r *secretResolver) Resolve(ctx context.Context, executorID string, names []string) (map[string]string, string, string, error) {
	names = uniqueSecretNames(names)
	if len(names) == 0 {
		return nil, "", "", nil
	}
	child := r.child(ctx)
	st := r.store()
	owner, chain, err := r.chain(ctx, child)
	if err != nil || owner == "" || st == nil {
		return nil, "", "", unknownSecretRefusal(names[0], nil)
	}
	if root, halted := r.c.budgetHalted(child); halted {
		return nil, "", "", fmt.Errorf("this agent is over its budget on %s: no secret is resolved while it is halted; a raised budget lifts this", root)
	}

	defs, err := st.ListDefinitions(ctx, owner)
	if err != nil {
		return nil, "", "", fmt.Errorf("secrets are not available: %w", err)
	}
	live := make(map[string]secrets.Definition, len(defs))
	versions := make(map[string]int64, len(defs))
	available := make([]string, 0, len(defs))
	for _, d := range defs {
		live[d.Name] = d
		versions[d.ID] = d.Version
		if secrets.ChainAllows(chain, d.Name) {
			available = append(available, d.Name)
		}
	}
	sort.Strings(available)

	// Every call re-reads the live definitions, so an edit reaches the next
	// call and a tombstone is refused even when a value is cached. The prune
	// runs BEFORE the name check: a request for a deleted name must still drop
	// the value cached under it.
	r.prune(child, versions)
	wanted := make([]secrets.Definition, 0, len(names))
	for _, name := range names {
		d, ok := live[name]
		if !ok || !secrets.ChainAllows(chain, name) {
			return nil, "", "", unknownSecretRefusal(name, available)
		}
		wanted = append(wanted, d)
	}

	execID, execName, err := r.targetExecutor(ctx, child, executorID)
	if err != nil {
		return nil, "", "", err
	}
	if err := r.checkExecutor(execID, execName, owner); err != nil {
		return nil, "", "", err
	}
	for _, d := range wanted {
		if d.Source == secrets.SourceVault && r.vaultRuntime() == nil {
			return nil, "", "", fmt.Errorf("secret %q uses Vault, which is not configured on this daemon", d.Name)
		}
	}
	if err := secrets.EnvConflicts(wanted); err != nil {
		return nil, "", "", fmt.Errorf("cannot use these secrets together: %w", err)
	}

	env := make(map[string]string, len(wanted))
	parts := make([]string, 0, len(wanted))
	for _, d := range wanted {
		values, err := r.values(ctx, child, owner, d)
		if err != nil {
			return nil, "", "", err
		}
		for name, value := range values {
			env[name] = string(value)
		}
		parts = append(parts, strings.Join(headerEnvNames(d, values), " ")+" ("+d.Name+")")
	}
	return env, "env: " + strings.Join(parts, ", "), owner, nil
}

// List returns the definitions this child's chain allows, with the env names
// each sets. A Vault definition is listed and marked only while no Vault
// runtime is configured: the marker renders as "vault (not configured)", and
// hiding the name would tell the model that a definition the operator wrote
// does not exist.
func (r *secretResolver) List(ctx context.Context) ([]tools.SecretInfo, error) {
	child := r.child(ctx)
	st := r.store()
	owner, chain, err := r.chain(ctx, child)
	if err != nil || owner == "" || st == nil {
		return nil, errors.New(secretUnavailable)
	}
	defs, err := st.ListDefinitions(ctx, owner)
	if err != nil {
		return nil, fmt.Errorf("secrets are not available: %w", err)
	}
	out := make([]tools.SecretInfo, 0, len(defs))
	vaultReady := r.vaultRuntime() != nil
	for _, d := range defs {
		if !secrets.ChainAllows(chain, d.Name) {
			continue
		}
		out = append(out, tools.SecretInfo{
			Name:        d.Name,
			Description: d.Description,
			Env:         envNames(d),
			Vault:       d.Source == secrets.SourceVault && !vaultReady,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// checkExecutor re-checks at use time what selection already decided: the
// executor is connected, serves this child's owner, and applies a call's
// environment. Selection binds an owned child only to its owner's executors,
// but a value is worth more than that inference, and an executor that silently
// drops the field would run the command with whatever ambient credential the
// machine has.
func (r *secretResolver) checkExecutor(execID, execName, owner string) error {
	if execName == "" {
		execName = execID
	}
	if r.plane == nil {
		return errors.New("secrets are not available: this daemon has no executor pool")
	}
	live := false
	for _, le := range r.plane.Live() {
		if le.Executor.ID == execID {
			live = true
			break
		}
	}
	if !live {
		return fmt.Errorf("executor %s is not connected; secrets are refused until it reconnects", execName)
	}
	if got := r.plane.OwnerOf(execID); got != owner {
		return fmt.Errorf("executor %s is not owned by this agent's owner, so it cannot receive its secrets", execName)
	}
	if !r.plane.SupportsCallEnv(execID) {
		return fmt.Errorf("executor %s does not support secrets; upgrade it", execName)
	}
	return nil
}

// targetExecutor resolves the executor the call names to the one it will run
// on, through the child's binding: the same decision the call itself makes, so
// a refusal here is a refusal the call would get anyway.
func (r *secretResolver) targetExecutor(ctx context.Context, child, named string) (string, string, error) {
	if r.target != nil {
		return r.target(ctx, child, named)
	}
	return r.c.resolveCallExecutor(ctx, child, named)
}

// resolveCallExecutor is the production target resolution. A named executor is
// resolved through the child's own binding (its display name or its id), and an
// omitted one through the call's own target, exactly as the following Execute
// will.
func (c *Controller) resolveCallExecutor(ctx context.Context, childID, named string) (string, string, error) {
	be := c.boundExecutorFor(childID)
	if be == nil {
		return "", "", errors.New("secrets are not available: this agent has no executor")
	}
	if named != "" {
		if t := tools.ExecutorTargetFrom(ctx); t == nil || t.Requested != named {
			ctx = tools.WithExecutorTarget(ctx, &tools.ExecutorTarget{Requested: named})
		}
	}
	id, _, err := be.resolve(ctx)
	if err != nil {
		return "", "", err
	}
	return id, be.binder.DisplayName(id), nil
}

// chain reads the child's owner and secret chain. Every way it can fail (an
// unknown child, an ownerless child, no live root row, no lineage source) is
// one refusal, so the answer is not an oracle for what exists above this
// agent.
func (r *secretResolver) chain(ctx context.Context, child string) (string, [][]string, error) {
	if r.c == nil || child == "" {
		return "", nil, errors.New(secretUnavailable)
	}
	return r.c.secretChain(ctx, child)
}

func (r *secretResolver) store() *secretsdb.Store {
	if r.c == nil || r.c.secrets.store == nil {
		return nil
	}
	return r.c.secrets.store
}

// child is the daemon-stamped id this resolver was built for, falling back to
// the id a bound executor put on the call. The fallback exists for a caller
// that reaches Resolve with an already-attributed context (a job exit path);
// the binding is what a tool call uses.
func (r *secretResolver) child(ctx context.Context) string {
	if r.childID != "" {
		return r.childID
	}
	return execpool.OwnerFrom(ctx)
}

// values returns one definition's env values. A sealed definition comes from
// this child's cache when the definition's version is unchanged and the entry is
// still fresh. The key carries the version, so a moved definition is a different
// entry rather than a stale one; prune drops the superseded entries on the same
// call that observes the move.
//
// A Vault definition never uses this cache: a dynamic value's cache is its
// vault_resolution row, and a static read must reach Vault on every call so a
// rotation is seen.
func (r *secretResolver) values(ctx context.Context, child, owner string, d secrets.Definition) (map[string][]byte, error) {
	if d.Source == secrets.SourceVault {
		vr := r.vaultRuntime()
		if vr == nil {
			return nil, fmt.Errorf("secret %q uses Vault, which is not configured on this daemon", d.Name)
		}
		return vr.resolve(ctx, r.vaultIdentity(child, owner), d)
	}
	key := secretResolveKey{ChildID: child, DefinitionID: d.ID, Version: d.Version}
	if cached, ok := r.cache.get(key); ok {
		return cached, nil
	}
	values, err := r.store().Values(ctx, owner, d)
	if err != nil {
		return nil, fmt.Errorf("secret %q: %w", d.Name, err)
	}
	r.cache.put(key, values)
	return values, nil
}

// vaultRuntime is the Controller's Vault source, or nil when this daemon has
// none. Every Vault branch reads it here so "configured" has one definition.
func (r *secretResolver) vaultRuntime() *vaultRuntime {
	if r.c == nil {
		return nil
	}
	return r.c.secrets.vault
}

// vaultIdentity is the child's daemon-stamped identity for a Vault login: its
// owner from the secret chain, its root from the lineage, and the preset that
// spawned it from its stored row. None of it comes from a tool argument, so a
// model cannot put a different owner into the JWT the login role trusts.
func (r *secretResolver) vaultIdentity(child, owner string) secrets.ChildIdentity {
	id := secrets.ChildIdentity{ChildID: child, Owner: owner}
	if r.c == nil || r.c.st == nil {
		return id
	}
	id.RootID = r.c.st.RootOf(child)
	if snap, ok := r.c.st.Get(child); ok {
		id.Preset = snap.Labels["rafiki/preset"]
	}
	return id
}

// headerEnvNames is what the result header names for one definition: the env
// names it sets. A Vault definition's declared fields keep their order, and any
// generated all-fields name follows in sorted order, because the header must
// report what actually reached the call and never a value.
func headerEnvNames(d secrets.Definition, values map[string][]byte) []string {
	names := envNames(d)
	if d.Source != secrets.SourceVault {
		return names
	}
	seen := make(map[string]bool, len(names))
	out := make([]string, 0, len(values))
	for _, n := range names {
		if _, ok := values[n]; ok && !seen[n] {
			out = append(out, n)
			seen[n] = true
		}
	}
	extra := make([]string, 0, len(values))
	for n := range values {
		if !seen[n] {
			extra = append(extra, n)
		}
	}
	sort.Strings(extra)
	return append(out, extra...)
}

// prune drops this child's cached resolutions for a definition whose version
// moved and for a definition that is gone. versions is every LIVE definition
// of the owner, so an entry missing from it names a tombstoned row.
func (r *secretResolver) prune(child string, versions map[string]int64) {
	r.cache.drop(func(key secretResolveKey) bool {
		if key.ChildID != child {
			return false
		}
		version, live := versions[key.DefinitionID]
		return !live || version != key.Version
	})
}

// secretValueCacheTTL is how long one resolved definition's values stay usable.
// It is the backstop for the one thing the version check cannot see: a value
// written under a definition whose version this daemon never observed (a
// sibling daemon's write lands in the same row, and this cache is memory). Ten
// minutes also bounds how long a plaintext a child no longer needs sits in this
// process, which is what the TTL is really for.
const secretValueCacheTTL = 10 * time.Minute

// secretValueCacheMax bounds how many resolutions one daemon keeps. A closed
// child never resolves again, so nothing would ever prune its entries: the cap
// is what keeps a long-lived daemon's memory bounded no matter how many
// children resolved a value and then went away. The oldest entry goes first.
const secretValueCacheMax = 4096

// secretValueCache is the daemon's in-memory cache of resolved definition
// values, one per Controller.
//
// The values live in c.secrets.resolved, under c.secrets.resolveMu, exactly as
// the secrets state declares them; this type owns the AGE of each entry and the
// two bounds that age alone cannot express. A bare map of plaintext maps has no
// way to expire an entry whose child is gone, which is why the timestamps and
// the cap live here rather than being folded into the map.
type secretValueCache struct {
	// mu and values are the controller's own state, borrowed so one lock
	// guards both maps and the two can never disagree about what is cached.
	mu     *sync.Mutex
	values map[secretResolveKey]map[string][]byte
	seen   map[secretResolveKey]time.Time
	// now is time.Now except in tests, which need to age an entry without
	// waiting ten minutes.
	now func() time.Time
}

// secretValueCaches holds one cache per Controller. The controller owns the
// values map, but it has no field for this type (secrets_state.go is shared
// with another task), so the timestamps are kept beside it, keyed by the
// controller that owns them. Two controllers in one process therefore never
// share plaintext.
//
// An entry keeps its controller reachable for the process's life. That is the
// daemon's own lifetime in production (one Controller per daemon), and in a
// test it is one small empty map per controller built: a bounded cost, paid for
// the property that a closed child's values are the cache's to expire rather
// than a goroutine's to remember.
var secretValueCaches sync.Map // *Controller -> *secretValueCache

func (c *Controller) secretValueCache() *secretValueCache {
	if v, ok := secretValueCaches.Load(c); ok {
		return v.(*secretValueCache)
	}
	cache := &secretValueCache{
		mu:     &c.secrets.resolveMu,
		values: c.secrets.resolved,
		seen:   make(map[secretResolveKey]time.Time),
		now:    time.Now,
	}
	actual, _ := secretValueCaches.LoadOrStore(c, cache)
	return actual.(*secretValueCache)
}

// get returns the values for key when the entry exists and is younger than the
// TTL. An expired entry is removed, so the next resolve reads the store.
func (c *secretValueCache) get(key secretResolveKey) (map[string][]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	values, ok := c.values[key]
	if !ok {
		return nil, false
	}
	at, stamped := c.seen[key]
	if !stamped || c.now().Sub(at) >= secretValueCacheTTL {
		delete(c.values, key)
		delete(c.seen, key)
		return nil, false
	}
	return values, true
}

// put installs one resolution, evicting the oldest entry first when the cap is
// reached. An existing key is replaced in place and does not evict.
func (c *secretValueCache) put(key secretResolveKey, values map[string][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.values == nil {
		// The controller's map is created with its state; this only covers a
		// controller a test built by hand.
		c.values = make(map[secretResolveKey]map[string][]byte)
	}
	if _, exists := c.values[key]; !exists && len(c.values) >= secretValueCacheMax {
		c.evictOldestLocked()
	}
	c.values[key] = values
	c.seen[key] = c.now()
}

// drop removes every entry match selects, keeping the two maps in step.
func (c *secretValueCache) drop(match func(secretResolveKey) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.values {
		if !match(key) {
			continue
		}
		delete(c.values, key)
		delete(c.seen, key)
	}
}

// evictOldestLocked removes the entry with the earliest stamp. Callers hold mu.
func (c *secretValueCache) evictOldestLocked() {
	var (
		oldestKey secretResolveKey
		oldestAt  time.Time
		found     bool
	)
	for key := range c.values {
		at, ok := c.seen[key]
		if ok && (!found || at.Before(oldestAt)) {
			oldestKey, oldestAt, found = key, at, true
		}
	}
	if !found {
		// No stamps at all (a cache that never saw a put): drop an arbitrary
		// entry rather than grow past the cap.
		for key := range c.values {
			oldestKey = key
			break
		}
	}
	delete(c.values, oldestKey)
	delete(c.seen, oldestKey)
}

// len is the number of cached resolutions, for tests and diagnostics.
func (c *secretValueCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.values)
}

// unknownSecretRefusal is the ONE text for an unknown name and an ungranted
// one, so the error cannot be used to discover which names exist. The
// available list is what this child may use, which is what makes the refusal
// actionable without leaking another agent's namespace.
func unknownSecretRefusal(name string, available []string) error {
	list := "none"
	if len(available) > 0 {
		list = strings.Join(available, ", ")
	}
	return fmt.Errorf("unknown secret %q; available: %s", name, list)
}

// envNames is a definition's env variable names in the order its fields
// declare them, which is the order the header prints.
func envNames(d secrets.Definition) []string {
	out := make([]string, 0, len(d.Fields))
	for _, f := range d.Fields {
		out = append(out, f.Env)
	}
	return out
}

// uniqueSecretNames drops repeats while keeping the request's order, so the
// header reads in the order the model asked and one repeated name costs one
// resolve.
func uniqueSecretNames(names []string) []string {
	seen := make(map[string]bool, len(names))
	out := make([]string, 0, len(names))
	for _, name := range names {
		if seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	return out
}

// resolveSecretFields resolves the secret fields one MCP definition references
// into their values. It reads the owner's live secret definitions directly and
// does NOT consult the child's secret chain: writing the definition is the
// owner's authorisation to use its secrets. A missing secret or field is
// secret "<name>" has no field "<field>".
//
// With an empty ChildID (a test connection) a Vault definition is read through
// an owner login for a KV v2 path only; any other path is refused because a
// dynamic read would mint a lease with no child to end it.
func (c *Controller) resolveSecretFields(ctx context.Context, identity secrets.ChildIdentity, refs []mcpdefs.SecretRef) (map[mcpdefs.SecretRef]string, error) {
	out := make(map[mcpdefs.SecretRef]string, len(refs))
	if len(refs) == 0 {
		return out, nil
	}
	store := c.secrets.store
	if store == nil {
		return nil, errors.New("secrets are not available on this daemon")
	}
	owner := identity.Owner
	var names []string
	byName := make(map[string][]mcpdefs.SecretRef)
	for _, ref := range refs {
		if _, seen := byName[ref.Name]; !seen {
			names = append(names, ref.Name)
		}
		byName[ref.Name] = append(byName[ref.Name], ref)
	}
	for _, name := range names {
		group := byName[name]
		def, err := store.GetLive(ctx, owner, name)
		if err != nil {
			if errors.Is(err, secretsdb.ErrNotFound) {
				return nil, fmt.Errorf("secret %q has no field %q", name, group[0].Field)
			}
			return nil, fmt.Errorf("secret %q: %w", name, err)
		}
		envs := make([]string, len(group))
		for i, ref := range group {
			env, ok := secretFieldEnv(def, ref.Field)
			if !ok {
				return nil, fmt.Errorf("secret %q has no field %q", name, ref.Field)
			}
			envs[i] = env
		}
		var values map[string][]byte
		if def.Source == secrets.SourceVault {
			values, err = c.mcpVaultSecretValues(ctx, identity, def)
			if err != nil {
				return nil, err
			}
		} else {
			values, err = store.Values(ctx, owner, def)
			if err != nil {
				return nil, fmt.Errorf("secret %q: %w", name, err)
			}
		}
		for i, ref := range group {
			value, ok := values[envs[i]]
			if !ok {
				return nil, fmt.Errorf("secret %q has no field %q", name, ref.Field)
			}
			out[ref] = string(value)
		}
	}
	return out, nil
}

// secretFieldEnv maps a secret field key to the env name its value is exposed
// as: the definition's declared mapping, or the generated spelling for an
// unlisted key of a Vault AllFields definition.
func secretFieldEnv(def secrets.Definition, key string) (string, bool) {
	for _, f := range def.Fields {
		if f.Key == key {
			return f.Env, true
		}
	}
	if def.Source == secrets.SourceVault && def.AllFields {
		return secrets.GeneratedEnv(def.Name, key), true
	}
	return "", false
}

// mcpVaultSecretValues resolves one Vault definition for an MCP definition's
// connection. A child's identity goes through the normal per-child resolver; a
// test connection (no child id) reads a KV v2 path through an owner login and
// refuses every other path.
func (c *Controller) mcpVaultSecretValues(ctx context.Context, identity secrets.ChildIdentity, def secrets.Definition) (map[string][]byte, error) {
	vr := c.secrets.vault
	if vr == nil {
		return nil, fmt.Errorf("secret %q uses Vault, which is not configured on this daemon", def.Name)
	}
	if identity.ChildID != "" {
		values, err := vr.resolve(ctx, identity, def)
		if err != nil {
			return nil, fmt.Errorf("secret %q: %w", def.Name, err)
		}
		return values, nil
	}
	if !vault.IsKVv2Path(def.Path) {
		return nil, errors.New("this server uses a dynamic Vault secret; start an agent to test it")
	}
	return c.resolveVaultKVForOwner(ctx, vr, identity.Owner, def)
}

// resolveVaultKVForOwner reads one KV v2 definition for a test connection with
// an owner login (no child identity), stores the static resolution so the
// owner's scrubber learns it, and revokes the login token on every exit path.
func (c *Controller) resolveVaultKVForOwner(ctx context.Context, vr *vaultRuntime, owner string, def secrets.Definition) (map[string][]byte, error) {
	if vr.invalidate == nil {
		return nil, fmt.Errorf("secret %q: Vault is not attached to this daemon", def.Name)
	}
	if owner == "" {
		return nil, fmt.Errorf("secret %q: no owner to resolve for", def.Name)
	}
	jwt, err := vr.signer.Sign(vault.Claims{Issuer: vr.issuer, Audience: vr.audience, Owner: owner}, time.Now())
	if err != nil {
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	}
	tok, err := vr.client.Login(ctx, jwt)
	if err != nil {
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	}
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), vaultOrphanRevokeTimeout)
		defer cancel()
		if rerr := vr.client.RevokeSelf(rctx, tok.Value); rerr != nil {
			slog.Warn("vault: revoke test-connection login token failed", "owner", owner, "error", rerr)
		}
	}()
	sec, err := vr.client.Read(ctx, tok.Value, def.Path, def.KVVersion)
	if err != nil {
		if vault.IsForbidden(err) {
			return nil, fmt.Errorf("secret %q: Vault denied %s for this owner", def.Name, def.Path)
		}
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	}
	if sec.LeaseID != "" {
		vr.revokeUnstoredLease(tok.Value, "test", def.Name, sec.LeaseID)
		return nil, errors.New("this server uses a dynamic Vault secret; start an agent to test it")
	}
	values, scrubbed, err := vaultFieldValues(def, sec.Data)
	if err != nil {
		return nil, err
	}
	if vr.store != nil {
		if err := vr.store.PutStatic(ctx, owner, def.ID, def.Version, values, scrubbed); err != nil {
			return nil, fmt.Errorf("secret %q: %w", def.Name, err)
		}
	}
	vr.invalidate(owner)
	return values, nil
}
