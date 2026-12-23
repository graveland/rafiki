// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providerkeysdb"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/users"
)

// providerKeyCacheTTL is how long one opened key value is trusted without
// re-reading the store. It covers a write made through another daemon sharing
// the database; a local write drops the entry immediately.
const providerKeyCacheTTL = 30 * time.Second

// providerKeyStaleTTL bounds how old a cached value may be while the store is
// failing. Past it a request fails rather than spending a value nobody can
// vouch for anymore.
const providerKeyStaleTTL = 5 * time.Minute

// errProviderKeysUnavailable means the daemon has no store behind provider keys.
// Central keys still resolve because they come from the provider registry.
var errProviderKeysUnavailable = errors.New("provider key storage is unavailable: the daemon has no database")

// errProviderKeysNeedOwner is the refusal for naming a user key without an owner.
var errProviderKeysNeedOwner = errors.New("provider keys require an owned agent")

// providerKeyStore is the slice of the Postgres provider key store this daemon
// uses. It is an interface so the daemon's tests can inject failures and values
// without a database; *providerkeysdb.Store is the production implementation.
type providerKeyStore interface {
	Put(ctx context.Context, owner, provider, name, value string, makeDefault bool) (providerkeys.Row, error)
	List(ctx context.Context, owner string) ([]providerkeys.Row, error)
	SetDefault(ctx context.Context, owner, provider, name string) error
	Delete(ctx context.Context, owner, provider, name string) error
	DeleteOwner(ctx context.Context, owner string) error
	Open(ctx context.Context, ref providerkeys.Ref) (value string, version int64, err error)
	OpenAll(ctx context.Context, owner string) ([]string, error)
	BackgroundEnabled(ctx context.Context, owner string) (bool, error)
	SetBackground(ctx context.Context, owner string, on bool) error
}

var _ providerKeyStore = (*providerkeysdb.Store)(nil)

// providerKeyCacheKey identifies one opened key value.
type providerKeyCacheKey struct {
	owner    string
	provider string
	name     string
}

// providerKeyCacheEntry is one cached value and when it was read.
type providerKeyCacheEntry struct {
	value     string
	fetchedAt time.Time
}

// providerKeys owns the daemon's provider-key selection and value resolution.
// Selection happens once at spawn (SelectAtSpawn); every request resolves its
// value through Value (SourceForChild and SourceFromContext), reading the
// child's current selection each time.
type providerKeys struct {
	store     providerKeyStore
	providers func() *providers.Set

	// snapshot returns the live child's current row. It is consulted on every
	// request so a settings change reaches the next request.
	snapshot func(childID string) (childstore.Snapshot, bool)
	// spawnSource resolves the source child a fork, tag fork, adoption or
	// schedule carry inherits its selection from.
	spawnSource func(ctx context.Context, owner string, req protocol.SpawnRequest) (string, error)
	// sourceRow reads a source child's owner and stored selection whether or
	// not the row is still live.
	sourceRow func(ctx context.Context, childID string) (owner string, keys map[string]string, ok bool, err error)
	// invalidate drops the owner's cached secret scrubber before a write
	// returns.
	invalidate func(owner string)

	now func() time.Time

	mu    sync.Mutex
	gen   uint64
	cache map[providerKeyCacheKey]providerKeyCacheEntry
}

// newProviderKeys builds the daemon's provider-key resolver over store and the
// provider registry. A nil store is allowed: central keys still resolve from
// the registry while user keys report the store unavailable.
func newProviderKeys(store providerKeyStore, prov func() *providers.Set) *providerKeys {
	return &providerKeys{
		store:     store,
		providers: prov,
		now:       time.Now,
		cache:     make(map[providerKeyCacheKey]providerKeyCacheEntry),
	}
}

func (k *providerKeys) providerSet() *providers.Set {
	if k == nil || k.providers == nil {
		return nil
	}
	return k.providers()
}

func (k *providerKeys) clock() time.Time {
	if k != nil && k.now != nil {
		return k.now()
	}
	return time.Now()
}

// providerTakesKey reports whether a provider uses an API key at all: a
// keyless provider and a ChatGPT-login provider do not.
func providerTakesKey(p providers.Provider) bool {
	return !p.Keyless() && p.Kind != providers.KindOpenAIResponsesChatGPT
}

// takesKeyProviders returns every configured provider that takes a key, in the
// registry's stable sorted order.
func (k *providerKeys) takesKeyProviders(set *providers.Set) []string {
	if set == nil {
		return nil
	}
	out := make([]string, 0, len(set.Providers))
	for _, name := range set.Names() {
		p, ok := set.Get(name)
		if ok && providerTakesKey(p) {
			out = append(out, name)
		}
	}
	return out
}

func (k *providerKeys) hasCentral(set *providers.Set, provider string) bool {
	if set == nil {
		return false
	}
	p, ok := set.Get(provider)
	if !ok || !providerTakesKey(p) {
		return false
	}
	return p.APIKey() != ""
}

// centralProviders returns the configured providers the daemon holds its own
// key for, sorted.
func (k *providerKeys) centralProviders() []string {
	set := k.providerSet()
	if set == nil {
		return nil
	}
	out := make([]string, 0)
	for _, name := range set.Names() {
		if k.hasCentral(set, name) {
			out = append(out, name)
		}
	}
	return out
}

// requireConfiguredProvider refuses an unknown provider, a keyless one or a
// ChatGPT-login one by name.
func (k *providerKeys) requireConfiguredProvider(provider string) (providers.Provider, error) {
	set := k.providerSet()
	if set == nil {
		return providers.Provider{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("unknown provider %q: no provider registry is configured", provider),
		}
	}
	p, ok := set.Get(provider)
	if !ok {
		return providers.Provider{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("unknown provider %q: it is not configured", provider),
		}
	}
	if p.Kind == providers.KindOpenAIResponsesChatGPT {
		return providers.Provider{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("provider %q uses a ChatGPT login and takes no API key", provider),
		}
	}
	if p.Keyless() {
		return providers.Provider{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("provider %q is keyless and takes no API key", provider),
		}
	}
	return p, nil
}

// validateSelectionShape checks every provider and name in sel is usable for a
// API-key selection. It does not check that a user key exists.
func (k *providerKeys) validateSelectionShape(sel map[string]string) error {
	if sel == nil {
		return nil
	}
	names := make([]string, 0, len(sel))
	for provider := range sel {
		names = append(names, provider)
	}
	sort.Strings(names)
	for _, provider := range names {
		if _, err := k.requireConfiguredProvider(provider); err != nil {
			return err
		}
		name := sel[provider]
		if name == providerkeys.Central {
			continue
		}
		if err := providerkeys.ValidName(name); err != nil {
			return &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: err.Error(),
			}
		}
	}
	return nil
}

// ownerlessKeyStoreProbe is a valid owner id that never has rows: listing its
// keys tells a reachable store from a failing one.
const ownerlessKeyStoreProbe = "00000000-0000-0000-0000-000000000000"

// readableKeys reads owner's stored key metadata once, returning each
// provider's default name and every stored name. A nil store leaves both nil.
func (k *providerKeys) readableKeys(ctx context.Context, owner string) (defaults map[string]string, available map[string]map[string]bool, err error) {
	if k.store == nil {
		return nil, nil, nil
	}
	listOwner := owner
	if listOwner == "" {
		// An ownerless spawn has no user keys, but a store outage must still
		// surface as Unavailable for every spawn. Probe with the nil UUID: it is
		// a valid owner id with no rows and reads no values.
		listOwner = ownerlessKeyStoreProbe
	}
	rows, err := k.store.List(ctx, listOwner)
	if err != nil {
		return nil, nil, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: fmt.Sprintf("provider keys are unavailable after a temporary store failure: %v", err),
			Err:     err,
		}
	}
	if owner == "" {
		return nil, nil, nil
	}
	defaults = make(map[string]string)
	available = make(map[string]map[string]bool)
	for _, r := range rows {
		if available[r.Provider] == nil {
			available[r.Provider] = make(map[string]bool)
		}
		available[r.Provider][r.Name] = true
		if r.Default {
			defaults[r.Provider] = r.Name
		}
	}
	return defaults, available, nil
}

func (k *providerKeys) validateExplicit(ctx context.Context, owner string, explicit map[string]string, available map[string]map[string]bool) error {
	if len(explicit) == 0 {
		return nil
	}
	if owner == "" {
		names := make([]string, 0, len(explicit))
		for provider, name := range explicit {
			if name != providerkeys.Central {
				return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: errProviderKeysNeedOwner.Error()}
			}
			names = append(names, provider)
		}
		sort.Strings(names)
		for _, provider := range names {
			if _, err := k.requireConfiguredProvider(provider); err != nil {
				return err
			}
		}
		return nil
	}
	if err := k.validateSelectionShape(explicit); err != nil {
		return err
	}
	providersList := make([]string, 0, len(explicit))
	for provider := range explicit {
		providersList = append(providersList, provider)
	}
	sort.Strings(providersList)
	for _, provider := range providersList {
		name := explicit[provider]
		if name == providerkeys.Central {
			continue
		}
		if available == nil {
			if k.store == nil {
				return &connectapi.ControllerError{
					Code:    protocol.ErrUnavailable,
					Message: errProviderKeysUnavailable.Error(),
					Err:     errProviderKeysUnavailable,
				}
			}
			return &connectapi.ControllerError{
				Code:    protocol.ErrUnavailable,
				Message: fmt.Sprintf("cannot read provider keys: %v", "owner metadata unavailable"),
			}
		}
		if !available[provider][name] {
			missing := &providerkeys.MissingError{Provider: provider, Name: name}
			return &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: missing.Error(),
				Err:     missing,
			}
		}
	}
	return nil
}

// SelectAtSpawn decides the child's provider-key selection once, at spawn. It
// validates the request's explicit selection and refuses a model whose own
// provider takes a key with nothing selected for it.
func (k *providerKeys) SelectAtSpawn(ctx context.Context, owner string, req protocol.SpawnRequest, parent *childstore.Snapshot, preset map[string]string) (providerkeys.Selection, error) {
	if k == nil {
		return nil, nil
	}
	set := k.providerSet()
	if set == nil {
		// No provider registry is configured (a bare unit fixture): there is
		// nothing to select or refuse against.
		return nil, nil
	}
	takesKey := k.takesKeyProviders(set)
	hasCentral := func(provider string) bool { return k.hasCentral(set, provider) }
	// The store is probed before every spawn, including a parented spawn that
	// copies its parent's map: a store outage must answer Unavailable for every
	// spawn. A nil store answers nil here and central still resolves.
	defaults, available, err := k.readableKeys(ctx, owner)
	if err != nil {
		return nil, err
	}

	isChild := req.ParentChildID != ""
	if isChild {
		if len(req.ProviderKeys) > 0 {
			// An explicit selection on a parented spawn would be silently
			// replaced by the parent's map and bill a key the caller did not
			// choose, so it is refused rather than ignored.
			return nil, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: "provider keys are inherited from the parent agent; remove provider_keys from a child spawn",
			}
		}
		var parentSel providerkeys.Selection
		if parent != nil {
			parentSel = parent.ProviderKeys
		}
		sel := providerkeys.Resolve(takesKey, parentSel, nil, nil, true, nil, hasCentral)
		dropUnresolvedCentral(sel, hasCentral)
		if err := k.ensureModelKey(req, set, sel); err != nil {
			return nil, err
		}
		return sel, nil
	}

	if owner == "" {
		if err := k.validateExplicit(ctx, owner, req.ProviderKeys, available); err != nil {
			return nil, err
		}
		sel := providerkeys.Resolve(takesKey, nil, nil, nil, false, nil, hasCentral)
		dropUnresolvedCentral(sel, hasCentral)
		if err := k.ensureModelKey(req, set, sel); err != nil {
			return nil, err
		}
		return sel, nil
	}

	if err := k.validateExplicit(ctx, owner, req.ProviderKeys, available); err != nil {
		return nil, err
	}
	if err := k.validateSelectionShape(preset); err != nil {
		return nil, err
	}

	var sourceSel providerkeys.Selection
	if k.spawnSource != nil {
		sourceID, err := k.spawnSource(ctx, owner, req)
		if err != nil {
			return nil, err
		}
		if sourceID != "" && k.sourceRow != nil {
			sourceOwner, keys, ok, err := k.sourceRow(ctx, sourceID)
			if err != nil {
				return nil, &connectapi.ControllerError{
					Code:    protocol.ErrUnavailable,
					Message: fmt.Sprintf("provider keys are unavailable after a temporary store failure: cannot read the source agent's provider keys: %v", err),
					Err:     err,
				}
			}
			if ok && sourceOwner == owner {
				if keys == nil {
					sourceSel = make(providerkeys.Selection, len(takesKey))
					for _, provider := range takesKey {
						if hasCentral(provider) {
							sourceSel[provider] = providerkeys.Central
						}
					}
				} else {
					sourceSel = make(providerkeys.Selection, len(keys))
					for provider, name := range keys {
						if name != "" {
							sourceSel[provider] = name
						}
					}
				}
			}
		}
	}

	explicit := make(providerkeys.Selection, len(sourceSel)+len(req.ProviderKeys))
	for provider, name := range sourceSel {
		explicit[provider] = name
	}
	for provider, name := range req.ProviderKeys {
		explicit[provider] = name
	}

	sel := providerkeys.Resolve(takesKey, nil, explicit, preset, false, defaults, hasCentral)
	dropUnresolvedCentral(sel, hasCentral)
	if err := k.ensureModelKey(req, set, sel); err != nil {
		return nil, err
	}
	return sel, nil
}

// dropUnresolvedCentral removes a selection entry that names central for a
// provider the daemon has no central key for. An explicit central choice then
// leaves the provider out of the map so the normal model-key refusal fires.
func dropUnresolvedCentral(sel providerkeys.Selection, hasCentral func(string) bool) {
	for provider, name := range sel {
		if name == providerkeys.Central && !hasCentral(provider) {
			delete(sel, provider)
		}
	}
}

// ensureModelKey refuses a spawn whose model's own provider takes a key and
// the selection has nothing for it. A missing fallback key never refuses.
func (k *providerKeys) ensureModelKey(req protocol.SpawnRequest, set *providers.Set, sel providerkeys.Selection) error {
	if set == nil {
		return nil
	}
	if req.Kind == protocol.KindScript {
		return nil
	}
	if req.APIKey != "" {
		return nil
	}
	if req.Kind == protocol.KindClaude {
		mode, err := proxyenv.ParsePassthroughMode(req.PassthroughAuth)
		if err != nil {
			mode = proxyenv.PassthroughAuto
		}
		if proxyenv.PassthroughAuthFor(mode, req.Model) {
			return nil
		}
	}
	if req.Model == "" {
		return nil
	}
	p, _, err := set.Split(req.Model)
	if err != nil {
		return nil
	}
	if !providerTakesKey(p) {
		return nil
	}
	if sel != nil {
		if _, ok := sel[p.Name]; ok {
			return nil
		}
	}
	missing := &providerkeys.MissingError{Provider: p.Name}
	return &connectapi.ControllerError{
		Code:    protocol.ErrFailedPrecondition,
		Message: missing.Error(),
		Err:     missing,
	}
}

// Value resolves the key value one reference names. It is called per request,
// so a rotated value reaches running children on their next request. A named
// key that is missing never falls back to central.
func (k *providerKeys) Value(ctx context.Context, ref providerkeys.Ref) (string, error) {
	if k == nil {
		return "", fmt.Errorf("provider keys are not configured")
	}
	if ref.Provider == "" {
		return "", errors.New("provider key reference needs a provider")
	}
	if ref.Name == "" {
		return "", errors.New("provider key reference needs a name")
	}
	if ref.Name == providerkeys.Central {
		set := k.providerSet()
		if set == nil {
			return "", fmt.Errorf("provider %q is not configured", ref.Provider)
		}
		p, ok := set.Get(ref.Provider)
		if !ok {
			return "", fmt.Errorf("provider %q is not configured", ref.Provider)
		}
		if !providerTakesKey(p) {
			return "", nil
		}
		key := p.APIKey()
		if key == "" {
			missing := &providerkeys.MissingError{Provider: ref.Provider}
			return "", missing
		}
		return key, nil
	}
	if ref.Owner == "" {
		return "", errProviderKeysNeedOwner
	}

	now := k.clock()
	ck := providerKeyCacheKey{owner: ref.Owner, provider: ref.Provider, name: ref.Name}
	k.mu.Lock()
	entry, cached := k.cache[ck]
	gen := k.gen
	k.mu.Unlock()
	if cached && now.Sub(entry.fetchedAt) < providerKeyCacheTTL {
		return entry.value, nil
	}
	if k.store == nil {
		return "", errProviderKeysUnavailable
	}
	value, _, err := k.store.Open(ctx, ref)
	if err != nil {
		if providerKeyErrorIsDefinitive(err) {
			// Evict unconditionally: a definitive answer means the cached value
			// is dead, and k.gen is global, so an unrelated owner's write bumping
			// it must not leave a deleted or undecryptable key's value behind to
			// be served during a later store outage. A concurrent read that
			// cached a newer value only loses one cache hit.
			k.mu.Lock()
			delete(k.cache, ck)
			k.mu.Unlock()
			return "", err
		}
		if cached && now.Sub(entry.fetchedAt) < providerKeyStaleTTL {
			return entry.value, nil
		}
		return "", err
	}
	k.mu.Lock()
	if k.gen == gen {
		if k.cache == nil {
			k.cache = make(map[providerKeyCacheKey]providerKeyCacheEntry)
		}
		k.cache[ck] = providerKeyCacheEntry{value: value, fetchedAt: k.clock()}
	}
	k.mu.Unlock()
	return value, nil
}

func providerKeyErrorIsDefinitive(err error) bool {
	var missing *providerkeys.MissingError
	return errors.As(err, &missing) ||
		errors.Is(err, providerkeysdb.ErrNoSecretsKey) ||
		errors.Is(err, providerkeysdb.ErrUndecryptable) ||
		errors.Is(err, secretbox.ErrOpen) ||
		errors.Is(err, secretbox.ErrUnknownKey)
}

// selectionName returns the key name childID's current selection names for
// provider. A nil selection means central; a non-nil map missing the provider
// means nothing was available at spawn.
func (k *providerKeys) selectionName(childID, owner, provider string) (string, error) {
	if owner == "" {
		return providerkeys.Central, nil
	}
	if k.snapshot == nil {
		return "", fmt.Errorf("provider keys: no child store for %s", childID)
	}
	snap, ok := k.snapshot(childID)
	if !ok {
		return "", fmt.Errorf("provider keys: child %s not found", childID)
	}
	if snap.ProviderKeys == nil {
		return providerkeys.Central, nil
	}
	name := snap.ProviderKeys[provider]
	if name == "" {
		return "", &providerkeys.MissingError{Provider: provider}
	}
	return name, nil
}

// credential resolves the credential for provider when the selection names
// name. A keyless or ChatGPT-login provider takes no API key.
func (k *providerKeys) credential(ctx context.Context, owner, provider, name string) (llm.Credential, error) {
	if set := k.providerSet(); set != nil {
		if p, ok := set.Get(provider); ok && !providerTakesKey(p) {
			return llm.Credential{ID: "central"}, nil
		}
	}
	if owner == "" {
		name = providerkeys.Central
	}
	if name == "" {
		missing := &providerkeys.MissingError{Provider: provider}
		return llm.Credential{}, &llm.KeyUnavailableError{Provider: provider, Err: missing}
	}
	value, err := k.Value(ctx, providerkeys.Ref{Owner: owner, Provider: provider, Name: name})
	if err != nil {
		return llm.Credential{}, &llm.KeyUnavailableError{Provider: provider, Err: err}
	}
	id := "central"
	if name != providerkeys.Central {
		id = owner + "/" + provider + "/" + name
	}
	return llm.Credential{Value: value, ID: id}, nil
}

// SourceForChild resolves each request's key from childID's CURRENT stored
// selection, so a settings change reaches the next request. owner is the
// stored owner id (credentialOwner), never the attribution owner; an empty
// owner gives central only.
func (k *providerKeys) SourceForChild(childID, owner string) llm.KeySource {
	return func(ctx context.Context, provider string) (llm.Credential, error) {
		if set := k.providerSet(); set != nil {
			if p, ok := set.Get(provider); ok && !providerTakesKey(p) {
				return llm.Credential{ID: "central"}, nil
			}
		}
		name, err := k.selectionName(childID, owner, provider)
		if err != nil {
			return llm.Credential{}, &llm.KeyUnavailableError{Provider: provider, Err: err}
		}
		return k.credential(ctx, owner, provider, name)
	}
}

// SourceFromContext resolves background work's key from the selection the
// caller stored on the context with providerkeys.WithSelection. A context with
// no selection resolves to central only.
func (k *providerKeys) SourceFromContext() llm.KeySource {
	return func(ctx context.Context, provider string) (llm.Credential, error) {
		owner, sel, ok := providerkeys.SelectionFrom(ctx)
		if !ok {
			owner, sel = "", nil
		}
		hasSelection := ok && owner != "" && sel != nil
		if set := k.providerSet(); set != nil {
			if p, ok := set.Get(provider); ok && !providerTakesKey(p) {
				// A keyless or ChatGPT-login provider sends no API key, but a
				// selection that does not include it must still make it
				// unavailable: otherwise a named-key background job could fail
				// over to it with a central credential.
				if hasSelection && sel[provider] != providerkeys.Central {
					missing := &providerkeys.MissingError{Provider: provider}
					return llm.Credential{}, &llm.KeyUnavailableError{Provider: provider, Err: missing}
				}
				return llm.Credential{ID: "central"}, nil
			}
		}
		name := providerkeys.Central
		if hasSelection {
			n := sel[provider]
			if n == "" {
				missing := &providerkeys.MissingError{Provider: provider}
				return llm.Credential{}, &llm.KeyUnavailableError{Provider: provider, Err: missing}
			}
			name = n
		}
		return k.credential(ctx, owner, provider, name)
	}
}

// childKeyRef returns the batch key reference for one child's current
// selection. central maps to batch.CentralKey exactly; an ownerless child is
// central only.
func (k *providerKeys) childKeyRef(childID, owner, provider string) (batch.KeyRef, error) {
	name, err := k.selectionName(childID, owner, provider)
	if err != nil {
		return batch.KeyRef{}, &llm.KeyUnavailableError{Provider: provider, Err: err}
	}
	if name == providerkeys.Central || owner == "" {
		return batch.CentralKey, nil
	}
	return batch.KeyRef{Owner: owner, Name: name}, nil
}

// Put stores a user key after refusing a provider that cannot take one. Every
// write drops the owner's cached values and cached scrubber before returning.
func (k *providerKeys) Put(ctx context.Context, owner, provider, name, value string, makeDefault bool) (providerkeys.Row, error) {
	if _, err := k.requireConfiguredProvider(provider); err != nil {
		return providerkeys.Row{}, err
	}
	if k.store == nil {
		return providerkeys.Row{}, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: errProviderKeysUnavailable.Error(),
			Err:     errProviderKeysUnavailable,
		}
	}
	row, err := k.store.Put(ctx, owner, provider, name, value, makeDefault)
	if err != nil {
		return providerkeys.Row{}, err
	}
	k.afterWrite(owner)
	return row, nil
}

// List returns owner's stored key metadata, their background-spend setting and
// the providers the daemon holds a central key for. No value is included.
func (k *providerKeys) List(ctx context.Context, owner string) (rows []providerkeys.Row, background bool, central []string, err error) {
	if k.store == nil {
		return nil, false, nil, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: errProviderKeysUnavailable.Error(),
			Err:     errProviderKeysUnavailable,
		}
	}
	rows, err = k.store.List(ctx, owner)
	if err != nil {
		return nil, false, nil, err
	}
	background, err = k.store.BackgroundEnabled(ctx, owner)
	if err != nil {
		return nil, false, nil, err
	}
	return rows, background, k.centralProviders(), nil
}

// SetDefault makes name the default key for provider. The provider must be one
// that takes a key.
func (k *providerKeys) SetDefault(ctx context.Context, owner, provider, name string) error {
	if _, err := k.requireConfiguredProvider(provider); err != nil {
		return err
	}
	if k.store == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: errProviderKeysUnavailable.Error(),
			Err:     errProviderKeysUnavailable,
		}
	}
	if err := k.store.SetDefault(ctx, owner, provider, name); err != nil {
		return err
	}
	k.afterWrite(owner)
	return nil
}

// Delete removes one stored key. Every write drops the owner's cached values
// and cached scrubber before returning.
func (k *providerKeys) Delete(ctx context.Context, owner, provider, name string) error {
	if k.store == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: errProviderKeysUnavailable.Error(),
			Err:     errProviderKeysUnavailable,
		}
	}
	if err := k.store.Delete(ctx, owner, provider, name); err != nil {
		return err
	}
	k.afterWrite(owner)
	return nil
}

// SetBackground turns owner's background spending on or off.
func (k *providerKeys) SetBackground(ctx context.Context, owner string, on bool) error {
	if k.store == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: errProviderKeysUnavailable.Error(),
			Err:     errProviderKeysUnavailable,
		}
	}
	if err := k.store.SetBackground(ctx, owner, on); err != nil {
		return err
	}
	k.afterWrite(owner)
	return nil
}

// DeleteOwner removes every key of a user, as UserRm does beside the provider
// credential deletion. It drops the owner's cached values and scrubber even if
// the store delete fails, so nothing can serve a removed user's key.
func (k *providerKeys) DeleteOwner(ctx context.Context, owner string) error {
	var err error
	if k != nil && k.store != nil {
		err = k.store.DeleteOwner(ctx, owner)
	}
	k.afterWrite(owner)
	return err
}

// afterWrite drops owner's cached values and marks the cached scrubber stale.
func (k *providerKeys) afterWrite(owner string) {
	if k == nil {
		return
	}
	k.dropCache(owner)
	if k.invalidate != nil {
		k.invalidate(owner)
	}
}

func (k *providerKeys) dropCache(owner string) {
	if k == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.gen++
	for key := range k.cache {
		if key.owner == owner {
			delete(k.cache, key)
		}
	}
}

// scrubValues returns every opened value of owner for the scrub set. A row
// that cannot be opened is reported alongside the values that did open, the
// same partial-result contract the other scrub sources use.
func (k *providerKeys) scrubValues(ctx context.Context, owner string) ([]secrets.ScrubValue, error) {
	if k == nil || k.store == nil {
		return nil, nil
	}
	values, err := k.store.OpenAll(ctx, owner)
	if errors.Is(err, providerkeysdb.ErrNoSecretsKey) {
		return nil, nil
	}
	out := make([]secrets.ScrubValue, 0, len(values))
	for _, value := range values {
		out = append(out, secrets.ScrubValue{Name: "provider_key", Field: "key", Value: []byte(value)})
	}
	if err != nil {
		return out, fmt.Errorf("provider keys scrub: %w", err)
	}
	return out, nil
}

// copyProviderKeysMap returns a defensive copy of a selection, preserving nil
// versus empty.
func copyProviderKeysMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

type spawnSourceChildKey struct{}

// withSpawnSourceChild carries the source child a fork spawn already resolved,
// so provider-key selection inherits from the same resolution instead of
// resolving the tag a second time.
func withSpawnSourceChild(ctx context.Context, childID string) context.Context {
	return context.WithValue(ctx, spawnSourceChildKey{}, childID)
}

func spawnSourceChildFrom(ctx context.Context) (string, bool) {
	childID, ok := ctx.Value(spawnSourceChildKey{}).(string)
	return childID, ok && childID != ""
}

// providerKeySourceChild resolves the source child a no-parent spawn inherits
// its key selection from: fork_from or from_tag first, then
// adopt_children_from, then carry_schedules_from.
func (c *Controller) providerKeySourceChild(ctx context.Context, owner string, req protocol.SpawnRequest) (string, error) {
	if req.ParentChildID != "" {
		return "", nil
	}
	if sourceID, ok := spawnSourceChildFrom(ctx); ok {
		return sourceID, nil
	}
	if req.ForkFrom != nil {
		return req.ForkFrom.ChildID, nil
	}
	if req.FromTag != "" {
		tag, err := c.resolveTagFork(ctx, users.Identity{UserID: owner}, "", req.FromTag)
		if err != nil {
			return "", err
		}
		return tag.SourceChildID, nil
	}
	if req.AdoptChildrenFrom != "" {
		return req.AdoptChildrenFrom, nil
	}
	if req.CarrySchedulesFrom != "" {
		return req.CarrySchedulesFrom, nil
	}
	return "", nil
}

// providerKeySourceRow reads a source child's owner and selection from the
// live store first, then from the durable row: a fork may legitimately read a
// closed child's history and keep its account.
func (c *Controller) providerKeySourceRow(ctx context.Context, childID string) (string, map[string]string, bool, error) {
	if snap, ok := c.st.Get(childID); ok {
		return snap.OwnerUserID, copyProviderKeysMap(snap.ProviderKeys), true, nil
	}
	if c.pool == nil {
		return "", nil, false, nil
	}
	var (
		owner *string
		raw   []byte
	)
	err := c.pool.QueryRow(ctx, `
		SELECT owner_user_id::text, provider_keys
		  FROM conversations.child
		 WHERE child_id = $1`, childID).Scan(&owner, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	ownerID := ""
	if owner != nil {
		ownerID = *owner
	}
	var keys map[string]string
	if raw != nil {
		if err := json.Unmarshal(raw, &keys); err != nil {
			return ownerID, nil, false, fmt.Errorf("decode provider keys of child %s: %w", childID, err)
		}
	}
	return ownerID, keys, true, nil
}

// SetProviderKeys attaches the daemon's provider-key resolver and wires the
// controller-owned pieces it reads: the live child store, the fork/adoption
// source lookup and the scrubber invalidation hook.
func (c *Controller) SetProviderKeys(k *providerKeys) {
	if k == nil {
		return
	}
	k.snapshot = func(childID string) (childstore.Snapshot, bool) {
		return c.st.Get(childID)
	}
	k.spawnSource = c.providerKeySourceChild
	k.sourceRow = c.providerKeySourceRow
	k.invalidate = c.invalidateOwnerScrubber
	if k.providers == nil && c.providers != nil {
		k.providers = func() *providers.Set { return c.providers }
	}
	c.keys = k
}

// selectProviderKeys runs the spawn-time selection for a Controller whose
// provider-key resolver is attached. A controller without one keeps the legacy
// nil selection (central for every provider).
func (c *Controller) selectProviderKeys(ctx context.Context, owner string, req protocol.SpawnRequest, preset *presets.Record) (providerkeys.Selection, error) {
	if c.keys == nil {
		return nil, nil
	}
	var parent *childstore.Snapshot
	if req.ParentChildID != "" {
		if snap, ok := c.st.Get(req.ParentChildID); ok {
			parent = &snap
		}
	}
	var presetKeys map[string]string
	if preset != nil {
		presetKeys = preset.ProviderKeys
	}
	return c.keys.SelectAtSpawn(ctx, owner, req, parent, presetKeys)
}

// validateSettings checks an operator's provider-key selection change before
// anything is written: an unknown name, a provider that cannot take a key, and
// central where the daemon holds no central key are refused.
func (k *providerKeys) validateSettings(ctx context.Context, snap childstore.Snapshot, requested map[string]string) error {
	if k == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: errProviderKeysUnavailable.Error(),
			Err:     errProviderKeysUnavailable,
		}
	}
	set := k.providerSet()
	providersList := make([]string, 0, len(requested))
	for provider := range requested {
		providersList = append(providersList, provider)
	}
	sort.Strings(providersList)

	needStore := false
	for _, provider := range providersList {
		if requested[provider] != providerkeys.Central {
			needStore = true
			break
		}
	}
	var available map[string]map[string]bool
	if needStore {
		if snap.OwnerUserID == "" {
			return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: errProviderKeysNeedOwner.Error()}
		}
		if k.store == nil {
			return &connectapi.ControllerError{
				Code:    protocol.ErrUnavailable,
				Message: errProviderKeysUnavailable.Error(),
				Err:     errProviderKeysUnavailable,
			}
		}
		_, avail, err := k.readableKeys(ctx, snap.OwnerUserID)
		if err != nil {
			return err
		}
		available = avail
	}

	for _, provider := range providersList {
		if _, err := k.requireConfiguredProvider(provider); err != nil {
			return err
		}
		name := requested[provider]
		if name == providerkeys.Central {
			if !k.hasCentral(set, provider) {
				return &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: fmt.Sprintf("provider %q has no central API key", provider),
				}
			}
			continue
		}
		if err := providerkeys.ValidName(name); err != nil {
			return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
		if !available[provider][name] {
			missing := &providerkeys.MissingError{Provider: provider, Name: name}
			return &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: missing.Error(),
				Err:     missing,
			}
		}
	}
	return nil
}

// mergeSettings applies requested providers over current, keeping the others.
// A legacy NULL map means central for every provider that has a central key,
// so it is seeded with those entries before the change is applied.
func (k *providerKeys) mergeSettings(current, requested map[string]string) map[string]string {
	set := k.providerSet()
	var merged map[string]string
	if current == nil {
		if set != nil {
			for _, provider := range k.takesKeyProviders(set) {
				if k.hasCentral(set, provider) {
					if merged == nil {
						merged = make(map[string]string)
					}
					merged[provider] = providerkeys.Central
				}
			}
		}
	} else {
		merged = copyProviderKeysMap(current)
	}
	for provider, name := range requested {
		if merged == nil {
			merged = make(map[string]string)
		}
		merged[provider] = name
	}
	return merged
}
