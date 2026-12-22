package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/batchdb"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
)

// newBatcher builds the daemon's ONE parked-call batcher over the shared pool,
// submitting through the provider registry's `openrouter` entry.
//
// It returns ok=false (and a nil batcher) — the daemon runs with no batcher
// and a :batch first call fails with pkg/llm's "no batcher configured" error —
// when any of these holds:
//
//   - pool is nil (a DSN-less daemon has nowhere to keep batch rows);
//   - no provider named `openrouter` is configured (batch rows and Batch-API
//     calls are OpenRouter-shaped, so nothing else can back them);
//   - that provider's kind is not anthropic-openrouter.
//
// An unset central API key does NOT refuse here: the batcher is built, and a
// central row's call fails naming the command that adds a key.
//
// One case deliberately does NOT refuse here: a :batch model that resolves to
// a provider OTHER than `openrouter` still spawns fine. Its first call parks
// only if THAT provider's kind is anthropic-openrouter and pkg/llm holds this
// batcher — but a batcher is wired daemon-wide, regardless of which provider a
// given child's model names, so pkg/llm would park a non-openrouter :batch
// request into rows submitted through openrouter's credentials. prepareSend
// already refuses that at the kind gate (:batch models are served only by an
// anthropic-openrouter provider), and a non-openrouter provider with that kind
// is today unreachable: the batcher is built from the provider literally named
// `openrouter`, so the documented rule is — a :batch model resolving to any
// provider other than `openrouter` gets no valid route: the kind gate fails it
// (not anthropic-openrouter) or it parks through the openrouter batcher, whose
// credentials cannot serve it. There is no live fallback either way.
//
// Start is the CALLER's job (go b.Start(ctx) — it blocks), so the daemon owns
// the goroutine and the lifetime, not this constructor.
// batchProviderName is the provider the batch API is built for: newBatcher
// requires a provider named openrouter, and the batch envelope is always an
// OpenRouter one. The per-child batcher uses this name for key lookup rather
// than splitting a model id that has already been prefix-stripped.
const batchProviderName = "openrouter"

func newBatcher(set *providers.Set, pool *pgxpool.Pool, keyStores ...*providerKeys) (*batch.Batcher, bool) {
	if pool == nil {
		return nil, false
	}
	if set == nil {
		set = providers.Default()
	}
	p, ok := set.Get(batchProviderName)
	if !ok {
		slog.Info("batch transport disabled: no provider named \"openrouter\"")
		return nil, false
	}
	if p.Kind != providers.KindAnthropicOpenRouter {
		slog.Info("batch transport disabled: the \"openrouter\" provider is not an anthropic-openrouter provider",
			"kind", string(p.Kind))
		return nil, false
	}
	var keys *providerKeys
	if len(keyStores) > 0 {
		keys = keyStores[0]
	}
	api := batch.NewOpenRouter(p.BaseURL, batchKeyFunc(p, keys), nil)
	store := batchdb.New(pool)
	return batch.New(store, api, batch.Options{}), true
}

// batchKeyFunc resolves a parked openrouter call's key through the daemon's
// provider-key resolver. The central KeyRef resolves the provider's configured
// API key; a user KeyRef resolves that owner's named key and never falls back
// to central. Without a resolver the central key is the provider's API key and
// user refs are refused.
func batchKeyFunc(p providers.Provider, keyStores ...*providerKeys) batch.KeyFunc {
	var keys *providerKeys
	if len(keyStores) > 0 {
		keys = keyStores[0]
	}
	return func(ctx context.Context, ref batch.KeyRef) (string, error) {
		if ref == batch.CentralKey {
			if keys != nil {
				return keys.Value(ctx, providerkeys.Ref{Provider: p.Name, Name: providerkeys.Central})
			}
			if key := p.APIKey(); key != "" {
				return key, nil
			}
			return "", &providerkeys.MissingError{Provider: p.Name}
		}
		if ref.Name == providerkeys.Central || !ref.Valid() {
			return "", &batch.Error{Msg: fmt.Sprintf("invalid key ref: owner %q name %q", ref.Owner, ref.Name)}
		}
		if keys == nil {
			return "", fmt.Errorf("no API key named %q for %s", ref.Name, p.Name)
		}
		return keys.Value(ctx, providerkeys.Ref{Owner: ref.Owner, Provider: p.Name, Name: ref.Name})
	}
}

// childBatcher is the per-child llm.Batcher: each parked call is billed to the
// key the child's current selection names, read at park time so a settings
// change or rotation reaches the next parked call.
type childBatcher struct {
	batcher *batch.Batcher
	keys    *providerKeys
	childID string
	owner   string
}

var _ llm.Batcher = childBatcher{}

func (b childBatcher) Park(ctx context.Context, customID, model string, body json.RawMessage, provider json.RawMessage) (json.RawMessage, error) {
	ref, err := b.keys.childKeyRef(b.childID, b.owner, batchProviderName)
	if err != nil {
		return nil, err
	}
	return b.batcher.ParkFor(ctx, ref, customID, model, body, provider)
}
