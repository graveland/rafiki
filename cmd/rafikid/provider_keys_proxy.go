// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/server"
)

// providerKeysProxy implements server.ProviderKeyResolver for the daemon's
// proxy faces. It resolves each request's credential from the verified caller:
// a proved child spends its own stored selection, a user token spends the key
// it named or the owner's default, and anything else (the per-boot token
// alone) gets the central key only.
type providerKeysProxy struct {
	keys *providerKeys
	pool *pgxpool.Pool
	log  *slog.Logger
}

var _ server.ProviderKeyResolver = (*providerKeysProxy)(nil)

func newProviderKeysProxy(keys *providerKeys, pool *pgxpool.Pool, logger *slog.Logger) *providerKeysProxy {
	if logger == nil {
		logger = slog.Default()
	}
	return &providerKeysProxy{keys: keys, pool: pool, log: logger}
}

// ProxyKey returns the key value for provider and the id that names it for the
// breaker and logs. A keyless or ChatGPT-login provider needs no key. A named
// key that does not exist is a MissingError and never falls back to central.
func (p *providerKeysProxy) ProxyKey(ctx context.Context, caller server.KeyCaller, provider string) (value, id string, err error) {
	if p == nil || p.keys == nil {
		return "", "", providerKeysUnavailable
	}
	set := p.keys.providerSet()
	if set != nil {
		if prov, ok := set.Get(provider); ok && !providerTakesKey(prov) {
			return "", "central", nil
		}
	}
	if caller.ChildID != "" {
		name, err := p.keys.selectionName(caller.ChildID, caller.OwnerUserID, provider)
		if err != nil {
			return "", "", &llm.KeyUnavailableError{Provider: provider, Err: err}
		}
		cred, err := p.keys.credential(ctx, caller.OwnerUserID, provider, name)
		if err != nil {
			return "", "", err
		}
		return cred.Value, cred.ID, nil
	}
	if caller.OwnerUserID != "" {
		name, err := requestedProviderName(caller.Requested, provider)
		if err != nil {
			return "", "", err
		}
		if name == "" {
			name, err = p.defaultName(ctx, caller.OwnerUserID, provider)
			if err != nil {
				return "", "", err
			}
		}
		if name == "" {
			name = providerkeys.Central
		}
		cred, err := p.keys.credential(ctx, caller.OwnerUserID, provider, name)
		if err != nil {
			return "", "", err
		}
		return cred.Value, cred.ID, nil
	}
	cred, err := p.keys.credential(ctx, "", provider, providerkeys.Central)
	if err != nil {
		return "", "", err
	}
	return cred.Value, cred.ID, nil
}

// requestedProviderName reads the provider's entry out of a validated
// X-Rafiki-Provider-Key value. A header that names other providers leaves this
// one to the default and central rules.
func requestedProviderName(requested, provider string) (string, error) {
	if strings.TrimSpace(requested) == "" {
		return "", nil
	}
	sel, err := server.ParseProviderKeyHeader(requested)
	if err != nil {
		return "", err
	}
	return sel[provider], nil
}

// defaultName returns owner's default key name for provider, or "" when none
// is marked. A daemon with no key store resolves to central only.
func (p *providerKeysProxy) defaultName(ctx context.Context, owner, provider string) (string, error) {
	if p.keys == nil || p.keys.store == nil {
		return "", nil
	}
	rows, err := p.keys.store.List(ctx, owner)
	if err != nil {
		return "", err
	}
	for _, row := range rows {
		if row.Provider == provider && row.Default {
			return row.Name, nil
		}
	}
	return "", nil
}

// NoteConversation records the key name a request with no child used on the
// conversation row, setting only a provider entry that is not there yet. It
// never fails the request.
func (p *providerKeysProxy) NoteConversation(ctx context.Context, conversationID, provider, keyID string) {
	if p == nil || p.pool == nil || conversationID == "" || provider == "" || keyID == "" {
		return
	}
	name := keyNameFromID(keyID)
	if name == "" {
		return
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_, err := p.pool.Exec(wctx, `
		UPDATE conversations.conversation
		   SET provider_keys = jsonb_set(
		       COALESCE(provider_keys, '{}'::jsonb),
		       ARRAY[$2::text],
		       to_jsonb($3::text),
		       true)
		 WHERE id = $1::uuid
		   AND (provider_keys IS NULL OR provider_keys->>$2::text IS NULL)`,
		conversationID, provider, name)
	if err != nil {
		p.log.WarnContext(wctx, "provider keys: note conversation key failed",
			"conversation", conversationID, "provider", provider, "key", name, "error", err)
	}
}

// keyNameFromID extracts the key name from the id the resolver reports: the
// literal "central", or "<owner>/<provider>/<name>".
func keyNameFromID(id string) string {
	if id == "" {
		return ""
	}
	parts := strings.SplitN(id, "/", 3)
	if len(parts) == 3 {
		return parts[2]
	}
	return id
}
