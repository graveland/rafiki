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
// breaker and logs. A ChatGPT-login provider needs no key, and a provider nothing is
// selected for gets none. A named
// key that does not exist is a MissingError and never falls back to central.
func (p *providerKeysProxy) ProxyKey(ctx context.Context, caller server.KeyCaller, provider string) (value, id string, err error) {
	if p == nil || p.keys == nil {
		return "", "", errProviderKeysUnavailable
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

// NoteConversation records the key name a user-token request used on the
// conversation row, setting only a provider entry that is not there yet. With
// no provider or key name it records an explicit empty object when the column
// is NULL, so a passthrough user-token session does not look like a
// pre-feature row. The UPDATE itself enforces that the row belongs to
// ownerUserID and belongs to no child, so a user token naming another user's or
// a child's session writes nothing. It never fails the request.
func (p *providerKeysProxy) NoteConversation(ctx context.Context, ownerUserID, conversationID, provider, keyID string) {
	if p == nil || p.pool == nil || ownerUserID == "" || conversationID == "" {
		return
	}
	if (provider == "") != (keyID == "") {
		return
	}
	name := ""
	if provider != "" {
		name = keyNameFromID(keyID)
		if name == "" {
			return
		}
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_, err := p.pool.Exec(wctx, `
		UPDATE conversations.conversation c
		   SET provider_keys = CASE
		       WHEN $3::text = '' THEN '{}'::jsonb
		       ELSE jsonb_set(
		           COALESCE(c.provider_keys, '{}'::jsonb),
		           ARRAY[$3::text],
		           to_jsonb($4::text),
		           true)
		   END
		 WHERE c.id = $1::uuid
		   AND c.owner_user_id = $2::uuid
		   AND (($3::text = '' AND c.provider_keys IS NULL)
		        OR ($3::text <> '' AND (c.provider_keys IS NULL OR c.provider_keys->>$3::text IS NULL)))
		   AND NOT EXISTS (
		       SELECT 1 FROM conversations.child ch
		        WHERE ch.conversation_id = c.id
		           OR ch.child_id = c.external_ref
		           OR ch.child_id = split_part(c.external_ref, ':', 1)
		   )`,
		conversationID, ownerUserID, provider, name)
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
