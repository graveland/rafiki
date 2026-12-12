// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/vault"
)

// vaultImportRevokeTimeout bounds the revoke of an import login's token. The
// revoke runs on a context detached from the request, so a caller that goes
// away leaves no token behind: a short-lived token that nobody revokes is a
// credential living its whole TTL for no reason.
const vaultImportRevokeTimeout = 10 * time.Second

// importedDescriptionRunes mirrors pkg/secrets' description cap. The store
// REFUSES an over-long description; an import truncates instead, because a
// Vault custom_metadata note is written for humans and losing a definition
// over its length would be surprising.
const importedDescriptionRunes = 200

// secretImporter creates one vault definition per key under a Vault KV v2 path.
// It is the daemon-side half of ImportSecretDefinitions; the handler resolves
// the owner and this type never trusts a request field for it.
type secretImporter struct {
	client   *vault.Client
	signer   *vault.Signer
	issuer   string
	audience string
	defs     *secretsdb.Store
	// create is the importer's insert-only write, *secretsdb.Store's method in
	// production. Tests substitute it to exercise a store failure for one key.
	create func(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, bool, error)
}

// newSecretImporter builds the importer, or nil when the daemon has no usable
// Vault configuration. A nil result is deliberate: a typed nil *secretImporter
// stored in a connectapi.SecretImporter would be a non-nil interface and defeat
// the handler's Unavailable path, so the caller checks this return value and
// wires nothing when it is nil.
func newSecretImporter(client *vault.Client, signer *vault.Signer, issuer, audience string, defs *secretsdb.Store) *secretImporter {
	if client == nil || signer == nil || defs == nil {
		return nil
	}
	return &secretImporter{
		client:   client,
		signer:   signer,
		issuer:   issuer,
		audience: audience,
		defs:     defs,
		create:   defs.PutDefinitionIfAbsent,
	}
}

// Import lists one level under prefix and stores a definition for each key that
// can be one. A key that names a folder is skipped because the import is one
// level deep: importing a tree would create a definition for every leaf, and a
// name has no '/' in it, so nesting would have to be flattened anyway.
//
// An existing live definition is reported, never overwritten: the owner's
// edits (a narrowed field mapping, a pinned version) outrank whatever Vault's
// metadata happens to say today. The description comes from the entry's
// custom_metadata.description and is best-effort: a policy that allows list and
// read but not metadata leaves the definition without a description rather than
// failing the whole import.
func (s *secretImporter) Import(ctx context.Context, owner, prefix string) (connectapi.SecretImportResult, error) {
	var out connectapi.SecretImportResult
	mount, dir, ok := splitKVv2Path(prefix)
	if !ok {
		return out, connectapi.ErrSecretImportPath
	}
	if owner == "" {
		// The handler cannot produce this (it refuses a credential with no user
		// id), but a signer with no owner is a JWT Vault cannot bind, so the
		// import refuses rather than signing a claim set with an empty owner.
		return out, errors.New("secret import: no owner")
	}

	jwt, err := s.signer.Sign(vault.Claims{Issuer: s.issuer, Audience: s.audience, Owner: owner}, time.Now())
	if err != nil {
		return out, fmt.Errorf("secret import: sign login JWT: %w", err)
	}
	tok, err := s.client.Login(ctx, jwt)
	if err != nil {
		return out, importVaultError(owner, "login", err)
	}
	// The login token is revoked on every exit path, including a listing
	// failure: it exists only for this import, and Vault's token TTL policy is
	// the operator's, not ours. The revoke is detached so an abandoned request
	// still cleans up, and a failed revoke is logged once (the import's result
	// is unaffected: the caller has no action to take on a token the daemon
	// cannot reach again).
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), vaultImportRevokeTimeout)
		defer cancel()
		if rerr := s.client.RevokeSelf(rctx, tok.Value); rerr != nil {
			// The owner is the only identity here; the token is never logged.
			slog.Warn("vault import: revoke login token failed", "owner", owner, "error", rerr)
		}
	}()

	keys, err := s.client.ListKV(ctx, tok.Value, mount, dir)
	if err != nil {
		return out, importVaultError(owner, "list", err)
	}

	for _, key := range keys {
		if strings.HasSuffix(key, "/") {
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{
				Key: importKeyEcho(key), Reason: "folder (import is one level deep)",
			})
			continue
		}
		if err := secrets.ValidName(key); err != nil {
			echo := importKeyEcho(key)
			reason := err.Error()
			if echo != key {
				// The validator quotes the key it refused. When the echo had to be
				// bounded or stripped, the reason is re-derived from the safe form
				// so the raw peer bytes never reach the response.
				reason = fmt.Sprintf("invalid secret name %q: must match ^[a-z0-9][a-z0-9._-]{0,63}$", echo)
			}
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{Key: echo, Reason: reason})
			continue
		}
		_, liveErr := s.defs.GetLive(ctx, owner, key)
		if liveErr == nil {
			out.Existing = append(out.Existing, key)
			continue
		}
		if !errors.Is(liveErr, secretsdb.ErrNotFound) {
			// The store, not Vault, failed for this key. The keys before it are
			// already written and the ones after it may still succeed, so the
			// import names this key and carries on rather than discarding a list
			// the caller would otherwise have partial rows for anyway.
			slog.Warn("vault import: read existing definition failed", "owner", owner, "key", importKeyEcho(key), "error", liveErr)
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{
				Key: key, Reason: "could not check for an existing definition: the daemon's secret store is unavailable",
			})
			continue
		}

		d := secrets.Definition{
			Name:      key,
			Source:    secrets.SourceVault,
			Path:      vaultPath(mount, dir, key),
			AllFields: true,
		}
		entry := strings.Trim(dir+"/"+key, "/")
		// A metadata read that fails leaves the description empty: the listing
		// and the entry's values are what the definition needs, and a policy
		// that allows those but not metadata must not fail the whole import.
		if meta, err := s.client.KVMetadata(ctx, tok.Value, mount, entry); err == nil {
			d.Description, err = importedDescription(meta["description"])
			if err != nil {
				return out, fmt.Errorf("secret %q: %w", key, err)
			}
		}
		// The write is insert-only. A definition that appeared since the read
		// above keeps its stored shape: the import reports it as existing rather
		// than overwriting an edit nobody has seen. A concurrent create of the
		// same name resolves the same way, so exactly one call creates it.
		_, created, err := s.create(ctx, owner, d)
		if err != nil {
			// A per-key write failure does not discard the rest of the import:
			// earlier keys are already stored, and the response reports this one
			// with a reason the caller can act on. The cause is logged; the
			// reason never forwards a driver's text, which can name the database.
			slog.Warn("vault import: create definition failed", "owner", owner, "key", importKeyEcho(key), "error", err)
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{
				Key: key, Reason: "could not create: the daemon's secret store refused the write",
			})
			continue
		}
		if created {
			out.Created = append(out.Created, key)
		} else {
			out.Existing = append(out.Existing, key)
		}
	}
	return out, nil
}

// splitKVv2Path splits a KV v2 read path into its mount and the directory under
// it. The second segment must be "data", the form a KV v2 read path takes; the
// directory may be empty, which imports the mount's root.
func splitKVv2Path(prefix string) (mount, dir string, ok bool) {
	trimmed := strings.Trim(prefix, "/")
	if !vault.IsKVv2Path(trimmed) {
		return "", "", false
	}
	parts := strings.SplitN(trimmed, "/", 3)
	mount, dir = parts[0], ""
	if len(parts) == 3 {
		dir = parts[2]
	}
	return mount, dir, true
}

// vaultPath is the read path of one entry: <mount>/data/<dir>/<key>. The
// mount's metadata path is not used: a definition reads the value.
func vaultPath(mount, dir, key string) string {
	base := mount + "/data"
	if dir != "" {
		base += "/" + dir
	}
	return base + "/" + key
}

// importedKeyEchoRunes bounds the text echoed for a Vault list key that is not a
// definition name. A key is chosen by the Vault server, so an invalid one is
// reported stripped of control characters and capped, never verbatim.
const importedKeyEchoRunes = 120

// importKeyEcho returns key safe to place in a response or a log line: control
// characters removed and the length capped. A valid definition name (at most 64
// safe characters) is unchanged.
func importKeyEcho(key string) string {
	runes := []rune(key)
	if len(runes) > importedKeyEchoRunes {
		runes = runes[:importedKeyEchoRunes]
	}
	cleaned, _ := secrets.CleanDescription(string(runes))
	return cleaned
}

// importedDescription cleans a Vault custom-metadata description for storage.
// It truncates to the store's cap BEFORE cleaning, so CleanDescription sees a
// string it can only accept: cleaning strips control characters, which only
// shortens the result further.
func importedDescription(raw string) (string, error) {
	if runes := []rune(raw); len(runes) > importedDescriptionRunes {
		raw = string(runes[:importedDescriptionRunes])
	}
	return secrets.CleanDescription(raw)
}

// importVaultError logs the underlying Vault failure once and maps it onto a
// Connect code with a token-free message. Vault's own error array is written for
// the operator's Vault server and can name a path, a policy or a proxy; the
// caller only needs to know which of four things to do, and the daemon's log
// keeps the cause. Nothing logged here is a credential: the client never puts a
// token, JWT or value into an error.
//
// 403 is the credential's answer (the JWT is valid but the policy denies this
// path), 404 is a path that does not exist, and 400 is a request Vault refused.
// A 5xx or a transport failure is Unavailable: the same retry signal every other
// daemon-side dependency failure carries.
func importVaultError(owner, operation string, err error) error {
	slog.Warn("vault import: request to Vault failed", "owner", owner, "operation", operation, "error", err)
	var ve *vault.Error
	if errors.As(err, &ve) {
		switch ve.Status {
		case http.StatusForbidden:
			return connect.NewError(connect.CodePermissionDenied, errors.New("import request denied by Vault"))
		case http.StatusNotFound:
			return connect.NewError(connect.CodeNotFound, errors.New("no such path in Vault"))
		case http.StatusBadRequest:
			return connect.NewError(connect.CodeInvalidArgument, errors.New("import request refused by Vault"))
		default:
			return connect.NewError(connect.CodeUnavailable, errors.New("cannot use Vault: it is unavailable"))
		}
	}
	return connect.NewError(connect.CodeUnavailable, errors.New("cannot reach Vault"))
}
