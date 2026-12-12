// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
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
	// mount is the KV v2 mount a bare import (no prefix) searches, under
	// <mount>/data/<owner>/ and <mount>/data/shared/.
	mount string
	// create is the importer's insert-only write, *secretsdb.Store's method in
	// production. Tests substitute it to exercise a store failure for one key.
	create func(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, bool, error)
	// put rewrites an existing definition (an update import), *secretsdb.Store's
	// PutDefinition in production.
	put func(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, error)
	// onChange is told the owner after an import created or rewrote a
	// definition, and after any update import, so the daemon can read the
	// owner's static Vault values into the scrub set. An update import asks even
	// when nothing changed: it is what an operator runs after rotating a value
	// at its path, and a rotation changes no definition. nil in a test that does
	// not care.
	onChange func(owner string)
}

// newSecretImporter builds the importer, or nil when the daemon has no usable
// Vault configuration. A nil result is deliberate: a typed nil *secretImporter
// stored in a connectapi.SecretImporter would be a non-nil interface and defeat
// the handler's Unavailable path, so the caller checks this return value and
// wires nothing when it is nil.
func newSecretImporter(client *vault.Client, signer *vault.Signer, issuer, audience, mount string, defs *secretsdb.Store) *secretImporter {
	if client == nil || signer == nil || defs == nil {
		return nil
	}
	return &secretImporter{
		client:   client,
		signer:   signer,
		issuer:   issuer,
		audience: audience,
		defs:     defs,
		mount:    mount,
		create:   defs.PutDefinitionIfAbsent,
		put:      defs.PutDefinition,
	}
}

// defaultImportMount is the KV v2 mount a bare import searches when the daemon
// is not told another (vault.kv_mount).
const defaultImportMount = "rafiki"

// maxEntryMetaBytes bounds the custom_metadata "rafiki" value the importer will
// parse. Vault caps a metadata value well below this; the bound only keeps a
// misbehaving server from handing the decoder an unbounded string.
const maxEntryMetaBytes = 4096

// importRoot is one KV v2 directory an import lists: <mount>/data/<dir>.
type importRoot struct {
	mount, dir string
	// derived marks a root the daemon chose, not the caller. A derived root that
	// does not exist or is not readable is normal (an owner with no entries, a
	// policy without a shared/ prefix), so it is reported, never an error.
	derived bool
}

// Import lists one level under prefix and stores a definition for each key that
// can be one. A key that names a folder is skipped because the import is one
// level deep: importing a tree would create a definition for every leaf, and a
// name has no '/' in it, so nesting would have to be flattened anyway.
//
// An empty prefix searches the daemon's roots, <mount>/data/<owner>/ and
// <mount>/data/shared/.
//
// An existing live definition is reported, never overwritten, unless update is
// set: the owner's edits (a narrowed field mapping, a pinned version) outrank
// whatever Vault's metadata happens to say today, and update is the owner
// saying the metadata is the source of truth. With update and an empty prefix,
// every other vault definition the owner has is also re-read from its own path.
//
// A definition's description and field mapping come from the entry's
// custom_metadata: description, and "rafiki", a JSON string
// {"fields":{<key>:<ENV>},"no_scrub":[<key>]}. Both are best-effort on create: a
// policy that allows list and read but not metadata leaves the definition
// without a description and with every field exposed rather than failing the
// whole import. A "rafiki" value that does not parse or validate skips that one
// entry with the reason; it never falls back to exposing every field.
func (s *secretImporter) Import(ctx context.Context, owner, prefix string, update bool) (connectapi.SecretImportResult, error) {
	var out connectapi.SecretImportResult
	var roots []importRoot
	if prefix == "" {
		mount := s.mount
		if mount == "" {
			mount = defaultImportMount
		}
		roots = []importRoot{
			{mount: mount, dir: owner, derived: true},
			{mount: mount, dir: "shared", derived: true},
		}
	} else {
		mount, dir, ok := splitKVv2Path(prefix)
		if !ok {
			return out, connectapi.ErrSecretImportPath
		}
		roots = []importRoot{{mount: mount, dir: dir}}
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

	seen := map[string]bool{}
	for _, root := range roots {
		if err := s.importRoot(ctx, tok.Value, owner, root, update, seen, &out); err != nil {
			return out, err
		}
	}
	if update && prefix == "" {
		if err := s.resyncDefinitions(ctx, tok.Value, owner, seen, &out); err != nil {
			return out, err
		}
	}
	if s.onChange != nil && (update || len(out.Created)+len(out.Updated) > 0) {
		s.onChange(owner)
	}
	return out, nil
}

// importRoot lists one directory and handles each key. seen records the read
// path of every key it reached, so a later pass over the owner's existing
// definitions does not handle the same entry twice.
func (s *secretImporter) importRoot(ctx context.Context, token, owner string, root importRoot, update bool, seen map[string]bool, out *connectapi.SecretImportResult) error {
	keys, err := s.client.ListKV(ctx, token, root.mount, root.dir)
	if err != nil {
		if root.derived {
			var ve *vault.Error
			if errors.As(err, &ve) && ve.Status == http.StatusNotFound {
				return nil
			}
			slog.Warn("vault import: listing a default root failed", "owner", owner, "root", root.mount+"/data/"+root.dir, "error", err)
			out.Missing = append(out.Missing, connectapi.SkippedSecret{
				Key: root.mount + "/data/" + root.dir + "/", Reason: importVaultReason(err),
			})
			return nil
		}
		return importVaultError(owner, "list", err)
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
		path := vaultPath(root.mount, root.dir, key)
		seen[path] = true

		existing, liveErr := s.defs.GetLive(ctx, owner, key)
		switch {
		case liveErr == nil:
			if !update || existing.Source != secrets.SourceVault || existing.Path != path {
				// Without update an existing name is an answer. With it, a name
				// the owner holds for another source or another path is still not
				// this entry's definition, so it is left alone too.
				out.Existing = append(out.Existing, key)
				continue
			}
			s.refresh(ctx, token, owner, existing, root.mount, strings.Trim(root.dir+"/"+key, "/"), out)
		case errors.Is(liveErr, secretsdb.ErrNotFound):
			s.createEntry(ctx, token, owner, key, path, root, out)
		default:
			// The store, not Vault, failed for this key. The keys before it are
			// already written and the ones after it may still succeed, so the
			// import names this key and carries on rather than discarding a list
			// the caller would otherwise have partial rows for anyway.
			slog.Warn("vault import: read existing definition failed", "owner", owner, "key", importKeyEcho(key), "error", liveErr)
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{
				Key: key, Reason: "could not check for an existing definition: the daemon's secret store is unavailable",
			})
		}
	}
	return nil
}

// createEntry stores a new definition for one entry, shaped by its metadata.
func (s *secretImporter) createEntry(ctx context.Context, token, owner, key, path string, root importRoot, out *connectapi.SecretImportResult) {
	d := secrets.Definition{
		Name:      key,
		Source:    secrets.SourceVault,
		Path:      path,
		AllFields: true,
	}
	entry := strings.Trim(root.dir+"/"+key, "/")
	// A metadata read that fails leaves the description empty and every field
	// exposed: the listing and the entry's values are what the definition needs,
	// and a policy that allows those but not metadata must not fail the import.
	if raw, err := s.client.KVMetadata(ctx, token, root.mount, entry); err == nil {
		m, perr := parseEntryMeta(raw)
		if perr != nil {
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{Key: key, Reason: perr.Error()})
			return
		}
		d = m.apply(d)
		if verr := d.Validate(); verr != nil {
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{Key: key, Reason: metaRejected(verr)})
			return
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
		return
	}
	if created {
		out.Created = append(out.Created, key)
	} else {
		out.Existing = append(out.Existing, key)
	}
}

// refresh rewrites one existing vault definition from its entry's metadata. A
// part the metadata does not state is kept as stored, so an entry with no
// "rafiki" value never wipes a hand-written field mapping. A definition the
// metadata leaves unchanged is reported as existing and not rewritten: every
// write bumps the version, and a version move ends a leased credential.
func (s *secretImporter) refresh(ctx context.Context, token, owner string, d secrets.Definition, mount, entry string, out *connectapi.SecretImportResult) {
	raw, err := s.client.KVMetadata(ctx, token, mount, entry)
	if err != nil {
		slog.Warn("vault import: reading entry metadata failed", "owner", owner, "key", importKeyEcho(d.Name), "error", err)
		out.Missing = append(out.Missing, connectapi.SkippedSecret{Key: d.Name, Reason: importVaultReason(err)})
		return
	}
	m, err := parseEntryMeta(raw)
	if err != nil {
		out.Skipped = append(out.Skipped, connectapi.SkippedSecret{Key: d.Name, Reason: err.Error()})
		return
	}
	next := m.apply(d)
	if sameDefinitionShape(d, next) {
		out.Existing = append(out.Existing, d.Name)
		return
	}
	if err := next.Validate(); err != nil {
		out.Skipped = append(out.Skipped, connectapi.SkippedSecret{Key: d.Name, Reason: metaRejected(err)})
		return
	}
	if _, err := s.put(ctx, owner, next); err != nil {
		slog.Warn("vault import: update definition failed", "owner", owner, "key", importKeyEcho(d.Name), "error", err)
		out.Skipped = append(out.Skipped, connectapi.SkippedSecret{
			Key: d.Name, Reason: "could not update: the daemon's secret store refused the write",
		})
		return
	}
	out.Updated = append(out.Updated, d.Name)
}

// resyncDefinitions re-reads every vault definition the owner has whose entry
// the root listing did not already handle. A definition is deleted by nobody
// here: one whose entry is gone, or that the owner's token cannot read, is
// reported as missing.
func (s *secretImporter) resyncDefinitions(ctx context.Context, token, owner string, seen map[string]bool, out *connectapi.SecretImportResult) error {
	defs, err := s.defs.ListDefinitions(ctx, owner)
	if err != nil {
		slog.Warn("vault import: listing definitions failed", "owner", owner, "error", err)
		return connect.NewError(connect.CodeUnavailable, errors.New("the daemon's secret store is unavailable"))
	}
	for _, d := range defs {
		if d.Source != secrets.SourceVault || seen[d.Path] {
			continue
		}
		if !vault.IsKVv2Path(d.Path) {
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{
				Key: d.Name, Reason: "not a KV v2 read path, so there is no entry metadata to sync",
			})
			continue
		}
		parts := strings.SplitN(strings.Trim(d.Path, "/"), "/", 3)
		if len(parts) < 3 {
			out.Skipped = append(out.Skipped, connectapi.SkippedSecret{Key: d.Name, Reason: "path names a mount, not an entry"})
			continue
		}
		s.refresh(ctx, token, owner, d, parts[0], parts[2], out)
	}
	return nil
}

// entryMeta is what an entry's custom metadata says about its definition. A
// part the entry does not state is absent, so applying it leaves that part of a
// definition as it was.
type entryMeta struct {
	hasDescription bool
	description    string
	hasFields      bool
	fields         []secrets.Field
}

// entryMetaSpec is the JSON the "rafiki" metadata key carries.
type entryMetaSpec struct {
	Fields  map[string]string `json:"fields"`
	NoScrub []string          `json:"no_scrub"`
}

// parseEntryMeta reads the description and the "rafiki" field mapping out of an
// entry's custom metadata. The error text is the skip reason shown to the
// operator, so it never carries peer bytes beyond a bounded echo.
func parseEntryMeta(meta map[string]string) (entryMeta, error) {
	var m entryMeta
	if raw, ok := meta["description"]; ok {
		desc, err := importedDescription(raw)
		if err != nil {
			return entryMeta{}, errors.New("description is not usable: " + importKeyEcho(err.Error()))
		}
		m.hasDescription, m.description = true, desc
	}
	raw, ok := meta["rafiki"]
	if !ok {
		return m, nil
	}
	const form = `custom_metadata "rafiki" must be JSON of the form {"fields":{"<key>":"<ENV>"},"no_scrub":["<key>"]}`
	if len(raw) > maxEntryMetaBytes {
		return entryMeta{}, errors.New(form + ": value is too large")
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var spec entryMetaSpec
	if err := dec.Decode(&spec); err != nil {
		return entryMeta{}, errors.New(form)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return entryMeta{}, errors.New(form + ": trailing data")
	}
	if len(spec.Fields) == 0 {
		return entryMeta{}, errors.New(form + ": fields is empty")
	}
	for _, k := range spec.NoScrub {
		if _, ok := spec.Fields[k]; !ok {
			return entryMeta{}, fmt.Errorf("custom_metadata \"rafiki\": no_scrub names %q, which is not in fields", importKeyEcho(k))
		}
	}
	keys := make([]string, 0, len(spec.Fields))
	for k := range spec.Fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		m.fields = append(m.fields, secrets.Field{Key: k, Env: spec.Fields[k], Scrub: !slices.Contains(spec.NoScrub, k)})
	}
	m.hasFields = true
	return m, nil
}

// apply returns d with the parts the metadata states. A field mapping replaces
// all_fields, because a definition that names its fields exposes only those.
func (m entryMeta) apply(d secrets.Definition) secrets.Definition {
	if m.hasDescription {
		d.Description = m.description
	}
	if m.hasFields {
		d.Fields = slices.Clone(m.fields)
		d.AllFields = false
	}
	return d
}

// sameDefinitionShape reports whether two definitions agree on everything an
// import can change.
func sameDefinitionShape(a, b secrets.Definition) bool {
	return a.Description == b.Description && a.AllFields == b.AllFields && slices.Equal(a.Fields, b.Fields)
}

// metaRejected is the skip reason for metadata that parsed but does not make a
// valid definition. The validator quotes names the peer chose, so the text is
// bounded the same way a key echo is.
func metaRejected(err error) string {
	return "custom_metadata rejected: " + importKeyEcho(err.Error())
}

// importVaultReason is the token-free reason a Vault failure is reported with
// for one entry. It never carries Vault's own error text.
func importVaultReason(err error) string {
	var ve *vault.Error
	if errors.As(err, &ve) {
		switch ve.Status {
		case http.StatusForbidden:
			return "denied by Vault"
		case http.StatusNotFound:
			return "no such entry in Vault"
		}
	}
	return "Vault is unavailable"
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
