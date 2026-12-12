// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/secretsdb"
)

// secretStore is the slice of *secretsdb.Store the Connect surface needs. It
// is an interface so the adapter's value rule (nothing from a store message
// reaches a caller) can be pinned with a store that deliberately returns an
// error carrying the value.
type secretStore interface {
	PutDefinition(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, error)
	DeleteDefinition(ctx context.Context, owner, name string) error
	GetLiveRow(ctx context.Context, owner, name string) (secretsdb.DefinitionRow, error)
	ListRows(ctx context.Context, owner string) ([]secretsdb.DefinitionRow, error)
	PutValue(ctx context.Context, owner, name, field string, value []byte) error
}

var _ connectapi.SecretManager = connectSecretManager{}

// connectSecretManager adapts the store to connectapi.SecretManager. The two
// vocabularies differ in three ways: the store's verbs are named after
// definitions rather than the Connect verbs, its reads return the bare
// domain Definition while the Connect row also carries which field keys have a
// value, and its errors are package sentinels cmd/rafiki must never link.
//
// The value rule is the reason this file exists: a Connect error text reaches
// the caller (secretError passes an ErrSecretInvalid message through), so NO
// store message is ever wrapped into one. Every refusal this adapter produces
// is its own text, built from names and lengths, and anything else is logged
// here and reported with a fixed sentence too.
type connectSecretManager struct {
	st secretStore
	// afterVaultPut is told the owner whenever a Vault definition was written,
	// so the daemon can read its value into the scrub set ahead of any call.
	// nil when the daemon has no Vault.
	afterVaultPut func(owner string)
}

// Put upserts by name and returns the stored row, re-read because the write
// prunes the values of fields the edit removed.
func (m connectSecretManager) Put(ctx context.Context, owner string, d secrets.Definition) (connectapi.SecretDefinitionRow, error) {
	if _, err := m.st.PutDefinition(ctx, owner, d); err != nil {
		// The one edit the store refuses because of what is already stored (a
		// field flipped to scrub:true whose value is too short) is the
		// caller's to fix. Its own text is replaced for the same reason every
		// other store message is: only text this file wrote may reach a caller.
		if errors.Is(err, secretsdb.ErrInvalidEdit) {
			return connectapi.SecretDefinitionRow{}, fmt.Errorf(
				"%w: definition %q cannot be edited: a field switched to scrubbed has a stored value shorter than the minimum",
				connectapi.ErrSecretInvalid, d.Name)
		}
		return connectapi.SecretDefinitionRow{}, secretStoreError("put definition", err, nil)
	}
	row, err := m.st.GetLiveRow(ctx, owner, d.Name)
	if err != nil {
		return connectapi.SecretDefinitionRow{}, secretStoreError("read definition", err, nil)
	}
	if row.Definition.Source == secrets.SourceVault && m.afterVaultPut != nil {
		m.afterVaultPut(owner)
	}
	return secretRow(row), nil
}

// Delete tombstones a live definition. A missing one is the answer, not a
// failure, so it keeps its own sentinel.
func (m connectSecretManager) Delete(ctx context.Context, owner, name string) error {
	return secretStoreError("delete definition", m.st.DeleteDefinition(ctx, owner, name), nil)
}

// List returns the caller's live definitions, ordered by name.
func (m connectSecretManager) List(ctx context.Context, owner string) ([]connectapi.SecretDefinitionRow, error) {
	rows, err := m.st.ListRows(ctx, owner)
	if err != nil {
		return nil, secretStoreError("list definitions", err, nil)
	}
	out := make([]connectapi.SecretDefinitionRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, secretRow(r))
	}
	return out, nil
}

// PutValue seals one field value and returns the definition's version after
// the write.
//
// The value-level refusals are decided HERE, against the stored definition,
// so each one is a constant sentence the caller can act on and none of them is
// the store's own message. The store re-checks everything under its row lock;
// this is what turns those checks into the codes and texts this plane owes.
func (m connectSecretManager) PutValue(ctx context.Context, owner, name, field string, value []byte) (int64, error) {
	def, err := m.st.GetLiveRow(ctx, owner, name)
	if err != nil {
		return 0, secretStoreError("read definition", err, nil)
	}
	if def.Definition.Source != secrets.SourceRafiki {
		return 0, fmt.Errorf("%w: definition %q is served by %s and has no value to set here",
			connectapi.ErrSecretInvalid, name, def.Definition.Source)
	}
	target, ok := secretFieldByKey(def.Definition.Fields, field)
	if !ok {
		return 0, fmt.Errorf("%w: definition %q has no field %q", connectapi.ErrSecretInvalid, name, field)
	}
	if err := secrets.CheckValue(target, value); err != nil {
		// CheckValue's message names the field and the minimum length; it never
		// quotes the value.
		return 0, fmt.Errorf("%w: %s", connectapi.ErrSecretInvalid, err.Error())
	}
	// The value is in hand here, so it is scrubbed out of anything this call
	// logs: the design's rule is that a value never reaches a log line, and a
	// store message is the one string on this path the daemon did not write.
	hide := scrub.New([]scrub.Value{{Name: name, Field: field, Value: value}})
	if err := m.st.PutValue(ctx, owner, name, field, value); err != nil {
		return 0, secretStoreError("store value", err, hide)
	}
	after, err := m.st.GetLiveRow(ctx, owner, name)
	if err != nil {
		return 0, secretStoreError("read definition", err, hide)
	}
	return after.Definition.Version, nil
}

// secretFieldByKey finds a field of a definition by its source key.
func secretFieldByKey(fields []secrets.Field, key string) (secrets.Field, bool) {
	for _, f := range fields {
		if f.Key == key {
			return f, true
		}
	}
	return secrets.Field{}, false
}

// secretRow maps one stored row onto the Connect shape. HasValue is copied so a
// later mutation of the store's slice cannot reach a rendered response.
func secretRow(r secretsdb.DefinitionRow) connectapi.SecretDefinitionRow {
	return connectapi.SecretDefinitionRow{
		Definition: r.Definition,
		HasValue:   append([]string{}, r.HasValue...),
		UpdatedAt:  r.UpdatedAt,
	}
}

// secretStoreError maps a store failure onto this plane's vocabulary.
//
// The two sentinels a caller can act on pass through as themselves. Everything
// else is logged and replaced by a constant sentence: a Connect error text
// reaches the caller, so a store message must never arrive verbatim. hide, when
// non-nil, scrubs a value out of the logged message; a value write passes it so
// the log line is safe by construction rather than by trusting the store.
//
// The constant text is not ErrSecretInvalid, because an infrastructure failure
// is not the caller's fault and must stay CodeInternal.
func secretStoreError(op string, err error, hide *scrub.Scrubber) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, secretsdb.ErrNotFound) {
		return connectapi.ErrSecretNotFound
	}
	if errors.Is(err, secretsdb.ErrNoKey) {
		return connectapi.ErrSecretNoKey
	}
	msg := err.Error()
	if hide != nil {
		msg = hide.Scrub(msg)
	}
	slog.Warn("secret definition store failure", "op", op, "error", msg)
	return fmt.Errorf("secret definitions are unavailable: the daemon could not complete %s", op)
}
