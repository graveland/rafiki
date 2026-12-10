// SPDX-License-Identifier: Apache-2.0

// Package secrets holds the secret-definition domain types and the rules for
// their names, env names, descriptions and patterns.
//
// The package is deliberately stdlib-only. It rides into the pgx-free
// executor plane, so it must import neither pgx nor any daemon package. The
// Postgres store lives in pkg/secretsdb; values are sealed with pkg/secretbox
// there, never here.
package secrets

import "context"

// SourceKind names where a definition's values come from.
type SourceKind string

const (
	// SourceRafiki values are sealed in Postgres by pkg/secretsdb.
	SourceRafiki SourceKind = "rafiki"
	// SourceVault values come from a Vault path.
	SourceVault SourceKind = "vault"
)

// Field maps one source key to one environment variable.
type Field struct {
	// Key is the source's key: the sealed field name, or the key in a Vault
	// response.
	Key string `json:"key"`
	// Env is the environment variable name the value is exposed as.
	Env string `json:"env"`
	// Scrub is false only for declared non-secret values such as usernames.
	// Such a field is excluded from the scrub set and from the minimum-length
	// rule.
	Scrub bool `json:"scrub"`
}

// Definition is a per-owner, named record with no value: a name, a
// description, a source, and a field-to-env mapping. It is the only namespace
// an agent sees.
type Definition struct {
	// ID is opaque and stable across edits (a uuid).
	ID string
	// Owner is the owning user id.
	Owner string
	// Name is the definition's name.
	Name string
	// Version is bumped on every edit.
	Version int64
	// Description is what secret_list shows the model; it is not secret and is
	// capped and stripped because it is a prompt-injection channel.
	Description string
	// Source says where the values come from.
	Source SourceKind
	// Path is the Vault path. It is empty for the rafiki source.
	Path string
	// KVVersion pins a Vault KV v2 version. Zero means latest.
	KVVersion int64
	// Fields maps source keys to env names.
	Fields []Field
	// AllFields exposes every key a Vault response returns under
	// SECRET_<NAME>_<KEY>. It is false for the rafiki source.
	AllFields bool
}

// Resolution is one definition's values for one child call.
type Resolution struct {
	Def    Definition
	Values map[string][]byte // env name -> value
}

// ChildIdentity is the child a source resolves for. Owner is non-empty; an
// ownerless child never reaches a Source.
type ChildIdentity struct {
	ChildID string
	RootID  string
	Owner   string
	Preset  string
}

// Source resolves a definition for a child. Plan A implements SourceRafiki;
// SourceVault is added by a later change behind this interface.
type Source interface {
	Resolve(ctx context.Context, def Definition, child ChildIdentity) (Resolution, error)
}

// ScrubValue is one value the scrubber must hide, with its label.
type ScrubValue struct {
	Name  string // definition name
	Field string // field key
	Value []byte
}

// ScrubSource lists the values to scrub for one owner. The daemon composes
// several (sealed values now; dynamic values later).
type ScrubSource interface {
	ScrubValues(ctx context.Context, owner string) ([]ScrubValue, error)
}
