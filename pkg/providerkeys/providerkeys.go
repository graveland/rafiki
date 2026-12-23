// SPDX-License-Identifier: Apache-2.0

// Package providerkeys holds the provider-key domain types and the selection
// rules. It holds no database driver, so the pgx-free client can link it; the
// Postgres store lives in pkg/providerkeysdb and values are sealed with
// pkg/secretbox there, never here.
package providerkeys

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/secrets"
)

var (
	// ErrProviderKeyInvalid marks a caller-fault error: an invalid key name or
	// reference, or a value the store refuses (too short, whitespace, control
	// characters). The store and the daemon's provider-key adapter return it
	// wrapped; connectapi maps it to InvalidArgument without matching text.
	ErrProviderKeyInvalid = errors.New("invalid provider key")
	// ErrProviderKeyNoKey says the daemon holds no RAFIKI_SECRETS_KEY, so no
	// key can be sealed or opened. connectapi maps it to Unavailable.
	ErrProviderKeyNoKey = errors.New("provider keys need RAFIKI_SECRETS_KEY on the daemon")
)

// Central is the reserved name of the daemon's own key for a provider.
const Central = "central"

// Selection maps a provider name to a key name. A nil Selection is a row from
// before user keys: the daemon's central key for every provider.
type Selection map[string]string

// Ref names one key. A zero Ref is invalid. Name == Central ignores Owner.
type Ref struct {
	Owner    string
	Provider string
	Name     string
}

// Row is one stored key's metadata. It never carries the value: Hint is the
// last four characters, and only for a value long enough to make that safe.
type Row struct {
	Provider  string
	Name      string
	Hint      string
	Default   bool
	Version   int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// MissingError says a selected key does not exist. Name is empty when nothing
// was selected for Provider and no central key could stand in.
type MissingError struct {
	Provider string
	Name     string
}

// Error names the missing key, never a value.
func (e *MissingError) Error() string {
	if e.Name != "" {
		return fmt.Sprintf("provider key %q for %s does not exist; add it or change this agent's key", e.Name, e.Provider)
	}
	return fmt.Sprintf("no API key for %s; add one with: rafiki key add %s/<name>", e.Provider, e.Provider)
}

// ValidName reports whether name is a valid provider key name: the secret
// name rule, and never "central", which names the daemon's own key.
func ValidName(name string) error {
	if name == Central {
		return fmt.Errorf("%w: name %q is reserved for the daemon's own key", ErrProviderKeyInvalid, name)
	}
	if err := secrets.ValidName(name); err != nil {
		return fmt.Errorf("%w: name %q: %w", ErrProviderKeyInvalid, name, err)
	}
	return nil
}

// ParseRef splits a "<provider>/<name>" reference. "openrouter/central" is
// allowed here: central is a valid selection, though it is not a stored key.
func ParseRef(s string) (provider, name string, err error) {
	provider, name, ok := strings.Cut(s, "/")
	if !ok || provider == "" || name == "" {
		return "", "", fmt.Errorf("%w: reference %q: expected <provider>/<name>", ErrProviderKeyInvalid, s)
	}
	if name != Central {
		if err := ValidName(name); err != nil {
			return "", "", err
		}
	}
	return provider, name, nil
}

// NoKeyHint tells the caller of an unauthenticated request that was refused
// how to give it a key. A running agent keeps the selection it spawned with, so
// adding a key is not enough for it.
func NoKeyHint(provider string) string {
	return (&MissingError{Provider: provider}).Error() +
		fmt.Sprintf("; a running agent also needs: rafiki settings <agent> --key %s/<name>", provider)
}

// Hint returns the last four characters of value, or "" when value is shorter
// than 16 characters, where four characters would reveal too much of it.
func Hint(value string) string {
	runes := []rune(value)
	if len(runes) < 16 {
		return ""
	}
	return string(runes[len(runes)-4:])
}

// Resolve returns the selection a child runs under, holding only providers in
// takesKey. It always returns a non-nil map.
//
// A child copies its parent's selection and ignores explicit, preset and
// defaults; a nil parent means central for each provider that has a central
// key. Otherwise each provider takes explicit, then preset, then default, then
// central when one exists, and is left out when none resolves.
func Resolve(takesKey []string, parent, explicit, preset Selection, isChild bool, defaults map[string]string, hasCentral func(provider string) bool) Selection {
	out := make(Selection, len(takesKey))
	seen := make(map[string]bool, len(takesKey))
	for _, provider := range takesKey {
		if provider == "" || seen[provider] {
			continue
		}
		seen[provider] = true
		if isChild {
			if parent != nil {
				if name := parent[provider]; name != "" {
					out[provider] = name
				}
				continue
			}
			if hasCentral != nil && hasCentral(provider) {
				out[provider] = Central
			}
			continue
		}
		name := explicit[provider]
		if name == "" {
			name = preset[provider]
		}
		if name == "" {
			name = defaults[provider]
		}
		if name != "" {
			out[provider] = name
			continue
		}
		if hasCentral != nil && hasCentral(provider) {
			out[provider] = Central
		}
	}
	return out
}

type selectionKey struct{}

type selectionValue struct {
	owner string
	sel   Selection
}

// WithSelection carries the owner and the key selection a background call
// resolves keys under. A context without one resolves to central only.
func WithSelection(ctx context.Context, owner string, sel Selection) context.Context {
	return context.WithValue(ctx, selectionKey{}, selectionValue{owner: owner, sel: sel})
}

// SelectionFrom returns the selection WithSelection stored, and whether the
// context carries one at all.
func SelectionFrom(ctx context.Context) (owner string, sel Selection, ok bool) {
	v, ok := ctx.Value(selectionKey{}).(selectionValue)
	if !ok {
		return "", nil, false
	}
	return v.owner, v.sel, true
}
