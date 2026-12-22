// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sort"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// providerKeysManager adapts the daemon's providerKeys backend to the
// connectapi.ProviderKeyManager surface. Every method takes the owner the
// handler resolved from the caller's own credential.
type providerKeysManager struct {
	keys *providerKeys
	// liveChildren returns the daemon's live child rows. Nil means no child
	// store is available, so no delete is ever considered in use.
	liveChildren func() []childstore.Snapshot
}

var _ connectapi.ProviderKeyManager = (*providerKeysManager)(nil)

func newProviderKeysManager(keys *providerKeys, liveChildren func() []childstore.Snapshot) *providerKeysManager {
	return &providerKeysManager{keys: keys, liveChildren: liveChildren}
}

func providerKeyRow(provider, name, hint string, isDefault bool, version int64, created, updated time.Time) connectapi.ProviderKeyRow {
	return connectapi.ProviderKeyRow{
		Provider: provider, Name: name, Hint: hint, Default: isDefault,
		Version: version, CreatedAt: created, UpdatedAt: updated,
	}
}

func (m *providerKeysManager) Put(ctx context.Context, owner, provider, name, value string, makeDefault bool) (connectapi.ProviderKeyRow, error) {
	row, err := m.keys.Put(ctx, owner, provider, name, value, makeDefault)
	if err != nil {
		return connectapi.ProviderKeyRow{}, err
	}
	return providerKeyRow(row.Provider, row.Name, row.Hint, row.Default, row.Version, row.CreatedAt, row.UpdatedAt), nil
}

func (m *providerKeysManager) List(ctx context.Context, owner string) (rows []connectapi.ProviderKeyRow, background bool, central []string, err error) {
	got, background, central, err := m.keys.List(ctx, owner)
	if err != nil {
		return nil, false, nil, err
	}
	out := make([]connectapi.ProviderKeyRow, 0, len(got))
	for _, row := range got {
		out = append(out, providerKeyRow(row.Provider, row.Name, row.Hint, row.Default, row.Version, row.CreatedAt, row.UpdatedAt))
	}
	return out, background, central, nil
}

func (m *providerKeysManager) SetDefault(ctx context.Context, owner, provider, name string) error {
	return m.keys.SetDefault(ctx, owner, provider, name)
}

func (m *providerKeysManager) Delete(ctx context.Context, owner, provider, name string, force bool) (bool, []string, error) {
	inUse := m.inUseBy(owner, provider, name)
	if !force && len(inUse) > 0 {
		return false, inUse, nil
	}
	if err := m.keys.Delete(ctx, owner, provider, name); err != nil {
		return false, nil, err
	}
	return true, inUse, nil
}

func (m *providerKeysManager) SetBackground(ctx context.Context, owner string, on bool) error {
	return m.keys.SetBackground(ctx, owner, on)
}

// inUseBy lists the live children of owner whose stored selection names name
// for provider. Only children whose stored owner id is exactly owner can
// appear: another user's agent using a same-named key is not this key's user.
func (m *providerKeysManager) inUseBy(owner, provider, name string) []string {
	if m == nil || m.liveChildren == nil || owner == "" || provider == "" || name == "" {
		return nil
	}
	var out []string
	for _, snap := range m.liveChildren() {
		if snap.OwnerUserID != owner {
			continue
		}
		if snap.Status == protocol.StatusExited {
			continue
		}
		if snap.ProviderKeys == nil || snap.ProviderKeys[provider] != name {
			continue
		}
		out = append(out, snap.ChildID)
	}
	sort.Strings(out)
	return out
}
