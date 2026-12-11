// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vaultdb"
)

// vaultRuntime is the daemon's Vault source: the HTTP client, the JWT signer
// that logs a child in, and the sealed store holding the child's token and the
// values a call resolved.
//
// A child's identity is always the daemon-stamped one (owner, child, root,
// preset), never a tool argument, so a model cannot assert somebody else's
// owner into the JWT the login role trusts.
type vaultRuntime struct {
	client   *vault.Client
	signer   *vault.Signer
	store    *vaultdb.Store
	issuer   string
	audience string

	// invalidate marks an owner's scrub set stale. SetVault installs it, and a
	// runtime without it refuses to resolve: a value handed to a caller before
	// the scrubber knows it is a value the next output can leak.
	invalidate func(owner string)

	// wake tells the lifecycle loop that a token row was just stored, so it
	// reads the row now instead of at its next tick. nil when no loop is
	// running (a component test), which is why every call is nil-safe.
	wake func()

	// mu guards locks and warned. locks is one mutex per child, so concurrent
	// first calls for the same child take one Vault login rather than one each;
	// warned is the once-per-(child, definition) notice for a role that cannot
	// revoke its leases.
	mu     sync.Mutex
	locks  map[string]*sync.Mutex
	warned map[string]bool

	// resolves serialises one (child, definition) resolution. Without it two
	// concurrent calls both miss ActiveDynamic, both read Vault and both mint a
	// lease, so one child holds two live credentials for the same definition.
	resolves keyedMutex
}

// newVaultRuntime validates its wiring and builds the runtime. Every nil part
// is refused here rather than at the first call: a daemon that believes Vault
// is configured but cannot sign, dial or store would fail one paid call at a
// time.
func newVaultRuntime(client *vault.Client, signer *vault.Signer, store *vaultdb.Store, issuer, audience string) (*vaultRuntime, error) {
	switch {
	case client == nil:
		return nil, errors.New("vault: runtime needs a client")
	case signer == nil:
		return nil, errors.New("vault: runtime needs a JWT signer")
	case store == nil:
		return nil, errors.New("vault: runtime needs a store")
	}
	return &vaultRuntime{
		client:   client,
		signer:   signer,
		store:    store,
		issuer:   issuer,
		audience: audience,
		locks:    make(map[string]*sync.Mutex),
		warned:   make(map[string]bool),
	}, nil
}

// childLock returns the mutex that serialises token acquisition for childID.
// Entries are never removed: a child that logged in once may log in again after
// a revoke, and the map is bounded by the children this daemon has served.
func (v *vaultRuntime) childLock(childID string) *sync.Mutex {
	v.mu.Lock()
	defer v.mu.Unlock()
	l, ok := v.locks[childID]
	if !ok {
		l = &sync.Mutex{}
		v.locks[childID] = l
	}
	return l
}

// childToken returns the child's live Vault token, logging in and sealing a new
// one when the row is absent or expired. A REVOKED row is final: the login's
// token is refused rather than stored, so a late resolve cannot turn an ended
// child's tombstone into a live credential.
//
// The re-read under the per-child lock is what keeps eight concurrent first
// calls to one login: the first caller seals the token before it releases the
// lock, and the rest find it in the store instead of signing another JWT.
func (v *vaultRuntime) childToken(ctx context.Context, id secrets.ChildIdentity) (string, error) {
	if id.ChildID == "" || id.Owner == "" {
		return "", errors.New("vault: a child token needs a child id and an owner")
	}
	if _, token, _, ok, err := v.store.Token(ctx, id.ChildID); err != nil {
		return "", err
	} else if ok {
		return token, nil
	}

	lock := v.childLock(id.ChildID)
	lock.Lock()
	defer lock.Unlock()
	if _, token, _, ok, err := v.store.Token(ctx, id.ChildID); err != nil {
		return "", err
	} else if ok {
		return token, nil
	}

	jwt, err := v.signer.Sign(vault.Claims{
		Issuer:   v.issuer,
		Audience: v.audience,
		Owner:    id.Owner,
		ChildID:  id.ChildID,
		RootID:   id.RootID,
		Preset:   id.Preset,
	}, time.Now())
	if err != nil {
		return "", err
	}
	tok, err := v.client.Login(ctx, jwt)
	if err != nil {
		return "", err
	}
	if tok.TTL <= 0 {
		// A row stamped with no remaining lifetime is dead on arrival, so every
		// call would log in again rather than reuse it. Refuse instead of hiding
		// the misconfiguration behind a login per call.
		return "", errors.New("vault: login returned a token with no TTL")
	}
	if err := v.store.PutToken(ctx, id.Owner, id.ChildID, tok.Accessor, tok.Value, time.Now().Add(tok.TTL)); err != nil {
		if errors.Is(err, vaultdb.ErrTokenRevoked) {
			// The row is a tombstone, so the login token just minted has no row
			// that can ever use it. Revoke it rather than leaving a live
			// credential behind for the rest of its TTL.
			v.revokeOrphanedLogin(tok.Value, id.ChildID)
			return "", errors.New("Vault token is revoked for this child")
		}
		return "", err
	}
	// A new row is only renewable if the loop knows about it, and the loop is
	// usually asleep on its tick right now. The wake makes the next pass read
	// the row, which is what schedules the renewal at two thirds of its
	// lifetime; without it a token_period shorter than the tick lapses before
	// the first renewal.
	v.wakeRenewer()
	return tok.Value, nil
}

// wakeRenewer asks the lifecycle loop to run a pass now, so a row this call
// just stored is known to it. It is nil-safe: a runtime with no loop (a
// component test) simply has nothing to wake.
func (v *vaultRuntime) wakeRenewer() {
	if v != nil && v.wake != nil {
		v.wake()
	}
}

// vaultOrphanRevokeTimeout bounds the detached context a refused login's token
// is revoked on. The resolve that minted it may already be canceled, so the
// revocation cannot ride the caller's context.
const vaultOrphanRevokeTimeout = 10 * time.Second

// revokeOrphanedLogin revokes a login token that could not be stored, best
// effort: a failure is logged (never with the token) and does not change the
// refusal the caller sees.
func (v *vaultRuntime) revokeOrphanedLogin(token, childID string) {
	ctx, cancel := context.WithTimeout(context.Background(), vaultOrphanRevokeTimeout)
	defer cancel()
	if err := v.client.RevokeSelf(ctx, token); err != nil {
		slog.Warn("vault: a login token for a revoked child could not be revoked; it stays valid until it expires",
			"child", childID, "error", err)
	}
}

// ClearRevokedToken reopens a revoked child's token row so the next resolve logs
// in again. It is the RESUME-only exception to "a revoke is final": a resumed
// child is a new use of the owner's secrets, and Task 3.1 calls this on every
// resume path, with a 10 s context, before the child runs. Nothing else may
// call it.
func (v *vaultRuntime) ClearRevokedToken(ctx context.Context, childID string) error {
	return v.store.ClearTokenRevocation(ctx, childID)
}

// resolve returns one Vault definition's env values for a child.
//
// A live dynamic row is consulted first: a leased credential exists once and is
// reused until its lease or the definition's version moves, so a second call
// costs no Vault read. A static (KV) definition is read on every call, because
// a rotation at the path must reach the next call and no lease can carry it.
func (v *vaultRuntime) resolve(ctx context.Context, id secrets.ChildIdentity, def secrets.Definition) (map[string][]byte, error) {
	if v.invalidate == nil {
		// SetVault is the only place this is installed, so a nil value means the
		// runtime was built without being attached to a Controller. Returning
		// the values anyway would hand out a plaintext no scrubber knows.
		return nil, fmt.Errorf("secret %q: Vault is not attached to this daemon", def.Name)
	}
	if id.ChildID == "" || id.Owner == "" {
		return nil, fmt.Errorf("secret %q: no child identity to resolve for", def.Name)
	}

	// One resolve per (child, definition) at a time: a second caller waits here
	// and then finds the first caller's live row, instead of reading Vault and
	// minting a second lease for the same definition. A keyed mutex keeps
	// different definitions independent and drops an entry once nobody waits.
	unlock, ok := v.resolves.lock(ctx, id.ChildID+"|"+def.ID)
	if !ok {
		return nil, fmt.Errorf("secret %q: waiting for this definition's resolution ended: %w", def.Name, ctx.Err())
	}
	defer unlock()

	if _, values, _, ok, err := v.store.ActiveDynamic(ctx, id.ChildID, def.ID, def.Version); err != nil {
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	} else if ok {
		return values, nil
	}

	token, err := v.childToken(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	}
	sec, err := v.client.Read(ctx, token, def.Path, def.KVVersion)
	if err != nil {
		if vault.IsForbidden(err) {
			return nil, fmt.Errorf("secret %q: Vault denied %s for this owner", def.Name, def.Path)
		}
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	}
	values, scrubbed, err := vaultFieldValues(def, sec.Data)
	if err != nil {
		return nil, err
	}

	if sec.LeaseID != "" {
		v.endOlderLeases(ctx, token, id, def)
		var leaseExpires time.Time
		if sec.LeaseDuration > 0 {
			leaseExpires = time.Now().Add(sec.LeaseDuration)
		}
		if _, err := v.store.PutDynamic(ctx, id.Owner, id.ChildID, def.ID, def.Version, sec.LeaseID, leaseExpires, values, scrubbed); err != nil {
			return nil, fmt.Errorf("secret %q: %w", def.Name, err)
		}
		// A lease row the loop has not read is not renewed, so it would lapse
		// with whatever it holds. The wake makes the next pass schedule the
		// renewal at two thirds of the lease instead of waiting out the tick.
		v.wakeRenewer()
	} else if err := v.store.PutStatic(ctx, id.Owner, def.ID, def.Version, values, scrubbed); err != nil {
		return nil, fmt.Errorf("secret %q: %w", def.Name, err)
	}

	// The row is committed, so the scrubber can learn the values before the
	// caller receives them. This is the ordering invariant: no output carrying a
	// value can arrive before the scrubber knows it.
	v.invalidate(id.Owner)
	return values, nil
}

// endOlderLeases ends, and best-effort revokes, every live dynamic row of this
// child for the same definition at an earlier version.
//
// The old credential is still valid in Vault until its lease expires, so it is
// revoked when the login token's role allows it. A bookkeeping failure is logged
// and does not fail the call: the new credential is already issued and its
// values are what the caller asked for, and a broken closure costs less than
// refusing the resolve and leaving the new lease untracked.
func (v *vaultRuntime) endOlderLeases(ctx context.Context, token string, id secrets.ChildIdentity, def secrets.Definition) {
	rows, err := v.store.LiveLeases(ctx)
	if err != nil {
		slog.Warn("vault: reading live leases failed; an older lease of this child stays unreferenced",
			"child", id.ChildID, "secret", def.Name, "error", err)
		return
	}
	for _, row := range rows {
		if row.ChildID != id.ChildID || row.DefinitionID != def.ID || row.Version >= def.Version || row.LeaseID == "" {
			continue
		}
		v.revokeLease(ctx, token, id, def, row.LeaseID)
		if err := v.store.EndResolution(ctx, row.ID); err != nil {
			slog.Warn("vault: ending a superseded resolution failed",
				"child", id.ChildID, "secret", def.Name, "resolution", row.ID, "error", err)
		}
	}
}

// revokeLease revokes one superseded lease. A 403 means the JWT role's policy
// lacks sys/leases/revoke, which is worth saying once per (child, definition)
// rather than once per resolve: a coordinator that moves a definition version
// repeatedly would otherwise flood the log with the same line.
func (v *vaultRuntime) revokeLease(ctx context.Context, token string, id secrets.ChildIdentity, def secrets.Definition, leaseID string) {
	err := v.client.RevokeLease(ctx, token, leaseID)
	if err == nil {
		return
	}
	if vault.IsForbidden(err) {
		v.warnOnce(id.ChildID+"|"+def.ID,
			"vault: the login role cannot revoke leases; an old credential stays valid until it expires. Grant sys/leases/revoke to the role",
			"child", id.ChildID, "secret", def.Name)
		return
	}
	slog.Warn("vault: revoking a superseded lease failed; the credential stays valid until it expires",
		"child", id.ChildID, "secret", def.Name, "error", err)
}

// warnOnce logs one message per key. Callers hold no lock: mu guards the set.
func (v *vaultRuntime) warnOnce(key, msg string, args ...any) {
	v.mu.Lock()
	seen := v.warned[key]
	v.warned[key] = true
	v.mu.Unlock()
	if seen {
		return
	}
	slog.Warn(msg, args...)
}

// vaultFieldValues maps a read's data onto the definition's env names.
//
// A declared field must be present, non-null and a JSON string, and a scrub:true
// value shorter than secrets.MinValueLen is refused because scrubbing it would
// mangle ordinary output. AllFields exposes every string key under
// secrets.GeneratedEnv(name, key) with the same checks; keys are visited in
// sorted order so the generated set is deterministic.
func vaultFieldValues(def secrets.Definition, data map[string]any) (map[string][]byte, []string, error) {
	values := make(map[string][]byte, len(def.Fields))
	scrubbed := make([]string, 0, len(def.Fields))
	add := func(key, env string, scrub bool) error {
		raw, ok := data[key]
		if !ok {
			return fmt.Errorf("secret %q: Vault response has no field %q", def.Name, key)
		}
		s, ok := raw.(string)
		if !ok {
			return fmt.Errorf("secret %q: Vault field %q is not a string", def.Name, key)
		}
		if scrub && len(s) < secrets.MinValueLen {
			return fmt.Errorf("secret %q: Vault field %q is shorter than %d bytes; mark it scrub:false if it is not secret",
				def.Name, key, secrets.MinValueLen)
		}
		values[env] = []byte(s)
		if scrub {
			scrubbed = append(scrubbed, env)
		}
		return nil
	}

	for _, f := range def.Fields {
		if err := add(f.Key, f.Env, f.Scrub); err != nil {
			return nil, nil, err
		}
	}
	if def.AllFields {
		keys := make([]string, 0, len(data))
		for k := range data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			env := secrets.GeneratedEnv(def.Name, k)
			if _, declared := values[env]; declared {
				// A declared field's env wins over the generated spelling for
				// the same key, so the definition's own mapping is what a call
				// sees.
				continue
			}
			if err := add(k, env, true); err != nil {
				return nil, nil, err
			}
		}
	}
	return values, scrubbed, nil
}
