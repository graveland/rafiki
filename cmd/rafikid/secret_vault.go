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

	// ownsChild reports whether this daemon owns a child's stored row. SetVault
	// installs it. The version-move scan fails closed when it is nil, because a
	// destructive Vault transition must never act on a row this daemon cannot
	// prove it owns.
	ownsChild func(childID string) bool
	// tokenEnded reports whether the child's Vault use has ended (exited, or an
	// aborted spawn). SetVault installs it: a late background resolve must not
	// mint or store a credential after that point.
	tokenEnded func(childID string) bool
	// resolveAllowed reports whether a Vault resolve for a child is allowed now
	// (not an exited child with no relaunch). SetVault installs it.
	resolveAllowed func(childID string) bool

	// putToken is *vaultdb.Store's PutToken in production; a test substitutes it
	// to exercise a store write that fails after Vault has already issued a
	// token.
	putToken func(ctx context.Context, owner, childID, accessor, token string, expires time.Time) error

	// wake tells the lifecycle loop that a token row was just stored, so it
	// reads the row now instead of at its next tick. nil when no loop is
	// running (a component test), which is why every call is nil-safe.
	wake func()

	// mu guards warned. logins is one context-aware keyed lock per child, so
	// concurrent first calls for the same child take one Vault login rather than
	// one each, and a waiter whose caller is canceled leaves the wait instead of
	// blocking until the holder finishes. warned is the once-per-(child,
	// definition) notice for a role that cannot revoke its leases.
	mu     sync.Mutex
	logins keyedMutex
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
		putToken: store.PutToken,
		warned:   make(map[string]bool),
	}, nil
}

// authDenied reports whether the child's Vault use is over or its state refuses
// a resolve right now.
func (v *vaultRuntime) authDenied(childID string) bool {
	if v.tokenEnded != nil && v.tokenEnded(childID) {
		return true
	}
	if v.resolveAllowed != nil && !v.resolveAllowed(childID) {
		return true
	}
	return false
}

// childToken returns the child's live Vault token, logging in and sealing a new
// one when the row is absent or expired. A REVOKED row is final: the login's
// token is refused rather than stored, so a late resolve cannot turn an ended
// child's tombstone into a live credential.
//
// The re-read under the per-child login lock is what keeps eight concurrent
// first calls to one login: the first caller seals the token before it releases
// the lock, and the rest find it in the store instead of signing another JWT.
// The lock observes the caller's context, so a canceled waiter leaves without
// waiting for the login in flight.
func (v *vaultRuntime) childToken(ctx context.Context, id secrets.ChildIdentity) (string, error) {
	if id.ChildID == "" || id.Owner == "" {
		return "", errors.New("vault: a child token needs a child id and an owner")
	}
	if v.authDenied(id.ChildID) {
		return "", errors.New("the child's Vault token is revoked")
	}
	if _, _, token, _, ok, err := v.store.Token(ctx, id.ChildID); err != nil {
		return "", err
	} else if ok {
		return token, nil
	}

	unlock, ok := v.logins.lock(ctx, id.ChildID)
	if !ok {
		return "", fmt.Errorf("vault: waiting for this child's Vault login ended: %w", ctx.Err())
	}
	defer unlock()
	if v.authDenied(id.ChildID) {
		return "", errors.New("the child's Vault token is revoked")
	}
	if _, _, token, _, ok, err := v.store.Token(ctx, id.ChildID); err != nil {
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
		// A token stamped with no remaining lifetime is dead on arrival, so every
		// call would log in again rather than reuse it. The token still exists in
		// Vault, so it is revoked before the misconfiguration is reported.
		v.revokeUnstoredLogin(tok.Value, id.ChildID)
		return "", errors.New("vault: login returned a token with no TTL")
	}
	if tok.Accessor == "" {
		// An empty accessor cannot name the token's GENERATION, which the stored
		// row and every deferred tombstone bind to: a row with no accessor would
		// let a stale retry revoke a newer token. The token is revoked rather
		// than stored, exactly like one whose row could not be written.
		v.revokeUnstoredLogin(tok.Value, id.ChildID)
		return "", errors.New("vault: login returned a token with no accessor")
	}
	if v.authDenied(id.ChildID) {
		v.revokeUnstoredLogin(tok.Value, id.ChildID)
		return "", errors.New("the child's Vault token is revoked")
	}
	if err := v.putToken(ctx, id.Owner, id.ChildID, tok.Accessor, tok.Value, time.Now().Add(tok.TTL)); err != nil {
		// Whatever the store's reason, the freshly minted token has no row that
		// can ever renew or revoke it. A database outage after issuance would
		// otherwise mint one live token per retry, bounded only by Vault's TTL,
		// so it is revoked now. A tombstone keeps its own refusal text.
		v.revokeUnstoredLogin(tok.Value, id.ChildID)
		if errors.Is(err, vaultdb.ErrTokenRevoked) {
			return "", errors.New("the child's Vault token is revoked")
		}
		return "", err
	}
	// A use end that raced the store write is final: revoke the token just
	// stored and tombstone the row so nothing later reuses it.
	if v.authDenied(id.ChildID) {
		v.revokeUnstoredLogin(tok.Value, id.ChildID)
		_ = v.store.MarkTokenRevoked(context.WithoutCancel(ctx), id.ChildID)
		return "", errors.New("the child's Vault token is revoked")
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

// vaultOrphanRevokeTimeout bounds the detached context a login token or lease
// is revoked on when its row could not be written. The resolve that minted it
// may already be canceled, so the revocation cannot ride the caller's context.
const vaultOrphanRevokeTimeout = 10 * time.Second

// revokeUnstoredLogin revokes a login token that has no stored row, best
// effort: a failure is logged (never with the token) and does not change the
// refusal the caller sees.
func (v *vaultRuntime) revokeUnstoredLogin(token, childID string) {
	ctx, cancel := context.WithTimeout(context.Background(), vaultOrphanRevokeTimeout)
	defer cancel()
	if err := v.client.RevokeSelf(ctx, token); err != nil {
		slog.Warn("vault: a login token that could not be stored could not be revoked; it stays valid until it expires",
			"child", childID, "error", err)
	}
}

// revokeUnstoredLease revokes a leased credential whose resolution row could
// not be written, best effort and on a detached context: the child-token revoke
// at end of use is the backstop, but leaving this alone would let the credential
// live out its whole lease with no row and no scrub membership. Only local
// identifiers are logged, never the lease id or a value.
func (v *vaultRuntime) revokeUnstoredLease(token, childID, secret, leaseID string) {
	if leaseID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), vaultOrphanRevokeTimeout)
	defer cancel()
	err := v.client.RevokeLease(ctx, token, leaseID)
	switch {
	case err == nil, vault.IsNotFound(err):
		return
	case vault.IsForbidden(err):
		v.warnOnce(childID+"|"+secret+"|unstored-lease",
			"vault: the login role cannot revoke leases; a credential whose resolution could not be stored stays valid until it expires. Grant sys/leases/revoke to the role",
			"child", childID, "secret", secret)
	default:
		slog.Warn("vault: a leased credential that could not be stored could not be revoked; it stays valid until it expires",
			"child", childID, "secret", secret, "error", err)
	}
}

// ClearRevokedToken reopens a revoked child's token row so the next resolve logs
// in again. It is the RESUME-only exception to "a revoke is final": a resumed
// child is a new use of the owner's secrets, and Task 3.1 calls this on every
// resume path, with a 10 s context, before the child runs. Nothing else may
// call it.
//
// It reports whether it reopened a row. A live (or absent) row is a no-op, and
// a caller must not put a tombstone back for a relaunch that never reopened one.
func (v *vaultRuntime) ClearRevokedToken(ctx context.Context, childID string) (bool, error) {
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
	if v.authDenied(id.ChildID) {
		return nil, fmt.Errorf("secret %q: the child's Vault token is revoked", def.Name)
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
		// The lease was issued but no row will reference it, so it is revoked
		// rather than left to expire unreferenced.
		v.revokeUnstoredLease(token, id.ChildID, def.Name, sec.LeaseID)
		return nil, err
	}

	if v.authDenied(id.ChildID) {
		v.revokeUnstoredLease(token, id.ChildID, def.Name, sec.LeaseID)
		return nil, fmt.Errorf("secret %q: the child's Vault token is revoked", def.Name)
	}
	if sec.LeaseID != "" {
		v.endOlderLeases(ctx, token, id, def)
		var leaseExpires time.Time
		if sec.LeaseDuration > 0 {
			leaseExpires = time.Now().Add(sec.LeaseDuration)
		}
		rowID, err := v.store.PutDynamic(ctx, id.Owner, id.ChildID, def.ID, def.Version, sec.LeaseID, leaseExpires, values, scrubbed)
		if err != nil {
			// A database outage here would otherwise mint one lease per retry,
			// each tracked by no row and renewed by no loop, so the lease is
			// revoked now. The child-token revoke at end of use is the backstop.
			v.revokeUnstoredLease(token, id.ChildID, def.Name, sec.LeaseID)
			return nil, fmt.Errorf("secret %q: %w", def.Name, err)
		}
		if v.authDenied(id.ChildID) {
			// The use ended while this resolution was being stored: end the row
			// and revoke the lease rather than leave a live credential behind.
			if endErr := v.store.EndResolution(context.WithoutCancel(ctx), rowID); endErr != nil {
				slog.Warn("vault: ending a resolution whose use ended was refused", "child", id.ChildID, "secret", def.Name, "error", endErr)
			}
			v.revokeUnstoredLease(token, id.ChildID, def.Name, sec.LeaseID)
			return nil, fmt.Errorf("secret %q: the child's Vault token is revoked", def.Name)
		}
		// A lease row the loop has not read is not renewed, so it would lapse
		// with whatever it holds. The wake makes the next pass schedule the
		// renewal at two thirds of the lease instead of waiting out the tick.
		v.wakeRenewer()
	} else {
		if v.authDenied(id.ChildID) {
			return nil, fmt.Errorf("secret %q: the child's Vault token is revoked", def.Name)
		}
		if err := v.store.PutStatic(ctx, id.Owner, def.ID, def.Version, values, scrubbed); err != nil {
			return nil, fmt.Errorf("secret %q: %w", def.Name, err)
		}
	}

	// The row is committed, so the scrubber can learn the values before the
	// caller receives them. This is the ordering invariant: no output carrying a
	// value can arrive before the scrubber knows it.
	v.invalidate(id.Owner)
	return values, nil
}

// primeOwner teaches the owner's scrubber the current value of each static
// (KV v2) Vault definition in defs, without any child having used it.
//
// A Vault value joins the scrub set when a resolution row holds it, and a row
// is written only when a call attaches the definition. Until then the value is
// unknown, so a file or a command that prints it (a .env, a config file) comes
// back in the clear. The static row is owner-scoped, so it needs no child: the
// login is the owner's own, exactly the JWT an import signs (no child, root or
// preset), and the owner's own policy decides what it may read.
//
// Only a path that is a KV v2 read path is read. Any other path may be a
// dynamic engine, and a read there would mint a lease that nothing tracks or
// revokes just to learn a value. A KV path that answers with a lease anyway is
// never stored, and the lease is revoked.
//
// One definition failing (denied, missing, a value too short to scrub) is
// logged with local identifiers and does not stop the rest. The scrubber is
// invalidated once, after every row is committed, so no output can carry a
// value the scrubber was about to learn. The login token is revoked on every
// exit path.
func (v *vaultRuntime) primeOwner(ctx context.Context, owner string, defs []secrets.Definition) {
	if v.invalidate == nil || owner == "" {
		return
	}
	var kv []secrets.Definition
	for _, d := range defs {
		if d.Source == secrets.SourceVault && vault.IsKVv2Path(d.Path) {
			kv = append(kv, d)
		}
	}
	if len(kv) == 0 {
		return
	}
	unlock, ok := v.resolves.lock(ctx, "prime|"+owner)
	if !ok {
		return
	}
	defer unlock()

	jwt, err := v.signer.Sign(vault.Claims{Issuer: v.issuer, Audience: v.audience, Owner: owner}, time.Now())
	if err != nil {
		slog.Warn("vault prime: sign login JWT failed", "owner", owner, "error", err)
		return
	}
	tok, err := v.client.Login(ctx, jwt)
	if err != nil {
		slog.Warn("vault prime: login failed", "owner", owner, "error", err)
		return
	}
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), vaultOrphanRevokeTimeout)
		defer cancel()
		if rerr := v.client.RevokeSelf(rctx, tok.Value); rerr != nil {
			slog.Warn("vault prime: revoke login token failed", "owner", owner, "error", rerr)
		}
	}()

	wrote := false
	for _, def := range kv {
		sec, err := v.client.Read(ctx, tok.Value, def.Path, def.KVVersion)
		if err != nil {
			slog.Warn("vault prime: read failed", "owner", owner, "secret", def.Name, "error", err)
			continue
		}
		if sec.LeaseID != "" {
			slog.Warn("vault prime: a KV path answered with a lease; not stored", "owner", owner, "secret", def.Name)
			v.revokeUnstoredLease(tok.Value, "prime", def.Name, sec.LeaseID)
			continue
		}
		values, scrubbed, err := vaultFieldValues(def, sec.Data)
		if err != nil {
			slog.Warn("vault prime: definition does not match its entry", "owner", owner, "secret", def.Name, "error", err)
			continue
		}
		if err := v.store.PutStatic(ctx, owner, def.ID, def.Version, values, scrubbed); err != nil {
			slog.Warn("vault prime: storing the resolution failed", "owner", owner, "secret", def.Name, "error", err)
			continue
		}
		wrote = true
	}
	if wrote {
		v.invalidate(owner)
	}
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
		if v.ownsChild == nil || !v.ownsChild(row.ChildID) {
			// Another daemon's child row: ending it here would clear a credential
			// that daemon's resolve is about to use, so the row is left alone. A
			// nil predicate fails closed for the same reason.
			slog.Warn("vault: leaving a superseded resolution this daemon does not own",
				"child", row.ChildID, "secret", def.Name, "resolution", row.ID)
			continue
		}
		v.revokeLease(ctx, token, id, def, row.LeaseID)
		if err := v.store.EndResolution(ctx, row.ID); err != nil {
			slog.Warn("vault: ending a superseded resolution failed",
				"child", id.ChildID, "secret", def.Name, "resolution", row.ID, "error", err)
		}
	}
}

// vaultOwnsChildRow reports whether this daemon owns childID's stored row.
// Unlike ownsChildRow it fails closed for a child it cannot see: a destructive
// Vault transition must never proceed on a row this daemon cannot prove it
// owns. SetVault installs it as vaultRuntime.ownsChild.
func (c *Controller) vaultOwnsChildRow(childID string) bool {
	if c == nil || c.st == nil || childID == "" {
		return false
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return false
	}
	return c.ownsChildRow(snap)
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
//
// An all-fields key is the Vault server's chosen text, so an error about one
// names the generated env spelling (safe characters, derived through
// GeneratedEnv) rather than echoing the raw key into an agent-visible error.
func vaultFieldValues(def secrets.Definition, data map[string]any) (map[string][]byte, []string, error) {
	values := make(map[string][]byte, len(def.Fields))
	scrubbed := make([]string, 0, len(def.Fields))
	// shown is what an error calls the field: the definition's own key for a
	// declared field, the validated generated env name for an all-fields one.
	add := func(key, env, shown string, scrub bool) error {
		raw, ok := data[key]
		if !ok {
			return fmt.Errorf("secret %q: Vault response has no field %q", def.Name, shown)
		}
		s, ok := raw.(string)
		if !ok {
			return fmt.Errorf("secret %q: Vault field %q is not a string", def.Name, shown)
		}
		if scrub && len(s) < secrets.MinValueLen {
			return fmt.Errorf("secret %q: Vault field %q is shorter than %d bytes; mark it scrub:false if it is not secret",
				def.Name, shown, secrets.MinValueLen)
		}
		values[env] = []byte(s)
		if scrub {
			scrubbed = append(scrubbed, env)
		}
		return nil
	}

	for _, f := range def.Fields {
		if err := add(f.Key, f.Env, f.Key, f.Scrub); err != nil {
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
			if err := add(k, env, env, true); err != nil {
				return nil, nil, err
			}
		}
	}
	return values, scrubbed, nil
}
