// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/users"
)

// ChildOwnerLookup resolves a childID to the id of the user who spawned it.
// ok is false when childID is unknown to the daemon (foreign, closed, never
// existed, or empty) — resolve() treats that the same as a missing
// X-Rafiki-Session header: fall back to the anonymous identity rather than
// fail the request.
type ChildOwnerLookup func(childID string) (userID string, ok bool)

// ChildTokenLookup resolves a per-child secret to the child that holds it and
// that child's owner. ok is false for an unknown or expired secret.
type ChildTokenLookup func(token string) (childID, ownerUserID string, ok bool)

// ChildTokenProofLookup is the outage-aware form of ChildTokenLookup used for
// the proxy's X-Rafiki-Child-Token proof. A non-nil err means the lookup could
// not be performed, never that the token is bad. An ownerless child resolves
// with an empty ownerUserID: it may select the central key only.
type ChildTokenProofLookup func(token string) (childID, ownerUserID string, ok bool, err error)

// DefaultAuthCacheTTL bounds how long a verified token is trusted without
// re-checking the store. Daemon-side revocation (Connect's RevokeToken,
// Controller.UserRm) purges the cache through the forget hook on the stream
// registry (cmd/rafikid/stream_revoke.go), so it takes effect on NEW requests
// immediately; the remaining lag is the span of a single store read, not the
// TTL. The TTL therefore bounds only revocation written to the store behind
// the daemon's back (the host CLI), whose next request re-checks within this
// window. It says nothing about a stream already open. What cuts an open
// stream, and deliberately what does not, is documented on streamRegistry
// (cmd/rafikid/stream_revoke.go).
const DefaultAuthCacheTTL = 5 * time.Second

// UserTokenAuth authenticates proxy-face requests against the users table,
// plus the daemon's per-boot child secret.
//
// Tokens arrive via `X-Rafiki-Token`, `Authorization: Bearer` or `x-api-key`
// — Anthropic-protocol clients like Claude Code send the middle or last.
// `X-Rafiki-Token` additionally means the request's Authorization header
// belongs to the caller and is forwarded upstream (see PassthroughCredential).
//
// The cache exists because this runs PER REQUEST, unlike the control plane's
// once-per-connection handshake. It is keyed by digest rather than plaintext
// so a heap dump does not hand over live credentials.
type UserTokenAuth struct {
	store      users.Store
	childToken string
	ttl        time.Duration

	mu    sync.Mutex
	cache map[string]cachedIdentity

	childOwnerLookup ChildOwnerLookup
	childTokenLookup ChildTokenLookup
	childProofLookup ChildTokenProofLookup
}

type cachedIdentity struct {
	id      Identity
	expires time.Time
}

func NewUserTokenAuth(store users.Store, childToken string, ttl time.Duration) *UserTokenAuth {
	if ttl <= 0 {
		ttl = DefaultAuthCacheTTL
	}
	return &UserTokenAuth{
		store:      store,
		childToken: childToken,
		ttl:        ttl,
		cache:      make(map[string]cachedIdentity),
	}
}

// SetChildOwnerLookup wires the daemon-level lookup used to attribute a
// child-secret-authenticated request to the user who spawned that child. Nil
// (the zero value, before this is called) is a supported configuration:
// resolve() then falls back to the anonymous identity for every child
// request, exactly as before this hook existed. Mirrors the setter-injection
// pattern MessagesProxy.SetQuotaStore already uses. Call once before serving
// traffic — not safe to change concurrently with requests in flight, same as
// SetQuotaStore.
func (a *UserTokenAuth) SetChildOwnerLookup(lookup ChildOwnerLookup) {
	a.childOwnerLookup = lookup
}

// SetChildTokenLookup wires the daemon-level lookup that resolves a per-child
// secret — minted by the daemon at spawn and delivered to the child by
// environment only — to the child that holds it and that child's owner. Nil
// (the zero value, before this is called) is a supported configuration:
// resolve() then never matches a per-child secret, exactly as before this
// hook existed. Call once before serving traffic — not safe to change
// concurrently with requests in flight, same as SetChildOwnerLookup.
func (a *UserTokenAuth) SetChildTokenLookup(lookup ChildTokenLookup) {
	a.childTokenLookup = lookup
}

// SetChildTokenProofLookup wires the outage-aware lookup for the proxy's
// X-Rafiki-Child-Token proof. Unset (the zero value), the header resolves
// through SetChildTokenLookup with no outage path. Call once before serving
// traffic, same as SetChildTokenLookup.
func (a *UserTokenAuth) SetChildTokenProofLookup(lookup ChildTokenProofLookup) {
	a.childProofLookup = lookup
}

// ErrAuthUnavailable distinguishes "I could not check" from "invalid". It is
// exported because mounts that must ANSWER a credential rather than merely
// enrich a request with it (the Connect UDS interceptor) need to tell the two
// apart: an outage is Unavailable, never a rejection of the caller's token.
var ErrAuthUnavailable = errors.New("identity store unavailable")

func (a *UserTokenAuth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, passthrough := credential(r)
		if token == "" {
			http.Error(w, "missing credentials (Authorization: Bearer, x-api-key or X-Rafiki-Token)", http.StatusUnauthorized)
			return
		}
		id, err := a.resolve(r.Context(), token, r.Header.Get("X-Rafiki-Session"))
		if errors.Is(err, ErrAuthUnavailable) {
			// 503, never 401: a 401 tells the client its credential is bad
			// and clients respond by discarding it. A database blip must
			// not log out the whole fleet. The store's error text stays
			// here — this caller has not proved who it is.
			http.Error(w, "identity store unavailable", http.StatusServiceUnavailable)
			return
		}
		if err != nil {
			http.Error(w, "unknown token", http.StatusUnauthorized)
			return
		}
		// A notify-scoped token is confined at the door, not by the handlers:
		// it names one procedure and may reach nothing else on any face —
		// the LLM proxies, the MCP surface and every other Control RPC
		// included. The Connect mounts re-check this in their policy gate
		// (authorizeControlProcedure); this is the one place that covers the
		// non-Connect faces too.
		if id.Via == ProvenanceNotify && r.URL.Path != rafikiv1connect.ControlNotifyProcedure {
			http.Error(w, "notify-scoped token may only call "+rafikiv1connect.ControlNotifyProcedure, http.StatusForbidden)
			return
		}

		ctx := WithIdentity(r.Context(), &id)
		// The shared boot credential authenticates the existing managed
		// proxy lane, including ownerless children. Keep this attribution
		// private to capture; it confers no Control/MCP child authority.
		if id.Via != ProvenanceChildToken && a.isBootChildToken(token) {
			ctx = context.WithValue(ctx, captureBootSessionKey{}, r.Header.Get("X-Rafiki-Session"))
		}
		if proof := r.Header.Get(proxyenv.ChildTokenHeader); proof != "" {
			childID, owner, ok, err := a.resolveChildProof(proof)
			if errors.Is(err, ErrAuthUnavailable) {
				http.Error(w, "child token lookup unavailable", http.StatusServiceUnavailable)
				return
			}
			if err != nil || !ok || childID == "" {
				http.Error(w, "unknown child token", http.StatusUnauthorized)
				return
			}
			if session := r.Header.Get("X-Rafiki-Session"); session != "" && session != childID {
				http.Error(w, "child token does not match the requested session", http.StatusForbidden)
				return
			}
			ctx = withVerifiedChild(ctx, VerifiedChild{ChildID: childID, OwnerUserID: owner})
		}
		if passthrough {
			// X-Rafiki-Token means "Authorization is mine, bill it
			// upstream", so both of these fail CLOSED. Proceeding would
			// charge the daemon's key — the exact outcome the caller opted
			// out of — with no error and no log to notice it by.
			cred := r.Header.Get("Authorization")
			if cred == "" {
				http.Error(w, "X-Rafiki-Token means passthrough auth, but no Authorization credential was supplied to forward upstream", http.StatusUnauthorized)
				return
			}
			// Never relay a rafiki credential to the upstream provider: a
			// client that puts the same token in both headers would ship
			// our secret to a third party and get an opaque 401 back.
			switch _, err := a.resolve(r.Context(), strings.TrimPrefix(cred, "Bearer "), ""); {
			case err == nil:
				http.Error(w, "Authorization carries a rafiki token, not an upstream credential; passthrough auth needs your provider credential there", http.StatusUnauthorized)
				return
			case errors.Is(err, ErrAuthUnavailable):
				// Could not check — which is not the same as "checked, and it
				// is not ours". This guard exists to stop rafiki's own
				// credential being shipped to a third party, so an
				// unanswerable check fails CLOSED. Letting it through would
				// mean a database blip is all it takes to leak the daemon's
				// token upstream, where it earns an opaque 401 and no log.
				http.Error(w, "identity store unavailable", http.StatusServiceUnavailable)
				return
			}
			ctx = WithPassthroughCredential(ctx, cred)
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// IdentifyStrict resolves the credential carried in header values, for a
// mount that must REFUSE a bad credential the same way the framed unix socket
// refuses a bad credential: both planes must agree, because one that
// swallows an invalid credential and one that refuses it answer the same
// operator differently. The outcomes are distinct on purpose:
//
//   - no credential at all → (nil, nil): proceed anonymous. The mount's own
//     trust mechanism (the socket) decided admission; a credential was never
//     the price of entry.
//   - credential resolves → (id, nil).
//   - credential unknown → (nil, users.ErrNotFound): a REFUSAL, never a
//     downgrade to anonymous — a client that presented a token expected it to
//     mean something, and running it anonymously would attribute another
//     user's (or the daemon bucket's) work to the wrong owner.
//   - store could not be checked → (nil, ErrAuthUnavailable): also a refusal,
//     but as an outage — never worded as an invalid credential, and never
//     with the store's own error text.
func (a *UserTokenAuth) IdentifyStrict(ctx context.Context, h http.Header) (*Identity, error) {
	token, _ := CredentialFromHeader(h)
	if token == "" {
		return nil, nil
	}
	id, err := a.resolve(ctx, token, h.Get("X-Rafiki-Session"))
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// ForgetToken purges every cached identity that authenticated under tokenID,
// and ForgetUser every identity of userID. Revocation is a security act, so
// it must refuse the NEXT request, not merely the one after the TTL — these
// are what make a daemon-side revocation (streamRegistry.revokeToken /
// revokeUser, via the registry's forget hook) refuse new requests immediately
// instead of answering a revoked credential from cache for up to the TTL.
// Call them AFTER the store row is tombstoned and BEFORE cutting open
// streams: a stream cut and re-opened in the same instant must not
// re-register under an identity re-forged from a warm cache.
//
// An empty argument is a no-op — it matches nothing (the cache only ever
// holds identities with a non-empty TokenID and UserID), so an unresolved
// target must purge nothing rather than everything.
func (a *UserTokenAuth) ForgetToken(tokenID string) {
	if tokenID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for key, e := range a.cache {
		if e.id.TokenID == tokenID {
			delete(a.cache, key)
		}
	}
}

// ForgetUser is the user-removal half of ForgetToken: every credential the
// user held is dead, so every cached identity of theirs goes with it.
// See ForgetToken for the contract.
func (a *UserTokenAuth) ForgetUser(userID string) {
	if userID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for key, e := range a.cache {
		if e.id.UserID == userID {
			delete(a.cache, key)
		}
	}
}

func (a *UserTokenAuth) isBootChildToken(token string) bool {
	return a.childToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(a.childToken)) == 1
}

// resolveChildProof resolves the X-Rafiki-Child-Token header through the
// outage-aware lookup when wired, otherwise through the ordinary child-token
// lookup. An ownerless child keeps its empty owner; only a missing or expired
// secret is not ok.
func (a *UserTokenAuth) resolveChildProof(token string) (childID, ownerUserID string, ok bool, err error) {
	if a.childProofLookup != nil {
		childID, ownerUserID, ok, err = a.childProofLookup(token)
		if errors.Is(err, ErrAuthUnavailable) {
			return "", "", false, err
		}
		if err != nil {
			return "", "", false, ErrAuthUnavailable
		}
		if !ok || childID == "" {
			return "", "", false, nil
		}
		return childID, ownerUserID, true, nil
	}
	if a.childTokenLookup != nil {
		cid, uid, found := a.childTokenLookup(token)
		if found && cid != "" {
			return cid, uid, true, nil
		}
	}
	return "", "", false, nil
}

// resolve returns the identity for token; the per-child and per-boot child
// credentials are both checked before any cache access.
func (a *UserTokenAuth) resolve(ctx context.Context, token string, childID string) (Identity, error) {
	// A per-child secret resolves BEFORE the per-boot comparison, so it can
	// never be shadowed by (or collapse into) the shared boot secret, and
	// before the cache below. Deliberately never cached: a cached entry
	// outlives the child and keeps answering for a dead id, so closing or
	// revoking a child must take effect on the next request rather than
	// after the TTL. The lookup is an in-memory daemon map, not the users
	// store, so skipping the cache here is not a database round trip.
	if a.childTokenLookup != nil {
		if cid, uid, ok := a.childTokenLookup(token); ok && cid != "" && uid != "" {
			return Identity{UserID: uid, ChildID: cid, Via: ProvenanceChildToken}, nil
		}
	}

	// The child secret never reaches the store: it is a daemon-internal
	// credential minted per boot, and it must keep working in bootstrap mode
	// when no users exist at all. Constant-time so it is not timing-probeable.
	if a.isBootChildToken(token) {
		if a.childOwnerLookup != nil && childID != "" {
			if uid, ok := a.childOwnerLookup(childID); ok && uid != "" {
				// Attribution, not authority: the UserID bills the child's LLM
				// turns to its owner, and the provenance is what keeps the
				// agent-control surfaces from mistaking that for a user
				// credential.
				return Identity{UserID: uid, Via: ProvenanceChildAttributed}, nil
			}
		}
		return Identity{}, nil
	}

	// A nil store is a supported configuration (RAFIKI_DB unset): it means
	// "no users exist", so every user token is unknown rather than a panic.
	if a.store == nil {
		return Identity{}, users.ErrNotFound
	}

	key := users.HashToken(token)
	now := time.Now()

	a.mu.Lock()
	if e, ok := a.cache[key]; ok && now.Before(e.expires) {
		a.mu.Unlock()
		return e.id, nil
	}
	a.mu.Unlock()

	uid, err := a.store.Authenticate(ctx, token)
	if errors.Is(err, users.ErrNotFound) {
		return Identity{}, users.ErrNotFound
	}
	if err != nil {
		return Identity{}, ErrAuthUnavailable
	}

	id, err := identityFromStoreRow(uid)
	if err != nil {
		return Identity{}, err
	}
	a.mu.Lock()
	a.cache[key] = cachedIdentity{id: id, expires: now.Add(a.ttl)}
	// Opportunistic sweep: entries are tiny and the population is the number
	// of users, so a full scan on insert is cheaper than a timer goroutine.
	for k, e := range a.cache {
		if now.After(e.expires) {
			delete(a.cache, k)
		}
	}
	a.mu.Unlock()
	return id, nil
}

// identityFromStoreRow turns the identity Store.Authenticate returned for a
// token into the identity this face runs the request as, or refuses it.
//
// The row's capability set decides the provenance, and the set is honoured in
// exactly two shapes:
//
//   - nil — the column is NULL, which means full user authority. Every token
//     minted before capabilities existed is here, and resolves to
//     ProvenanceUser exactly as it always did.
//   - exactly {notify} — ProvenanceNotify: Control.Notify and nothing else,
//     with the caller still named (UserID/Username/TokenID carried through,
//     so the notification lands on that user's own agents and the credential
//     stays revocable) and IsAdmin forced false whatever the row says: a
//     narrowed token must never inherit the operator bit.
//
// Anything else is REFUSED with users.ErrNotFound — the same answer an
// unknown token gets, so both faces refuse it identically (401 on the proxy
// face, Unauthenticated "invalid auth token" on the Connect mounts) — rather
// than being collapsed into one of the two shapes above. That covers '{}'
// (a token minted to do nothing), a duplicate {notify,notify}, {notify,admin}
// and any capability name a future release drops: a set this code does not
// understand must never widen into full user authority, and "narrowed to
// nothing" must not silently become "narrowed to notify". A {notify} row that
// names no user is refused too — the notify path resolves its target against
// the caller's owner, and an identity with no owner is not the anonymous
// caller but an unattributable one.
//
// The check lives here rather than in usersdb.Store.Authenticate because this
// is the layer that turns a row into authority, and it is the only caller of
// that method — a store-level refusal would have to answer "invalid" from a
// layer that cannot tell an outage from an answer. MintToken already refuses
// to WRITE any of these sets (users.ValidCapabilities), so a row this refuses
// can only have arrived by direct SQL.
func identityFromStoreRow(uid users.Identity) (Identity, error) {
	switch {
	case uid.Capabilities == nil:
		return Identity{
			UserID:   uid.UserID,
			Username: uid.Username,
			IsAdmin:  uid.IsAdmin,
			TokenID:  uid.TokenID,
			Via:      ProvenanceUser,
		}, nil
	case len(uid.Capabilities) == 1 && uid.Capabilities[0] == users.CapabilityNotify && uid.UserID != "":
		return Identity{
			UserID:   uid.UserID,
			Username: uid.Username,
			IsAdmin:  false,
			TokenID:  uid.TokenID,
			Via:      ProvenanceNotify,
		}, nil
	}
	return Identity{}, users.ErrNotFound
}
