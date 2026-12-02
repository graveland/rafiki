// SPDX-License-Identifier: Apache-2.0

// Package darajapool holds the daemon's live daraja connections and the
// credentials that admit them.
//
// Deliberately NOT execpool.Pool. That type carries database rows, health
// polling, park windows, workspace provisioning and admission selectors, none
// of which apply here: a daraja has no row, is one-to-one with a child the
// daemon already knows, and is replaced rather than repaired.
package darajapool

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"net/http"
	"sync"

	"go.graveland.dev/rafiki/pkg/upgradeconn"
)

// Registry mints one-shot launch tickets and holds per-child reconnect
// credentials.
//
// Everything is in memory and nothing is persisted, matching
// execpool.TicketRegistry's reasoning: a ticket is meaningful only while the
// daemon that minted it is running, and a reconnect credential names a process
// that dies with this daemon's ability to reach it. A restart therefore answers
// every reconnect with 401, and daraja exits, taking claude with it. That is
// intended — the daemon relaunches with --resume — but it means a rafikid
// restart ends every live daraja, and anyone surprised by that should read
// this comment rather than hunt a bug.
type Registry struct {
	mu          sync.Mutex
	tickets     map[string]string            // ticket -> childID
	creds       map[string]string            // childID -> credential
	generations map[string][sha256.Size]byte // childID -> digest of redeemed ticket
}

func NewRegistry() *Registry {
	return &Registry{tickets: map[string]string{}, creds: map[string]string{}, generations: make(map[string][sha256.Size]byte)}
}

func newSecret() (string, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("darajapool: generate secret: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf[:]), nil
}

func (r *Registry) MintTicket(childID string) (string, error) {
	tk, err := newSecret()
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	r.tickets[tk] = childID
	r.mu.Unlock()
	return tk, nil
}

// RedeemTicket consumes a ticket. One-shot: replaying one must not authenticate
// a second daraja onto the same child.
func (r *Registry) RedeemTicket(ticket string) (string, bool) {
	if ticket == "" {
		return "", false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.tickets[ticket]
	if ok {
		delete(r.tickets, ticket)
	}
	return id, ok
}

func (r *Registry) RevokeTicket(ticket string) {
	r.mu.Lock()
	delete(r.tickets, ticket)
	r.mu.Unlock()
}

// IssueCredential replaces any credential this child had, so the newest
// connection is the only one that can come back.
func (r *Registry) IssueCredential(childID string) (string, error) {
	cred, err := newSecret()
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	r.creds[childID] = cred
	r.mu.Unlock()
	return cred, nil
}

// CheckCredential reports whether cred is childID's current credential.
//
// Constant-time compare: this is a bearer secret presented by an unauthenticated
// peer, and the tickets/credentials here are the only thing standing between a
// local process and another child's conversation.
func (r *Registry) CheckCredential(cred, childID string) bool {
	if cred == "" {
		return false
	}
	r.mu.Lock()
	want := r.creds[childID]
	r.mu.Unlock()
	if want == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(cred), []byte(want)) == 1
}

// Forget ends a child's ability to connect at all. Called when the child is
// killed or closed.
func (r *Registry) Forget(childID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.creds, childID)
	delete(r.generations, childID)
	for tk, id := range r.tickets {
		if id == childID {
			delete(r.tickets, tk)
		}
	}
}

// rotate authenticates and updates a reconnect credential atomically with its
// launch identity, so a handshake cannot resurrect a revoked generation.
func (r *Registry) rotate(scheme upgradeconn.Scheme, secret, childID string) (relayIdentity, string, error) {
	cred, err := newSecret()
	if err != nil {
		return relayIdentity{}, "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch scheme {
	case upgradeconn.SchemeTicket:
		id, ok := r.tickets[secret]
		if !ok {
			return relayIdentity{}, "", &upgradeconn.Refusal{Status: http.StatusUnauthorized, Reason: "ticket is unknown, already used, or revoked"}
		}
		childID = id
		delete(r.tickets, secret)
		r.generations[childID] = sha256.Sum256([]byte(secret))
	case upgradeconn.SchemeBearer:
		if childID == "" || secret == "" || subtle.ConstantTimeCompare([]byte(secret), []byte(r.creds[childID])) != 1 {
			return relayIdentity{}, "", &upgradeconn.Refusal{Status: http.StatusUnauthorized, Reason: "credential does not match this child"}
		}
	}
	r.creds[childID] = cred
	return relayIdentity{childID: childID, digest: r.generations[childID], credential: cred}, cred, nil
}

func (r *Registry) revokeLaunch(childID, ticket string, digest [sha256.Size]byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tickets[ticket] == childID {
		delete(r.tickets, ticket)
	}
	if current, ok := r.generations[childID]; ok && current == digest {
		delete(r.generations, childID)
		delete(r.creds, childID)
		return true
	}
	return false
}

func (r *Registry) isLaunch(childID string, digest [sha256.Size]byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.generations[childID]
	return ok && current == digest
}
