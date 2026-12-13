// SPDX-License-Identifier: Apache-2.0

// Package pins defines durable launch pins and their prompt rendering.
package pins

import (
	"context"
	"errors"
	"time"
)

type Source string

const (
	// SourceOperator is the storage value for spawn, preset and fork instructions;
	// it does not identify the author or assert operator provenance.
	SourceOperator Source = "operator"
	SourceAgent    Source = "agent"
)

type Kind string

const (
	KindText   Kind = "text"
	KindMemory Kind = "memory"
)

const (
	MaxPins = 32
	// MaxLaunches bounds stored memory copies; staging refuses at capacity
	// rather than evicting any unresolved generation.
	MaxLaunches      = 8
	MaxRenderedBytes = 32 * 1024
)

var ErrNotFound = errors.New("pins: no such pin")

type Pin struct {
	ID          string    `json:"id"`
	ChildID     string    `json:"child_id"`
	OwnerUserID string    `json:"owner_user_id"`
	Source      Source    `json:"source"`
	Kind        Kind      `json:"kind"`
	Body        string    `json:"body"`
	Path        string    `json:"path"`
	Why         string    `json:"why"`
	CreatedAt   time.Time `json:"created_at"`
}

// AdmissionOrigin is transient: it controls availability at admission, not
// prompt authority. Do not populate it from caller-controlled provenance.
type AdmissionOrigin uint8

const (
	OriginPin AdmissionOrigin = iota + 1
	OriginSpawn
	OriginPreset
	OriginFork
)

type AdmissionPin struct {
	Pin
	Origin AdmissionOrigin
}

// Store persists pending pins and immutable launch artifacts. The caller owns
// authorization and must bind policy to the destination child's authority.
type Store interface {
	Add(ctx context.Context, p Pin, policy Policy) (Pin, error)
	// AddAll admits one ordered spawn, preset, then fork batch. First exact
	// text or path wins within its kind. Destination identity, source, IDs and
	// ordering are assigned by the store; input rows are never modified.
	AddAll(ctx context.Context, childID, owner string, ordered []AdmissionPin, policy Policy) ([]Pin, error)
	Delete(ctx context.Context, childID, id string) error
	List(ctx context.Context, childID string) ([]Pin, error)
	// SaveLaunch stages exactly one immutable artifact before launch release.
	// Retry a lost acknowledgement with the same bytes, not a fresh resolution.
	SaveLaunch(ctx context.Context, childID, daemonID, launchID string, snapshot Launch) error
	// ListLaunchIDs returns at most MaxLaunches IDs after the given exclusive
	// cursor, without reading any snapshot bodies. IDs alone are not evidence.
	ListLaunchIDs(ctx context.Context, childID, after string) ([]string, error)
	// RetireLaunches removes only the named generations, all or none, under
	// the lifecycle claim. The caller must prove EACH can no longer take
	// effect, including on the relay. Never use age/order/absence as proof.
	// A zero closedAt requires an open row and forbids retiring the confirmed
	// ID. A nonzero closedAt must come from the actual database tombstone (not
	// a timestamp sampled by the caller) and requires positive stop
	// reconciliation; it may clear the confirmed pointer for a named ID.
	// Do not reuse retired IDs or retry their old stage requests.
	RetireLaunches(ctx context.Context, childID, daemonID string, closedAt time.Time, ids []string) (int, error)
	// LoadLaunch looks up only the witnessed runtime generation, never the newest intent.
	LoadLaunch(ctx context.Context, childID, launchID string) (Snapshot, error)
	// ActivateLaunch records a positively witnessed, staged generation. Pass
	// the prior confirmed ID (empty on first activation); stale CAS loses.
	ActivateLaunch(ctx context.Context, childID, daemonID, prior, launchID string) error
	// LoadActive reads the last confirmed generation and exact snapshot in one
	// query. This is not proof of liveness when a replacement is in doubt.
	LoadActive(ctx context.Context, childID string) (launchID string, snapshot Snapshot, err error)
}
