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
	MaxPins          = 32
	MaxRenderedBytes = 32 * 1024
)

var ErrNotFound = errors.New("pins: no such pin")

type Pin struct {
	ID, ChildID, OwnerUserID string
	Source                   Source
	Kind                     Kind
	Body, Path, Why          string
	CreatedAt                time.Time
}

// Store persists pending pins and immutable launch artifacts. The caller owns
// authorization; in particular CopyTo's resolver must use destination authority.
type Store interface {
	Add(ctx context.Context, p Pin, policy Policy) (Pin, error)
	Delete(ctx context.Context, childID, id string) error
	List(ctx context.Context, childID string) ([]Pin, error)
	// CopyTo copies the source child’s live pins as destination instructions.
	// It never changes the original child’s pin sources.
	CopyTo(ctx context.Context, fromChildID, toChildID, owner string, policy Policy) (int, error)
	// SaveLaunch stages exactly one immutable artifact before launch release.
	// Retry a lost acknowledgement with the same bytes, not a fresh resolution.
	SaveLaunch(ctx context.Context, childID, launchID string, snapshot Launch) error
	// LoadLaunch looks up only the witnessed runtime generation, never the newest intent.
	LoadLaunch(ctx context.Context, childID, launchID string) (Snapshot, error)
	// ActivateLaunch records a positively witnessed, staged generation. Pass
	// the prior confirmed ID (empty on first activation); stale CAS loses.
	ActivateLaunch(ctx context.Context, childID, daemonID, prior, launchID string) error
	// LoadActive reads the last confirmed generation and exact snapshot in one
	// query. This is not proof of liveness when a replacement is in doubt.
	LoadActive(ctx context.Context, childID string) (launchID string, snapshot Snapshot, err error)
}
