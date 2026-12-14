// SPDX-License-Identifier: Apache-2.0

// Package compactops defines the persisted agent compaction operation.
package compactops

import (
	"context"
	"errors"
	"time"
)

type Phase string

const (
	PhaseAdmitted    Phase = "admitted"
	PhaseDraining    Phase = "draining"
	PhaseRelaunching Phase = "relaunching"
	PhaseDelivering  Phase = "delivering"
	PhaseDone        Phase = "done"
	PhaseCancelled   Phase = "cancelled"
	PhaseFailed      Phase = "failed"
)

func (p Phase) Unfinished() bool {
	switch p {
	case PhaseAdmitted, PhaseDraining, PhaseRelaunching, PhaseDelivering:
		return true
	default:
		return false
	}
}

var (
	ErrBusy       = errors.New("compactops: the child has an open compaction")
	ErrIDConflict = errors.New("compactops: operation id already used")
	ErrOwnership  = errors.New("compactops: child ownership lost")
	ErrTimestamp  = errors.New("compactops: expected a nonzero transactional timestamp only for AdvanceTx")
	ErrPhase      = errors.New("compactops: phase changed")
	ErrNotFound   = errors.New("compactops: no such operation")
)

type Op struct {
	ID, ChildID, OwnerUserID, DaemonID, ChildKind     string
	Phase                                             Phase
	Handover, HandoverSource, HandoverRef, PinsDigest string
	HeadNodeID, BoundaryNodeID, NewSessionID, Error   string
	CreatedAt, UpdatedAt                              time.Time
}

// Fields updates only non-nil metadata. UpdatedAt must be nonzero for
// AdvanceTx (capture once outside Finalize) and must be nil for Advance.
type Fields struct {
	BoundaryNodeID, NewSessionID, Error *string
	UpdatedAt                           *time.Time
}

// Store persists operations. Authorize callers and validate allowed phase
// transitions above this layer; the DB fences writes against actual child ownership.
type Store interface {
	// Admit returns the existing op (including terminal phases) for the same
	// supplied request ID and subject. ErrIDConflict is distinct from ErrBusy.
	// Inspect Phase; replays are not authorization to re-run side effects.
	Admit(ctx context.Context, op Op) (Op, error)
	Get(ctx context.Context, id string) (Op, error)
	Open(ctx context.Context, childID string) (Op, bool, error) // includes failed
	FailedErrors(ctx context.Context, childIDs []string) (map[string]string, error)
	Advance(ctx context.Context, id, daemonID string, from, to Phase, set Fields) (Op, error)
	CancelOpen(ctx context.Context, childID, daemonID, reason string) (Op, bool, error)
	ForDaemon(ctx context.Context, daemonID string) ([]Op, error) // current child ownership, including failed
	// DoneBoundary reads the durable witness for an ambiguous append commit.
	// Verify it in the child's conversation before treating the append as success.
	DoneBoundary(ctx context.Context, id, daemonID string) (string, error)
}
