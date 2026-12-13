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
	ErrBusy     = errors.New("compactops: the child has an unfinished compaction")
	ErrPhase    = errors.New("compactops: phase changed")
	ErrNotFound = errors.New("compactops: no such operation")
)

type Op struct {
	ID, ChildID, OwnerUserID, DaemonID, ChildKind     string
	Phase                                             Phase
	Handover, HandoverSource, HandoverRef, PinsDigest string
	HeadNodeID, BoundaryNodeID, NewSessionID, Error   string
	CreatedAt, UpdatedAt                              time.Time
}

// Fields updates only the non-nil metadata. UpdatedAt is used by AdvanceTx
// only: capture it outside the retryable Finalize hook. Nil preserves the
// previous timestamp in AdvanceTx; Store.Advance always uses database time.
type Fields struct {
	BoundaryNodeID, NewSessionID, Error, DaemonID *string
	UpdatedAt                                     *time.Time
}

// Store persists the operation. Callers enforce ownership and allowed phase
// transitions; the store serializes admission and fences transitions by phase.
type Store interface {
	Admit(ctx context.Context, op Op) (Op, error)
	Get(ctx context.Context, id string) (Op, error)
	Unfinished(ctx context.Context, childID string) (Op, bool, error)
	Advance(ctx context.Context, id string, from, to Phase, set Fields) (Op, error)
	CancelUnfinished(ctx context.Context, childID, reason string) (Op, bool, error)
	ForDaemon(ctx context.Context, daemonID string) ([]Op, error)
}
