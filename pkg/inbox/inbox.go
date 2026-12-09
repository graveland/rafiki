// SPDX-License-Identifier: Apache-2.0

// Package inbox is the seam between "a client submitted something for an
// agent" and "the agent received it".
//
// It exists so the durable, Postgres-backed queue described in
// docs/plans/2026-08-23-rafiki-tui-phase-b-design.md §5 can land later without
// reshaping any caller. The shape that matters is accept -> (persist) ->
// deliver -> ack: a fire-and-forget Send would have no consume point to make
// durable, which is exactly the reshaping this package prevents.
//
// This package must never import pgx or pkg/store. It is the interface a
// database implementation satisfies, not the implementation.
package inbox

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"go.graveland.dev/rafiki/pkg/inject"
)

// DarajaNoticeSource separates recovery notices from executor progress
// fragments so boot/budget hold and retry cannot bypass a separate debounce.
const DarajaNoticeSource = "daraja-state"

// WorkerSilenceSource is a durable, prompt-only progress observation.
const WorkerSilenceSource = string(inject.KindWorkerSilence)

// ErrWorkerSilenceStatusLag is retryable: scope and dedup passed, but the
// working state observed by the controller is not yet visible in the row.
var ErrWorkerSilenceStatusLag = errors.New("worker silence: working status not persisted")

type LifecycleObservation int

const (
	LifecycleUncertain LifecycleObservation = 1 << iota
	LifecycleClosed
	LifecycleWrapperExit
	LifecycleLocalResumeFailure
	LifecycleBoot
)

var ErrStaleLifecycleObservation = errors.New("lifecycle observation names an older or uncommitted launch")

// Mode is how an inbound message reaches a running agent.
type Mode int

const (
	// ModePrompt queues work; the agent picks it up when it is next free.
	//
	// ModePrompt is the zero value, so a dropped, unset, or defaulted Mode
	// silently becomes a prompt — never a steer or an abort. A zero-valued
	// Inbound{} literal, a fixture forgetting the field, or a constructor
	// that never sets it all land here without error. That's the deliberate
	// fallback for ParseMode on an unrecognised spelling (queueing is a
	// safer failure than injecting a steer into the wrong turn), but it's
	// equally reachable by an ordinary mistake — check any new caller
	// building an Inbound sets Mode explicitly.
	ModePrompt Mode = iota
	// ModeSteer injects into the turn already running, when one is.
	ModeSteer
	// ModeAbort cancels the running turn.
	ModeAbort
)

func (m Mode) String() string {
	switch m {
	case ModePrompt:
		return "prompt"
	case ModeSteer:
		return "steer"
	case ModeAbort:
		return "abort"
	default:
		return "unknown"
	}
}

// ParseMode is String's inverse. An unrecognised spelling is ModePrompt: the
// column is CHECK-constrained, so this can only be reached by a hand-edited
// row, and queueing work is a safer failure than injecting a steer into an
// unrelated turn.
func ParseMode(s string) Mode {
	switch s {
	case "steer":
		return ModeSteer
	case "abort":
		return ModeAbort
	default:
		return ModePrompt
	}
}

// State is where a message sits in its lifecycle.
//
// The distinction that matters is pending vs sent. A pending row has not been
// written to a child; a sent row has, and is waiting for the child to confirm
// it entered a turn. Only that separation stops the idle-drain retry path from
// delivering a second copy of something already queued inside the child.
type State string

const (
	StatePending  State = "pending"
	StateSent     State = "sent"
	StateConsumed State = "consumed"
	StateDropped  State = "dropped"
)

// Inbound is one submitted message. ID and AcceptedAt are assigned by the store.
//
// Source and Key exist because eventbuf's fragments are inbox rows too:
// Source is the per-concern grouping ("subagents", "executor"), Key is the
// last-write-wins key within that group. A direct message from a human or a
// coordinator has both empty, and is never coalesced with anything.
type Inbound struct {
	ID      string
	ChildID string
	Mode    Mode
	Source  string
	Key     string
	Text    string
	// Attachments ride alongside Text rather than replacing it. A message is
	// usually "here is a screenshot" PLUS a question about it, and the text is
	// what coalescing and every human-readable surface still work from.
	Attachments []Attachment
	AcceptedAt  time.Time
}

// Attachment is one non-text payload attached to a message.
//
// Deliberately a neutral pair rather than a protobuf ContentBlock: pkg/inbox is
// on the durable path and must not take a dependency on a wire format it does
// not own. Data is RAW bytes; base64 belongs at the edges that need it.
type Attachment struct {
	MediaType string `json:"media_type"`
	Data      []byte `json:"data"`
}

// Accepter is the narrow seam a submitter needs: validate, persist, return an
// id the caller may quote back. pkg/connectapi holds one of these and nothing
// more, so the Connect face cannot reach delivery or acking.
type Accepter interface {
	Accept(ctx context.Context, in Inbound) (string, error)
}

// Store is the durable backing for an inbox.
//
// Every mutating method is scoped to ONE child. That is not a convenience:
// child rows are shared across daemons, so an unscoped state transition
// reaches into another live daemon's in-flight messages. There is no
// cross-child variant of any of these, and adding one is a bug.
type Store interface {
	// Accept persists in as StatePending, assigning ID and AcceptedAt, and
	// returns the stored row.
	Accept(ctx context.Context, in Inbound) (Inbound, error)

	// Pending returns childID's StatePending rows, oldest first, ties broken
	// by ID so the order is total and reproducible.
	Pending(ctx context.Context, childID string) ([]Inbound, error)

	// PendingOrdinary excludes peer rows at the store, optionally matching an exact source.
	PendingOrdinary(ctx context.Context, childID string, source *string) ([]Inbound, error)
	// PendingPeers returns a bounded ordered prefix after excluding quiet row
	// IDs and exhausted sender keys, exclusively after the cursor. The first
	// eligible row after it is always returned, even if unsized.
	PendingPeers(ctx context.Context, childID string, quietIDs, heldSenders []string, after PeerCursor) ([]Inbound, error)

	// MarkSent moves rows to StateSent. Called after a successful write to a
	// child that will confirm consumption.
	MarkSent(ctx context.Context, ids []string) error

	// MarkConsumed moves rows to StateConsumed — terminal.
	MarkConsumed(ctx context.Context, ids []string) error

	// ResetSent moves childID's StateSent rows back to StatePending and
	// returns how many moved. Called when the child that held them died.
	ResetSent(ctx context.Context, childID string) (int, error)

	// Drop terminates every non-terminal row for childID with a reason, and
	// returns how many were dropped.
	Drop(ctx context.Context, childID, reason string) (int, error)

	// Reject terminates exactly the rows named, as dropped with a reason, and
	// returns how many moved.
	//
	// This is Drop narrowed to ONE batch: a message the child can never be
	// given (a frame past the runtime's size limit) must retire without
	// taking everything queued behind it, and without going back to pending
	// for the next resume to replay. Rows already terminal are left alone, so
	// a Reject racing a Consume is harmless either way.
	Reject(ctx context.Context, ids []string, reason string) (int, error)

	// Sweep deletes terminal rows accepted before the cutoff, across all
	// children, and returns how many were deleted. Deleting a terminal row
	// cannot affect any daemon's delivery decisions, which is why this one is
	// allowed to be unscoped.
	Sweep(ctx context.Context, before time.Time) (int, error)
}

// NewID returns a fresh 128-bit identifier. Used for row ids by the stores and
// for frame ids by the daemon, which is deliberate: both are opaque handles
// with the same uniqueness requirement and no ordering meaning.
func NewID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("inbox: generate id: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}
