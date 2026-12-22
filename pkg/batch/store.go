// SPDX-License-Identifier: Apache-2.0

package batch

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// State is the lifecycle state of one parked call's durable row. There is no
// meaningful zero value: "" is invalid everywhere, and every Store method
// that takes or checks a State refuses an empty or unknown value (validState).
type State string

const (
	// StateQueued: durable, not yet sent to the provider.
	StateQueued State = "queued"
	// StateSubmitting is written BEFORE the provider POST and marks the
	// outcome-unknown window: the batch may or may not have been created.
	// Only the recovery sweep resolves a submitting row — it is never
	// resubmitted blind, because a second POST would double-bill.
	StateSubmitting State = "submitting"
	// StateSubmitted: the provider batch id is recorded on the row.
	StateSubmitted State = "submitted"
	// StateCompleted: the response is stored on the row.
	StateCompleted State = "completed"
	// StateFailed: the error text is stored on the row.
	StateFailed State = "failed"
)

// validState reports whether s is one of the five known states. The empty
// string and anything unknown are refused.
func validState(s State) bool {
	switch s {
	case StateQueued, StateSubmitting, StateSubmitted, StateCompleted, StateFailed:
		return true
	}
	return false
}

// KeyRef is the key a parked call is billed to. Owner "" with Name "central" is the
// daemon's key. The zero value is invalid and refused by Insert.
type KeyRef struct{ Owner, Name string }

// CentralKey is the daemon's own provider key: no owner and the reserved name
// "central".
var CentralKey = KeyRef{Name: "central"}

// KeyFunc resolves a KeyRef to the key's secret value at call time.
type KeyFunc func(ctx context.Context, ref KeyRef) (string, error)

// Valid reports whether r names a key: a user key has a non-empty owner and a
// non-empty name other than "central", and only the daemon key has an empty
// owner and the name "central".
func (r KeyRef) Valid() bool {
	if r.Name == "" {
		return false
	}
	if r.Name == "central" {
		return r.Owner == ""
	}
	return r.Owner != ""
}

// Row is one parked call's durable state. Rows are never deleted: a finished
// call whose conversation is gone is tombstoned (Tombstone), which frees its
// custom_id for a fresh insert.
type Row struct {
	ID              int64
	CustomID        string
	Model           string
	Key             KeyRef
	State           State
	ProviderBatchID string          // "" until submitted
	Request         json.RawMessage // the call's request body (params JSON, model/stream/provider removed)
	// Provider is the raw JSON of the batch envelope's narrowed provider
	// object ({"only": [...]}) this call parked with, nil when none. It is
	// carried per row and is part of the submit-time GROUP KEY (model +
	// provider + key): rows with different pins or keys submit as distinct
	// batches, never one row's pin imposed on another's calls. The object
	// rides at the envelope's TOP level, never inside the per-call body,
	// where the Batch API refuses it.
	Provider  json.RawMessage
	Response  json.RawMessage // nil until completed
	Error     string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Store persists parked-call rows. Implementations must keep custom_id unique
// among live (non-tombstoned) rows, stamp CreatedAt/UpdatedAt when zero, and
// bump UpdatedAt on every transition.
type Store interface {
	// Live returns the non-tombstoned row for customID, ok=false if none.
	Live(ctx context.Context, customID string) (Row, bool, error)
	// Insert stores a new row; State must be StateQueued, Key must be a valid
	// KeyRef and the custom_id must not collide with a live row. Timestamp
	// contract: a zero CreatedAt/UpdatedAt is stamped by the store; a
	// caller-provided value may be preserved (MemStore) or replaced by the
	// store's clock (batchdb): callers must not rely on either, and the Batcher
	// passes its own now() for both. A caller-provided ProviderBatchID is
	// likewise advisory: MemStore stores it, batchdb leaves it for
	// MarkSubmitted. The Batcher never sets ProviderBatchID at insert time.
	Insert(ctx context.Context, r Row) (Row, error)
	// Tombstone marks the row deleted. It never removes the row.
	Tombstone(ctx context.Context, id int64) error
	// MarkSubmitting moves queued rows to StateSubmitting. Called BEFORE the
	// provider POST, so a crash between POST and MarkSubmitted is visible to
	// the recovery sweep.
	MarkSubmitting(ctx context.Context, ids []int64) error
	// ClaimSubmitting moves the queued rows billed to key to StateSubmitting
	// and returns the ids it actually transitioned. A row no longer live in
	// StateQueued or parked on a different key is skipped and absent from the
	// result, so a caller submits only the rows it claimed.
	ClaimSubmitting(ctx context.Context, ids []int64, key KeyRef) ([]int64, error)
	// Rekey conditionally replaces a queued row's key. It returns true when
	// the live row was in StateQueued and now carries key; a row in any other
	// state is untouched and returns false.
	Rekey(ctx context.Context, id int64, key KeyRef) (bool, error)
	// MarkSubmitted records the provider batch id on submitting rows.
	MarkSubmitted(ctx context.Context, ids []int64, providerBatchID string) error
	// Requeue returns submitting rows to StateQueued for a fresh submit
	// window. Only used when the POST provably created nothing.
	Requeue(ctx context.Context, ids []int64) error
	// Complete stores the response on a submitted row.
	Complete(ctx context.Context, id int64, response json.RawMessage) error
	// Fail stores the error text on a queued, submitting or submitted row.
	Fail(ctx context.Context, id int64, msg string) error
	// FailQueued conditionally stores the error text on a queued row that is
	// still parked on key, reporting whether it failed the row. A row already
	// claimed or re-keyed is untouched and returns false.
	FailQueued(ctx context.Context, id int64, key KeyRef, msg string) (bool, error)
	// InState returns the live rows in state s, oldest first. An empty or
	// unknown State is refused.
	InState(ctx context.Context, s State) ([]Row, error)
}

// insertStateErr builds the refusal for an Insert whose State is not queued.
func insertStateErr(got State) error {
	return fmt.Errorf("batch: insert requires state %q, got %q", StateQueued, got)
}

// stateErr builds the refusal for an empty or unknown State argument.
func stateErr(got State) error {
	return fmt.Errorf("batch: unknown state %q", string(got))
}
