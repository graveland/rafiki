// SPDX-License-Identifier: Apache-2.0

package eventlog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// ErrNotFound is returned by Latest when the child has no events.
var ErrNotFound = errors.New("eventlog: no events for child")

// MessageRef identifies a committed message in its owning conversation.
type MessageRef struct{ ConversationID, NodeID string }

// Validate checks the inputs common to both reference appenders.
func (ref MessageRef) Validate(typ string, ts time.Time) error {
	if typ != "user_message" && typ != "assistant_message" {
		return fmt.Errorf("eventlog: unsupported reference event type %q", typ)
	}
	for _, id := range []string{ref.ConversationID, ref.NodeID} {
		u, err := uuid.Parse(id)
		if err != nil || u.String() != id {
			return errors.New("eventlog: message reference requires canonical UUIDs")
		}
	}
	return timestamppb.New(ts).CheckValid()
}

// Record is a stored event in the durable log. It has either Payload or Ref.
type Record struct {
	ChildID      string
	Ordinal      int32
	Type         string
	Payload      []byte
	Ref          *MessageRef
	CreatedAt    time.Time // Append time, used by retention and replay floors.
	RefTimestamp time.Time // Original event timestamp, set for reference rows only.
}

// Decode returns an inline Record's event. References require a resolver. It is the ONE reader of the persisted
// payload, and it is deliberately tolerant of an event an older writer
// persisted: protojson.UnmarshalOptions{DiscardUnknown: true} drops a field
// this build no longer knows (ts_unix_ms, resume_at_unix_ms, duration_ms),
// and an event whose ts is unset — one written before ts was a Timestamp —
// falls back to the row's CreatedAt (the append time). This is the ONLY
// back-compat for stored events: no data is rewritten and no deprecated field
// is kept. DiscardUnknown drops unknown FIELDS only; a known field carrying a
// wrong type (a malformed NEW payload) still fails, so a real decode error is
// never swallowed silently.
func (r Record) Decode() (*rafikiv1.Event, error) {
	if r.Ref != nil {
		return nil, fmt.Errorf("eventlog: record %s:%d requires a message resolver", r.ChildID, r.Ordinal)
	}
	var ev rafikiv1.Event
	opts := protojson.UnmarshalOptions{DiscardUnknown: true}
	if err := opts.Unmarshal(r.Payload, &ev); err != nil {
		return nil, fmt.Errorf("eventlog: decode record %s:%d: %w", r.ChildID, r.Ordinal, err)
	}
	if ev.Ts == nil {
		ev.Ts = timestamppb.New(r.CreatedAt)
	}
	return &ev, nil
}

// Store is the durable event log contract.
type Store interface {
	// Append assigns the next per-child ordinal (starting at 0, with retention preserving the head)
	// and persists ev. Appending an ephemeral event returns an error.
	Append(ctx context.Context, childID string, ev *rafikiv1.Event) (int32, error)

	// AppendRef shares Append's ordinal sequence and persists the original
	// event timestamp separately from the log's append time.
	AppendRef(ctx context.Context, childID, typ string, ts time.Time, ref MessageRef) (int32, error)

	// Read returns records with Ordinal > afterOrdinal in ascending order,
	// capped at limit (or implementation default if limit <= 0).
	Read(ctx context.Context, childID string, afterOrdinal int32, limit int) ([]Record, error)

	// Latest returns the highest ordinal for childID, or ErrNotFound if none exist.
	Latest(ctx context.Context, childID string) (int32, error)

	// ChildrenSince maps every child with a record created at or after since
	// to the lowest such record's ordinal: where a replay bounded by since
	// starts for a child the caller has no cursor for.
	ChildrenSince(ctx context.Context, since time.Time) (map[string]int32, error)
}
