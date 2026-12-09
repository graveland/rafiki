// SPDX-License-Identifier: Apache-2.0

package eventlog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

const defaultReadLimit = 1000

// Memory is an in-memory Store implementation, suitable for unit tests
// and database-free runs.
type Memory struct {
	mu   sync.Mutex
	recs map[string][]Record
}

// NewMemory returns an empty in-memory eventlog Store.
func NewMemory() *Memory {
	return &Memory{
		recs: make(map[string][]Record),
	}
}

// Append persists ev and returns its per-child ordinal.
//
// It REFUSES an ephemeral event rather than dropping it. A caller trying to
// persist a content delta has misunderstood the tier split, and a silent
// no-op would hide that until the log is enormous.
func (m *Memory) Append(ctx context.Context, childID string, ev *rafikiv1.Event) (int32, error) {
	if TierOf(ev) != TierDurable {
		return 0, fmt.Errorf("eventlog: refusing to append ephemeral event %q", TypeName(ev))
	}
	if childID == "" {
		return 0, errors.New("eventlog: empty child id")
	}
	payload, err := protojson.Marshal(ev)
	if err != nil {
		return 0, fmt.Errorf("eventlog: marshal: %w", err)
	}
	return m.appendRecord(Record{
		ChildID:   childID,
		Type:      TypeName(ev),
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	}), nil
}

// AppendRef persists a committed message reference in the same sequence as Append.
func (m *Memory) AppendRef(ctx context.Context, childID, typ string, ts time.Time, ref MessageRef) (int32, error) {
	if childID == "" {
		return 0, errors.New("eventlog: empty child id")
	}
	if err := ref.Validate(typ, ts); err != nil {
		return 0, err
	}
	return m.appendRecord(Record{ChildID: childID, Type: typ, Ref: &ref, RefTimestamp: ts.UTC(), CreatedAt: time.Now().UTC()}), nil
}

func (m *Memory) appendRecord(r Record) int32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	r.Ordinal = int32(len(m.recs[r.ChildID]))
	m.recs[r.ChildID] = append(m.recs[r.ChildID], r)
	return r.Ordinal
}

// Read returns records for childID with Ordinal > afterOrdinal, in ascending order.
func (m *Memory) Read(ctx context.Context, childID string, afterOrdinal int32, limit int) ([]Record, error) {
	if limit <= 0 {
		limit = defaultReadLimit
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	all := m.recs[childID]
	var out []Record
	for _, r := range all {
		if r.Ordinal > afterOrdinal {
			if r.Ref != nil {
				ref := *r.Ref
				r.Ref = &ref
			}
			out = append(out, r)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

// ChildrenSince maps each child with a record created at or after since to the
// lowest such ordinal.
func (m *Memory) ChildrenSince(ctx context.Context, since time.Time) (map[string]int32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make(map[string]int32)
	for childID, recs := range m.recs {
		for _, r := range recs {
			if !r.CreatedAt.Before(since) {
				out[childID] = r.Ordinal
				break
			}
		}
	}
	return out, nil
}

// Latest returns the highest ordinal for childID, or ErrNotFound if no events exist.
func (m *Memory) Latest(ctx context.Context, childID string) (int32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	all := m.recs[childID]
	if len(all) == 0 {
		return 0, ErrNotFound
	}
	return all[len(all)-1].Ordinal, nil
}
