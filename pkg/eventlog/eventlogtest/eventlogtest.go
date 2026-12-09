// SPDX-License-Identifier: Apache-2.0

// Package eventlogtest provides the conformance suite that every
// eventlog.Store implementation must pass unchanged.
//
// The caveat that applies to pkg/tasks applies here verbatim and is worth
// re-reading before trusting a green run: the memory store is atomic under its
// own mutex and Postgres is not, so this suite structurally CANNOT catch a
// Postgres-only race. Concurrent-append defects belong in
// pkg/eventlogdb/postgres_test.go, which opens two transactions explicitly.
package eventlogtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"google.golang.org/protobuf/encoding/protojson"

	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func statusEvent(childID, state string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_AgentStatus{AgentStatus: &rafikiv1.AgentStatus{State: state}},
	}
}

func RunConformance(t *testing.T, mk func(*testing.T) (eventlog.Store, string)) {
	ctx := context.Background()

	t.Run("mixed references validate and isolate reads", func(t *testing.T) {
		s, child := mk(t)
		ref := eventlog.MessageRef{ConversationID: uuid.NewString(), NodeID: uuid.NewString()}
		at := time.Unix(123, 987654321).UTC()
		for _, bad := range []struct {
			ref eventlog.MessageRef
			typ string
			at  time.Time
		}{
			{eventlog.MessageRef{ConversationID: "invalid", NodeID: ref.NodeID}, "user_message", at},
			{eventlog.MessageRef{ConversationID: ref.ConversationID, NodeID: "invalid"}, "user_message", at},
			{eventlog.MessageRef{}, "user_message", at},
			{ref, "agent_status", at},
			{ref, "assistant_message", time.Unix(253402300800, 0)},
		} {
			if _, err := s.AppendRef(ctx, child, bad.typ, bad.at, bad.ref); err == nil {
				t.Fatalf("accepted invalid reference: %+v", bad)
			}
		}
		if ord, err := s.Append(ctx, child, statusEvent(child, "before")); err != nil || ord != 0 {
			t.Fatalf("first inline append = %d, %v", ord, err)
		}
		if ord, err := s.AppendRef(ctx, child, "user_message", at, ref); err != nil || ord != 1 {
			t.Fatalf("reference append = %d, %v", ord, err)
		}
		if ord, err := s.Append(ctx, child, statusEvent(child, "after")); err != nil || ord != 2 {
			t.Fatalf("last inline append = %d, %v", ord, err)
		}
		for range 2 {
			rows, err := s.Read(ctx, child, -1, 3)
			if err != nil || len(rows) != 3 {
				t.Fatalf("Read = %+v, %v", rows, err)
			}
			for i, state := range []string{"before", "", "after"} {
				r := rows[i]
				if r.Ordinal != int32(i) {
					t.Fatalf("ordinal at %d = %d", i, r.Ordinal)
				}
				if i == 1 {
					if r.Ref == nil || *r.Ref != ref || r.Payload != nil || !r.RefTimestamp.Equal(at) || !r.CreatedAt.After(at) || r.Type != "user_message" {
						t.Fatalf("reference record = %+v", r)
					}
					if _, err := r.Decode(); err == nil {
						t.Fatal("reference decoded without a resolver")
					}
					r.Ref.NodeID = uuid.NewString()
					continue
				}
				ev, err := r.Decode()
				if err != nil || ev.GetAgentStatus().GetState() != state || r.Ref != nil {
					t.Fatalf("inline record = %v, %v", ev, err)
				}
			}
		}
	})

	t.Run("append assigns sequential ordinals from zero", func(t *testing.T) {
		s, child := mk(t)
		for want := range int32(3) {
			got, err := s.Append(ctx, child, statusEvent(child, "idle"))
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			if got != want {
				t.Fatalf("ordinal = %d, want %d", got, want)
			}
		}
	})

	t.Run("ordinals are per child, not global", func(t *testing.T) {
		s, child := mk(t)
		if _, err := s.Append(ctx, child, statusEvent(child, "idle")); err != nil {
			t.Fatalf("Append: %v", err)
		}
		// A second child starts its own sequence at zero.
		other := child + "_other"
		got, err := s.Append(ctx, other, statusEvent(other, "idle"))
		if err != nil {
			t.Fatalf("Append other: %v", err)
		}
		if got != 0 {
			t.Fatalf("second child's first ordinal = %d, want 0 — ordinals leaked across children", got)
		}
	})

	t.Run("read filters by after_ordinal", func(t *testing.T) {
		s, child := mk(t)
		for range 5 {
			if _, err := s.Append(ctx, child, statusEvent(child, "idle")); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
		recs, err := s.Read(ctx, child, 2, 0)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if len(recs) != 2 {
			t.Fatalf("len = %d, want 2 (ordinals 3 and 4)", len(recs))
		}
		if recs[0].Ordinal != 3 || recs[1].Ordinal != 4 {
			t.Fatalf("ordinals = %d,%d; want 3,4", recs[0].Ordinal, recs[1].Ordinal)
		}
	})

	t.Run("read honours limit and stays ascending", func(t *testing.T) {
		s, child := mk(t)
		for range 5 {
			if _, err := s.Append(ctx, child, statusEvent(child, "idle")); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
		recs, err := s.Read(ctx, child, -1, 2)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if len(recs) != 2 || recs[0].Ordinal != 0 || recs[1].Ordinal != 1 {
			t.Fatalf("got %+v, want the first two in ascending order", recs)
		}
	})

	t.Run("latest reports the highest ordinal", func(t *testing.T) {
		s, child := mk(t)
		if _, err := s.Latest(ctx, child); !errors.Is(err, eventlog.ErrNotFound) {
			t.Fatalf("Latest on an empty child = %v, want ErrNotFound", err)
		}
		for range 3 {
			if _, err := s.Append(ctx, child, statusEvent(child, "idle")); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
		got, err := s.Latest(ctx, child)
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got != 2 {
			t.Fatalf("Latest = %d, want 2", got)
		}
	})

	t.Run("appending an ephemeral event is refused", func(t *testing.T) {
		s, child := mk(t)
		delta := &rafikiv1.Event{
			ChildId: child,
			Payload: &rafikiv1.Event_ContentBlockDelta{ContentBlockDelta: &rafikiv1.ContentBlockDelta{}},
		}
		if _, err := s.Append(ctx, child, delta); err == nil {
			t.Fatal("Append accepted an ephemeral event; the tier split is not enforced at the store")
		}
	})

	t.Run("children since starts each child at its first record in bound", func(t *testing.T) {
		s, child := mk(t)
		// other's only record predates the bound, so it must not appear.
		other := child + "_before"
		if _, err := s.Append(ctx, other, statusEvent(other, "idle")); err != nil {
			t.Fatalf("Append other: %v", err)
		}
		for range 3 {
			if _, err := s.Append(ctx, child, statusEvent(child, "idle")); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
		recs, err := s.Read(ctx, child, -1, 0)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		since := recs[1].CreatedAt

		got, err := s.ChildrenSince(ctx, since)
		if err != nil {
			t.Fatalf("ChildrenSince: %v", err)
		}
		first, ok := got[child]
		if !ok {
			t.Fatalf("ChildrenSince(%v) omits %s: %v", since, child, got)
		}
		// Ordinal 0 may share ordinal 1's timestamp; it can never be later.
		if first > 1 {
			t.Fatalf("first ordinal = %d, want <= 1", first)
		}
		if _, ok := got[other]; ok {
			t.Fatalf("ChildrenSince(%v) includes %s, whose only record is older", since, other)
		}
	})

	t.Run("payload round-trips", func(t *testing.T) {
		s, child := mk(t)
		if _, err := s.Append(ctx, child, statusEvent(child, "tool_running")); err != nil {
			t.Fatalf("Append: %v", err)
		}
		recs, err := s.Read(ctx, child, -1, 0)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if len(recs) != 1 {
			t.Fatalf("len = %d, want 1", len(recs))
		}
		if recs[0].Type != "agent_status" {
			t.Fatalf("Type = %q, want agent_status", recs[0].Type)
		}
		var ev rafikiv1.Event
		if err := protojson.Unmarshal(recs[0].Payload, &ev); err != nil {
			t.Fatalf("payload does not unmarshal: %v", err)
		}
		if ev.GetAgentStatus().GetState() != "tool_running" {
			t.Fatalf("state = %q, want tool_running", ev.GetAgentStatus().GetState())
		}
	})
}
