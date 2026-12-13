// SPDX-License-Identifier: Apache-2.0

package childstore

import (
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// TestAttentionFieldsSurviveSessionRecordRoundTrip pins the operator attention
// field through the two conversions a resumed session traverses: Session ->
// Snapshot -> ChildRecord -> Session. Adding a struct field never breaks a
// literal that omits it, so a copy site forgotten in any of the three mappers
// silently drops the value; this test fails if any one of them is missing.
//
// The pending question that used to sit beside it is gone (migration 0095): a
// question is a record in conversations.question now, so nothing about it rides
// the child row.
func TestAttentionFieldsSurviveSessionRecordRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	const want = "upstream 502 from provider"

	orig := &Session{
		ChildID:       "c_attention",
		Kind:          protocol.KindFundi,
		LastTurnError: want,
	}

	snap := orig.Snapshot()
	c.Eq(want, snap.LastTurnError, "Session -> Snapshot")

	rec := RecordFromSnapshot(snap)
	c.Eq(want, rec.LastTurnError, "Snapshot -> ChildRecord")

	got := SessionFromRecord(rec)
	c.Eq(want, got.LastTurnError, "ChildRecord -> Session")

	// And the rebuilt session snapshots back to the same value.
	c.Eq(want, got.Snapshot().LastTurnError, "Session -> Snapshot (rebuilt)")
}
