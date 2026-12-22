// SPDX-License-Identifier: Apache-2.0

package childstore

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestProviderKeysRoundTripKeepsNilAndEmptyDistinct pins the tri-state: NULL
// (nil, a row from before user keys), {} (nothing available) and a populated
// selection each survive the record -> session -> snapshot -> record cycle.
func TestProviderKeysRoundTripKeepsNilAndEmptyDistinct(t *testing.T) {
	cases := []struct {
		name string
		keys map[string]string
	}{
		{"nil", nil},
		{"empty", map[string]string{}},
		{"populated", map[string]string{"openrouter": "acme", "anthropic": "work"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			rec := ChildRecord{ChildID: "keys-child-" + tc.name, ProviderKeys: tc.keys}
			got := RecordFromSnapshot(SessionFromRecord(rec).Snapshot())
			if tc.keys == nil {
				ck.Nil(got.ProviderKeys, "nil must stay nil, not become an empty map")
				return
			}
			ck.Require().NotNil(got.ProviderKeys, "non-nil map must stay non-nil")
			ck.EqDeep(tc.keys, got.ProviderKeys, "provider keys")
		})
	}
}

// TestProviderKeysAreCopiedAtEveryBoundary pins that no boundary shares the
// map with its input, as copySet does for SecretSet.
func TestProviderKeysAreCopiedAtEveryBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	rec := ChildRecord{ChildID: "keys-copy", ProviderKeys: map[string]string{"openrouter": "acme"}}

	sess := SessionFromRecord(rec)
	rec.ProviderKeys["openrouter"] = "mutated"
	c.Eq("acme", sess.ProviderKeys["openrouter"], "SessionFromRecord must copy the record's map")

	snap := sess.Snapshot()
	sess.ProviderKeys["openrouter"] = "mutated"
	c.Eq("acme", snap.ProviderKeys["openrouter"], "Snapshot must copy the session's map")

	out := RecordFromSnapshot(snap)
	snap.ProviderKeys["openrouter"] = "mutated"
	c.Eq("acme", out.ProviderKeys["openrouter"], "RecordFromSnapshot must copy the snapshot's map")
}

// TestSessionSnapshotCopiesProviderKeys pins the Snapshot boundary on a live
// Session: mutating the snapshot must not reach the session.
func TestSessionSnapshotCopiesProviderKeys(t *testing.T) {
	c := assert.NewAborting(t)
	sess := &Session{ChildID: "keys-live", ProviderKeys: map[string]string{"anthropic": "work"}}
	snap := sess.Snapshot()
	snap.ProviderKeys["anthropic"] = "mutated"
	c.Eq("work", sess.ProviderKeys["anthropic"], "the live session must keep its map")
}
