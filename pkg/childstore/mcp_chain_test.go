package childstore

import (
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// TestMCPChainSnapshotDeepCopy pins that Snapshot copies the chain and keeps
// each inner empty list non-nil, so a caller cannot mutate a live session
// through the snapshot and an empty set stays distinct from nil.
func TestMCPChainSnapshotDeepCopy(t *testing.T) {
	c := assert.NewCollecting(t)
	sess := &Session{ChildID: "c_1", Kind: protocol.KindFundi, MCPChain: [][]string{{}, {"all", "linear-*"}}}
	snap := sess.Snapshot()
	c.Require().NotNil(snap.MCPChain, "Snapshot.MCPChain")
	c.EqDeep([][]string{{}, {"all", "linear-*"}}, snap.MCPChain, "Snapshot.MCPChain")
	c.Require().NotNil(snap.MCPChain[0], "inner empty set must stay non-nil")
	c.Eq(0, len(snap.MCPChain[0]), "inner empty set")

	snap.MCPChain[0] = append(snap.MCPChain[0], "mutated")
	snap.MCPChain[1][0] = "changed"
	snap.MCPChain = append(snap.MCPChain, []string{"extra"})

	again := sess.Snapshot()
	c.EqDeep([][]string{{}, {"all", "linear-*"}}, again.MCPChain, "the session chain changed through a snapshot")
}

// TestMCPChainRecordRoundTrip pins nil, the empty outer list and nested empty
// sets through Session -> Snapshot -> ChildRecord -> Session, with a copy at
// every boundary.
func TestMCPChainRecordRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)

	orig := &Session{ChildID: "c_1", Kind: protocol.KindFundi, MCPChain: [][]string{{}, {"all"}, {}, {"linear-*", "github"}}}
	snap := orig.Snapshot()
	rec := RecordFromSnapshot(snap)
	c.Require().NotNil(rec.Config.MCPChain, "ChildConfig.MCPChain")
	c.EqDeep([][]string{{}, {"all"}, {}, {"linear-*", "github"}}, rec.Config.MCPChain, "ChildConfig.MCPChain")
	c.Require().NotNil(rec.Config.MCPChain[0], "record inner empty set must stay non-nil")
	c.Require().NotNil(rec.Config.MCPChain[2], "record inner empty set must stay non-nil")

	// Mutating the record must not reach the snapshot it was built from.
	rec.Config.MCPChain[1][0] = "changed"
	rec.Config.MCPChain[2] = append(rec.Config.MCPChain[2], "extra")
	c.EqDeep([][]string{{}, {"all"}, {}, {"linear-*", "github"}}, snap.MCPChain, "snapshot changed through the record")

	rec = RecordFromSnapshot(orig.Snapshot())
	got := SessionFromRecord(rec)
	c.Require().NotNil(got.MCPChain, "Session.MCPChain")
	c.EqDeep([][]string{{}, {"all"}, {}, {"linear-*", "github"}}, got.MCPChain, "Session.MCPChain")
	c.Require().NotNil(got.MCPChain[0], "session inner empty set must stay non-nil")
	c.Require().NotNil(got.MCPChain[2], "session inner empty set must stay non-nil")

	// Mutating the session must not reach the record it was built from.
	got.MCPChain[1][0] = "changed"
	got.MCPChain[0] = append(got.MCPChain[0], "extra")
	c.EqDeep([][]string{{}, {"all"}, {}, {"linear-*", "github"}}, rec.Config.MCPChain, "record changed through the session")

	// nil and an empty outer list survive as themselves.
	nilSess := &Session{ChildID: "c_nil", Kind: protocol.KindFundi}
	nilSnap := nilSess.Snapshot()
	c.Nil(nilSnap.MCPChain, "nil chain in Snapshot")
	nilRec := RecordFromSnapshot(nilSnap)
	c.Nil(nilRec.Config.MCPChain, "nil chain in ChildConfig")
	c.Nil(SessionFromRecord(nilRec).Snapshot().MCPChain, "nil chain came back non-nil")

	emptySess := &Session{ChildID: "c_empty", Kind: protocol.KindFundi, MCPChain: [][]string{}}
	emptySnap := emptySess.Snapshot()
	c.Require().NotNil(emptySnap.MCPChain, "empty outer chain in Snapshot")
	c.Eq(0, len(emptySnap.MCPChain), "empty outer chain in Snapshot")
	emptyRec := RecordFromSnapshot(emptySnap)
	c.Require().NotNil(emptyRec.Config.MCPChain, "empty outer chain in ChildConfig")
	c.Eq(0, len(emptyRec.Config.MCPChain), "empty outer chain in ChildConfig")
	emptyGot := SessionFromRecord(emptyRec).Snapshot()
	c.Require().NotNil(emptyGot.MCPChain, "empty outer chain came back nil")
	c.Eq(0, len(emptyGot.MCPChain), "empty outer chain came back non-empty")
}

// TestEffectiveMCPChain pins the legacy fallback and the stored chain. A row
// from before the chain existed has one set: empty when NoMCP, MCPServers when
// it named any, otherwise {"all"}; the legacy "*" already matches as a glob.
func TestEffectiveMCPChain(t *testing.T) {
	c := assert.NewCollecting(t)

	stored := Snapshot{MCPChain: [][]string{{}, {"linear-*"}}}
	got := stored.EffectiveMCPChain()
	c.EqDeep([][]string{{}, {"linear-*"}}, got, "stored chain")
	c.Require().NotNil(got[0], "stored inner empty set")
	got[1][0] = "changed"
	c.EqDeep([][]string{{}, {"linear-*"}}, stored.EffectiveMCPChain(), "mutating the result changed the snapshot")

	cases := []struct {
		name string
		snap Snapshot
		want [][]string
	}{
		{"legacy no-mcp", Snapshot{NoMCP: true}, [][]string{{}}},
		{"legacy no-mcp wins over a list", Snapshot{NoMCP: true, MCPServers: []string{"github"}}, [][]string{{}}},
		{"legacy list", Snapshot{MCPServers: []string{"github", "linear-acme"}}, [][]string{{"github", "linear-acme"}}},
		{"legacy star", Snapshot{MCPServers: []string{"*"}}, [][]string{{"*"}}},
		{"legacy nil list", Snapshot{}, [][]string{{"all"}}},
		{"legacy empty list", Snapshot{MCPServers: []string{}}, [][]string{{"all"}}},
		{"stored nil falls back to legacy", Snapshot{MCPChain: nil, MCPServers: []string{"github"}}, [][]string{{"github"}}},
		{"stored empty outer stays empty", Snapshot{MCPChain: [][]string{}}, [][]string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cc := assert.NewCollecting(t)
			got := tc.snap.EffectiveMCPChain()
			cc.EqDeep(tc.want, got, "EffectiveMCPChain")
			for i, set := range got {
				cc.Require().NotNil(set, "set %d must be non-nil", i)
			}
		})
	}
}
