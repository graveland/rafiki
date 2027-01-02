package childstore_test

import (
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func TestSession_Snapshot_CopiesFields(t *testing.T) {
	c := assert.NewAborting(t)
	s := &childstore.Session{
		ChildID: "c_1", Name: "x",
		Status: protocol.StatusIdle, StartedAt: time.Unix(100, 0),
	}
	snap := s.Snapshot()

	// Mutate the original; snapshot must not change.
	s.Name = "y"
	s.Status = protocol.StatusStreaming
	c.Eq("x", snap.Name, "snapshot Name aliased: got")
	c.Eq(protocol.StatusIdle, snap.Status, "snapshot Status aliased: got")
}

func TestSession_Snapshot_CopiesExitCode(t *testing.T) {
	c := assert.NewAborting(t)
	code := 1
	s := &childstore.Session{ChildID: "c1", ExitCode: &code}
	snap := s.Snapshot()

	// Mutate original; snapshot's ExitCode must not change.
	*s.ExitCode = 2
	c.NotNil(snap.ExitCode, "snapshot ExitCode is nil")
	c.Eq(1, *snap.ExitCode, "ExitCode aliased: got")

	// nil ExitCode → nil in snapshot.
	s2 := &childstore.Session{ChildID: "c2"}
	snap2 := s2.Snapshot()
	if snap2.ExitCode != nil {
		t.Fatalf("nil ExitCode should stay nil, got pointer to %d", *snap2.ExitCode)
	}
}

func TestSession_Snapshot_CopiesRecordRequests(t *testing.T) {
	c := assert.NewAborting(t)
	s := &childstore.Session{ChildID: "c_1", RecordRequests: true}
	snap := s.Snapshot()
	c.True(snap.RecordRequests, "snapshot did not carry RecordRequests=true")

	s2 := &childstore.Session{ChildID: "c_2", RecordRequests: false}
	snap2 := s2.Snapshot()
	c.False(snap2.RecordRequests, "snapshot should not set RecordRequests when the session did not")
}

func TestSession_Snapshot_CopiesSlices(t *testing.T) {
	s := &childstore.Session{
		ChildID:    "c_1",
		Extensions: []string{"a", "b"},
	}
	snap := s.Snapshot()
	s.Extensions[0] = "MUTATED"
	assert.NewAborting(t).Eq("a", snap.Extensions[0], "slice aliased: %v", snap.Extensions)
}

// TestClaudeToolSelectionKeepsNilAndEmptyAcrossBoundaries pins the tri-state of
// the two claude selections through every copy: nil (no choice stored, the child
// keeps everything) stays nil, a non-nil empty list (none) stays a distinct
// empty list, and a set list reaches the snapshot and the record unchanged.
func TestClaudeToolSelectionKeepsNilAndEmptyAcrossBoundaries(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		name string
		want []string
	}{
		{"nil", nil},
		{"empty", []string{}},
		{"set", []string{"github"}},
	} {
		sess := &childstore.Session{
			ChildID: "c_claude_" + tc.name, Kind: protocol.KindClaude,
			ClaudeMCPServers: tc.want, ClaudeTools: tc.want,
		}
		snap := sess.Snapshot()
		rec := childstore.RecordFromSnapshot(snap)
		after := childstore.SessionFromRecord(rec).Snapshot()
		for _, got := range []struct {
			label   string
			servers []string
			tools   []string
		}{
			{"snapshot", snap.ClaudeMCPServers, snap.ClaudeTools},
			{"record", rec.ClaudeMCPServers, rec.ClaudeTools},
			{"round trip", after.ClaudeMCPServers, after.ClaudeTools},
		} {
			for _, field := range []struct {
				label string
				slice []string
			}{
				{"claude_mcp_servers", got.servers},
				{"claude_tools", got.tools},
			} {
				if tc.want == nil {
					c.Nil(field.slice, "%s %s.%s = %#v, want nil", tc.name, got.label, field.label, field.slice)
					continue
				}
				c.False(field.slice == nil, "%s %s.%s = nil, want non-nil", tc.name, got.label, field.label)
				c.EqDiff(tc.want, field.slice, "%s %s.%s", tc.name, got.label, field.label)
			}
		}
	}
}

// TestToolSelectionKeepsNilAndEmptyAcrossBoundaries pins the tri-state of the
// operator's tool, skill and MCP server selections through every copy: nil
// (never edited) stays nil, a non-nil empty list (none) stays a distinct empty
// list, and a set list reaches the snapshot and the record unchanged.
func TestToolSelectionKeepsNilAndEmptyAcrossBoundaries(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		name string
		want []string
	}{
		{"nil", nil},
		{"empty", []string{}},
		{"set", []string{"bash", "all"}},
	} {
		sess := &childstore.Session{
			ChildID: "c_toolset_" + tc.name, Kind: protocol.KindFundi,
			ToolSet: tc.want, SkillSet: tc.want, MCPServerSet: tc.want,
		}
		snap := sess.Snapshot()
		rec := childstore.RecordFromSnapshot(snap)
		after := childstore.SessionFromRecord(rec).Snapshot()
		for _, got := range []struct {
			label   string
			tools   []string
			skills  []string
			servers []string
		}{
			{"snapshot", snap.ToolSet, snap.SkillSet, snap.MCPServerSet},
			{"record", rec.ToolSet, rec.SkillSet, rec.MCPServerSet},
			{"round trip", after.ToolSet, after.SkillSet, after.MCPServerSet},
		} {
			for _, field := range []struct {
				label string
				slice []string
			}{
				{"tool_set", got.tools},
				{"skill_set", got.skills},
				{"mcp_server_set", got.servers},
			} {
				if tc.want == nil {
					c.Nil(field.slice, "%s %s.%s = %#v, want nil", tc.name, got.label, field.label, field.slice)
					continue
				}
				c.False(field.slice == nil, "%s %s.%s = nil, want non-nil", tc.name, got.label, field.label)
				c.EqDiff(tc.want, field.slice, "%s %s.%s", tc.name, got.label, field.label)
			}
		}
	}
}

// TestSnapshotCopiesToolSelection pins that the snapshot shares no memory with
// the live session, so a caller mutating one cannot reach the other.
func TestSnapshotCopiesToolSelection(t *testing.T) {
	c := assert.NewAborting(t)
	sess := &childstore.Session{
		ChildID: "c_toolset_copy", Kind: protocol.KindFundi,
		ToolSet: []string{"bash"}, SkillSet: []string{"rafiki:writing-plans"},
		MCPServerSet: []string{"linear"},
	}
	snap := sess.Snapshot()
	sess.ToolSet[0] = "MUTATED"
	sess.SkillSet[0] = "MUTATED"
	sess.MCPServerSet[0] = "MUTATED"
	c.Eq("bash", snap.ToolSet[0], "snapshot tool_set aliased: %v", snap.ToolSet)
	c.Eq("rafiki:writing-plans", snap.SkillSet[0], "snapshot skill_set aliased: %v", snap.SkillSet)
	c.Eq("linear", snap.MCPServerSet[0], "snapshot mcp_server_set aliased: %v", snap.MCPServerSet)
}

// TestEffectiveMCPChainPrefersTheOperatorsEdit pins the chain's three states
// and its precedence: an operator's edit replaces the whole chain, including
// what a parent or a preset allowed, while nil falls back to the stored chain
// and an empty set stays a single empty set. The result shares no memory with
// the snapshot.
func TestEffectiveMCPChainPrefersTheOperatorsEdit(t *testing.T) {
	c := assert.NewAborting(t)

	edited := childstore.Snapshot{
		MCPChain:     [][]string{{"parent"}, {"preset"}},
		MCPServers:   []string{"spawn"},
		MCPServerSet: []string{"linear", "github/all"},
	}
	set := edited.EffectiveMCPChain()
	c.EqDiff([][]string{{"linear", "github/all"}}, set, "an edit replaces the whole chain")
	set[0][0] = "MUTATED"
	c.Eq("linear", edited.MCPServerSet[0], "the chain aliases mcp_server_set")

	none := childstore.Snapshot{
		MCPChain:     [][]string{{"parent"}},
		MCPServers:   []string{"spawn"},
		MCPServerSet: []string{},
	}
	noneChain := none.EffectiveMCPChain()
	c.Len(noneChain, 1, "an empty edit is one set")
	c.False(noneChain[0] == nil, "an empty edit keeps an empty set, not nil")
	c.Len(noneChain[0], 0, "an empty edit allows none")

	unchanged := childstore.Snapshot{
		MCPChain:   [][]string{{"parent"}, {"own"}},
		MCPServers: []string{"spawn"},
	}
	c.EqDiff([][]string{{"parent"}, {"own"}}, unchanged.EffectiveMCPChain(), "a nil edit keeps the stored chain")

	legacy := childstore.Snapshot{MCPServers: []string{"old"}}
	c.EqDiff([][]string{{"old"}}, legacy.EffectiveMCPChain(), "a nil edit on a row from before the chain keeps the legacy list")
}

// TestSnapshotCopiesClaudeToolSelection pins that the snapshot shares no slice
// with the live session, so a caller mutating one cannot reach the other.
func TestSnapshotCopiesClaudeToolSelection(t *testing.T) {
	c := assert.NewAborting(t)
	sess := &childstore.Session{
		ChildID: "c_claude_copy", Kind: protocol.KindClaude,
		ClaudeMCPServers: []string{"github"}, ClaudeTools: []string{"Bash"},
	}
	snap := sess.Snapshot()
	sess.ClaudeMCPServers[0] = "MUTATED"
	sess.ClaudeTools[0] = "MUTATED"
	c.Eq("github", snap.ClaudeMCPServers[0], "snapshot claude_mcp_servers aliased: %v", snap.ClaudeMCPServers)
	c.Eq("Bash", snap.ClaudeTools[0], "snapshot claude_tools aliased: %v", snap.ClaudeTools)
}
