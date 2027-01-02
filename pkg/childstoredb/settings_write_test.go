// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// TestSetChildSettingsWritesThePresentColumns pins the combined targeted write:
// the named columns change together in one statement and every other column
// keeps what its own writer stored.
func TestSetChildSettingsWritesThePresentColumns(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_settings_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:           string(protocol.StatusExited),
		SpawnedAt:        time.Now(),
		ExecutorSelector: "role=w",
		ExecutorSet:      []string{"A"},
		SecretSet:        []string{"all"},
		NotifyPolicy:     protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")

	secret := []string{"github"}
	policy := ""
	write := childstore.SettingsWrite{ClearSelector: true, SecretSet: &secret, NotifyPolicy: &policy}
	c.Require().NoError(s.SetChildSettings(ctx, id, write), "combined settings write")

	got := findRecord(t, s, id)
	c.Eq("", got.ExecutorSelector, "the legacy selector is cleared")
	c.EqDiff([]string{"github"}, got.SecretSet, "secret set written")
	c.Eq("", got.NotifyPolicy, "notify policy written")
	c.EqDiff([]string{"A"}, got.ExecutorSet, "executor set untouched")
	c.Eq(string(protocol.StatusExited), got.Status, "status untouched")

	empty := []string{}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{SecretSet: &empty}), "secret-only clear")
	got = findRecord(t, s, id)
	c.True(got.SecretSet != nil, "an empty clear stays a non-nil empty set")
	c.Len(got.SecretSet, 0, "the secret set is cleared")
	c.Eq("", got.ExecutorSelector, "an absent selector leaves the column alone")
}

// TestSetChildSettingsNeverWritesAClosedRow pins the late-write guard: a
// settings write that lands after Close is a no-op, and a missing row is not
// an error.
func TestSetChildSettingsNeverWritesAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_settings_closed_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:           string(protocol.StatusIdle),
		SpawnedAt:        time.Now(),
		ExecutorSelector: "role=w",
		SecretSet:        []string{"all"},
		NotifyPolicy:     protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	secret := []string{"github"}
	policy := ""
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ClearSelector: true, SecretSet: &secret, NotifyPolicy: &policy,
	}), "late settings write")

	var closed bool
	var selector, storedPolicy string
	var storedSet []string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at IS NOT NULL, COALESCE(executor_selector, ''), secret_set, notify_policy
		   FROM conversations.child WHERE child_id = $1`, id).
		Scan(&closed, &selector, &storedSet, &storedPolicy), "read row")
	c.True(closed, "the row is still closed")
	c.Eq("role=w", selector, "a closed row's selector is not cleared")
	c.EqDiff([]string{"all"}, storedSet, "a closed row's secret set is not rewritten")
	c.Eq(protocol.NotifyResult, storedPolicy, "a closed row's notify policy is not rewritten")

	c.NoError(s.SetChildSettings(ctx, "c_missing_"+id, childstore.SettingsWrite{
		ClearSelector: true, SecretSet: &secret, NotifyPolicy: &policy,
	}), "a missing row is a no-op")
}

// TestSetChildSettingsWritesTheThreeToolSelections pins the tri-state of the
// operator's tool, skill and MCP server selections through SetChildSettings: a
// pointer to nil writes SQL NULL (never edited), a pointer to an empty list
// writes '{}' (none), and a set list round-trips, each one leaving the other two
// columns alone.
func TestSetChildSettingsWritesTheThreeToolSelections(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_toolsel_settings_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
	}), "seed row")

	empty := []string{}
	tools := []string{"bash", "read"}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ToolSet: &empty, SkillSet: &empty, MCPServerSet: &empty,
	}), "empty write")
	got := findRecord(t, s, id)
	for _, field := range []struct {
		label string
		slice []string
	}{
		{"tool_set", got.ToolSet},
		{"skill_set", got.SkillSet},
		{"mcp_server_set", got.MCPServerSet},
	} {
		c.True(field.slice != nil, "an empty %s writes a non-nil empty set", field.label)
		c.Len(field.slice, 0, "%s is empty", field.label)
	}

	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ToolSet: &tools}), "tool write")
	got = findRecord(t, s, id)
	c.EqDiff(tools, got.ToolSet, "tool_set written")
	c.True(got.SkillSet != nil && len(got.SkillSet) == 0, "an absent skill_set leaves the column alone: %#v", got.SkillSet)
	c.True(got.MCPServerSet != nil && len(got.MCPServerSet) == 0, "an absent mcp_server_set leaves the column alone: %#v", got.MCPServerSet)

	var nilTools []string
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ToolSet: &nilTools}), "nil write")
	var toolsNull bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT tool_set IS NULL FROM conversations.child WHERE child_id = $1`, id).Scan(&toolsNull),
		"read raw column")
	c.True(toolsNull, "a nil tool_set write must store SQL NULL")
	c.Nil(findRecord(t, s, id).ToolSet, "a nil write must read back nil, not an empty list")
}

// TestSetChildSettingsNeverWritesToolSelectionOnAClosedRow pins the late-write
// guard for the three selections: a write that lands after Close is a no-op.
func TestSetChildSettingsNeverWritesToolSelectionOnAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_toolsel_closed_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		ToolSet: []string{"bash"}, SkillSet: []string{"all"}, MCPServerSet: []string{"github"},
	}), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	tools := []string{"read"}
	skills := []string{}
	servers := []string{"linear"}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ToolSet: &tools, SkillSet: &skills, MCPServerSet: &servers,
	}), "late settings write")

	var storedTools, storedSkills, storedServers []string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT tool_set, skill_set, mcp_server_set FROM conversations.child WHERE child_id = $1`, id).
		Scan(&storedTools, &storedSkills, &storedServers), "read row")
	c.EqDiff([]string{"bash"}, storedTools, "a closed row's tool_set is not rewritten")
	c.EqDiff([]string{"all"}, storedSkills, "a closed row's skill_set is not rewritten")
	c.EqDiff([]string{"github"}, storedServers, "a closed row's mcp_server_set is not rewritten")
}
