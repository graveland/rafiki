// SPDX-License-Identifier: Apache-2.0

package daraja

import (
	"testing"

	"go.graveland.dev/rafiki/pkg/claudeargv"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// The coordination prompt merges into the wire params only when the child
// gets the MCP agent-control surface, and the caller's own appendix rides the
// same field — the flag is last-wins, so the merge must be one text, never a
// second element. This pins the gate half; the byte-identity of the two launch
// paths that consume this mapping is pinned by test/integration's
// TestClaudeArgvIdenticalAcrossPaths.
func TestClaudeParamsForRequestCoordinationPrompt(t *testing.T) {
	c := assert.NewCollecting(t)
	req := protocol.SpawnRequest{AppendSystemPrompt: "be terse"}

	got := ClaudeParamsForRequest(req, true)
	c.Eq(claudeargv.CoordinationPrompt+"\n\nbe terse", got.AppendSystemPrompt, "mcpAgentControl=true: AppendSystemPrompt")

	got = ClaudeParamsForRequest(req, false)
	c.Eq("be terse", got.AppendSystemPrompt, "mcpAgentControl=false: AppendSystemPrompt")

	got = ClaudeParamsForRequest(protocol.SpawnRequest{}, true)
	c.StrContains(got.AppendSystemPrompt, "agent_spawn", "mcpAgentControl=true, no caller prompt: AppendSystemPrompt")
}

// WorkspaceTools is argv-shaped on the wire — the disallow list and the
// workspace paragraph are rebuilt from it on every Restart — so the req→wire
// mapping must carry it, and it must reach the coordination-prompt merge as the
// same value the local-subprocess path passes. Dropping either half makes an
// executor-hosted child's launch differ from a local one, which is exactly what
// TestClaudeArgvIdenticalAcrossPaths exists to catch.
func TestClaudeParamsForRequestCarriesWorkspaceTools(t *testing.T) {
	c := assert.NewCollecting(t)

	got := ClaudeParamsForRequest(protocol.SpawnRequest{
		AppendSystemPrompt: "be terse",
		WorkspaceTools:     protocol.WorkspaceToolsRafiki,
	}, true)
	c.Eq(protocol.WorkspaceToolsRafiki, got.WorkspaceTools, "WorkspaceTools")
	c.Eq(claudeargv.CoordinationPrompt+"\n\n"+claudeargv.RafikiWorkspacePrompt+"\n\nbe terse",
		got.AppendSystemPrompt, "rafiki: AppendSystemPrompt")

	// A native child keeps today's prompt, byte for byte.
	got = ClaudeParamsForRequest(protocol.SpawnRequest{AppendSystemPrompt: "be terse"}, true)
	c.Eq("", got.WorkspaceTools, "native: WorkspaceTools")
	c.Eq(claudeargv.CoordinationPrompt+"\n\nbe terse", got.AppendSystemPrompt, "native: AppendSystemPrompt")
}

// The resolved tool selection is argv-shaped on the wire too, so the req->wire
// mapping must carry it. The Tools tri-state survives the hop: nil stays
// absent, and an EMPTY list stays a PRESENT list, because collapsing the two
// would turn "no built-ins" back into "all built-ins".
func TestClaudeParamsForRequestCarriesToolSelection(t *testing.T) {
	c := assert.NewCollecting(t)
	empty := []string{}
	names := []string{"Skill", "WebSearch"}

	got := ClaudeParamsForRequest(protocol.SpawnRequest{}, true)
	c.True(got.GetToolSelection() == nil, "a nil selection must stay absent")

	got = ClaudeParamsForRequest(protocol.SpawnRequest{ClaudeLaunch: &protocol.ClaudeLaunchTools{
		Tools: &names, StrictMCP: true, Deny: []string{"mcp__notion"},
	}}, true)
	ts := got.GetToolSelection()
	c.Require().NotNil(ts, "tool selection")
	c.Require().NotNil(ts.GetTools(), "tools list")
	c.EqDiff(names, ts.GetTools().GetNames(), "tools")
	c.True(ts.GetStrictMcp(), "strict_mcp")
	c.EqDiff([]string{"mcp__notion"}, ts.GetDeny(), "deny")

	got = ClaudeParamsForRequest(protocol.SpawnRequest{ClaudeLaunch: &protocol.ClaudeLaunchTools{Tools: &empty}}, true)
	c.Require().NotNil(got.GetToolSelection(), "selection")
	c.Require().NotNil(got.GetToolSelection().GetTools(), "an empty tools list must be present, not absent")
	c.Empty(got.GetToolSelection().GetTools().GetNames(), "tools")

	// The wire -> host half keeps the same distinction.
	back := ToolSelectionFromProto(got.GetToolSelection())
	c.Require().NotNil(back, "round trip")
	c.Require().NotNil(back.Tools, "an empty tools list must survive the round trip")
	c.Empty(*back.Tools, "tools")
	c.True(ToolSelectionFromProto(nil) == nil, "absent stays absent")
}
