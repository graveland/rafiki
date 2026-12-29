// SPDX-License-Identifier: Apache-2.0

package daraja

import (
	"go.graveland.dev/rafiki/pkg/claudeargv"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// ClaudeParamsForRequest maps a daemon SpawnRequest onto the wire ClaudeParams
// the daraja launch path carries. It is the mapping half of
// cmd/rafikid's darajaClaudeParams — which delegates here and then layers the
// Controller-derived proxy fields (ProxyUrl/ProxyToken/PassthroughAuth/
// AutoCompactWindow) on top — so the req→wire mapping is testable outside the
// main package and pinned against the local-subprocess path by
// test/integration's TestClaudeArgvIdenticalAcrossPaths rather than drifting
// from it again (AppendSystemPrompt and ExtraArgs were both dropped here once,
// before the proto carried them, and nothing failed).
//
// mcpAgentControl is the same gate the local-subprocess path derives from
// vals.MCPConfig != "": whether this child gets the proxy's MCP agent-control
// surface (on the daraja path, the executor-side env build injects the MCP
// config iff ProxyUrl is set, which is exactly this condition). It decides
// whether the coordination prompt joins AppendSystemPrompt — see
// claudeargv.LaunchAppendix — so both paths must be told the same
// answer or the two launch paths diverge on the merged text.
//
// PermissionMode is stated here rather than left to claudeargv's default so
// this mapping and the local-subprocess one say the same thing in the same
// words (claudeargv.PermissionModeBypass).
//
// Every field carried here survives into the child's argv via SpecFromProto
// and ChildSpec.Argv. RecordRequests is carried because the wire type does —
// it is launch-only (it shapes the executor's daraja-serve argv and the proxy
// correlation header) and must never reach the claude child's own argv.
// WorkspaceTools IS argv: it disallows the built-ins and joins the coordination
// prompt, so it is re-read on every Restart and must never be left off this
// mapping.
func ClaudeParamsForRequest(req protocol.SpawnRequest, mcpAgentControl bool) *darajapb.ClaudeParams {
	return &darajapb.ClaudeParams{
		Model:         req.Model,
		ResumeSession: req.ResumeSession,
		// Always bypass: a daemon-managed child has no human to answer an
		// interactive permission prompt (see pkg/claudeargv's identical
		// default for the local-subprocess path). No typed field carries
		// a caller override yet — nothing has needed one.
		PermissionMode: claudeargv.PermissionModeBypass,
		// daraja rebuilds argv on every Restart, so both are re-read each
		// time — dropping either here would silently strip the flag from
		// every child spawned through an executor pool. Merge the launch-only
		// coordination prompt and memory artifact with the caller's original
		// appendix at mapping time, not in the stored snapshot.
		AppendSystemPrompt: claudeargv.LaunchAppendix(req, mcpAgentControl),
		ExtraArgs:          req.ExtraArgs,
		RecordRequests:     req.RecordRequests,
		// The disallow list is argv, so it must be re-read by every Restart like
		// AppendSystemPrompt above, not fixed at launch like the proxy block.
		WorkspaceTools: req.WorkspaceTools,
		// The resolved tool selection is argv too (--tools=,
		// --strict-mcp-config and the disallowed names), so every Restart must
		// carry it again.
		ToolSelection: ToolSelectionToProto(req.ClaudeLaunch),
	}
}

// ToolSelectionToProto maps a resolved claude tool selection onto the wire
// ClaudeParams.tool_selection. A nil selection stays absent; a present Tools
// pointer becomes a present ClaudeToolList even when its names are empty, so
// "no built-ins" never collapses into "no choice".
func ToolSelectionToProto(ts *protocol.ClaudeLaunchTools) *darajapb.ClaudeToolSelection {
	if ts == nil {
		return nil
	}
	out := &darajapb.ClaudeToolSelection{
		StrictMcp: ts.StrictMCP,
		Deny:      append([]string(nil), ts.Deny...),
	}
	if ts.Tools != nil {
		names := make([]string, 0, len(*ts.Tools))
		names = append(names, (*ts.Tools)...)
		out.Tools = &darajapb.ClaudeToolList{Names: names}
	}
	return out
}

// ToolSelectionFromProto is ToolSelectionToProto's inverse. A nil selection
// stays nil; a present tools message becomes a NON-NIL slice even when its
// names are empty.
func ToolSelectionFromProto(ts *darajapb.ClaudeToolSelection) *protocol.ClaudeLaunchTools {
	if ts == nil {
		return nil
	}
	out := &protocol.ClaudeLaunchTools{
		StrictMCP: ts.GetStrictMcp(),
		Deny:      append([]string(nil), ts.GetDeny()...),
	}
	if tl := ts.GetTools(); tl != nil {
		names := make([]string, 0, len(tl.GetNames()))
		names = append(names, tl.GetNames()...)
		out.Tools = &names
	}
	return out
}
