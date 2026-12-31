// SPDX-License-Identifier: Apache-2.0

package main

// mcpCoreTools is the set of tool names a claude child is always sent, even to
// a client that defers tool loading. A core tool is one the child uses on most
// turns or must be able to call without a search: the workspace file and shell
// verbs, the two settlement channels and the search verbs it reaches for first.
// Every other tool is listed by name and loaded on demand, so a new tool is
// deferred until it is added here.
var mcpCoreTools = map[string]bool{
	"Bash":         true,
	"bash_output":  true,
	"bash_kill":    true,
	"Read":         true,
	"Write":        true,
	"Edit":         true,
	"Grep":         true,
	"Glob":         true,
	"agent_result": true,
	"agent_report": true,
}

// mcpCoordinatorTools is the set a coordinator child is always sent as well:
// the verbs that drive other agents and the task ledger, and the question it
// opens for the operator. A worker keeps them deferred until it adds them
// here, because driving a tree is a coordinator's work and a search finds
// them when a worker needs one.
var mcpCoordinatorTools = map[string]bool{
	"agent_spawn":     true,
	"agent_send":      true,
	"agent_list":      true,
	"agent_view":      true,
	"agent_kill":      true,
	"task_add":        true,
	"task_update":     true,
	"task_list":       true,
	"question_create": true,
}

// mcpAlwaysLoad returns the AlwaysLoad predicate for one claude child, for a
// client that defers tool loading. A coordinator (a top-level child, or one
// allowed to spawn descendants) is sent the agent-driving set as well as the
// core set; a worker gets only the core set.
func mcpAlwaysLoad(coordinator bool) func(string) bool {
	return func(tool string) bool {
		if mcpCoreTools[tool] {
			return true
		}
		return coordinator && mcpCoordinatorTools[tool]
	}
}
