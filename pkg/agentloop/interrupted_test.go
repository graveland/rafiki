// SPDX-License-Identifier: Apache-2.0

package agentloop

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/calltool"
)

// TestInterruptedToolResultUnwrapsCallTool pins that a resume told about an
// interrupted call_tool call names the tool the call named and echoes that
// tool's arguments: the agent re-issues the call it meant to make, not the
// wrapper around it.
func TestInterruptedToolResultUnwrapsCallTool(t *testing.T) {
	c := assert.NewAborting(t)

	got := InterruptedToolResult(calltool.Name,
		json.RawMessage(`{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}}`))
	c.StrContains(got, "tool=mcp__linear__get_issue", "the tool the call named")
	c.StrContains(got, `input={"id":"LIN-1"}`, "that tool's arguments")
	c.NotStrContains(got, calltool.Name, "the wrapper's own name")
	c.True(strings.HasPrefix(got, InterruptedSentinel+" "), "the sentinel still opens the result")

	// A call to an ordinary tool is echoed exactly as it arrived.
	plain := InterruptedToolResult("bash", json.RawMessage(`{"command":"ls"}`))
	c.StrContains(plain, `tool=bash input={"command":"ls"}`, "an ordinary call is unchanged")

	// A call_tool input that names nothing is echoed as written.
	broken := InterruptedToolResult(calltool.Name, json.RawMessage(`{"arguments":{}}`))
	c.StrContains(broken, "tool="+calltool.Name, "an unwrappable call keeps its own name")
}
