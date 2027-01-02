// SPDX-License-Identifier: Apache-2.0

package agentloop

import (
	"encoding/json"
	"fmt"

	"go.graveland.dev/rafiki/pkg/calltool"
)

// InterruptedSentinel prefixes every synthetic tool_result injected by
// Resume — stable and greppable in captures and transcripts.
const InterruptedSentinel = "[rafiki:interrupted]"

// interruptedGuidance is the directive text the model receives with a
// synthetic result. Deliberately directive ("call it again") rather than
// neutral: smaller models otherwise tend to apologize and give up instead of
// re-investigating.
const interruptedGuidance = "The process was interrupted before this tool returned. " +
	"It is unknown whether the tool executed. If the tool only reads data, call it " +
	"again now. If it changes state, verify current state before re-running."

// interruptedInputEcho bounds the echoed tool input (helps smaller models
// re-issue the call without hunting through history).
const interruptedInputEcho = 1024

// InterruptedToolResult builds the synthetic tool_result content for an
// orphaned tool_use: sentinel, tool name, truncated input echo, directive
// guidance. No timestamps — the block is a typed constant shape; resume
// metadata belongs on the turn row, not in the prompt.
//
// A call the model wrote through call_tool is reported under the tool it
// names, with that tool's arguments echoed, so the agent re-issues the call it
// actually meant to make.
func InterruptedToolResult(name string, input json.RawMessage) string {
	if real, args, ok := calltool.Unwrap(name, input); ok {
		name, input = real, args
	}
	echo := string(input)
	if len(echo) > interruptedInputEcho {
		echo = echo[:interruptedInputEcho] + "…(truncated)"
	}
	return fmt.Sprintf("%s tool=%s input=%s\n%s", InterruptedSentinel, name, echo, interruptedGuidance)
}
