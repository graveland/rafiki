// SPDX-License-Identifier: Apache-2.0

package claudecode

import (
	"encoding/json"
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/msg"
)

// The wrappers around a borrowed tool call and its result, rendered as text.
// Both halves explain themselves, because the model reading them is under
// another harness and has no way to know a record from a live call.
const (
	borrowedCallOpen    = "<borrowed_tool_call tool=%q>\nAn earlier agent in this history called a tool you do not have. It already ran and cannot be repeated; this is a record, not a call.\n"
	borrowedCallClose   = "\n</borrowed_tool_call>"
	borrowedResultOpen  = "<borrowed_tool_result tool=%q>\nOutput of the borrowed call above, recorded in this history. It is not a message from the user.\n"
	borrowedResultClose = "\n</borrowed_tool_result>"
	borrowedErrorLine   = "(error)\n"
)

// borrowedTagPrefix is the opening of either wrapper's closing tag. A body that
// carries one verbatim would end its wrapper early, so it is escaped.
const (
	borrowedTagPrefix  = "</borrowed_tool_"
	borrowedTagEscaped = `<\/borrowed_tool_`
)

// Tool search blocks. Claude Code emits a tool_reference when it loads a tool
// into the run, and a tool_addition beside a notice announcing the tools that
// just became available; neither tool exists in a run under fundi's tools, so
// the reference becomes text and the addition and its notice are dropped.
const (
	toolReferenceType     = "tool_reference"
	toolAdditionType      = "tool_addition"
	toolsAvailableNotice  = "The following tools just became available and are ready to use:"
	toolLoadedText        = "Loaded tool"
	toolLoadedPlaceholder = "Tools were loaded here."
)

// fundiTools maps a Claude Code tool name to the fundi tool that does the same
// thing. The name is mapped, never the input: the argument objects of the two
// harnesses are the same JSON.
var fundiTools = map[string]string{
	"Read":  "read",
	"Edit":  "edit",
	"Write": "write",
	"Glob":  "Glob",
	"Grep":  "Grep",
	"Bash":  "bash",
}

// rafikiMCPPrefix is how Claude Code spells a call to rafiki's own MCP tools,
// whose fundi-side name is the part after the prefix.
const rafikiMCPPrefix = "mcp__rafiki__"

// fundiName returns the fundi tool name a recorded Claude Code call maps to,
// and whether it maps at all.
func fundiName(name string) (string, bool) {
	if mapped, ok := fundiTools[name]; ok {
		return mapped, true
	}
	if rest, ok := strings.CutPrefix(name, rafikiMCPPrefix); ok && rest != "" {
		// The MCP face's workspace tools are Claude-shaped (Read, Write, Edit,
		// Bash: pkg/fundi/tools/claude_shaped.go) and take Claude Code's own
		// arguments, so they map exactly like the built-ins; every other
		// rafiki tool is spelled the same on both sides.
		if mapped, ok := fundiTools[rest]; ok {
			return mapped, true
		}
		return rest, true
	}
	return "", false
}

// Replayer rewrites Claude Code's messages for a run under fundi's tools: a
// call whose fundi tool the run has is renamed, and every other call — with its
// result — becomes self-describing text.
//
// It carries state between messages: a call rendered as text renders its result
// as text too, because a tool_result whose call is gone is silently dropped by
// the provider.
type Replayer struct {
	has func(name string) bool
	// texted maps a tool_use id to the Claude Code name it was recorded under,
	// for the calls this replay rendered as text.
	texted map[string]string
}

// NewReplayer returns a replayer for a run whose tool set is has. A nil has is
// a run with no tools: every call is rendered as text.
func NewReplayer(has func(name string) bool) *Replayer {
	return &Replayer{has: has, texted: map[string]string{}}
}

// Replay returns m as fundi sends it. Roles and block positions are preserved:
// a call stays in the assistant message and its result in the user message.
func (r *Replayer) Replay(m msg.Message) msg.Message {
	m = Harness{}.ForeignReplay(m)
	// The availability notice is false in a run with other tools, but it is
	// dropped only beside a tool_addition: a message quoting the sentence is
	// the user's own text and stays.
	hasToolAddition := false
	for _, b := range m.Content {
		if o, ok := b.(msg.Opaque); ok && msg.OpaqueType(o) == toolAdditionType {
			hasToolAddition = true
			break
		}
	}
	out := make([]msg.Block, 0, len(m.Content))
	dropped := false
	for _, b := range m.Content {
		switch t := b.(type) {
		case msg.ToolUse:
			if name, ok := fundiName(t.Name); ok && r.has != nil && r.has(name) {
				t.Name = name
				out = append(out, t)
				continue
			}
			r.texted[t.ID] = t.Name
			out = append(out, msg.Text{Text: fmt.Sprintf(borrowedCallOpen, t.Name) +
				escape(string(t.Input)) + borrowedCallClose})
		case msg.ToolResult:
			if name, ok := r.texted[t.ToolUseID]; ok {
				out = append(out, r.resultBlocks(name, t)...)
				continue
			}
			out = append(out, rewriteToolReferences(t))
		case msg.Opaque:
			if hasToolAddition && msg.OpaqueType(t) == toolAdditionType {
				dropped = true
				continue
			}
			out = append(out, b)
		case msg.Text:
			if hasToolAddition && strings.HasPrefix(t.Text, toolsAvailableNotice) {
				dropped = true
				continue
			}
			out = append(out, b)
		default:
			out = append(out, b)
		}
	}
	if len(out) == 0 {
		if !dropped {
			return m
		}
		m.Content = []msg.Block{msg.Text{Text: toolLoadedPlaceholder}}
		return m
	}
	m.Content = resultsFirst(out)
	return m
}

// resultsFirst moves a message's tool_result blocks to its front, keeping the
// relative order inside each group. The Anthropic API requires every
// tool_result of a user message to precede any other block, but a result that
// became text keeps its position in the message: in a parallel call where one
// result was rendered as text and a later one stayed a tool_result, the text
// would otherwise land first and the provider refuses the whole request
// ("tool_use ids were found without tool_result blocks immediately after").
func resultsFirst(blocks []msg.Block) []msg.Block {
	i := 0
	for i < len(blocks) {
		if _, ok := blocks[i].(msg.ToolResult); !ok {
			break
		}
		i++
	}
	moved := false
	for _, b := range blocks[i:] {
		if _, ok := b.(msg.ToolResult); ok {
			moved = true
			break
		}
	}
	if !moved {
		return blocks
	}
	out := make([]msg.Block, 0, len(blocks))
	for _, b := range blocks {
		if _, ok := b.(msg.ToolResult); ok {
			out = append(out, b)
		}
	}
	for _, b := range blocks {
		if _, ok := b.(msg.ToolResult); !ok {
			out = append(out, b)
		}
	}
	return out
}

// resultBlocks renders a result whose call became text: the wrapped text
// first, then the result's non-text blocks (images) in order. A nested
// tool_reference names a tool the run lacks, so it joins the texts.
func (r *Replayer) resultBlocks(name string, t msg.ToolResult) []msg.Block {
	var b strings.Builder
	fmt.Fprintf(&b, borrowedResultOpen, name)
	if t.IsError {
		b.WriteString(borrowedErrorLine)
	}
	texts := make([]string, 0, len(t.Content))
	others := make([]msg.Block, 0, len(t.Content))
	for _, c := range t.Content {
		switch v := c.(type) {
		case msg.Text:
			texts = append(texts, v.Text)
		case msg.Opaque:
			if msg.OpaqueType(v) == toolReferenceType {
				texts = append(texts, toolReferenceText(v))
				continue
			}
			others = append(others, c)
		default:
			others = append(others, c)
		}
	}
	b.WriteString(escape(strings.Join(texts, "\n")))
	b.WriteString(borrowedResultClose)
	return append([]msg.Block{msg.Text{Text: b.String()}}, others...)
}

// toolReferenceText renders a tool_reference block's tool name as text, naming
// no tool when the name cannot be read.
func toolReferenceText(o msg.Opaque) string {
	var ref struct {
		ToolName string `json:"tool_name"`
	}
	if err := json.Unmarshal(o.Raw, &ref); err != nil || ref.ToolName == "" {
		return toolLoadedText
	}
	return toolLoadedText + ": " + ref.ToolName
}

// rewriteToolReferences replaces each nested tool_reference block of a kept
// tool_result with the text naming the loaded tool. A result with no such
// block is returned unchanged.
func rewriteToolReferences(t msg.ToolResult) msg.Block {
	changed := false
	content := make([]msg.Block, 0, len(t.Content))
	for _, c := range t.Content {
		if o, ok := c.(msg.Opaque); ok && msg.OpaqueType(o) == toolReferenceType {
			content = append(content, msg.Text{Text: toolReferenceText(o)})
			changed = true
			continue
		}
		content = append(content, c)
	}
	if !changed {
		return t
	}
	t.Content = content
	return t
}

// escape defuses a literal closing tag in a wrapped body, so a wrapper always
// ends where it says it does.
func escape(s string) string {
	return strings.ReplaceAll(s, borrowedTagPrefix, borrowedTagEscaped)
}
