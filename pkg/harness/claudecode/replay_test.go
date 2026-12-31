// SPDX-License-Identifier: Apache-2.0

package claudecode

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/msg"
	msganthropic "go.graveland.dev/rafiki/pkg/msg/anthropic"
)

// modelReminderBlock is the one reminder that is false outside Claude Code.
const modelReminderBlock = "<system-reminder>\nYou are powered by the model named Haiku 4.5.\n</system-reminder>"

// hasTools is a run's tool set: the named tools exist, nothing else does.
func hasTools(names ...string) func(string) bool {
	return func(name string) bool {
		for _, n := range names {
			if n == name {
				return true
			}
		}
		return false
	}
}

// message builds one fixture message of role with blocks.
func message(role msg.Role, blocks ...msg.Block) msg.Message {
	return msg.Message{Role: role, Content: blocks}
}

// callText is the exact text a borrowed call to name renders as.
func callText(name, body string) string {
	return fmt.Sprintf(borrowedCallOpen, name) + body + borrowedCallClose
}

// resultText is the exact text a borrowed result of name renders as.
func resultText(name, body string) string {
	return fmt.Sprintf(borrowedResultOpen, name) + body + borrowedResultClose
}

// TestReplayRenamesMappedToolWhenPresent pins the one case that stays a tool
// call: a Claude Code tool the run also has is renamed to the fundi name and
// its input is left alone.
func TestReplayRenamesMappedToolWhenPresent(t *testing.T) {
	c := assert.NewAborting(t)

	in := message(msg.Assistant, msg.ToolUse{
		ID: "t1", Name: "Read", Input: json.RawMessage(`{"file_path":"/tmp/a"}`),
	})
	got := NewReplayer(hasTools("read")).Replay(in)

	c.Require().Len(got.Content, 1, "one block")
	use, ok := got.Content[0].(msg.ToolUse)
	c.Require().True(ok, "still a tool_use")
	c.Eq("read", use.Name, "renamed to the fundi tool")
	c.Eq("t1", use.ID, "id untouched")
	c.Eq(`{"file_path":"/tmp/a"}`, string(use.Input), "input untouched")
}

// TestReplayKeepsNativeGrepAndGlobAsToolCalls: Claude Code's Grep and Glob are
// the same tools, under the same names, as fundi's, so a run that has them
// keeps the borrowed calls as calls. Dropping either map entry would render
// them as text and the model would stop seeing its own search history as
// calls it could repeat.
func TestReplayKeepsNativeGrepAndGlobAsToolCalls(t *testing.T) {
	c := assert.NewAborting(t)

	for _, name := range []string{"Grep", "Glob"} {
		in := message(msg.Assistant, msg.ToolUse{
			ID: "t1", Name: name, Input: json.RawMessage(`{"pattern":"x"}`),
		})
		got := NewReplayer(hasTools(name)).Replay(in)

		c.Require().Len(got.Content, 1, name)
		use, ok := got.Content[0].(msg.ToolUse)
		c.Require().True(ok, "%s stays a tool_use", name)
		c.Eq(name, use.Name, "same name on the fundi side")
		c.Eq(`{"pattern":"x"}`, string(use.Input), "input untouched")

		absent := NewReplayer(hasTools("read")).Replay(in)
		c.Require().Len(absent.Content, 1, name)
		c.Eq(callText(name, `{"pattern":"x"}`), absent.Content[0].(msg.Text).Text, "%s renders as text when the run lacks it", name)
	}
}

// TestReplayRendersMappedToolAsTextWhenAbsent pins the other half of the map:
// a tool the run does not have becomes text, and so does its result.
func TestReplayRendersMappedToolAsTextWhenAbsent(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools("bash"))
	call := r.Replay(message(msg.Assistant, msg.ToolUse{
		ID: "t1", Name: "Read", Input: json.RawMessage(`{"file_path":"/tmp/a"}`),
	}))
	c.Require().Len(call.Content, 1, "one block")
	c.Eq(callText("Read", `{"file_path":"/tmp/a"}`), call.Content[0].(msg.Text).Text,
		"the call is wrapped text")

	result := r.Replay(message(msg.User, msg.ToolResult{
		ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: "file body"}},
	}))
	c.Require().Len(result.Content, 1, "one block")
	c.Eq(resultText("Read", "file body"), result.Content[0].(msg.Text).Text,
		"and so is its result")
}

// TestReplayRendersUnmappedToolAndItsResultAsText pins that a tool with no
// fundi counterpart is rendered as text on both sides, and that no tool_result
// naming it survives — a provider silently drops an orphaned result.
func TestReplayRendersUnmappedToolAndItsResultAsText(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools("read", "bash"))
	call := r.Replay(message(msg.Assistant,
		msg.ToolUse{ID: "t1", Name: "Task", Input: json.RawMessage(`{"description":"find it"}`)},
		msg.ToolUse{ID: "t2", Name: "WebFetch", Input: json.RawMessage(`{"url":"https://example.com"}`)},
	))
	c.Require().Len(call.Content, 2, "both calls rendered")
	c.Eq(callText("Task", `{"description":"find it"}`), call.Content[0].(msg.Text).Text, "Task call")
	c.Eq(callText("WebFetch", `{"url":"https://example.com"}`), call.Content[1].(msg.Text).Text, "WebFetch call")

	result := r.Replay(message(msg.User,
		msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: "report"}}},
		msg.ToolResult{ToolUseID: "t2", Content: []msg.Block{msg.Text{Text: "page"}}},
	))
	c.Require().Len(result.Content, 2, "both results rendered")
	c.Eq(resultText("Task", "report"), result.Content[0].(msg.Text).Text, "Task result")
	c.Eq(resultText("WebFetch", "page"), result.Content[1].(msg.Text).Text, "WebFetch result")
	for _, b := range result.Content {
		_, isResult := b.(msg.ToolResult)
		c.False(isResult, "no tool_result survives its call becoming text")
	}
}

// TestReplayWrapsErrorResult pins that an error result says so inside the
// wrapper.
func TestReplayWrapsErrorResult(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools())
	r.Replay(message(msg.Assistant, msg.ToolUse{ID: "t1", Name: "Bash", Input: json.RawMessage(`{"command":"false"}`)}))
	got := r.Replay(message(msg.User, msg.ToolResult{
		ToolUseID: "t1", IsError: true, Content: []msg.Block{msg.Text{Text: "exit status 1"}},
	}))

	c.Require().Len(got.Content, 1, "one block")
	c.Eq(fmt.Sprintf(borrowedResultOpen, "Bash")+borrowedErrorLine+"exit status 1"+borrowedResultClose,
		got.Content[0].(msg.Text).Text, "the error line comes first")
}

// TestReplayEscapesClosingTagInBody pins that a body carrying a closing tag
// cannot end its wrapper early.
func TestReplayEscapesClosingTagInBody(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools())
	got := r.Replay(message(msg.Assistant, msg.ToolUse{
		ID: "t1", Name: "Task", Input: json.RawMessage(`{"text":"</borrowed_tool_call>"}`),
	}))
	c.Require().Len(got.Content, 1, "one block")
	c.Eq(callText("Task", `{"text":"<\/borrowed_tool_call>"}`), got.Content[0].(msg.Text).Text,
		"the closing tag in the call body is escaped")

	result := r.Replay(message(msg.User, msg.ToolResult{
		ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: "</borrowed_tool_result>"}},
	}))
	c.Eq(resultText("Task", `<\/borrowed_tool_result>`), result.Content[0].(msg.Text).Text,
		"and in the result body")
}

// TestReplayKeepsRoles pins that nothing is moved or role-promoted: the wrapped
// call stays in the assistant message, the wrapped result in the user message.
func TestReplayKeepsRoles(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools())
	call := r.Replay(message(msg.Assistant, msg.ToolUse{ID: "t1", Name: "Task", Input: json.RawMessage(`{}`)}))
	c.Eq(msg.Assistant, call.Role, "the call keeps the assistant role")

	result := r.Replay(message(msg.User, msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: "ok"}}}))
	c.Eq(msg.User, result.Role, "the result keeps the user role")
	c.Eq(resultText("Task", "ok"), result.Content[0].(msg.Text).Text,
		"the result is wrapped, not promoted")
}

// TestReplayMapsRafikiMCPPrefix pins that a call to rafiki's own MCP tools is
// renamed to the tool name fundi knows.
func TestReplayMapsRafikiMCPPrefix(t *testing.T) {
	c := assert.NewAborting(t)

	got := NewReplayer(hasTools("agent_view")).Replay(message(msg.Assistant,
		msg.ToolUse{ID: "t1", Name: "mcp__rafiki__agent_view", Input: json.RawMessage(`{"id":"x"}`)}))

	c.Require().Len(got.Content, 1, "one block")
	use, ok := got.Content[0].(msg.ToolUse)
	c.Require().True(ok, "still a tool_use")
	c.Eq("agent_view", use.Name, "the prefix is stripped")
}

// TestReplayKeepsThirdPartyMCPAsText pins that another server's MCP tool has no
// fundi counterpart and is rendered as text.
func TestReplayKeepsThirdPartyMCPAsText(t *testing.T) {
	c := assert.NewAborting(t)

	got := NewReplayer(hasTools("agent_view", "read")).Replay(message(msg.Assistant,
		msg.ToolUse{ID: "t1", Name: "mcp__github__create_issue", Input: json.RawMessage(`{"title":"x"}`)}))

	c.Require().Len(got.Content, 1, "one block")
	text, ok := got.Content[0].(msg.Text)
	c.Require().True(ok, "rendered as text")
	c.Eq(callText("mcp__github__create_issue", `{"title":"x"}`), text.Text,
		"the recorded name is kept")
}

// TestReplayKeepsImageBlocksOfTextResult pins that a result's images follow the
// wrapped text as their own blocks, in order.
func TestReplayKeepsImageBlocksOfTextResult(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools())
	r.Replay(message(msg.Assistant, msg.ToolUse{ID: "t1", Name: "Read", Input: json.RawMessage(`{}`)}))
	img := msg.Image{MediaType: "image/png", Data: []byte{1, 2, 3}}
	got := r.Replay(message(msg.User, msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{
		msg.Text{Text: "shot:"}, img,
	}}))

	c.Require().Len(got.Content, 2, "wrapped text, then the image")
	c.Eq(resultText("Read", "shot:"), got.Content[0].(msg.Text).Text, "text first")
	c.EqDeep(msg.Block(img), got.Content[1], "the image follows, unchanged")
}

// TestReplayNeverEmptiesAMessage pins that a message survives every rewrite:
// the reminder-drop rule refuses to empty one, and rendering replaces blocks
// rather than removing them.
func TestReplayNeverEmptiesAMessage(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools())
	got := r.Replay(message(msg.User, msg.Text{Text: modelReminderBlock}))
	c.Len(got.Content, 1, "a reminder-only message keeps its reminder")

	got = r.Replay(message(msg.Assistant, msg.ToolUse{ID: "t1", Name: "Task", Input: json.RawMessage(`{}`)}))
	c.Len(got.Content, 1, "a call-only message keeps its wrapped call")
}

// TestReplayIsByteIdenticalAcrossReplayers pins replay as a pure function of
// the history and the tool set: two replayers over one history encode to the
// same bytes, which is what keeps a fork's cached prefix stable.
func TestReplayIsByteIdenticalAcrossReplayers(t *testing.T) {
	c := assert.NewAborting(t)

	history := []msg.Message{
		message(msg.Assistant,
			msg.ToolUse{ID: "t1", Name: "Read", Input: json.RawMessage(`{"file_path":"/tmp/a"}`)},
			msg.ToolUse{ID: "t2", Name: "Task", Input: json.RawMessage(`{"description":"find it"}`)},
		),
		message(msg.User,
			msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: "file body"}}},
			msg.ToolResult{ToolUseID: "t2", Content: []msg.Block{msg.Text{Text: "report"}}},
		),
	}

	encode := func() []byte {
		r := NewReplayer(hasTools("read"))
		out := make([]msg.Message, len(history))
		for i, m := range history {
			out[i] = r.Replay(m)
		}
		b, err := msganthropic.Encode(&msg.Request{Model: "claude-test", MaxTokens: 100, Messages: out}, msg.EncodeOptions{})
		c.Require().NoError(err, "encode")
		return b
	}

	c.EqDeep(encode(), encode(), "two replays of one history encode identically")
}

// TestReplayMapsRafikiMCPWorkspaceTools pins that the Claude-shaped workspace
// tools the MCP face serves (mcp__rafiki__Bash and friends) map to fundi's own
// lower-case tools instead of the nonexistent "Bash": a coordinator whose
// history is mostly those calls keeps them as calls.
func TestReplayMapsRafikiMCPWorkspaceTools(t *testing.T) {
	c := assert.NewAborting(t)

	for claude, fundi := range map[string]string{"Bash": "bash", "Read": "read", "Write": "write", "Edit": "edit"} {
		got := NewReplayer(hasTools(fundi)).Replay(message(msg.Assistant,
			msg.ToolUse{ID: "t1", Name: "mcp__rafiki__" + claude, Input: json.RawMessage(`{}`)}))
		use, ok := got.Content[0].(msg.ToolUse)
		c.Require().True(ok, claude+" stays a tool_use")
		c.Eq(fundi, use.Name, claude)
	}
}

// TestReplayKeepsToolResultsFirstInAParallelMessage is the failure a model
// switch hit: one parallel call is rendered as text (the run lacks its tool)
// and its sibling stays a call. The text result must not precede the real
// tool_result, or the provider rejects the request.
func TestReplayKeepsToolResultsFirstInAParallelMessage(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools("memory_append"))
	call := r.Replay(message(msg.Assistant,
		msg.ToolUse{ID: "a", Name: "mcp__other__thing", Input: json.RawMessage(`{}`)},
		msg.ToolUse{ID: "b", Name: "mcp__rafiki__memory_append", Input: json.RawMessage(`{}`)}))
	c.Require().Len(call.Content, 2)
	_, firstIsText := call.Content[0].(msg.Text)
	c.True(firstIsText, "the unmapped call is text")
	_, secondIsUse := call.Content[1].(msg.ToolUse)
	c.True(secondIsUse, "the mapped call stays a call")

	got := r.Replay(message(msg.User,
		msg.ToolResult{ToolUseID: "a", Content: []msg.Block{msg.Text{Text: "A"}}},
		msg.ToolResult{ToolUseID: "b", Content: []msg.Block{msg.Text{Text: "B"}}},
		msg.Text{Text: "user note"}))

	c.Require().Len(got.Content, 3)
	res, ok := got.Content[0].(msg.ToolResult)
	c.Require().True(ok, "the real tool_result leads")
	c.Eq("b", res.ToolUseID)
	text1, ok := got.Content[1].(msg.Text)
	c.Require().True(ok)
	c.Eq(resultText("mcp__other__thing", "A"), text1.Text, "the texted result follows, in order")
	text2, ok := got.Content[2].(msg.Text)
	c.Require().True(ok)
	c.Eq("user note", text2.Text, "other blocks keep their order after the results")
}

// TestReplayResultsFirstLeavesOrderedMessagesAlone: a message that already
// leads with its tool_results is returned as it was.
func TestReplayResultsFirstLeavesOrderedMessagesAlone(t *testing.T) {
	c := assert.NewAborting(t)

	in := []msg.Block{
		msg.ToolResult{ToolUseID: "a"}, msg.ToolResult{ToolUseID: "b"}, msg.Text{Text: "x"},
	}
	out := resultsFirst(in)
	c.Eq(len(in), len(out))
	for i := range in {
		c.True(fmt.Sprintf("%T", in[i]) == fmt.Sprintf("%T", out[i]), "block %d keeps its type", i)
	}
}

// decodeMsg decodes a stored content fixture with the Anthropic codec, the way
// a claude history reaches the replayer.
func decodeMsg(c *assert.C, role, content string) msg.Message {
	c.Helper()
	m, err := msganthropic.Decode(role, []byte(content))
	c.Require().NoError(err, "decode %s", content)
	return m
}

// TestReplayRendersAToolSearchAsText pins that a tool search call and the
// tool_reference its result carries become text naming the loaded tool, and
// that no Opaque block reaches the request.
func TestReplayRendersAToolSearchAsText(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools("read"))
	call := r.Replay(decodeMsg(c, "assistant",
		`[{"type":"tool_use","id":"toolu_00abc","name":"ToolSearch","input":{"query":"select:mcp__linear__issue_get"}}]`))
	result := r.Replay(decodeMsg(c, "user",
		`[{"type":"tool_result","tool_use_id":"toolu_00abc","content":[{"type":"tool_reference","tool_name":"mcp__linear__issue_get"}]}]`))

	c.Require().Len(call.Content, 1, "one block")
	text, ok := call.Content[0].(msg.Text)
	c.Require().True(ok, "the tool search call becomes text, got %T", call.Content[0])
	c.Eq(callText("ToolSearch", `{"query":"select:mcp__linear__issue_get"}`), text.Text, "the call is wrapped text")

	c.Require().Len(result.Content, 1, "one block")
	resultText, ok := result.Content[0].(msg.Text)
	c.Require().True(ok, "the result becomes text, got %T", result.Content[0])
	c.True(strings.Contains(resultText.Text, "Loaded tool: mcp__linear__issue_get"),
		"the result names the loaded tool, got %q", resultText.Text)

	for _, m := range []msg.Message{call, result} {
		for i, b := range m.Content {
			_, isOpaque := b.(msg.Opaque)
			c.False(isOpaque, "block %d must not be Opaque", i)
		}
	}
}

// TestReplayDropsAToolAddition pins that the addition and its availability
// notice are dropped while the rest of the message stays.
func TestReplayDropsAToolAddition(t *testing.T) {
	c := assert.NewAborting(t)

	in := decodeMsg(c, "system",
		`[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__rafiki__task_block"},`+
			`{"type":"tool_addition","tool":{"type":"tool_reference","name":"mcp__rafiki__task_block"}},`+
			`{"type":"text","text":"an unrelated notice"}]`)
	got := NewReplayer(hasTools("read")).Replay(in)

	c.Require().Len(got.Content, 1, "only the unrelated block is left")
	text, ok := got.Content[0].(msg.Text)
	c.Require().True(ok, "the kept block is text, got %T", got.Content[0])
	c.Eq("an unrelated notice", text.Text, "the unrelated text is unchanged")
}

// TestReplayOfAToolAdditionAloneIsNotEmpty pins that dropping leaves a
// placeholder rather than an empty message, and the role is untouched.
func TestReplayOfAToolAdditionAloneIsNotEmpty(t *testing.T) {
	c := assert.NewAborting(t)

	in := decodeMsg(c, "system",
		`[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__rafiki__task_block"},`+
			`{"type":"tool_addition","tool":{"type":"tool_reference","name":"mcp__rafiki__task_block"}}]`)
	got := NewReplayer(hasTools("read")).Replay(in)

	c.Eq(msg.System, got.Role, "the role is unchanged")
	c.Require().Len(got.Content, 1, "one placeholder block")
	text, ok := got.Content[0].(msg.Text)
	c.Require().True(ok, "the placeholder is text, got %T", got.Content[0])
	c.Eq(toolLoadedPlaceholder, text.Text, "the placeholder text")
}

// TestReplayKeepsAQuotedAvailabilityNotice pins that the notice is dropped only
// beside a tool_addition: a user quoting the sentence keeps it.
func TestReplayKeepsAQuotedAvailabilityNotice(t *testing.T) {
	c := assert.NewAborting(t)

	in := decodeMsg(c, "user",
		`[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__rafiki__task_block"}]`)
	got := NewReplayer(hasTools("read")).Replay(in)

	c.EqDeep(in, got, "the quoted notice is unchanged")
}

// TestReplayRewritesAToolReferenceInAKeptResult pins that a result whose call
// stayed a tool_result keeps its content, with a nested tool_reference turned
// into text naming the loaded tool in place.
func TestReplayRewritesAToolReferenceInAKeptResult(t *testing.T) {
	c := assert.NewAborting(t)

	r := NewReplayer(hasTools("read"))
	r.Replay(decodeMsg(c, "assistant", `[{"type":"tool_use","id":"t1","name":"Read","input":{}}]`))
	got := r.Replay(decodeMsg(c, "user",
		`[{"type":"tool_result","tool_use_id":"t1","content":[{"type":"text","text":"before"},`+
			`{"type":"tool_reference","tool_name":"mcp__linear__issue_get"}]}]`))

	c.Require().Len(got.Content, 1, "one block")
	res, ok := got.Content[0].(msg.ToolResult)
	c.Require().True(ok, "the result stays a tool_result, got %T", got.Content[0])
	c.EqDeep([]msg.Block{
		msg.Text{Text: "before"},
		msg.Text{Text: "Loaded tool: mcp__linear__issue_get"},
	}, res.Content, "the nested tool_reference becomes text in place")
}
