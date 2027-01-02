package fundi

import (
	"encoding/json"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// transcriptNode is one node of a transcript: its ordinal and its message. The
// frame converter reads nothing else off an ordinary row.
func transcriptNode(ordinal int, m msg.Message) *conv.Node {
	return &conv.Node{Ref: conv.Ref{Ordinal: ordinal}, Msg: m}
}

func userMessage(blocks ...msg.Block) msg.Message {
	return msg.Message{Role: msg.User, Content: blocks}
}

func assistantMessage(blocks ...msg.Block) msg.Message {
	return msg.Message{Role: msg.Assistant, Content: blocks}
}

func TestDBToPiFrames_Empty(t *testing.T) {
	frames := DBToPiFramesMessages(nil)
	// agent_start + agent_end (empty messages) = 2
	assert.NewAborting(t).Len(frames, 2, "got %d frames for empty input, want 2 (agent_start + agent_end)", len(frames))
	var hdr struct{ Type string }
	if err := json.Unmarshal(frames[0], &hdr); err != nil || hdr.Type != "agent_start" {
		t.Fatalf("first frame = %s, want agent_start", frames[0])
	}
	if err := json.Unmarshal(frames[1], &hdr); err != nil || hdr.Type != "agent_end" {
		t.Fatalf("last frame = %s, want agent_end", frames[1])
	}
}

func TestDBToPiFrames_UserText(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []*conv.Node{
		transcriptNode(0, userMessage(msg.Text{Text: "hello world"})),
	}
	frames := DBToPiFramesMessages(nodes)
	// agent_start + message_start(user) + message_end(user) + agent_end = 4
	c.Require().Len(frames, 4, "got %d frames, want 4", len(frames))
	// Verify the user message frames.
	for i := 1; i < 3; i++ {
		var env struct {
			Type    string `json:"type"`
			Message struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
		}
		c.Require().NoError(json.Unmarshal(frames[i], &env), "frame %d", i)
		c.Eq("user", env.Message.Role, "frame %d role = %q, want user", i, env.Message.Role)
		c.Eq("hello world", env.Message.Content, "frame %d content = %q, want 'hello world'", i, env.Message.Content)
	}
}

func TestDBToPiFrames_AssistantText(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []*conv.Node{
		transcriptNode(0, assistantMessage(msg.Text{Text: "pong"})),
	}
	frames := DBToPiFramesMessages(nodes)
	// agent_start + message_start + message_update + message_end + agent_end = 5
	c.Require().Len(frames, 5, "got %d frames, want 5", len(frames))
	var env struct {
		Type    string `json:"type"`
		Message struct {
			Role    string `json:"role"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"message"`
	}
	// frame 1: message_start
	c.Require().NoError(json.Unmarshal(frames[1], &env))
	c.Eq("assistant", env.Message.Role, "role")
	c.False(len(env.Message.Content) != 1 || env.Message.Content[0].Text != "pong", "content = %+v, want [{text pong}]", env.Message.Content)
	// frame 2: message_update
	var upd struct{ Type string }
	if err := json.Unmarshal(frames[2], &upd); err != nil || upd.Type != "message_update" {
		t.Errorf("frame 2 type = %s, want message_update", frames[2])
	}
	// frame 3: message_end
	var end struct{ Type string }
	if err := json.Unmarshal(frames[3], &end); err != nil || end.Type != "message_end" {
		t.Errorf("frame 3 type = %s, want message_end", frames[3])
	}
}

func TestDBToPiFrames_ToolUse(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []*conv.Node{
		transcriptNode(0, assistantMessage(
			msg.ToolUse{ID: "toolu_01", Name: "read", Input: json.RawMessage(`{"file":"/tmp/x"}`)},
		)),
	}
	frames := DBToPiFramesMessages(nodes)
	// agent_start + message_start + message_update + message_end + agent_end = 5
	// (No tool_execution_start — there is no matching tool_result.)
	c.Require().Len(frames, 5, "got %d frames, want 5", len(frames))
	var env struct {
		Type    string `json:"type"`
		Message struct {
			Content []struct {
				Type      string         `json:"type"`
				ID        string         `json:"id"`
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"content"`
		} `json:"message"`
	}
	// frame 1: message_start carries the tool_use block
	c.Require().NoError(json.Unmarshal(frames[1], &env))
	b := env.Message.Content[0]
	c.Eq("toolCall", b.Type, "block type")
	c.Eq("toolu_01", b.ID, "id")
	c.Eq("read", b.Name, "name")
	c.False(b.Arguments["file"] != "/tmp/x", "arguments = %v", b.Arguments)
}

func TestDBToPiFrames_UserWithToolResult(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []*conv.Node{
		transcriptNode(0, assistantMessage(
			msg.ToolUse{ID: "toolu_01", Name: "bash", Input: json.RawMessage(`{"cmd":"ls"}`)},
		)),
		transcriptNode(1, userMessage(
			msg.ToolResult{ToolUseID: "toolu_01", Content: []msg.Block{msg.Text{Text: "file1.txt\nfile2.txt"}}, IsError: true},
		)),
	}
	frames := DBToPiFramesMessages(nodes)
	// agent_start
	//   + message_start(assistant) + message_update + tool_execution_start + message_end
	//   + tool_execution_end
	//   + agent_end
	// = 7
	c.Require().Len(frames, 7, "got %d frames, want 7", len(frames))

	// Frame 3: tool_execution_start
	var start struct {
		Type       string `json:"type"`
		ToolCallID string `json:"toolCallId"`
		ToolName   string `json:"toolName"`
	}
	c.Require().NoError(json.Unmarshal(frames[3], &start), "frame 3 (tool_execution_start)")
	c.Eq("tool_execution_start", start.Type, "frame 3 type")
	c.Eq("toolu_01", start.ToolCallID, "tool_execution_start toolCallId")
	c.Eq("bash", start.ToolName, "tool_execution_start toolName")

	// Frame 5: tool_execution_end
	var end struct {
		Type       string `json:"type"`
		ToolCallID string `json:"toolCallId"`
		ToolName   string `json:"toolName"`
		IsError    bool   `json:"isError"`
		Result     struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	c.Require().NoError(json.Unmarshal(frames[5], &end), "frame 5 (tool_execution_end)")
	c.Eq("tool_execution_end", end.Type, "frame 5 type")
	c.Eq("toolu_01", end.ToolCallID, "tool_execution_end toolCallId")
	c.True(end.IsError, "tool_execution_end isError = false, want true")
	c.False(len(end.Result.Content) != 1 || end.Result.Content[0].Text != "file1.txt\nfile2.txt", "tool_execution_end result = %+v, want {text 'file1.txt\\nfile2.txt'}", end.Result.Content)
}

func TestDBToPiFrames_Limit(t *testing.T) {
	// This test verifies that limit filtering is applied by the caller
	// (dbRecent), not by the frame converter itself, which returns all frames.
	nodes := []*conv.Node{
		transcriptNode(0, userMessage(msg.Text{Text: "msg1"})),
		transcriptNode(1, assistantMessage(msg.Text{Text: "reply1"})),
		transcriptNode(2, userMessage(msg.Text{Text: "msg2"})),
		transcriptNode(3, assistantMessage(msg.Text{Text: "reply2"})),
	}
	frames := DBToPiFramesMessages(nodes)
	// agent_start + (2 user messages × 2 frames) + (2 assistant messages × 3 frames) + agent_end = 12
	assert.NewAborting(t).Len(frames, 12, "got %d frames, want 12 (agent_start + 2 user pairs + 2 assistant trios + agent_end)", len(frames))
}

func TestDBToPiFrames_AgentEndCarriesMessages(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []*conv.Node{
		transcriptNode(0, userMessage(msg.Text{Text: "hello"})),
		transcriptNode(1, assistantMessage(msg.Text{Text: "hi there"})),
	}
	frames := DBToPiFramesMessages(nodes)
	// Last frame must be agent_end.
	var end struct {
		Type     string            `json:"type"`
		Messages []json.RawMessage `json:"messages"`
	}
	last := frames[len(frames)-1]
	c.Require().NoError(json.Unmarshal(last, &end), "unmarshal agent_end")
	c.Require().Eq("agent_end", end.Type, "last frame type")
	c.Require().Len(end.Messages, 2, "agent_end messages = %d, want 2 (user + assistant)", len(end.Messages))
	// Each message must be a valid Pi-format message (PiUserMessage, PiAssistantMessage).
	for i, m := range end.Messages {
		var msg struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		c.Require().NoError(json.Unmarshal(m, &msg), "message %d", i)
		c.NotEq("", msg.Role, "message %d: role empty", i)
	}
}

// TestDBToPiFramesMessages_SkipsTailAndRendersBoundary pins the full-history
// reader contract for the agent_view path: a compaction_tail copy must be
// dropped (the tail shows once, through its original node), and the
// compaction_summary node must render as a compaction_boundary divider rather
// than as a plain user prompt.
func TestDBToPiFramesMessages_SkipsTailAndRendersBoundary(t *testing.T) {
	c := assert.NewCollecting(t)
	pre := int64(123)
	nodes := []*conv.Node{
		transcriptNode(0, userMessage(msg.Text{Text: "p1"})),
		transcriptNode(1, assistantMessage(msg.Text{Text: "a1"})),
		transcriptNode(2, userMessage(msg.Text{Text: "p2"})),
		transcriptNode(3, assistantMessage(msg.Text{Text: "a2"})),
		{Ref: conv.Ref{Ordinal: 4, Kind: conv.KindCompactionSummary}, Msg: userMessage(msg.Text{Text: "SUMMARY-TEXT"}), InputTokens: &pre},
		{Ref: conv.Ref{Ordinal: 5, Kind: conv.KindCompactionTail}, Msg: userMessage(msg.Text{Text: "p2"})},
		{Ref: conv.Ref{Ordinal: 6, Kind: conv.KindCompactionTail}, Msg: assistantMessage(msg.Text{Text: "a2"})},
	}

	var boundary, p2, summary int
	for _, f := range DBToPiFramesMessages(nodes) {
		var env struct {
			Type      string `json:"type"`
			PreTokens *int   `json:"preTokens"`
			Message   struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		c.Require().NoError(json.Unmarshal(f, &env), "frame %s", f)
		switch env.Type {
		case "compaction_boundary":
			boundary++
			c.Require().NotNil(env.PreTokens, "boundary frame carries no preTokens")
			c.Eq(123, *env.PreTokens, "boundary preTokens")
		case "message_end":
			var text string
			if json.Unmarshal(env.Message.Content, &text) != nil {
				continue
			}
			switch text {
			case "p2":
				p2++
			case "SUMMARY-TEXT":
				summary++
			}
		}
	}
	c.Eq(1, boundary, "compaction_boundary frames")
	c.Eq(1, p2, "the tail marker must appear once (tail copy skipped, original kept)")
	c.Eq(0, summary, "the summary node must not render as a plain user message")
}

// TestDBToPiFramesWithOrigins pins that every frame names the node it was
// rendered from, one origin per frame. It fails if any branch forgets to append
// its origin (the length check), if the compaction_tail skip is lost (ordinal 4
// reappears), or if a node's StopReason is not carried.
func TestDBToPiFramesWithOrigins(t *testing.T) {
	c := assert.NewCollecting(t)
	pre := int64(123)
	nodes := []*conv.Node{
		transcriptNode(0, userMessage(msg.Text{Text: "p1"})),
		{Ref: conv.Ref{Ordinal: 1}, StopReason: "tool_use", Msg: assistantMessage(
			msg.Text{Text: "a1"},
			msg.ToolUse{ID: "tu1", Name: "read", Input: json.RawMessage(`{"file":"/tmp/x"}`)},
		)},
		transcriptNode(2, userMessage(
			msg.ToolResult{ToolUseID: "tu1", Content: []msg.Block{msg.Text{Text: "r1"}}},
			msg.ToolResult{ToolUseID: "tu2", Content: []msg.Block{msg.Text{Text: "r2"}}},
		)),
		{Ref: conv.Ref{Ordinal: 3}, StopReason: "max_tokens", Msg: assistantMessage(
			msg.Thinking{Text: "weighing it up", Sig: msg.Signature{Dialect: msg.DialectAnthropic, Value: "sig"}},
		)},
		{Ref: conv.Ref{Ordinal: 4, Kind: conv.KindCompactionTail}, Msg: userMessage(msg.Text{Text: "p1"})},
		{Ref: conv.Ref{Ordinal: 5, Kind: conv.KindCompactionSummary}, Msg: userMessage(msg.Text{Text: "SUMMARY-TEXT"}), InputTokens: &pre},
	}

	frames, origins := DBToPiFramesWithOrigins(nodes)

	c.Require().Len(origins, len(frames), "origins = %d, frames = %d — every frame needs exactly one origin", len(origins), len(frames))
	c.Require().NotEmpty(frames, "no frames")

	// Parse each frame's type once, so the assertions below index frames and
	// origins in lockstep.
	types := make([]string, len(frames))
	for i, f := range frames {
		var env struct {
			Type string `json:"type"`
		}
		c.Require().NoError(json.Unmarshal(f, &env), "frame %d: %s", i, f)
		types[i] = env.Type
	}

	c.False(origins[0].FromRow, "first origin (agent_start) FromRow = true, want false")
	c.False(origins[len(origins)-1].FromRow, "last origin (agent_end) FromRow = true, want false")
	c.Eq("agent_start", types[0], "frame 0 type")
	c.Eq("agent_end", types[len(types)-1], "last frame type")

	var toolEnds int
	var maxTokensEnd, toolUseEnd, boundary int
	for i, origin := range origins {
		c.NotEq(4, origin.Ordinal, "frame %d (%s) claims the compaction_tail copy row 4, which produces no frame", i, types[i])
		switch types[i] {
		case "tool_execution_end":
			toolEnds++
			c.Eq(2, origin.Ordinal, "tool_execution_end %d origin ordinal = %d, want 2 (the tool_result node)", toolEnds, origin.Ordinal)
		case "message_end":
			switch origin.Ordinal {
			case 1:
				c.Eq("tool_use", origin.StopReason, "message_end for ord 1 StopReason = %q, want tool_use", origin.StopReason)
				toolUseEnd++
			case 3:
				c.Eq("max_tokens", origin.StopReason, "message_end for ord 3 StopReason = %q, want max_tokens", origin.StopReason)
				c.True(origin.FromRow, "message_end for ord 3 FromRow = false, want true")
				maxTokensEnd++
			}
		case "compaction_boundary":
			boundary++
			c.True(origin.FromRow, "compaction_boundary FromRow = false, want true")
			c.Eq(5, origin.Ordinal, "compaction_boundary origin ordinal = %d, want 5 (the summary node)", origin.Ordinal)
		}
	}
	c.Eq(2, toolEnds, "tool_execution_end frames = %d, want exactly 2 (one per tool_result block)", toolEnds)
	c.Eq(1, toolUseEnd, "message_end frames for ord 1 = %d, want 1", toolUseEnd)
	c.Eq(1, maxTokensEnd, "message_end frames for ord 3 = %d, want 1", maxTokensEnd)
	c.Eq(1, boundary, "compaction_boundary frames = %d, want 1", boundary)
}

// TestDBToPiFramesMessages_RendersClearAsBoundary: a fundi /clear's synthetic
// boundary node renders as a divider, not as a user prompt carrying the
// boundary text.
func TestDBToPiFramesMessages_RendersClearAsBoundary(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []*conv.Node{
		transcriptNode(0, userMessage(msg.Text{Text: "p1"})),
		transcriptNode(1, assistantMessage(msg.Text{Text: "a1"})),
		{Ref: conv.Ref{Ordinal: 2, Kind: conv.KindClear}, Msg: userMessage(msg.Text{Text: store.ClearBoundaryText})},
	}
	var boundary, leaked int
	for _, f := range DBToPiFramesMessages(nodes) {
		if strings.Contains(string(f), store.ClearBoundaryText) {
			leaked++
		}
		var env struct {
			Type string `json:"type"`
		}
		c.Require().NoError(json.Unmarshal(f, &env), "frame %s", f)
		if env.Type == "compaction_boundary" {
			boundary++
		}
	}
	c.Eq(1, boundary, "compaction_boundary frames")
	c.Eq(0, leaked, "the boundary text must not render as a prompt")
}

func TestDBToPiFramesMessages_ClearBoundaryFrameCarriesTrigger(t *testing.T) {
	nodes := []*conv.Node{
		{Ref: conv.Ref{Ordinal: 0, Kind: conv.KindClear}, Msg: userMessage(msg.Text{Text: store.ClearBoundaryText})},
	}
	var trigger string
	for _, f := range DBToPiFramesMessages(nodes) {
		var env struct {
			Type    string `json:"type"`
			Trigger string `json:"trigger"`
		}
		assert.NewAborting(t).NoError(json.Unmarshal(f, &env), "frame %s", f)
		if env.Type == "compaction_boundary" {
			trigger = env.Trigger
		}
	}
	assert.NewCollecting(t).Eq("clear", trigger, "the divider frame's trigger")
}

// TestAppendPiMsg_SkipsNilRawMessage guards the fix for appendPiMsg's dead
// nil check: a nil json.RawMessage (what mustFrame returns when marshaling
// fails) must be skipped, not appended as a literal JSON `null`.
// json.Marshal(json.RawMessage(nil)) returns the 4 bytes `null` with a nil
// error, which is why the old `b == nil` check after marshaling never fired.
func TestAppendPiMsg_SkipsNilRawMessage(t *testing.T) {
	c := assert.NewAborting(t)
	out := appendPiMsg(nil, json.RawMessage(nil))
	c.Empty(out, "got %d entries, want 0 (nil json.RawMessage must be skipped)", len(out))

	out = appendPiMsg(nil, json.RawMessage{})
	c.Empty(out, "got %d entries, want 0 (empty json.RawMessage must be skipped)", len(out))
}

// TestAppendPiMsg_AppendsNonNilValues is the positive-side discriminator for
// TestAppendPiMsg_SkipsNilRawMessage: both an already-marshaled
// json.RawMessage and a raw struct must still be appended, so the nil guard
// above cannot be satisfied by a change that skips everything.
func TestAppendPiMsg_AppendsNonNilValues(t *testing.T) {
	c := assert.NewCollecting(t)
	out := appendPiMsg(nil, json.RawMessage(`{"role":"user"}`))
	c.Require().Len(out, 1, "got %d entries, want 1 for a non-nil json.RawMessage", len(out))
	c.Eq(`{"role":"user"}`, string(out[0]), "entry = %s, want the original raw message unchanged", out[0])

	out = appendPiMsg(nil, struct {
		Role string `json:"role"`
	}{Role: "assistant"})
	c.Require().Len(out, 1, "got %d entries, want 1 for a plain struct", len(out))
	c.Eq(`{"role":"assistant"}`, string(out[0]), "entry = %s, want marshaled struct", out[0])
}

// TestDBToPiFrames_OpaqueBlocksRenderByDeclaredType pins the rule that a block
// kept verbatim is not dropped: the codec keeps one when its typed form cannot
// reproduce it, and the SDK decode this replaced rendered it as its typed form.
// A tool_use kept verbatim is still a tool call, and a tool_result kept
// verbatim still answers one.
func TestDBToPiFrames_OpaqueBlocksRenderByDeclaredType(t *testing.T) {
	c := assert.NewCollecting(t)
	opaque := func(raw string) msg.Block {
		return msg.Opaque{Provider: msg.DialectAnthropic, Raw: json.RawMessage(raw)}
	}
	nodes := []*conv.Node{
		transcriptNode(0, assistantMessage(
			opaque(`{"type":"text","text":"with a citation","citations":[]}`),
			opaque(`{"type":"tool_use","id":"tu1","name":"read","input":{"file":"/tmp/x"},"caller":{"type":"direct"}}`),
		)),
		transcriptNode(1, userMessage(
			opaque(`{"type":"tool_result","tool_use_id":"tu1","content":[{"type":"text","text":"the result","citations":[]}]}`),
		)),
	}
	frames := DBToPiFramesMessages(nodes)

	var text string
	var toolCall struct {
		ID        string         `json:"id"`
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	var startToolName, endToolCallID, endText string
	var sawStart, sawEnd bool
	for _, f := range frames {
		var env struct {
			Type    string `json:"type"`
			Message struct {
				Content []struct {
					Type      string         `json:"type"`
					Text      string         `json:"text"`
					ID        string         `json:"id"`
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				} `json:"content"`
			} `json:"message"`
			ToolCallID string `json:"toolCallId"`
			ToolName   string `json:"toolName"`
			Result     struct {
				Content []struct{ Text string } `json:"content"`
			} `json:"result"`
		}
		c.Require().NoError(json.Unmarshal(f, &env), "frame %s", f)
		switch env.Type {
		case "message_end":
			for _, blk := range env.Message.Content {
				if blk.Type == "toolCall" {
					toolCall.ID = blk.ID
					toolCall.Name = blk.Name
					toolCall.Arguments = blk.Arguments
				}
			}
		case "message_start":
			if len(env.Message.Content) > 0 && env.Message.Content[0].Type == "text" {
				text = env.Message.Content[0].Text
			}
		case "tool_execution_start":
			sawStart = true
			startToolName = env.ToolName
		case "tool_execution_end":
			sawEnd = true
			endToolCallID = env.ToolCallID
			if len(env.Result.Content) > 0 {
				endText = env.Result.Content[0].Text
			}
		}
	}

	c.Eq("with a citation", text, "an Opaque text block must render its text")
	c.Eq("tu1", toolCall.ID, "an Opaque tool_use must render as a tool call")
	c.Eq("read", toolCall.Name, "an Opaque tool_use must keep its name")
	c.False(toolCall.Arguments["file"] != "/tmp/x", "an Opaque tool_use must keep its arguments; got %v", toolCall.Arguments)
	c.True(sawStart, "an Opaque tool_result must resolve its tool_use, so tool_execution_start is emitted")
	c.Eq("read", startToolName, "the tool name is recovered from the Opaque tool_use")
	c.True(sawEnd, "an Opaque tool_result must emit tool_execution_end")
	c.Eq("tu1", endToolCallID, "tool_execution_end toolCallId")
	c.Eq("the result", endText, "the result text must survive the verbatim block")
}

// TestDBToPiFramesMessages_EmptyTranscript covers the empty read: the daemon
// renders nothing but the two synthetic frames, never an error.
func TestDBToPiFramesMessages_EmptyTranscript(t *testing.T) {
	frames, origins := DBToPiFramesWithOrigins(nil)
	c := assert.NewAborting(t)
	c.Len(frames, 2, "an empty transcript renders agent_start and agent_end only")
	c.Len(origins, len(frames), "every frame needs exactly one origin")
	c.False(origins[0].FromRow, "agent_start comes from no row")
	c.False(origins[1].FromRow, "agent_end comes from no row")
}

// TestDBToPiFrames_CallToolShowsTheRealTool pins stored history's view of a
// tool an operator added after spawn: the frames agent_view, rafiki logs and
// rafiki tail render (DBToPiFramesMessages) name the tool a call_tool call
// named, in the assistant block, the tool_execution_start and the
// tool_execution_end, and carry that tool's arguments. The stored node is not
// rewritten, so the same call cannot have two names depending on where it is
// read.
func TestDBToPiFrames_CallToolShowsTheRealTool(t *testing.T) {
	c := assert.NewAborting(t)
	stored := msg.ToolUse{
		ID:    "toolu_01",
		Name:  calltool.Name,
		Input: json.RawMessage(`{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}}`),
	}
	nodes := []*conv.Node{
		transcriptNode(0, assistantMessage(stored)),
		transcriptNode(1, userMessage(
			msg.ToolResult{ToolUseID: "toolu_01", Content: []msg.Block{msg.Text{Text: "issue LIN-1"}}},
		)),
	}

	frames := DBToPiFramesMessages(nodes)
	// agent_start
	//   + message_start(assistant) + message_update + tool_execution_start
	//   + message_end + tool_execution_end + agent_end
	c.Require().Len(frames, 7, "frames = %d, want 7", len(frames))

	var block struct {
		Type    string `json:"type"`
		Message struct {
			Content []struct {
				Type      string         `json:"type"`
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"content"`
		} `json:"message"`
	}
	c.Require().NoError(json.Unmarshal(frames[1], &block), "frame 1 (message_start)")
	c.Require().Len(block.Message.Content, 1, "assistant content")
	c.Eq("toolCall", block.Message.Content[0].Type, "block type")
	c.Eq("mcp__linear__get_issue", block.Message.Content[0].Name, "the assistant block names the tool the call named")
	c.Eq("LIN-1", block.Message.Content[0].Arguments["id"], "arguments are that tool's")

	var start struct {
		Type     string `json:"type"`
		ToolName string `json:"toolName"`
	}
	c.Require().NoError(json.Unmarshal(frames[3], &start), "frame 3 (tool_execution_start)")
	c.Eq("tool_execution_start", start.Type, "frame 3 type")
	c.Eq("mcp__linear__get_issue", start.ToolName, "tool_execution_start names the tool the call named")

	var end struct {
		Type     string `json:"type"`
		ToolName string `json:"toolName"`
	}
	c.Require().NoError(json.Unmarshal(frames[5], &end), "frame 5 (tool_execution_end)")
	c.Eq("tool_execution_end", end.Type, "frame 5 type")
	c.Eq("mcp__linear__get_issue", end.ToolName, "tool_execution_end names the tool the call named")

	// The stored node keeps what the model wrote.
	c.Eq(calltool.Name, stored.Name, "the stored block is not rewritten")
	c.Eq(`{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}}`, string(stored.Input), "the stored input is not rewritten")

	// An ordinary call passes through untouched.
	plain := DBToPiFramesMessages([]*conv.Node{
		transcriptNode(0, assistantMessage(msg.ToolUse{ID: "toolu_02", Name: "bash", Input: json.RawMessage(`{"cmd":"ls"}`)})),
	})
	c.Require().Len(plain, 5, "frames = %d, want 5", len(plain))
	var plainBlock struct {
		Message struct {
			Content []struct {
				Name string `json:"name"`
			} `json:"content"`
		} `json:"message"`
	}
	c.Require().NoError(json.Unmarshal(plain[1], &plainBlock), "frame 1 (message_start)")
	c.Require().Len(plainBlock.Message.Content, 1, "assistant content")
	c.Eq("bash", plainBlock.Message.Content[0].Name, "an ordinary call keeps its name")
}

// TestDBToPiFrames_OpaqueCallToolShowsTheRealTool pins the same naming on the
// arm that reads a block kept verbatim: a stored Opaque call_tool names the
// tool it asked for in the assistant block and in both tool frames.
func TestDBToPiFrames_OpaqueCallToolShowsTheRealTool(t *testing.T) {
	c := assert.NewAborting(t)
	opaque := func(raw string) msg.Block {
		return msg.Opaque{Provider: msg.DialectAnthropic, Raw: json.RawMessage(raw)}
	}
	nodes := []*conv.Node{
		transcriptNode(0, assistantMessage(
			opaque(`{"type":"tool_use","id":"tu1","name":"call_tool","input":{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}},"caller":{"type":"direct"}}`),
		)),
		transcriptNode(1, userMessage(
			opaque(`{"type":"tool_result","tool_use_id":"tu1","content":[{"type":"text","text":"issue LIN-1","citations":[]}]}`),
		)),
	}

	frames := DBToPiFramesMessages(nodes)
	// agent_start
	//   + message_start(assistant) + message_update + tool_execution_start
	//   + message_end + tool_execution_end + agent_end
	c.Require().Len(frames, 7, "frames = %d, want 7", len(frames))

	var block struct {
		Message struct {
			Content []struct {
				Type      string         `json:"type"`
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"content"`
		} `json:"message"`
	}
	c.Require().NoError(json.Unmarshal(frames[1], &block), "frame 1 (message_start)")
	c.Require().Len(block.Message.Content, 1, "assistant content")
	c.Eq("toolCall", block.Message.Content[0].Type, "block type")
	c.Eq("mcp__linear__get_issue", block.Message.Content[0].Name, "an Opaque call_tool names the tool it called")
	c.Eq("LIN-1", block.Message.Content[0].Arguments["id"], "arguments are that tool's")

	var start struct {
		Type     string `json:"type"`
		ToolName string `json:"toolName"`
	}
	c.Require().NoError(json.Unmarshal(frames[3], &start), "frame 3 (tool_execution_start)")
	c.Eq("tool_execution_start", start.Type, "frame 3 type")
	c.Eq("mcp__linear__get_issue", start.ToolName, "tool_execution_start names the tool the call named")

	var endFrame struct {
		Type     string `json:"type"`
		ToolName string `json:"toolName"`
	}
	c.Require().NoError(json.Unmarshal(frames[5], &endFrame), "frame 5 (tool_execution_end)")
	c.Eq("tool_execution_end", endFrame.Type, "frame 5 type")
	c.Eq("mcp__linear__get_issue", endFrame.ToolName, "tool_execution_end names the tool the call named")
}
