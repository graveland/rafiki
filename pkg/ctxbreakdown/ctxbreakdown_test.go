// SPDX-License-Identifier: Apache-2.0

package ctxbreakdown_test

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/ctxbreakdown"
	"go.graveland.dev/rafiki/pkg/msg"
	msganthropic "go.graveland.dev/rafiki/pkg/msg/anthropic"
	"go.graveland.dev/rafiki/pkg/slashcmd"
)

func node(ord int, role msg.Role, blocks ...msg.Block) *conv.Node {
	return &conv.Node{Ref: conv.Ref{Ordinal: ord}, Msg: msg.Message{Role: role, Content: blocks}}
}

func textNode(ord int, role msg.Role, text string) *conv.Node {
	return node(ord, role, msg.Text{Text: text})
}

func reminderText(body string) string {
	return "<system-reminder>\n" + body + "\n</system-reminder>"
}

func reminderNode(ord int, origin conv.Origin, body string) *conv.Node {
	n := node(ord, msg.User, msg.Text{Text: reminderText(body)})
	n.Origin = origin
	return n
}

func findGroup(rep *ctxbreakdown.Report, section, kind, name string) *ctxbreakdown.Group {
	for i := range rep.Groups {
		g := &rep.Groups[i]
		if g.Section == section && g.Kind == kind && g.Name == name {
			return g
		}
	}
	return nil
}

func findItem(g *ctxbreakdown.Group, name string) *ctxbreakdown.Item {
	for i := range g.Items {
		if g.Items[i].Name == name {
			return &g.Items[i]
		}
	}
	return nil
}

func sumTokens(rep *ctxbreakdown.Report) int64 {
	var total int64
	for _, g := range rep.Groups {
		total += g.Tokens
	}
	return total
}

func compactLength(t *testing.T, raw string) int64 {
	t.Helper()
	c := assert.NewAborting(t)
	var buf bytes.Buffer
	c.NoError(json.Compact(&buf, []byte(raw)), "compact tool JSON")
	return int64(buf.Len())
}

func TestToolsGroupByServer(t *testing.T) {
	c := assert.NewAborting(t)

	toolCreate := `{"name": "mcp__linear__create_issue", "description": "Create an issue", "input_schema": {"type": "object"}}`
	toolNested := `{"name": "mcp__linear__nested__name", "description": "Nested"}`
	toolGitHub := `{"name": "mcp__github__open_pr", "description": "Open a pull request"}`
	toolBuiltin := `{"name": "read_file", "description": "Read a file"}`
	envelope := []byte(`{"tools": [` + toolCreate + `,` + toolNested + `,` + toolGitHub + `,` + toolBuiltin + `]}`)

	rep, err := ctxbreakdown.Measure(envelope, nil, 0)
	c.NoError(err, "Measure")

	linear := findGroup(rep, "overhead", "tools", "linear")
	c.NotNil(linear, "linear group")
	c.Eq(2, linear.Count, "linear tool count")
	c.Eq(compactLength(t, toolCreate)+compactLength(t, toolNested), linear.Bytes, "linear group bytes")
	c.Eq(2, len(linear.Items), "linear items")
	create := findItem(linear, "create_issue")
	c.NotNil(create, "create_issue item")
	c.Eq(compactLength(t, toolCreate), create.Bytes, "create_issue bytes")
	nested := findItem(linear, "nested__name")
	c.NotNil(nested, "a tool name containing __ keeps it in the item name")
	c.Eq(compactLength(t, toolNested), nested.Bytes, "nested tool bytes")

	github := findGroup(rep, "overhead", "tools", "github")
	c.NotNil(github, "github group")
	c.Eq(1, github.Count, "github tool count")
	c.NotNil(findItem(github, "open_pr"), "open_pr item")

	builtin := findGroup(rep, "overhead", "tools", "built-in")
	c.NotNil(builtin, "built-in group")
	c.Eq(1, builtin.Count, "built-in tool count")
	c.NotNil(findItem(builtin, "read_file"), "read_file item")
}

func TestFundiEnvelope(t *testing.T) {
	c := assert.NewAborting(t)

	toolBash := `{"Name":"bash","Description":"Run a command","InputSchema":{"type":"object","properties":{"cmd":{"type":"string"}}}}`
	toolRead := `{"Name":"read","Description":"Read a file","InputSchema":{"type":"object"}}`
	envelope := []byte(`{"system":["You are a helper.","Follow the rules."],"tools":[` + toolBash + `,` + toolRead + `]}`)

	rep, err := ctxbreakdown.Measure(envelope, nil, 0)
	c.NoError(err, "Measure")

	builtin := findGroup(rep, "overhead", "tools", "built-in")
	c.NotNil(builtin, "built-in tools group")
	c.Eq(2, builtin.Count, "tool count")
	c.Eq(compactLength(t, toolBash)+compactLength(t, toolRead), builtin.Bytes, "tool bytes")
	c.NotNil(findItem(builtin, "bash"), "Name key gives the tool name")
	c.NotNil(findItem(builtin, "read"), "Name key gives the second tool name")

	system := findGroup(rep, "overhead", "system", "")
	c.NotNil(system, "system group")
	c.Eq(2, system.Count, "string-array system block count")
	c.Eq(int64(len("You are a helper.")+len("Follow the rules.")), system.Bytes, "system bytes")
}

func TestInjectedKinds(t *testing.T) {
	c := assert.NewAborting(t)

	skillsBody := "The following skills are available for use with the Skill tool:\n\n" +
		"- skill-one: Do one thing.\n  More detail.\n" +
		"- pg:postgres: Use postgres.\n" +
		"- last-skill\n"
	instructionsBody := "Codebase and user instructions are shown below. Be sure to refer to them.\n\n" +
		"Contents of /repo/CLAUDE.md (project instructions, checked into the codebase):\n" +
		"Rule one.\n" +
		"Contents of /repo/docs/rules.md (user's private instructions):\n" +
		"Rule two.\n"
	agentTypesBody := "Available agent types for the Agent tool:\n- explore: read only\n"
	mcpInstructionsBody := "# MCP Server Instructions\nUse the server.\n"
	hooksBody := "SessionStart hook additional context:\nSome context.\n"
	otherBody := "Something else entirely.\n"

	blocks := []msg.Block{
		msg.Text{Text: reminderText(skillsBody)},
		msg.Text{Text: reminderText(instructionsBody)},
		msg.Text{Text: reminderText(agentTypesBody)},
		msg.Text{Text: reminderText(mcpInstructionsBody)},
		msg.Text{Text: reminderText(hooksBody)},
		msg.Text{Text: reminderText(otherBody)},
	}
	path := []*conv.Node{{
		Ref:    conv.Ref{Ordinal: 0},
		Msg:    msg.Message{Role: msg.User, Content: blocks},
		Origin: conv.OriginClaudeCode,
	}}

	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")
	c.Eq(6, len(rep.Groups), "one group per injected kind")

	skills := findGroup(rep, "overhead", "skills", "")
	c.NotNil(skills, "skills group")
	c.Eq(int64(len(blocks[0].(msg.Text).Text)), skills.Bytes, "skills bytes include the wrapper")
	c.Eq(3, skills.Count, "skill count")
	c.Eq(3, len(skills.Items), "skill item count")
	skillOne := findItem(skills, "skill-one")
	c.NotNil(skillOne, "skill-one item")
	pg := findItem(skills, "pg:postgres")
	c.NotNil(pg, "a skill with a colon in its name is one item")
	last := findItem(skills, "last-skill")
	c.NotNil(last, "last-skill item")
	pgAt := int64(strings.Index(skillsBody, "- pg:postgres"))
	c.Eq(pgAt-int64(strings.Index(skillsBody, "- skill-one")), skillOne.Bytes, "skill-one span")
	c.Eq(int64(len(skillsBody)-strings.Index(skillsBody, "- last-skill")), last.Bytes, "last-skill span")

	instructions := findGroup(rep, "overhead", "instructions", "")
	c.NotNil(instructions, "instructions group")
	c.Eq(int64(len(blocks[1].(msg.Text).Text)), instructions.Bytes, "instructions bytes include the wrapper")
	c.Eq(2, instructions.Count, "instruction file count")
	claudeMD := findItem(instructions, "/repo/CLAUDE.md")
	c.NotNil(claudeMD, "CLAUDE.md item")
	rules := findItem(instructions, "/repo/docs/rules.md")
	c.NotNil(rules, "rules.md item")
	secondAt := int64(strings.Index(instructionsBody, "Contents of /repo/docs/rules.md"))
	firstAt := int64(strings.Index(instructionsBody, "Contents of /repo/CLAUDE.md"))
	c.Eq(secondAt-firstAt, claudeMD.Bytes, "first instruction span")
	c.Eq(int64(len(instructionsBody))-secondAt, rules.Bytes, "last instruction span")

	for i, kind := range []string{"agent-types", "mcp-instructions", "hooks", "other"} {
		g := findGroup(rep, "overhead", kind, "")
		c.NotNil(g, "%s group", kind)
		c.Eq(int64(len(blocks[2+i].(msg.Text).Text)), g.Bytes, "%s bytes include the wrapper", kind)
	}
}

func TestLaterReminderIsConversation(t *testing.T) {
	c := assert.NewAborting(t)

	early := reminderNode(0, conv.OriginClaudeCode, "Available agent types for the Agent tool:\n- explore: read only\n")
	assistant := textNode(1, msg.Assistant, "a reply")
	lateBody := "The following skills are available for use with the Skill tool:\n\n- late: Do it.\n"
	late := reminderNode(2, conv.OriginClaudeCode, lateBody)

	rep, err := ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{early, assistant, late}, 0)
	c.NoError(err, "Measure")

	c.NotNil(findGroup(rep, "overhead", "agent-types", ""), "early reminder is overhead")
	c.Nil(findGroup(rep, "overhead", "skills", ""), "a reminder after an assistant node is not overhead")

	notices := findGroup(rep, "conversation", "notices", "")
	c.NotNil(notices, "late reminder is a conversation notice")
	c.Eq(1, notices.Count, "notice count")
	c.Eq(int64(len(reminderText(lateBody))), notices.Bytes, "notice bytes")
}

func TestTokensAddUp(t *testing.T) {
	const promptTokens int64 = 10007
	envelope := []byte(`{"system":"system prompt text","tools":[{"name":"bash","description":"Run a command"}]}`)

	pathWith := func(withImages bool) []*conv.Node {
		userBlocks := []msg.Block{msg.Text{Text: strings.Repeat("user ", 20)}}
		resultBlocks := []msg.Block{msg.Text{Text: strings.Repeat("out ", 25)}}
		if withImages {
			userBlocks = append(userBlocks, msg.Image{MediaType: "image/png", Data: []byte("AAAA")})
			resultBlocks = append(resultBlocks, msg.Image{MediaType: "image/png", Data: []byte("BBBB")})
		}
		return []*conv.Node{
			node(0, msg.User, userBlocks...),
			node(1, msg.Assistant,
				msg.Text{Text: strings.Repeat("reply ", 15)},
				msg.Thinking{Text: strings.Repeat("think ", 10)},
				msg.ToolUse{ID: "t1", Name: "bash", Input: json.RawMessage(`{"cmd":"ls"}`)},
			),
			node(2, msg.User, msg.ToolResult{ToolUseID: "t1", Content: resultBlocks}),
		}
	}

	for _, tc := range []struct {
		name  string
		path  []*conv.Node
		image bool
	}{
		{name: "with images", path: pathWith(true), image: true},
		{name: "without images", path: pathWith(false), image: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			rep, err := ctxbreakdown.Measure(envelope, tc.path, promptTokens)
			c.NoError(err, "Measure")
			c.True(findGroup(rep, "conversation", "images", "") != nil == tc.image, "images group presence")
			c.Eq(promptTokens, sumTokens(rep), "group tokens add up to the reported prompt")
		})
	}

	t.Run("images only", func(t *testing.T) {
		c := assert.NewAborting(t)
		path := []*conv.Node{node(0, msg.User, msg.Image{MediaType: "image/png", Data: []byte("AAAA")})}
		rep, err := ctxbreakdown.Measure([]byte(`{}`), path, promptTokens)
		c.NoError(err, "Measure")
		images := findGroup(rep, "conversation", "images", "")
		c.NotNil(images, "images group")
		c.Eq(promptTokens, images.Tokens, "with no other bytes images get everything")
		c.Eq(promptTokens, sumTokens(rep), "group tokens add up to the reported prompt")
	})
}

func TestUnknownPromptUsesBytes(t *testing.T) {
	c := assert.NewAborting(t)

	path := []*conv.Node{
		node(0, msg.User, msg.Text{Text: strings.Repeat("x", 40)}, msg.Image{MediaType: "image/png", Data: []byte("AA")}),
		node(1, msg.Assistant, msg.Text{Text: strings.Repeat("y", 8)}),
	}
	rep, err := ctxbreakdown.Measure([]byte(`{"system":"abcd"}`), path, 0)
	c.NoError(err, "Measure")
	c.Eq(int64(0), rep.PromptTokens, "prompt tokens stay 0")

	user := findGroup(rep, "conversation", "user", "")
	c.NotNil(user, "user group")
	c.Eq(int64(10), user.Tokens, "user tokens are bytes/4")

	agent := findGroup(rep, "conversation", "agent", "")
	c.NotNil(agent, "agent group")
	c.Eq(int64(2), agent.Tokens, "agent tokens are bytes/4")

	system := findGroup(rep, "overhead", "system", "")
	c.NotNil(system, "system group")
	c.Eq(int64(1), system.Tokens, "system tokens are bytes/4")

	images := findGroup(rep, "conversation", "images", "")
	c.NotNil(images, "images group")
	c.Eq(int64(1600), images.Tokens, "an image is 1600 tokens")
}

func TestToolResultsNamedByCall(t *testing.T) {
	c := assert.NewAborting(t)

	path := []*conv.Node{
		node(0, msg.Assistant,
			msg.ToolUse{ID: "t1", Name: "read_file", Input: json.RawMessage(`{"path":"a"}`)},
			msg.ToolUse{ID: "t2", Name: "mcp__srv__browse", Input: json.RawMessage(`{}`)},
		),
		node(1, msg.User,
			msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: "file body"}}},
			msg.ToolResult{ToolUseID: "t3", Content: []msg.Block{msg.Text{Text: "orphan body"}}},
			msg.ToolResult{ToolUseID: "t2", Content: []msg.Block{msg.Image{MediaType: "image/png", Data: []byte("AA")}}},
		),
	}

	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")

	results := findGroup(rep, "conversation", "tool-results", "")
	c.NotNil(results, "tool-results group")
	c.Eq(3, results.Count, "result count")
	read := findItem(results, "read_file")
	c.NotNil(read, "result named by its call")
	c.Eq(1, read.Count, "read_file result count")
	c.Eq(int64(len("file body")), read.Bytes, "read_file result bytes")
	unknown := findItem(results, "unknown")
	c.NotNil(unknown, "result with no earlier call is unknown")
	c.Eq(int64(len("orphan body")), unknown.Bytes, "unknown result bytes")
	browse := findItem(results, "mcp__srv__browse")
	c.NotNil(browse, "result named by its mcp call")
	c.Eq(int64(0), browse.Bytes, "a result holding only an image has no text bytes")

	images := findGroup(rep, "conversation", "images", "")
	c.NotNil(images, "images group")
	c.Eq(1, images.Count, "an image inside a result counts in images")
	c.Eq(int64(0), images.Bytes, "images are counted not sized")

	labels := map[string]bool{}
	for _, l := range rep.Largest {
		labels[l.Label] = true
	}
	c.True(labels["read_file"], "Largest labels a call by its tool name")
	c.True(labels["unknown"], "Largest labels an unmatched result unknown")
}

func TestClearBoundaryNotCounted(t *testing.T) {
	c := assert.NewAborting(t)

	boundary := &conv.Node{
		Ref: conv.Ref{Ordinal: 0, Kind: conv.KindClear},
		Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: slashcmd.ClearBoundaryText}}},
	}
	c.True(conv.IsClearBoundary(boundary), "fixture is a clear boundary")

	rep, err := ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{boundary}, 0)
	c.NoError(err, "Measure boundary")
	c.Eq(0, len(rep.Groups), "boundary contributes no group")
	c.Eq(0, len(rep.Largest), "boundary contributes no largest item")

	rep, err = ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{boundary, textNode(1, msg.User, "kept")}, 0)
	c.NoError(err, "Measure boundary and message")
	user := findGroup(rep, "conversation", "user", "")
	c.NotNil(user, "user group")
	c.Eq(int64(len("kept")), user.Bytes, "boundary text is not counted")
	c.Eq(1, user.Count, "only the kept message is counted")
	for _, l := range rep.Largest {
		c.NotEq(0, l.Ordinal, "boundary never reaches Largest")
	}
}

func TestNoContentInReport(t *testing.T) {
	c := assert.NewAborting(t)

	const secret = "sentinelsecret"
	envelope := []byte(`{"system":"` + secret + ` system text","tools":[{"name":"bash","description":"` + secret + ` description"}]}`)
	path := []*conv.Node{
		node(0, msg.User, msg.Text{Text: secret + " user"}),
		node(1, msg.Assistant,
			msg.Thinking{Text: secret + " think"},
			msg.ToolUse{ID: "t1", Name: "bash", Input: json.RawMessage(`{"cmd":"` + secret + `"}`)},
		),
		node(2, msg.User, msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{msg.Text{Text: secret + " result"}}}),
		node(3, msg.User, msg.Opaque{Provider: msg.DialectAnthropic, Raw: json.RawMessage(`{"x":"` + secret + `"}`)}),
	}

	rep, err := ctxbreakdown.Measure(envelope, path, 1000)
	c.NoError(err, "Measure")
	c.NotEmpty(rep.Groups, "report has groups")

	out, err := json.Marshal(rep)
	c.NoError(err, "marshal report")
	c.NotStrContains(string(out), secret, "report JSON must not carry content")
}

func TestBadEnvelope(t *testing.T) {
	for _, env := range []string{"[]", `"not an object"`, "null", "", "123", "true", `{"a":}`} {
		rep, err := ctxbreakdown.Measure([]byte(env), nil, 0)
		c := assert.NewCollecting(t)
		c.Error(err, "Measure(%q) must fail", env)
		c.Nil(rep, "Measure(%q) returns no report", env)
	}

	c := assert.NewAborting(t)
	rep, err := ctxbreakdown.Measure([]byte(`{}`), nil, 0)
	c.NoError(err, "an empty object envelope is valid")
	c.NotNil(rep, "report")
}

func TestRealClaudeRequest(t *testing.T) {
	c := assert.NewAborting(t)

	raw, err := os.ReadFile("../../testdata/claude-capture/000001-request.http")
	c.NoError(err, "read the recorded request")
	_, body, ok := strings.Cut(string(raw), "\r\n\r\n")
	c.True(ok, "the capture has a header block and a body")

	req, err := anthropicreq.Parse([]byte(body))
	c.NoError(err, "parse the request")
	envelope, _, err := req.EnvelopeAndBreakpoints()
	c.NoError(err, "split the envelope")

	msgs, err := req.Messages()
	c.NoError(err, "read messages")
	c.Greater(0, len(msgs), "the capture has messages")

	nodes := make([]*conv.Node, 0, len(msgs))
	for i, m := range msgs {
		decoded, derr := msganthropic.Decode(m.Role, m.Content)
		c.NoError(derr, "decode message %d", i)
		nodes = append(nodes, &conv.Node{
			Ref:    conv.Ref{Ordinal: i},
			Msg:    decoded,
			Origin: conv.OriginClaudeCode,
		})
	}

	const promptTokens int64 = 104729
	rep, err := ctxbreakdown.Measure(envelope, nodes, promptTokens)
	c.NoError(err, "Measure")

	tools := findGroup(rep, "overhead", "tools", "built-in")
	c.NotNil(tools, "capture declares built-in tools")
	c.Greater(0, tools.Count, "tool count")

	system := findGroup(rep, "overhead", "system", "")
	c.NotNil(system, "capture carries a system prompt")
	c.Greater(0, system.Count, "system block count")

	c.Eq(promptTokens, sumTokens(rep), "group tokens add up to the reported prompt")
}
