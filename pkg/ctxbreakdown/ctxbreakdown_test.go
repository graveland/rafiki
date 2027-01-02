// SPDX-License-Identifier: Apache-2.0

package ctxbreakdown_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/ctxbreakdown"
	"go.graveland.dev/rafiki/pkg/inject"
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
			images := findGroup(rep, "conversation", "images", "")
			if tc.image {
				c.NotNil(images, "images group")
				c.Eq(2, images.Count, "image count")
				c.Eq(int64(3200), images.Tokens, "two uncapped images keep 1600 tokens each")
			} else {
				c.Nil(images, "no images group without images")
			}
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

	toolA := `{"name":"alpha","description":"` + strings.Repeat("x", 20) + `"}`
	toolB := `{"name":"beta","description":"y"}`
	alphaBytes := compactLength(t, toolA)
	betaBytes := compactLength(t, toolB)
	toolTotal := alphaBytes + betaBytes
	envelope := []byte(`{"system":"abcd","tools":[` + toolA + `,` + toolB + `]}`)

	path := []*conv.Node{
		node(0, msg.User,
			msg.Text{Text: strings.Repeat("x", 40)},
			msg.Image{MediaType: "image/png", Data: []byte("AA")},
			msg.Image{MediaType: "image/png", Data: []byte("AA")},
		),
		node(1, msg.Assistant, msg.Text{Text: strings.Repeat("y", 8)}),
	}
	rep, err := ctxbreakdown.Measure(envelope, path, 0)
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
	c.Eq(2, images.Count, "image count")
	c.Eq(int64(0), images.Bytes, "images are count-only")
	c.Eq(int64(3200), images.Tokens, "each image is 1600 tokens")

	builtin := findGroup(rep, "overhead", "tools", "built-in")
	c.NotNil(builtin, "tools group")
	c.Eq(toolTotal, builtin.Bytes, "tool group bytes")
	c.Eq(toolTotal/4, builtin.Tokens, "tool group tokens are bytes/4")
	alpha := findItem(builtin, "alpha")
	c.NotNil(alpha, "alpha item")
	c.Eq(alphaBytes, alpha.Bytes, "alpha bytes")
	c.Eq((toolTotal/4)*alphaBytes/toolTotal, alpha.Tokens, "alpha item tokens are its floor share of the group")
	beta := findItem(builtin, "beta")
	c.NotNil(beta, "beta item")
	c.Eq(betaBytes, beta.Bytes, "beta bytes")
	c.Eq((toolTotal/4)*betaBytes/toolTotal, beta.Tokens, "beta item tokens are its floor share of the group")

	c.Eq(int64(4)+toolTotal, rep.OverheadBytes, "overhead bytes sum the overhead groups")
	c.Eq(int64(1)+builtin.Tokens, rep.OverheadTokens, "overhead tokens sum the overhead groups")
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

func TestToolResultNestedOpaqueIsReported(t *testing.T) {
	c := assert.NewAborting(t)

	document := json.RawMessage(`{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"QUJD"}}`)
	toolRef := json.RawMessage(`{"type":"tool_reference","tool_name":"search"}`)
	path := []*conv.Node{
		node(0, msg.Assistant,
			msg.ToolUse{ID: "t1", Name: "read_file", Input: json.RawMessage(`{"path":"a"}`)},
			msg.ToolUse{ID: "t2", Name: "search", Input: json.RawMessage(`{"q":"x"}`)},
		),
		node(1, msg.User,
			msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{
				msg.Text{Text: "file body"},
				msg.Opaque{Provider: msg.DialectAnthropic, Raw: document},
			}},
			msg.ToolResult{ToolUseID: "t2", Content: []msg.Block{
				msg.Opaque{Provider: msg.DialectAnthropic, Raw: toolRef},
			}},
		),
	}

	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")

	results := findGroup(rep, "conversation", "tool-results", "")
	c.NotNil(results, "tool-results group")
	c.Eq(2, results.Count, "result count")
	read := findItem(results, "read_file")
	c.NotNil(read, "read_file item")
	wantRead := int64(len("file body") + len(document))
	c.Eq(wantRead, read.Bytes, "nested opaque bytes are included in the result size")
	search := findItem(results, "search")
	c.NotNil(search, "a nested opaque-only result is reported, not dropped")
	c.Eq(int64(len(toolRef)), search.Bytes, "opaque-only result bytes are its Raw length")
	wantTotal := wantRead + int64(len(toolRef))
	c.Eq(wantTotal, results.Bytes, "group bytes include every nested opaque block")
	c.Eq(wantTotal/4, results.Tokens, "group tokens reflect the nested opaque size")
	c.True(search.Tokens > 0, "opaque-only result has tokens")

	other := findGroup(rep, "conversation", "other", "")
	c.Nil(other, "a nested opaque block stays in tool-results, not other")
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
		node(2, msg.User, msg.ToolResult{ToolUseID: "t1", Content: []msg.Block{
			msg.Text{Text: secret + " result"},
			msg.Opaque{Provider: msg.DialectAnthropic, Raw: json.RawMessage(`{"x":"` + secret + `"}`)},
		}}),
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

func TestImageTokenCapAndRemainder(t *testing.T) {
	c := assert.NewAborting(t)

	const promptTokens int64 = 10007
	envelope := []byte(`{"system":"0123456789abcdef"}`)
	path := []*conv.Node{
		node(0, msg.User,
			msg.Text{Text: strings.Repeat("u", 100)},
			msg.Image{MediaType: "image/png", Data: []byte("A")},
			msg.Image{MediaType: "image/png", Data: []byte("A")},
			msg.Image{MediaType: "image/png", Data: []byte("A")},
			msg.Image{MediaType: "image/png", Data: []byte("A")},
		),
		node(1, msg.Assistant, msg.Text{Text: strings.Repeat("a", 300)}),
	}
	rep, err := ctxbreakdown.Measure(envelope, path, promptTokens)
	c.NoError(err, "Measure")

	images := findGroup(rep, "conversation", "images", "")
	c.NotNil(images, "images group")
	c.Eq(4, images.Count, "image count")
	c.Eq(int64(0), images.Bytes, "images are count-only")
	c.Eq(int64(5003), images.Tokens, "images are capped at promptTokens/2")

	system := findGroup(rep, "overhead", "system", "")
	c.NotNil(system, "system group")
	c.Eq(int64(16), system.Bytes, "system bytes")
	c.Eq(int64(192), system.Tokens, "system share by bytes")

	user := findGroup(rep, "conversation", "user", "")
	c.NotNil(user, "user group")
	c.Eq(int64(100), user.Bytes, "user bytes")
	c.Eq(int64(1202), user.Tokens, "user share by bytes")

	agent := findGroup(rep, "conversation", "agent", "")
	c.NotNil(agent, "agent group")
	c.Eq(int64(300), agent.Bytes, "agent bytes")
	c.Eq(int64(3610), agent.Tokens, "largest group gets the floor remainder")

	c.Eq(int64(5004), system.Tokens+user.Tokens+agent.Tokens, "non-image tokens are promptTokens minus the image cap")
	c.Eq(promptTokens, sumTokens(rep), "group tokens add up to the prompt")
}

func TestItemTokens(t *testing.T) {
	c := assert.NewAborting(t)

	const promptTokens int64 = 10007
	toolA := `{"name":"alpha","description":"` + strings.Repeat("x", 40) + `"}`
	toolB := `{"name":"beta","description":"` + strings.Repeat("y", 10) + `"}`
	alphaBytes := compactLength(t, toolA)
	betaBytes := compactLength(t, toolB)
	total := alphaBytes + betaBytes
	envelope := []byte(`{"tools":[` + toolA + `,` + toolB + `]}`)

	rep, err := ctxbreakdown.Measure(envelope, nil, promptTokens)
	c.NoError(err, "Measure")

	builtin := findGroup(rep, "overhead", "tools", "built-in")
	c.NotNil(builtin, "built-in group")
	c.Eq(promptTokens, builtin.Tokens, "the only group holds the whole prompt")
	c.Eq(2, len(builtin.Items), "item count")

	alpha := findItem(builtin, "alpha")
	c.NotNil(alpha, "alpha item")
	c.Eq(alphaBytes, alpha.Bytes, "alpha bytes")
	c.Eq(promptTokens*alphaBytes/total, alpha.Tokens, "alpha tokens are its floor share of the group")

	beta := findItem(builtin, "beta")
	c.NotNil(beta, "beta item")
	c.Eq(betaBytes, beta.Bytes, "beta bytes")
	c.Eq(promptTokens*betaBytes/total, beta.Tokens, "beta tokens are its floor share of the group")

	c.True(alphaBytes > betaBytes, "fixture: alpha is the larger item")
	c.Eq("alpha", builtin.Items[0].Name, "items sort by bytes descending")
	c.LessOrEqual(builtin.Tokens, alpha.Tokens+beta.Tokens, "item tokens never exceed their group")
}

func TestLargestCapAndTokens(t *testing.T) {
	c := assert.NewAborting(t)

	path := make([]*conv.Node, 0, 13)
	for ord := 0; ord < 12; ord++ {
		role := msg.User
		if ord%2 == 1 {
			role = msg.Assistant
		}
		path = append(path, node(ord, role, msg.Text{Text: strings.Repeat("x", (ord+1)*10)}))
	}
	input := json.RawMessage(`{"p":"` + strings.Repeat("y", 200) + `"}`)
	toolBytes := int64(len("read_file") + len(input))
	c.Eq(int64(217), toolBytes, "fixture: tool bytes")
	path = append(path, node(12, msg.Assistant, msg.ToolUse{ID: "t1", Name: "read_file", Input: input}))

	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")

	want := []ctxbreakdown.Largest{
		{Ordinal: 12, Label: "read_file", Bytes: 217, Tokens: 54},
		{Ordinal: 11, Label: "agent", Bytes: 120, Tokens: 30},
		{Ordinal: 10, Label: "user", Bytes: 110, Tokens: 27},
		{Ordinal: 9, Label: "agent", Bytes: 100, Tokens: 25},
		{Ordinal: 8, Label: "user", Bytes: 90, Tokens: 22},
		{Ordinal: 7, Label: "agent", Bytes: 80, Tokens: 20},
		{Ordinal: 6, Label: "user", Bytes: 70, Tokens: 17},
		{Ordinal: 5, Label: "agent", Bytes: 60, Tokens: 15},
		{Ordinal: 4, Label: "user", Bytes: 50, Tokens: 12},
		{Ordinal: 3, Label: "agent", Bytes: 40, Tokens: 10},
	}
	c.EqDeep(want, rep.Largest, "Largest holds the 10 largest blocks in order with ordinal, label, bytes and tokens")
}

func TestSortOrders(t *testing.T) {
	t.Run("groups", func(t *testing.T) {
		c := assert.NewAborting(t)

		pad := strings.Repeat("d", 20)
		toolA := `{"name":"mcp__a__x","description":"` + pad + `"}`
		toolB := `{"name":"mcp__b__x","description":"` + pad + `"}`
		size := compactLength(t, toolA)
		c.Eq(size, compactLength(t, toolB), "fixture: equal tool sizes")
		envelope := []byte(`{"system":"` + strings.Repeat("s", int(size)) + `","tools":[` + toolA + `,` + toolB + `]}`)

		path := []*conv.Node{
			node(0, msg.User, msg.Text{Text: strings.Repeat("u", int(4*size))}),
			node(1, msg.Assistant, msg.Thinking{Text: strings.Repeat("t", int(2*size))}),
			node(2, msg.System, msg.Text{Text: strings.Repeat("n", int(2*size))}),
		}
		rep, err := ctxbreakdown.Measure(envelope, path, 0)
		c.NoError(err, "Measure")

		got := make([]string, 0, len(rep.Groups))
		for _, g := range rep.Groups {
			got = append(got, g.Section+"/"+g.Kind+"/"+g.Name)
		}
		want := []string{
			"overhead/system/",
			"overhead/tools/a",
			"overhead/tools/b",
			"conversation/user/",
			"conversation/notices/",
			"conversation/thinking/",
		}
		c.EqDeep(want, got, "groups sort by section, tokens desc, kind, name")
	})

	t.Run("items", func(t *testing.T) {
		c := assert.NewAborting(t)

		toolLong := `{"name":"zzz","description":"` + strings.Repeat("x", 50) + `"}`
		toolA := `{"name":"aaa","description":"y"}`
		toolB := `{"name":"bbb","description":"y"}`
		envelope := []byte(`{"tools":[` + toolLong + `,` + toolA + `,` + toolB + `]}`)

		rep, err := ctxbreakdown.Measure(envelope, nil, 0)
		c.NoError(err, "Measure")

		builtin := findGroup(rep, "overhead", "tools", "built-in")
		c.NotNil(builtin, "built-in group")
		got := make([]string, 0, len(builtin.Items))
		for _, it := range builtin.Items {
			got = append(got, it.Name)
		}
		c.EqDeep([]string{"zzz", "aaa", "bbb"}, got, "items sort by bytes descending then name")
		c.True(builtin.Items[0].Bytes > builtin.Items[1].Bytes, "longer tool first")
		c.Eq(builtin.Items[1].Bytes, builtin.Items[2].Bytes, "equal-sized tools fall back to name")
	})
}

func TestLoadingThreshold(t *testing.T) {
	for _, tc := range []struct {
		assistants int
		loading    bool
	}{
		{assistants: 0, loading: true},
		{assistants: 1, loading: true},
		{assistants: 2, loading: true},
		{assistants: 3, loading: false},
		{assistants: 4, loading: false},
	} {
		t.Run(fmt.Sprintf("%d assistants", tc.assistants), func(t *testing.T) {
			c := assert.NewAborting(t)
			path := []*conv.Node{textNode(0, msg.User, "prompt")}
			ord := 1
			for i := 0; i < tc.assistants; i++ {
				path = append(path, textNode(ord, msg.Assistant, "reply"))
				ord++
				path = append(path, textNode(ord, msg.User, "next"))
				ord++
			}
			rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
			c.NoError(err, "Measure")
			c.Eq(tc.loading, rep.Loading, "Loading with %d assistant nodes", tc.assistants)
		})
	}
}

func TestSummaryGroup(t *testing.T) {
	const summaryText = "This session is being continued from a previous conversation that ran out of context."
	const instructionsBody = "Codebase and user instructions are shown below.\n\nContents of /repo/CLAUDE.md (project instructions, checked into the codebase):\nRule.\n"

	t.Run("injected compaction summary", func(t *testing.T) {
		c := assert.NewAborting(t)
		n := &conv.Node{
			Ref:    conv.Ref{Ordinal: 0},
			Msg:    msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: summaryText}}},
			Origin: conv.OriginClaudeCode,
		}
		rep, err := ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{n}, 0)
		c.NoError(err, "Measure")

		summary := findGroup(rep, "conversation", "summary", "")
		c.NotNil(summary, "summary group")
		c.Eq(1, summary.Count, "summary count")
		c.Eq(int64(len(summaryText)), summary.Bytes, "summary bytes")
		c.Nil(findGroup(rep, "conversation", "user", ""), "the summary is not user text")
		c.Eq(1, len(rep.Largest), "summary block reaches Largest")
		c.Eq("summary", rep.Largest[0].Label, "summary Largest label")
	})

	t.Run("compaction node reminder and summary", func(t *testing.T) {
		c := assert.NewAborting(t)
		reminder := reminderText(instructionsBody)
		n := &conv.Node{
			Ref: conv.Ref{Ordinal: 0, Kind: conv.KindCompactionSummary},
			Msg: msg.Message{Role: msg.User, Content: []msg.Block{
				msg.Text{Text: reminder},
				msg.Text{Text: summaryText},
			}},
			Origin: conv.OriginClaudeCode,
		}
		rep, err := ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{n}, 0)
		c.NoError(err, "Measure")

		instructions := findGroup(rep, "overhead", "instructions", "")
		c.NotNil(instructions, "a reminder in a compaction node still lands in overhead")
		c.NotNil(findItem(instructions, "/repo/CLAUDE.md"), "instruction file item")
		c.Eq(int64(len(reminder)), instructions.Bytes, "reminder bytes")

		summary := findGroup(rep, "conversation", "summary", "")
		c.NotNil(summary, "summary group")
		c.Eq(1, summary.Count, "summary count")
		c.Eq(int64(len(summaryText)), summary.Bytes, "summary bytes")
		c.Nil(findGroup(rep, "conversation", "user", ""), "nothing in the node is user text")
	})

	t.Run("plain compaction node text", func(t *testing.T) {
		c := assert.NewAborting(t)
		const text = "SUMMARY-PLAIN"
		n := &conv.Node{
			Ref: conv.Ref{Ordinal: 0, Kind: conv.KindCompactionSummary},
			Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: text}}},
		}
		rep, err := ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{n}, 0)
		c.NoError(err, "Measure")

		summary := findGroup(rep, "conversation", "summary", "")
		c.NotNil(summary, "node kind makes the text a summary")
		c.Eq(int64(len(text)), summary.Bytes, "summary bytes")
		c.Nil(findGroup(rep, "conversation", "user", ""), "the node kind wins over user")
	})
}

func TestSystemNoticeThinkingToolCallsAndOpaque(t *testing.T) {
	c := assert.NewAborting(t)

	input := json.RawMessage(`{"path":"x"}`)
	raw := json.RawMessage(`{"type":"redacted_thinking"}`)
	path := []*conv.Node{
		node(0, msg.System, msg.Text{Text: "system note"}),
		node(1, msg.Assistant,
			msg.Thinking{Text: "ponder"},
			msg.ToolUse{ID: "t1", Name: "read_file", Input: input},
			msg.Opaque{Provider: msg.DialectAnthropic, Raw: raw},
		),
	}
	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")

	notices := findGroup(rep, "conversation", "notices", "")
	c.NotNil(notices, "system-role node is a notice")
	c.Eq(1, notices.Count, "notice count")
	c.Eq(int64(len("system note")), notices.Bytes, "notice bytes")

	thinking := findGroup(rep, "conversation", "thinking", "")
	c.NotNil(thinking, "thinking group")
	c.Eq(1, thinking.Count, "thinking count")
	c.Eq(int64(len("ponder")), thinking.Bytes, "thinking bytes")

	calls := findGroup(rep, "conversation", "tool-calls", "")
	c.NotNil(calls, "tool-calls group")
	c.Eq(1, calls.Count, "call count")
	c.Eq(int64(len("read_file")+len(input)), calls.Bytes, "tool call bytes are name plus input")
	read := findItem(calls, "read_file")
	c.NotNil(read, "tool item")
	c.Eq(int64(len("read_file")+len(input)), read.Bytes, "tool item bytes")

	other := findGroup(rep, "conversation", "other", "")
	c.NotNil(other, "other group")
	c.Eq(1, other.Count, "opaque count")
	c.Eq(int64(len(raw)), other.Bytes, "opaque bytes are Raw length")
}

func TestSystemObjectArrayBytes(t *testing.T) {
	c := assert.NewAborting(t)

	envelope := []byte(`{"system":[{"type":"text","text":"alpha"},{"type":"text","text":"beta beta"}]}`)
	rep, err := ctxbreakdown.Measure(envelope, nil, 0)
	c.NoError(err, "Measure")

	system := findGroup(rep, "overhead", "system", "")
	c.NotNil(system, "system group")
	c.Eq(2, system.Count, "object array block count")
	c.Eq(int64(len("alpha")+len("beta beta")), system.Bytes, "object array text bytes")
}

func TestEmptyGroupsOmitted(t *testing.T) {
	t.Run("zero system string", func(t *testing.T) {
		c := assert.NewAborting(t)
		for _, env := range []string{`{"system":""}`, `{"system":[""]}`, `{"system":[]}`} {
			rep, err := ctxbreakdown.Measure([]byte(env), nil, 0)
			c.NoError(err, "Measure %s", env)
			c.Nil(findGroup(rep, "overhead", "system", ""), "%s produces no system group", env)
			c.Eq(0, len(rep.Groups), "%s produces no group", env)
		}
	})

	t.Run("zero thinking text opaque and calls", func(t *testing.T) {
		c := assert.NewAborting(t)
		path := []*conv.Node{
			node(0, msg.User, msg.Text{Text: ""}, msg.Opaque{Raw: json.RawMessage(``)}),
			node(1, msg.Assistant,
				msg.Thinking{Text: ""},
				msg.Text{Text: ""},
				msg.ToolUse{ID: "t0", Name: "", Input: nil},
			),
			node(2, msg.User, msg.ToolResult{ToolUseID: "t0", Content: nil}),
			node(3, msg.System, msg.Text{Text: ""}),
			{
				Ref: conv.Ref{Ordinal: 4, Kind: conv.KindCompactionSummary},
				Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: ""}}},
			},
		}
		rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
		c.NoError(err, "Measure")

		c.Nil(findGroup(rep, "conversation", "thinking", ""), "empty thinking has no group")
		c.Nil(findGroup(rep, "conversation", "user", ""), "empty user text has no group")
		c.Nil(findGroup(rep, "conversation", "agent", ""), "empty assistant text has no group")
		c.Nil(findGroup(rep, "conversation", "other", ""), "empty opaque has no group")
		c.Nil(findGroup(rep, "conversation", "notices", ""), "empty system text has no group")
		c.Nil(findGroup(rep, "conversation", "summary", ""), "empty summary text has no group")
		c.Nil(findGroup(rep, "conversation", "tool-calls", ""), "a zero-byte tool-calls group is omitted")
		c.Nil(findGroup(rep, "conversation", "tool-results", ""), "a zero-byte tool-results group is omitted")
		c.Eq(0, len(rep.Groups), "no group has content")
		c.Eq(0, len(rep.Largest), "zero-byte blocks never reach Largest")
	})

	t.Run("zero-byte block excluded from Largest while images remain", func(t *testing.T) {
		c := assert.NewAborting(t)
		path := []*conv.Node{
			node(0, msg.User, msg.Text{Text: "hello"}),
			node(1, msg.Assistant, msg.Thinking{Text: ""}, msg.ToolUse{ID: "t0", Name: "", Input: nil}),
			node(2, msg.User,
				msg.ToolResult{ToolUseID: "t0", Content: []msg.Block{msg.Text{Text: ""}}},
				msg.Image{MediaType: "image/png", Data: []byte("A")},
			),
		}
		rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
		c.NoError(err, "Measure")

		images := findGroup(rep, "conversation", "images", "")
		c.NotNil(images, "images group survives its zero bytes")
		c.Eq(1, images.Count, "image count")
		c.Eq(int64(0), images.Bytes, "images are count-only")
		c.Eq(1, len(rep.Largest), "only the non-empty block reaches Largest")
		c.Eq("user", rep.Largest[0].Label, "Largest label is the group kind")
		c.Nil(findGroup(rep, "conversation", "tool-calls", ""), "zero-byte tool-calls group omitted")
		c.Nil(findGroup(rep, "conversation", "tool-results", ""), "zero-byte tool-results group omitted")
	})
}

func TestLargestTokensFloorShare(t *testing.T) {
	c := assert.NewAborting(t)

	path := []*conv.Node{
		node(0, msg.User, msg.Text{Text: strings.Repeat("x", 100)}),
		node(1, msg.User, msg.Text{Text: strings.Repeat("y", 40)}),
	}
	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")

	user := findGroup(rep, "conversation", "user", "")
	c.NotNil(user, "user group")
	c.Eq(int64(140), user.Bytes, "group bytes")
	c.Eq(int64(35), user.Tokens, "group tokens are bytes/4")

	c.Eq(2, len(rep.Largest), "two blocks reach Largest")
	c.EqDeep([]ctxbreakdown.Largest{
		{Ordinal: 0, Label: "user", Bytes: 100, Tokens: 25},
		{Ordinal: 1, Label: "user", Bytes: 40, Tokens: 10},
	}, rep.Largest, "Largest tokens are the block's share of its group")
}

// toolNoticeFrame renders a tool-change notice the way the daemon delivers it:
// one rafiki envelope carrying the rendered body.
func toolNoticeFrame(t *testing.T, n calltool.Notice) string {
	t.Helper()
	frame, err := inject.Render(inject.KindTools, n.Render())
	assert.NewAborting(t).NoError(err, "render tools frame")
	return frame
}

// noticeDefBytes is the size of a definition line as the notice carries it.
func noticeDefBytes(t *testing.T, d calltool.Def) int64 {
	t.Helper()
	c := assert.NewAborting(t)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	c.NoError(enc.Encode(d), "encode definition")
	return int64(buf.Len() - 1) // Encode ends its line with a newline
}

func TestInjectedToolNoticeCountsAddedToolsAsDefinitions(t *testing.T) {
	c := assert.NewAborting(t)

	def := calltool.Def{
		Name:        "mcp__linear__get_issue",
		Description: "Get one issue",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`),
	}
	frame := toolNoticeFrame(t, calltool.Notice{Added: []calltool.Def{def}, Removed: []string{"bash"}})

	n := textNode(0, msg.User, frame)
	n.Origin = conv.OriginFundi

	rep, err := ctxbreakdown.Measure([]byte(`{}`), []*conv.Node{n}, 0)
	c.NoError(err, "Measure")

	linear := findGroup(rep, "overhead", "tools", "linear")
	c.Require().NotNil(linear, "an added mcp__linear__ tool is a tool definition under its server")
	c.Eq(1, linear.Count, "tool definition count")
	getIssue := findItem(linear, "get_issue")
	c.Require().NotNil(getIssue, "the tool's own name is the item")
	defBytes := noticeDefBytes(t, def)
	c.Eq(defBytes, getIssue.Bytes, "the definition's own size")
	found := false
	for _, line := range strings.Split(frame, "\n") {
		if strings.HasPrefix(line, `{"name":"mcp__linear__get_issue"`) {
			found = true
			c.Eq(int64(len(line)), getIssue.Bytes, "the item is the definition line's own length in the message")
		}
	}
	c.True(found, "the rendered message carries the definition line the item is sized by")

	notices := findGroup(rep, "conversation", "notices", "")
	c.Require().NotNil(notices, "the rest of the message stays injected text")
	c.Eq(int64(len(frame))-defBytes, notices.Bytes, "only the definition moved out of the injected text")

	c.Eq(2, len(rep.Groups), "one tools group and one notices group")
	var total int64
	for _, g := range rep.Groups {
		total += g.Bytes
	}
	c.Eq(int64(len(frame)), total, "no byte is counted twice and none is dropped")
}

func TestCallToolIsCountedUnderTheRealTool(t *testing.T) {
	c := assert.NewAborting(t)

	input := json.RawMessage(`{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}}`)
	path := []*conv.Node{
		node(0, msg.Assistant, msg.ToolUse{ID: "tu_1", Name: calltool.Name, Input: input}),
		node(1, msg.User, msg.ToolResult{ToolUseID: "tu_1", Content: []msg.Block{msg.Text{Text: "issue found"}}}),
	}

	rep, err := ctxbreakdown.Measure([]byte(`{}`), path, 0)
	c.NoError(err, "Measure")

	calls := findGroup(rep, "conversation", "tool-calls", "")
	c.Require().NotNil(calls, "tool calls group")
	call := findItem(calls, "mcp__linear__get_issue")
	c.Require().NotNil(call, "the call is counted under the tool it names")
	c.Eq(int64(len("mcp__linear__get_issue")+len(`{"id":"LIN-1"}`)), call.Bytes, "the call is sized by the real name and arguments")
	c.Nil(findItem(calls, calltool.Name), "nothing is counted under the wrapper")

	results := findGroup(rep, "conversation", "tool-results", "")
	c.Require().NotNil(results, "tool results group")
	res := findItem(results, "mcp__linear__get_issue")
	c.Require().NotNil(res, "the result answers the tool the call named")
	c.Eq(int64(len("issue found")), res.Bytes, "result bytes")
}
