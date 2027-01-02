// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/msg"
)

// stubTool is a registry member with a fixed schema.
type stubTool struct {
	name     string
	desc     string
	schema   Schema
	raw      json.RawMessage
	executed *[]string
}

func (t stubTool) Name() string        { return t.name }
func (t stubTool) Description() string { return t.desc }
func (t stubTool) InputSchema() Schema {
	if t.raw != nil {
		return SchemaFromRaw(t.raw)
	}
	return t.schema
}
func (t stubTool) Execute(_ context.Context, in ToolInput) (ToolResult, error) {
	if t.executed != nil {
		*t.executed = append(*t.executed, t.name)
	}
	return ToolResult{Text: "ran " + t.name + " " + string(in)}, nil
}

func toolboxDefNames(defs []msg.ToolDef) []string {
	var names []string
	for _, d := range defs {
		names = append(names, d.Name)
	}
	return names
}

func TestToolboxRelistAddsCallToolOnlyToAnAgentWithTools(t *testing.T) {
	c := assert.NewAborting(t)

	empty := NewToolbox(NewRegistry())
	empty.Relist()
	c.Empty(empty.Definitions(), "an agent with no tools must get no call_tool")

	reg := NewRegistry()
	reg.Register(stubTool{name: "bash", desc: "run a command", schema: Schema{Type: "object"}})
	reg.Register(stubTool{name: "read", desc: "read a file", schema: Schema{Type: "object"}})
	box := NewToolbox(reg)
	box.Relist()

	c.EqDeep([]string{"bash", "call_tool", "read"}, toolboxDefNames(box.Definitions()),
		"listed definitions must be sorted by name with call_tool added")

	var callDef *msg.ToolDef
	for _, d := range box.Definitions() {
		if d.Name == calltool.Name {
			d := d
			callDef = &d
		}
	}
	c.Require().NotNil(callDef, "call_tool definition missing")
	c.Eq("Call a tool that was added to this conversation after it started. "+
		"Added tools are announced in a message with their name, description and parameters. "+
		"Pass the exact name, and its parameters as the arguments object.", callDef.Description, "call_tool description")
	var schema struct {
		Type       string `json:"type"`
		Properties map[string]struct {
			Type                 string `json:"type"`
			AdditionalProperties bool   `json:"additionalProperties"`
		} `json:"properties"`
		Required []string `json:"required"`
	}
	c.NoError(json.Unmarshal(callDef.InputSchema, &schema), "call_tool schema")
	c.Eq("object", schema.Type, "call_tool schema type")
	c.Eq("string", schema.Properties["name"].Type, "name type")
	c.Eq("object", schema.Properties["arguments"].Type, "arguments type")
	c.True(schema.Properties["arguments"].AdditionalProperties, "arguments must allow additional properties")
	c.EqDeep([]string{"name", "arguments"}, schema.Required, "call_tool required fields")

	// The listed set is stable until the next Relist: a tool registered now is
	// not listed yet.
	reg.Register(stubTool{name: "edit", desc: "edit a file", schema: Schema{Type: "object"}})
	c.EqDeep([]string{"bash", "call_tool", "read"}, toolboxDefNames(box.Definitions()),
		"Definitions changed without a Relist")
	box.Relist()
	c.EqDeep([]string{"bash", "call_tool", "edit", "read"}, toolboxDefNames(box.Definitions()),
		"Relist did not pick up the new tool")
}

func TestToolboxExecuteRunsOnlyActiveTools(t *testing.T) {
	c := assert.NewAborting(t)
	var ran []string
	reg := NewRegistry()
	reg.Register(stubTool{name: "bash", schema: Schema{Type: "object"}, executed: &ran})
	reg.Register(stubTool{name: "read", schema: Schema{Type: "object"}, executed: &ran})
	box := NewToolbox(reg)
	box.Relist()

	_, err := box.Execute(context.Background(), "bash", json.RawMessage(`{}`))
	c.NoError(err, "an active tool runs")
	c.EqDeep([]string{"bash"}, ran, "executed tools")

	// A listed tool removed since the last rebuild is refused by name.
	reg.Remove("read")
	_, err = box.Execute(context.Background(), "read", json.RawMessage(`{}`))
	c.Require().Error(err, "a listed but inactive tool must not run")
	c.Eq(`"read" was removed by the operator`, err.Error(), "listed-but-inactive error")
	c.EqDeep([]string{"bash"}, ran, "a removed tool must not run")

	// A tool that was active after an edit and removed again is refused the
	// same way, even though it was never listed.
	reg.Register(stubTool{name: "glob", schema: Schema{Type: "object"}, executed: &ran})
	box.NoteActive("glob")
	reg.Remove("glob")
	_, err = box.Execute(context.Background(), "glob", json.RawMessage(`{}`))
	c.Require().Error(err, "a removed dynamic tool must not run")
	c.Eq(`"glob" was removed by the operator`, err.Error(), "removed dynamic tool error")

	_, err = box.Execute(context.Background(), "nope", json.RawMessage(`{}`))
	c.Require().Error(err, "an unknown tool must not run")
	c.Eq(`unknown tool "nope"`, err.Error(), "unknown tool error")
}

func TestToolboxResolveCall(t *testing.T) {
	c := assert.NewAborting(t)
	const linearSchema = `{"type":"object","properties":{"id":{"type":"string"},"count":{"type":"integer"},"state":{"type":"string","enum":["open","closed"]}},"required":["id"]}`
	reg := NewRegistry()
	reg.Register(stubTool{name: "mcp__linear__get_issue", schema: SchemaFromRaw(json.RawMessage(linearSchema))})
	reg.Register(stubTool{name: "read", schema: SchemaFromRaw(json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`))})
	reg.Register(stubTool{name: "broken", schema: SchemaFromRaw(json.RawMessage(`{"type":"object","properties":"not a schema"}`))})
	reg.Register(stubTool{name: "gone", schema: Schema{Type: "object"}})
	box := NewToolbox(reg)
	box.Relist()
	reg.Remove("gone")

	// Any other name passes through unchanged.
	name, input, err := box.ResolveCall("read", json.RawMessage(`{"path":"a"}`))
	c.NoError(err, "a direct call resolves")
	c.Eq("read", name, "direct call name")
	c.Eq(`{"path":"a"}`, string(input), "direct call input")

	// call_tool unwraps to the real tool and its arguments.
	name, input, err = box.ResolveCall(calltool.Name, json.RawMessage(`{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}}`))
	c.NoError(err, "call_tool with valid arguments")
	c.Eq("mcp__linear__get_issue", name, "resolved name")
	c.Eq(`{"id":"LIN-1"}`, string(input), "resolved arguments")

	// Arguments sent as a JSON string are accepted.
	name, input, err = box.ResolveCall(calltool.Name, json.RawMessage(`{"name":"mcp__linear__get_issue","arguments":"{\"id\":\"LIN-2\"}"}`))
	c.NoError(err, "string arguments")
	c.Eq("mcp__linear__get_issue", name, "resolved name from string arguments")
	c.Eq(`{"id":"LIN-2"}`, string(input), "resolved string arguments")

	for _, tc := range []struct {
		label string
		input string
		want  string
	}{
		{"missing required field", `{"name":"mcp__linear__get_issue","arguments":{}}`,
			`mcp__linear__get_issue: arguments: missing required "id"`},
		{"wrong type", `{"name":"read","arguments":{"path":3}}`,
			`read: arguments.path: want string, got integer`},
		{"nested enum", `{"name":"mcp__linear__get_issue","arguments":{"id":"x","state":"weird"}}`,
			`mcp__linear__get_issue: arguments.state: must be one of [open closed]`},
		{"names itself", `{"name":"call_tool","arguments":{}}`,
			"call_tool cannot call itself"},
		{"removed tool", `{"name":"gone","arguments":{}}`,
			`"gone" was removed by the operator`},
		{"unknown tool", `{"name":"nope","arguments":{}}`,
			`unknown tool "nope"`},
		{"no tool name", `{}`,
			"call_tool: name the tool to call, and pass its arguments as an object"},
		{"arguments not an object", `{"name":"read","arguments":[1]}`,
			"call_tool: name the tool to call, and pass its arguments as an object"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			sub := assert.NewAborting(t)
			_, _, err := box.ResolveCall(calltool.Name, json.RawMessage(tc.input))
			sub.Require().Error(err, "ResolveCall(%s) must fail", tc.input)
			sub.Eq(tc.want, err.Error(), "ResolveCall(%s) error", tc.input)
		})
	}

	// A schema the library cannot load skips the check and lets the tool
	// answer for itself.
	_, _, err = box.ResolveCall(calltool.Name, json.RawMessage(`{"name":"broken","arguments":{"anything":1}}`))
	c.NoError(err, "an unloadable schema must skip the check")
}

func TestToolboxPrepareToolNoticeForwardsToTheRegistry(t *testing.T) {
	c := assert.NewAborting(t)
	called := false
	reg := newRegistry(ToolOpts{Notices: func(context.Context, int) (string, func(bool)) {
		called = true
		return "", nil
	}})
	box := NewToolbox(reg)
	text, _ := box.PrepareToolNotice(context.Background(), "body")
	c.True(called, "the toolbox did not forward PrepareToolNotice to its registry")
	c.Eq("body", text, "no notice source returns the text unchanged")
}

// A schema naming a dialect the validation library does not implement must not
// refuse every call: the check is skipped and the tool answers for itself.
func TestToolboxSkipsValidationOfAnUnsupportedSchemaVersion(t *testing.T) {
	c := assert.NewAborting(t)
	versions := []string{
		"http://json-schema.org/draft-07/schema",
		"http://json-schema.org/draft-04/schema#",
		"https://json-schema.org/draft/2019-09/schema",
	}
	for _, version := range versions {
		t.Run(version, func(t *testing.T) {
			sub := assert.NewAborting(t)
			reg := NewRegistry()
			reg.Register(stubTool{name: "zz", schema: SchemaFromRaw(json.RawMessage(
				`{"$schema":"` + version + `","type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`))})
			box := NewToolbox(reg)
			box.Relist()
			name, _, err := box.ResolveCall(calltool.Name, json.RawMessage(`{"name":"zz","arguments":{}}`))
			sub.NoError(err, "$schema=%s must skip the argument check", version)
			sub.Eq("zz", name, "the call still resolves")
		})
	}

	// A schema version the library does implement still validates.
	reg := NewRegistry()
	reg.Register(stubTool{name: "ok", schema: SchemaFromRaw(json.RawMessage(
		`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`))})
	box := NewToolbox(reg)
	box.Relist()
	_, _, err := box.ResolveCall(calltool.Name, json.RawMessage(`{"name":"ok","arguments":{}}`))
	c.Require().Error(err, "a supported schema still validates")
	c.Eq(`ok: arguments: missing required "id"`, err.Error(), "supported schema error")
}

// A rebuild forgets tools removed before it: they are no longer listed, so a
// call answers unknown rather than removed by the operator.
func TestToolboxRelistForgetsToolsRemovedBeforeTheRebuild(t *testing.T) {
	c := assert.NewAborting(t)
	var ran []string
	reg := NewRegistry()
	reg.Register(stubTool{name: "bash", schema: Schema{Type: "object"}, executed: &ran})
	reg.Register(stubTool{name: "read", schema: Schema{Type: "object"}, executed: &ran})
	box := NewToolbox(reg)
	box.Relist()

	reg.Remove("read")
	_, err := box.Execute(context.Background(), "read", json.RawMessage(`{}`))
	c.Require().Error(err, "a tool removed since the last rebuild is refused")
	c.Eq(`"read" was removed by the operator`, err.Error(), "before the rebuild")

	box.Relist()
	_, err = box.Execute(context.Background(), "read", json.RawMessage(`{}`))
	c.Require().Error(err, "a tool the rebuild dropped is unknown")
	c.Eq(`unknown tool "read"`, err.Error(), "after the rebuild")
	_, _, err = box.ResolveCall(calltool.Name, json.RawMessage(`{"name":"read","arguments":{}}`))
	c.Require().Error(err, "ResolveCall after the rebuild")
	c.Eq(`unknown tool "read"`, err.Error(), "ResolveCall after the rebuild")

	// A tool added after the rebuild and removed again answers removed by the
	// operator until the next rebuild.
	reg.Register(stubTool{name: "glob", schema: Schema{Type: "object"}, executed: &ran})
	box.NoteActive("glob")
	reg.Remove("glob")
	_, err = box.Execute(context.Background(), "glob", json.RawMessage(`{}`))
	c.Require().Error(err, "a tool added and removed between rebuilds is refused")
	c.Eq(`"glob" was removed by the operator`, err.Error(), "between rebuilds")
	box.Relist()
	_, err = box.Execute(context.Background(), "glob", json.RawMessage(`{}`))
	c.Require().Error(err, "the next rebuild forgets it too")
	c.Eq(`unknown tool "glob"`, err.Error(), "after the next rebuild")
}
