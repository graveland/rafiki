// SPDX-License-Identifier: Apache-2.0

package calltool_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/calltool"
)

func TestUnwrap(t *testing.T) {
	t.Run("an object is the tool's arguments", func(t *testing.T) {
		c := assert.NewAborting(t)
		name, input, ok := calltool.Unwrap(calltool.Name, json.RawMessage(`{"name":"mcp__linear__get_issue","arguments":{"id":"LIN-1"}}`))
		c.True(ok, "ok")
		c.Eq("mcp__linear__get_issue", name, "name")
		c.Eq(`{"id":"LIN-1"}`, string(input), "arguments")
	})

	t.Run("a string holding an object is unwrapped too", func(t *testing.T) {
		c := assert.NewAborting(t)
		name, input, ok := calltool.Unwrap(calltool.Name, json.RawMessage(`{"name":"bash","arguments":"{\"cmd\":\"ls\"}"}`))
		c.True(ok, "ok")
		c.Eq("bash", name, "name")
		c.Eq(`{"cmd":"ls"}`, string(input), "arguments")
	})

	t.Run("null and absent arguments are no arguments", func(t *testing.T) {
		for _, raw := range []string{
			`{"name":"bash","arguments":null}`,
			`{"name":"bash"}`,
		} {
			c := assert.NewAborting(t)
			name, input, ok := calltool.Unwrap(calltool.Name, json.RawMessage(raw))
			c.True(ok, "%s: ok", raw)
			c.Eq("bash", name, "%s: name", raw)
			c.Eq("{}", string(input), "%s: arguments", raw)
		}
	})

	t.Run("input that does not parse is left alone", func(t *testing.T) {
		c := assert.NewAborting(t)
		for _, raw := range []string{``, `null`, `{"name":`, `[1,2]`} {
			name, input, ok := calltool.Unwrap(calltool.Name, json.RawMessage(raw))
			c.False(ok, "%q: ok", raw)
			c.Eq(calltool.Name, name, "%q: name", raw)
			c.Eq(raw, string(input), "%q: input", raw)
		}
	})

	t.Run("a call naming no tool is left alone", func(t *testing.T) {
		c := assert.NewAborting(t)
		for _, raw := range []string{
			`{"arguments":{"id":"LIN-1"}}`,
			`{"name":"","arguments":{"id":"LIN-1"}}`,
			`{"name":"bash","arguments":"not an object"}`,
			`{"name":"bash","arguments":42}`,
		} {
			name, input, ok := calltool.Unwrap(calltool.Name, json.RawMessage(raw))
			c.False(ok, "%s: ok", raw)
			c.Eq(calltool.Name, name, "%s: name", raw)
			c.Eq(raw, string(input), "%s: input", raw)
		}
	})

	t.Run("any other tool is untouched", func(t *testing.T) {
		c := assert.NewAborting(t)
		input := json.RawMessage(`{"name":"bash","arguments":{}}`)
		name, got, ok := calltool.Unwrap("bash", input)
		c.False(ok, "ok")
		c.Eq("bash", name, "name")
		c.Eq(string(input), string(got), "input")
	})
}

func TestRenderAndParseAddedRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)

	notice := calltool.Notice{
		Added: []calltool.Def{
			{
				Name:        "mcp__linear__list_issues",
				Description: "List the issues\nAdded. by the operator",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"team":{"type":"string"}}}`),
			},
			{
				Name:        "mcp__linear__get_issue",
				Description: "Get one issue, <b>unsafe</b> not escaped",
				Parameters:  json.RawMessage(`{"type":"object"}`),
			},
		},
		AddedDirect:   []string{"bash"},
		Removed:       []string{"write", "read"},
		SkillsAdded:   []calltool.Skill{{Name: "rafiki:writing-plans", Description: "Use when\nwriting a plan"}},
		SkillsRemoved: []string{"rafiki:brainstorming"},
	}

	body := notice.Render()
	want := strings.Join([]string{
		"TOOLS CHANGED by the operator.",
		"Added. Call these through call_tool, using the exact name:",
		`{"name":"mcp__linear__get_issue","description":"Get one issue, <b>unsafe</b> not escaped","parameters":{"type":"object"}}`,
		`{"name":"mcp__linear__list_issues","description":"List the issues\nAdded. by the operator","parameters":{"type":"object","properties":{"team":{"type":"string"}}}}`,
		"Available: bash. Call them directly.",
		"Removed: read, write. Calls to them are refused.",
		"Skills added:",
		"- rafiki:writing-plans: Use when writing a plan",
		"Skills removed: rafiki:brainstorming",
	}, "\n")
	c.Eq(want, body, "rendered body")

	got := calltool.ParseAdded(body)
	c.Require().Len(got, 2, "parsed definitions")
	c.Eq("mcp__linear__get_issue", got[0].Name, "first definition is the first by name")
	c.Eq("Get one issue, <b>unsafe</b> not escaped", got[0].Description, "first description")
	c.Eq(`{"type":"object"}`, string(got[0].Parameters), "first parameters")
	c.Eq("mcp__linear__list_issues", got[1].Name, "second definition")
	c.Eq("List the issues\nAdded. by the operator", got[1].Description, "a description with a newline and the word Added. survives")
	c.Eq(`{"type":"object","properties":{"team":{"type":"string"}}}`, string(got[1].Parameters), "second parameters")

	// Rendering the parsed definitions again gives the same lines, so a
	// message that is read back and re-sent never drifts.
	again := calltool.Notice{Added: got}.Render()
	c.Eq(strings.Join(wantLines(want, 1, 3), "\n"), strings.Join(wantLines(again, 1, 3), "\n"), "definition lines round trip")
}

// wantLines returns the lines of body from index lo through hi inclusive.
func wantLines(body string, lo, hi int) []string {
	lines := strings.Split(body, "\n")
	if hi >= len(lines) {
		hi = len(lines) - 1
	}
	return lines[lo : hi+1]
}

func TestParseAddedIgnoresAnyOtherBody(t *testing.T) {
	c := assert.NewAborting(t)

	for _, body := range []string{
		"",
		"TOOLS CHANGED by the operator.",
		"Removed: bash. Calls to it are refused.",
		"Something a user typed:\n{\"name\":\"bash\",\"description\":\"x\",\"parameters\":{}}",
	} {
		c.Nil(calltool.ParseAdded(body), "body %q", body)
	}

	// A definition line that is not one ends the list: the sections after the
	// Added block are never read as definitions.
	body := "TOOLS CHANGED by the operator.\n" +
		"Added. Call these through call_tool, using the exact name:\n" +
		`{"name":"bash","description":"Run a command","parameters":{"type":"object"}}` + "\n" +
		"Available: read. Call them directly.\n" +
		`{"name":"write","description":"not part of the Added block","parameters":{}}`
	got := calltool.ParseAdded(body)
	c.Require().Len(got, 1, "only the Added block is read")
	c.Eq("bash", got[0].Name, "the one definition")
}

func TestRenderLeavesEmptySectionsOut(t *testing.T) {
	c := assert.NewAborting(t)

	c.True(calltool.Notice{}.Empty(), "an empty notice")
	c.False(calltool.Notice{Removed: []string{"bash"}}.Empty(), "a notice with a removal")

	body := calltool.Notice{Removed: []string{"bash"}}.Render()
	c.Eq("TOOLS CHANGED by the operator.\nRemoved: bash. Calls to them are refused.", body, "only the removal is rendered")
	c.Nil(calltool.ParseAdded(body), "a notice with no Added block parses as none")

	// Render does not reorder the caller's own slices.
	names := []string{"write", "read"}
	_ = calltool.Notice{Removed: names}.Render()
	c.EqDeep([]string{"write", "read"}, names, "the caller's list keeps its order")
}

// TestRenderKeepsTheDefinitionsAfterABadParameterSchema pins both halves of
// what a definition line owes the message: a parameters value that cannot be
// read as a schema renders as {}, and the definition still carries its name and
// description, so ParseAdded reads it and every definition after it.
func TestRenderKeepsTheDefinitionsAfterABadParameterSchema(t *testing.T) {
	c := assert.NewAborting(t)

	// "aaa__bad" sorts before "zzz__good", so a line that ParseAdded rejected
	// would swallow the good definition after it.
	notice := calltool.Notice{Added: []calltool.Def{
		{Name: "aaa__bad", Description: "Parameters that are not JSON", Parameters: json.RawMessage(`not json`)},
		{Name: "zzz__good", Description: "Good", Parameters: json.RawMessage(`{"type":"object"}`)},
	}}
	body := notice.Render()
	c.StrContains(body, `"name":"aaa__bad"`, "the bad definition keeps its name")
	c.StrContains(body, `"description":"Parameters that are not JSON"`, "and its description")
	c.StrContains(body, `"parameters":{}`, "parameters that are not JSON render as an empty schema")

	got := calltool.ParseAdded(body)
	c.Require().Len(got, 2, "both definitions parse")
	c.Eq("aaa__bad", got[0].Name, "first definition")
	c.Eq("Parameters that are not JSON", got[0].Description, "first description")
	c.Eq("{}", string(got[0].Parameters), "first parameters")
	c.Eq("zzz__good", got[1].Name, "the definition after a bad one survives")
	c.Eq(`{"type":"object"}`, string(got[1].Parameters), "second parameters")

	for _, tc := range []struct {
		name string
		raw  json.RawMessage
	}{
		{name: "absent", raw: nil},
		{name: "null", raw: json.RawMessage(`null`)},
		{name: "not an object", raw: json.RawMessage(`["type"]`)},
		{name: "broken", raw: json.RawMessage(`{`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			parsed := calltool.ParseAdded(calltool.Notice{Added: []calltool.Def{
				{Name: "only", Description: "One tool", Parameters: tc.raw},
			}}.Render())
			c.Require().Len(parsed, 1, "the definition parses back")
			c.Eq("only", parsed[0].Name, "name")
			c.Eq("One tool", parsed[0].Description, "description")
			c.Eq("{}", string(parsed[0].Parameters), "parameters")
		})
	}
}
