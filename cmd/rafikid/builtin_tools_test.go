// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

// TestBuiltinToolsEntriesListEveryBlueprintInTheListingOrder pins the entries
// ListAgentTools reports against the blueprints ListBuiltinTools serves: the
// same tools, the same order, each with the blueprint's WHOLE description (not
// the one-line summary the checklist row shows) and a definition size that is
// the compact JSON a model would be given.
func TestBuiltinToolsEntriesListEveryBlueprintInTheListingOrder(t *testing.T) {
	c := assert.NewAborting(t)
	blueprints := tools.DefaultBlueprint.All()
	entries := builtinToolEntries(blueprints, nil)
	listed := builtinTools(blueprints)

	c.Len(entries, len(blueprints), "every registered blueprint must be listed")
	c.Require().Eq(len(entries), len(listed), "the two built-in listings must hold the same tools")
	for i, e := range entries {
		c.Eq(listed[i].GetName(), e.Name, "entry %d name", i)
	}
	byName := make(map[string]tools.Tool, len(blueprints))
	for _, bp := range blueprints {
		byName[bp.Name()] = bp
	}
	for _, e := range entries {
		bp, ok := byName[e.Name]
		c.Require().True(ok, "entry %q names no blueprint", e.Name)
		c.Eq(bp.Description(), e.Description, "%s: the entry carries the whole description, not the summary", e.Name)
		c.True(e.Bytes > 0, "%s: every blueprint's definition builds without a live agent; got %d bytes", e.Name, e.Bytes)
		want := int64(len(compactCalltoolDef(t, e.Name, e.Description, tools.BuildDef(bp).InputSchema)))
		c.Eq(want, e.Bytes, "%s: bytes must be the compact definition's length", e.Name)
	}
}

// TestBuiltinToolsEntriesOrderIsStable pins the order across calls: the
// operator's checklist row and the tools list read it positionally.
func TestBuiltinToolsEntriesOrderIsStable(t *testing.T) {
	c := assert.NewAborting(t)
	blueprints := tools.DefaultBlueprint.All()
	first := builtinToolEntries(blueprints, nil)
	second := builtinToolEntries(blueprints, nil)
	c.Eq(len(first), len(second), "entry count")
	for i := range first {
		c.Eq(first[i].Name, second[i].Name, "entry %d name", i)
	}
	c.Require().True(len(first) > 1, "the fixture needs more than one blueprint")
	less := strings.Compare(strings.ToLower(first[0].Name), strings.ToLower(first[1].Name))
	c.True(less < 0 || first[0].Name == first[1].Name, "entries must be ordered by folded name: %q before %q", first[0].Name, first[1].Name)
}

// TestBuiltinToolsEntriesScrubTheDescriptionAndMeasureIt pins that an owner's
// secret value does not leave the daemon in a description, and that the reported
// size is the size of the definition a model would be shown.
func TestBuiltinToolsEntriesScrubTheDescriptionAndMeasureIt(t *testing.T) {
	c := assert.NewAborting(t)
	bp := fixedTool{name: "probe", description: "reads " + scrubSecret + " from the store"}
	scrub := func(s string) string { return strings.ReplaceAll(s, scrubSecret, "[secret:github.token]") }

	entries := builtinToolEntries([]tools.Tool{bp}, scrub)
	c.Require().Len(entries, 1, "one blueprint, one entry")
	c.Eq("reads [secret:github.token] from the store", entries[0].Description, "the description is scrubbed")
	want := int64(len(compactCalltoolDef(t, "probe", entries[0].Description, tools.BuildDef(bp).InputSchema)))
	c.Eq(want, entries[0].Bytes, "the size is measured on the scrubbed description")
}

// TestBuiltinToolsDefBytesAnswersZeroWhenTheDefinitionCannotBeBuilt pins the
// clause for a blueprint whose definition needs a live agent: the listing still
// names it and describes it, and reports 0 bytes rather than failing.
func TestBuiltinToolsDefBytesAnswersZeroWhenTheDefinitionCannotBeBuilt(t *testing.T) {
	c := assert.NewAborting(t)
	bp := fixedTool{
		name:        "unbuildable",
		description: "a blueprint whose schema is not JSON",
		schema:      tools.SchemaFromRaw(json.RawMessage("{not json")),
	}
	entries := builtinToolEntries([]tools.Tool{bp}, nil)
	c.Require().Len(entries, 1, "one blueprint, one entry")
	c.Eq("unbuildable", entries[0].Name, "the name is still known")
	c.Eq("a blueprint whose schema is not JSON", entries[0].Description, "the description is still known")
	c.Eq(int64(0), entries[0].Bytes, "a definition that cannot be built has size 0")
}

// fixedTool is a blueprint a test spells out: a description and, unless a test
// sets one, an empty input schema.
type fixedTool struct {
	name        string
	description string
	schema      tools.Schema
}

func (t fixedTool) Name() string        { return t.name }
func (t fixedTool) Description() string { return t.description }
func (t fixedTool) InputSchema() tools.Schema {
	return t.schema
}
func (t fixedTool) Execute(context.Context, tools.ToolInput) (tools.ToolResult, error) {
	return tools.NewTextResult("ok"), nil
}

// compactCalltoolDef renders one definition the way the tool notice does: one
// compact JSON line, HTML escaping off.
func compactCalltoolDef(t *testing.T, name, description string, schema json.RawMessage) string {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	err := enc.Encode(calltool.Def{Name: name, Description: description, Parameters: agentToolParametersObject(schema)})
	assert.NewAborting(t).NoError(err, "marshal definition")
	return strings.TrimRight(buf.String(), "\n")
}
