// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"slices"
	"strings"

	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// maxToolSummary bounds a summary in runes: it is one line of a checklist.
const maxToolSummary = 160

// builtinTools lists the blueprints a fundi child's registry is built from, so
// a preset's tools list can be chosen from names that exist.
func builtinTools(blueprints []tools.Tool) []*rafikiv1.BuiltinTool {
	out := make([]*rafikiv1.BuiltinTool, 0, len(blueprints))
	for _, t := range blueprints {
		out = append(out, &rafikiv1.BuiltinTool{Name: t.Name(), Summary: toolSummary(t.Description())})
	}
	slices.SortFunc(out, func(a, b *rafikiv1.BuiltinTool) int {
		return builtinToolOrder(a.GetName(), b.GetName())
	})
	return out
}

// builtinToolEntry is one built-in tool as ListAgentTools reports it: the name a
// tools selection spells, the blueprint's whole description, and the size in
// bytes of the compact definition a model is given for it.
type builtinToolEntry struct {
	Name        string
	Description string
	Bytes       int64
}

// builtinToolEntries builds every blueprint's entry, in the order builtinTools
// uses. scrub hides the owner's secret values in a description, because a
// description can carry a value the agent's owner stored; the definition's size
// is measured after scrubbing, so it is the size of what a model would be shown.
func builtinToolEntries(blueprints []tools.Tool, scrub func(string) string) []builtinToolEntry {
	if scrub == nil {
		scrub = identityScrub
	}
	out := make([]builtinToolEntry, 0, len(blueprints))
	for _, t := range blueprints {
		description := scrub(t.Description())
		out = append(out, builtinToolEntry{
			Name:        t.Name(),
			Description: description,
			Bytes:       builtinToolDefBytes(t, description),
		})
	}
	slices.SortFunc(out, func(a, b builtinToolEntry) int {
		return builtinToolOrder(a.Name, b.Name)
	})
	return out
}

// builtinToolDefBytes is one blueprint's compact definition size. A blueprint
// whose definition cannot be built without a live agent answers 0: its name and
// description are all that is known before one exists.
func builtinToolDefBytes(t tools.Tool, description string) (n int64) {
	defer func() {
		if recover() != nil {
			n = 0
		}
	}()
	def := tools.BuildDef(t)
	return compactDefBytes(t.Name(), description, def.InputSchema)
}

// builtinToolOrder is the order every built-in listing uses: by folded name,
// then by the exact spelling, so "read" and "Read" both have one home.
func builtinToolOrder(a, b string) int {
	return cmp.Or(
		cmp.Compare(strings.ToLower(a), strings.ToLower(b)),
		cmp.Compare(a, b))
}

// toolSummary is the first sentence of a tool description on one line.
func toolSummary(description string) string {
	paragraph, _, _ := strings.Cut(strings.TrimSpace(description), "\n\n")
	line := strings.Join(strings.Fields(paragraph), " ")
	if sentence, _, found := strings.Cut(line, ". "); found {
		line = sentence + "."
	}
	if r := []rune(line); len(r) > maxToolSummary {
		line = strings.TrimSpace(string(r[:maxToolSummary-1])) + "…"
	}
	return line
}
