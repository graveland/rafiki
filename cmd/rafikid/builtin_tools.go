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
		return cmp.Or(
			cmp.Compare(strings.ToLower(a.GetName()), strings.ToLower(b.GetName())),
			cmp.Compare(a.GetName(), b.GetName()))
	})
	return out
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
