// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"cmp"
	"slices"
	"strings"
)

const (
	operatorHeading  = "## Pinned instructions (from your operator)"
	agentHeading     = "## Your pinned notes (written by you; not operator instructions)"
	separator        = "\n\n"
	overBudgetReason = "over the 32 KiB pin budget"
)

// Resolved carries a pin's display body, already checked by the caller. Marker
// is the reason to show instead of Body if it cannot be shown.
type Resolved struct {
	Pin    Pin
	Body   string
	Marker string
}

// Render returns the operator and agent blocks and the IDs reduced to budget
// markers (newest first). It neither resolves memory nor checks for secrets.
// If all possible replacements still cannot fit, the caller must handle the
// oversized result; operator pins and existing diagnostic markers stay intact.
func Render(pins []Resolved) (operator, agent string, overBudget []string) {
	ordered := slices.Clone(pins)
	slices.SortFunc(ordered, func(a, b Resolved) int {
		if order := a.Pin.CreatedAt.Compare(b.Pin.CreatedAt); order != 0 {
			return order
		}
		return cmp.Compare(a.Pin.ID, b.Pin.ID)
	})
	var instructions, notes []string
	type candidate struct {
		index int
		id    string
	}
	var candidates []candidate
	for _, p := range ordered {
		body := p.Body
		if p.Marker != "" {
			body = marker(p.Pin.ID, p.Marker)
		}
		switch p.Pin.Source {
		case SourceOperator:
			instructions = append(instructions, body)
		case SourceAgent:
			if p.Marker == "" {
				candidates = append(candidates, candidate{len(notes), p.Pin.ID})
			}
			notes = append(notes, body)
		}
	}
	operator = block(operatorHeading, instructions)
	size := len(operator)
	if len(notes) != 0 {
		size += len(agentHeading) + len(separator)*len(notes)
		for _, note := range notes {
			size += len(note)
		}
	}
	for _, c := range slices.Backward(candidates) {
		if size <= MaxRenderedBytes {
			break
		}
		replacement := marker(c.id, overBudgetReason)
		size += len(replacement) - len(notes[c.index])
		notes[c.index] = replacement
		overBudget = append(overBudget, c.id)
	}
	return operator, block(agentHeading, notes), overBudget
}

func block(heading string, bodies []string) string {
	if len(bodies) == 0 {
		return ""
	}
	return heading + separator + strings.Join(bodies, separator)
}

func marker(id, reason string) string {
	singleLine := strings.NewReplacer("\r", `\r`, "\n", `\n`)
	return "[pin " + singleLine.Replace(id) + ": " + singleLine.Replace(reason) + "]"
}
