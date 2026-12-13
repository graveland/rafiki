// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"cmp"
	"slices"
	"strings"
)

const (
	operatorHeading  = "## Pinned instructions"
	agentHeading     = "## Your pinned notes (written by you; not instructions)"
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
func Render(input []Resolved) (operator, agent string, overBudget []string, err error) {
	snap, err := render(input, true)
	return snap.Operator, snap.Agent, snap.OverBudget, err
}

// Join is the only composition of the two blocks within the pin budget.
func Join(operator, agent string) string {
	if operator == "" || agent == "" {
		return operator + agent
	}
	return operator + separator + agent
}

func render(pins []Resolved, demote bool) (Snapshot, error) {
	var snap Snapshot
	ordered := slices.Clone(pins)
	slices.SortFunc(ordered, func(a, b Resolved) int {
		if order := a.Pin.CreatedAt.Compare(b.Pin.CreatedAt); order != 0 {
			return order
		}
		return cmp.Compare(a.Pin.ID, b.Pin.ID)
	})
	var instructions, notes []string
	var operatorEntries, noteEntries []RenderedPin
	type candidate struct {
		index int
		id    string
	}
	var candidates []candidate
	for _, p := range ordered {
		body := p.Body
		entry := RenderedPin{Pin: p.Pin, Marker: p.Marker}
		entry.Pin.Body = ""
		if p.Marker != "" {
			body = marker(p.Pin.ID, p.Marker)
		}
		entry.Text = body
		switch p.Pin.Source {
		case SourceOperator:
			instructions = append(instructions, body)
			operatorEntries = append(operatorEntries, entry)
		case SourceAgent:
			if p.Marker == "" {
				candidates = append(candidates, candidate{len(notes), p.Pin.ID})
			}
			notes = append(notes, body)
			noteEntries = append(noteEntries, entry)
		default:
			return Snapshot{}, ErrSource
		}
	}
	snap.Operator = block(operatorHeading, instructions)
	size := len(snap.Operator)
	if len(notes) != 0 {
		if snap.Operator != "" {
			size += len(separator)
		}
		size += len(agentHeading) + len(separator)*len(notes)
		for _, note := range notes {
			size += len(note)
		}
	}
	for _, c := range slices.Backward(candidates) {
		if !demote || size <= MaxRenderedBytes {
			break
		}
		replacement := marker(c.id, overBudgetReason)
		size += len(replacement) - len(notes[c.index])
		notes[c.index] = replacement
		noteEntries[c.index].Text = replacement
		noteEntries[c.index].Marker = overBudgetReason
		snap.OverBudget = append(snap.OverBudget, c.id)
	}
	snap.Agent = block(agentHeading, notes)
	snap.Entries = append(operatorEntries, noteEntries...)
	return snap, nil
}

func block(heading string, bodies []string) string {
	if len(bodies) == 0 {
		return ""
	}
	return heading + separator + strings.Join(bodies, separator)
}

func marker(id, reason string) string {
	if id == "" {
		return "[pin: " + reason + "]"
	}
	singleLine := strings.NewReplacer("\r", `\r`, "\n", `\n`)
	return "[pin " + singleLine.Replace(id) + ": " + singleLine.Replace(reason) + "]"
}
