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
// Agent notes are demoted before operator memory. Operator text and existing
// diagnostic markers stay intact. An impossible legacy set returns ErrLimit.
func Render(input []Resolved) (operator, agent string, overBudget []string, err error) {
	snap, err := render(input, true)
	if err == nil && len(snap.Section()) > MaxRenderedBytes {
		return "", "", nil, ErrLimit
	}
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
			notes = append(notes, body)
			noteEntries = append(noteEntries, entry)
		default:
			return Snapshot{}, ErrSource
		}
	}
	size := sectionBytes(blockBytes(operatorHeading, instructions), blockBytes(agentHeading, notes))
	demoteGroup := func(bodies []string, entries []RenderedPin, operator bool) {
		for i, entry := range slices.Backward(entries) {
			if !demote || size <= MaxRenderedBytes {
				return
			}
			if entry.Marker != "" || (operator && entry.Pin.Kind != KindMemory) {
				continue
			}
			replacement := marker(entry.Pin.ID, overBudgetReason)
			size += len(replacement) - len(bodies[i])
			bodies[i] = replacement
			entries[i].Text = replacement
			entries[i].Marker = overBudgetReason
			snap.OverBudget = append(snap.OverBudget, entry.Pin.ID)
		}
	}
	demoteGroup(notes, noteEntries, false)
	demoteGroup(instructions, operatorEntries, true)
	snap.Operator = block(operatorHeading, instructions)
	snap.Agent = block(agentHeading, notes)
	snap.Entries = append(operatorEntries, noteEntries...)
	return snap, nil
}

func blockBytes(heading string, bodies []string) int {
	if len(bodies) == 0 {
		return 0
	}
	size := len(heading) + len(separator)*len(bodies)
	for _, body := range bodies {
		size += len(body)
	}
	return size
}

func sectionBytes(operator, agent int) int {
	if operator != 0 && agent != 0 {
		return operator + len(separator) + agent
	}
	return operator + agent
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
