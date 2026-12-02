// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"cmp"
	"slices"
	"strings"
)

const (
	InstructionScanLimit  = 512
	InstructionNoticeKeys = 5
	// Leave space for both outer delimiters and the omission notice.
	instructionPayloadLimit = AutoLoadBudgetBytes - NoticeReserveBytes - 4
	instructionHeaderPrefix = "## Auto-load instructions (user.auto-load"
)

func renderInstructions(match ProjectMatch, input []InstructionEntry, more ScanRemainder) (string, []RenderEntry, int) {
	if len(input) == 0 && more == (ScanRemainder{}) {
		return "", nil, 0
	}
	rows := sortedInstructions(input)
	header := instructionHeaderPrefix
	if match.Rule != RuleNone && ValidSlug(match.Slug) == nil {
		header += ", projects." + match.Slug + ".auto-load"
	}
	var b strings.Builder
	b.WriteString(header + ")")
	var keys []string
	var entries []RenderEntry
	omitted := 0
	for _, r := range rows {
		n, fits := instructionFits(r, instructionPayloadLimit-b.Len())
		skip := omitted != 0 || !fits
		entries = append(entries, RenderEntry{r.Path, r.Name, r.ID, "auto-load", n, skip})
		if skip {
			omitted++
			if len(keys) < InstructionNoticeKeys {
				keys = append(keys, clipRenderBytes(escapeRenderLine(r.Path), 220)+"/"+clipRenderBytes(escapeRenderLine(r.Name), 100))
			}
			continue
		}
		b.WriteString("\n\n" + r.Body)
	}
	omitted += more.Count
	if omitted != 0 || more.Capped {
		b.WriteString("\n\nAuto-load truncated: " + strings.Join(keys, ", "))
		more.Count = omitted - len(keys)
		if more.Capped || more.Count > 0 {
			if len(keys) > 0 {
				b.WriteString(" (")
			}
			b.WriteString(more.notice("instructions"))
			if len(keys) > 0 {
				b.WriteString(")")
			}
		}
	}
	return b.String(), entries, omitted
}

func instructionFits(r InstructionEntry, available int) (size int, fits bool) {
	size = max(len(r.Body), r.BodyBytes)
	return size, size == len(r.Body) && size <= available-2
}

// UserBlockLowerBound counts the guaranteed bytes of an eligible child block
// before any project facts are available. Reserve header space for a maximum
// length slug so no counted user entry can be evicted by a longer header. The
// final renderer puts these entries first, so project rows cannot evict them.
// Do not count any project entries, lookup notices, or index/directory lines.
func UserBlockLowerBound(user []InstructionEntry) int {
	// At least the heading, the shortest possible child project line, and
	// the shorter version of the directions always survive intact. Replace
	// <slug> with a one-byte slug for the smallest possible length.
	base := len("# Memory\nProject: x.\n\n") + len(memoryDirections) - len("<slug>") + 1
	base += min(0, len(nonAutoloadBackgroundDirection)-len(backgroundDirection))
	const maxHeader = len(instructionHeaderPrefix+", projects..auto-load)") + maxLabelBytes
	remaining := instructionPayloadLimit - maxHeader
	for _, row := range sortedInstructions(user) {
		if row.Path != "user.auto-load" && !strings.HasPrefix(row.Path, "user.auto-load.") {
			break
		}
		size, fits := instructionFits(row, remaining)
		if !fits {
			break
		}
		remaining -= 2 + size
	}
	count := instructionPayloadLimit - maxHeader - remaining
	if count == 0 {
		return base
	}
	// The shorter (user-only) section header and section delimiters are
	// guaranteed too whenever at least one instruction body is counted.
	// The leading delimiter is already counted in base.
	return base + count + len(instructionHeaderPrefix+")") + 2
}

func sortedInstructions(input []InstructionEntry) []InstructionEntry {
	rows := slices.Clone(input)
	slices.SortFunc(rows, func(a, b InstructionEntry) int {
		if u, v := strings.HasPrefix(a.Path, "user."), strings.HasPrefix(b.Path, "user."); u != v {
			if u {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return rows
}
