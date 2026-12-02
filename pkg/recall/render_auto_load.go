// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

const (
	InstructionScanLimit  = 512
	InstructionNoticeKeys = 5
)

func renderInstructions(match ProjectMatch, input []InstructionEntry, more int) (string, []RenderEntry, int) {
	if len(input) == 0 && more == 0 {
		return "", nil, 0
	}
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
	roots := "user.auto-load"
	if match.Rule != RuleNone && ValidSlug(match.Slug) == nil {
		roots += ", projects." + match.Slug + ".auto-load"
	}
	var b strings.Builder
	b.WriteString("## Auto-load instructions (" + roots + ")")
	// Include surrounding section delimiters and reserve enough for five bounded keys.
	limit := AutoLoadBudgetBytes - NoticeReserveBytes - 4
	var keys []string
	var entries []RenderEntry
	omitted := 0
	for _, r := range rows {
		n := max(len(r.Body), r.BodyBytes)
		skip := omitted != 0 || n > limit-b.Len()-2 || n != len(r.Body)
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
	omitted += more
	if omitted != 0 {
		b.WriteString("\n\nAuto-load truncated: " + strings.Join(keys, ", "))
		if remaining := omitted - len(keys); remaining > 0 {
			fmt.Fprintf(&b, " (%d more omitted)", remaining)
		}
	}
	return b.String(), entries, omitted
}
