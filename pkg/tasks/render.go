package tasks

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// AssignHandles fills each Task's Handle with its dotted ordinal path
// ("2.1.7") and returns the list in tree order. Handles are derived from
// stored ordinals, never from position in a list — a gap left by a dropped
// sibling stays visible, because closing it up would make an existing handle
// point at a different task.
//
// Call this over the FULL set before filtering. A parent missing from the
// input yields a partial path, which is a handle that resolves to a
// different task. FilterTasks exists so callers never have to.
func AssignHandles(all []Task) []Task {
	byID := make(map[string]Task, len(all))
	for _, t := range all {
		byID[t.ID] = t
	}
	// path returns the ordinal path root-first, e.g. [2, 1] for "2.1".
	path := func(t Task) []int {
		var parts []int
		cur := t
		var ok bool
		for range 64 { // depth guard; a cycle must not hang a render
			parts = append([]int{cur.Ordinal}, parts...)
			if cur.ParentID == "" {
				break
			}
			cur, ok = byID[cur.ParentID]
			if !ok {
				break // parent outside this set: render the partial path
			}
		}
		return parts
	}

	out := make([]Task, len(all))
	copy(out, all)
	for i := range out {
		p := path(out[i])
		strs := make([]string, len(p))
		for j, n := range p {
			strs[j] = strconv.Itoa(n)
		}
		out[i].Handle = strings.Join(strs, ".")
	}

	SortTasks(out)
	return out
}

// SortTasks orders ledgers and then numeric handle paths for hierarchical display.
func SortTasks(rows []Task) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if a.OwnerUserID != b.OwnerUserID {
			return a.OwnerUserID < b.OwnerUserID
		}
		if a.Scope != b.Scope {
			return a.Scope < b.Scope
		}
		return CompareHandles(a.Handle, b.Handle) < 0
	})
}

func CompareHandles(a, b string) int {
	// Ordinals contain only digits, without leading zeros. Compare the length
	// before the digits to avoid overflow and maintain numeric order.
	for {
		x, ar, ax := strings.Cut(a, ".")
		y, br, by := strings.Cut(b, ".")
		if len(x) != len(y) {
			return len(x) - len(y)
		}
		if c := strings.Compare(x, y); c != 0 {
			return c
		}
		if !ax || !by {
			return len(ar) - len(br)
		}
		a, b = ar, br
	}
}

// FilterTasks filters an ordered in-memory result without changing handles.
func FilterTasks(all []Task, f ListFilter) []Task {
	out := make([]Task, 0, len(all))
	for _, t := range all {
		if f.Ledger != nil && t.Ledger() != *f.Ledger || f.Ledger == nil && (!ScopeContains(f.ScopeUnder, t.Scope) ||
			(f.OwnerUserID != nil && t.OwnerUserID != *f.OwnerUserID)) {
			continue
		}
		if f.After.Handle != "" && (t.Scope < f.After.Scope ||
			t.Scope == f.After.Scope && CompareHandles(t.Handle, f.After.Handle) <= 0) {
			continue
		}
		if f.Assignee != "" && t.Assignee != f.Assignee {
			continue
		}
		if f.Status != "" && t.Status != f.Status {
			continue
		}
		if !f.IncludeDropped && t.Status == StatusDropped {
			continue
		}
		skip := false
		for k, v := range f.Metadata {
			if value, ok := t.Metadata[k]; !ok || value != v {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		out = append(out, t)
	}
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out
}

func icon(s Status) string {
	switch s {
	case StatusPending:
		return "☐"
	case StatusInProgress:
		return "▣"
	case StatusCompleted:
		return "☑"
	case StatusBlocked:
		return "⊘"
	case StatusFailed:
		return "✗"
	case StatusOrphaned:
		return "⚠"
	case StatusDropped:
		return "–"
	}
	return "?"
}

// Render produces the text task_list returns: every row of the ledger in
// tree order, then the ledger's status counts.
func Render(all []Task, includeDropped bool) string {
	var sb strings.Builder
	shown := 0
	for _, t := range all {
		if t.Status != StatusDropped || includeDropped {
			shown++
		}
	}
	fmt.Fprintf(&sb, "%d task(s):\n", shown)
	for _, t := range all {
		if t.Status == StatusDropped && !includeDropped {
			continue
		}
		writeRow(&sb, t, strings.Count(t.Handle, "."))
	}
	writeCounts(&sb, "", all)
	return sb.String()
}

// RenderChanged produces the text a task write returns: only the rows the
// write touched, then the whole ledger's status counts. Echoing the full
// ledger on every write costs a coordinator with hundreds of rows the whole
// ledger per call; the touched rows carry the handles the caller needs next,
// and task_list serves the rest. all is the ledger listed after the write,
// so every handle shown is the current one.
func RenderChanged(verb string, all []Task, changed func(Task) bool) string {
	var sb strings.Builder
	var rows []Task
	for _, t := range all {
		if changed(t) {
			rows = append(rows, t)
		}
	}
	fmt.Fprintf(&sb, "%s %d task(s):\n", verb, len(rows))
	for _, t := range rows {
		writeRow(&sb, t, 0)
	}
	writeCounts(&sb, "ledger: ", all)
	return sb.String()
}

func writeRow(sb *strings.Builder, t Task, depth int) {
	fmt.Fprintf(sb, "%s%s %s %s", strings.Repeat("  ", depth), t.Handle, icon(t.Status), t.Content)
	if t.Name != "" {
		fmt.Fprintf(sb, " [%s]", t.Name)
	}
	if t.Assignee != "" {
		fmt.Fprintf(sb, " [@%s]", t.Assignee)
	}
	if t.Status == StatusDropped && t.DropReason != "" {
		fmt.Fprintf(sb, " (dropped: %s)", t.DropReason)
	}
	sb.WriteByte('\n')
}

func writeCounts(sb *strings.Builder, label string, all []Task) {
	counts := map[Status]int{}
	for _, t := range all {
		counts[t.Status]++
	}
	fmt.Fprintf(sb, "[%s%d pending, %d in_progress, %d blocked, %d completed, %d failed, %d orphaned, %d dropped]",
		label, counts[StatusPending], counts[StatusInProgress], counts[StatusBlocked],
		counts[StatusCompleted], counts[StatusFailed], counts[StatusOrphaned], counts[StatusDropped])
}
