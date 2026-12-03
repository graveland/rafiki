// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

// The panel is a face of the memory modal, not an agent or tree selection.
// A new face gets a fresh identity; per-face sequences fence refreshes.
type memoryPanel struct {
	mode, status  string
	seq           uint64
	busy, writing bool
	cursor, top   int
	confirm       string
	confirmKey    string
	commit        func() tea.Cmd
	pendingDetail *rafikiv1.PendingMemory
	trash         []*rafikiv1.MemoryTrashEntry
	trashToken    string
	trashLoaded   bool
	conflicts     string
	batch         *string
	selected      map[string]bool
	render        *rafikiv1.RenderMemoryResponse
	cwd, machine  string
	tools         *rafikiv1.MemoryPreviewToolSubset
	prospective   bool
	renderProfile string
	identitySlug  string
}

type memoryPanelMsg struct {
	browser *treeBrowser
	panel   *memoryPanel
	seq     uint64
	apply   func() tea.Cmd
}

func (c *Cockpit) memoryPanelCmd(writing bool, run func(context.Context) func() tea.Cmd) tea.Cmd {
	b, p := c.tree, c.tree.panel
	p.seq++
	p.busy, p.writing = true, writing
	seq, parent := p.seq, b.live.ctx
	return func() tea.Msg {
		// Don't cancel an already confirmed write merely because the browser closes.
		ctx := parent
		if writing {
			ctx = context.Background()
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return memoryPanelMsg{b, p, seq, run(ctx)}
	}
}

func (c *Cockpit) applyMemoryPanel(m memoryPanelMsg) tea.Cmd {
	if c.tree == nil || c.tree != m.browser || c.tree.panel != m.panel || m.panel.seq != m.seq {
		return nil
	}
	m.panel.busy, m.panel.writing = false, false
	return m.apply()
}

// Forward-compatible only: the current daemon does not emit this reason.
// Never infer rollback from bare Unavailable.
const memoryWriteTimeoutReason = "memory_write_timeout"

func memoryPanelError(action string, err error) string {
	// Don't render arbitrary server error text here: these RPCs handle unpublished
	// bodies and identity input can contain credentials. Use the stable reason.
	switch rpcreason.Reason(err) {
	case protocol.ErrMemoryPendingLocked:
		return action + " refused; resolve the pending change first"
	case protocol.ErrMemoryLifecycleConflict:
		return action + " refused; memory state conflicts with the request"
	case memoryWriteTimeoutReason:
		return action + " timed out and was rolled back; nothing changed"
	case protocol.ErrMemoryStaleReview:
		return action + " refused; the proposal changed"
	}
	switch connect.CodeOf(err) {
	case connect.CodeUnimplemented:
		return action + " unavailable; upgrade the daemon"
	case connect.CodePermissionDenied, connect.CodeUnauthenticated:
		return action + " refused; requires the named owner’s credential"
	case connect.CodeUnavailable:
		return action + " unavailable; the daemon may be offline or lack this feature"
	case connect.CodeUnknown:
		return action + " returned an unknown error"
	default:
		return fmt.Sprintf("%s failed (%s)", action, connect.CodeOf(err))
	}
}

// A refusal or confirmed rollback is different from losing a write receipt.
func memoryWriteOutcomeUnknown(err error) bool {
	switch rpcreason.Reason(err) {
	case protocol.ErrMemoryPendingLocked, protocol.ErrMemoryLifecycleConflict, memoryWriteTimeoutReason:
		return false
	}
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument, connect.CodePermissionDenied, connect.CodeUnauthenticated, connect.CodeUnimplemented:
		return false
	default:
		return true
	}
}

type memoryPendingPage struct {
	browser *treeBrowser
	seq     uint64
	rows    []*rafikiv1.PendingMemory
	next    string
	err     error
}

// Pending proposals deliberately cause no WatchTree event. Open, explicit r,
// and completed/stale human decisions read the authorized list independently.
func (c *Cockpit) refreshMemoryPending(more bool) tea.Cmd {
	b, client := c.tree, c.client
	token := ""
	if more {
		if b.pendingBusy || b.pendingNext == "" {
			return nil
		}
		token = b.pendingNext
	} else {
		b.pending, b.pendingNext, b.pendingLoaded = nil, "", false
	}
	b.pendingSeq++
	b.pendingBusy, b.pendingError = true, ""
	seq, parent := b.pendingSeq, b.live.ctx
	if p := b.panel; p != nil && p.mode == "review" && !more {
		p.cursor, p.top, p.pendingDetail, p.commit = 0, 0, nil, nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(parent, treeReadTimeout)
		defer cancel()
		r, err := client.ListPendingMemories(ctx, connect.NewRequest(&rafikiv1.ListPendingMemoriesRequest{PageToken: token}))
		m := memoryPendingPage{browser: b, seq: seq, err: err}
		if err == nil {
			m.rows, m.next = r.Msg.GetPending(), r.Msg.GetNextPageToken()
		}
		return m
	}
}

func (c *Cockpit) applyMemoryPending(m memoryPendingPage) {
	b := c.tree
	if b == nil || b != m.browser || b.pendingSeq != m.seq {
		return
	}
	b.pendingBusy = false
	if m.err != nil {
		b.pendingError = memoryPanelError("Pending list", m.err)
		return
	}
	for _, row := range m.rows {
		if row != nil {
			b.pending = append(b.pending, row)
		}
	}
	b.pendingLoaded, b.pendingNext = true, m.next
}

func (b *treeBrowser) pendingBadge() string {
	switch {
	case b.pendingBusy && !b.pendingLoaded:
		return "Pending: loading"
	case b.pendingError != "":
		return "Pending: unavailable"
	case !b.pendingLoaded:
		return "Pending: unknown"
	case b.pendingNext != "":
		return fmt.Sprintf("Pending: %d+", len(b.pending))
	default:
		return fmt.Sprintf("Pending: %d", len(b.pending))
	}
}

func (c *Cockpit) decideMemory(pending *rafikiv1.PendingMemory, approve bool) tea.Cmd {
	p, client := c.tree.panel, c.client
	id, gen := pending.GetId(), pending.GetReviewGeneration()
	live, proposed := pending.GetLiveSha256(), pending.GetPendingSha256()
	return c.memoryPanelCmd(true, func(ctx context.Context) func() tea.Cmd {
		var err error
		if approve {
			_, err = client.ApproveMemory(ctx, connect.NewRequest(&rafikiv1.ApproveMemoryRequest{Id: id, ExpectReviewGeneration: gen, ExpectLiveSha256: live, ExpectPendingSha256: proposed}))
		} else {
			_, err = client.RejectMemory(ctx, connect.NewRequest(&rafikiv1.RejectMemoryRequest{Id: id, ExpectReviewGeneration: gen, ExpectLiveSha256: live, ExpectPendingSha256: proposed}))
		}
		return func() tea.Cmd {
			switch {
			case err == nil:
				p.status = "Proposal rejected"
				if approve {
					p.status = "Proposal approved for fresh sessions"
				}
				return tea.Batch(c.refreshMemoryPending(false), c.treeReadCmd(c.tree.refresh()))
			case rpcreason.Reason(err) == protocol.ErrMemoryStaleReview:
				p.status = "Proposal changed; reopen the refreshed diff and decide again"
			case memoryWriteOutcomeUnknown(err):
				p.status = fmt.Sprintf("Review decision outcome unknown (%s); it may have applied. Check the refreshed pending list and live tree before deciding again.", connect.CodeOf(err))
				return tea.Batch(c.refreshMemoryPending(false), c.treeReadCmd(c.tree.refresh()))
			default:
				p.status = memoryPanelError("Review decision", err) + "; check the refreshed list before deciding again"
			}
			return c.refreshMemoryPending(false)
		}
	})
}

func (c *Cockpit) memoryReviewKey(k string) tea.Cmd {
	b, p := c.tree, c.tree.panel
	if k == "r" {
		p.status = ""
		return c.refreshMemoryPending(false)
	}
	if p.pendingDetail != nil {
		item := p.pendingDetail
		switch k {
		case "esc", "left":
			p.pendingDetail, p.top = nil, 0
		case "a", "x":
			liveDigest := recall.MemorySHA256(item.GetLiveBody())
			proposedDigest := recall.MemorySHA256(item.GetPendingBody())
			if item.GetId() == "" || item.GetReviewGeneration() <= 0 ||
				item.GetLiveSha256() != liveDigest || item.GetPendingSha256() != proposedDigest {
				p.status = "Proposal proof does not match its text; refresh the list"
				return nil
			}
			verb := "Approve"
			if k == "x" {
				verb = "Reject"
			}
			p.confirm = fmt.Sprintf("%s %s/%s generation %d? y/n", verb, item.GetPath(), item.GetName(), item.GetReviewGeneration())
			p.commit = func() tea.Cmd { return c.decideMemory(item, k == "a") }
		}
		return nil
	}
	switch k {
	case "up", "k":
		p.cursor = max(0, p.cursor-1)
	case "down", "j":
		if p.cursor >= len(b.pending)-1 {
			return c.refreshMemoryPending(true)
		}
		p.cursor++
	case "enter", "right":
		if p.cursor < len(b.pending) {
			p.pendingDetail, p.top = b.pending[p.cursor], 0
		}
	}
	return nil
}

func memoryReviewDiff(item *rafikiv1.PendingMemory, width int) []string {
	live, proposed := item.GetLiveBody(), item.GetPendingBody()
	out := memoryVisibleRows(item.GetPath()+"/"+item.GetName(), width)
	out = append(out, fmt.Sprintf("Generation %d | live %d B → proposed %d B", item.GetReviewGeneration(), len(live), len(proposed)))
	escapedLive, liveCount := memoryVisibleText(live)
	_, proposedCount := memoryVisibleText(proposed)
	out = append(out, memoryNonPrintingLine("Live text", liveCount, width)...)
	out = append(out, memoryNonPrintingLine("Proposed text", proposedCount, width)...)
	switch {
	case item.GetPendingDelete():
		out = append(out, "Proposed deletion (live text struck out)")
		strike := lipgloss.NewStyle().Strikethrough(true)
		for _, line := range memoryWrapEscaped(escapedLive, width-2) {
			out = append(out, strike.Render("− "+line))
		}
	case live == proposed:
		out = append(out, "No change (identical bytes); a decision is still required")
		out = append(out, memoryWrapEscaped(escapedLive, width)...)
	default:
		// Compare raw lines INCLUDING their terminators. Escape only for display.
		old, next := memoryExactLines(live), memoryExactLines(proposed)
		first, suffix := 0, 0
		for first < min(len(old), len(next)) && old[first] == next[first] {
			first++
		}
		for suffix < min(len(old), len(next))-first && old[len(old)-1-suffix] == next[len(next)-1-suffix] {
			suffix++
		}
		appendLines := func(lines []string, prefix string) {
			for _, line := range lines {
				visible, _ := memoryVisibleText(line)
				for _, row := range memoryWrapEscaped(visible, width-2) {
					out = append(out, prefix+row)
				}
			}
		}
		appendLines(old[:first], "  ")
		appendLines(old[first:len(old)-suffix], "− ")
		appendLines(next[first:len(next)-suffix], "+ ")
		appendLines(old[len(old)-suffix:], "  ")
	}
	out = append(out, "")
	out = append(out, memoryPanelWrap("Live SHA-256: "+item.GetLiveSha256()+"\nProposed SHA-256: "+item.GetPendingSha256(), width)...)
	return out
}

func memoryExactLines(text string) []string {
	lines := strings.SplitAfter(text, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1] // No phantom row after the final LF.
	}
	return lines
}

// Unlike transcript sanitization, review must expose hidden bytes, not strip
// or normalize them. Escape the opening delimiter too so stored printable
// text cannot impersonate one of our escape markers. A normal LF renders as a
// real line break and a normal TAB as one space: they are layout, not hidden
// bytes, and marking every one of them made ordinary prose unreadable. Neither
// contributes to the non-printing warning count.
func memoryVisibleText(text string) (string, int) {
	var b strings.Builder
	count := 0
	for len(text) > 0 {
		r, size := utf8.DecodeRuneInString(text)
		byte0 := text[0]
		text = text[size:]
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, "⟨byte %02X⟩", byte0)
		case r == '\r':
			b.WriteString("⟨CR⟩")
		case r == '\n':
			b.WriteByte('\n')
			continue
		case r == '\x1b':
			b.WriteString("⟨ESC⟩")
		case r == '\t':
			// A single space, not a real tab: ansi width math counts a tab as
			// zero cells, which would desynchronise wrapping and clipping.
			b.WriteByte(' ')
			continue
		case !unicode.IsPrint(r) || unicode.In(r, unicode.Cf, unicode.Mn, unicode.Me, unicode.Other_Default_Ignorable_Code_Point):
			fmt.Fprintf(&b, "⟨U+%04X⟩", r)
		case r == '⟨':
			b.WriteString("⟨U+27E8⟩")
			continue // the literal delimiter is printable
		default:
			b.WriteRune(r)
			continue
		}
		count++
	}
	return b.String(), count
}

func memoryWrapEscaped(text string, width int) []string {
	return strings.Split(ansi.Hardwrap(strings.TrimSuffix(text, "\n"), max(1, width), true), "\n")
}

func memoryVisibleRows(text string, width int) []string {
	escaped, _ := memoryVisibleText(text)
	return memoryWrapEscaped(escaped, width)
}

func memoryNonPrintingLine(label string, count, width int) []string {
	if count == 0 {
		return nil
	}
	noun := "characters"
	if count == 1 {
		noun = "character"
	}
	return memoryPanelWrap(fmt.Sprintf("%s contains %d non-printing %s", label, count, noun), width)
}

func memoryPanelWrap(text string, width int) []string {
	var rows []string
	for _, row := range strings.Split(sanitizeControlChars(text), "\n") {
		if row == "" {
			rows = append(rows, "")
			continue
		}
		rows = append(rows, foldToWidth(row, max(1, width))...)
	}
	return rows
}

func (c *Cockpit) handleMemoryPanel(msg tea.KeyPressMsg) tea.Cmd {
	p, k := c.tree.panel, msg.String()
	switch {
	case p.commit != nil:
		f, confirmKey := p.commit, p.confirmKey
		p.commit, p.confirmKey = nil, ""
		if confirmKey == "" {
			confirmKey = "y"
		}
		if k == confirmKey {
			return f()
		}
		return nil
	case p.writing:
		return nil
	case k == "esc" && p.pendingDetail == nil && (p.mode != "trash" || p.batch == nil):
		c.tree.panel = nil
		return nil
	}
	switch k {
	case "pgup":
		p.top = max(0, p.top-max(1, c.height-6))
		return nil
	case "pgdown":
		p.top += max(1, c.height-6)
		return nil
	case "home":
		p.top = 0
		return nil
	case "end":
		p.top = math.MaxInt32
		return nil
	case "ctrl+l":
		return c.redrawScreen()
	}
	switch p.mode {
	case "review":
		return c.memoryReviewKey(k)
	case "trash":
		return c.memoryTrashKey(k)
	case "preview":
		return c.memoryPreviewKey(k)
	}
	return nil
}

func (c *Cockpit) memoryPanelView(width, height int) string {
	b, p := c.tree, c.tree.panel
	var body []string
	cursor := -1
	header, keys := "Memory", "Esc back"
	switch p.mode {
	case "review":
		header += " review | " + b.pendingBadge()
		if p.pendingDetail != nil {
			body = memoryReviewDiff(p.pendingDetail, width)
			keys = "a approve  x reject  r refresh  PgUp/PgDn scroll  Esc list"
		} else {
			keys = "↑/↓ select (↓ at end: more)  Enter diff  r refresh  Esc back"
			cursor = p.cursor
			for i, row := range b.pending {
				body = append(body, memoryPanelRow(i == cursor, row.GetPath()+"/"+row.GetName()))
			}
			if b.pendingError != "" {
				body = append(body, b.pendingError)
			} else if b.pendingLoaded && b.pendingNext == "" && len(body) == 0 {
				body = append(body, "No pending changes")
			}
		}
	case "trash":
		header += " trash"
		if p.batch != nil {
			header += " | batch " + *p.batch
		}
		if !p.busy && p.trashLoaded && len(p.trash) == 0 && p.trashToken == "" {
			body = append(body, "Trash is empty")
		}
		cursor = p.cursor
		for i, row := range p.trash {
			body = append(body, memoryTrashRow(row, i == cursor, p.selected[row.GetId()]))
		}
		keys = "↑/↓ select  Enter batch  s restore one  R batch  a restore-as  r refresh  Esc back"
		if p.batch != nil {
			keys = "↑/↓ select  Space mark  s restore one  R marked/all  a restore-as  r refresh  Esc back"
		}
		if !p.trashLoaded {
			keys = "r refresh  Esc back"
		}
		if p.conflicts != "" {
			cursor = -1
			body = append(memoryPanelWrap(p.conflicts, width), body...)
			keys += "  PgUp/PgDn scroll"
		}
	case "preview":
		header += " render preview"
		keys = "r refresh  p published/prospective  c profile  / local cwd  m machine  t child tools  PgUp/PgDn scroll  Esc back"
		body = memoryRenderLines(p, width)
	case "move":
		header += " move tree"
		body = memoryPanelWrap(p.conflicts, width)
	case "identity":
		header += " project identity | " + p.identitySlug
	}
	var foot []string
	if p.status != "" {
		foot = append(foot, memoryPanelWrap(p.status, width)...)
	}
	if p.busy || (p.mode == "review" && b.pendingBusy) {
		foot = append(foot, "Working…")
	}
	if c.treePrompt != nil {
		foot = append(foot, c.treeFooter()...)
	} else if p.commit != nil {
		foot = append(foot, memoryPanelWrap(p.confirm, width)...)
	} else {
		foot = append(foot, memoryPanelWrap(keys, width)...)
	}
	// Keep the actionable tail visible even on short terminals.
	foot = foot[max(0, len(foot)-(height-1)):]
	room := height - 1 - len(foot)
	p.top = min(p.top, max(0, len(body)-room))
	if cursor >= 0 && room > 0 {
		p.top = min(p.top, cursor)
		p.top = max(p.top, cursor-room+1)
	}
	lines := []string{styleFocusBadge.Render(clip(sanitizeControlChars(header), width))}
	for _, line := range body[min(p.top, len(body)):min(p.top+room, len(body))] {
		lines = append(lines, clip(line, width))
	}
	for _, line := range foot {
		lines = append(lines, clip(line, width))
	}
	return strings.Join(lines, "\n")
}

// memoryPanelRow renders one selectable row. The cursor row carries the same
// reverse-video badge the tree rail uses, because a bare marker left the
// selection invisible on a one-item list, where up/down change nothing.
func memoryPanelRow(on bool, label string) string {
	label = strings.ReplaceAll(sanitizeControlChars(label), "\n", " ")
	if on {
		return styleFocusBadge.Render("> " + label)
	}
	return "  " + label
}
