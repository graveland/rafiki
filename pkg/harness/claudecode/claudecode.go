// Package claudecode is Claude Code's own view of the content it wrote: which
// text blocks in a user message are its injected reminders, and which of those
// reminders are false once the history is replayed under another harness.
//
// It is the only code that knows the wrapper's shape. It must not import
// pkg/harness: pkg/harness wraps this package's Harness and Replayer in its own
// interfaces.
package claudecode

import (
	"slices"
	"strings"

	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
)

// The wrapper Claude Code puts around every reminder it injects into a user
// message, and the opening of the one reminder that describes the running model
// rather than the conversation — true only where Claude Code itself runs.
const (
	open          = "<system-reminder>\n"
	closeTag      = "\n</system-reminder>"
	modelReminder = "You are powered by the model named "
)

// compactionSummaryOpening is how Claude Code's compaction summary begins. The
// summary is one text block of the first user message after a compaction,
// after any reminders Claude Code puts ahead of it in the same message.
const compactionSummaryOpening = "This session is being continued from a previous conversation"

// skillOpening is how the text of a skill begins that Claude Code puts into a user
// message after the Skill tool ran. The skill's directory and an empty line follow.
const skillOpening = "Base directory for this skill: "

// IsReminder reports whether s is exactly one Claude Code reminder: open + body
// + closeTag, optionally followed by one "\n".
func IsReminder(s string) bool {
	_, ok := body(s)
	return ok
}

// IsCompactionSummary reports whether s is Claude Code's compaction summary.
// It matches the opening only, at the start of the block: a user quoting the
// phrase mid-sentence is not a summary.
func IsCompactionSummary(s string) bool {
	return strings.HasPrefix(strings.TrimLeft(s, " \t\r\n"), compactionSummaryOpening)
}

// IsSkill reports whether s is the text of a skill as Claude Code loads it: the
// opening, an absolute directory, and an empty line.
func IsSkill(s string) bool {
	rest, ok := strings.CutPrefix(s, skillOpening)
	if !ok {
		return false
	}
	dir, _, ok := strings.Cut(rest, "\n\n")
	return ok && strings.HasPrefix(dir, "/") && !strings.Contains(dir, "\n")
}

// Harness is Claude Code's view of its own content.
type Harness struct{}

// body returns s's reminder body and whether s is exactly a reminder:
// open + body + closeTag, optionally followed by one "\n". A body that itself
// carries a closing tag, or an opening tag on a line of its own, is a near-miss,
// never a reminder: text the user wrote could sit between two reminders. An
// opening tag inside a line is prose, because the project instructions a
// reminder carries may name the tag.
func body(s string) (string, bool) {
	if strings.HasSuffix(s, "\n") && strings.HasSuffix(strings.TrimSuffix(s, "\n"), closeTag) {
		s = strings.TrimSuffix(s, "\n")
	}
	if !strings.HasPrefix(s, open) || !strings.HasSuffix(s, closeTag) {
		return "", false
	}
	if len(s) < len(open)+len(closeTag) {
		return "", false
	}
	b := s[len(open) : len(s)-len(closeTag)]
	if strings.HasPrefix(b, open) || strings.Contains(b, "\n"+open) || strings.Contains(b, "</system-reminder>") {
		return "", false
	}
	return b, true
}

// Mark marks every top-level text block of a user message that is exactly a
// reminder, the compaction summary, and the text of a skill. Nothing is dropped, no block is
// reordered, and m is not written to: the returned message carries a new
// Content slice.
//
// The summary is marked here, and not only by capture's compaction_summary
// root, because a summary stored without that kind is still Claude Code's
// words rather than the user's.
func (Harness) Mark(m msg.Message) msg.Message {
	if m.Role != msg.User {
		return m
	}
	blocks := slices.Clone(m.Content)
	for i, b := range blocks {
		t, ok := b.(msg.Text)
		if !ok {
			continue
		}
		switch {
		case IsReminder(t.Text):
			t.Injected = true
			t.InjectedKind = string(inject.KindClaudeReminder)
			blocks[i] = t
		case IsCompactionSummary(t.Text):
			t.Injected = true
			t.InjectedKind = string(inject.KindCompactionSummary)
			blocks[i] = t
		case IsSkill(t.Text):
			t.Injected = true
			t.InjectedKind = string(inject.KindSkill)
			blocks[i] = t
		}
	}
	m.Content = blocks
	return m
}

// ForeignReplay marks m and drops the model reminder, which is false in a run
// under another harness. It never empties a message: if every block would be
// dropped, nothing is.
func (h Harness) ForeignReplay(m msg.Message) msg.Message {
	marked := h.Mark(m)
	kept := make([]msg.Block, 0, len(marked.Content))
	for _, b := range marked.Content {
		if t, ok := b.(msg.Text); ok && t.Injected {
			if bd, ok := body(t.Text); ok && strings.HasPrefix(bd, modelReminder) {
				continue
			}
		}
		kept = append(kept, b)
	}
	if len(kept) == 0 {
		return marked
	}
	marked.Content = kept
	return marked
}

// Unwrap returns a reminder's body for display, and any other text unchanged.
func (Harness) Unwrap(t msg.Text) string {
	if b, ok := body(t.Text); ok {
		return b
	}
	return t.Text
}
