// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// noteEventSource is the event-buffer source a note rides. It is the
// inject.KindNote spelling, so delivery wraps the fragment in a "note" envelope
// (buildInjectionFrame) and the recipient's transcript marks it injected rather
// than reading it as user speech. One source per concern also keeps a target's
// notes in their own coalesced batch, apart from subagent settles and budget
// warnings.
const noteEventSource = string(inject.KindNote)

// noteFragment is the body the recipient's frame carries for one note. The
// sender is named because several senders' notes to one target coalesce into a
// single frame at delivery, and the id disambiguates two agents that share a
// name. An unnamed sender is identified by id alone rather than as "unnamed",
// which would be indistinguishable from a sender actually called that.
//
// The text is carried verbatim, but every continuation line is indented by two
// spaces. Delivery joins a batch of notes with "\n" (buildInjectionFrame), so a
// body containing a newline could otherwise write a line that begins at column
// 0 with "from <name> (<id>): " and pass itself off as another agent's note; an
// indented line cannot, while a reader still sees the body unchanged.
func noteFragment(senderName, senderID, text string) string {
	header := fmt.Sprintf("from %s: ", senderID)
	if senderName != "" {
		header = fmt.Sprintf("from %s (%s): ", senderName, senderID)
	}
	return indentContinuationLines(header + text)
}

// indentContinuationLines prefixes two spaces to every line of s after the
// first, leaving each line terminator exactly as it was written. The indentation
// is written only when a continuation actually follows, so a fragment never
// ends in whitespace that the sender did not type.
func indentContinuationLines(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 16)
	for i := 0; i < len(s); i++ {
		c := s[i]
		b.WriteByte(c)
		if i+1 >= len(s) {
			break
		}
		switch c {
		case '\n':
			b.WriteString("  ")
		case '\r':
			// A CRLF's LF writes the indent for that line; a lone CR is its own
			// line terminator and must be treated the same way.
			if s[i+1] != '\n' {
				b.WriteString("  ")
			}
		}
	}
	return b.String()
}

// Note queues senderID's note to targetID in targetID's durable inbox, in
// prompt mode, under the note source. It returns once the row is persisted:
// delivery is the inbox's job, and whether the recipient is idle, mid-turn or
// over budget is decided there (an idle recipient is woken, a budget breach
// holds the row rather than refusing it).
//
// The handler (pkg/connectapi's Note) refuses a non-child caller, a self
// address, an empty or oversized note, and every target the caller may not
// read. The read boundary and the zero-value refusals are enforced HERE as
// well, because the agent_note tool reaches this method directly (agentNoter)
// without passing through that handler: one predicate, two call sites, so the
// tool path cannot note a stranger's agent.
//
// The text is trimmed here rather than assumed trimmed, so the cap is checked
// against what is actually delivered and whitespace alone is not a note. The
// handler trims too; trimming twice is idempotent, and the wire behaviour is
// unchanged.
func (c *Controller) Note(ctx context.Context, senderID, targetID, text string) error {
	if c.evbuf == nil || c.inboxStore == nil {
		// Nothing durable to write to, and a note that reports success without
		// one would be lost silently.
		return errors.New("agent_note: the daemon has no durable inbox configured")
	}
	text = strings.TrimSpace(text)
	if senderID == "" || targetID == "" || text == "" {
		return errors.New("agent_note: sender, target and text are all required")
	}
	if len(text) > connectapi.MaxNoteBytes {
		return fmt.Errorf("agent_note: note exceeds the %d-byte cap", connectapi.MaxNoteBytes)
	}
	if senderID == targetID {
		return errors.New("agent_note: a note must name another agent")
	}
	// The read boundary is checked BEFORE the target is loaded, and it is the
	// same predicate the Connect handler's AuthorizeRead runs (canReadChild).
	// Loading first and refusing afterwards would make an unknown id answer
	// differently from a foreign owner and from an ownerless lineage, which is
	// an existence oracle a child must not have.
	if !c.canReadChild(senderID, targetID) {
		return &connectapi.ControllerError{
			Code:    protocol.ErrPermissionDenied,
			Message: fmt.Sprintf(notReadableText, targetID),
		}
	}
	target, ok := c.st.Get(targetID)
	if !ok {
		// Only reachable if the target is removed between the read check and this
		// load: canReadChild resolves a row, so a readable id that is gone is a
		// race, not an authorization answer.
		return &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + targetID,
		}
	}
	// A note does not resume anyone: an exited recipient would take the row into
	// an inbox no resume is coming for, so the sender is told now, while it can
	// still pick a live agent.
	if target.Status == protocol.StatusExited {
		return &connectapi.ControllerError{
			Code:    protocol.ErrChildExited,
			Message: "child has exited; a note does not resume it",
		}
	}
	var senderName string
	if sender, ok := c.st.Get(senderID); ok {
		senderName = sender.Name
	}

	// The pending check and the accept must not interleave: two notes from one
	// sender would otherwise both read an empty pending set and both land. See
	// Controller.noteMu.
	c.noteMu.Lock()
	defer c.noteMu.Unlock()

	rows, err := c.inboxStore.Pending(ctx, targetID)
	if err != nil {
		return fmt.Errorf("agent_note: read the target's pending rows: %w", err)
	}
	for _, row := range rows {
		if row.Source == noteEventSource && row.Key == senderID {
			return &connectapi.ControllerError{
				Code:    protocol.ErrNotePending,
				Message: "your previous note to this agent has not been delivered yet",
			}
		}
	}
	if err := c.evbuf.PushDurable(ctx, targetID, noteEventSource, senderID,
		noteFragment(senderName, senderID, text)); err != nil {
		return fmt.Errorf("agent_note: %w", err)
	}
	return nil
}
