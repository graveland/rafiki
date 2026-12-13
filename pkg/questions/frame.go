// SPDX-License-Identifier: Apache-2.0

package questions

import (
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/inject"
)

// RenderFrame renders the operator's side of a question as one injected
// message, for delivery to the asker.
//
// The frame is self-contained: it names the question, its current revision and
// EVERY operator event in the record, so a frame delivered late (after a crash,
// or on catch-up) still carries the whole of what the asker has been told.
// Asker events are never rendered, because the asker wrote them.
//
// It renders the whole operator side on every delivery, never a delta past the
// record's DeliveredSeq. Every pending inbox row for a question shares one
// coalesce key, and inbox.Coalesce keeps only the newest text per key, so a
// delta frame would silently drop an earlier operator reply the moment a
// second action landed while the first row was still pending. Rendering the
// whole side makes the newest pending frame a superset of every earlier one;
// DeliveredSeq keeps its own meaning, the highest operator event seq a
// delivered row carried.
//
//	<rafiki-event source="question">
//	q_01... "template removed mid-create" rev 3
//	answered by u_01...:
//	b: "drop the template condition from the ask set"
//	"yes, and send a found volume to its cluster's metadata"
//	Full record: question_get q_01...
//	</rafiki-event>
//
// The author is the operator's user id: the store cannot resolve a display
// name. The title, the option label, the answer text and every reply are
// quoted with %q, so free text carrying newlines stays one entry and cannot
// imitate the frame's own lines.
func RenderFrame(q Question, events []Event) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %q rev %d", q.ID, q.Title, q.Rev)
	for _, e := range events {
		if e.AuthorKind != AuthorOperator {
			continue
		}
		b.WriteString("\n")
		switch e.Kind {
		case EventAnswer:
			fmt.Fprintf(&b, "answered by %s:", e.Author)
			if q.AnswerKey != "" {
				b.WriteString("\n")
				if label, ok := optionLabel(q.Options, q.AnswerKey); ok {
					fmt.Fprintf(&b, "%s: %q", q.AnswerKey, label)
				} else {
					b.WriteString(q.AnswerKey)
				}
			}
			if q.AnswerText != "" {
				b.WriteString("\n")
				fmt.Fprintf(&b, "%q", q.AnswerText)
			}
		case EventReply:
			fmt.Fprintf(&b, "reply from %s: %q", e.Author, e.Text)
		case EventWithdraw:
			fmt.Fprintf(&b, "withdrawn by %s", e.Author)
		}
	}
	b.WriteString("\nFull record: question_get ")
	b.WriteString(q.ID)

	// KindQuestion is in inject's kind charset, so Render cannot fail here; a
	// frame that somehow could not be wrapped is returned unwrapped rather than
	// dropped, because losing the operator's words is the worse failure.
	frame, err := inject.Render(inject.KindQuestion, b.String())
	if err != nil {
		return b.String()
	}
	return frame
}

func optionLabel(options []Option, key string) (string, bool) {
	for _, o := range options {
		if o.Key == key {
			return o.Label, true
		}
	}
	return "", false
}
