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
// every operator event after since, so a frame delivered late (after a crash,
// or on catch-up) still carries the whole of what the asker has missed. Since
// is the record's DeliveredSeq; asker events are never rendered, because the
// asker wrote them.
//
//	<rafiki-event source="question">
//	q_01... "template removed mid-create" rev 3
//	answered by brent:
//	b: drop the template condition from the ask set
//	"yes, and send a found volume to its cluster's metadata"
//	Full record: question_get q_01...
//	</rafiki-event>
//
// Text is quoted with %q, so a body carrying newlines stays one entry and
// cannot imitate the frame's own lines.
func RenderFrame(q Question, events []Event, since int64) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %q rev %d", q.ID, q.Title, q.Rev)
	for _, e := range events {
		if e.Seq <= since || e.AuthorKind != AuthorOperator {
			continue
		}
		b.WriteString("\n")
		switch e.Kind {
		case EventAnswer:
			fmt.Fprintf(&b, "answered by %s:", e.Author)
			if q.AnswerKey != "" {
				b.WriteString("\n")
				if label, ok := optionLabel(q.Options, q.AnswerKey); ok {
					fmt.Fprintf(&b, "%s: %s", q.AnswerKey, label)
				} else {
					b.WriteString(q.AnswerKey)
				}
			}
			if q.AnswerText != "" {
				b.WriteString("\n")
				fmt.Fprintf(&b, "%q", q.AnswerText)
			}
		case EventReply:
			fmt.Fprintf(&b, "reply from %s: %s", e.Author, e.Text)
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
