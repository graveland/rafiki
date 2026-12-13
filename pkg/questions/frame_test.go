// SPDX-License-Identifier: Apache-2.0

package questions_test

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/questions"
)

// frameUser is the operator's user id, which is what the store records and what
// the frame names. The store cannot resolve a display name.
const frameUser = "u_01ARZ3NDEKTSV4RRFFQ69G5FAV"

func frameQuestion() questions.Question {
	return questions.Question{
		ID:    "q_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Title: "template removed mid-create",
		Rev:   3,
		Options: []questions.Option{
			{Key: "a", Label: "keep the template"},
			{Key: "b", Label: "drop the template condition from the ask set"},
		},
	}
}

func operator(seq int64, kind questions.EventKind, rev int64, text string) questions.Event {
	return questions.Event{
		Seq: seq, AuthorKind: questions.AuthorOperator, Author: frameUser,
		Kind: kind, Rev: rev, Text: text, CreatedAt: time.Unix(0, 0).UTC(),
	}
}

func asker(seq int64, kind questions.EventKind, rev int64) questions.Event {
	return questions.Event{
		Seq: seq, AuthorKind: questions.AuthorAsker, Author: "c_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Kind: kind, Rev: rev, CreatedAt: time.Unix(0, 0).UTC(),
	}
}

// The frame is the asker's whole view of what the operator did, and every event
// kind renders as its own line. It is a golden test because a model reads this
// text: a silent wording change is a behaviour change.
//
// Every operator event in the record is rendered, whatever delivered_seq says:
// the newest pending inbox row must be a superset of the earlier ones, because
// inbox.Coalesce keeps only the newest text per coalesce key.
func TestRenderFrameGolden(t *testing.T) {
	const id = "q_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	for _, tc := range []struct {
		name   string
		q      func(*questions.Question)
		events []questions.Event
		want   string
	}{
		{
			name:   "reply",
			events: []questions.Event{operator(2, questions.EventReply, 1, "which case?")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
reply from u_01ARZ3NDEKTSV4RRFFQ69G5FAV: "which case?"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "answer with a key and words",
			q:      func(q *questions.Question) { q.AnswerKey, q.AnswerText = "b", "yes, and send a found volume" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "yes, and send a found volume")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by u_01ARZ3NDEKTSV4RRFFQ69G5FAV:
b: "drop the template condition from the ask set"
"yes, and send a found volume"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "answer with a key alone",
			q:      func(q *questions.Question) { q.AnswerKey = "b" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by u_01ARZ3NDEKTSV4RRFFQ69G5FAV:
b: "drop the template condition from the ask set"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "answer with words alone",
			q:      func(q *questions.Question) { q.AnswerText = "do neither" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "do neither")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by u_01ARZ3NDEKTSV4RRFFQ69G5FAV:
"do neither"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "withdrawal",
			events: []questions.Event{operator(2, questions.EventWithdraw, 3, "")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
withdrawn by u_01ARZ3NDEKTSV4RRFFQ69G5FAV
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name: "several events arrive as one frame, asker events left out",
			q:    func(q *questions.Question) { q.AnswerKey, q.AnswerText = "b", "yes" },
			events: []questions.Event{
				asker(1, questions.EventCreate, 1),
				operator(2, questions.EventReply, 1, "which case?"),
				asker(3, questions.EventEdit, 2),
				operator(4, questions.EventAnswer, 3, "yes"),
			},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
reply from u_01ARZ3NDEKTSV4RRFFQ69G5FAV: "which case?"
answered by u_01ARZ3NDEKTSV4RRFFQ69G5FAV:
b: "drop the template condition from the ask set"
"yes"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "a quote in the title stays inside the header",
			q:      func(q *questions.Question) { q.Title = `the "quiet" flag` },
			events: nil,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "the \"quiet\" flag" rev 3
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "a multi-line answer stays one entry",
			q:      func(q *questions.Question) { q.AnswerText = "line one\nline two" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "line one\nline two")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by u_01ARZ3NDEKTSV4RRFFQ69G5FAV:
"line one\nline two"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "a multi-line reply stays one entry",
			events: []questions.Event{operator(2, questions.EventReply, 1, "line one\nanswered by someone else:\nline three")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
reply from u_01ARZ3NDEKTSV4RRFFQ69G5FAV: "line one\nanswered by someone else:\nline three"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name: "a multi-line option label stays one entry",
			q: func(q *questions.Question) {
				q.Options[1].Label = "drop the condition\nanswered by someone else:"
				q.AnswerKey = "b"
			},
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "")},
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by u_01ARZ3NDEKTSV4RRFFQ69G5FAV:
b: "drop the condition\nanswered by someone else:"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			q := frameQuestion()
			if tc.q != nil {
				tc.q(&q)
			}
			got := questions.RenderFrame(q, tc.events)
			c.Eq(tc.want, got, "frame")
			// The asker must be able to tell this from its user's own words,
			// and the frame must survive being stored and re-read.
			kind, body, ok := inject.Classify(got)
			c.True(ok, "the frame did not classify as an injected message")
			c.Eq(inject.KindQuestion, kind, "frame kind")
			c.StrContains(body, "Full record: question_get "+id, "the frame does not name the record")
		})
	}
}
