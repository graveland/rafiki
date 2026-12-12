// SPDX-License-Identifier: Apache-2.0

package questions_test

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/questions"
)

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
		Seq: seq, AuthorKind: questions.AuthorOperator, Author: "brent",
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
func TestRenderFrameGolden(t *testing.T) {
	const id = "q_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	for _, tc := range []struct {
		name   string
		q      func(*questions.Question)
		events []questions.Event
		since  int64
		want   string
	}{
		{
			name:   "reply",
			events: []questions.Event{operator(2, questions.EventReply, 1, "which case?")},
			since:  1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
reply from brent: which case?
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "answer with a key and words",
			q:      func(q *questions.Question) { q.AnswerKey, q.AnswerText = "b", "yes, and send a found volume" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "yes, and send a found volume")},
			since:  1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by brent:
b: drop the template condition from the ask set
"yes, and send a found volume"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "answer with a key alone",
			q:      func(q *questions.Question) { q.AnswerKey = "b" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "")},
			since:  1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by brent:
b: drop the template condition from the ask set
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "answer with words alone",
			q:      func(q *questions.Question) { q.AnswerText = "do neither" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "do neither")},
			since:  1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by brent:
"do neither"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "withdrawal",
			events: []questions.Event{operator(2, questions.EventWithdraw, 3, "")},
			since:  1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
withdrawn by brent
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
			since: 1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
reply from brent: which case?
answered by brent:
b: drop the template condition from the ask set
"yes"
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "already delivered events are left out",
			events: []questions.Event{operator(2, questions.EventReply, 1, "already seen")},
			since:  2,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "a quote in the title stays inside the header",
			q:      func(q *questions.Question) { q.Title = `the "quiet" flag` },
			events: nil,
			since:  0,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "the \"quiet\" flag" rev 3
Full record: question_get q_01ARZ3NDEKTSV4RRFFQ69G5FAV
</rafiki-event>`,
		},
		{
			name:   "a multi-line answer stays one entry",
			q:      func(q *questions.Question) { q.AnswerText = "line one\nline two" },
			events: []questions.Event{operator(2, questions.EventAnswer, 3, "line one\nline two")},
			since:  1,
			want: `<rafiki-event source="question">
q_01ARZ3NDEKTSV4RRFFQ69G5FAV "template removed mid-create" rev 3
answered by brent:
"line one\nline two"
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
			got := questions.RenderFrame(q, tc.events, tc.since)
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
