// SPDX-License-Identifier: Apache-2.0

package questions_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/questions"
)

// fieldOf returns the ValidationError's field, failing the test when err is not
// one.
func fieldOf(c *assert.C, err error) string {
	var ve *questions.ValidationError
	if !errors.As(err, &ve) {
		c.Fail("expected a *questions.ValidationError, got %v", err)
		return ""
	}
	return ve.Field
}

func valid() questions.CreateInput {
	return questions.CreateInput{
		Ledger: "child.c_test",
		Title:  "a question",
		Body:   "what the answer depends on",
		Options: []questions.Option{
			{Key: "a", Label: "first", Detail: "why first"},
			{Key: "b", Label: "second"},
		},
		Recommended: "b",
		Reason:      "it costs less",
	}
}

func TestValidateAcceptsAWellFormedQuestion(t *testing.T) {
	c := assert.NewAborting(t)
	c.NoError(questions.Validate(valid()), "a well-formed question was refused")
}

// The caps are refused at one past the boundary, never truncated. Each case
// names the field it expects to be blamed.
func TestValidateRefusesEveryCapBoundary(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		mut   func(*questions.CreateInput)
	}{
		{"empty title", "title", func(in *questions.CreateInput) { in.Title = "" }},
		{"title at the limit", "", func(in *questions.CreateInput) { in.Title = strings.Repeat("t", 200) }},
		{"title one past", "title", func(in *questions.CreateInput) { in.Title = strings.Repeat("t", 201) }},
		{"title with a newline", "title", func(in *questions.CreateInput) { in.Title = "two\nlines" }},
		{"title with a carriage return", "title", func(in *questions.CreateInput) { in.Title = "two\rlines" }},
		{"title counted in runes not bytes", "", func(in *questions.CreateInput) {
			in.Title = strings.Repeat("é", 200) // 400 bytes, 200 runes
		}},
		{"empty body", "body", func(in *questions.CreateInput) { in.Body = "" }},
		{"body at the limit", "", func(in *questions.CreateInput) { in.Body = strings.Repeat("b", 16384) }},
		{"body one past", "body", func(in *questions.CreateInput) { in.Body = strings.Repeat("b", 16385) }},
		{"ten options", "", func(in *questions.CreateInput) { in.Options = optionsOf(10); in.Recommended = "" }},
		{"eleven options", "options", func(in *questions.CreateInput) { in.Options = optionsOf(11); in.Recommended = "" }},
		{"key at the limit", "", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "abc12345", Label: "l"}}
			in.Recommended = ""
		}},
		{"key one past", "options[0].key", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "abc123456", Label: "l"}}
			in.Recommended = ""
		}},
		{"empty key", "options[0].key", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "", Label: "l"}}
			in.Recommended = ""
		}},
		{"uppercase key", "options[0].key", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "A", Label: "l"}}
			in.Recommended = ""
		}},
		{"punctuated key", "options[0].key", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a-b", Label: "l"}}
			in.Recommended = ""
		}},
		{"duplicate key", "options[1].key", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a", Label: "l"}, {Key: "a", Label: "m"}}
			in.Recommended = ""
		}},
		{"empty label", "options[0].label", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a", Label: ""}}
			in.Recommended = ""
		}},
		{"label at the limit", "", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a", Label: strings.Repeat("l", 200)}}
			in.Recommended = ""
		}},
		{"label one past", "options[0].label", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a", Label: strings.Repeat("l", 201)}}
			in.Recommended = ""
		}},
		{"detail at the limit", "", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a", Label: "l", Detail: strings.Repeat("d", 4096)}}
			in.Recommended = ""
		}},
		{"detail one past", "options[0].detail", func(in *questions.CreateInput) {
			in.Options = []questions.Option{{Key: "a", Label: "l", Detail: strings.Repeat("d", 4097)}}
			in.Recommended = ""
		}},
		{"reason at the limit", "", func(in *questions.CreateInput) { in.Reason = strings.Repeat("r", 4096) }},
		{"reason one past", "reason", func(in *questions.CreateInput) { in.Reason = strings.Repeat("r", 4097) }},
		{"recommended names no option", "recommended", func(in *questions.CreateInput) { in.Recommended = "z" }},
		{"empty recommended is fine", "", func(in *questions.CreateInput) { in.Recommended = "" }},
		{"group_id and new_group together", "group_id", func(in *questions.CreateInput) {
			in.GroupID = "g_1"
			in.NewGroup = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			in := valid()
			tc.mut(&in)
			err := questions.Validate(in)
			if tc.field == "" {
				c.NoError(err, "%s: refused", tc.name)
				return
			}
			c.Error(err, "%s: accepted", tc.name)
			c.Eq(tc.field, fieldOf(c, err), "%s: blamed field", tc.name)
		})
	}
}

func optionsOf(n int) []questions.Option {
	out := make([]questions.Option, n)
	for i := range out {
		key := fmt.Sprintf("k%d", i)
		out[i] = questions.Option{Key: key, Label: "option " + key}
	}
	return out
}

func TestValidateUpdateAppliesTheSameCaps(t *testing.T) {
	c := assert.NewAborting(t)
	ok := questions.UpdateInput{Title: "t", Body: "b"}
	c.NoError(questions.ValidateUpdate(ok), "a minimal update was refused")

	err := questions.ValidateUpdate(questions.UpdateInput{Title: "", Body: "b"})
	c.Eq("title", fieldOf(c, err), "an empty title is refused on update too")

	err = questions.ValidateUpdate(questions.UpdateInput{
		Title: "t", Body: "b", Options: optionsOf(11),
	})
	c.Eq("options", fieldOf(c, err), "option count is capped on update too")
}

func TestValidateReplyCapsTheText(t *testing.T) {
	c := assert.NewAborting(t)
	c.Error(questions.ValidateReply(""), "an empty reply was accepted")
	c.NoError(questions.ValidateReply("hello"), "a reply was refused")
	c.NoError(questions.ValidateReply(strings.Repeat("r", 8192)), "a reply at the limit was refused")
	err := questions.ValidateReply(strings.Repeat("r", 8193))
	c.Eq("text", fieldOf(c, err), "a reply one past the limit")
}

func TestValidateAnswerNeedsAKeyOrWords(t *testing.T) {
	c := assert.NewAborting(t)
	options := []questions.Option{{Key: "a", Label: "first"}}

	c.NoError(questions.ValidateAnswer("a", "", options), "a key alone is an answer")
	c.NoError(questions.ValidateAnswer("", "words", options), "words alone are an answer")
	c.NoError(questions.ValidateAnswer("a", "words", options), "a key and words are an answer")

	c.Eq("answer", fieldOf(c, questions.ValidateAnswer("", "", options)), "neither")
	c.Eq("key", fieldOf(c, questions.ValidateAnswer("z", "", options)), "an option the question does not offer")
	c.Eq("text", fieldOf(c, questions.ValidateAnswer("", strings.Repeat("x", 8193), options)), "text one past the limit")
	c.NoError(questions.ValidateAnswer("", strings.Repeat("x", 8192), options), "text at the limit")
}

func TestValidationErrorNamesTheFieldWithoutEchoingTheValue(t *testing.T) {
	c := assert.NewAborting(t)
	secret := "sk-live-do-not-echo"
	err := questions.Validate(questions.CreateInput{Title: secret + "\n" + secret, Body: "b"})
	c.True(err != nil, "a multi-line title was accepted")
	c.NotStrContains(err.Error(), secret, "the refusal echoed the refused value")
	var ve *questions.ValidationError
	c.True(errors.As(err, &ve), "the refusal is not a ValidationError")
	c.Eq("title", ve.Field, "field")
}

func TestDeriveTurn(t *testing.T) {
	ev := func(seq int64, kind questions.AuthorKind, ek questions.EventKind) questions.Event {
		return questions.Event{Seq: seq, AuthorKind: kind, Kind: ek, Author: string(kind)}
	}
	for _, tc := range []struct {
		name   string
		state  questions.State
		events []questions.Event
		want   questions.Turn
	}{
		{
			name:  "no events waits on the operator",
			state: questions.StateOpen,
			want:  questions.TurnOperator,
		},
		{
			name:   "only the create waits on the operator",
			state:  questions.StateOpen,
			events: []questions.Event{ev(1, questions.AuthorAsker, questions.EventCreate)},
			want:   questions.TurnOperator,
		},
		{
			name:  "an operator reply flips to the asker",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorOperator, questions.EventReply),
			},
			want: questions.TurnAsker,
		},
		{
			name:  "an asker edit flips back to the operator",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorOperator, questions.EventReply),
				ev(3, questions.AuthorAsker, questions.EventEdit),
			},
			want: questions.TurnOperator,
		},
		{
			name:  "an asker reply flips back to the operator",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorOperator, questions.EventReply),
				ev(3, questions.AuthorAsker, questions.EventReply),
			},
			want: questions.TurnOperator,
		},
		{
			name:  "the later operator reply wins",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorAsker, questions.EventReply),
				ev(3, questions.AuthorOperator, questions.EventReply),
			},
			want: questions.TurnAsker,
		},
		{
			name:  "seq decides, not slice order",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(3, questions.AuthorOperator, questions.EventReply),
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorAsker, questions.EventReply),
			},
			want: questions.TurnAsker,
		},
		{
			name:  "an operator answer does not enter the derivation",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorOperator, questions.EventAnswer),
			},
			want: questions.TurnOperator,
		},
		{
			name:  "an operator withdrawal does not enter the derivation",
			state: questions.StateOpen,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorOperator, questions.EventWithdraw),
			},
			want: questions.TurnOperator,
		},
		{
			name:  "a final question has no turn",
			state: questions.StateAnswered,
			events: []questions.Event{
				ev(1, questions.AuthorAsker, questions.EventCreate),
				ev(2, questions.AuthorOperator, questions.EventReply),
			},
			want: questions.TurnOperator,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NewAborting(t).Eq(tc.want, questions.DeriveTurn(tc.state, tc.events), "turn")
		})
	}
}

func TestLatestOperatorSeq(t *testing.T) {
	c := assert.NewAborting(t)
	events := []questions.Event{
		{Seq: 1, AuthorKind: questions.AuthorAsker, Kind: questions.EventCreate},
		{Seq: 2, AuthorKind: questions.AuthorOperator, Kind: questions.EventReply},
		{Seq: 3, AuthorKind: questions.AuthorAsker, Kind: questions.EventReply},
		{Seq: 4, AuthorKind: questions.AuthorOperator, Kind: questions.EventReply},
	}
	c.Eq(int64(4), questions.LatestOperatorSeq(events), "the newest operator event")
	c.Eq(int64(0), questions.LatestOperatorSeq(nil), "no events")
	c.Eq(int64(0), questions.LatestOperatorSeq(events[:1]), "no operator events")
}

// A final question still reads TurnOperator because it is nobody's move, so the
// waiting predicate has to read the state too. This is the predicate every
// queue, badge and round check uses.
func TestAwaitingOperatorReadsTheStateAsWellAsTheTurn(t *testing.T) {
	c := assert.NewCollecting(t)
	c.True(questions.Question{State: questions.StateOpen, Turn: questions.TurnOperator}.AwaitingOperator(),
		"an open question on the operator's turn is waiting on the operator")
	c.False(questions.Question{State: questions.StateOpen, Turn: questions.TurnAsker}.AwaitingOperator(),
		"an open question on the asker's turn is not")
	c.False(questions.Question{State: questions.StateAnswered, Turn: questions.TurnOperator}.AwaitingOperator(),
		"an answered question reads TurnOperator but waits on nobody")
	c.False(questions.Question{State: questions.StateWithdrawn, Turn: questions.TurnOperator}.AwaitingOperator(),
		"a withdrawn question reads TurnOperator but waits on nobody")
}
