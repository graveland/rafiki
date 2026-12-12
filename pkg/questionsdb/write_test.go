// SPDX-License-Identifier: Apache-2.0

package questionsdb_test

import (
	"context"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/questions"
)

func operatorActor(f *fixture) questions.Actor {
	return questions.Actor{Kind: questions.AuthorOperator, ID: f.user}
}

func askerActor(f *fixture) questions.Actor {
	return questions.Actor{Kind: questions.AuthorAsker, ID: f.asker}
}

// A revision the caller named must be the revision the question is on. Each
// write is refused with nothing written: the record's rev, seq and state are
// exactly what they were, and the thread gained no entry.
func TestStaleRevIsRefusedOnEveryWrite(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"update", func() error {
			_, err := f.store.Update(ctx, f.owner, f.asker, q.ID, 2, questions.UpdateInput{Title: "t", Body: "b"})
			return err
		}},
		{"asker reply", func() error {
			_, _, err := f.store.Reply(ctx, f.owner, askerActor(f), q.ID, 2, "hello")
			return err
		}},
		{"operator reply", func() error {
			_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), q.ID, 2, "hello")
			return err
		}},
		{"answer", func() error {
			_, _, err := f.store.Answer(ctx, f.owner, f.user, q.ID, 2, "b", "")
			return err
		}},
		{"withdraw", func() error {
			_, _, err := f.store.Withdraw(ctx, f.owner, operatorActor(f), q.ID, 2)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			c.ErrorIs(tc.call(), questions.ErrStale, "%s: stale rev accepted", tc.name)
			got := f.get(t, q.ID)
			c.Eq(int64(1), got.Rev, "%s: rev moved", tc.name)
			c.Eq(int64(1), got.Seq, "%s: seq moved", tc.name)
			c.Eq(questions.StateOpen, got.State, "%s: state moved", tc.name)
			c.Len(got.Events, 1, "%s: an event was written", tc.name)
			c.Eq(0, len(f.rows(t, f.asker)), "%s: a row was delivered", tc.name)
		})
	}
}

func TestAskerReplyBumpsRevAndAnAnswerAtTheOldRevIsRefused(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())

	replied, inserted, err := f.store.Reply(ctx, f.owner, askerActor(f), q.ID, 1, "one more case: the flag is off")
	c.NoError(err, "asker reply")
	c.False(inserted, "an asker's own reply is not delivered to it")
	c.Eq(int64(2), replied.Rev, "an asker reply bumps the revision")
	c.Eq(int64(2), replied.Seq, "an asker reply takes the next seq")
	c.Len(replied.Events, 2, "events")
	c.Eq(questions.EventReply, replied.Events[1].Kind, "event kind")
	c.Eq(int64(1), replied.Events[1].Rev, "the event names the revision it was written against")

	// The operator read rev 1 before the reply landed; their answer is refused.
	_, _, err = f.store.Answer(ctx, f.owner, f.user, q.ID, 1, "b", "")
	c.ErrorIs(err, questions.ErrStale, "an answer captured before the reply was accepted")
	c.Eq(questions.StateOpen, f.get(t, q.ID).State, "the stale answer wrote a state")

	// At the current revision it lands.
	answered, inserted, err := f.store.Answer(ctx, f.owner, f.user, q.ID, 2, "b", "")
	c.NoError(err, "answer at the current rev")
	c.True(inserted, "the answer was not delivered to the live asker")
	c.Eq(questions.StateAnswered, answered.State, "state")
	c.Eq(int64(3), answered.Seq, "answer seq")
	c.Eq(int64(2), answered.Rev, "an answer does not bump the revision")
	c.Eq("b", answered.AnswerKey, "answer key")
	c.Eq("", answered.AnswerText, "answer text")
	c.True(answered.AnsweredRev != nil, "answered rev")
	c.Eq(int64(2), *answered.AnsweredRev, "the revision the operator answered on")
	c.True(answered.AnsweredAt != nil, "answered time")
	c.Eq(f.user, answered.AnsweredBy, "answered by")
}

func TestOperatorReplyDoesNotBumpRevAndFlipsTheTurn(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())
	c.Eq(questions.TurnOperator, q.Turn, "a new question waits on the operator")

	replied, inserted, err := f.store.Reply(ctx, f.owner, operatorActor(f), q.ID, 1, "which case exactly?")
	c.NoError(err, "operator reply")
	c.True(inserted, "the operator's reply was not delivered")
	c.Eq(int64(1), replied.Rev, "an operator reply does not bump the revision")
	c.Eq(int64(2), replied.Seq, "seq")
	c.Eq(questions.TurnAsker, replied.Turn, "an operator reply flips the turn to the asker")
	c.Eq(int64(2), replied.DeliveredSeq, "the delivery cursor followed the row")

	// The asker's answer to the operator's question flips it back.
	edited, err := f.store.Update(ctx, f.owner, f.asker, q.ID, 1, questions.UpdateInput{
		Title: "template removed mid-create", Body: "the flag-off case", Recommended: "a",
		Options: []questions.Option{{Key: "a", Label: "keep"}, {Key: "b", Label: "drop"}},
	})
	c.NoError(err, "asker update")
	c.Eq(int64(2), edited.Rev, "an edit bumps the revision")
	c.Eq(questions.TurnOperator, edited.Turn, "an asker edit flips the turn back to the operator")
	c.Eq("the flag-off case", edited.Body, "the record carries the new body")
	c.Eq(questions.EventEdit, edited.Events[2].Kind, "event kind")
}

func TestFinalQuestionRefusesWritesButAcceptsReplies(t *testing.T) {
	ctx := context.Background()

	for _, final := range []struct {
		name   string
		finish func(t *testing.T, f *fixture, id string) questions.Question
	}{
		{"answered", func(t *testing.T, f *fixture, id string) questions.Question {
			q, _, err := f.store.Answer(ctx, f.owner, f.user, id, 1, "b", "")
			assert.NewAborting(t).NoError(err, "answer")
			return q
		}},
		{"withdrawn", func(t *testing.T, f *fixture, id string) questions.Question {
			q, _, err := f.store.Withdraw(ctx, f.owner, operatorActor(f), id, 1)
			assert.NewAborting(t).NoError(err, "withdraw")
			return q
		}},
	} {
		t.Run(final.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := newFixture(t)
			q := f.create(t, f.input())
			done := final.finish(t, f, q.ID)
			c.True(done.State.Final(), "the question is not final")
			seq := done.Seq

			_, err := f.store.Update(ctx, f.owner, f.asker, q.ID, 1, questions.UpdateInput{Title: "t", Body: "b"})
			c.ErrorIs(err, questions.ErrNotOpen, "update on a final question")
			_, _, err = f.store.Answer(ctx, f.owner, f.user, q.ID, 1, "a", "")
			c.ErrorIs(err, questions.ErrNotOpen, "answer on a final question")
			_, _, err = f.store.Withdraw(ctx, f.owner, operatorActor(f), q.ID, 1)
			c.ErrorIs(err, questions.ErrNotOpen, "withdraw on a final question")

			got := f.get(t, q.ID)
			c.Eq(seq, got.Seq, "a refused write moved seq")
			c.Eq(done.State, got.State, "a refused write moved the state")

			// Replies are append-only and remain allowed, but change neither
			// the decision nor the turn.
			replied, inserted, err := f.store.Reply(ctx, f.owner, operatorActor(f), q.ID, 1, "one more thought")
			c.NoError(err, "a reply on a final question")
			c.True(inserted, "the reply was not delivered")
			c.Eq(done.State, replied.State, "a reply changed the state")
			c.Eq(int64(1), replied.Rev, "an operator reply does not bump rev")
			c.Eq(done.AnswerKey, replied.AnswerKey, "a reply changed the answer")
			c.Eq(seq+1, replied.Seq, "the reply took the next seq")
			c.Eq(questions.TurnOperator, replied.Turn, "a final question has no turn")

			askerReply, inserted, err := f.store.Reply(ctx, f.owner, askerActor(f), q.ID, 1, "thanks")
			c.NoError(err, "an asker reply on a final question")
			c.False(inserted, "an asker's own reply is not delivered to it")
			c.Eq(int64(2), askerReply.Rev, "an asker reply still bumps the revision")
		})
	}
}

func TestWithdrawByTheAskerIsNotDelivered(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())

	withdrawn, inserted, err := f.store.Withdraw(ctx, f.owner, askerActor(f), q.ID, 1)
	c.NoError(err, "asker withdraw")
	c.False(inserted, "the asker withdrew its own question; nothing should be delivered")
	c.Eq(questions.StateWithdrawn, withdrawn.State, "state")
	c.Len(f.rows(t, f.asker), 0, "rows")

	// Another child cannot withdraw this asker's question.
	other := f.create(t, f.input())
	_, _, err = f.store.Withdraw(ctx, f.owner, questions.Actor{Kind: questions.AuthorAsker, ID: f.closed}, other.ID, 1)
	c.ErrorIs(err, questions.ErrNotAsker, "a foreign asker withdrew the question")
	c.Eq(questions.StateOpen, f.get(t, other.ID).State, "the refused withdraw wrote a state")
}

func TestUpdateRequiresTheAsker(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())

	_, err := f.store.Update(ctx, f.owner, f.closed, q.ID, 1, questions.UpdateInput{Title: "t", Body: "b"})
	c.ErrorIs(err, questions.ErrNotAsker, "another child updated the question")
	c.Eq(int64(1), f.get(t, q.ID).Rev, "a refused update moved the revision")
}
