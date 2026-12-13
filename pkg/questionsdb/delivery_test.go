// SPDX-License-Identifier: Apache-2.0

package questionsdb_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/oklog/ulid/v2"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/questions"
)

// The record and the asker's notification are one commit: the answer, its
// event, the inbox row and the delivery cursor all land or none does.
func TestAnswerDeliversToALiveAskerInTheSameCommit(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())

	answered, inserted, err := f.store.Answer(ctx, f.owner, f.user, q.ID, 1, "b", "yes, and send a found volume")
	c.NoError(err, "answer")
	c.True(inserted, "the answer was not delivered")
	c.Eq(answered.Seq, answered.DeliveredSeq, "delivered_seq must equal seq in the same commit")
	c.Eq(questions.StateAnswered, answered.State, "state")

	rows := f.rows(t, f.asker)
	c.Len(rows, 1, "inbox rows")
	row := rows[0]
	c.Eq("question", row.Source, "source")
	c.Eq(inbox.ModeSteer, row.Mode, "mode")
	c.Eq(q.ID, row.Key, "the coalesce key is the question id")
	kind, body, ok := inject.Classify(row.Text)
	c.True(ok, "the delivered text is not an injected frame")
	c.Eq(inject.KindQuestion, kind, "frame kind")
	c.StrContains(body, q.ID, "the frame does not name the question")
	c.StrContains(body, "answered by "+f.user, "the frame does not name the operator")
	c.StrContains(body, `b: "drop the template condition"`, "the frame does not name the chosen option")
	c.StrContains(body, `"yes, and send a found volume"`, "the frame does not carry the words")
	c.StrContains(body, "Full record: question_get "+q.ID, "the frame does not point at the record")
}

// A closed asker is never delivered: the answer commits alone and the cursor
// stays behind, which is exactly what CatchUp reads later.
func TestAnswerToAClosedAskerCommitsAlone(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.createAs(t, f.owner, f.closed, f.input())

	answered, inserted, err := f.store.Answer(ctx, f.owner, f.user, q.ID, 1, "b", "")
	c.NoError(err, "an answer for a closed asker must still commit")
	c.False(inserted, "a closed asker was delivered")
	c.Eq(questions.StateAnswered, answered.State, "state")
	c.True(answered.DeliveredSeq < answered.Seq, "delivered_seq advanced without a row")
	c.Eq(int64(0), answered.DeliveredSeq, "delivered_seq")
	c.Len(f.rows(t, f.closed), 0, "rows")

	// Catch-up cannot help while the child is still closed, and says so by
	// inserting nothing.
	inserted, err = f.store.CatchUp(ctx, f.closed)
	c.NoError(err, "catch up on a closed asker")
	c.False(inserted, "a closed asker was delivered by catch-up")
	c.Eq(int64(0), f.get(t, q.ID).DeliveredSeq, "the cursor moved without a row")
}

// The failure this test injects lands after the inbox insert and before the
// commit, which is the one window where a careless implementation could leave a
// delivered row behind a rolled-back answer.
func TestAnswerInjectedFailureLeavesNeitherTheAnswerNorTheRow(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.create(t, f.input())
	f.failOnDeliveryCursor(t, q.ID)

	_, _, err := f.store.Answer(ctx, f.owner, f.user, q.ID, 1, "b", "yes")
	c.Error(err, "the injected failure did not fail the answer")
	c.StrContains(err.Error(), "injected failure", "the failure is not the injected one")

	got := f.get(t, q.ID)
	c.Eq(questions.StateOpen, got.State, "the answer committed behind a failed transaction")
	c.Eq(int64(1), got.Seq, "the answer event committed")
	c.Eq(int64(0), got.DeliveredSeq, "the delivery cursor moved")
	c.True(got.AnswerKey == "" && got.AnswerText == "", "the answer fields committed")
	c.Len(f.rows(t, f.asker), 0, "the inbox row survived the rollback")
}

// failOnDeliveryCursor makes the UPDATE that advances delivered_seq fail, which
// is the last write of a delivering transaction. It is a real database failure,
// not a test seam in the store.
func (f *fixture) failOnDeliveryCursor(t *testing.T, id string) {
	t.Helper()
	c := assert.NewAborting(t)
	fn := "qtest_fail_" + ulid.Make().String()
	trg := fn
	_, err := f.pool.Exec(context.Background(), fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
  RAISE EXCEPTION 'injected failure after the inbox insert';
END $fn$`, fn))
	c.NoError(err, "create the failure function")
	_, err = f.pool.Exec(context.Background(), fmt.Sprintf(`CREATE TRIGGER %s BEFORE UPDATE ON conversations.question
		FOR EACH ROW WHEN (NEW.id = '%s' AND NEW.delivered_seq IS DISTINCT FROM OLD.delivered_seq)
		EXECUTE FUNCTION %s()`, trg, id, fn))
	c.NoError(err, "create the failure trigger")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = f.pool.Exec(bg, "DROP TRIGGER IF EXISTS "+trg+" ON conversations.question")
		_, _ = f.pool.Exec(bg, "DROP FUNCTION IF EXISTS "+fn+"()")
	})
}

// Three operator actions taken while the asker was closed arrive as ONE frame
// built from the record as it now stands, and a second catch-up adds nothing.
func TestCatchUpDeliversOneFrameForThreeMissedEvents(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	q := f.createAs(t, f.owner, f.closed, f.input())

	_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), q.ID, 1, "which case exactly?")
	c.NoError(err, "first operator reply")
	_, _, err = f.store.Reply(ctx, f.owner, operatorActor(f), q.ID, 1, "the flag-off case, say")
	c.NoError(err, "second operator reply")
	withdrawn, _, err := f.store.Withdraw(ctx, f.owner, operatorActor(f), q.ID, 1)
	c.NoError(err, "withdraw")
	c.Eq(int64(4), withdrawn.Seq, "three operator events after the create")
	c.Eq(int64(0), withdrawn.DeliveredSeq, "nothing was delivered while the asker was closed")

	// The asker comes back.
	if _, err := f.pool.Exec(ctx, `UPDATE conversations.child SET closed_at = NULL WHERE child_id = $1`, f.closed); err != nil {
		t.Fatalf("reopen the asker: %v", err)
	}

	inserted, err := f.store.CatchUp(ctx, f.closed)
	c.NoError(err, "catch up")
	c.True(inserted, "catch-up inserted nothing")
	rows := f.rows(t, f.closed)
	c.Len(rows, 1, "three missed events must arrive as one row")
	c.Eq(q.ID, rows[0].Key, "coalesce key")
	kind, body, ok := inject.Classify(rows[0].Text)
	c.True(ok, "the catch-up frame is not an injected frame")
	c.Eq(inject.KindQuestion, kind, "frame kind")
	c.StrContains(body, `reply from `+f.user+`: "which case exactly?"`, "the first reply is missing")
	c.StrContains(body, `reply from `+f.user+`: "the flag-off case, say"`, "the second reply is missing")
	c.StrContains(body, "withdrawn by "+f.user, "the withdrawal is missing")
	c.Eq(1, strings.Count(body, "Full record:"), "the frame repeats its footer")

	got := f.get(t, q.ID)
	c.Eq(int64(4), got.DeliveredSeq, "delivered_seq must reach the newest operator event")

	inserted, err = f.store.CatchUp(ctx, f.closed)
	c.NoError(err, "second catch up")
	c.False(inserted, "a second catch-up inserted a row")
	c.Len(f.rows(t, f.closed), 1, "a second catch-up inserted a row")
}

// Two operator actions on one question can leave two pending inbox rows at
// once (the asker is mid-delivery, budget-held, or between claude turns), and
// every row for a question shares one coalesce key. inbox.Coalesce keeps only
// the NEWEST text per key, so each frame is rendered from the whole operator
// side: the newest pending frame must still carry every earlier operator
// event. A delta frame loses the earlier reply for good, because the later
// write advanced delivered_seq past it and neither delivery nor catch-up ever
// resends it.
func TestCoalesceKeepsEveryOperatorEventInTheNewestFrame(t *testing.T) {
	for _, tc := range []struct {
		name string
		act  func(t *testing.T, f *fixture, id string)
		want func(f *fixture) []string
	}{
		{
			name: "reply then answer",
			act: func(t *testing.T, f *fixture, id string) {
				ctx := context.Background()
				c := assert.NewAborting(t)
				_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), id, 1, "which case exactly?")
				c.NoError(err, "operator reply")
				_, _, err = f.store.Answer(ctx, f.owner, f.user, id, 1, "b", "")
				c.NoError(err, "operator answer")
			},
			want: func(f *fixture) []string {
				return []string{
					`reply from ` + f.user + `: "which case exactly?"`,
					"answered by " + f.user + ":",
					`b: "drop the template condition"`,
				}
			},
		},
		{
			name: "two replies",
			act: func(t *testing.T, f *fixture, id string) {
				ctx := context.Background()
				c := assert.NewAborting(t)
				_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), id, 1, "which case exactly?")
				c.NoError(err, "first operator reply")
				_, _, err = f.store.Reply(ctx, f.owner, operatorActor(f), id, 1, "the flag-off case, say")
				c.NoError(err, "second operator reply")
			},
			want: func(f *fixture) []string {
				return []string{
					`reply from ` + f.user + `: "which case exactly?"`,
					`reply from ` + f.user + `: "the flag-off case, say"`,
				}
			},
		},
		{
			name: "reply then withdrawal",
			act: func(t *testing.T, f *fixture, id string) {
				ctx := context.Background()
				c := assert.NewAborting(t)
				_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), id, 1, "which case exactly?")
				c.NoError(err, "operator reply")
				_, _, err = f.store.Withdraw(ctx, f.owner, operatorActor(f), id, 1)
				c.NoError(err, "operator withdrawal")
			},
			want: func(f *fixture) []string {
				return []string{
					`reply from ` + f.user + `: "which case exactly?"`,
					"withdrawn by " + f.user,
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := newFixture(t)
			q := f.create(t, f.input())
			tc.act(t, f, q.ID)

			rows := f.rows(t, f.asker)
			c.Len(rows, 2, "each operator action must leave its own pending row")
			c.Eq(q.ID, rows[0].Key, "coalesce key of the first row")
			c.Eq(q.ID, rows[1].Key, "coalesce key of the second row")

			batches := inbox.Coalesce(rows, inbox.BatchConfig{})
			c.Len(batches, 1, "two rows on one key must coalesce to one batch")
			c.Len(batches[0].Frags, 1, "two rows on one key must coalesce to one fragment")
			c.Len(batches[0].IDs, 2, "the coalesced batch must account for both rows")

			kind, body, ok := inject.Classify(batches[0].Frags[0])
			c.True(ok, "the delivered text is not an injected frame")
			c.Eq(inject.KindQuestion, kind, "frame kind")
			for _, want := range tc.want(f) {
				c.StrContains(body, want, "the surviving frame lost an operator event")
			}
			c.Eq(1, strings.Count(body, "Full record:"), "the frame repeats its footer")

			// The cursor moved past the earlier event, so catch-up will never
			// resend it: the newest frame had to carry it.
			c.Eq(int64(3), f.get(t, q.ID).DeliveredSeq, "delivered_seq must reach the newest operator event")
		})
	}
}

// The daemon-id fence is what makes a catch-up walk over a live child set safe:
// AcceptQuestionTx inserts only while the asker's child row belongs to THIS
// daemon, so a row for a child another daemon owns commits the record alone and
// moves no cursor. This is the store half of that rule, and the reason boot
// catch-up can iterate every child the daemon holds without checking ownership
// itself.
func TestDeliveryIsFencedToTheOwningDaemon(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	otherAsker := f.prefix + "otherasker"
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.child
		(child_id, kind, status, spawned_at, daemon_id)
		VALUES ($1, 'fundi', 'running', now(), $2)`, otherAsker, f.prefix+"anotherdaemon")
	c.NoError(err, "insert a child row owned by another daemon")
	q := f.createAs(t, f.owner, otherAsker, f.input())

	answered, inserted, err := f.store.Answer(ctx, f.owner, f.user, q.ID, 1, "b", "yes")
	c.NoError(err, "an answer for another daemon's child must still commit")
	c.False(inserted, "a row was inserted for a child another daemon owns")
	c.Eq(int64(0), answered.DeliveredSeq, "delivered_seq advanced without a row")
	c.Len(f.rows(t, otherAsker), 0, "rows")

	// Catch-up goes through the same insert, so it cannot smuggle one in later.
	inserted, err = f.store.CatchUp(ctx, otherAsker)
	c.NoError(err, "catch up for another daemon's child")
	c.False(inserted, "catch-up inserted a row for another daemon's child")
	c.Eq(int64(0), f.get(t, q.ID).DeliveredSeq, "the cursor moved without a row")
}
