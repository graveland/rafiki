// SPDX-License-Identifier: Apache-2.0

package questionsdb_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/questions"
)

func ids(qs []questions.Question) []string {
	out := make([]string, len(qs))
	for i, q := range qs {
		out[i] = q.ID
	}
	return out
}

func TestListFiltersOrderingAndPaging(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)

	first := f.create(t, f.input())
	secondIn := f.input()
	secondIn.Ledger = "project.other"
	secondIn.NewGroup = true
	second := f.create(t, secondIn)
	thirdIn := f.input()
	thirdIn.Ledger = second.Ledger
	thirdIn.GroupID = second.GroupID
	third := f.create(t, thirdIn)

	// The operator replies to the second question, so it is on the asker's
	// turn and the other two are on the operator's.
	_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), second.ID, 1, "which case?")
	c.NoError(err, "operator reply")

	all, next, err := f.store.List(ctx, f.owner, questions.ListFilter{})
	c.NoError(err, "list")
	c.Eq("", next, "a page that is not full must not offer a next page")
	c.EqDeep([]string{first.ID, second.ID, third.ID}, ids(all), "ordered by creation")

	open, _, err := f.store.List(ctx, f.owner, questions.ListFilter{State: questions.StateOpen})
	c.NoError(err, "list open")
	c.Eq(3, len(open), "all three are open")

	answered, _, err := f.store.List(ctx, f.owner, questions.ListFilter{State: questions.StateAnswered})
	c.NoError(err, "list answered")
	c.Eq(0, len(answered), "none answered")

	askerTurn, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnAsker})
	c.NoError(err, "list asker turn")
	c.EqDeep([]string{second.ID}, ids(askerTurn), "the turn filter reads the thread")

	operatorTurn, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnOperator})
	c.NoError(err, "list operator turn")
	c.EqDeep([]string{first.ID, third.ID}, ids(operatorTurn), "the turn filter reads the thread")

	byLedger, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Ledger: "project.other"})
	c.NoError(err, "list by ledger")
	c.EqDeep([]string{second.ID, third.ID}, ids(byLedger), "ledger filter")

	byGroup, _, err := f.store.List(ctx, f.owner, questions.ListFilter{GroupID: second.GroupID})
	c.NoError(err, "list by group")
	c.EqDeep([]string{second.ID, third.ID}, ids(byGroup), "group filter")

	byAsker, _, err := f.store.List(ctx, f.owner, questions.ListFilter{AskedBy: f.asker})
	c.NoError(err, "list by asker")
	c.Eq(3, len(byAsker), "asker filter")

	since, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Since: time.Now().Add(time.Hour)})
	c.NoError(err, "list since")
	c.Eq(0, len(since), "a future since must match nothing")

	// The turn filter and the page limit mean the same thing: filtering happens
	// before the page is cut, so a page is a page of matching questions.
	page, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnOperator, Limit: 1})
	c.NoError(err, "filtered page")
	c.EqDeep([]string{first.ID}, ids(page), "a filtered page is cut after the filter")

	// Paging walks the whole set in creation order with no repeat and no gap.
	var walked []string
	token := ""
	for {
		page, next, err := f.store.List(ctx, f.owner, questions.ListFilter{Limit: 2, PageToken: token})
		c.NoError(err, "page")
		walked = append(walked, ids(page)...)
		if next == "" {
			break
		}
		token = next
	}
	c.EqDeep([]string{first.ID, second.ID, third.ID}, walked, "paging lost or repeated a question")

	_, _, err = f.store.List(ctx, f.owner, questions.ListFilter{State: "draft"})
	var ve *questions.ValidationError
	c.True(errors.As(err, &ve), "an unknown state was accepted")
	c.Eq("state", ve.Field, "field")

	_, _, err = f.store.List(ctx, f.owner, questions.ListFilter{PageToken: "not-a-token"})
	c.True(errors.As(err, &ve), "a garbage page token was accepted")
	c.Eq("page_token", ve.Field, "field")
}

func TestListCarriesTheThread(t *testing.T) {
	c := assert.NewAborting(t)
	f := newFixture(t)
	q := f.create(t, f.input())

	list, _, err := f.store.List(context.Background(), f.owner, questions.ListFilter{})
	c.NoError(err, "list")
	c.Len(list, 1, "questions")
	c.Len(list[0].Events, 1, "a listed question must carry its thread")
	c.Eq(f.asker, list[0].Events[0].Author, "the create event's author is the asker")
	c.Eq(q.ID, list[0].ID, "the listed question")
}

func TestReseqOpenForAskerAndHasOpenOperatorTurn(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)

	open := f.create(t, f.input())
	done := f.create(t, f.input())
	_, _, err := f.store.Answer(ctx, f.owner, f.user, done.ID, 1, "b", "")
	c.NoError(err, "answer")

	openQs, err := f.store.ReseqOpenForAsker(ctx, f.asker)
	c.NoError(err, "reseq for asker")
	c.EqDeep([]string{open.ID}, ids(openQs), "only the open question")
	c.Len(openQs[0].Events, 1, "reseq for asker carries the thread")
	c.Eq(open.Seq+1, openQs[0].Seq, "the seq advances, so watchers apply the republish")
	c.Eq(open.Rev, openQs[0].Rev, "the revision the operator answers does not")

	waiting, title, err := f.store.HasOpenOperatorTurn(ctx, f.asker)
	c.NoError(err, "has open operator turn")
	c.True(waiting, "the open question waits on the operator")
	c.Eq(open.Title, title, "the newest such question's title")

	// An operator reply puts the question on the asker's turn.
	_, _, err = f.store.Reply(ctx, f.owner, operatorActor(f), open.ID, 1, "which case?")
	c.NoError(err, "operator reply")
	waiting, _, err = f.store.HasOpenOperatorTurn(ctx, f.asker)
	c.NoError(err, "has open operator turn after a reply")
	c.False(waiting, "an asker-turn question must not count as waiting on the operator")

	// The asker's reply hands it back.
	_, _, err = f.store.Reply(ctx, f.owner, askerActor(f), open.ID, 1, "the flag-off case")
	c.NoError(err, "asker reply")
	waiting, title, err = f.store.HasOpenOperatorTurn(ctx, f.asker)
	c.NoError(err, "has open operator turn after the asker replied")
	c.True(waiting, "the asker's reply hands the question back")
	c.Eq(open.Title, title, "title")

	// A closed question never counts.
	_, _, err = f.store.Withdraw(ctx, f.owner, operatorActor(f), open.ID, 2)
	c.NoError(err, "withdraw")
	waiting, title, err = f.store.HasOpenOperatorTurn(ctx, f.asker)
	c.NoError(err, "has open operator turn after the withdrawal")
	c.False(waiting, "a withdrawn question must not count")
	c.Eq("", title, "title")
}

// Every method filters the owner first: a foreign id is answered exactly like a
// missing one, and nothing is written.
func TestForeignOwnerSeesNotFoundOnEveryMethod(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	groupID, members := f.group(t, 1)
	q := members[0]
	before := f.get(t, q.ID)

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"Get", func() error {
			_, err := f.store.Get(ctx, f.foreign, q.ID)
			return err
		}},
		{"Update", func() error {
			_, err := f.store.Update(ctx, f.foreign, f.asker, q.ID, 1, questions.UpdateInput{Title: "t", Body: "b"})
			return err
		}},
		{"Reply", func() error {
			_, _, err := f.store.Reply(ctx, f.foreign, operatorActor(f), q.ID, 1, "hello")
			return err
		}},
		{"Answer", func() error {
			_, _, err := f.store.Answer(ctx, f.foreign, f.user, q.ID, 1, "b", "")
			return err
		}},
		{"Withdraw", func() error {
			_, _, err := f.store.Withdraw(ctx, f.foreign, operatorActor(f), q.ID, 1)
			return err
		}},
		{"AnswerGroup", func() error {
			_, _, err := f.store.AnswerGroup(ctx, f.foreign, f.user, groupID,
				[]questions.GroupItem{{ID: q.ID, Rev: 1}})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NewAborting(t).ErrorIs(tc.call(), questions.ErrNotFound, "%s: a foreign owner was served", tc.name)
		})
	}

	// A foreign owner sees nothing, and the record is untouched.
	foreignList, _, err := f.store.List(ctx, f.foreign, questions.ListFilter{})
	c.NoError(err, "list for a foreign owner")
	c.Eq(0, len(foreignList), "a foreign owner listed another owner's questions")

	after := f.get(t, q.ID)
	c.Eq(before.Seq, after.Seq, "a foreign write moved seq")
	c.Eq(before.State, after.State, "a foreign write moved the state")
	c.Eq(before.Rev, after.Rev, "a foreign write moved the revision")
	c.Len(f.rows(t, f.asker), 0, "a foreign write delivered a row")
}

// insertEventDirect writes a thread entry straight into the table. It is the
// only way to build a thread whose created_at order disagrees with seq: every
// writer in the store takes now(), so a thread built through the store always
// has the two orders agreeing and could not tell a seq-derived turn from a
// timestamp-derived one.
func (f *fixture) insertEventDirect(t *testing.T, id string, seq int64, authorKind questions.AuthorKind,
	author string, kind questions.EventKind, rev int64, text string, createdAt time.Time) {
	t.Helper()
	_, err := f.pool.Exec(context.Background(), `INSERT INTO conversations.question_event
		(question_id, seq, author_kind, author, kind, rev, text, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		id, seq, string(authorKind), author, string(kind), rev, text, createdAt)
	assert.NewAborting(t).NoError(err, "insert event seq %d directly", seq)
}

// setRecordPosition moves the record's own counters to match events written
// directly, so the row stays coherent for any later write.
func (f *fixture) setRecordPosition(t *testing.T, id string, seq, rev int64) {
	t.Helper()
	_, err := f.pool.Exec(context.Background(),
		`UPDATE conversations.question SET seq = $2, rev = $3 WHERE id = $1`, id, seq, rev)
	assert.NewAborting(t).NoError(err, "move the record to seq %d rev %d", seq, rev)
}

// The turn is derived by seq, never by timestamp: the design says so, and the
// store's SQL has to agree. A thread whose created_at order is inverted against
// its seq is the only thread that can tell the two apart, so these subtests
// build one directly in the table and check the three faces that derive a turn:
// the returned record, List's turn filter and HasOpenOperatorTurn.
func TestTurnFollowsSeqNotCreatedAt(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	t.Run("operator reply has the highest seq and the older timestamp", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newFixture(t)
		q := f.create(t, f.input())

		// seq 2: the asker's edit, written LATER than the operator's reply.
		f.insertEventDirect(t, q.ID, 2, questions.AuthorAsker, f.asker, questions.EventEdit, 1, "", now.Add(time.Hour))
		// seq 3: the operator's reply, written EARLIER than that edit.
		f.insertEventDirect(t, q.ID, 3, questions.AuthorOperator, f.user, questions.EventReply, 2, "which case?", now.Add(-time.Hour))
		f.setRecordPosition(t, q.ID, 3, 2)

		got := f.get(t, q.ID)
		c.Eq(questions.TurnAsker, got.Turn, "the turn must come from the highest seq, not the newest timestamp")

		askerTurn, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnAsker})
		c.NoError(err, "list asker turn")
		c.EqDeep([]string{q.ID}, ids(askerTurn), "the turn filter must follow seq")

		operatorTurn, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnOperator})
		c.NoError(err, "list operator turn")
		c.Eq(0, len(operatorTurn), "a question on the asker's turn must not match the operator filter")

		waiting, _, err := f.store.HasOpenOperatorTurn(ctx, f.asker)
		c.NoError(err, "has open operator turn")
		c.False(waiting, "the question waits on the asker, not the operator")
	})

	t.Run("asker reply has the highest seq and the older timestamp", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newFixture(t)
		q := f.create(t, f.input())

		// seq 2: the operator's reply, written LATER than the asker's reply.
		f.insertEventDirect(t, q.ID, 2, questions.AuthorOperator, f.user, questions.EventReply, 1, "which case?", now.Add(time.Hour))
		// seq 3: the asker's reply, written EARLIER than that operator reply.
		f.insertEventDirect(t, q.ID, 3, questions.AuthorAsker, f.asker, questions.EventReply, 1, "the flag-off case", now.Add(-time.Hour))
		f.setRecordPosition(t, q.ID, 3, 2)

		got := f.get(t, q.ID)
		c.Eq(questions.TurnOperator, got.Turn, "the turn must come from the highest seq, not the newest timestamp")

		operatorTurn, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnOperator})
		c.NoError(err, "list operator turn")
		c.EqDeep([]string{q.ID}, ids(operatorTurn), "the turn filter must follow seq")

		askerTurn, _, err := f.store.List(ctx, f.owner, questions.ListFilter{Turn: questions.TurnAsker})
		c.NoError(err, "list asker turn")
		c.Eq(0, len(askerTurn), "a question on the operator's turn must not match the asker filter")

		waiting, title, err := f.store.HasOpenOperatorTurn(ctx, f.asker)
		c.NoError(err, "has open operator turn")
		c.True(waiting, "the asker's reply hands the question back to the operator")
		c.Eq(q.Title, title, "the display line is the newest such question's title")
	})
}

// TestClosedAskersReadsTheDurableRow pins asker_closed's source: durable child
// closure, never this daemon's in-memory presence. A row owned by ANOTHER
// daemon and still open is reachable (the old local-presence rule called it
// closed and disabled reply); a row with closed_at set is closed; a row that
// does not exist is not closed.
func TestClosedAskersReadsTheDurableRow(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)

	elsewhere := f.prefix + "elsewhere"
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.child
		(child_id, kind, status, spawned_at, daemon_id, closed_at)
		VALUES ($1, 'fundi', 'running', now(), $2, NULL)`, elsewhere, f.prefix+"other-daemon")
	c.NoError(err, "insert another daemon's open child")

	missing := f.prefix + "missing"
	got, err := f.store.ClosedAskers(ctx, []string{f.asker, f.closed, elsewhere, missing})
	c.NoError(err, "closed askers")
	c.True(got[f.closed], "a row with closed_at set is closed")
	c.False(got[f.asker], "an open row is not closed")
	c.False(got[elsewhere], "another daemon's open row is not closed")
	c.False(got[missing], "a row that does not exist is not closed")

	empty, err := f.store.ClosedAskers(ctx, nil)
	c.NoError(err, "closed askers with no ids")
	c.Len(empty, 0, "no ids means no closure")
}
