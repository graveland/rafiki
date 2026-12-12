// SPDX-License-Identifier: Apache-2.0

package questionsdb_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/questions"
)

// group creates n questions in one group and returns the group id.
func (f *fixture) group(t *testing.T, n int) (string, []questions.Question) {
	t.Helper()
	var groupID string
	out := make([]questions.Question, 0, n)
	for i := 0; i < n; i++ {
		in := f.input()
		if i == 0 {
			in.NewGroup = true
		} else {
			in.GroupID = groupID
		}
		q := f.create(t, in)
		groupID = q.GroupID
		out = append(out, q)
	}
	return groupID, out
}

// snapshot reads one group's questions by id, for a before/after comparison.
func (f *fixture) snapshot(t *testing.T, groupID string) map[string]questions.Question {
	t.Helper()
	list, _, err := f.store.List(context.Background(), f.owner, questions.ListFilter{GroupID: groupID})
	assert.NewAborting(t).NoError(err, "list group")
	out := make(map[string]questions.Question, len(list))
	for _, q := range list {
		out[q.ID] = q
	}
	return out
}

// assertUnchanged pins "the whole call was refused": no member moved.
func assertUnchanged(t *testing.T, before, after map[string]questions.Question) {
	t.Helper()
	c := assert.NewAborting(t)
	c.Len(after, len(before), "the group changed size")
	for id, b := range before {
		a, ok := after[id]
		if !ok {
			c.Fail("question %s disappeared", id)
			continue
		}
		c.Eq(b.Seq, a.Seq, "%s: seq moved", id)
		c.Eq(b.State, a.State, "%s: state moved", id)
		c.Eq(b.Rev, a.Rev, "%s: rev moved", id)
		c.Eq(b.AnswerKey, a.AnswerKey, "%s: answer moved", id)
	}
}

// AnswerGroup refuses the whole call unless every listed id is distinct, in the
// group, open, awaiting the operator, at the listed revision and carrying a
// recommendation. Nothing is written by a refusal.
func TestAnswerGroupRefusesTheWholeCall(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name  string
		want  error
		items func(t *testing.T, f *fixture, groupID string, members []questions.Question) []questions.GroupItem
	}{
		{
			name: "empty list",
			want: questions.ErrGroup,
			items: func(*testing.T, *fixture, string, []questions.Question) []questions.GroupItem {
				return nil
			},
		},
		{
			name: "duplicate id",
			want: questions.ErrGroup,
			items: func(_ *testing.T, _ *fixture, _ string, members []questions.Question) []questions.GroupItem {
				return []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: members[0].ID, Rev: 1}}
			},
		},
		{
			name: "non-member",
			want: questions.ErrGroup,
			items: func(t *testing.T, f *fixture, _ string, members []questions.Question) []questions.GroupItem {
				other := f.input()
				other.NewGroup = true
				stranger := f.create(t, other)
				return []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: stranger.ID, Rev: 1}}
			},
		},
		{
			name: "asker-turn member",
			want: questions.ErrGroup,
			items: func(t *testing.T, f *fixture, _ string, members []questions.Question) []questions.GroupItem {
				_, _, err := f.store.Reply(ctx, f.owner, operatorActor(f), members[1].ID, 1, "which case?")
				assert.NewAborting(t).NoError(err, "operator reply")
				return []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: members[1].ID, Rev: 1}}
			},
		},
		{
			name: "member with no recommendation",
			want: questions.ErrGroup,
			items: func(t *testing.T, f *fixture, _ string, members []questions.Question) []questions.GroupItem {
				in := f.input()
				in.GroupID = members[0].GroupID
				in.Recommended = ""
				noRec := f.create(t, in)
				return []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: noRec.ID, Rev: 1}}
			},
		},
		{
			name: "stale member",
			want: questions.ErrStale,
			items: func(_ *testing.T, _ *fixture, _ string, members []questions.Question) []questions.GroupItem {
				return []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: members[1].ID, Rev: 2}}
			},
		},
		{
			name: "id outside the owner",
			want: questions.ErrNotFound,
			items: func(_ *testing.T, _ *fixture, _ string, members []questions.Question) []questions.GroupItem {
				return []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: "q_01ARZ3NDEKTSV4RRFFQ69G5FAV", Rev: 1}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := newFixture(t)
			groupID, members := f.group(t, 2)
			items := tc.items(t, f, groupID, members)
			before := f.snapshot(t, groupID)
			// The setup itself may have delivered (an operator reply), so the
			// assertion is that the REFUSED call delivered nothing.
			rowsBefore := len(f.rows(t, f.asker))

			_, _, err := f.store.AnswerGroup(ctx, f.owner, f.user, groupID, items)
			c.ErrorIs(err, tc.want, "%s: wrong refusal", tc.name)
			assertUnchanged(t, before, f.snapshot(t, groupID))
			c.Eq(rowsBefore, len(f.rows(t, f.asker)), "%s: a refusal delivered a row", tc.name)
		})
	}
}

// AnswerGroup answers exactly the listed questions and never adds one the
// caller did not list.
func TestAnswerGroupAnswersOnlyTheListedQuestions(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	groupID, members := f.group(t, 3)

	answered, inserted, err := f.store.AnswerGroup(ctx, f.owner, f.user, groupID, []questions.GroupItem{
		{ID: members[0].ID, Rev: 1},
		{ID: members[2].ID, Rev: 1},
	})
	c.NoError(err, "answer group")
	c.True(inserted, "the answers were not delivered")
	c.Len(answered, 2, "answered")

	for _, q := range answered {
		c.Eq(questions.StateAnswered, q.State, "%s: state", q.ID)
		c.Eq("b", q.AnswerKey, "%s: the recommendation was accepted", q.ID)
		c.Eq("", q.AnswerText, "%s: accepting a recommendation adds no words", q.ID)
		c.Eq(f.user, q.AnsweredBy, "%s: answered by", q.ID)
		c.True(q.AnsweredRev != nil && *q.AnsweredRev == 1, "%s: answered rev", q.ID)
		c.Eq(q.Seq, q.DeliveredSeq, "%s: the cursor must follow the delivered row", q.ID)
		c.Eq(int64(2), q.Seq, "%s: one event after the create", q.ID)
	}

	// The unlisted member is untouched.
	untouched := f.get(t, members[1].ID)
	c.Eq(questions.StateOpen, untouched.State, "an unlisted member was answered")
	c.Eq(int64(1), untouched.Seq, "an unlisted member gained an event")
	c.Eq(int64(0), untouched.DeliveredSeq, "an unlisted member was delivered")

	rows := f.rows(t, f.asker)
	c.Len(rows, 2, "one row per answered question")
	keys := map[string]bool{}
	for _, row := range rows {
		keys[row.Key] = true
	}
	c.True(keys[members[0].ID] && keys[members[2].ID], "the delivered rows are not keyed on the answered questions")
	c.False(keys[members[1].ID], "the unlisted member got a row")
}

// Two group calls over overlapping sets serialize on the shared row: one
// succeeds wholly, the other is refused wholly, and no question is answered
// twice.
func TestAnswerGroupConcurrentOverlappingSets(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)
	groupID, members := f.group(t, 3)

	sets := [][]questions.GroupItem{
		{{ID: members[0].ID, Rev: 1}, {ID: members[1].ID, Rev: 1}},
		{{ID: members[1].ID, Rev: 1}, {ID: members[2].ID, Rev: 1}},
	}
	start := make(chan struct{})
	errs := make([]error, len(sets))
	var wg sync.WaitGroup
	for i, items := range sets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, err := f.store.AnswerGroup(ctx, f.owner, f.user, groupID, items)
			errs[i] = err
		}()
	}
	close(start)
	wg.Wait()

	succeeded := 0
	failed := 0
	for _, err := range errs {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, questions.ErrNotOpen), errors.Is(err, questions.ErrStale):
			failed++
		default:
			c.Fail("an overlapping group call failed with %v, not a group refusal", err)
		}
	}
	c.Eq(1, succeeded, "exactly one overlapping group call must succeed")
	c.Eq(1, failed, "exactly one overlapping group call must be refused")

	// The winner's exclusive member is answered and the loser's exclusive
	// member is still open; the shared member is answered once.
	answered := 0
	for _, m := range members {
		if f.get(t, m.ID).State == questions.StateAnswered {
			answered++
		}
	}
	c.Eq(2, answered, "the shared member must be answered exactly once and the winner's exclusive member answered")
}

// Two callers submitting the SAME two members in opposite orders must not
// deadlock: the rows are locked in id order, not in the order a caller listed
// them, so the two transactions queue instead of each holding what the other
// needs. Exactly one call wins whole and the other is refused whole.
//
// The overlap is both members on purpose. A single shared member cannot expose a
// caller-dependent lock order: the first lock is always uncontended, so the
// transactions never hold each other's row.
func TestAnswerGroupOppositeOrdersDoNotDeadlock(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newFixture(t)

	// Repeats because a wrong lock order only deadlocks when both transactions
	// get their first row before either asks for the second; one round can
	// serialize by luck.
	for round := 0; round < 30; round++ {
		groupID, members := f.group(t, 2)
		forward := []questions.GroupItem{{ID: members[0].ID, Rev: 1}, {ID: members[1].ID, Rev: 1}}
		backward := []questions.GroupItem{{ID: members[1].ID, Rev: 1}, {ID: members[0].ID, Rev: 1}}

		start := make(chan struct{})
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i, items := range [][]questions.GroupItem{forward, backward} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, _, err := f.store.AnswerGroup(ctx, f.owner, f.user, groupID, items)
				errs[i] = err
			}()
		}
		close(start)
		wg.Wait()

		winners := 0
		for _, err := range errs {
			var pgErr *pgconn.PgError
			c.False(errors.As(err, &pgErr) && pgErr.Code == "40P01",
				"round %d: opposite-order group calls deadlocked; the rows must be locked in id order", round)
			switch {
			case err == nil:
				winners++
			case errors.Is(err, questions.ErrNotOpen), errors.Is(err, questions.ErrStale):
			default:
				c.Fail("round %d: a group call failed with %v, not a whole refusal", round, err)
			}
		}
		c.Eq(1, winners, "round %d: exactly one opposite-order call must win whole", round)

		// Nothing was partially written: each member carries exactly one answer
		// event and exactly one delivered row, whatever order the loser listed.
		for _, m := range members {
			got := f.get(t, m.ID)
			c.Eq(questions.StateAnswered, got.State, "round %d: %s state", round, m.ID)
			c.Eq(int64(2), got.Seq, "round %d: %s must have exactly one answer event", round, m.ID)
			c.Len(got.Events, 2, "round %d: %s events", round, m.ID)
			c.Eq("b", got.AnswerKey, "round %d: %s answer key", round, m.ID)
		}
		var delivered int
		err := f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox
			 WHERE child_id = $1 AND coalesce_key = ANY($2)`,
			f.asker, []string{members[0].ID, members[1].ID}).Scan(&delivered)
		c.NoError(err, "round %d: count delivered rows", round)
		c.Eq(2, delivered, "round %d: one row per member, no duplicate from a partial write", round)
	}
}
