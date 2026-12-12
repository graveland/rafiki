// SPDX-License-Identifier: Apache-2.0

package questionsdb_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/questionsdb"
	"go.graveland.dev/rafiki/pkg/store"
)

// testPool connects to the shared test database. Rows are cleaned up by the
// fixture's unique prefix instead of by dropping a database, because these
// tests are fast and the brief's rule is idempotence across runs, not isolation
// by database.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	c.NoError(err, "pgxpool.New")
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(context.Background(), pool), "migrate")
	return pool
}

// fixture is one test's world: a unique owner, a live asker, a closed asker,
// and a foreign owner nothing of which this test may see.
type fixture struct {
	pool     *pgxpool.Pool
	store    *questionsdb.Store
	inbox    *inboxdb.Store
	owner    string
	foreign  string
	daemonID string
	prefix   string
	asker    string
	closed   string
	user     string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	pfx := "q_" + t.Name() + "_" + ulid.Make().String() + "_"
	f := &fixture{
		pool:     pool,
		inbox:    inboxdb.New(pool),
		owner:    pfx + "owner",
		foreign:  pfx + "foreign",
		daemonID: pfx + "daemon",
		prefix:   pfx,
		asker:    pfx + "asker",
		closed:   pfx + "closed",
		user:     pfx + "user",
	}
	f.store = questionsdb.New(pool, f.inbox, f.daemonID)

	for _, child := range []struct {
		id     string
		closed bool
	}{{f.asker, false}, {f.closed, true}} {
		var closedAt any
		if child.closed {
			closedAt = time.Now()
		}
		_, err := pool.Exec(ctx, `INSERT INTO conversations.child
			(child_id, kind, status, spawned_at, daemon_id, closed_at)
			VALUES ($1, 'fundi', 'running', now(), $2, $3)`, child.id, f.daemonID, closedAt)
		c.NoError(err, "insert child row %s", child.id)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM conversations.question_event
			 WHERE question_id IN (SELECT id FROM conversations.question WHERE strpos(owner, $1) = 1)`, pfx)
		_, _ = pool.Exec(bg, `DELETE FROM conversations.question WHERE strpos(owner, $1) = 1`, pfx)
		_, _ = pool.Exec(bg, `DELETE FROM conversations.agent_inbox WHERE strpos(child_id, $1) = 1`, pfx)
		_, _ = pool.Exec(bg, `DELETE FROM conversations.child WHERE strpos(child_id, $1) = 1`, pfx)
	})
	return f
}

func (f *fixture) input() questions.CreateInput {
	return questions.CreateInput{
		Title: "template removed mid-create",
		Body:  "A create for a removed template lands on the ask set. Should it?",
		Options: []questions.Option{
			{Key: "a", Label: "keep the template", Detail: "the ask set stays conservative"},
			{Key: "b", Label: "drop the template condition"},
		},
		Recommended: "b",
		Reason:      "the ask set is a queue, not a template",
	}
}

func (f *fixture) create(t *testing.T, in questions.CreateInput) questions.Question {
	t.Helper()
	q, err := f.store.Create(context.Background(), f.owner, f.asker, "asker", in)
	assert.NewAborting(t).NoError(err, "create")
	return q
}

func (f *fixture) createAs(t *testing.T, owner, asker string, in questions.CreateInput) questions.Question {
	t.Helper()
	q, err := f.store.Create(context.Background(), owner, asker, "asker", in)
	assert.NewAborting(t).NoError(err, "create as %s", asker)
	return q
}

func (f *fixture) get(t *testing.T, id string) questions.Question {
	t.Helper()
	q, err := f.store.Get(context.Background(), f.owner, id)
	assert.NewAborting(t).NoError(err, "get %s", id)
	return q
}

// rows returns the asker's pending inbox rows.
func (f *fixture) rows(t *testing.T, childID string) []inbox.Inbound {
	t.Helper()
	out, err := f.inbox.Pending(context.Background(), childID)
	assert.NewAborting(t).NoError(err, "pending rows")
	return out
}

func (f *fixture) questionCount(t *testing.T) int {
	t.Helper()
	var n int
	err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM conversations.question WHERE strpos(owner, $1) = 1`, f.prefix).Scan(&n)
	assert.NewAborting(t).NoError(err, "count questions")
	return n
}

func TestCreateWritesTheRecordAndItsCreateEvent(t *testing.T) {
	c := assert.NewAborting(t)
	f := newFixture(t)
	q := f.create(t, f.input())

	c.True(len(q.ID) > 2 && q.ID[:2] == "q_", "id %q is not a q_ id", q.ID)
	c.Eq(f.owner, q.Owner, "owner")
	c.Eq(f.asker, q.AskedBy, "asker")
	c.Eq("asker", q.AskedByName, "asker name")
	// task_add's default: the asker's own child ledger.
	c.Eq("child."+f.asker, q.Ledger, "default ledger")
	c.Eq(int64(1), q.Rev, "rev starts at 1")
	c.Eq(int64(1), q.Seq, "seq starts at 1")
	c.Eq(int64(0), q.DeliveredSeq, "nothing delivered yet")
	c.Eq(questions.StateOpen, q.State, "state")
	c.Eq(questions.TurnOperator, q.Turn, "a new question waits on the operator")
	c.True(q.AnsweredRev == nil, "an open question has no answered rev")
	c.True(q.AnsweredAt == nil, "an open question has no answered time")
	c.Len(q.Options, 2, "options")
	c.Eq("drop the template condition", q.Options[1].Label, "option label")
	c.Eq("b", q.Recommended, "recommended")

	c.Len(q.Events, 1, "the create event")
	c.Eq(int64(1), q.Events[0].Seq, "create seq")
	c.Eq(questions.AuthorAsker, q.Events[0].AuthorKind, "create author kind")
	c.Eq(f.asker, q.Events[0].Author, "create author")
	c.Eq(questions.EventCreate, q.Events[0].Kind, "create kind")
	c.Eq(int64(1), q.Events[0].Rev, "create rev")
}

func TestCreateGroupsQuestions(t *testing.T) {
	c := assert.NewAborting(t)
	f := newFixture(t)
	first := f.input()
	first.NewGroup = true
	q1 := f.create(t, first)
	c.True(len(q1.GroupID) > 2 && q1.GroupID[:2] == "g_", "group id %q is not a g_ id", q1.GroupID)

	second := f.input()
	second.GroupID = q1.GroupID
	q2 := f.create(t, second)
	c.Eq(q1.GroupID, q2.GroupID, "the second question joined the group")

	// A group belongs to one owner, ledger and asker: another asker cannot
	// attach to it.
	third := f.input()
	third.GroupID = q1.GroupID
	_, err := f.store.Create(context.Background(), f.owner, f.closed, "other", third)
	c.ErrorIs(err, questions.ErrGroup, "another asker joined the group")

	// Nor can the same asker attach it from a different ledger.
	fourth := f.input()
	fourth.GroupID = q1.GroupID
	fourth.Ledger = "project.elsewhere"
	_, err = f.store.Create(context.Background(), f.owner, f.asker, "asker", fourth)
	c.ErrorIs(err, questions.ErrGroup, "a different ledger joined the group")

	// An unknown group is refused rather than silently minted.
	fifth := f.input()
	fifth.GroupID = "g_does_not_exist"
	_, err = f.store.Create(context.Background(), f.owner, f.asker, "asker", fifth)
	c.ErrorIs(err, questions.ErrGroup, "an unknown group was accepted")

	c.Eq(2, f.questionCount(t), "a refused create wrote a row")
}

func TestCreateRefusesInvalidInputAndWritesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f := newFixture(t)
	in := f.input()
	in.Title = ""
	_, err := f.store.Create(context.Background(), f.owner, f.asker, "asker", in)
	var ve *questions.ValidationError
	c.True(errors.As(err, &ve), "an empty title was accepted")
	c.Eq("title", ve.Field, "field")
	c.Eq(0, f.questionCount(t), "a refused create wrote a row")
}
