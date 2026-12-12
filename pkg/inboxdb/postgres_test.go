// SPDX-License-Identifier: Apache-2.0

package inboxdb_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inbox/inboxtest"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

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

func TestPostgresConformance(t *testing.T) {
	pool := testPool(t)
	inboxtest.RunConformance(t, func(t *testing.T) (inbox.Store, string) {
		// A prefix unique per subtest keeps a shared database from letting one
		// run see another's rows -- the residue lesson from the integration
		// suite applies to every DB-backed test in this repo.
		pfx := "c_" + t.Name() + "_"
		id, err := inbox.NewID()
		assert.NewAborting(t).NoError(err, "NewID")
		pfx += id + "_"
		t.Cleanup(func() {
			_, _ = pool.Exec(context.Background(),
				"DELETE FROM conversations.agent_inbox WHERE child_id LIKE $1", pfx+"%")
		})
		return inboxdb.New(pool), pfx
	})
}

// A failed insert names the row it offered: the caller cannot tell a refused
// insert from a committed one whose reply was lost, and must be able to track
// the row either way.
func TestAcceptErrorNamesTheOfferedID(t *testing.T) {
	c := assert.NewAborting(t)
	s := inboxdb.New(testPool(t))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, accept := range []func() (inbox.Inbound, error){
		func() (inbox.Inbound, error) {
			return s.Accept(ctx, inbox.Inbound{ChildID: "c_offered", Mode: inbox.ModeSteer, Text: "x"})
		},
		func() (inbox.Inbound, error) {
			return s.AcceptPeer(ctx, inbox.Inbound{ChildID: "c_offered", Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "A", Text: "x"}, "d")
		},
	} {
		row, err := accept()
		c.ErrorIs(err, context.Canceled)
		c.Len(row.ID, 22, "the offered id")
	}
}

// The Postgres-only concurrency test (a real contention barrier around
// markSentSQL) lives in postgres_internal_test.go, in package inboxdb rather
// than inboxdb_test: it needs to execute the real markSentSQL constant
// directly and read pgconn.CommandTag.RowsAffected, neither of which is
// visible through the exported inbox.Store interface.

// questionFixture is one live child row this daemon owns, plus the scratch
// prefix its rows are cleaned up by.
type questionFixture struct {
	pool     *pgxpool.Pool
	daemonID string
	childID  string
	prefix   string
}

// newQuestionFixture inserts a child row under a per-run unique prefix, so a
// shared test database never has one run read another's rows.
func newQuestionFixture(t *testing.T, status string, closed bool) *questionFixture {
	t.Helper()
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	pfx := "c_question_" + t.Name() + "_"
	id, err := inbox.NewID()
	c.NoError(err, "NewID")
	pfx += id + "_"
	f := &questionFixture{pool: pool, daemonID: pfx + "daemon", childID: pfx + "asker", prefix: pfx}
	var closedAt any
	if closed {
		closedAt = time.Now()
	}
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child
		(child_id, kind, status, spawned_at, daemon_id, closed_at)
		VALUES ($1, 'fundi', $2, now(), $3, $4)`, f.childID, status, f.daemonID, closedAt)
	c.NoError(err, "insert child row")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			"DELETE FROM conversations.agent_inbox WHERE child_id LIKE $1", pfx+"%")
		_, _ = pool.Exec(context.Background(),
			"DELETE FROM conversations.child WHERE child_id LIKE $1", pfx+"%")
	})
	return f
}

func (f *questionFixture) inbound(key string) inbox.Inbound {
	return inbox.Inbound{
		ChildID: f.childID,
		Mode:    inbox.ModeSteer,
		Source:  "question",
		Key:     key,
		Text:    "the question frame",
	}
}

func (f *questionFixture) pending(t *testing.T) []inbox.Inbound {
	t.Helper()
	rows, err := inboxdb.New(f.pool).Pending(context.Background(), f.childID)
	assert.NewAborting(t).NoError(err, "Pending")
	return rows
}

// A question's row goes in on the caller's transaction for a live child and for
// an exited one: an exited asker still gets its row, and replayInbox delivers it
// on resume.
func TestAcceptQuestionTxInsertsForALiveAndAnExitedChild(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status string
		closed bool
	}{
		{"live", "running", false},
		{"exited", "exited", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx := context.Background()
			f := newQuestionFixture(t, tc.status, tc.closed)
			s := inboxdb.New(f.pool)

			tx, err := f.pool.Begin(ctx)
			c.NoError(err, "begin")
			defer func() { _ = tx.Rollback(ctx) }()
			row, ok, err := s.AcceptQuestionTx(ctx, tx, f.inbound("q_1"), f.daemonID)
			c.NoError(err, "accept")
			c.True(ok, "a %s child was refused", tc.name)
			c.Eq("question", row.Source, "source")
			c.Eq(inbox.ModeSteer, row.Mode, "mode")
			c.Eq("q_1", row.Key, "coalesce key")
			c.NoError(tx.Commit(ctx), "commit")

			rows := f.pending(t)
			c.Len(rows, 1, "pending rows")
			c.Eq("q_1", rows[0].Key, "the row is keyed on the question id")
			c.Eq("the question frame", rows[0].Text, "text")
		})
	}
}

// A closed asker, and a child another daemon owns, get no row: the question
// commits alone and CatchUp delivers it if the child ever comes back.
func TestAcceptQuestionTxSkipsAClosedChildAndAnotherDaemonsChild(t *testing.T) {
	for _, tc := range []struct {
		name     string
		closed   bool
		daemonID func(f *questionFixture) string
	}{
		{"closed child", true, func(f *questionFixture) string { return f.daemonID }},
		{"another daemon's child", false, func(f *questionFixture) string { return f.daemonID + "_other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx := context.Background()
			f := newQuestionFixture(t, "running", tc.closed)
			s := inboxdb.New(f.pool)

			tx, err := f.pool.Begin(ctx)
			c.NoError(err, "begin")
			defer func() { _ = tx.Rollback(ctx) }()
			row, ok, err := s.AcceptQuestionTx(ctx, tx, f.inbound("q_1"), tc.daemonID(f))
			c.NoError(err, "%s: a refused insert must not error", tc.name)
			c.False(ok, "%s: a row was accepted", tc.name)
			c.Eq("", row.ID, "%s: no row id", tc.name)
			c.NoError(tx.Commit(ctx), "commit")
			c.Len(f.pending(t), 0, "%s: pending rows", tc.name)
		})
	}
}

// The insert joins the caller's transaction, so a rollback takes the row with
// it: that is what makes "the record and the notification commit together" true.
func TestAcceptQuestionTxRollsBackWithTheCaller(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	f := newQuestionFixture(t, "running", false)
	s := inboxdb.New(f.pool)

	tx, err := f.pool.Begin(ctx)
	c.NoError(err, "begin")
	_, ok, err := s.AcceptQuestionTx(ctx, tx, f.inbound("q_1"), f.daemonID)
	c.NoError(err, "accept")
	c.True(ok, "the insert was refused")
	c.NoError(tx.Rollback(ctx), "rollback")
	c.Len(f.pending(t), 0, "a rolled-back row survived")
}
