// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestMigrate0094Questions pins the operator-question tables: both exist with
// the columns the store reads, the two CHECKs refuse a state and an author kind
// outside their vocabularies, options defaults to an empty array, the thread
// references the question, and the down migration drops both tables.
func TestMigrate0094Questions(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	c.NoError(Migrate(ctx, pool), "migrate")

	for _, table := range []string{"question", "question_event"} {
		var exists bool
		c.NoError(pool.QueryRow(ctx,
			`SELECT to_regclass('conversations.'||$1) IS NOT NULL`, table).Scan(&exists),
			"probe conversations.%s", table)
		c.True(exists, "conversations.%s is missing after Migrate", table)
	}

	// The columns the store writes and reads, including the delivery cursor and
	// the nullable answer attribution.
	for _, col := range []string{"owner", "ledger", "group_id", "asked_by", "asked_by_name", "title",
		"body", "options", "recommended", "reason", "rev", "seq", "delivered_seq", "state",
		"answer_key", "answer_text", "answered_rev", "answered_at", "answered_by", "created_at",
		"updated_at"} {
		var exists bool
		c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			 WHERE table_schema = 'conversations' AND table_name = 'question' AND column_name = $1)`,
			col).Scan(&exists), "probe question.%s", col)
		c.True(exists, "question.%s is missing after Migrate", col)
	}

	// options defaults to an empty array, which is what a free-text question
	// means; a NULL would read as "no options" through a different path.
	if _, err := pool.Exec(ctx, `INSERT INTO conversations.question
		(id, owner, ledger, asked_by, title, body) VALUES ('q_probe', 'owner', 'ledger', 'child', 't', 'b')`); err != nil {
		t.Fatalf("insert a minimal question: %v", err)
	}
	var options, state string
	var rev, seq, delivered int64
	c.NoError(pool.QueryRow(ctx, `SELECT options::text, state, rev, seq, delivered_seq
		FROM conversations.question WHERE id = 'q_probe'`).Scan(&options, &state, &rev, &seq, &delivered),
		"read the defaults")
	c.Eq("[]", options, "options default")
	c.Eq("open", state, "state default")
	c.Eq(int64(1), rev, "rev default")
	c.Eq(int64(0), seq, "seq default")
	c.Eq(int64(0), delivered, "delivered_seq default")

	// A state outside the vocabulary is refused by the database, not just by Go.
	_, err := pool.Exec(ctx, `UPDATE conversations.question SET state = 'draft' WHERE id = 'q_probe'`)
	c.Error(err, "the state CHECK accepted 'draft'")

	// An empty owner is refused: every read and write is scoped to one.
	_, err = pool.Exec(ctx, `INSERT INTO conversations.question
		(id, owner, ledger, asked_by, title, body) VALUES ('q_probe2', '', 'ledger', 'child', 't', 'b')`)
	c.Error(err, "the owner CHECK accepted an empty owner")

	// The thread references the question and refuses an unknown author kind.
	_, err = pool.Exec(ctx, `INSERT INTO conversations.question_event
		(question_id, seq, author_kind, author, kind, rev)
		VALUES ('q_missing', 1, 'asker', 'child', 'create', 1)`)
	c.Error(err, "the thread accepted an event for a question that does not exist")

	_, err = pool.Exec(ctx, `INSERT INTO conversations.question_event
		(question_id, seq, author_kind, author, kind, rev)
		VALUES ('q_probe', 1, 'system', 'child', 'create', 1)`)
	c.Error(err, "the author_kind CHECK accepted 'system'")

	_, err = pool.Exec(ctx, `INSERT INTO conversations.question_event
		(question_id, seq, author_kind, author, kind, rev)
		VALUES ('q_probe', 1, 'asker', 'child', 'shrug', 1)`)
	c.Error(err, "the kind CHECK accepted 'shrug'")

	if _, err := pool.Exec(ctx, `INSERT INTO conversations.question_event
		(question_id, seq, author_kind, author, kind, rev)
		VALUES ('q_probe', 1, 'asker', 'child', 'create', 1)`); err != nil {
		t.Fatalf("insert the create event: %v", err)
	}

	// There is no MigrateTo API, so exercise the down migration directly: its
	// absence or a no-op body must fail this test rather than silently leaving
	// the tables behind.
	down, err := os.ReadFile("migrations/0094_questions.down.sql")
	c.NoError(err, "read down migration")
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatalf("apply down migration: %v", err)
	}
	for _, table := range []string{"question", "question_event"} {
		var exists bool
		c.NoError(pool.QueryRow(ctx,
			`SELECT to_regclass('conversations.'||$1) IS NOT NULL`, table).Scan(&exists),
			"probe conversations.%s after down", table)
		c.False(exists, "conversations.%s survived the down migration", table)
	}
}
