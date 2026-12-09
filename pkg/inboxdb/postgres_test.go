// SPDX-License-Identifier: Apache-2.0

package inboxdb_test

import (
	"context"
	"errors"

	"os"
	"strings"
	"testing"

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

// TestPostgresAcceptPendingSurvivesReopen exercises the durable handoff before
// any delivery or timer exists. A fresh pool must see each successful Queue
// acceptance, including repeated bodies and all attachment bytes.
func TestPostgresAcceptPendingSurvivesReopen(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	reader, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	c.NoError(err, "open independent reader pool")
	t.Cleanup(reader.Close)
	id, err := inbox.NewID()
	c.NoError(err, "NewID")
	childID := "c_pending_" + id
	t.Cleanup(func() {
		_, err := reader.Exec(context.Background(),
			"DELETE FROM conversations.agent_inbox WHERE child_id = $1", childID)
		if err != nil {
			t.Errorf("clean pending fixture: %v", err)
		}
	})
	queue := inbox.NewQueue(inbox.QueueConfig{Store: inboxdb.New(pool)})
	in := inbox.Inbound{
		ChildID: childID,
		Mode:    inbox.ModeSteer,
		Text:    strings.Repeat("<&\r\n☃ ", 2048),
		Attachments: []inbox.Attachment{
			{MediaType: "image/png", Data: []byte{0x89, 'P', 'N', 'G', 0xff}},
			{MediaType: "image/jpeg", Data: []byte{0xff, 0xd8, 0x00, 0xff}},
		},
	}
	first, err := queue.Accept(ctx, in)
	c.NoError(err, "accept first")
	second, err := queue.Accept(ctx, in)
	c.NoError(err, "accept repeated payload")
	c.True(first != "" && second != "" && first != second, "both admissions must have distinct IDs")
	pool.Close()

	rows, err := inboxdb.New(reader).Pending(ctx, childID)
	c.NoError(err, "reopen pending inbox")
	c.Len(rows, 2, "both accepted rows must survive losing the writer")
	c.EqDiff([]string{first, second}, []string{rows[0].ID, rows[1].ID}, "pending IDs in acceptance order")
	for _, row := range rows {
		c.Eq(in.Mode, row.Mode, "accepted mode")
		c.Eq(in.Text, row.Text, "untruncated text")
		c.EqDiff(in.Attachments, row.Attachments, "exact bytes and attachment order")
	}
}

// The Postgres-only concurrency test (a real contention barrier around
// markSentSQL) lives in postgres_internal_test.go, in package inboxdb rather
// than inboxdb_test: it needs to execute the real markSentSQL constant
// directly and read pgconn.CommandTag.RowsAffected, neither of which is
// visible through the exported inbox.Store interface.

// A peer acceptance is tied to the recipient row, not just the submitter's
// earlier in-memory observation. A refusal must not allocate a pending row.
func TestPostgresPeerAdmissionFencesOwnerAndTombstone(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	unique, err := inbox.NewID()
	c.NoError(err)
	childID := "c_peer_admit_" + unique
	daemonID := "daemon-" + unique
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DELETE FROM conversations.agent_inbox WHERE child_id=$1", childID)
		c.NoError(err)
		_, err = pool.Exec(context.Background(), "DELETE FROM conversations.child WHERE child_id=$1", childID)
		c.NoError(err)
	})
	store := inboxdb.New(pool)
	in := inbox.Inbound{ChildID: childID, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "sender", Text: "same text",
		Attachments: []inbox.Attachment{{MediaType: "image/png", Data: []byte{0x89, 0x00, 0xff}}}}
	refuse := func(requestDaemon string) {
		t.Helper()
		row, err := store.AcceptPeer(ctx, in, requestDaemon)
		c.True(errors.Is(err, inboxdb.ErrPeerTargetChanged), "expected target refusal, got %v", err)
		c.Eq("", row.ID, "must not allocate a successful ID")
	}
	refuse(daemonID)
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,status,spawned_at,daemon_id,labels)
       VALUES($1,'fundi','idle',now(),$2,jsonb_build_object('rafiki/daemon',$2::text))`, childID, daemonID)
	c.NoError(err)
	refuse("other-daemon")
	first, err := store.AcceptPeer(ctx, in, daemonID)
	c.NoError(err)
	// Advancing the existing acceptance timestamp models a clock rollback and
	// makes it deterministic that the next clock_timestamp isn't enough to sort.
	_, err = pool.Exec(ctx, `UPDATE conversations.agent_inbox SET accepted_at=clock_timestamp()+interval '1 day' WHERE id=$1`, first.ID)
	c.NoError(err)
	second, err := store.AcceptPeer(ctx, in, daemonID)
	c.NoError(err)
	_, err = pool.Exec(ctx, `UPDATE conversations.child SET closed_at=now() WHERE child_id=$1`, childID)
	c.NoError(err)
	refuse(daemonID)
	rows, err := store.Pending(ctx, childID)
	c.NoError(err)
	c.Len(rows, 2)
	c.EqDiff([]string{first.ID, second.ID}, []string{rows[0].ID, rows[1].ID})
	for _, row := range rows {
		c.Eq(in.Text, row.Text)
		c.Eq(in.Key, row.Key)
		c.EqDiff(in.Attachments, row.Attachments)
	}
}
