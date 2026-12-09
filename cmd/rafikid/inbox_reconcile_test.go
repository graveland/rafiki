// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestInboxSweepRepairsCommittedCloseAfterRestart(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	db := inboxdb.New(pool)
	children := childstoredb.New(pool)
	log := eventlogdb.New(pool)
	ctx := t.Context()
	daemon, foreign := newChildID(), newChildID()
	seed := func(owner string, row, closed bool) inbox.Inbound {
		t.Helper()
		child := newChildID()
		if row {
			_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, daemon_id, labels)
    VALUES ($1, 'fundi', 'exited', now(), $2, jsonb_build_object('rafiki/daemon', $2::text))`, child, owner)
			ck.NoError(err)
		}
		in, err := db.Accept(ctx, inbox.Inbound{ChildID: child, Text: child,
			Attachments: []inbox.Attachment{{MediaType: "image/png", Data: []byte("test")}}})
		ck.NoError(err)
		if closed {
			ck.NoError(children.Delete(ctx, child))
		}
		return in
	}
	closed := seed(daemon, true, false)
	sent, err := db.Accept(ctx, inbox.Inbound{ChildID: closed.ChildID, Text: newChildID()})
	ck.NoError(err)
	ck.NoError(db.MarkSent(ctx, []string{sent.ID}))
	// Exactly the durable state after close committed and before the daemon
	// announced closure or touched the inbox. No controller holds this child.
	ck.NoError(children.Delete(ctx, closed.ChildID))
	open := seed(daemon, true, false)
	orphan := seed(daemon, false, false)
	other := seed(foreign, true, true)
	ck.NoError(db.MarkSent(ctx, []string{other.ID}))
	activeClose := seed(daemon, true, true)
	check := func(in inbox.Inbound, want, reason string) {
		t.Helper()
		var state, why string
		ck.NoError(pool.QueryRow(ctx, `SELECT state, coalesce(drop_reason,'') FROM conversations.agent_inbox WHERE id=$1`, in.ID).Scan(&state, &why))
		ck.Eq(want, state)
		ck.Eq(reason, why)
	}
	boot := func() *Controller {
		c := newTestController(t)
		c.daemonID = daemon
		c.inbox = c.newInboxQueue(inboxdb.New(pool))
		c.evlog = log
		_, found := c.st.Get(closed.ChildID)
		ck.False(found)
		return c
	}
	c := boot()
	c.st.Insert(&childstore.Session{ChildID: activeClose.ChildID, Kind: protocol.KindFundi, Status: protocol.StatusExited})
	// Let two reconciliation attempts contend on the same pending/sent rows.
	// Neither attempt can change terminal state or report the other's update.
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- c.reconcileClosedInbox(ctx) }()
	}
	for range 2 {
		ck.NoError(<-errs)
	}
	check(closed, "dropped", "child forgotten")
	check(sent, "dropped", "child forgotten")
	check(activeClose, "pending", "")
	// Normal online close still owns the diagnostic for a registered child.
	c.st.Delete(activeClose.ChildID)
	c.dropInboxForForgotten(activeClose.ChildID, "child forgotten")
	check(activeClose, "dropped", "child forgotten")
	checkEvent := func(id string) {
		t.Helper()
		rows, err := log.Read(ctx, id, -1, 10)
		ck.NoError(err)
		ck.Eq(1, len(rows))
		ck.Eq("error", rows[0].Type)
		ck.StrContains(string(rows[0].Payload), "inbox_dropped")
	}
	checkEvent(closed.ChildID)
	checkEvent(activeClose.ChildID)
	_, err = pool.Exec(ctx, `UPDATE conversations.agent_inbox SET accepted_at = $1 WHERE id = ANY($2)`,
		time.Now().Add(-2*inboxRetention), []string{closed.ID, sent.ID, open.ID, orphan.ID, other.ID})
	ck.NoError(err)
	restarted := boot()
	restarted.runInboxSweep(ctx)
	restarted.runInboxSweep(ctx)
	checkEvent(closed.ChildID)
	checkEvent(activeClose.ChildID)
	for _, id := range []string{closed.ID, sent.ID} {
		var exists bool
		ck.NoError(pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.agent_inbox WHERE id=$1)`, id).Scan(&exists))
		ck.False(exists)
	}
	check(open, "pending", "")
	check(orphan, "pending", "")
	check(other, "sent", "")
}
