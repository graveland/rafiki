// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"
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

func TestInboxSweepAgesTerminalRowsAndRepairsPastLockedTargets(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	db := inboxdb.New(pool)
	ctx := t.Context()
	c := newTestController(t)
	c.daemonID = newChildID()
	c.inbox = c.newInboxQueue(db)
	const lockedChild, lockedQueue, readyChild = "a_locked_child", "b_locked_queue", "c_ready"
	for _, child := range []string{lockedChild, lockedQueue, readyChild} {
		_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, daemon_id, closed_at)
 VALUES ($1,'fundi','exited',now(),$2,now())`, child, c.daemonID)
		ck.NoError(err)
	}
	accept := func(child string) string {
		t.Helper()
		in, err := db.Accept(ctx, inbox.Inbound{ChildID: child, Text: "test"})
		ck.NoError(err)
		return in.ID
	}
	first, second, sibling, ready := accept(lockedChild), accept(lockedQueue), accept(lockedQueue), accept(readyChild)
	expired := accept("unrelated")
	_, err := pool.Exec(ctx, `UPDATE conversations.agent_inbox SET state='consumed', accepted_at=$2 WHERE id=$1`,
		expired, time.Now().Add(-2*inboxRetention))
	ck.NoError(err)
	_, err = pool.Exec(ctx, `CREATE FUNCTION require_terminal_ttl_first() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   IF EXISTS (SELECT 1 FROM conversations.agent_inbox WHERE child_id='unrelated') THEN
     RAISE EXCEPTION 'repair ran before terminal cleanup';
   END IF;
   RETURN NEW;
 END; $$;
 CREATE TRIGGER require_terminal_ttl_first BEFORE UPDATE ON conversations.agent_inbox
 FOR EACH ROW EXECUTE FUNCTION require_terminal_ttl_first()`)
	ck.NoError(err)
	tx, err := pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SELECT child_id FROM conversations.child WHERE child_id=$1 FOR UPDATE`, lockedChild)
	ck.NoError(err)
	_, err = tx.Exec(ctx, `SELECT id FROM conversations.agent_inbox WHERE id=$1 FOR UPDATE`, second)
	ck.NoError(err)
	state := func(id string) string {
		t.Helper()
		var s string
		ck.NoError(pool.QueryRow(ctx, `SELECT coalesce((SELECT state FROM conversations.agent_inbox WHERE id=$1), 'absent')`, id).Scan(&s))
		return s
	}
	// Keep both locks held until after checking results. The timeout is only
	// a hang backstop: no timed unlock or ordering assumption decides success.
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.sweepInbox(sctx)
	ck.Eq("absent", state(expired))
	ck.Eq("dropped", state(ready))
	ck.Eq("dropped", state(sibling))
	ck.Eq("pending", state(first))
	ck.Eq("pending", state(second))
	ck.NoError(tx.Rollback(ctx))
	c.sweepInbox(ctx)
	ck.Eq("dropped", state(first))
	ck.Eq("dropped", state(second))
}

func TestInboxSweepRedactsReconciliationError(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureLogs(t)
	pool := scratchPool(t)
	db := inboxdb.New(pool)
	ctx := t.Context()
	c := newTestController(t)
	c.inbox = c.newInboxQueue(db)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, closed_at)
 VALUES ('redact','fundi','exited',now(),now());
 CREATE FUNCTION fail_inbox_repair() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'private-inbox-sentinel';
 END; $$;
 CREATE TRIGGER fail_inbox_repair BEFORE UPDATE ON conversations.agent_inbox
 FOR EACH ROW EXECUTE FUNCTION fail_inbox_repair()`)
	ck.NoError(err)
	_, err = db.Accept(ctx, inbox.Inbound{ChildID: "redact", Text: "test"})
	ck.NoError(err)
	c.sweepInbox(ctx)
	got := logs.String()
	ck.StrContains(got, "inbox: closed queue reconciliation failed")
	ck.StrContains(got, "sqlstate=P0001")
	ck.StrContains(got, "deadlineExceeded=false")
	ck.False(strings.Contains(got, "private-inbox-sentinel"))
}

func TestInboxSweepRedactsRecoveredDropAppendError(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureLogs(t)
	pool := scratchPool(t)
	db := inboxdb.New(pool)
	ctx := t.Context()
	c := newTestController(t)
	c.inbox = c.newInboxQueue(db)
	c.evlog = eventlogdb.New(pool)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, closed_at)
 VALUES ('redact_append','fundi','exited',now(),now());
 CREATE FUNCTION fail_drop_append() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   RAISE EXCEPTION USING ERRCODE = 'P0002', MESSAGE = 'private-drop-append-sentinel';
 END; $$;
 CREATE TRIGGER fail_drop_append BEFORE INSERT ON conversations.event_log
 FOR EACH ROW EXECUTE FUNCTION fail_drop_append()`)
	ck.NoError(err)
	in, err := db.Accept(ctx, inbox.Inbound{ChildID: "redact_append", Text: "private-drop-prompt-sentinel"})
	ck.NoError(err)
	live, cancel := c.native.Subscribe(in.ChildID)
	defer cancel()

	c.sweepInbox(ctx)
	got := logs.String()
	ck.StrContains(got, `msg="event log append" childId=redact_append type=error sqlstate=P0002 deadlineExceeded=false canceled=false`)
	ck.StrContains(got, "childId=redact_append count=1")
	ck.False(strings.Contains(got, "private-drop-"))
	var state string
	ck.NoError(pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, in.ID).Scan(&state))
	ck.Eq("dropped", state)
	rows, err := c.evlog.Read(ctx, in.ChildID, -1, 10)
	ck.NoError(err)
	ck.Len(rows, 0)
	select {
	case ev := <-live:
		ck.Nil(ev.Ordinal)
		ck.Eq("inbox_dropped", ev.GetError().GetCode())
		ck.Eq("1 undelivered message(s) dropped: child forgotten", ev.GetError().GetMessage())
	case <-time.After(time.Second):
		t.Fatal("no live inbox_dropped event after failed append")
	}
}

func TestInboxSweepRedactsTerminalTTLErrorAndStillRepairs(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureLogs(t)
	pool := scratchPool(t)
	db := inboxdb.New(pool)
	ctx := t.Context()
	c := newTestController(t)
	c.inbox = c.newInboxQueue(db)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, closed_at)
 VALUES ('repair_after_ttl','fundi','exited',now(),now());
 CREATE FUNCTION fail_terminal_ttl() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   RAISE EXCEPTION USING ERRCODE = 'P0003', MESSAGE = 'private-terminal-ttl-sentinel';
 END; $$;
 CREATE TRIGGER fail_terminal_ttl BEFORE DELETE ON conversations.agent_inbox
 FOR EACH ROW EXECUTE FUNCTION fail_terminal_ttl()`)
	ck.NoError(err)
	old, err := db.Accept(ctx, inbox.Inbound{ChildID: "unrelated", Text: "test"})
	ck.NoError(err)
	_, err = pool.Exec(ctx, `UPDATE conversations.agent_inbox SET state='consumed', accepted_at=$2 WHERE id=$1`, old.ID, time.Now().Add(-2*inboxRetention))
	ck.NoError(err)
	recovered, err := db.Accept(ctx, inbox.Inbound{ChildID: "repair_after_ttl", Text: "test"})
	ck.NoError(err)

	c.sweepInbox(ctx)
	got := logs.String()
	ck.StrContains(got, `msg="inbox: sweep failed" sqlstate=P0003 deadlineExceeded=false canceled=false`)
	ck.False(strings.Contains(got, "private-terminal-ttl-sentinel"))
	var state string
	ck.NoError(pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, old.ID).Scan(&state))
	ck.Eq("consumed", state)
	ck.NoError(pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, recovered.ID).Scan(&state))
	ck.Eq("dropped", state)
}
