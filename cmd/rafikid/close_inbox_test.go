// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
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

type lostCloseAckStore struct {
	*childstoredb.Store
	ackErr         error
	beforeIsClosed func(context.Context) error
}

func (s *lostCloseAckStore) Delete(ctx context.Context, id string) error {
	if err := s.Store.Delete(ctx, id); err != nil {
		return err
	}
	return s.ackErr
}

func (s *lostCloseAckStore) IsClosed(ctx context.Context, id string) (bool, error) {
	if s.beforeIsClosed != nil {
		if err := s.beforeIsClosed(ctx); err != nil {
			return false, err
		}
	}
	return s.Store.IsClosed(ctx, id)
}

type closeInboxDropProbe struct {
	*inboxdb.Store
	beforeDrop func(context.Context, string)
	dropCounts []int
}

func (s *closeInboxDropProbe) Drop(ctx context.Context, id, reason string) (int, error) {
	if s.beforeDrop != nil {
		s.beforeDrop(ctx, id)
	}
	n, err := s.Store.Drop(ctx, id, reason)
	s.dropCounts = append(s.dropCounts, n)
	return n, err
}

func TestCloseLostAcknowledgementReconcilesAdmittedInbox(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	c := newTestController(t)
	c.pool = pool
	c.daemonID = newChildID()
	children, db, log := childstoredb.New(pool), inboxdb.New(pool), eventlogdb.New(pool)
	lostAck := errors.New("lost close acknowledgement")
	store := &lostCloseAckStore{Store: children, ackErr: lostAck}
	c.children, c.evlog = store, log
	probe := &closeInboxDropProbe{Store: db}
	c.inbox = c.newInboxQueue(probe)
	c.inboxStore = db // Reconciliation requires the concrete PostgreSQL store.

	id := newChildID()
	const session = "old-session"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited,
		SessionID: session, Cwd: t.TempDir(), StartedAt: time.Now()})
	ck.NoError(c.writeRecord(id))

	// The decoys are absent from the local registry, so only the durable
	// ownership and tombstone predicates can protect them during repair.
	accept := func(childID, text string) inbox.Inbound {
		t.Helper()
		row, err := db.Accept(ctx, inbox.Inbound{ChildID: childID, Text: text})
		ck.NoError(err)
		return row
	}
	openID, foreignID := newChildID(), newChildID()
	for childID, owner := range map[string]string{openID: c.daemonID, foreignID: newChildID()} {
		ck.NoError(children.Upsert(ctx, childstore.ChildRecord{ChildID: childID, Kind: protocol.KindClaude,
			Status: string(protocol.StatusExited), SpawnedAt: time.Now(), DaemonID: owner,
			Labels: map[string]string{"rafiki/daemon": owner}}))
	}
	ck.NoError(children.Delete(ctx, foreignID))
	open, foreign := accept(openID, "owned but open"), accept(foreignID, "closed but foreign")
	prior := accept(id, "queued before close")
	ck.NoError(db.MarkSent(ctx, []string{prior.ID}))
	checkRow := func(row inbox.Inbound, state, reason string) {
		t.Helper()
		var gotState, gotReason, body string
		ck.NoError(pool.QueryRow(ctx, `SELECT state, coalesce(drop_reason,''), body
			FROM conversations.agent_inbox WHERE id=$1 AND child_id=$2`, row.ID, row.ChildID).Scan(&gotState, &gotReason, &body))
		ck.Eq(state, gotState)
		ck.Eq(reason, gotReason)
		ck.Eq(row.Text, body)
	}
	live, unsubscribe := c.native.Subscribe(id)
	defer unsubscribe()
	assertSilent := func() {
		t.Helper()
		rows, err := log.Read(ctx, id, -1, 10)
		ck.NoError(err)
		ck.Empty(rows)
		select {
		case ev := <-live:
			t.Fatalf("unexpected live event: %v", ev)
		default:
		}
	}

	ck.True(errors.Is(c.Close(id), lostAck))
	closed, err := children.IsClosed(ctx, id)
	ck.NoError(err)
	ck.True(closed)
	var storedSession string
	ck.NoError(pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&storedSession))
	ck.Eq(session, storedSession)
	checkRow(prior, "sent", "")
	assertSilent()

	prompt := inbox.Inbound{ChildID: id, Text: "sent during relaunch"}
	send := c.connectInbox()
	assertSendRefused := func(code string) {
		t.Helper()
		msgID, err := send.Accept(ctx, prompt)
		ck.Eq("", msgID)
		ck.Eq(code, controllerError(t, err).Code)
	}
	assertSendRefused(protocol.ErrChildExited)

	// Run the real Send accepter at the durable-read boundary, with Resume
	// still on the stack holding its claim. No launch or clock race is needed.
	store.beforeIsClosed = func(ctx context.Context) error {
		var err error
		prompt.ID, err = send.Accept(ctx, prompt)
		return err
	}
	t.Setenv("CLAUDE_BINARY", fakePiBin(t))
	_, err = c.Resume(ctx, id, "")
	refusal := controllerError(t, err)
	ck.Eq(protocol.ErrNotResumable, refusal.Code)
	ck.Eq("child has been closed: "+id, refusal.Message)
	ck.True(prompt.ID != "", "send was not admitted during the relaunch claim")
	assertSendRefused(protocol.ErrChildExited)
	snap, registered := c.st.Get(id)
	ck.True(registered)
	ck.Eq(protocol.StatusExited, snap.Status)
	ck.Eq(session, snap.SessionID)
	_, running := c.cm.Get(id)
	ck.False(running)
	ck.NoError(c.reconcileClosedInbox(ctx))
	checkRow(prior, "sent", "")
	checkRow(prompt, "pending", "")
	assertSilent()

	// Interleave the real competing sweep after Close has unregistered the
	// child but before its normal UPDATE. Repair wins both rows; the normal
	// UPDATE must not count them or produce a second diagnostic.
	probe.beforeDrop = func(ctx context.Context, childID string) {
		ck.Eq(id, childID)
		_, registered := c.st.Get(id)
		ck.False(registered)
		ck.NoError(c.reconcileClosedInbox(ctx))
		checkRow(prior, "dropped", "child forgotten")
		checkRow(prompt, "dropped", "child forgotten")
	}
	store.ackErr = nil
	ck.NoError(c.Close(id))
	ck.EqDeep([]int{0}, probe.dropCounts)
	assertSendRefused(protocol.ErrChildNotFound)
	ck.NoError(c.reconcileClosedInbox(ctx))
	var count int
	ck.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE child_id=$1`, id).Scan(&count))
	ck.Eq(2, count, "refused sends must not create extra rows")
	checkRow(open, "pending", "")
	checkRow(foreign, "pending", "")
	for _, childID := range []string{openID, foreignID} {
		rows, err := log.Read(ctx, childID, -1, 10)
		ck.NoError(err)
		ck.Empty(rows)
	}

	rows, err := log.Read(ctx, id, -1, 10)
	ck.NoError(err)
	ck.Len(rows, 2)
	ck.Eq("child_closed", rows[0].Type)
	ck.Eq("error", rows[1].Type)
	const dropMessage = "2 undelivered message(s) dropped: child forgotten"
	drop, err := rows[1].Decode()
	ck.NoError(err)
	ck.Eq("inbox_dropped", drop.GetError().GetCode())
	ck.Eq(dropMessage, drop.GetError().GetMessage())
	for i := range rows {
		select {
		case ev := <-live:
			ck.True(ev.Ordinal != nil)
			ck.Eq(rows[i].Ordinal, *ev.Ordinal)
			if i == 0 {
				ck.True(ev.GetChildClosed() != nil)
			} else {
				ck.Eq("inbox_dropped", ev.GetError().GetCode())
				ck.Eq(dropMessage, ev.GetError().GetMessage())
			}
		default:
			t.Fatalf("missing live event for durable ordinal %d", rows[i].Ordinal)
		}
	}
	select {
	case ev := <-live:
		t.Fatalf("duplicate live event: %v", ev)
	default:
	}
}
