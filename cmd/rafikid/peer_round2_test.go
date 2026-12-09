// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/store"
)

func TestPeerPostgresPageIsNotABatch(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,status,spawned_at) VALUES('recipient','fundi','idle',now())`)
	ck.NoError(err)
	db := inboxdb.New(pool)
	h := peerFixture(t, protocol.StatusIdle)
	// Force a real PostgreSQL bookkeeping failure before it receives the
	// IDs, with reads and successful retry still on the production store.
	rows := &peerTestStore{Store: db}
	h.inbox = h.newInboxQueue(rows)
	for range peerBurst {
		h.send(t, "held", "wake")
		h.f.Advance(peerQuiet)
	}
	ck.Len(h.frames, 3)
	var wantIDs, heldIDs, fragments []string
	var attachments []inbox.Attachment
	for i := range 400 {
		if i%8 == 0 {
			heldIDs = append(heldIDs, h.send(t, "held", fmt.Sprintf("hold-%d", i)))
		}
		key := "A"
		if i%2 != 0 {
			key = "B"
		}
		text, err := renderAgentMessage(key, "", fmt.Sprintf("tiny %d", i))
		ck.NoError(err)
		var image []inbox.Attachment
		if i%61 == 0 {
			image = []inbox.Attachment{{MediaType: "image/png", Data: []byte{byte(i), 0xff}}}
		}
		wantIDs = append(wantIDs, h.send(t, key, text, image...))
		_, body, _ := inject.Classify(text)
		fragments = append(fragments, body)
		attachments = append(attachments, image...)
	}
	rows.failMark = true
	h.f.Advance(peerQuiet)
	ck.Len(h.frames, 4, "400 tiny eligible rows use one frame even when status stays idle")
	ck.Eq(strings.Join(fragments, "\n"), h.frames[3].Message)
	ck.EqDiff(attachments, h.frames[3].Attachments)
	var batchID string
	for id, frame := range h.sentFrames {
		if len(frame.rowIDs) > 1 {
			batchID = id
			ck.EqDiff(wantIDs, frame.rowIDs)
		}
	}
	ck.NotEq("", batchID)
	pending, err := db.Pending(ctx, "recipient")
	ck.NoError(err)
	ck.Len(pending, 450, "mark failure leaves every row durable")
	h.f.Advance(peerRetry)
	ck.Len(h.frames, 4, "mark retry never writes or debits the batch again")
	state, _ := h.peerStates.Load("recipient")
	ck.Eq(peerBurst-1, state.(*peerInboxState).credits["A"].tokens)
	ck.Eq(peerBurst-1, state.(*peerInboxState).credits["B"].tokens)
	pending, err = db.Pending(ctx, "recipient")
	ck.NoError(err)
	ck.Len(pending, len(heldIDs))
	for i, row := range pending {
		ck.Eq(heldIDs[i], row.ID)
	}
	h.consumeFrames([]string{batchID})
	h.sched.Stop()
	fresh := peerFixture(t, protocol.StatusIdle)
	fresh.inbox = fresh.newInboxQueue(db)
	fresh.recoverPeerInbox("recipient")
	fresh.f.Advance(0)
	ck.Len(fresh.frames, 1, "restart resets wake credits and drains pending rows")
	for _, frame := range fresh.sentFrames {
		ck.EqDiff(heldIDs, frame.rowIDs)
	}
}

func TestPeerFundiTakeoverAfterForeignLeaseLapses(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	c := f.ctrl
	// The test proves local dequeue, not a paid model call. Pin the only
	// configured seat to loopback so the resumed child cannot reach a provider.
	seat := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "fixture stops after dequeue", http.StatusBadRequest)
	}))
	t.Cleanup(seat.Close)
	c.providers = &providers.Set{DefaultProvider: "anthropic", Providers: map[string]providers.Provider{
		"anthropic": {Name: "anthropic", Kind: providers.KindAnthropic, BaseURL: seat.URL},
	}}
	c.daemonID, c.leases = "new-daemon", store.NewLeases(f.pool)
	fclock := clock.NewFakeClock(time.Now())
	c.clk, c.sched = fclock, sched.New(fclock, time.Second)
	t.Cleanup(c.sched.Stop)
	db := inboxdb.New(f.pool)
	c.inbox = c.newInboxQueue(db)
	const id = "foreign-peer-target"
	conversation := f.conversation(t)
	_, err := f.pool.Exec(ctx, `UPDATE conversations.conversation SET external_ref=$1 WHERE id=$2`, id, conversation)
	ck.NoError(err)
	rec := childstore.ChildRecord{ChildID: id, Kind: protocol.KindFundi, OwnerUserID: f.owner,
		DaemonID: "old-daemon", Labels: map[string]string{"rafiki/daemon": "old-daemon"},
		ConversationID: conversation, SessionID: conversation,
		Cwd: t.TempDir(), Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		Provider: "anthropic", Model: strings.TrimPrefix(baseRequest().Model, "anthropic/")}
	ck.NoError(f.store.Upsert(ctx, rec))
	lease, acquired, err := c.leases.Acquire(ctx, conversation, rec.DaemonID, time.Minute)
	ck.NoError(err)
	ck.True(acquired)
	c.loadChildren(ctx)
	snap, ok := c.st.Get(id)
	ck.True(ok)
	ck.Eq(protocol.StatusExited, snap.Status)
	ck.Eq(rec.DaemonID, snap.DaemonID)
	c.st.Insert(&childstore.Session{ChildID: "sender", Kind: protocol.KindFundi, OwnerUserID: f.owner})
	sp := newControllerSpawner(c, "sender")
	_, err = sp.Send(ctx, tools.SendSpec{ChildID: id, Message: "not here yet"})
	requireAgentSendError(t, err, protocol.ErrUnavailable, "peer messages must be sent through the target's daemon")
	ck.NoError(c.leases.Release(ctx, lease))
	_, err = c.Resume(ctx, id, "")
	ck.NoError(err)
	snap, ok = c.st.Get(id)
	ck.True(ok)
	ck.Eq(c.daemonID, snap.DaemonID)
	ck.Eq(c.daemonID, snap.Labels["rafiki/daemon"])

	// An old live snapshot and its old lease token cannot re-stamp the
	// committed foreign ownership, nor alter the row's status.
	rec.RefuseIfClosed = true
	rec.Status = string(protocol.StatusShuttingDown)
	ck.NotNil(f.store.UpsertSnapshot(ctx, rec, lease))
	ck.NotNil(f.store.UpsertSnapshot(ctx, rec, store.Lease{}))
	var daemon, label, status string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT daemon_id, labels->>'rafiki/daemon',status FROM conversations.child WHERE child_id=$1`, id).Scan(&daemon, &label, &status))
	ck.Eq(c.daemonID, daemon)
	ck.Eq(daemon, label)
	ck.Eq(string(protocol.StatusIdle), status)

	result, err := sp.Send(ctx, tools.SendSpec{ChildID: id, Message: "dispatch after takeover"})
	ck.NoError(err)
	ck.NotEq("", result.MessageID)
	fclock.Advance(peerQuiet)
	ck.Eventually(5*time.Second, "resumed fundi reader consumes the committed row", func() error {
		var state string
		if err := f.pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, result.MessageID).Scan(&state); err != nil {
			return err
		}
		if state != string(inbox.StateConsumed) {
			return fmt.Errorf("row is %s", state)
		}
		return nil
	})
}

type lostSnapshotAck struct{ *childstoredb.Store }

func (s lostSnapshotAck) UpsertSnapshot(ctx context.Context, rec childstore.ChildRecord, lease store.Lease) error {
	if err := s.Store.UpsertSnapshot(ctx, rec, lease); err != nil {
		return err
	}
	return errors.New("forced lost acknowledgement after commit")
}

func TestPeerTakeoverRetryAndLostSnapshotAck(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	c := f.ctrl
	c.daemonID, c.leases = "mine", store.NewLeases(f.pool)
	fclock := clock.NewFakeClock(time.Now())
	c.clk, c.sched = fclock, sched.New(fclock, time.Second)
	t.Cleanup(c.sched.Stop)
	db := inboxdb.New(f.pool)
	c.inbox = c.newInboxQueue(db)
	for _, mode := range []string{"recovery-retry", "lost-snapshot-ack"} {
		conv := f.conversation(t)
		rec := childstore.ChildRecord{ChildID: mode, Kind: protocol.KindFundi, OwnerUserID: f.owner,
			DaemonID: "theirs", Labels: map[string]string{"rafiki/daemon": "theirs"},
			ConversationID: conv, SessionID: conv, Status: string(protocol.StatusIdle), SpawnedAt: time.Now()}
		ck.NoError(f.store.Upsert(ctx, rec))
		ck.NoError(f.pool.QueryRow(ctx, `UPDATE conversations.child SET updated_at=now()-interval '2 minutes' WHERE child_id=$1 RETURNING updated_at`, mode).Scan(&rec.UpdatedAt))
		foreign, acquired, err := c.leases.Acquire(ctx, conv, "theirs", time.Minute)
		ck.NoError(err)
		ck.True(acquired)
		ck.False(c.recoverOneWithStop(rec, map[string]bool{conv: true}, nil))
		markers := func(want string) {
			t.Helper()
			snap, ok := c.st.Get(mode)
			ck.True(ok)
			ck.Eq(want, snap.DaemonID)
			ck.Eq(want, snap.Labels["rafiki/daemon"])
		}
		ck.NotNil(c.writeRecord(mode), "failed snapshot cannot take a foreign row")
		markers("theirs")
		if mode == "recovery-retry" {
			c.markRecoveryStopped(rec)
			markers("theirs")
			ck.NoError(c.leases.Release(ctx, foreign))
			fclock.Advance(time.Minute)
			markers("mine")
			ck.True(c.spawnClaims.tryClaim(mode))
			row, err := c.acceptAndDeliver(ctx, inbox.Inbound{ChildID: mode, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "sender", Text: "retry admitted"})
			c.spawnClaims.release(mode)
			ck.NoError(err)
			ck.NotEq("", row)
			continue
		}
		ck.NoError(c.leases.Release(ctx, foreign))
		mine, acquired, err := c.leases.Acquire(ctx, conv, "mine", time.Minute)
		ck.NoError(err)
		ck.True(acquired)
		c.trackLease(mode, mine)
		c.children = lostSnapshotAck{f.store}
		ck.NotNil(c.writeRecord(mode))
		markers("theirs")
		ck.True(c.spawnClaims.tryClaim(mode))
		_, err = c.acceptAndDeliver(ctx, inbox.Inbound{ChildID: mode, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "sender", Text: "uncertain"})
		c.spawnClaims.release(mode)
		requireAgentSendError(t, err, protocol.ErrUnavailable, "peer messages must be sent through the target's daemon")
		pending, err := db.Pending(ctx, mode)
		ck.NoError(err)
		ck.Empty(pending)
		c.children = f.store
		ck.NoError(c.writeRecord(mode))
		markers("mine")
		// In-memory ownership is a diagnostic, never the admission authority.
		_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET daemon_id='another' WHERE child_id=$1`, mode)
		ck.NoError(err)
		ck.True(c.spawnClaims.tryClaim(mode))
		_, err = c.acceptAndDeliver(ctx, inbox.Inbound{ChildID: mode, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "sender", Text: "stale local snapshot"})
		c.spawnClaims.release(mode)
		requireAgentSendError(t, err, protocol.ErrUnavailable, "peer target is no longer available here")
	}
}

func TestPeerPostgresFrameSplitAcrossPages(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,status,spawned_at) VALUES('recipient','fundi','idle',now())`)
	ck.NoError(err)
	h := peerFixture(t, protocol.StatusIdle)
	db := inboxdb.New(pool)
	h.inbox = h.newInboxQueue(db)
	var want []string
	for i := range inbox.PeerPageRows + 2 {
		want = append(want, h.send(t, "A", fmt.Sprintf("tiny-%d", i)))
	}
	big := strings.Repeat("z", protocol.MaxFrameBytes/2)
	want = append(want, h.send(t, "A", big), h.send(t, "A", big+" tail"))
	var got []string
	var lineIDs []string
	h.sendFrameFn = func(_ string, raw json.RawMessage) error {
		line, err := roundTripChildFrame(raw)
		ck.NoError(err)
		var frame struct{ ID, Message string }
		ck.NoError(json.Unmarshal(line, &frame))
		got = append(got, frame.Message)
		lineIDs = append(lineIDs, frame.ID)
		return nil
	}
	h.f.Advance(peerQuiet)
	ck.Len(got, 2, "only the frame byte limit splits the dispatch")
	_, first, _ := inject.Classify(got[0])
	_, second, _ := inject.Classify(got[1])
	ck.True(strings.HasPrefix(first, "tiny-0\n") && strings.HasSuffix(first, big))
	ck.True(second == big+" tail")
	ck.EqDiff(want[:len(want)-1], h.sentFrames[lineIDs[0]].rowIDs)
	ck.EqDiff(want[len(want)-1:], h.sentFrames[lineIDs[1]].rowIDs)
	state, _ := h.peerStates.Load("recipient")
	ck.Eq(peerBurst-2, state.(*peerInboxState).credits["A"].tokens)
	h.consumeFrames(lineIDs)
	n, err := h.inbox.Reset(ctx, "recipient")
	ck.NoError(err)
	ck.Eq(0, n)
	ck.Empty(h.pending(t))
}
