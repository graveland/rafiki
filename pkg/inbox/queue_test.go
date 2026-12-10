// SPDX-License-Identifier: Apache-2.0

package inbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"go.graveland.dev/rafiki/pkg/inbox"

	"github.com/multigres/testkit/assert"
)

type recorder struct {
	mu       sync.Mutex
	batches  []inbox.Batch
	awaitAck bool
	err      error
}

func (r *recorder) deliver(_ context.Context, b inbox.Batch) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return false, r.err
	}
	r.batches = append(r.batches, b)
	return r.awaitAck, nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.batches)
}

func newQueue(t *testing.T, rec *recorder, validate inbox.ValidateFn) (*inbox.Queue, inbox.Store) {
	t.Helper()
	st := inbox.NewMemory()
	return inbox.NewQueue(inbox.QueueConfig{
		Store:    st,
		Validate: validate,
		Deliver:  rec.deliver,
	}), st
}

func TestQueueValidateRunsBeforePersist(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &recorder{}
	boom := errors.New("child has exited")
	q, st := newQueue(t, rec, func(string) error { return boom })

	_, err := q.Accept(context.Background(), inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"})
	c.Require().ErrorIs(err, boom, "Accept err")
	rows, _ := st.Pending(context.Background(), "c_1")
	c.Empty(rows, "a refused message must not be persisted; got %d rows", len(rows))
}

func TestQueueDeliverMarksSentWhenAnAckIsComing(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &recorder{awaitAck: true}
	q, st := newQueue(t, rec, nil)
	ctx := context.Background()

	id, err := q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"})
	c.Require().NoError(err, "Accept")
	c.Require().NoError(q.DeliverAll(ctx, "c_1"), "DeliverAll")
	c.Require().Eq(1, rec.count(), "want 1 delivered batch, got")
	// The row is sent, not pending: a second drain must not deliver it again.
	c.Require().NoError(q.DeliverAll(ctx, "c_1"), "second DeliverAll")
	c.Require().Eq(1, rec.count(), "a sent row was delivered twice")
	c.Require().NoError(q.Consume(ctx, "c_1", []string{id}), "Consume")
	rows, _ := st.Pending(ctx, "c_1")
	c.Empty(rows, "consumed row is still pending")
}

func TestQueueDeliverConsumesImmediatelyWhenNoAckIsComing(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &recorder{awaitAck: false}
	q, st := newQueue(t, rec, nil)
	ctx := context.Background()

	if _, err := q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"}); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	c.Require().NoError(q.DeliverAll(ctx, "c_1"), "DeliverAll")
	// The row must actually be consumed, not merely absent from Pending for
	// some other reason (e.g. never delivered at all) -- Reset alone cannot
	// distinguish those, since ResetSent only moves StateSent rows and a row
	// stuck in StatePending also yields (0, nil).
	rows, _ := st.Pending(ctx, "c_1")
	c.Empty(rows, "a no-ack delivery must consume the row immediately; got %d rows still pending", len(rows))
	if n, err := q.Reset(ctx, "c_1"); err != nil || n != 0 {
		t.Errorf("Reset after a no-ack delivery = (%d, %v), want (0, nil): the row is terminal", n, err)
	}
}

func TestQueueDeliverLeavesRowsPendingOnFailure(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &recorder{err: errors.New("child not found")}
	q, st := newQueue(t, rec, nil)
	ctx := context.Background()

	if _, err := q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"}); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	c.Require().Error(q.DeliverAll(ctx, "c_1"), "DeliverAll must surface the delivery error")
	rows, _ := st.Pending(ctx, "c_1")
	c.Len(rows, 1, "a failed delivery must leave the row pending; got %d", len(rows))
}

func TestQueueDeliverFiltersBySource(t *testing.T) {
	c := assert.NewAborting(t)
	rec := &recorder{awaitAck: true}
	q, _ := newQueue(t, rec, nil)
	ctx := context.Background()

	for _, in := range []inbox.Inbound{
		{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "direct"},
		{ChildID: "c_1", Mode: inbox.ModePrompt, Source: "subagents", Text: "frag"},
	} {
		_, err := q.Accept(ctx, in)
		c.NoError(err, "Accept")
	}
	c.NoError(q.Deliver(ctx, "c_1", "subagents"), "Deliver")
	if rec.count() != 1 || rec.batches[0].Source != "subagents" {
		t.Fatalf("Deliver(source) delivered %+v, want only the subagents batch", rec.batches)
	}
}

// TestQueueSerializesDeliveryPerChild races 8 concurrent drains -- the
// immediate delivery racing the idle drain -- across 20 independent trials,
// each with a fresh queue, fresh row, and fresh assertion. A single trial's
// race is not reliably won by an unguarded bug (observed ~60% catch rate per
// trial, see the task report), so one trial is not a trustworthy gate; 20
// pushes the miss probability for a genuinely missing lock down to roughly
// 0.4^20 ~= 1e-8, and it still runs in milliseconds because nothing here
// sleeps.
func TestQueueSerializesDeliveryPerChild(t *testing.T) {
	c := assert.NewAborting(t)
	for trial := range 20 {
		rec := &recorder{awaitAck: true}
		q, _ := newQueue(t, rec, nil)
		ctx := context.Background()
		_, err := q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hi"})
		c.NoError(err, "trial %d: Accept", trial)

		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = q.DeliverAll(ctx, "c_1")
			}()
		}
		wg.Wait()
		c.Eq(1, rec.count(), "trial %d: concurrent drains delivered %d copies, want 1", trial, rec.count())
	}
}

// DeliverSteer upgrades grouped fragments to a steer so they enter a running
// turn, but leaves a direct message with the mode its sender chose.
func TestQueueDeliverSteerUpgradesFragmentsOnly(t *testing.T) {
	c := assert.NewAborting(t)
	rec := &recorder{}
	q, _ := newQueue(t, rec, nil)
	ctx := context.Background()

	_, err := q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Source: "subagents", Key: "w1", Text: "w1 done"})
	c.Require().NoError(err, "Accept fragment")
	_, err = q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModePrompt, Text: "hello"})
	c.Require().NoError(err, "Accept direct")

	c.Require().NoError(q.DeliverSteer(ctx, "c_1", "subagents"), "DeliverSteer")
	c.Require().Eq(1, rec.count(), "only the named source delivers")
	c.Eq(inbox.ModeSteer, rec.batches[0].Mode, "the fragment batch must be a steer")

	c.Require().NoError(q.DeliverAll(ctx, "c_1"), "DeliverAll")
	c.Require().Eq(2, rec.count(), "the direct message delivers on the drain")
	c.Eq(inbox.ModePrompt, rec.batches[1].Mode, "a direct message keeps its own mode")
}

// markSpy fails the next MarkSent when failMark is set and records every
// MarkSent it is asked for.
type markSpy struct {
	*inbox.Memory
	failMark bool
	marked   [][]string
}

func (s *markSpy) MarkSent(ctx context.Context, ids []string) error {
	s.marked = append(s.marked, ids)
	if s.failMark {
		s.failMark = false
		return errors.New("forced failed sent transition")
	}
	return s.Memory.MarkSent(ctx, ids)
}

// peerHandOffWithFailedMark accepts one peer row, hands it to a launch that
// will ack, and fails the sent mark, leaving that mark owed.
func peerHandOffWithFailedMark(t *testing.T) (*inbox.Queue, *markSpy, string, *[][]string) {
	t.Helper()
	c := assert.NewAborting(t)
	st := &markSpy{Memory: inbox.NewMemory(), failMark: true}
	q := inbox.NewQueue(inbox.QueueConfig{Store: st})
	ctx := context.Background()
	id, err := q.Accept(ctx, inbox.Inbound{ChildID: "c_1", Mode: inbox.ModeSteer, Source: inbox.PeerSource, Key: "A", Text: "hi"})
	c.NoError(err)
	var written [][]string
	pick := func(inbox.PeerMeta) inbox.PeerVerdict { return inbox.PeerTake }
	deliver := func(rows []inbox.Inbound) ([]string, bool, error) {
		var ids []string
		for _, r := range rows {
			ids = append(ids, r.ID)
		}
		written = append(written, ids)
		return ids, true, nil
	}
	delivered, _, err := q.DeliverPeer(ctx, "c_1", pick, deliver)
	c.True(delivered)
	c.Error(err, "the sent mark failed")
	return q, st, id, &written
}

// An exit after a failed sent mark owes that launch nothing: the next launch
// is handed the still-pending row, and it is never moved to sent unwritten.
func TestQueueResetDiscardsAnOwedPeerSentMark(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	q, st, id, written := peerHandOffWithFailedMark(t)
	_, err := q.Reset(ctx, "c_1")
	c.NoError(err)
	pick := func(inbox.PeerMeta) inbox.PeerVerdict { return inbox.PeerTake }
	delivered, remaining, err := q.DeliverPeer(ctx, "c_1", pick, func(rows []inbox.Inbound) ([]string, bool, error) {
		*written = append(*written, []string{rows[0].ID})
		return []string{rows[0].ID}, true, nil
	})
	c.NoError(err)
	c.True(delivered, "the next launch is handed the row")
	c.False(remaining)
	c.EqDeep([][]string{{id}, {id}}, *written)
	c.EqDeep([][]string{{id}, {id}}, st.marked, "sent only after the new launch was written to")
}

// A closed child's dropped rows are never marked sent by a later call.
func TestQueueDropDiscardsAnOwedPeerSentMark(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	q, st, id, _ := peerHandOffWithFailedMark(t)
	n, err := q.Drop(ctx, "c_1", "closed")
	c.NoError(err)
	c.Eq(1, n)
	_, _, err = q.DeliverPeer(ctx, "c_1", func(inbox.PeerMeta) inbox.PeerVerdict { return inbox.PeerTake },
		func([]inbox.Inbound) ([]string, bool, error) { return nil, false, errors.New("nothing to deliver") })
	c.NoError(err)
	c.EqDeep([][]string{{id}}, st.marked, "no owed mark is retried after the drop")
}
