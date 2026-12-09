// SPDX-License-Identifier: Apache-2.0

package inbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// DeliverFn hands one assembled batch to a child.
//
// awaitAck says whether the child will confirm that the batch entered a turn.
// false means no confirmation is ever coming -- a claude child, which has no
// such signal, or an abort, which has no turn to enter -- and the queue marks
// the batch consumed on the spot. An error leaves every row pending.
type DeliverFn func(ctx context.Context, b Batch) (awaitAck bool, err error)

// RejectDelivery terminates an undeliverable batch without calling back into
// Queue from DeliverFn (the child's queue lock is already held). After runs
// only if the store committed a drop, for a diagnostic, never a receipt.
type RejectDelivery struct {
	Reason string
	After  func()
}

func (e *RejectDelivery) Error() string { return e.Reason }

// ValidateFn is the command-plane check that runs BEFORE a message is
// persisted: does this child exist, and can it still be sent to.
//
// It runs first on purpose. "Accepted and durably queued" is a promise, and
// making it to a caller whose child has already exited turns a clean error
// into a row nobody will ever consume.
type ValidateFn func(childID string) error

// QueueConfig configures a Queue. Store is required; the rest are optional.
type QueueConfig struct {
	Store    Store
	Validate ValidateFn
	Deliver  DeliverFn
	Batch    BatchConfig
}

// Queue is the seam between "a client submitted something for an agent" and
// "the agent received it", with the durability the seam always promised.
type Queue struct {
	cfg        QueueConfig
	locks      *keyedMutex
	peerWrites sync.Map // child id -> peerWrite, protected by that child’s queue lock
}

// NewQueue returns a Queue over cfg.Store.
func NewQueue(cfg QueueConfig) *Queue {
	return &Queue{cfg: cfg, locks: newKeyedMutex()}
}

// Accept validates, persists, and returns the row id. It does NOT deliver:
// the caller decides whether to attempt immediate delivery, because a
// submitter wants the round trip and a recovery replay does not.
func (q *Queue) Accept(ctx context.Context, in Inbound) (string, error) {
	if in.ChildID == "" {
		return "", errors.New("inbox: ChildID is required")
	}
	if q.cfg.Store == nil {
		return "", errors.New("inbox: no store configured")
	}
	if q.cfg.Validate != nil {
		if err := q.cfg.Validate(in.ChildID); err != nil {
			return "", err
		}
	}
	rec, err := q.cfg.Store.Accept(ctx, in)
	if err != nil {
		return "", err
	}
	return rec.ID, nil
}

// Deliver writes childID's pending rows for exactly one source. source == ""
// selects direct messages.
func (q *Queue) Deliver(ctx context.Context, childID, source string) error {
	return q.deliver(ctx, childID, &source, false)
}

// DeliverSteer is Deliver with every grouped batch upgraded to a steer, so it
// lands inside a turn already running instead of waiting for the next one.
//
// The upgrade is made here, at delivery, rather than when the row was accepted:
// whether a fragment should interrupt depends on whether the child is mid-turn
// when the debounce window closes, which is not known when it is queued. Direct
// messages (source "") keep the mode the sender chose.
func (q *Queue) DeliverSteer(ctx context.Context, childID, source string) error {
	return q.deliver(ctx, childID, &source, true)
}

// DeliverAll writes every pending row for childID. This is the drain: used on
// the child's idle transition (retrying anything a failed immediate delivery
// left behind) and by recovery replay after a restart.
func (q *Queue) DeliverAll(ctx context.Context, childID string) error {
	return q.deliver(ctx, childID, nil, false)
}

// Pull atomically retires and returns childID's pending rows: the read-side
// primitive for a consumer that delivers rows ITSELF rather than through the
// queue's Deliver function — today, the Connect Receive stream for script
// children (cmd/rafikid connect_script.go).
//
// It takes the same per-child lock deliver takes, so an immediate delivery
// racing this pull can never hand the same row to two consumers, and it marks
// the rows consumed BEFORE returning them: the same at-most-once contract the
// claude children already have (deliverInbox's doc — consumed on the write,
// because a runtime with no ack seam cannot confirm). Rows returned but never
// delivered over the wire are lost, exactly as they would be on a failed
// claude frame write.
func (q *Queue) Pull(ctx context.Context, childID string) ([]Inbound, error) {
	return q.PullWhere(ctx, childID, nil)
}

// PullWhere leaves rows whose delivery window is still open pending.
func (q *Queue) PullWhere(ctx context.Context, childID string, eligible func(Inbound) bool) ([]Inbound, error) {
	if q.cfg.Store == nil {
		return nil, nil
	}
	unlock := q.locks.lock(childID)
	defer unlock()

	rows, err := q.cfg.Store.Pending(ctx, childID)
	if err != nil || len(rows) == 0 {
		return rows, err
	}
	if eligible != nil {
		filtered := rows[:0]
		for _, r := range rows {
			if eligible(r) {
				filtered = append(filtered, r)
			}
		}
		rows = filtered
	}
	if len(rows) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	if err := q.cfg.Store.MarkConsumed(ctx, ids); err != nil {
		return nil, fmt.Errorf("inbox: pull %s: %w", childID, err)
	}
	return rows, nil
}

func (q *Queue) deliver(ctx context.Context, childID string, source *string, steer bool) error {
	if q.cfg.Store == nil || q.cfg.Deliver == nil {
		return nil
	}
	// Per child, read-coalesce-write is one critical section. Without it the
	// immediate delivery and the idle drain both read the same pending rows
	// and the child receives two copies.
	unlock := q.locks.lock(childID)
	defer unlock()

	rows, err := q.cfg.Store.Pending(ctx, childID)
	if err != nil {
		return err
	}
	{
		filtered := rows[:0:0]
		for _, r := range rows {
			if r.Source != PeerSource && (source == nil || r.Source == *source) {
				filtered = append(filtered, r)
			}
		}
		rows = filtered
	}
	if len(rows) == 0 {
		return nil
	}

	for _, b := range Coalesce(rows, q.cfg.Batch) {
		if steer && b.Source != "" && b.Mode == ModePrompt {
			b.Mode = ModeSteer
		}
		awaitAck, err := q.cfg.Deliver(ctx, b)
		var reject *RejectDelivery
		if errors.As(err, &reject) {
			n, err := q.cfg.Store.Reject(ctx, b.IDs, reject.Reason)
			if err != nil {
				return fmt.Errorf("inbox: reject batch for %s: %w", childID, err)
			}
			if n > 0 && reject.After != nil {
				reject.After()
			}
			continue
		}
		if err != nil {
			// Stop at the first failure rather than pressing on: a later
			// message must not overtake an earlier one that is still queued.
			return fmt.Errorf("inbox: deliver to %s: %w", childID, err)
		}
		if awaitAck {
			if err := q.cfg.Store.MarkSent(ctx, b.IDs); err != nil {
				return err
			}
			continue
		}
		if err := q.cfg.Store.MarkConsumed(ctx, b.IDs); err != nil {
			return err
		}
	}
	return nil
}

// Consume marks rows the child confirmed it took into a turn.
//
// childID takes the same per-child lock as Reset and Drop, even though the
// rows themselves carry no lock. Without it, a child's exit-triggered Reset
// racing a late ack's Consume can interleave as: Reset moves the row back to
// pending for redelivery, then Consume marks that same row consumed before
// anyone redelivers it -- the message is lost, silently, which is the one
// failure this whole package exists to close. The caller always has childID
// in hand alongside the row ids (it is recorded next to them wherever an ack
// arrives), so requiring it here costs nothing.
func (q *Queue) Consume(ctx context.Context, childID string, ids []string) error {
	if q.cfg.Store == nil || len(ids) == 0 {
		return nil
	}
	unlock := q.locks.lock(childID)
	defer unlock()
	return q.cfg.Store.MarkConsumed(ctx, ids)
}

// Reset returns childID's unconfirmed rows to pending. Call it when the child
// holding them died -- on its exit, and for each child this daemon resumes at
// startup. Never call it for a child another daemon is running.
func (q *Queue) Reset(ctx context.Context, childID string) (int, error) {
	if q.cfg.Store == nil {
		return 0, nil
	}
	unlock := q.locks.lock(childID)
	defer unlock()
	if v, ok := q.peerWrites.Load(childID); ok && v.(peerWrite).ack {
		q.peerWrites.Delete(childID)
	}
	return q.cfg.Store.ResetSent(ctx, childID)
}

// Drop terminates childID's undelivered rows. Call it when there will never
// be a turn to inject into.
func (q *Queue) Drop(ctx context.Context, childID, reason string) (int, error) {
	if q.cfg.Store == nil {
		return 0, nil
	}
	unlock := q.locks.lock(childID)
	defer unlock()
	n, err := q.cfg.Store.Drop(ctx, childID, reason)
	if err == nil {
		q.peerWrites.Delete(childID)
	}
	return n, err
}

// Reject terminates exactly the rows named — one batch that can never be
// delivered, as opposed to Drop's whole queue.
//
// It takes the same per-child lock as Consume and for the same reason: a
// child's exit-triggered Reset racing a Reject must not interleave into a row
// that is back to pending and therefore deliverable. Everything queued behind
// the rejected batch is left untouched and still goes.
func (q *Queue) Reject(ctx context.Context, childID string, ids []string, reason string) (int, error) {
	if q.cfg.Store == nil || len(ids) == 0 {
		return 0, nil
	}
	unlock := q.locks.lock(childID)
	defer unlock()
	return q.cfg.Store.Reject(ctx, ids, reason)
}

// Sweep deletes terminal rows older than before.
func (q *Queue) Sweep(ctx context.Context, before time.Time) (int, error) {
	if q.cfg.Store == nil {
		return 0, nil
	}
	return q.cfg.Store.Sweep(ctx, before)
}

var _ Accepter = (*Queue)(nil)
