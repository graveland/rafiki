// SPDX-License-Identifier: Apache-2.0

package inbox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// PeerSource marks an agent message from a sender that is not an ancestor of
// its target. The row's Key holds the verified sender ID, not a coalescing key.
// Only DeliverPeer dispatches such a row: the ordinary path's coalescer
// replaces rows by key and caps bytes, and a peer message is never replaced,
// truncated or dropped. Store.Pending does not return these rows.
const PeerSource = "!agent-message"

// PeerMetaPage is how many pending peer rows DeliverPeer reads per page. Pages
// carry no bodies, so a large held backlog costs metadata reads, not memory.
const PeerMetaPage = 256

// PeerMeta is one pending peer row without its body or attachments. Size is
// the stored byte length of the body plus the attachment JSON: a lower bound
// of the row's share of a delivered frame, which lets the caller stop reading
// before it has selected more bodies than one frame can carry.
type PeerMeta struct {
	ID         string
	Key        string
	Size       int
	AcceptedAt time.Time
}

// PeerStore is the part of a store that serves peer rows in bounded reads.
// Both reads are scoped to one child and return pending rows only, oldest
// first, ties broken by ID.
type PeerStore interface {
	// PendingPeerMeta returns at most limit pending peer rows of childID that
	// come strictly after the cursor row (afterAt, afterID). A zero afterAt
	// starts at the oldest row.
	PendingPeerMeta(ctx context.Context, childID string, afterAt time.Time, afterID string, limit int) ([]PeerMeta, error)
	// PeerRows returns the pending peer rows of childID named by ids, with
	// their bodies and attachments.
	PeerRows(ctx context.Context, childID string, ids []string) ([]Inbound, error)
}

// PeerVerdict is a selection decision for one pending peer row.
type PeerVerdict int

const (
	// PeerTake puts the row in the batch being built.
	PeerTake PeerVerdict = iota
	// PeerSkip leaves the row pending and keeps scanning.
	PeerSkip
	// PeerStop leaves this and every later row pending and ends the scan.
	PeerStop
)

type peerWrite struct {
	ids []string
	ack bool
}

func (q *Queue) finishPeerWrite(ctx context.Context, childID string, w peerWrite) error {
	mark := q.cfg.Store.MarkConsumed
	if w.ack {
		mark = q.cfg.Store.MarkSent
	}
	if err := mark(ctx, w.ids); err != nil {
		return err
	}
	q.peerWrites.Delete(childID)
	return nil
}

// DeliverPeer hands at most one batch of childID's pending peer rows to
// deliver, under the same per-child lock as ordinary delivery, Consume, Reset
// and Drop.
//
// Selection reads metadata in pages of PeerMetaPage and asks pick about each
// row in order; only the rows it takes are then read with their bodies, so the
// bodies in memory are bounded by what pick admits, never by the backlog.
// deliver receives those rows in order and returns the IDs it handed to the
// child (a prefix of what it received) and whether an ack will follow.
//
// A failed state write after a successful hand-off is retried by the next
// call before anything else is selected, so the same rows are never written to
// the child twice in one launch. delivered reports whether a batch went out,
// remaining whether any pending peer row is left after it.
func (q *Queue) DeliverPeer(ctx context.Context, childID string, pick func(PeerMeta) PeerVerdict, deliver func([]Inbound) ([]string, bool, error)) (delivered, remaining bool, err error) {
	ps, ok := q.cfg.Store.(PeerStore)
	if !ok {
		return false, true, errors.New("inbox: store does not serve peer rows")
	}
	unlock := q.locks.lock(childID)
	defer unlock()
	if v, ok := q.peerWrites.Load(childID); ok {
		if err := q.finishPeerWrite(ctx, childID, v.(peerWrite)); err != nil {
			return false, true, err
		}
	}
	scanned := 0
	var take []string
	var afterAt time.Time
	var afterID string
scan:
	for {
		page, err := ps.PendingPeerMeta(ctx, childID, afterAt, afterID, PeerMetaPage)
		if err != nil {
			return false, true, err
		}
		for _, m := range page {
			scanned++
			switch pick(m) {
			case PeerTake:
				take = append(take, m.ID)
			case PeerStop:
				break scan
			}
		}
		if len(page) < PeerMetaPage {
			break
		}
		last := page[len(page)-1]
		afterAt, afterID = last.AcceptedAt, last.ID
	}
	if len(take) == 0 {
		return false, scanned > 0, nil
	}
	rows, err := ps.PeerRows(ctx, childID, take)
	if err != nil {
		return false, true, err
	}
	if len(rows) == 0 {
		return false, scanned > 0, nil
	}
	ids, ack, err := deliver(rows)
	if err != nil || len(ids) == 0 {
		return false, true, err
	}
	w := peerWrite{ids: ids, ack: ack}
	q.peerWrites.Store(childID, w)
	remaining = scanned > len(ids)
	if err := q.finishPeerWrite(ctx, childID, w); err != nil {
		return true, remaining, fmt.Errorf("inbox: record peer delivery for %s: %w", childID, err)
	}
	return true, remaining, nil
}
