// SPDX-License-Identifier: Apache-2.0

package inbox

import (
	"context"
	"time"

	"go.graveland.dev/rafiki/pkg/protocol"
)

// PeerSource marks lossless agent messaging. The row's Key holds the verified
// sender ID, not a coalescing key. Only DeliverPeer may dispatch it; the
// ordinary notification coalescer has lossy replacement and byte caps.
const PeerSource = "!agent-message"

// Bound each page read, not the pending queue or number of messages
// admitted. The byte budget is on stored payload, not the runtime's JSONL.
const (
	PeerPageRows  = 128
	PeerPageBytes = 2 * protocol.MaxFrameBytes
)

// PeerCursor is an exclusive keyset in durable acceptance order. The zero
// cursor starts at the beginning. It never outlives one locked handoff.
type PeerCursor struct {
	AcceptedAt time.Time
	ID         string
}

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

// DeliverPeer reads the durable peer rows under the same lock as ordinary
// delivery, Consume, Reset and Drop. selectAndDeliver hands off zero or one
// batch per call, reading as many pages as fit in the frame. A failed post-enqueue row transition is retried without
// issuing another frame. That fence is launch-local, not a new crash receipt.
func (q *Queue) DeliverPeer(ctx context.Context, childID string, quietIDs, heldSenders []string, eligible bool, selectAndDeliver func(next func() ([]Inbound, error)) ([]string, bool, error)) (bool, error) {
	unlock := q.locks.lock(childID)
	defer unlock()
	if v, ok := q.peerWrites.Load(childID); ok {
		if err := q.finishPeerWrite(ctx, childID, v.(peerWrite)); err != nil {
			return false, err
		}
	}
	if !eligible {
		return false, nil
	}
	var after PeerCursor
	ids, ack, err := selectAndDeliver(func() ([]Inbound, error) {
		rows, err := q.cfg.Store.PendingPeers(ctx, childID, quietIDs, heldSenders, after)
		if err == nil && len(rows) > 0 {
			last := rows[len(rows)-1]
			after = PeerCursor{AcceptedAt: last.AcceptedAt, ID: last.ID}
		}
		return rows, err
	})
	if err != nil || len(ids) == 0 {
		return false, err
	}
	w := peerWrite{ids: ids, ack: ack}
	q.peerWrites.Store(childID, w)
	return true, q.finishPeerWrite(ctx, childID, w)
}
