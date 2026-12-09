// SPDX-License-Identifier: Apache-2.0

package inbox

import "context"

// PeerSource marks lossless agent messaging. The row's Key holds the verified
// sender ID, not a coalescing key. Only DeliverPeer may dispatch it; the
// ordinary notification coalescer has lossy replacement and byte caps.
const PeerSource = "!agent-message"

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
// batch per call. A failed post-enqueue row transition is retried without
// issuing another frame. That fence is launch-local, not a new crash receipt.
func (q *Queue) DeliverPeer(ctx context.Context, childID string, selectAndDeliver func([]Inbound) ([]string, bool, error)) (bool, error) {
	unlock := q.locks.lock(childID)
	defer unlock()
	if v, ok := q.peerWrites.Load(childID); ok {
		if err := q.finishPeerWrite(ctx, childID, v.(peerWrite)); err != nil {
			return false, err
		}
	}
	rows, err := q.cfg.Store.Pending(ctx, childID)
	if err != nil {
		return false, err
	}
	peers := rows[:0]
	for _, r := range rows {
		if r.Source == PeerSource {
			peers = append(peers, r)
		}
	}
	if len(peers) == 0 {
		return false, nil
	}
	ids, ack, err := selectAndDeliver(peers)
	if err != nil || len(ids) == 0 {
		return false, err
	}
	w := peerWrite{ids: ids, ack: ack}
	q.peerWrites.Store(childID, w)
	return true, q.finishPeerWrite(ctx, childID, w)
}
