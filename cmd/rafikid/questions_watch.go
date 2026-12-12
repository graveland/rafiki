// SPDX-License-Identifier: Apache-2.0

package main

import (
	"sync"

	"go.graveland.dev/rafiki/pkg/connectapi"
)

// questionHub fans committed question changes out to WatchQuestions subscribers,
// keyed by owner.
//
// It is daemon-local on purpose, like the tree watcher: a question written
// through another daemon is not pushed here, and a client sees it on its next
// reconnect (which resnapshots). Writes publish AFTER their commit, so a change
// a watcher sees is a change that is stored.
//
// The buffer is bounded per subscriber. A watcher that cannot keep up is
// DROPPED rather than blocking the writer: the stream then ends with
// ResourceExhausted and the client reconnects into a fresh snapshot, which is
// the only correct recovery for a client whose view has a hole.
type questionHub struct {
	mu     sync.Mutex
	owners map[string]map[*questionSub]struct{}
}

// questionWatchBuffer bounds one subscriber's backlog. A change is a whole
// question with its thread, so the bound is deliberately modest: a client 256
// changes behind is a client that should resnapshot.
const questionWatchBuffer = 256

type questionSub struct {
	owner   string
	ledger  string
	changes chan connectapi.QuestionChange
	dropped chan struct{}
	once    sync.Once
}

func newQuestionHub() *questionHub {
	return &questionHub{owners: make(map[string]map[*questionSub]struct{})}
}

// subscribe registers a watcher for one owner, optionally narrowed to one
// ledger. The returned subscription's Cancel must be called exactly once.
func (h *questionHub) subscribe(owner, ledger string) connectapi.QuestionSubscription {
	sub := &questionSub{
		owner:   owner,
		ledger:  ledger,
		changes: make(chan connectapi.QuestionChange, questionWatchBuffer),
		dropped: make(chan struct{}),
	}
	h.mu.Lock()
	if h.owners[owner] == nil {
		h.owners[owner] = make(map[*questionSub]struct{})
	}
	h.owners[owner][sub] = struct{}{}
	h.mu.Unlock()
	return connectapi.QuestionSubscription{
		Changes: sub.changes,
		Dropped: sub.dropped,
		Cancel:  func() { h.remove(sub) },
	}
}

func (h *questionHub) remove(sub *questionSub) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if subs, ok := h.owners[sub.owner]; ok {
		delete(subs, sub)
		if len(subs) == 0 {
			delete(h.owners, sub.owner)
		}
	}
}

// publish sends one committed question to the owner's watchers. A question in a
// final state is sent as a removal: it leaves the open view, and the change's
// seq still orders it against what a client holds.
func (h *questionHub) publish(row connectapi.QuestionRow) {
	q := row.Question
	if q.Owner == "" {
		return
	}
	ch := connectapi.QuestionChange{Seq: q.Seq}
	if q.State.Final() {
		ch.RemovedID = q.ID
	} else {
		rec := row
		ch.Question = &rec
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.owners[q.Owner] {
		if sub.ledger != "" && sub.ledger != q.Ledger {
			continue
		}
		select {
		case sub.changes <- ch:
		default:
			// Full: drop the watcher, which ends its stream with
			// ResourceExhausted and forces a resnapshot. Closing `dropped`
			// under the lock is safe because every reader selects on it
			// without needing the lock.
			sub.once.Do(func() { close(sub.dropped) })
			delete(h.owners[q.Owner], sub)
			if len(h.owners[q.Owner]) == 0 {
				delete(h.owners, q.Owner)
			}
		}
	}
}
