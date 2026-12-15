// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"sync"

	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

type toolNotice struct {
	kind   inject.Kind
	render func(context.Context) (string, error)
}

type toolNoticeQueue struct {
	entries []toolNotice
	busy    bool
	// Keep the reserved prefix intact while a renderer or delivery owns it.
	// A reset marks a prefix for filtering at settlement, not a new slice
	// for finish to accidentally consume using offsets from the old slice.
	dropContextBefore int
	contextDelivery   chan struct{}
}

type toolNoticeQueues struct {
	mu       sync.Mutex
	children map[string]*toolNoticeQueue
}

func (c *Controller) queueToolNotice(childID string, kind inject.Kind, body string) {
	c.queueToolNoticeRender(childID, kind, func(context.Context) (string, error) { return body, nil })
}

func (c *Controller) queueToolNoticeRender(childID string, kind inject.Kind, render func(context.Context) (string, error)) {
	q := &c.toolNotices
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.children == nil {
		q.children = make(map[string]*toolNoticeQueue)
	}
	child := q.children[childID]
	if child == nil {
		child = &toolNoticeQueue{}
		q.children[childID] = child
	}
	child.entries = append(child.entries, toolNotice{kind: kind, render: render})
}

// resetContextNotices is called in publication order, before appending a
// boundary or adopting a new Claude session. A root-scoped response already
// handed to a caller can't be rewritten: order its delivery (or failure) first.
// Rendering alone does not hold this fence, nor does a pin-only response.
func (c *Controller) resetContextNotices(childID string) {
	q := &c.toolNotices
	q.mu.Lock()
	child := q.children[childID]
	if child == nil {
		q.mu.Unlock()
		return
	}
	child.dropContextBefore = len(child.entries)
	delivery := child.contextDelivery
	if !child.busy {
		q.release(childID, child, 0)
	}
	q.mu.Unlock()
	if delivery != nil {
		<-delivery
	}
}

// release settles the original prefix, then removes invalidated warnings
// even on failure. Appends made after the reset aren't part of that prefix.
// q.mu must be held and no renderer may still read the slice.
func (q *toolNoticeQueues) release(childID string, child *toolNoticeQueue, consumed int) {
	clear(child.entries[:consumed])
	child.entries = child.entries[consumed:]
	end := max(0, child.dropContextBefore-consumed)
	if end != 0 {
		kept := child.entries[:0]
		for i, entry := range child.entries {
			if i >= end || entry.kind != inject.KindContextUsage {
				kept = append(kept, entry)
			}
		}
		clear(child.entries[len(kept):])
		child.entries = kept
	}
	child.dropContextBefore = 0
	if child.contextDelivery != nil {
		close(child.contextDelivery)
		child.contextDelivery = nil
	}
	child.busy = false
	if len(child.entries) == 0 {
		delete(q.children, childID)
	}
}

func (c *Controller) toolNoticesFor(childID string) toolmeta.NoticeSource {
	return func(ctx context.Context, maxBytes int) (string, func(bool)) {
		q := &c.toolNotices
		q.mu.Lock()
		child := q.children[childID]
		if child == nil || child.busy {
			q.mu.Unlock()
			return "", nil
		}
		child.busy = true
		entries := child.entries // existing entries are immutable until finish
		q.mu.Unlock()
		owner := ""
		if snap, ok := c.st.Get(childID); ok {
			owner = snap.OwnerUserID
		}
		scrub := c.scrubOwner(owner)
		var out string
		n := 0
		var once sync.Once
		finish := func(delivered bool) {
			once.Do(func() {
				q.mu.Lock()
				defer q.mu.Unlock()
				consumed := 0
				if delivered {
					consumed = n
				}
				q.release(childID, child, consumed)
			})
		}
		hasContext := false
		for _, entry := range entries {
			if ctx.Err() != nil {
				finish(false)
				return "", nil
			}
			body, err := entry.render(ctx)
			if err != nil {
				break // reserve only the successful prefix; retry this entry later
			}
			if body == "" {
				n++
				continue
			}
			envelope, err := inject.Render(entry.kind, body)
			if err != nil {
				n++
				continue
			}
			envelope = scrub(envelope)
			if len(envelope) > maxBytes {
				slog.Warn("tool notice exceeded the delivery limit; withholding content")
				envelope, _ = inject.Render(entry.kind, "Notice withheld: exceeds delivery limit.")
				envelope = scrub(envelope)
				if len(envelope) > maxBytes {
					n++ // no framed marker fits in the caller's budget
					continue
				}
			}
			candidate := envelope
			if out != "" {
				candidate = out + "\n\n" + envelope
			}
			// Scrubbing the join can grow it too. Do not deliver altered framing
			// across envelopes: let the next result carry the next whole notice.
			if len(candidate) > maxBytes || scrub(candidate) != candidate {
				break
			}
			hasContext = hasContext || entry.kind == inject.KindContextUsage
			out = candidate
			n++
		}
		if out == "" {
			finish(n != 0)
			return "", nil
		}
		if hasContext {
			q.mu.Lock()
			if child.dropContextBefore != 0 {
				q.mu.Unlock()
				finish(false)
				return "", nil // the boundary won during rendering; retry pins later
			}
			child.contextDelivery = make(chan struct{})
			q.mu.Unlock()
		}
		return out, finish
	}
}
