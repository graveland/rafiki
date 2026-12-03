// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/memwatch"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
)

const treeSubscriberCapacity = 256
const watchQueueCapacity = 1024

type treeSubscriber struct {
	prefix     string
	namedHuman bool
	changes    chan recall.Change
	dropped    chan struct{}
}

type treeSubscriptions struct {
	mu      sync.Mutex
	byOwner map[string]map[*treeSubscriber]struct{}
}

func (b *treeSubscriptions) subscribeActor(actor recall.Actor, prefix string) (*treeSubscriber, func()) {
	owner := actor.OwnerUserID
	s := &treeSubscriber{prefix: prefix, namedHuman: actor.NamedHuman() && actor.ChildID == "", changes: make(chan recall.Change, treeSubscriberCapacity), dropped: make(chan struct{})}
	b.mu.Lock()
	if b.byOwner == nil {
		b.byOwner = make(map[string]map[*treeSubscriber]struct{})
	}
	if b.byOwner[owner] == nil {
		b.byOwner[owner] = make(map[*treeSubscriber]struct{})
	}
	b.byOwner[owner][s] = struct{}{}
	b.mu.Unlock()
	return s, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.removeLocked(owner, s)
	}
}

func (b *treeSubscriptions) removeLocked(owner string, s *treeSubscriber) {
	delete(b.byOwner[owner], s)
	if len(b.byOwner[owner]) == 0 {
		delete(b.byOwner, owner)
	}
}

// treePathContains mirrors ltree ancestor-or-equal matching for in-process
// subscriptions. An empty prefix is the WatchTree wildcard.
func treePathContains(prefix, path string) bool {
	return prefix == "" || path == prefix || strings.HasPrefix(path, prefix+".")
}

func (b *treeSubscriptions) publish(ch recall.Change) {
	b.publishBatch([]recall.Change{ch})
}

// publishBatch reserves capacity before exposing any member. Only the consumer
// can change channel length while b.mu is held, and it can only free space.
func (b *treeSubscriptions) publishBatch(changes []recall.Change) {
	if len(changes) == 0 {
		return
	}
	owner := changes[0].OwnerUserID
	b.mu.Lock()
	defer b.mu.Unlock()
	for s := range b.byOwner[owner] {
		var matched [treeSubscriberCapacity]recall.Change
		n, space := 0, cap(s.changes)-len(s.changes)
		for _, ch := range changes {
			if ch.HumanOnly() && !s.namedHuman {
				continue
			}
			if !treePathContains(s.prefix, ch.Path) &&
				(ch.Op != recall.OpDeleteTree || !treePathContains(ch.Path, s.prefix)) {
				continue
			}
			if n == space {
				b.removeLocked(owner, s)
				close(s.dropped)
				n = 0
				break
			}
			matched[n] = ch
			n++
		}
		for _, ch := range matched[:n] {
			s.changes <- ch
		}
	}
}

// This also starts live delivery of committed child lifecycle notices.
func (c *Controller) startMemoryWatches(ctx context.Context, st memwatch.Store) {
	c.watches = st
	c.watchQueue = make(chan recall.Change, watchQueueCapacity)
	if st, ok := st.(lifecycleRefreshReader); ok {
		c.watchRefreshWake = make(chan struct{}, 1)
		c.watchWg.Go(func() { c.runLifecycleRefresh(ctx, st) })
	}
	c.watchWg.Go(func() {
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case ch := <-c.watchQueue:
				c.deliverMemoryWatch(ctx, ch)
			}
		}
	})
}

func (c *Controller) publishTreeChange(ch recall.Change) {
	c.treeSubscriptions.publish(ch)
	c.queueMemoryWatch(ch)
}

func (c *Controller) publishLifecycleChanges(changes []recall.Change, durable bool) {
	c.treeSubscriptions.publishBatch(changes)
	if durable {
		for _, ch := range changes {
			if ch.HumanOnly() {
				continue
			}
			select {
			case c.watchRefreshWake <- struct{}{}:
			default:
			}
			break
		}
		return
	}
	for _, ch := range changes {
		c.queueMemoryWatch(ch)
	}
}

func (c *Controller) queueMemoryWatch(ch recall.Change) {
	if ch.HumanOnly() || c.watchQueue == nil {
		return
	}
	select {
	case c.watchQueue <- ch:
	default:
		slog.Warn("memory watch queue full; dropping change", "owner", ch.OwnerUserID, "path", ch.Path)
	}
}

func (c *Controller) deliverMemoryWatch(lifetime context.Context, ch recall.Change) {
	if ch.HumanOnly() || c.evbuf == nil {
		return
	}
	ctx, cancel := context.WithTimeout(lifetime, 10*time.Second)
	defer cancel()
	match := c.watches.Match
	if ch.Op == recall.OpDeleteTree {
		match = c.watches.MatchSubtree
	}
	children, err := match(ctx, ch.OwnerUserID, ch.Path)
	if err != nil {
		slog.Warn("match memory watches", "owner", ch.OwnerUserID, "path", ch.Path, "error", err)
		return
	}
	writer := ch.WriterChildID
	if writer == "" {
		writer = "user"
	}
	key := ch.Path + "/" + ch.Name
	if ch.Kind == "task" && ch.Name == "" {
		key = ch.Path
	}
	fragment := fmt.Sprintf("%s %s %s by %s: %s", ch.Kind, ch.Op, key, writer, ch.FirstLine)
	for _, childID := range children {
		if childID != ch.WriterChildID && c.jobDeliverable(childID) {
			c.evbuf.Push(childID, string(inject.KindMemory), key, fragment)
		}
	}
}

func (c *Controller) closeMemoryWatches(ctx context.Context, childID string) {
	if c.watches != nil {
		if err := c.watches.CloseForChild(ctx, childID); err != nil {
			slog.Warn("close memory watches", "childId", childID, "error", err)
		}
	}
}

type memoryWatchBinding struct {
	st             memwatch.Store
	owner, childID string
}

func (c *Controller) memoryWatchesFor(owner, childID string) tools.WatchBinding {
	if c.watches == nil || owner == "" || childID == "" {
		return nil
	}
	return memoryWatchBinding{st: c.watches, owner: owner, childID: childID}
}

func (b memoryWatchBinding) bindActor(ctx context.Context) context.Context {
	return recall.WithActor(ctx, recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: b.owner, ChildID: b.childID})
}

func (b memoryWatchBinding) Add(ctx context.Context, prefix string) error {
	_, err := b.st.Add(b.bindActor(ctx), b.owner, b.childID, prefix)
	return err
}

func (b memoryWatchBinding) Remove(ctx context.Context, prefix string) error {
	return b.st.Remove(b.bindActor(ctx), b.childID, prefix)
}

func (b memoryWatchBinding) List(ctx context.Context) ([]string, error) {
	watches, err := b.st.List(b.bindActor(ctx), b.childID)
	if err != nil {
		return nil, err
	}
	prefixes := make([]string, 0, len(watches))
	for _, w := range watches {
		prefixes = append(prefixes, w.Prefix)
	}
	return prefixes, nil
}

type lifecycleRefreshReader interface {
	PendingLifecycleRefresh(context.Context, []string) ([]string, error)
}

// The wake is only a hint. A daemon may commit for a child served by another
// daemon, lose its wake during shutdown, or fail to read/deliver on the first
// try. Recheck the durable inbox independently of the volatile watch queue.
func (c *Controller) runLifecycleRefresh(ctx context.Context, st lifecycleRefreshReader) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.watchRefreshWake:
		case <-tick.C:
		}
		// Recovery already replays the inbox. Do not initiate another
		// wake until the boot walk has seeded the budget breach set.
		c.schedGate.mu.Lock()
		ready := c.schedGate.open
		c.schedGate.mu.Unlock()
		if ready {
			c.reconcileLifecycleRefresh(ctx, st)
		}
	}
}

func (c *Controller) ownsRefreshRecipient(id string) bool {
	snap, ok := c.st.Get(id)
	if !ok || snap.Status == protocol.StatusExited || snap.Status == protocol.StatusShuttingDown || !c.ownsChildRow(snap) {
		return false
	}
	return c.daemonID == "" || snap.Kind != protocol.KindFundi || c.holdsLease(id)
}

func (c *Controller) reconcileLifecycleRefresh(ctx context.Context, st lifecycleRefreshReader) {
	if c.st == nil || c.inbox == nil {
		return
	}
	var children []string
	for _, snap := range c.st.List() {
		if c.ownsRefreshRecipient(snap.ChildID) {
			children = append(children, snap.ChildID)
		}
	}
	for len(children) != 0 && ctx.Err() == nil {
		n := min(128, len(children))
		notices, stop := context.WithTimeout(ctx, 4*time.Second)
		c.deliverLifecycleNotices(notices, children[:n])
		stop()
		check, cancel := context.WithTimeout(ctx, 2*time.Second)
		ids, err := st.PendingLifecycleRefresh(check, children[:n])
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("reconcile memory watch refreshes", "error", err)
			}
			return // Retry from durable state, not a volatile work list.
		}
		children = children[n:]
		for _, id := range ids {
			if ctx.Err() != nil || !c.ownsRefreshRecipient(id) {
				continue
			}
			check, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := c.inbox.Deliver(check, id, string(inject.KindMemory))
			cancel()
			if err != nil && !quietDeferral(err) && ctx.Err() == nil {
				slog.Debug("memory watch refresh remains pending", "childId", id, "error", err)
			}
		}
	}
}
