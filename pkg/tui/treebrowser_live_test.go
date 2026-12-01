// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

type treeLiveTestControl struct {
	treeTestControl
	watching  chan string
	done      chan struct{}
	changes   chan *rafikiv1.TreeChange
	failFirst bool
	opens     atomic.Int32
}

func (s *treeLiveTestControl) WatchTree(ctx context.Context, req *connect.Request[rafikiv1.WatchTreeRequest], stream *connect.ServerStream[rafikiv1.TreeChange]) error {
	if s.opens.Add(1) == 1 && s.failFirst {
		return connect.NewError(connect.CodeUnavailable, errors.New("first call fails"))
	}
	defer close(s.done)
	if err := stream.Send(nil); err != nil {
		return err
	}
	s.watching <- req.Msg.GetPrefix()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case change := <-s.changes:
			if err := stream.Send(change); err != nil {
				return err
			}
		}
	}
}

func openLiveTreeTest(t *testing.T) (*Cockpit, *treeLiveTestControl, tea.Cmd) {
	t.Helper()
	s := &treeLiveTestControl{treeTestControl: treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}, {Path: "work.deep", Memories: 1}}}, watching: make(chan string, 1), done: make(chan struct{}), changes: make(chan *rafikiv1.TreeChange, 2)}
	c := newTreeTestCockpit(t, s)
	ck := assert.NewAborting(t)
	_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	ck.NotNil(open)
	msg := open()
	parts, ok := msg.(tea.BatchMsg)
	ck.True(ok, "opening browser must start both initial snapshot and live watch")
	ck.Len(parts, 2)
	t.Cleanup(c.tree.live.cancel)
	c.Update(parts[0]())
	_, receive := c.Update(parts[1]())
	ck.NotNil(receive)
	select {
	case prefix := <-s.watching:
		ck.Eq("", prefix)
	case <-time.After(3 * time.Second):
		ck.True(false, "no WatchTree subscription")
	}
	return c, s, receive
}

func TestTreeBrowserLiveChangeRefreshesNodeAfterDebounce(t *testing.T) {
	ck := assert.NewAborting(t)
	c, s, receive := openLiveTreeTest(t)
	runTreeTestCmd(c, treeKey(c, 'l'))
	s.changes <- &rafikiv1.TreeChange{Kind: "memory", Path: "work.deep", Op: "put"}
	_, cmds := c.Update(receive())
	parts := cmds().(tea.BatchMsg)
	ck.Len(parts, 2, "one receive and one debounce")
	s.changes <- &rafikiv1.TreeChange{Kind: "memory", Path: "work.deep", Op: "put"}
	_, receive = c.Update(parts[0]())
	ck.NotNil(receive, "continued receive")
	ck.Len(s.pathCalls, 2, "event does not refresh immediately")
	ck.NotNil(c.refreshStaleTree(treeLiveTick{c.tree}, c.tree.live.deadline.Add(-time.Millisecond)), "early wake reschedules")
	ck.Len(s.pathCalls, 2)
	s.paths[0].Memories, s.paths[1].Memories = 2, 2
	refresh := c.refreshStaleTree(treeLiveTick{c.tree}, c.tree.live.deadline)
	runTreeTestCmd(c, refresh)
	ck.Len(s.pathCalls, 4, "burst refreshes the root and affected open level once")
	ck.True(c.tree.nodes["work"].expanded, "refresh preserves expanded ancestor")
	ck.Eq(int64(2), c.tree.nodes["work.deep"].total)
}

func TestTreeBrowserLiveStreamCancelledOnClose(t *testing.T) {
	ck := assert.NewAborting(t)
	c, s, receive := openLiveTreeTest(t)
	treeKey(c, tea.KeyEscape)
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		ck.True(false, "closing browser did not cancel server subscription")
	}
	_, next := c.Update(receive())
	ck.Nil(next, "late receive cannot retry after close")
}

func TestTreeBrowserWatchBackoffCapsAndStopsOnClose(t *testing.T) {
	ck := assert.NewAborting(t)
	c := openTreeTestCockpit(t, &treeTestControl{})
	var delayed tea.Cmd
	for i, want := range []time.Duration{1, 2, 4, 8, 16, 30, 30} {
		c.notice = "unchanged"
		delayed = c.retryTreeWatch(errors.New("test outage"))
		ck.Eq(want*time.Second, c.tree.live.retry)
		if i == 0 {
			ck.StrContains(c.notice, "retrying")
		} else {
			ck.Eq("unchanged", c.notice)
		}
	}
	treeKey(c, tea.KeyEscape)
	ck.Nil(delayed(), "cancelled browser does not open another stream")
}

func TestTreeBrowserWatchRetryRefreshesAfterQuietReconnect(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeLiveTestControl{
		watching: make(chan string, 1), done: make(chan struct{}),
		changes: make(chan *rafikiv1.TreeChange), failFirst: true,
	}
	c := newTreeTestCockpit(t, s)
	_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	parts := open().(tea.BatchMsg)
	c.Update(parts[0]())
	_, receive := c.Update(parts[1]())
	_, retry := c.Update(receive())
	ck.NotNil(retry)
	ck.StrContains(c.notice, "retrying")
	// The mounted watch flushes headers without sending an event. Gap recovery
	// must not wait for a new mutation to occur after reconnection.
	retried := make(chan tea.Msg, 1)
	go func() { retried <- retry() }()
	select {
	case msg := <-retried:
		_, next := c.Update(msg)
		ck.NotNil(next)
		pending, ok := next().(tea.BatchMsg)
		ck.True(ok, "reconnect arms a refresh alongside the next receive")
		ck.Len(pending, 2)
		ck.True(c.tree.live.all)
	case <-time.After(4 * time.Second):
		ck.True(false, "quiet reconnect did not finish opening")
	}
}
