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
	"go.graveland.dev/rafiki/pkg/protocol"
)

type treeLiveTestControl struct {
	treeTestControl
	watching chan string
	done     chan struct{}
	changes  chan *rafikiv1.TreeChange
	refusals int32
	opens    atomic.Int32
}

func (s *treeLiveTestControl) WatchTree(ctx context.Context, req *connect.Request[rafikiv1.WatchTreeRequest], stream *connect.ServerStream[rafikiv1.TreeChange]) error {
	if s.opens.Add(1) <= s.refusals {
		return connect.NewError(connect.CodeUnavailable, errors.New("subscription refused"))
	}
	defer close(s.done)
	stream.ResponseHeader().Set(protocol.WatchTreeReadyHeader, "1")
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

func TestTreeBrowserLiveRefreshesDuringSustainedChanges(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}}}
	c := openTreeTestCockpit(t, s)
	start := time.Unix(1000, 0)
	ck.NotNil(c.markTreeStale("work", false, start))
	for i := 1; i <= 10; i++ {
		ck.Nil(c.markTreeStale("work", false, start.Add(time.Duration(i)*100*time.Millisecond)), "only one timer in a burst")
	}
	ck.Len(s.pathCalls, 1)
	s.paths[0].Memories = 2
	refresh := c.refreshStaleTree(treeLiveTick{c.tree}, start.Add(time.Second))
	ck.NotNil(refresh)
	reply, ok := refresh().(treeReadMsg)
	ck.True(ok, "sustained changes must dispatch a read at the one-second cap, not rearm the timer")
	ck.Len(s.pathCalls, 2)
	c.Update(reply)
	ck.Eq(int64(2), c.tree.current().node.total)
	ck.NotNil(c.markTreeStale("work", false, start.Add(1100*time.Millisecond)), "next burst starts a fresh window")
}

func TestTreeBrowserWatchRefusalsThenQuietRecovery(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeLiveTestControl{
		watching: make(chan string, 1), done: make(chan struct{}),
		changes: make(chan *rafikiv1.TreeChange), refusals: 3,
	}
	c := newTreeTestCockpit(t, s)
	_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	parts := open().(tea.BatchMsg)
	c.Update(parts[0]())
	_, receive := c.Update(parts[1]())
	_, retry := c.Update(receive())
	ck.NotNil(retry)
	ck.StrContains(c.notice, "retrying")
	ck.Eq(time.Second, c.tree.live.retry)
	c.notice = "unchanged"
	for _, backoff := range []time.Duration{2 * time.Second, 4 * time.Second} {
		// Use a short delay to run the real retry handshake without sleeping
		// through the model's full backoff.
		_, receive = c.Update(c.openTreeWatch(time.Nanosecond)())
		ck.NotNil(receive)
		msg, ok := receive().(treeWatchEvent)
		ck.True(ok, "refusal must only read the error, not start a refresh")
		ck.Eq(connect.CodeUnavailable, connect.CodeOf(msg.err))
		_, retry = c.Update(msg)
		ck.NotNil(retry)
		ck.Eq(backoff, c.tree.live.retry)
		ck.Eq("unchanged", c.notice)
		ck.True(c.tree.live.deadline.IsZero(), "no refresh on RPC refusal")
	}
	// The server now flushes ready headers without sending an event.
	reconnect := c.openTreeWatch(time.Nanosecond)
	retried := make(chan tea.Msg, 1)
	go func() { retried <- reconnect() }()
	select {
	case msg := <-retried:
		_, next := c.Update(msg)
		ck.NotNil(next)
		pending, ok := next().(tea.BatchMsg)
		ck.True(ok, "quiet reconnect arms one refresh alongside the next receive")
		ck.Len(pending, 2)
		ck.True(c.tree.live.all)
		ck.Eq(time.Duration(0), c.tree.live.retry, "healthy quiet stream resets backoff")
		runTreeTestCmd(c, c.refreshStaleTree(treeLiveTick{c.tree}, c.tree.live.deadline))
		ck.Len(s.pathCalls, 2, "recovery takes one fresh root snapshot")
		ck.True(c.tree.live.deadline.IsZero())
	case <-time.After(4 * time.Second):
		ck.True(false, "quiet reconnect did not finish opening")
	}
}
