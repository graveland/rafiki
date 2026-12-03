// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sched"
)

func TestLifecycleStartupNoticeThroughActivation(t *testing.T) {
	for _, mode := range []string{"fresh-stalled", "resume-stalled", "ready"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c, clk, cap := killNoticeFixture(t)
			parent := spawnTestChild(t, c, nil)
			const id = "startup-child"
			env := []string{"FAKE_PI_IGNORE_GET_STATE=1"}
			c.startupProbeLimit = 25 * time.Millisecond
			if mode == "ready" {
				env = nil
				c.startupProbeLimit = time.Second
			}
			ch, err := child.Spawn(t.Context(), child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), PiBinary: fakePiBin(t), Env: env})
			ck.NoError(err)
			c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, NotifyPolicy: protocol.NotifyResult, Labels: map[string]string{childstore.LabelParent: parent}, Status: protocol.StatusSpawning, StartedAt: time.Now()})
			c.cm.Add(id, ch)
			var base *childstore.Snapshot
			if mode == "resume-stalled" {
				snap, _ := c.st.Get(id)
				base = &snap
			}
			_, err = c.activateLiveChild(id, ch, fakePiBin(t), protocol.SpawnRequest{Kind: protocol.KindClaude}, base, true, "", "")
			ck.NoError(err)
			clk.Advance(6 * time.Second)
			if mode == "ready" {
				ck.Empty(cap.batches())
				return
			}
			ck.Len(cap.batches(), 1)
			ck.StrContains(cap.batches()[0].fragments[0], "startup readiness probe")
			clk.Advance(time.Hour)
			ck.Len(cap.batches(), 1)
		})
	}
}

func TestLifecycleWorkerSilenceFollowsRealProgressAndBudget(t *testing.T) {
	f := newForkFixture(t)
	c := f.ctrl
	ck := assert.NewAborting(t)
	ctx := t.Context()
	clk := clock.NewFakeClock(time.Now())
	c.clk = clk
	c.sched = sched.New(clk, time.Second)
	parent := spawnTestChild(t, c, nil)
	parentCh, ok := c.cm.Get(parent)
	ck.True(ok)
	q := inboxdb.New(f.pool)
	c.inbox = c.newInboxQueue(q)
	c.openScheduleGate(ctx)
	const id = "quiet-connected-worker"
	spec := child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), PiBinary: fakePiBin(t), Env: []string{"FAKE_PI_SESSION_ID=" + f.conversation(t)}}
	c.installChildHooks(&spec, protocol.KindFundi)
	ch, err := child.Spawn(ctx, spec)
	ck.NoError(err)
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindFundi, NotifyPolicy: protocol.NotifyResult, Labels: map[string]string{childstore.LabelParent: parent}, Status: protocol.StatusSpawning, StartedAt: time.Now()})
	c.cm.Add(id, ch)
	_, err = c.activateLiveChild(id, ch, fakePiBin(t), protocol.SpawnRequest{Kind: protocol.KindFundi}, nil, true, "", "")
	ck.NoError(err)
	ck.NoError(ch.Send([]byte(`__emit_event:{"type":"agent_start"}`)))
	ck.Eventually(time.Second, "working spell armed", func() error {
		c.workerSilence.mu.Lock()
		s := c.workerSilence.spells[id]
		c.workerSilence.mu.Unlock()
		if s == nil {
			return fmt.Errorf("missing real working spell; child status=%s", ch.Status())
		}
		return nil
	})
	clk.Advance(workerSilenceLimit / 2)
	ck.NoError(ch.Send([]byte(`__emit_event:{"type":"message_update","message":{"role":"assistant","content":[{"type":"text","text":"real output"}]}}`)))
	ck.Eventually(time.Second, "stdout progress updated the deadline", func() error {
		c.workerSilence.mu.Lock()
		defer c.workerSilence.mu.Unlock()
		if s := c.workerSilence.spells[id]; s == nil || !s.until.Equal(clk.Now().Add(workerSilenceLimit)) {
			return fmt.Errorf("progress not seen")
		}
		return nil
	})
	pending := func() []string {
		rows, err := q.Pending(ctx, parent)
		ck.NoError(err)
		var out []string
		for _, row := range rows {
			out = append(out, row.Text)
		}
		return out
	}
	clk.Advance(workerSilenceLimit / 2)
	ck.Empty(pending())
	clk.Advance(workerSilenceLimit / 2)
	rows := pending()
	ck.Len(rows, 1)
	ck.StrContains(rows[0], "no model output or tool milestone was observed")
	c.breaches.mark(parent)
	c.deliverDarajaNotices(ctx, []string{parent})
	ck.Len(pending(), 1)
	ck.False(hasFrame(parentCh, "prompt", "no model output"))
	c.breaches.clear(parent)
	c.releaseHeldInbox(parent)
	waitLifecycleFrame(t, parentCh, "no model output")
	clk.Advance(3 * workerSilenceLimit)
	ck.Empty(pending(), "same silence never repeats")
	ck.NoError(ch.Send([]byte(`__emit_event:{"type":"tool_execution_end","toolCallId":"synthetic"}`)))
	ck.Eventually(time.Second, "real progress re-armed silence", func() error {
		c.workerSilence.mu.Lock()
		defer c.workerSilence.mu.Unlock()
		if c.workerSilence.spells[id].sent {
			return fmt.Errorf("not re-armed")
		}
		return nil
	})
	clk.Advance(workerSilenceLimit)
	ck.Len(pending(), 1)
	// Further observations cannot stack parent wakes while one is pending.
	queued, err := f.store.QueueWorkerSilence(ctx, id, c.daemonID, "", "duplicate")
	ck.NoError(err)
	ck.False(queued)
	ck.Len(pending(), 1)
	// End and begin a genuine new spell without a progress frame. This is a
	// separate stale-timer fence from the output-based re-arm above.
	c.releaseHeldInbox(parent)
	ck.NoError(ch.Send([]byte(`__emit_event:{"type":"agent_end","messages":[]}`)))
	ck.Eventually(time.Second, "old spell canceled", func() error {
		c.workerSilence.mu.Lock()
		defer c.workerSilence.mu.Unlock()
		if c.workerSilence.spells[id] != nil {
			return fmt.Errorf("old spell still tracked")
		}
		return nil
	})
	ck.NoError(ch.Send([]byte(`__emit_event:{"type":"agent_start"}`)))
	ck.Eventually(time.Second, "new spell armed", func() error {
		c.workerSilence.mu.Lock()
		defer c.workerSilence.mu.Unlock()
		if c.workerSilence.spells[id] == nil {
			return fmt.Errorf("new spell not tracked")
		}
		return nil
	})
	clk.Advance(workerSilenceLimit)
	ck.Len(pending(), 1)
}
