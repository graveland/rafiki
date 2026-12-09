// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/store"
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
			_, err = c.activateLiveChild(id, ch, fakePiBin(t), protocol.SpawnRequest{Kind: protocol.KindClaude}, base, true, "", "", nil)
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
	_, err = c.activateLiveChild(id, ch, fakePiBin(t), protocol.SpawnRequest{Kind: protocol.KindFundi}, nil, true, "", "", nil)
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
	// A known wait suspends the same turn and discards elapsed time.
	emit := func(frame, status string) {
		ck.NoError(ch.Send([]byte("__emit_event:" + frame)))
		ck.Eventually(time.Second, "worker status reached "+status, func() error {
			c.workerSilence.mu.Lock()
			defer c.workerSilence.mu.Unlock()
			worker, ok := c.st.Get(id)
			if spell := c.workerSilence.spells[id]; !ok || string(worker.Status) != status || spell == nil || spell.active != child.WorkerProgressActive(worker.Status) {
				return fmt.Errorf("status=%s", worker.Status)
			}
			return nil
		})
	}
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
	// Neither ordinary delivery nor an explicit steer may interrupt a busy
	// Fundi coordinator, even before its budget is held.
	ck.NoError(c.st.Update(parent, func(s *childstore.Session) { s.Kind = protocol.KindFundi }))
	c.st.SetStatus(parent, protocol.StatusRunning)
	ck.False(c.steersWhenBusy(parent, inbox.WorkerSilenceSource))
	c.deliverLifecycleNotices(ctx, []string{parent})
	ck.True(errors.Is(c.inbox.DeliverSteer(ctx, parent, inbox.WorkerSilenceSource), errInboxDeferred))
	ck.Len(pending(), 1)
	ck.False(hasFrame(parentCh, "steer", "no model output"))
	ck.False(hasFrame(parentCh, "prompt", "no model output"))
	ck.NoError(c.st.Update(parent, func(s *childstore.Session) { s.Kind = protocol.KindClaude }))
	c.st.SetStatus(parent, protocol.StatusIdle)
	c.breaches.mark(parent)
	c.deliverLifecycleNotices(ctx, []string{parent})
	ck.Len(pending(), 1)
	ck.False(hasFrame(parentCh, "prompt", "no model output"))
	c.breaches.clear(parent)
	c.releaseHeldInbox(parent)
	waitLifecycleFrame(t, parentCh, "no model output")
	ck.True(hasFrame(parentCh, "prompt", `<rafiki-event source="worker-silence">`), "injected prompt must carry its declared kind")
	// Check the actual turn cap as well as the queue: row-ID idempotency and
	// pending/sent suppression could both hide a duplicate attempt.
	ck.False(c.observesWorkerProgress(ch), "notified turn must not re-arm from output")
	c.workerSilence.mu.Lock()
	spell := c.workerSilence.spells[id]
	notified := spell != nil && spell.sent
	c.workerSilence.mu.Unlock()
	ck.True(notified, "the current turn spent its advisory cap")
	clk.Advance(3 * workerSilenceLimit)
	ck.Empty(pending(), "same silence never repeats")
	ck.NoError(ch.Send([]byte(`__emit_event:{"type":"tool_execution_end","toolCallId":"synthetic"}`)))
	emit(`{"type":"batch_wait_start"}`, string(protocol.StatusBatchWait))
	clk.Advance(2 * workerSilenceLimit)
	ck.Empty(pending())
	emit(`{"type":"batch_wait_end"}`, string(protocol.StatusStreaming))
	clk.Advance(2 * workerSilenceLimit)
	ck.Empty(pending(), "progress and a wait do not create a second advisory in the same turn")
	c.workerSilence.mu.Lock()
	stillCapped := c.workerSilence.spells[id] == spell && spell.sent
	c.workerSilence.mu.Unlock()
	ck.True(stillCapped, "same turn after progress and wait must retain the spent cap")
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
	// Suppress the first deadline while paused, then measure a fresh window.
	clk.Advance(workerSilenceLimit / 2)
	emit(`{"type":"batch_wait_start"}`, string(protocol.StatusBatchWait))
	clk.Advance(3 * workerSilenceLimit)
	ck.Empty(pending())
	emit(`{"type":"batch_wait_end"}`, string(protocol.StatusStreaming))
	clk.Advance(workerSilenceLimit - time.Second)
	ck.Empty(pending())
	clk.Advance(time.Second)
	ck.Len(pending(), 1)
	queued, err := f.store.QueueWorkerSilence(ctx, id, c.daemonID, "", "test-duplicate", "duplicate")
	ck.NoError(err)
	ck.False(queued)
	ck.Len(pending(), 1)
	// Retire and replace the actual wrapper with another instance of the same
	// child ID; simulate progress/timer already in flight for the old one.
	c.workerSilence.mu.Lock()
	old := c.workerSilence.spells[id]
	oldTicket := old.ticket
	c.workerSilence.mu.Unlock()
	_, err = c.Kill(ctx, id, 0, 0)
	ck.NoError(err)
	replacement, err := child.Spawn(ctx, spec)
	ck.NoError(err)
	base, _ := c.st.Get(id)
	_, err = c.activateLiveChild(id, replacement, fakePiBin(t), protocol.SpawnRequest{}, &base, true, "", "", nil)
	ck.NoError(err)
	ck.NoError(replacement.Send([]byte(`__emit_event:{"type":"agent_start"}`)))
	ck.Eventually(time.Second, "replacement spell", func() error {
		c.workerSilence.mu.Lock()
		defer c.workerSilence.mu.Unlock()
		if spell := c.workerSilence.spells[id]; spell == nil || spell.ch != replacement {
			return fmt.Errorf("replacement not armed")
		}
		return nil
	})
	clk.Advance(workerSilenceLimit / 2)
	c.workerProgress(ch)
	c.checkWorkerSilence(id, parent, old, oldTicket)
	c.workerSilence.mu.Lock()
	deadline := c.workerSilence.spells[id].until
	c.workerSilence.mu.Unlock()
	ck.True(deadline.Equal(clk.Now().Add(workerSilenceLimit/2)), "retired wrapper must not extend replacement window")
	ck.True(errors.Is(old.ctx.Err(), context.Canceled))
	// Outage at the replacement's deadline must not bypass the durable queue.
	deadlineText := "As of " + clk.Now().Add(workerSilenceLimit/2).UTC().Format(time.RFC3339)
	f.pool.Close()
	clk.Advance(workerSilenceLimit / 2)
	c.workerSilence.mu.Lock()
	attempted := c.workerSilence.spells[id].observation != nil
	c.workerSilence.mu.Unlock()
	ck.True(attempted, "deadline exercised the outage")
	ck.False(hasFrame(parentCh, "prompt", deadlineText), "DB failure must not inject the replacement advisory live")
}

func TestLifecycleWorkerSilenceDurableScopeAndLease(t *testing.T) {
	f := newForkFixture(t)
	c := f.ctrl
	ck := assert.NewAborting(t)
	ctx := t.Context()
	parent := spawnTestChild(t, c, nil)
	pch, ok := c.cm.Get(parent)
	ck.True(ok)
	c.inbox = c.newInboxQueue(inboxdb.New(f.pool))
	c.openScheduleGate(ctx)
	for _, tc := range []struct {
		id, parent, owner, policy string
		want                      bool
	}{
		{"valid", parent, "", protocol.NotifyResult, true},
		{"foreign", parent, f.owner, protocol.NotifyResult, false},
		{"no-parent", "", "", protocol.NotifyResult, false},
		{"not-quiet", parent, "", "", false},
	} {
		labels := map[string]string{}
		if tc.parent != "" {
			labels[childstore.LabelParent] = tc.parent
		}
		ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: tc.id, OwnerUserID: tc.owner, DaemonID: c.daemonID, Status: string(protocol.StatusStreaming), Kind: protocol.KindClaude, SpawnedAt: time.Now(), Labels: labels, NotifyPolicy: tc.policy}))
		queued, err := f.store.QueueWorkerSilence(ctx, tc.id, c.daemonID, "", "test-"+tc.id, "scoped silence")
		ck.NoError(err)
		ck.Eq(tc.want, queued, tc.id)
	}
	ck.NoError(c.st.Update(parent, func(s *childstore.Session) { s.Kind = protocol.KindFundi }))
	ck.True(errors.Is(c.inbox.Deliver(ctx, parent, inbox.WorkerSilenceSource), errInboxDeferred), "Fundi parent without a lease cannot receive an advisory")
	ck.False(hasFrame(pch, "prompt", "scoped silence"))
	c.leases = store.NewLeases(f.pool)
	lease, acquired, err := c.leases.Acquire(ctx, f.conversation(t), c.daemonID, time.Minute)
	ck.NoError(err)
	ck.True(acquired)
	c.trackLease(parent, lease)
	ck.NoError(c.inbox.Deliver(ctx, parent, inbox.WorkerSilenceSource))
	waitLifecycleFrame(t, pch, "scoped silence")
	c.releaseLease(parent)
	// Silence is not routed to a closed durable parent even if the worker row remains.
	ck.NoError(f.store.Delete(ctx, parent))
	ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: "after-close", DaemonID: c.daemonID, Status: string(protocol.StatusStreaming), Kind: protocol.KindClaude, SpawnedAt: time.Now(), Labels: map[string]string{childstore.LabelParent: parent}, NotifyPolicy: protocol.NotifyResult}))
	queued, err := f.store.QueueWorkerSilence(ctx, "after-close", c.daemonID, "", "test-closed", "closed parent")
	ck.NoError(err)
	ck.False(queued)
	// Do not let fixture teardown rewrite the closed row as a fake Fundi child.
	ck.NoError(c.st.Update(parent, func(s *childstore.Session) { s.Kind = protocol.KindClaude }))
}

func TestLifecycleWorkerSilenceRetriesOnlyCurrentObservation(t *testing.T) {
	for _, mode := range []string{"error-lag-success", "status-lag", "db-error", "new-progress", "persistent-error", "lost-ack"} {
		t.Run(mode, func(t *testing.T) {
			f := newForkFixture(t)
			c := f.ctrl
			ck := assert.NewAborting(t)
			ctx := t.Context()
			clk := clock.NewFakeClock(time.Now())
			c.clk = clk
			c.sched = sched.New(clk, time.Second)
			db := &workerSilenceFault{Store: f.store, mode: mode}
			c.children = db
			parent := spawnTestChild(t, c, nil)
			const id = "quiet-retry"
			spec := child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), PiBinary: fakePiBin(t), Env: []string{"FAKE_PI_SESSION_ID=" + f.conversation(t)}}
			c.installChildHooks(&spec, protocol.KindFundi)
			ch, err := child.Spawn(ctx, spec)
			ck.NoError(err)
			c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindFundi, NotifyPolicy: protocol.NotifyResult, Labels: map[string]string{childstore.LabelParent: parent}, Status: protocol.StatusSpawning, StartedAt: time.Now()})
			c.cm.Add(id, ch)
			_, err = c.activateLiveChild(id, ch, fakePiBin(t), protocol.SpawnRequest{Kind: protocol.KindFundi}, nil, true, "", "", nil)
			ck.NoError(err)
			ck.False(c.observesWorkerProgress(ch), "idle child should skip progress decoding")
			ck.NoError(ch.Send([]byte(`__emit_event:{"type":"agent_start"}`)))
			ck.Eventually(time.Second, "working observer armed", func() error {
				if !c.observesWorkerProgress(ch) {
					return fmt.Errorf("missing active progress observer")
				}
				return nil
			})
			setStatus := func(status protocol.Status) {
				_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET status=$2 WHERE child_id=$1`, id, status)
				ck.NoError(err)
			}
			if mode == "status-lag" || mode == "error-lag-success" {
				setStatus(protocol.StatusIdle)
			}
			clk.Advance(workerSilenceLimit)
			ck.Len(db.ids, 1)
			q := inboxdb.New(f.pool)
			pending, err := q.Pending(ctx, parent)
			ck.NoError(err)
			if mode == "lost-ack" {
				ck.Len(pending, 1)
				ck.NoError(q.MarkConsumed(ctx, []string{pending[0].ID}))
			} else {
				ck.Empty(pending)
			}
			if mode == "status-lag" {
				setStatus(protocol.StatusStreaming)
			}
			if mode == "new-progress" {
				ck.NoError(ch.Send([]byte(`__emit_event:{"type":"message_update","message":{"role":"assistant","content":[{"type":"text","text":"resumed"}]}}`)))
				ck.Eventually(time.Second, "cancel stale observation", func() error {
					c.workerSilence.mu.Lock()
					defer c.workerSilence.mu.Unlock()
					if c.workerSilence.spells[id].observation != nil {
						return fmt.Errorf("retry still current")
					}
					return nil
				})
			}
			clk.Advance(workerSilenceRetryDelay)
			if mode == "new-progress" {
				ck.Len(db.ids, 1)
			} else {
				ck.Len(db.ids, 2)
				ck.Eq(db.ids[0], db.ids[1], "retry changed the idempotency key")
			}
			if mode == "error-lag-success" {
				ck.True(errors.Is(db.lastErr, inbox.ErrWorkerSilenceStatusLag), "second attempt must reach real lagging DB row: %v", db.lastErr)
				setStatus(protocol.StatusStreaming)
				clk.Advance(workerSilenceRetryDelay)
				ck.Len(db.ids, 3)
				ck.Eq(db.ids[0], db.ids[2])
				clk.Advance(3 * workerSilenceRetryDelay)
				ck.Len(db.ids, 3)
			}
			pending, err = q.Pending(ctx, parent)
			ck.NoError(err)
			if mode == "db-error" || mode == "status-lag" || mode == "error-lag-success" {
				ck.Len(pending, 1)
			} else {
				ck.Empty(pending)
			}
			if mode == "persistent-error" {
				clk.Advance(3 * workerSilenceRetryDelay)
				ck.Len(db.ids, 2)
				ck.False(c.observesWorkerProgress(ch), "exhausted turn must stop decoding")
			}
		})
	}
}

type workerSilenceFault struct {
	*childstoredb.Store
	mode    string
	lastErr error
	ids     []string // scheduler calls are observed after FakeClock.Advance returns
}

func (s *workerSilenceFault) QueueWorkerSilence(ctx context.Context, id, daemon, gen, notice, body string) (bool, error) {
	s.ids = append(s.ids, notice)
	first := len(s.ids) == 1
	if s.mode == "persistent-error" || first && (s.mode == "db-error" || s.mode == "new-progress" || s.mode == "error-lag-success") {
		return false, errors.New("injected enqueue failure")
	}
	queued, err := s.Store.QueueWorkerSilence(ctx, id, daemon, gen, notice, body)
	s.lastErr = err
	if err == nil && first && s.mode == "lost-ack" {
		return false, errors.New("injected lost enqueue acknowledgement")
	}
	return queued, err
}
