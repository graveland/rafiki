// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/schedules"
	"go.graveland.dev/rafiki/pkg/schedulesdb"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestSpawnCarriesSchedulesToContinuation(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	f := newForkFixture(t)
	c := f.ctrl
	clk := clock.NewFakeClock(time.Date(2026, 6, 1, 12, 2, 0, 0, time.UTC))
	c.clk = clk
	c.sched = sched.New(clk, time.Second)
	t.Cleanup(c.sched.Stop)
	cap := &capturedFlush{}
	c.evbuf = eventbuf.New(eventbuf.Config{Debounce: 5 * time.Second}, clk)
	c.evbuf.SetFlush(cap.fn)
	c.evbuf.SetBusy(func(string) bool { return false })
	c.schedules = schedulesdb.New(f.pool)
	c.daemonZone = "UTC"
	owner := users.Identity{UserID: f.owner}
	req := protocol.SpawnRequest{Cwd: t.TempDir(), Kind: protocol.KindFundi, Model: "anthropic/claude-sonnet-4-5"}
	source, err := c.Spawn(ctx, req, owner)
	ck.NoError(err)
	job, err := c.schedules.Create(ctx, schedules.Job{
		ID: uniqueForkName("schedule"), ChildID: source.ChildID, Kind: schedules.KindCron,
		Cron: "*/5 * * * *", TZ: "UTC", Prompt: "wake the continuation", Recurring: true,
		NextFireAt: clk.Now().Add(-2 * time.Minute),
	})
	ck.NoError(err)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), "DELETE FROM conversations.schedule WHERE id = $1", job.ID)
	})
	// Install the old timer, then require the switch to replace its deadline.
	c.at(scheduleKey(job.ID), clk.Now().Add(time.Hour), func() { t.Error("the old timer was not replaced") })
	_, err = c.Spawn(ctx, req, owner)
	ck.NoError(err)
	row, err := c.schedules.Get(ctx, job.ID)
	ck.NoError(err)
	ck.Eq(source.ChildID, row.Job.ChildID, "ordinary spawn leaves jobs alone")

	req.CarrySchedulesFrom = source.ChildID
	continued, err := c.Spawn(ctx, req, owner)
	ck.NoError(err)
	row, err = c.schedules.Get(ctx, job.ID)
	ck.NoError(err)
	ck.Eq(continued.ChildID, row.Job.ChildID)
	ck.True(row.Job.NextFireAt.Equal(clk.Now().Add(3*time.Minute)), "overdue cron advances to the next future occurrence")
	ck.True(schedulePending(c, job.ID))
	_, err = c.Kill(ctx, source.ChildID, time.Second, time.Second)
	ck.NoError(err)
	ck.NoError(c.Close(source.ChildID))
	ck.NoError(c.schedules.CloseForChild(ctx, source.ChildID))
	row, err = c.schedules.Get(ctx, job.ID)
	ck.NoError(err)
	ck.Nil(row.Job.ClosedAt, "source close leaves moved jobs open")
	clk.Advance(3*time.Minute + time.Second)
	clk.Advance(6 * time.Second)
	batches := cap.batches()
	ck.Len(batches, 1)
	ck.Eq(continued.ChildID, batches[0].childID)
	ck.StrContains(batches[0].fragments[0], job.ID)
}

// A definite move refusal is late enough that the new process and row already
// exist. An uncertain commit, by contrast, must keep a possible new owner live.
type failScheduleMove struct {
	*schedules.Memory
	to        string
	uncertain bool
}

func (s *failScheduleMove) Move(ctx context.Context, from, to string) ([]schedules.Job, error) {
	s.to = to
	if s.uncertain {
		moved, err := s.Memory.Move(ctx, from, to)
		if err != nil {
			return nil, err
		}
		return moved, schedules.ErrMoveUncertain
	}
	return nil, schedules.ErrCapReached
}

func TestSpawnScheduleMoveFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		uncertain bool
	}{{"refused", false}, {"commit unknown", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := newForkFixture(t)
			c := f.ctrl
			store := &failScheduleMove{Memory: schedules.NewMemory(), uncertain: tc.uncertain}
			c.schedules = store
			from := uniqueForkName("source")
			f.child(t, from, "", "", f.owner, "")
			job, err := store.Create(t.Context(), schedules.Job{ID: "wakeup", ChildID: from, Kind: schedules.KindWakeup, NextFireAt: time.Now().Add(time.Hour)})
			ck.NoError(err)
			_, err = c.Spawn(t.Context(), protocol.SpawnRequest{Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5", CarrySchedulesFrom: from}, users.Identity{UserID: f.owner})
			ck.NotNil(err)
			ck.NotEq("", store.to, "reached last-step transfer: %v", err)
			ck.StrContains(err.Error(), store.to, "operator can identify the attempted child")
			row, err := store.Get(t.Context(), job.ID)
			ck.NoError(err)
			ck.Nil(row.Job.ClosedAt)
			persisted, exists, err := f.store.ForkSource(t.Context(), store.to)
			ck.NoError(err)
			ck.True(exists)
			_, live := c.cm.Get(store.to)
			if tc.uncertain {
				ck.True(live)
				ck.False(persisted.Closed)
				ck.Eq(store.to, row.Job.ChildID)
			} else {
				ck.False(live)
				ck.True(persisted.Closed)
				ck.Eq(from, row.Job.ChildID)
			}
		})
	}
}

func TestScheduleRegistrationRetriesFailedAdvance(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, captured, mem := scheduleFixture(t)
	clk.Advance(2 * time.Minute)
	job, err := mem.Create(t.Context(), schedules.Job{
		ID: "retry-skip", ChildID: "c_w1", Kind: schedules.KindCron,
		Cron: "*/5 * * * *", TZ: "UTC", Recurring: true,
		NextFireAt: time.Unix(0, 0), Prompt: "fire after retry",
	})
	ck.NoError(err)
	c.schedules = &failAdvanceStore{Memory: mem, failures: 1}
	c.registerSchedules(t.Context(), job.ChildID, false)
	ck.True(schedulePending(c, job.ID), "failed advance keeps a keyed retry armed")
	clk.Advance(time.Minute + time.Second)
	row, err := mem.Get(t.Context(), job.ID)
	ck.NoError(err)
	ck.True(row.Job.NextFireAt.Equal(time.Unix(300, 0)), "retry skips the overdue occurrence")
	ck.Len(captured.batches(), 0, "registration retry must not deliver the skipped fire")
	clk.Advance(2 * time.Minute)
	clk.Advance(6 * time.Second)
	ck.Len(captured.batches(), 1, "the next ordinary occurrence fires")
}
