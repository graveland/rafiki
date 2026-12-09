// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/sched"
)

type eventSweepFunc func(context.Context, time.Time, int) (int64, error)

func (f eventSweepFunc) Sweep(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	return f(ctx, cutoff, batch)
}

func TestEventRetentionSweepRearms(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	clk := clock.NewFakeClock(time.Now())
	ctrl.clk = clk
	ctrl.sched = sched.New(clk, time.Second)
	ctrl.eventRetention = 36 * time.Hour
	var cutoffs []time.Time
	ctrl.eventSweeper = eventSweepFunc(func(_ context.Context, cutoff time.Time, batch int) (int64, error) {
		ck.Eq(10000, batch)
		armed := false
		for _, e := range ctrl.sched.Pending() {
			if e.Key == eventRetentionSweepKey {
				armed = true
			}
		}
		ck.True(armed, "sweep must already be re-armed")
		cutoffs = append(cutoffs, cutoff)
		return 0, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctrl.startPeriodicSweeps(ctx)
	clk.Advance(59 * time.Minute)
	ck.Empty(cutoffs)
	clk.Advance(time.Minute)
	first := clk.Now().Add(-36 * time.Hour)
	ck.EqDeep([]time.Time{first}, cutoffs)
	clk.Advance(24 * time.Hour)
	ck.EqDeep([]time.Time{first, first.Add(24 * time.Hour)}, cutoffs)
	cancel()
	clk.Advance(24 * time.Hour)
	ck.Eq(2, len(cutoffs))
	for _, e := range ctrl.sched.Pending() {
		ck.False(e.Key == eventRetentionSweepKey)
	}
}

func TestEventRetentionZeroDisablesAgeRule(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	calls := 0
	ctrl.eventSweeper = eventSweepFunc(func(_ context.Context, cutoff time.Time, _ int) (int64, error) {
		ck.True(cutoff.IsZero())
		calls++
		return 0, nil
	})
	ctrl.eventRetention = 0
	ctrl.runEventRetentionSweep(t.Context())
	ck.Eq(1, calls)
}

func TestEventRetentionStartupSetting(t *testing.T) {
	for _, tc := range []struct {
		value   string
		want    time.Duration
		invalid bool
	}{
		{value: "0"},
		{value: "36h", want: 36 * time.Hour},
		{value: "-1s", invalid: true},
		{value: "soon", invalid: true},
		{value: "", invalid: true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv(paths.EventRetention, tc.value)
			ck := assert.NewAborting(t)
			got, err := readEventRetention()
			if tc.invalid {
				ck.ErrorContains(err, paths.EventRetention)
				return
			}
			ck.NoError(err)
			ck.Eq(tc.want, got)
		})
	}
}

func TestEventRetentionForkFitFindsTurnEnd(t *testing.T) {
	ck := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	ctx := t.Context()
	src := "c_test_" + uniqueForkName("retention")
	f.forkableChild(t, src, "", src, f.owner, 1)
	var err error
	f.ctrl.providers, err = providers.Parse([]byte(`default_provider="anthropic"
[providers.anthropic]
kind="anthropic"
api_key_env="ANTHROPIC_API_KEY"
[providers.anthropic.models.claude-sonnet-4-5]
id="claude-sonnet-4-5"
context_window=4096
`))
	ck.NoError(err)
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, ForkFrom: &protocol.ForkFrom{ChildID: src}}
	log := eventlogdb.New(f.pool)
	input := int64(3000)
	_, err = log.Append(ctx, src, &pb.Event{Payload: &pb.Event_TurnEnd{TurnEnd: &pb.TurnEnd{Usage: &pb.Usage{InputTokens: &input}}}})
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload) VALUES
		($1, 1, 'user_message', '{}'), ($1, 2, 'user_message', '{}')`, src)
	ck.NoError(err)
	now := time.Now()
	_, err = f.pool.Exec(ctx, `UPDATE conversations.event_log SET created_at=$2 WHERE child_id=$1`, src, now.Add(-48*time.Hour))
	ck.NoError(err)
	_, err = log.Sweep(ctx, now.Add(-24*time.Hour), 2)
	ck.NoError(err)
	rows, err := log.Read(ctx, src, -1, 10)
	ck.NoError(err)
	ck.Eq(2, len(rows))
	witness := f.ctrl.forkMemoryFitContext(ctx, req, src, f.owner)
	fit, ok := witness.Value(memoryForkFitKey{}).(memoryForkFit)
	ck.True(ok, "fork fit did not find the retained turn")
	ck.Eq(memoryForkFit{history: input, window: 4096}, fit)
}
