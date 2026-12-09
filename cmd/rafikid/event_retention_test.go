// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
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

	// The durable fork source remains resolvable after close, even when its
	// witness ordinal is outside the live scan's bounded lookback.
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
		VALUES ($1, 5000, 'child_closed', '{}'), ($1, 5001, 'user_message', '{}')`, src)
	ck.NoError(err)
	ck.NoError(childstoredb.New(f.pool).Delete(ctx, src))
	_, err = log.Sweep(ctx, now.Add(-24*time.Hour), 2)
	ck.NoError(err)
	witness = f.ctrl.forkMemoryFitContext(ctx, req, src, f.owner)
	fit, ok = witness.Value(memoryForkFitKey{}).(memoryForkFit)
	ck.True(ok, "closed fork fit did not find the retained turn")
	ck.Eq(memoryForkFit{history: input, window: 4096}, fit)
}

func TestEventRetentionProductionWiring(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, pool := range []*pgxpool.Pool{nil, new(pgxpool.Pool)} {
		// The constructor needs only the presence of the pool to wire the
		// event store. The DB-backed close tests exercise the actual queries.
		dir := t.TempDir()
		c := NewController(childstore.New(), dir, dir, dir+"/c.sock", nil, pool, nil, false, t.Context(), nil, nil, nil, nil)
		t.Cleanup(c.Stop)
		if pool == nil {
			ck.True(c.eventSweeper == nil)
		} else {
			store, ok := c.evlog.(*eventlogdb.Store)
			ck.True(ok)
			ck.True(c.eventSweeper == store)
		}
	}
}

func TestEventRetentionControllerClose(t *testing.T) {
	for _, kind := range []string{protocol.KindFundi, protocol.KindScript} {
		t.Run(kind, func(t *testing.T) {
			ck := assert.NewAborting(t)
			pool := scratchPool(t)
			ctrl := newTestController(t)
			ctrl.children = childstoredb.New(pool)
			log := eventlogdb.New(pool)
			ctrl.evlog = log
			id := newChildID()
			now := time.Now()
			ctrl.st.Insert(&childstore.Session{
				ChildID: id, Kind: kind, Status: protocol.StatusExited, StartedAt: now, ExitedAt: now, Cwd: t.TempDir(),
			})
			ck.NoError(ctrl.writeRecord(id))
			types := []string{"agent_status", "turn_end", "child_exited"}
			if kind == protocol.KindScript {
				types = []string{"script_output", "script_report", "child_exited"}
			}
			ctx := t.Context()
			_, err := pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload, created_at)
				SELECT $1, n-1, ev, '{}', $2 FROM unnest($3::text[]) WITH ORDINALITY AS t(ev,n)`, id, now.Add(-48*time.Hour), types)
			ck.NoError(err)
			check := func(want ...string) {
				rows, err := log.Read(ctx, id, -1, 10)
				ck.NoError(err)
				var got []string
				for _, r := range rows {
					got = append(got, r.Type)
				}
				ck.EqDeep(want, got)
			}
			if kind == protocol.KindScript {
				_, err := log.Sweep(ctx, now.Add(-24*time.Hour), 1)
				ck.NoError(err)
				check(types...)
			}
			ck.NoError(ctrl.Close(id))
			closed, err := childstoredb.New(pool).IsClosed(ctx, id)
			ck.NoError(err)
			ck.True(closed)
			if kind == protocol.KindScript {
				check(append(types, "child_closed")...)
			} else {
				check("turn_end", "child_exited", "child_closed")
			}
			_, err = log.Sweep(ctx, now.Add(-24*time.Hour), 1)
			ck.NoError(err)
			if kind == protocol.KindScript {
				check(append(types, "child_closed")...)
			} else {
				check("turn_end", "child_closed")
			}
		})
	}
}

func TestEventRetentionCloseDeleteFailureFailsClosed(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		name := "Close"
		if bulk {
			name = "CloseAllExited"
		}
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			pool := scratchPool(t)
			store := childstoredb.New(pool)
			ctrl := newTestController(t)
			ctrl.children = store
			log := eventlogdb.New(pool)
			ctrl.evlog = log
			id := newChildID()
			now := time.Now()
			ctrl.st.Insert(&childstore.Session{
				ChildID: id, Kind: protocol.KindFundi, Status: protocol.StatusExited, StartedAt: now, ExitedAt: now, Cwd: t.TempDir(),
			})
			ck.NoError(ctrl.writeRecord(id))
			ctx := t.Context()
			_, err := pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
				VALUES ($1,0,'agent_status','{}'), ($1,1,'child_exited','{}')`, id)
			ck.NoError(err)
			_, err = pool.Exec(ctx, `CREATE FUNCTION refuse_prune_fixture() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'fixture refuses pruning' USING ERRCODE = '57014'; END; $$;
				CREATE TRIGGER refuse_prune_fixture BEFORE DELETE ON conversations.event_log
				FOR EACH ROW EXECUTE FUNCTION refuse_prune_fixture()`)
			ck.NoError(err)
			closeChild := func(success bool) error {
				if !bulk {
					return ctrl.Close(id)
				}
				closed, err := ctrl.CloseAllExited(0, nil)
				ck.Eq(success, slices.Contains(closed, id))
				return err
			}
			ck.Error(closeChild(false))
			_, live := ctrl.st.Get(id)
			ck.True(live)
			closed, err := store.IsClosed(ctx, id)
			ck.NoError(err)
			ck.False(closed, "failed transaction must roll back the tombstone")
			rows, err := log.Read(ctx, id, -1, 10)
			ck.NoError(err)
			ck.Eq(2, len(rows), "failed close must not append child_closed")
			_, err = pool.Exec(ctx, `DROP TRIGGER refuse_prune_fixture ON conversations.event_log`)
			ck.NoError(err)
			ck.NoError(closeChild(true))
			_, live = ctrl.st.Get(id)
			ck.False(live)
			closed, err = store.IsClosed(ctx, id)
			ck.NoError(err)
			ck.True(closed)
		})
	}
}

func TestEventRetentionSweepLogsTimeoutAndSQLState(t *testing.T) {
	ck := assert.NewAborting(t)
	logs := captureLogs(t)
	c := newTestController(t)
	for _, err := range []error{
		fmt.Errorf("sweep: %w", context.DeadlineExceeded),
		fmt.Errorf("sweep: %w", &pgconn.PgError{Code: "40P01", Message: "private error detail"}),
	} {
		c.eventSweeper = eventSweepFunc(func(context.Context, time.Time, int) (int64, error) { return 2, err })
		c.runEventRetentionSweep(t.Context())
	}
	got := logs.String()
	ck.StrContains(got, "deleted=2")
	ck.StrContains(got, "deadlineExceeded=true")
	ck.StrContains(got, "sqlstate=40P01")
	ck.False(strings.Contains(got, "private error detail"))
}
