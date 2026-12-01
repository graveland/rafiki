// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

func TestMemoryBlockOrphanSweepAtStartupAndPeriodically(t *testing.T) {
	f := memoryBlockFixture(t)
	ctx := t.Context()
	ck := assert.NewAborting(t)
	clk := clock.NewFakeClock(time.Now())
	f.ctrl.clk = clk
	f.ctrl.sched = sched.New(clk, time.Second)
	t.Cleanup(f.ctrl.sched.Stop)
	other, _, err := usersdb.NewPostgresStore(f.pool).Create(ctx, users.NewUser{Username: uniqueForkName("other-artifact-owner")})
	ck.NoError(err)
	for _, tc := range []struct {
		id, owner, age string
		child, closed  bool
	}{
		{"c_orphan", f.owner, "24 hours 1 minute", false, false},
		{"c_young", f.owner, "23 hours 59 minutes", false, false},
		{"c_orphan_live", f.owner, "25 hours", true, false}, // a longer ID cannot protect c_orphan
		{"c_closed", f.owner, "25 hours", true, true},
		{"c_other_live", other.ID, "25 hours", true, false},
		{"c_other_orphan", other.ID, "25 hours", false, false},
		{"c_unowned_orphan", "", "25 hours", false, false},
	} {
		ck.NoError(f.ctrl.recall.render.PutMemoryBlock(ctx, recall.MemoryBlock{
			ChildID: tc.id, OwnerUserID: tc.owner, RendererVersion: recall.RendererVersion, Rule: recall.RuleNone, Digest: make([]byte, 32),
		}))
		_, err := f.pool.Exec(ctx, `UPDATE conversations.child_memory_block SET created_at = now() - $2::text::interval WHERE child_id = $1`, tc.id, tc.age)
		ck.NoError(err)
		if tc.child {
			ck.NoError(f.store.Upsert(ctx, childstore.ChildRecord{ChildID: tc.id, OwnerUserID: f.owner, Kind: protocol.KindClaude, Status: string(protocol.StatusIdle), SpawnedAt: time.Now(), Cwd: "/"}))
			if tc.closed {
				ck.NoError(f.store.Delete(ctx, tc.id))
			}
		}
	}
	check := func(id string, want bool) {
		t.Helper()
		_, found, err := f.ctrl.recall.render.MemoryBlock(ctx, id)
		ck.NoError(err)
		ck.Eq(want, found, "artifact %s presence", id)
	}
	// An unrelated child writer holds RowExclusive on conversations.child.
	// The sweep must still make progress without the removed SHARE lock.
	writer, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = writer.Rollback(ctx) }()
	_, err = writer.Exec(ctx, `UPDATE conversations.child SET status = status WHERE child_id = 'c_other_live'`)
	ck.NoError(err)
	f.ctrl.startPeriodicSweeps(ctx)
	clk.Advance(0)
	check("c_orphan", false)
	check("c_other_orphan", false)
	check("c_unowned_orphan", false)
	check("c_young", true)
	check("c_orphan_live", true)
	check("c_closed", true)
	check("c_other_live", true) // same child ID protects it even across owner mismatch
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child_memory_block SET created_at = now() - interval '25 hours' WHERE child_id = 'c_young'`)
	ck.NoError(err)
	// Advance the existing housekeeping timer, not the DB server clock.
	clk.Advance(memoryBlockSweepInterval)
	check("c_young", false)
	check("c_orphan_live", true)
	check("c_closed", true)
	check("c_other_live", true)
}

func TestMemoryBlockStartupSweepDoesNotWaitForDatabase(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clk := clock.NewFakeClock(time.Now())
	f.ctrl.clk = clk
	f.ctrl.sched = sched.New(clk, time.Second)
	t.Cleanup(f.ctrl.sched.Stop)
	_, err := f.pool.Exec(ctx, `CREATE TABLE sweep_count (n int);
 CREATE FUNCTION count_sweep() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO sweep_count VALUES (1); RETURN NULL; END $$;
 CREATE TRIGGER count_sweep AFTER DELETE ON conversations.child_memory_block
 FOR EACH STATEMENT EXECUTE FUNCTION count_sweep()`)
	ck.NoError(err)
	blocker, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = blocker.Rollback(t.Context()) }()
	_, err = blocker.Exec(ctx, `LOCK TABLE conversations.child_memory_block IN ACCESS EXCLUSIVE MODE`)
	ck.NoError(err)
	started := make(chan struct{})
	go func() { defer close(started); f.ctrl.startPeriodicSweeps(ctx) }()
	defer func() { cancel(); <-started }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("startup is waiting on the locked artifact table")
	}
	ck.NoError(blocker.Rollback(ctx))
	checkCount := func(want int) {
		t.Helper()
		var got int
		ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM sweep_count`).Scan(&got))
		ck.Eq(want, got)
	}
	clk.Advance(0)
	checkCount(1)
	clk.Advance(0)
	checkCount(1)
	clk.Advance(memoryBlockSweepInterval)
	checkCount(2)
}
