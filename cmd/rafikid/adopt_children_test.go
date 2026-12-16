// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/schedules"
	"go.graveland.dev/rafiki/pkg/schedulesdb"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestSpawnAdoptionMovesSubtreeAndReports(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(fmt.Sprint("nested=", nested), func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx := t.Context()
			f := newForkFixture(t)
			c := f.ctrl
			clk := clock.NewFakeClock(time.Now())
			buf := eventbuf.New(eventbuf.Config{Debounce: time.Second}, clk)
			captured := &capturedFlush{}
			buf.SetBusy(func(string) bool { return false })
			buf.SetFlush(captured.fn)
			c.evbuf = buf
			c.schedules = schedulesdb.New(f.pool)
			owner := users.Identity{UserID: f.owner}
			spawn := func(parent string) string {
				res, err := c.Spawn(ctx, protocol.SpawnRequest{Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5", ParentChildID: parent}, owner)
				ck.NoError(err)
				return res.ChildID
			}
			parent := ""
			if nested {
				parent = spawn("")
			}
			source := spawn(parent)
			worker := spawn(source)
			grand := spawn(worker)
			closed := spawn(source)
			_, err := c.Kill(ctx, closed, time.Second, time.Second)
			ck.NoError(err)
			ck.NoError(c.Close(closed))
			_, err = c.Kill(ctx, worker, time.Second, time.Second)
			ck.NoError(err, "exited, but open, workers are adoptable")
			c.breaches.mark(source)
			_, halted := c.budgetHalted(grand)
			ck.True(halted)
			storedJob, err := c.schedules.Create(ctx, schedules.Job{ID: "switch-wakeup", ChildID: source, Kind: schedules.KindWakeup, TZ: "UTC", NextFireAt: time.Now().Add(time.Hour)})
			ck.NoError(err)
			rep := newParentReporter(c, grand) // built before adoption
			workerReporter := newParentReporter(c, worker)
			dest, err := c.Spawn(ctx, protocol.SpawnRequest{Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5", ParentChildID: parent, AdoptChildrenFrom: source, CarrySchedulesFrom: source}, owner)
			ck.NoError(err)
			wantRoot := dest.ChildID
			if nested {
				wantRoot = parent
			}
			gotParent, _ := c.st.ParentOf(worker)
			ck.Eq(dest.ChildID, gotParent)
			ck.Eq(wantRoot, c.st.RootOf(grand))
			ck.True(c.st.IsDescendant(dest.ChildID, grand))
			ck.False(c.st.IsDescendant(source, grand))
			ck.NoError((childScope{c: c, childID: dest.ChildID}).Authorize(grand))
			ck.Error((childScope{c: c, childID: source}).Authorize(grand))
			_, halted = c.budgetHalted(grand)
			ck.False(halted, "the prior coordinator's breach no longer applies")
			c.breaches.mark(dest.ChildID)
			root, halted := c.budgetHalted(grand)
			ck.True(halted)
			ck.Eq(dest.ChildID, root, "the new coordinator's breach applies")
			c.breaches.clear(dest.ChildID)
			ck.NoError(workerReporter.Report(ctx, "message", "report to continuation"))
			ck.NoError(rep.Report(ctx, "message", "same immediate parent"))
			clk.Advance(2 * time.Second)
			seen := map[string]string{}
			for _, b := range captured.batches() {
				for _, fragment := range b.fragments {
					seen[b.childID] += fragment
				}
			}
			ck.StrContains(seen[dest.ChildID], "report to continuation")
			ck.StrContains(seen[worker], "same immediate parent")
			ck.False(strings.Contains(seen[source], "report to continuation"), "the old coordinator must not receive the report")
			job, err := c.schedules.Get(ctx, storedJob.ID)
			ck.NoError(err)
			ck.Eq(dest.ChildID, job.Job.ChildID)
			fresh := childstore.New()
			records, err := f.store.List(ctx)
			ck.NoError(err)
			for _, row := range records {
				fresh.Insert(childstore.SessionFromRecord(row))
			}
			gotParent, _ = fresh.ParentOf(worker)
			ck.Eq(dest.ChildID, gotParent)
			ck.Eq(wantRoot, fresh.RootOf(grand))
			ck.True(fresh.IsDescendant(dest.ChildID, grand))
			rows, err := f.store.Lineage(ctx, dest.ChildID)
			ck.NoError(err)
			ck.Len(rows, 3, "continuation, worker and grandchild")
			tombstone, exists, err := f.store.ForkSource(ctx, closed)
			ck.NoError(err)
			ck.True(exists && tombstone.Closed)
			ck.Eq(source, tombstone.ParentID, "closed child stays behind")
		})
	}
}

func TestSpawnAdoptionRefusalsLeaveBothStoresUntouched(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	f := newForkFixture(t)
	c := f.ctrl
	c.schedules = schedulesdb.New(f.pool)
	owner := users.Identity{UserID: f.owner}
	req := protocol.SpawnRequest{Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5"}
	source, err := c.Spawn(ctx, req, owner)
	ck.NoError(err)
	req.ParentChildID = source.ChildID
	worker, err := c.Spawn(ctx, req, owner)
	ck.NoError(err)
	job, err := c.schedules.Create(ctx, schedules.Job{ID: "wakeup", ChildID: source.ChildID, Kind: schedules.KindWakeup, TZ: "UTC", NextFireAt: time.Now().Add(time.Hour)})
	ck.NoError(err)
	req.AdoptChildrenFrom = source.ChildID
	req.CarrySchedulesFrom = source.ChildID
	req.ParentChildID = worker.ChildID
	_, err = c.Spawn(ctx, req, owner)
	ck.Error(err)
	ck.StrContains(err.Error(), "cannot descend")
	req.ParentChildID = ""
	_, foreign := c.Spawn(ctx, req, users.Identity{UserID: "foreign"})
	ck.Error(foreign)
	unknownReq := req
	unknownReq.AdoptChildrenFrom = "c_unknown"
	_, unknown := c.Spawn(ctx, unknownReq, owner)
	ck.Error(unknown)
	ck.Eq(notVisibleErr(source.ChildID).Error(), foreign.Error())
	ck.Eq(notVisibleErr("c_unknown").Error(), unknown.Error())

	// Fail the second write (schedule move) after the child-row updates have
	// staged. This distinguishes a shared transaction from sequential moves.
	_, err = f.pool.Exec(ctx, `CREATE FUNCTION refuse_switch_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected schedule write failure'; END; $$;
		CREATE TRIGGER refuse_switch_schedule BEFORE UPDATE OF child_id ON conversations.schedule
		FOR EACH ROW EXECUTE FUNCTION refuse_switch_schedule()`)
	ck.NoError(err)
	_, err = c.Spawn(ctx, req, owner)
	ck.Error(err)
	ck.StrContains(err.Error(), "could not transfer switch state")
	parent, _ := c.st.ParentOf(worker.ChildID)
	ck.Eq(source.ChildID, parent)
	stored, found, err := f.store.ForkSource(ctx, worker.ChildID)
	ck.NoError(err)
	ck.True(found)
	ck.Eq(source.ChildID, stored.ParentID)
	storedJob, err := c.schedules.Get(ctx, job.ID)
	ck.NoError(err)
	ck.Eq(source.ChildID, storedJob.Job.ChildID)
	ck.Nil(storedJob.Job.ClosedAt)
}
