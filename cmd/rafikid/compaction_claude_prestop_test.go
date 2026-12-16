// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// Limit the boot walk to this fixture, not other controllers' records in the scratch DB.
type preStopInventory struct {
	*childstoredb.Store
	rec childstore.ChildRecord
}

func (s preStopInventory) List(context.Context) ([]childstore.ChildRecord, error) {
	return []childstore.ChildRecord{s.rec}, nil
}

func TestCompactionClaudeRecoveryPreStopUsesOrdinaryPlan(t *testing.T) {
	for _, status := range []protocol.Status{protocol.StatusIdle, protocol.StatusExited} {
		t.Run(string(status), func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id, op := compactionFixture(t)
			c := f.ctrl
			c.baseCtx = t.Context()
			c.sched.Stop()
			c.sched = nil
			c.execPoolConn, c.darajaPool = &execpool.Pool{}, &darajapool.Pool{}
			parent := uniqueForkName("parent")
			f.child(t, parent, "", "", f.owner, "")
			rec := childstore.ChildRecord{ChildID: id, DaemonID: c.daemonID, OwnerUserID: f.owner, Kind: protocol.KindClaude, Name: uniqueForkName("original"), Status: string(status), SpawnedAt: time.Now(), Labels: map[string]string{"rafiki/daemon": c.daemonID, "rafiki/executor": "disconnected", childstore.DarajaLaunchLabel: captureOld, childstore.LabelParent: parent}}
			err := f.pool.QueryRow(t.Context(), `UPDATE conversations.child SET labels=$1,status=$2,name=$3 WHERE child_id=$4 RETURNING updated_at`, rec.Labels, rec.Status, rec.Name, id).Scan(&rec.UpdatedAt)
			a.NoError(err)
			if status == protocol.StatusExited {
				// Ordinary boot only notifies about an exited remote child if
				// it has outstanding work or an unresolved launch intent.
				db := tasksdb.NewPostgresStore(f.pool)
				ledger := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.prestop"}
				_, err = db.Add(t.Context(), ledger, "", []tasks.NewTask{{Name: "work", Content: "unfinished"}})
				a.NoError(err)
				_, err = db.Claim(t.Context(), ledger, "work", id)
				a.NoError(err)
			}
			c.children = preStopInventory{Store: f.store, rec: rec}
			c.st.Delete(id)
			c.loadChildren(t.Context())
			var newName string
			if status == protocol.StatusIdle {
				_, held := c.compactionHeld(id)
				a.True(held)
				newName = uniqueForkName("renamed")
				a.NoError(c.Rename(t.Context(), id, newName))
			}
			// The test controller has no scheduler; drive the held op at its pre-stop timeout.
			run := c.compactRuns[id]
			a.True(run != nil)
			run.deadline = time.Time{}
			a.True(c.spawnClaims.tryClaimStopped(id))
			c.driveClaudeCompaction(t.Context(), op, run)
			c.spawnClaims.release(id)
			got, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			a.Eq(compactops.PhaseCancelled, got.Phase)
			_, held := c.compactionHeld(id)
			a.False(held)
			snap, ok := c.st.Get(id)
			a.True(ok)
			if status == protocol.StatusIdle {
				a.Eq(1, c.pendingCount(), "ordinary recovery must pend for the pinned executor")
				a.True(snap.RecoveryPlaceholder)
				pr, ok := c.pendingResumeFor(id)
				a.True(ok)
				check := assert.NewCollecting(t)
				check.Eq(newName, snap.Name, "snapshot must keep the name set during the hold")
				matches := c.st.FindByName(newName)
				check.Len(matches, 1, "new name must resolve after hand-back")
				if len(matches) == 1 {
					check.Eq(id, matches[0].ChildID)
				}
				check.Len(c.st.FindByName(rec.Name), 0, "old name must not resolve after hand-back")
				check.Eq(newName, pr.rec.Name, "pending resume must keep the name set during the hold")
				check.Eq(rec.Status, pr.rec.Status, "pending resume must use the pre-placeholder status")
				check.Eq(rec.DaemonID, pr.rec.DaemonID)
				check.True(rec.UpdatedAt.Equal(pr.rec.UpdatedAt), "pending resume must keep the original stopped-row fence")
			} else {
				a.Eq(0, c.pendingCount())
				a.Eq(protocol.StatusExited, snap.Status)
				a.False(snap.RecoveryPlaceholder)
				rows, err := inboxdb.New(f.pool).Pending(t.Context(), parent)
				a.NoError(err)
				a.Len(rows, 1)
				a.StrContains(rows[0].Text, "daemon restart left its remote launch state unverified")
			}
		})
	}
}
