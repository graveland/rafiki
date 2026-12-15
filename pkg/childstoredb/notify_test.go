// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestChildstoreDBNotifyPolicyRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_notify_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:       string(protocol.StatusIdle),
		SpawnedAt:    time.Now(),
		NotifyPolicy: protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert result")
	c.Eq(protocol.NotifyResult, findRecord(t, s, id).NotifyPolicy, "stored NotifyPolicy")

	c.Require().NoError(s.SetNotifyPolicy(ctx, id, ""), "reset to default")
	c.Eq("", findRecord(t, s, id).NotifyPolicy, "NotifyPolicy after reset to default")
}

// TestStaleFullRowUpsertNeverReplacesANotifyPolicy is the stale-snapshot
// regression: notify_policy is written by the INSERT of a fresh row and by the
// dedicated writer afterwards, never by the conflict branch of the upsert.
func TestStaleFullRowUpsertNeverReplacesANotifyPolicy(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_notify_stale_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	stale := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:       string(protocol.StatusIdle),
		SpawnedAt:    time.Now(),
		NotifyPolicy: protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	c.Eq(protocol.NotifyResult, findRecord(t, s, id).NotifyPolicy, "the INSERT writes the policy")

	c.Require().NoError(s.SetNotifyPolicy(ctx, id, ""), "dedicated policy writer")
	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got := findRecord(t, s, id)
	c.Eq("", got.NotifyPolicy, "the stale snapshot must not undo the policy update")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}

// TestSetNotifyPolicyWritesOnlyThePolicyOfALiveRow pins the targeted write: only
// notify_policy changes and every other column keeps what its writer stored.
func TestSetNotifyPolicyWritesOnlyThePolicyOfALiveRow(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_notify_only_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:      string(protocol.StatusExited),
		SpawnedAt:   time.Now(),
		SecretSet:   []string{"github"},
		ExecutorSet: []string{"A"},
	}
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")

	c.Require().NoError(s.SetNotifyPolicy(ctx, id, protocol.NotifyResult), "set")
	got := findRecord(t, s, id)
	c.Eq(protocol.NotifyResult, got.NotifyPolicy, "policy written")
	c.Eq(string(protocol.StatusExited), got.Status, "status untouched")
	c.EqDiff([]string{"github"}, got.SecretSet, "secret set untouched")
	c.EqDiff([]string{"A"}, got.ExecutorSet, "executor set untouched")
}

// TestSetNotifyPolicyNeverReopensAClosedRow is the late-write regression: a
// policy update that lands after Close leaves the child closed, and a missing
// row is a no-op rather than an error.
func TestSetNotifyPolicyNeverReopensAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_notify_closed_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		NotifyPolicy: protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	c.Require().NoError(s.SetNotifyPolicy(ctx, id, ""), "late policy write")

	var closed bool
	var policy string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at IS NOT NULL, notify_policy FROM conversations.child WHERE child_id = $1`, id).
		Scan(&closed, &policy), "read row")
	c.True(closed, "the row is still closed")
	c.Eq(protocol.NotifyResult, policy, "a closed row's policy is not rewritten")
	_, listed := lookup(t, s, id)
	c.True(!listed, "a closed row must not be listed")

	c.NoError(s.SetNotifyPolicy(ctx, "c_missing_"+id, protocol.NotifyResult), "a missing row is a no-op")
}
