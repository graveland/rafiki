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

// TestSetChildSettingsWritesThePresentColumns pins the combined targeted write:
// the named columns change together in one statement and every other column
// keeps what its own writer stored.
func TestSetChildSettingsWritesThePresentColumns(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_settings_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:           string(protocol.StatusExited),
		SpawnedAt:        time.Now(),
		ExecutorSelector: "role=w",
		ExecutorSet:      []string{"A"},
		SecretSet:        []string{"all"},
		NotifyPolicy:     protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")

	secret := []string{"github"}
	policy := ""
	write := childstore.SettingsWrite{ClearSelector: true, SecretSet: &secret, NotifyPolicy: &policy}
	c.Require().NoError(s.SetChildSettings(ctx, id, write), "combined settings write")

	got := findRecord(t, s, id)
	c.Eq("", got.ExecutorSelector, "the legacy selector is cleared")
	c.EqDiff([]string{"github"}, got.SecretSet, "secret set written")
	c.Eq("", got.NotifyPolicy, "notify policy written")
	c.EqDiff([]string{"A"}, got.ExecutorSet, "executor set untouched")
	c.Eq(string(protocol.StatusExited), got.Status, "status untouched")

	empty := []string{}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{SecretSet: &empty}), "secret-only clear")
	got = findRecord(t, s, id)
	c.True(got.SecretSet != nil, "an empty clear stays a non-nil empty set")
	c.Len(got.SecretSet, 0, "the secret set is cleared")
	c.Eq("", got.ExecutorSelector, "an absent selector leaves the column alone")
}

// TestSetChildSettingsNeverWritesAClosedRow pins the late-write guard: a
// settings write that lands after Close is a no-op, and a missing row is not
// an error.
func TestSetChildSettingsNeverWritesAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_settings_closed_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:           string(protocol.StatusIdle),
		SpawnedAt:        time.Now(),
		ExecutorSelector: "role=w",
		SecretSet:        []string{"all"},
		NotifyPolicy:     protocol.NotifyResult,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	secret := []string{"github"}
	policy := ""
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ClearSelector: true, SecretSet: &secret, NotifyPolicy: &policy,
	}), "late settings write")

	var closed bool
	var selector, storedPolicy string
	var storedSet []string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at IS NOT NULL, COALESCE(executor_selector, ''), secret_set, notify_policy
		   FROM conversations.child WHERE child_id = $1`, id).
		Scan(&closed, &selector, &storedSet, &storedPolicy), "read row")
	c.True(closed, "the row is still closed")
	c.Eq("role=w", selector, "a closed row's selector is not cleared")
	c.EqDiff([]string{"all"}, storedSet, "a closed row's secret set is not rewritten")
	c.Eq(protocol.NotifyResult, storedPolicy, "a closed row's notify policy is not rewritten")

	c.NoError(s.SetChildSettings(ctx, "c_missing_"+id, childstore.SettingsWrite{
		ClearSelector: true, SecretSet: &secret, NotifyPolicy: &policy,
	}), "a missing row is a no-op")
}
