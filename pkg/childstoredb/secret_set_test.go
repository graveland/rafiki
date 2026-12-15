// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// secretSetPrefix keeps one run's child ids clear of the shared scratch
// database's history; every row is hard-deleted in cleanup.
func secretSetPrefix() string {
	return fmt.Sprintf("c_secretset%d", time.Now().UnixNano())
}

func cleanupSecretSet(t *testing.T, ids ...string) {
	t.Helper()
	pool := testPool(t)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE child_id = ANY($1)`, ids)
	})
}

func secretSetRecord(id, parent, root string, set []string) childstore.ChildRecord {
	labels := map[string]string{}
	if parent != "" {
		labels[childstore.LabelParent] = parent
	}
	if root != "" {
		labels[childstore.LabelRoot] = root
	}
	return childstore.ChildRecord{
		ChildID:   id,
		Kind:      protocol.KindFundi,
		Status:    string(protocol.StatusIdle),
		SpawnedAt: time.Now(),
		Labels:    labels,
		SecretSet: set,
	}
}

// TestSecretSetRoundTripsThroughTheChildRow pins the storage half: the set a
// spawn resolved is on the row, comes back from List, and a row that predates
// the column reads as nil (none).
func TestSecretSetRoundTripsThroughTheChildRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	p := secretSetPrefix()
	withSet, legacy := p+"_with", p+"_legacy"
	cleanupSecretSet(t, withSet, legacy)

	c.NoError(s.Upsert(ctx, secretSetRecord(withSet, "", "", []string{"all", "aws-*"})), "upsert with set")
	c.NoError(s.Upsert(ctx, secretSetRecord(legacy, "", "", nil)), "upsert without set")

	byID := map[string]childstore.ChildRecord{}
	recs, err := s.List(ctx)
	c.Require().NoError(err, "List")
	for _, r := range recs {
		if r.ChildID == withSet || r.ChildID == legacy {
			byID[r.ChildID] = r
		}
	}
	c.Require().Len(byID, 2, "both rows must come back from List")
	c.EqDiff([]string{"all", "aws-*"}, byID[withSet].SecretSet, "stored set")
	c.Nil(byID[legacy].SecretSet, "a row written with no set must read as nil, not an empty list")

	// The snapshot round trip keeps the same value, so a close persists the
	// set the live child held.
	snap := childstore.SessionFromRecord(byID[withSet]).Snapshot()
	c.EqDiff([]string{"all", "aws-*"}, childstore.RecordFromSnapshot(snap).SecretSet, "snapshot round trip")
}

// TestStaleFullRowUpsertNeverReplacesASecretSet is the stale-snapshot
// regression: the column is written by the INSERT of a fresh row and by
// SetSecretSet afterwards, never by the conflict branch of the upsert, so a
// full-row write built before a settings change cannot undo it.
func TestStaleFullRowUpsertNeverReplacesASecretSet(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := secretSetPrefix() + "_rewrite"
	cleanupSecretSet(t, id)

	stale := secretSetRecord(id, "", "", []string{"all"})
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	c.EqDiff([]string{"all"}, findRecord(t, s, id).SecretSet, "the INSERT writes the set")

	c.Require().NoError(s.SetSecretSet(ctx, id, []string{"github"}), "dedicated set writer")
	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got := findRecord(t, s, id)
	c.EqDiff([]string{"github"}, got.SecretSet, "the stale snapshot must not undo the set update")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}

// TestSetSecretSetWritesOnlyTheSetOfALiveRow pins the targeted write: only
// secret_set changes and every other column keeps what its writer stored.
func TestSetSecretSetWritesOnlyTheSetOfALiveRow(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := secretSetPrefix() + "_only"
	cleanupSecretSet(t, id)
	rec := secretSetRecord(id, "", "", []string{"all", "aws-*"})
	rec.Status = string(protocol.StatusExited)
	rec.NotifyPolicy = protocol.NotifyResult
	c.Require().NoError(s.Upsert(ctx, rec), "seed row")

	c.Require().NoError(s.SetSecretSet(ctx, id, []string{"aws-*"}), "set")
	got := findRecord(t, s, id)
	c.EqDiff([]string{"aws-*"}, got.SecretSet, "set written")
	c.Eq(string(protocol.StatusExited), got.Status, "status untouched")
	c.Eq(protocol.NotifyResult, got.NotifyPolicy, "notify policy untouched")

	c.Require().NoError(s.SetSecretSet(ctx, id, []string{}), "empty set")
	got = findRecord(t, s, id)
	c.True(got.SecretSet != nil, "an empty clear stays a non-nil empty set")
	c.Len(got.SecretSet, 0, "the set is cleared")

	c.Require().NoError(s.SetSecretSet(ctx, id, nil), "nil set")
	c.True(findRecord(t, s, id).SecretSet == nil, "nil stays a legacy NULL")
}

// TestSetSecretSetNeverReopensAClosedRow is the late-write regression: a set
// update that lands after Close leaves the child closed, and a missing row is
// a no-op rather than an error.
func TestSetSecretSetNeverReopensAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := secretSetPrefix() + "_closed"
	cleanupSecretSet(t, id)
	c.Require().NoError(s.Upsert(ctx, secretSetRecord(id, "", "", []string{"all", "aws-*"})), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	c.Require().NoError(s.SetSecretSet(ctx, id, []string{"aws-*"}), "late set write")

	var closed bool
	var set []string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at IS NOT NULL, secret_set FROM conversations.child WHERE child_id = $1`, id).
		Scan(&closed, &set), "read row")
	c.True(closed, "the row is still closed")
	c.EqDiff([]string{"all", "aws-*"}, set, "a closed row's set is not rewritten")
	_, listed := lookup(t, s, id)
	c.True(!listed, "a closed row must not be listed")

	c.NoError(s.SetSecretSet(ctx, "c_missing_"+id, []string{"all"}), "a missing row is a no-op")
}

// TestLineageCarriesTheSecretSet pins that the chain a call-time check walks is
// read in the same query as the lineage: the set rides the member, so no second
// lookup per ancestor is needed and a closed ancestor's set is still visible.
func TestLineageCarriesTheSecretSet(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	p := secretSetPrefix()
	root, leaf := p+"_root", p+"_leaf"
	cleanupSecretSet(t, root, leaf)

	c.NoError(s.Upsert(ctx, secretSetRecord(root, "", root, []string{"prod.*"})), "upsert root")
	c.NoError(s.Upsert(ctx, secretSetRecord(leaf, root, root, []string{"aws-*"})), "upsert leaf")
	c.NoError(s.Delete(ctx, root), "close the ancestor")

	rows, err := s.Lineage(ctx, root)
	c.Require().NoError(err, "Lineage")
	byID := map[string]childstore.LineageMember{}
	for _, r := range rows {
		byID[r.Member.ChildID] = r.Member
	}
	c.Require().Len(byID, 2, "the leaf and its closed ancestor")
	c.EqDiff([]string{"aws-*"}, byID[leaf].SecretSet, "leaf set")
	c.EqDiff([]string{"prod.*"}, byID[root].SecretSet, "a closed ancestor keeps its set")
	c.True(byID[root].Closed, "the ancestor must read as closed")
}
