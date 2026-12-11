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

// TestSecretSetUpsertReplacesTheStoredSet pins the conflict branch: a later
// full-row write carries the set it resolved, so a rewritten row cannot keep a
// stale one.
func TestSecretSetUpsertReplacesTheStoredSet(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := secretSetPrefix() + "_rewrite"
	cleanupSecretSet(t, id)

	c.NoError(s.Upsert(ctx, secretSetRecord(id, "", "", []string{"all"})), "first upsert")
	c.NoError(s.Upsert(ctx, secretSetRecord(id, "", "", []string{"github"})), "second upsert")

	recs, err := s.List(ctx)
	c.Require().NoError(err, "List")
	for _, r := range recs {
		if r.ChildID == id {
			c.EqDiff([]string{"github"}, r.SecretSet, "the later write's set must win")
			return
		}
	}
	c.Fail("row %s missing from List", id)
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
