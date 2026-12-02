// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// TestSetExecutorSetWritesOnlyTheSetOfALiveRow pins the targeted write: the set
// changes and the status a concurrent writer recorded does not.
func TestSetExecutorSetWritesOnlyTheSetOfALiveRow(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_setwrite_" + time.Now().Format("150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi, Status: string(protocol.StatusExited),
		SpawnedAt: time.Now(), ExecutorSet: []string{"A", "B"},
	}), "seed row")

	c.Require().NoError(s.SetExecutorSet(ctx, id, []string{"A"}), "set")
	got := findRecord(t, s, id)
	c.EqDeep([]string{"A"}, got.ExecutorSet, "set written")
	c.Eq(string(protocol.StatusExited), got.Status, "status untouched")

	c.Require().NoError(s.SetExecutorSet(ctx, id, nil), "nil set")
	c.True(findRecord(t, s, id).ExecutorSet == nil, "nil stays a legacy NULL")
}

// TestSetExecutorSetNeverReopensAClosedRow is the late-write regression: an
// asynchronous set update that lands after Close must leave the child closed.
func TestSetExecutorSetNeverReopensAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_setclosed_" + time.Now().Format("150405.000000")
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi, Status: string(protocol.StatusExited),
		SpawnedAt: time.Now(), ExecutorSet: []string{"A", "B"},
	}), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	c.Require().NoError(s.SetExecutorSet(ctx, id, []string{"A"}), "late set write")

	var closed bool
	var set []string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at IS NOT NULL, executor_set FROM conversations.child WHERE child_id = $1`, id).
		Scan(&closed, &set), "read row")
	c.True(closed, "the row is still closed")
	c.EqDeep([]string{"A", "B"}, set, "a closed row's set is not rewritten")
	_, listed := lookup(t, s, id)
	c.True(!listed, "a closed row must not be listed")

	c.NoError(s.SetExecutorSet(ctx, "c_missing_"+id, []string{"A"}), "a missing row is a no-op")
}

// TestFullRowUpsertNeverUndoesASetUpdate is the stale-snapshot regression: a
// full-row write built before a set update must leave the updated set alone,
// because the column is written by the INSERT of a fresh row and by
// SetExecutorSet afterwards, never by the conflict branch of the upsert.
func TestFullRowUpsertNeverUndoesASetUpdate(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_setstale_" + time.Now().Format("150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	stale := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi, Status: string(protocol.StatusIdle),
		SpawnedAt: time.Now(), ExecutorSet: []string{"A", "B"},
	}
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	c.EqDeep([]string{"A", "B"}, findRecord(t, s, id).ExecutorSet, "the INSERT writes the set")

	c.Require().NoError(s.SetExecutorSet(ctx, id, []string{"A"}), "set update")
	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got := findRecord(t, s, id)
	c.EqDeep([]string{"A"}, got.ExecutorSet, "the stale snapshot must not undo the set update")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}

func TestWorkspaceProjectSurvivesStaleUpsertAndClosedRowsAreUnchanged(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := t.Context()
	row := childstore.ChildRecord{
		ChildID: "c_workspace_project", Kind: protocol.KindFundi, Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		WorkspaceProject: &childstore.WorkspaceProjectContext{Executor: "stale", Text: "stale project"},
		Config:           childstore.ChildConfig{SystemPrompt: "keep me"},
	}
	readRow := func() (project []byte, config string, closed bool) {
		t.Helper()
		c.NoError(pool.QueryRow(ctx, `SELECT workspace_project, config::text, closed_at IS NOT NULL
			FROM conversations.child WHERE child_id = $1`, row.ChildID).Scan(&project, &config, &closed))
		return project, config, closed
	}
	c.NoError(s.Upsert(ctx, row))
	unset, initialConfig, _ := readRow()
	c.True(unset == nil, "insert must not write workspace_project")
	c.Eq(`{"systemPrompt": "keep me"}`, initialConfig)

	project := &childstore.WorkspaceProjectContext{Executor: "source", Text: strings.Repeat("project instructions\n", 3_000)}
	c.NoError(s.SetWorkspaceProject(ctx, row.ChildID, project))
	before, config, _ := readRow()
	c.True(len(before) > len(project.Text), "the setter wrote the project to its column")
	c.Eq(initialConfig, config, "the setter must not change config")
	for _, snapshot := range []*childstore.WorkspaceProjectContext{row.WorkspaceProject, nil} {
		row.WorkspaceProject = snapshot
		row.Status = string(protocol.StatusStreaming)
		c.NoError(s.Upsert(ctx, row))
		after, config, _ := readRow()
		c.True(string(before) == string(after), "the column must be byte-identical after upsert")
		c.Eq(initialConfig, config, "upsert must not put the project back in config")
	}
	c.NoError(s.SetWorkspaceProject(ctx, row.ChildID, &childstore.WorkspaceProjectContext{Executor: "other"}))
	got := findRecord(t, s, row.ChildID)
	c.EqDeep(project, childstore.SessionFromRecord(got).Snapshot().WorkspaceProject, "load the first snapshot from the column")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the upsert still applies")

	row.ChildID += "_closed"
	c.NoError(s.Upsert(ctx, row))
	c.NoError(s.Delete(ctx, row.ChildID))
	c.NoError(s.SetWorkspaceProject(ctx, row.ChildID, project))
	after, config, closed := readRow()
	c.True(closed)
	c.True(after == nil, "the setter must not fill a closed row's column")
	c.Eq(initialConfig, config)
}
