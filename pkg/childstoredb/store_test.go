package childstoredb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	c.NoError(err, "pool")
	c.NoError(store.Migrate(context.Background(), pool), "migrate")
	t.Cleanup(pool.Close)
	return pool
}

// scratchPool gives the test its own database, migrated fresh from the
// embedded chain — the scratch-database pattern from
// pkg/presetsdb/postgres_test.go's testStore, so the test never touches a
// shared database.
func scratchPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	ctx := context.Background()

	admin, err := pgxpool.New(ctx, dsn)
	c.NoError(err, "connect admin")
	t.Cleanup(admin.Close)

	name := fmt.Sprintf("rafiki_childstoredb_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create scratch db: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	c.NoError(err, "parse dsn")
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	c.NoError(err, "connect scratch db")
	t.Cleanup(pool.Close)

	c.NoError(store.Migrate(ctx, pool), "migrate")
	return pool
}

func TestUpsertAndList(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_" + time.Now().Format("20060102150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	rec := childstore.ChildRecord{
		ChildID:   id,
		Kind:      protocol.KindFundi,
		Name:      "worker",
		Cwd:       "/tmp/work",
		Status:    string(protocol.StatusIdle),
		SpawnedAt: time.Now(),
		DaemonID:  "daemon-a",
		MaxCost:   5,
		Labels:    map[string]string{"owner": "brent"},
		Config:    childstore.ChildConfig{SystemPrompt: "sys"},
	}
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert")

	got := findRecord(t, s, id)
	c.Eq("worker", got.Name, "Name")
	c.Eq("brent", got.Labels["owner"], "Labels = %v, want owner=brent", got.Labels)
	c.Eq("sys", got.Config.SystemPrompt, "Config.SystemPrompt")
	c.Eq(5, got.MaxCost, "MaxCost")
}

// TestUpsertPreservesLastStatus is the regression test for design §1.5's first
// COALESCE. last_status is written once, by the exit path; an ordinary status
// upsert that blanked it would leave the recovery predicate with nothing to
// read and silently stop auto-resuming every child.
func TestUpsertPreservesLastStatus(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_laststatus_" + time.Now().Format("150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	base := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusExited), SpawnedAt: time.Now(),
	}

	withLast := base
	withLast.LastStatus = string(protocol.StatusIdle)
	c.Require().NoError(s.Upsert(ctx, withLast), "first Upsert")

	// An ordinary write carrying no LastStatus must not erase it.
	c.Require().NoError(s.Upsert(ctx, base), "second Upsert")

	got := findRecord(t, s, id)
	c.Eq(string(protocol.StatusIdle), got.LastStatus, "LastStatus = %q, want %q — the COALESCE is missing", got.LastStatus, protocol.StatusIdle)
}

// TestUpsertPreservesConversationID is the regression test for the second
// COALESCE. conversation_id becomes known after the row already exists; a later
// upsert that has not re-read it must not erase the correlation.
func TestUpsertPreservesConversationID(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	convID := insertConversation(t, pool)
	id := "c_convid_" + time.Now().Format("150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	base := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
	}
	c.Require().NoError(s.Upsert(ctx, base), "first Upsert")

	withConv := base
	withConv.ConversationID = convID
	c.Require().NoError(s.Upsert(ctx, withConv), "second Upsert")

	c.Require().NoError(s.Upsert(ctx, base), "third Upsert")

	got := findRecord(t, s, id)
	c.Eq(convID, got.ConversationID, "ConversationID")
}

func TestDelete(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_delete_" + time.Now().Format("150405.000000")
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusExited), SpawnedAt: time.Now(),
	}
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert")
	c.Require().NoError(s.Delete(ctx, id), "Delete")
	_, ok := lookup(t, s, id)
	c.False(ok, "record still present after Delete")
	// Idempotent: deleting a missing row is not an error.
	c.NoError(s.Delete(ctx, id), "second Delete")
}

// TestStoreDeleteStampsClosedAt pins the close tombstone: after Delete the
// row's closed_at is stamped and List omits it. Fails if the SQL still names
// the pre-0036 column — that UPDATE errors against the renamed column, it
// cannot silently match nothing.
func TestStoreDeleteStampsClosedAt(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_closedat_" + time.Now().Format("150405.000000")
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusExited), SpawnedAt: time.Now(),
	}
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert")
	c.Require().NoError(s.Delete(ctx, id), "Delete")

	var closedAt *time.Time
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at FROM conversations.child WHERE child_id = $1`, id).Scan(&closedAt), "read closed_at")
	c.Require().NotNil(closedAt, "closed_at is NULL after Delete — the close stamp is missing")
	_, ok := lookup(t, s, id)
	c.False(ok, "List returned a closed row — the closed_at filter is missing")
}

// TestUpsertAndListCarrySkipDerivedIndex pins the flag on both halves of the
// round trip: it must be in the upsert's INSERT and UPDATE lists AND in the
// List scan, or a later upsert clears it or a resume reads it back false.
func TestUpsertAndListCarrySkipDerivedIndex(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	idOn := "c_skipderived_on_" + time.Now().Format("150405.000000")
	idOff := "c_skipderived_off_" + time.Now().Format("150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, idOn); _ = s.Delete(ctx, idOff) })

	on := childstore.ChildRecord{
		ChildID: idOn, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		SkipDerivedIndex: true,
	}
	c.Require().NoError(s.Upsert(ctx, on), "Upsert on")
	c.True(findRecord(t, s, idOn).SkipDerivedIndex, "SkipDerivedIndex true did not survive upsert+list")

	off := childstore.ChildRecord{
		ChildID: idOff, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
	}
	c.Require().NoError(s.Upsert(ctx, off), "Upsert off")
	c.False(findRecord(t, s, idOff).SkipDerivedIndex, "SkipDerivedIndex defaulted true")

	// A later upsert that changes an unrelated field must not clear the flag —
	// the column is missing from the DO UPDATE SET list if this fails.
	on.Name = "renamed"
	on.Status = string(protocol.StatusExited)
	c.Require().NoError(s.Upsert(ctx, on), "second Upsert on")
	c.True(findRecord(t, s, idOn).SkipDerivedIndex, "SkipDerivedIndex was cleared by a later upsert")
}

func findRecord(t *testing.T, s *Store, id string) childstore.ChildRecord {
	t.Helper()
	rec, ok := lookup(t, s, id)
	assert.NewAborting(t).True(ok, "record %q not found", id)
	return rec
}

func lookup(t *testing.T, s *Store, id string) (childstore.ChildRecord, bool) {
	t.Helper()
	recs, err := s.List(context.Background())
	assert.NewAborting(t).NoError(err, "List")
	for _, r := range recs {
		if r.ChildID == id {
			return r, true
		}
	}
	return childstore.ChildRecord{}, false
}

func insertConversation(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(),
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by)
		 VALUES ('test','server') RETURNING id::text`).Scan(&id)
	assert.NewAborting(t).NoError(err, "insert conversation")
	return id
}

// TestAdoptOwnership pins the ownership stamp's column contract: daemon_id and
// the rafiki/daemon label move together, existing labels survive the merge,
// status is untouched, and the row stays visible to List (closed_at is not
// the stamp's business).
func TestAdoptOwnership(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_" + time.Now().Format("20060102150405.000000")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	rec := childstore.ChildRecord{
		ChildID:  id,
		Kind:     protocol.KindFundi,
		Status:   string(protocol.StatusExited),
		DaemonID: "daemon-a",
		Labels:   map[string]string{"rafiki/parent": "c_root", "rafiki/daemon": "daemon-a"},
	}
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert")

	c.Require().NoError(s.AdoptOwnership(ctx, id, "daemon-b"), "AdoptOwnership")

	got := findRecord(t, s, id)
	c.Eq("daemon-b", got.DaemonID, "DaemonID")
	c.Eq("daemon-b", got.Labels["rafiki/daemon"], "rafiki/daemon label")
	c.Eq("c_root", got.Labels["rafiki/parent"], "labels were replaced, not merged: %v", got.Labels)
	c.Eq(string(protocol.StatusExited), got.Status, "Status")
}

// TestAdoptOwnershipSkipsATombstonedRow: the stamp must never un-tombstone.
// A row closed in the race between List and the stamp stays closed.
func TestAdoptOwnershipSkipsATombstonedRow(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_" + time.Now().Format("20060102150405.000001")
	t.Cleanup(func() { _ = s.Delete(ctx, id) })

	rec := childstore.ChildRecord{
		ChildID:  id,
		Kind:     protocol.KindFundi,
		Status:   string(protocol.StatusExited),
		DaemonID: "daemon-a",
	}
	c.NoError(s.Upsert(ctx, rec), "Upsert")
	c.NoError(s.Delete(ctx, id), "Delete")

	c.NoError(s.AdoptOwnership(ctx, id, "daemon-b"), "AdoptOwnership")

	_, ok := lookup(t, s, id)
	c.False(ok, "adopting a tombstoned row resurrected it")
}

// Every set shape survives the INSERT of a fresh row, which is the only full-row
// write of executor_set (the conflict branch leaves it to SetExecutorSet; see
// TestFullRowUpsertNeverUndoesASetUpdate).
func TestExecutorSetRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	steps := []struct {
		name string
		set  []string
	}{
		{"nil", nil},
		{"ids", []string{"a", "b"}},
		{"empty", []string{}},
		{"all", []string{childstore.ExecutorSetAll}},
	}
	for i, tc := range steps {
		id := fmt.Sprintf("c_%s_%d", time.Now().Format("20060102150405.000000"), i)
		t.Cleanup(func() { _ = s.Delete(ctx, id) })
		rec := childstore.ChildRecord{
			ChildID:     id,
			Kind:        protocol.KindFundi,
			Name:        "set-" + id,
			Status:      string(protocol.StatusIdle),
			SpawnedAt:   time.Now(),
			DaemonID:    "daemon-a",
			ExecutorSet: tc.set,
		}
		c.Require().NoError(s.Upsert(ctx, rec), "Upsert "+tc.name)

		got := findRecord(t, s, id)
		if tc.set == nil {
			c.True(got.ExecutorSet == nil, "%s: nil must stay nil, got %#v", tc.name, got.ExecutorSet)
			continue
		}
		c.True(got.ExecutorSet != nil, "%s: must be non-nil", tc.name)
		c.EqDeep(tc.set, got.ExecutorSet, tc.name)
	}
}

// A deterministic native thread child ID can address a tombstoned row.
// The database must reject that write even if an earlier IsClosed read
// reported a live row. An unmanaged write without the flag can clear it.
func TestUpsertRefuseIfClosedLeavesTheTombstone(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	id := fmt.Sprintf("c_refuseclosed_%d", time.Now().UnixNano())
	rec := childstore.ChildRecord{
		ChildID:   id,
		Kind:      protocol.KindClaude,
		Name:      "task:t1",
		Status:    string(protocol.StatusExited),
		SpawnedAt: time.Now(),
		DaemonID:  "daemon-a",
		// The row IS the only native marker recovery reads, so the label is set and
		// the flag is what the write path asks for.
		Labels:         map[string]string{"rafiki/parent": "c_parent", "rafiki/root": "c_parent"},
		RefuseIfClosed: false,
	}
	c.Require().NoError(s.Upsert(ctx, rec), "first write")
	c.Require().NoError(s.Delete(ctx, id), "tombstone the row")

	live := rec
	live.Status = string(protocol.StatusIdle)
	live.RefuseIfClosed = true
	err := s.Upsert(ctx, live)
	c.True(errors.Is(err, childstore.ErrClosed), "err = %v, want childstore.ErrClosed", err)

	closed, err := s.IsClosed(ctx, id)
	c.Require().NoError(err, "is closed")
	c.True(closed, "a refused write must leave the tombstone standing")
	// List skips closed rows by design, so the status is read directly.
	var status string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT status FROM conversations.child WHERE child_id = $1`, id).Scan(&status), "read the closed row")
	c.Eq(string(protocol.StatusExited), status, "the refused write must not have landed its status either")

	plain := rec
	plain.Status = string(protocol.StatusIdle)
	c.Require().NoError(s.Upsert(ctx, plain), "an ordinary write still clears closed_at")
	closed, err = s.IsClosed(ctx, id)
	c.Require().NoError(err, "is closed after the ordinary write")
	c.False(closed, "an unmanaged write without RefuseIfClosed can clear the tombstone")
}

func TestUpsertManagedSnapshotTombstoneAndFence(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := t.Context()
	id := "c_test_" + ulid.Make().String()
	launch := "launch_" + id
	rec := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindClaude, Status: string(protocol.StatusExited),
		SpawnedAt: time.Now(), DaemonID: "daemon-a", OwnerUserID: insertOwner(t, pool),
		Labels: map[string]string{childstore.DarajaLaunchLabel: launch}, RefuseIfClosed: true,
	}
	ck.NoError(s.Upsert(ctx, rec))
	staleLaunch, staleDaemon, staleOwner := rec, rec, rec
	staleLaunch.Labels = map[string]string{childstore.DarajaLaunchLabel: launch + "-stale"}
	staleDaemon.DaemonID = "daemon-b"
	staleOwner.OwnerUserID = insertOwner(t, pool)
	checkFences := func() {
		t.Helper()
		for _, attempt := range []childstore.ChildRecord{staleLaunch, staleDaemon, staleOwner} {
			attempt.Status = string(protocol.StatusIdle)
			err := s.Upsert(ctx, attempt)
			ck.Eq(fmt.Sprintf("childstoredb: child write fenced for %s", id), fmt.Sprint(err))
		}
	}
	checkFences()
	closed, err := s.IsClosed(ctx, id)
	ck.NoError(err)
	ck.False(closed)
	ck.NoError(s.Delete(ctx, id))
	var tombstone time.Time
	ck.NoError(pool.QueryRow(ctx, `SELECT closed_at FROM conversations.child WHERE child_id=$1`, id).Scan(&tombstone))
	checkFences()
	rec.Status = string(protocol.StatusIdle)
	ck.True(errors.Is(s.Upsert(ctx, rec), childstore.ErrClosed))
	rec.RefuseIfClosed = false
	ck.Eq(fmt.Sprintf("childstoredb: child write fenced for %s", id), fmt.Sprint(s.Upsert(ctx, rec)))
	var after time.Time
	var status string
	ck.NoError(pool.QueryRow(ctx, `SELECT closed_at, status FROM conversations.child WHERE child_id=$1`, id).Scan(&after, &status))
	ck.True(after.Equal(tombstone))
	ck.Eq(string(protocol.StatusExited), status)
}

func TestDeletePrunesEventLogRows(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := t.Context()
	id := "c_test_" + ulid.Make().String()
	other := "c_test_" + ulid.Make().String()
	for _, child := range []string{id, other} {
		t.Cleanup(func() {
			_, err := pool.Exec(context.Background(), `DELETE FROM conversations.event_log WHERE child_id=$1`, child)
			ck.NoError(err)
			_, err = pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id=$1`, child)
			ck.NoError(err)
		})
		ck.NoError(s.Upsert(ctx, childstore.ChildRecord{
			ChildID: child, Kind: protocol.KindFundi, Status: string(protocol.StatusExited), SpawnedAt: time.Now(),
		}))
		_, err := pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload)
			SELECT $1, n, CASE n WHEN 1 THEN 'turn_end' WHEN 2 THEN 'compaction_boundary'
			WHEN 3 THEN 'child_closed' WHEN 4 THEN 'child_closed' ELSE 'user_message' END, '{}'
			FROM generate_series(0,6) AS n`, child)
		ck.NoError(err)
	}
	ck.NoError(s.Delete(ctx, id))
	ck.NoError(s.Delete(ctx, id))
	closed, err := s.IsClosed(ctx, id)
	ck.NoError(err)
	ck.True(closed)
	for child, want := range map[string][]int32{id: {2, 4, 6}, other: {0, 1, 2, 3, 4, 5, 6}} {
		var got []int32
		ck.NoError(pool.QueryRow(ctx, `SELECT array_agg(ordinal ORDER BY ordinal) FROM conversations.event_log WHERE child_id=$1`, child).Scan(&got))
		ck.EqDeep(want, got)
	}
}

// TestSetContextWarningWritesTheColumn pins the targeted writer: the level is
// stored on a live row and the record read selects it back.
func TestSetContextWarningWritesTheColumn(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_ctxwarn_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
	}), "seed row")

	level := 0.6
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ContextWarning: &level}), "set context warning")
	got := findRecord(t, s, id)
	c.Eq(0.6, got.ContextWarning, "stored context warning")
	c.Eq("0.6", protocol.FormatContextWarning(got.ContextWarning), "the stored level formats as 0.6 after a reload")
	c.Eq(0.6, childstore.SessionFromRecord(got).Snapshot().ContextWarning, "a reloaded snapshot keeps the exact level")
}

// TestSetContextWarningZeroWritesNull pins the clear: level 0 is stored as SQL
// NULL, the adaptive default.
func TestSetContextWarningZeroWritesNull(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_ctxwarn_null_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
	}), "seed row")

	level := 0.6
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ContextWarning: &level}), "set context warning")
	zero := 0.0
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ContextWarning: &zero}), "clear context warning")

	var isNull bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT context_warning IS NULL FROM conversations.child WHERE child_id = $1`, id).Scan(&isNull), "read column")
	c.True(isNull, "a zero level must be stored as SQL NULL")
	c.Eq(0.0, findRecord(t, s, id).ContextWarning, "the record reads zero")
}

// TestSetContextWarningClosedRowIsANoOp pins the late-write guard: a context
// warning write that lands after Close is a no-op.
func TestSetContextWarningClosedRowIsANoOp(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_ctxwarn_closed_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
	}), "seed row")
	level := 0.6
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ContextWarning: &level}), "set context warning")
	c.Require().NoError(s.Delete(ctx, id), "close")

	late := 0.3
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ContextWarning: &late}), "late context warning write")

	var closed bool
	var stored float64
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT closed_at IS NOT NULL, context_warning FROM conversations.child WHERE child_id = $1`, id).
		Scan(&closed, &stored), "read row")
	c.True(closed, "the row is still closed")
	c.Eq(0.6, stored, "a closed row's context warning is not rewritten")
}

// TestStaleFullRowUpsertNeverReplacesAContextWarning is the stale-snapshot
// regression: context_warning is never written by the full-row upsert, so a
// stale snapshot cannot undo the operator's settings update.
func TestStaleFullRowUpsertNeverReplacesAContextWarning(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_ctxwarn_stale_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	stale := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:         string(protocol.StatusIdle),
		SpawnedAt:      time.Now(),
		ContextWarning: 0.9,
	}
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	c.Eq(0.0, findRecord(t, s, id).ContextWarning, "the INSERT must not write context_warning")
	level := 0.6
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ContextWarning: &level}), "operator update")

	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got := findRecord(t, s, id)
	c.Eq(0.6, got.ContextWarning, "the stale snapshot must not undo the context warning update")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}

// TestClaudeToolSelectionRoundTripsThroughTheChildRow pins both claude lists at
// the row: SQL NULL comes back nil (the child keeps what Claude Code loads), an
// empty array comes back non-nil empty (none), and a set list comes back
// intact, through List and through the session/snapshot conversions a close
// uses to persist the row.
func TestClaudeToolSelectionRoundTripsThroughTheChildRow(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	prefix := fmt.Sprintf("c_claudetools%d", time.Now().UnixNano())
	cases := []struct {
		name    string
		servers []string
		tools   []string
	}{
		{"nil", nil, nil},
		{"empty", []string{}, []string{}},
		{"set", []string{"github", "linear/acme"}, []string{"Bash", "Read"}},
	}
	for _, tc := range cases {
		id := prefix + "_" + tc.name
		t.Cleanup(func() { _ = s.Delete(ctx, id) })
		c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
			ChildID: id, Kind: protocol.KindClaude,
			Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
			ClaudeMCPServers: tc.servers, ClaudeTools: tc.tools,
		}), "upsert %s", tc.name)
	}
	for _, tc := range cases {
		got := findRecord(t, s, prefix+"_"+tc.name)
		if tc.servers == nil {
			c.Nil(got.ClaudeMCPServers, "%s claude_mcp_servers = %#v, want nil", tc.name, got.ClaudeMCPServers)
		} else {
			c.False(got.ClaudeMCPServers == nil, "%s claude_mcp_servers = nil, want non-nil", tc.name)
			c.EqDiff(tc.servers, got.ClaudeMCPServers, "%s claude_mcp_servers", tc.name)
		}
		if tc.tools == nil {
			c.Nil(got.ClaudeTools, "%s claude_tools = %#v, want nil", tc.name, got.ClaudeTools)
		} else {
			c.False(got.ClaudeTools == nil, "%s claude_tools = nil, want non-nil", tc.name)
			c.EqDiff(tc.tools, got.ClaudeTools, "%s claude_tools", tc.name)
		}

		back := childstore.RecordFromSnapshot(childstore.SessionFromRecord(got).Snapshot())
		if tc.servers == nil {
			c.Nil(back.ClaudeMCPServers, "%s snapshot round trip claude_mcp_servers = %#v, want nil", tc.name, back.ClaudeMCPServers)
		} else {
			c.EqDiff(tc.servers, back.ClaudeMCPServers, "%s snapshot round trip claude_mcp_servers", tc.name)
		}
		if tc.tools == nil {
			c.Nil(back.ClaudeTools, "%s snapshot round trip claude_tools = %#v, want nil", tc.name, back.ClaudeTools)
		} else {
			c.EqDiff(tc.tools, back.ClaudeTools, "%s snapshot round trip claude_tools", tc.name)
		}
	}
}

// TestStaleFullRowUpsertNeverReplacesClaudeTools is the stale-snapshot
// regression: both claude lists are written by the INSERT of a fresh row and by
// SetChildSettings afterwards, never by the conflict branch of the upsert, so a
// full-row write built before a settings change cannot undo it.
func TestStaleFullRowUpsertNeverReplacesClaudeTools(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_claudetools_stale_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	stale := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindClaude,
		Status:           string(protocol.StatusIdle),
		SpawnedAt:        time.Now(),
		ClaudeMCPServers: []string{"github"},
		ClaudeTools:      []string{"Bash"},
	}
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	got := findRecord(t, s, id)
	c.EqDiff([]string{"github"}, got.ClaudeMCPServers, "the INSERT writes claude_mcp_servers")
	c.EqDiff([]string{"Bash"}, got.ClaudeTools, "the INSERT writes claude_tools")

	servers := []string{}
	tools := []string{"Read"}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ClaudeMCPServers: &servers, ClaudeTools: &tools,
	}), "operator update")

	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got = findRecord(t, s, id)
	c.True(got.ClaudeMCPServers != nil && len(got.ClaudeMCPServers) == 0,
		"the stale snapshot must not undo the server update: %#v", got.ClaudeMCPServers)
	c.EqDiff([]string{"Read"}, got.ClaudeTools, "the stale snapshot must not undo the tool update")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}

// TestSetChildSettingsWritesANilClaudeListAsNull pins the nil half of the
// pointer write: a pointer to a nil list stores SQL NULL, not an empty array,
// and reads back nil.
func TestSetChildSettingsWritesANilClaudeListAsNull(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := "c_claudetools_null_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindClaude,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		ClaudeMCPServers: []string{"github"}, ClaudeTools: []string{"Bash"},
	}), "seed row")

	var nilServers, nilTools []string
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ClaudeMCPServers: &nilServers, ClaudeTools: &nilTools,
	}), "nil write")

	var serversNull, toolsNull bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT claude_mcp_servers IS NULL, claude_tools IS NULL FROM conversations.child WHERE child_id = $1`, id).
		Scan(&serversNull, &toolsNull), "read raw columns")
	c.True(serversNull, "a nil claude_mcp_servers write must store SQL NULL")
	c.True(toolsNull, "a nil claude_tools write must store SQL NULL")
	got := findRecord(t, s, id)
	c.Nil(got.ClaudeMCPServers, "a nil write must read back nil, not an empty list: %#v", got.ClaudeMCPServers)
	c.Nil(got.ClaudeTools, "a nil write must read back nil, not an empty list: %#v", got.ClaudeTools)
}

// TestToolSelectionRoundTripsThroughTheChildRow pins the three operator
// selections at the row: SQL NULL comes back nil (never edited, the spawn's own
// choice applies), an empty array comes back non-nil empty (none), and a set
// list comes back intact, through List and through the session/snapshot
// conversions a close uses to persist the row.
func TestToolSelectionRoundTripsThroughTheChildRow(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	prefix := fmt.Sprintf("c_toolsel%d", time.Now().UnixNano())
	cases := []struct {
		name string
		set  []string
	}{
		{"nil", nil},
		{"empty", []string{}},
		{"set", []string{"bash", "all"}},
	}
	for _, tc := range cases {
		id := prefix + "_" + tc.name
		t.Cleanup(func() { _ = s.Delete(ctx, id) })
		c.Require().NoError(s.Upsert(ctx, childstore.ChildRecord{
			ChildID: id, Kind: protocol.KindFundi,
			Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
			ToolSet: tc.set, SkillSet: tc.set, MCPServerSet: tc.set,
		}), "upsert %s", tc.name)
	}
	for _, tc := range cases {
		got := findRecord(t, s, prefix+"_"+tc.name)
		back := childstore.RecordFromSnapshot(childstore.SessionFromRecord(got).Snapshot())
		for _, field := range []struct {
			label string
			row   []string
			again []string
		}{
			{"tool_set", got.ToolSet, back.ToolSet},
			{"skill_set", got.SkillSet, back.SkillSet},
			{"mcp_server_set", got.MCPServerSet, back.MCPServerSet},
		} {
			if tc.set == nil {
				c.Nil(field.row, "%s %s = %#v, want nil", tc.name, field.label, field.row)
				c.Nil(field.again, "%s snapshot round trip %s = %#v, want nil", tc.name, field.label, field.again)
				continue
			}
			c.False(field.row == nil, "%s %s = nil, want non-nil", tc.name, field.label)
			c.EqDiff(tc.set, field.row, "%s %s", tc.name, field.label)
			c.False(field.again == nil, "%s snapshot round trip %s = nil, want non-nil", tc.name, field.label)
			c.EqDiff(tc.set, field.again, "%s snapshot round trip %s", tc.name, field.label)
		}
	}
}

// TestStaleFullRowUpsertNeverReplacesAToolSelection is the stale-snapshot
// regression: the operator's tool, skill and MCP server selections are written
// by the INSERT of a fresh row and by SetChildSettings afterwards, never by the
// conflict branch of the upsert, so a full-row write built before an operator's
// edit cannot undo it.
func TestStaleFullRowUpsertNeverReplacesAToolSelection(t *testing.T) {
	c := assert.NewCollecting(t)
	s := New(testPool(t))
	ctx := context.Background()

	id := "c_toolsel_stale_" + fmt.Sprintf("%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = s.Delete(ctx, id) })
	stale := childstore.ChildRecord{
		ChildID: id, Kind: protocol.KindFundi,
		Status:       string(protocol.StatusIdle),
		SpawnedAt:    time.Now(),
		ToolSet:      []string{"bash"},
		SkillSet:     []string{"all"},
		MCPServerSet: []string{"github"},
	}
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	got := findRecord(t, s, id)
	c.EqDiff([]string{"bash"}, got.ToolSet, "the INSERT writes tool_set")
	c.EqDiff([]string{"all"}, got.SkillSet, "the INSERT writes skill_set")
	c.EqDiff([]string{"github"}, got.MCPServerSet, "the INSERT writes mcp_server_set")

	tools := []string{"read"}
	skills := []string{}
	servers := []string{"linear/get_issue"}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{
		ToolSet: &tools, SkillSet: &skills, MCPServerSet: &servers,
	}), "operator edit")

	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got = findRecord(t, s, id)
	c.EqDiff([]string{"read"}, got.ToolSet, "the stale snapshot must not undo the tool edit")
	c.True(got.SkillSet != nil && len(got.SkillSet) == 0,
		"the stale snapshot must not undo the skill edit: %#v", got.SkillSet)
	c.EqDiff([]string{"linear/get_issue"}, got.MCPServerSet, "the stale snapshot must not undo the MCP server edit")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}
