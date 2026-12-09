// SPDX-License-Identifier: Apache-2.0

package eventlogdb_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/store"
)

type retentionFixture struct {
	t    *testing.T
	pool *pgxpool.Pool
	log  *eventlogdb.Store
	now  time.Time
}

// Sweep is global. Isolate fixtures so runs neither purge other tests' logs
// nor include unrelated deletions in the returned batch count.
func newRetentionFixture(t *testing.T) retentionFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	admin, err := pgxpool.New(t.Context(), dsn)
	ck.NoError(err)
	t.Cleanup(admin.Close)
	name := "rafiki_event_retention_" + ulid.Make().String()
	_, err = admin.Exec(t.Context(), `CREATE DATABASE "`+name+`"`)
	ck.NoError(err)
	t.Cleanup(func() {
		_, err := admin.Exec(context.Background(), `DROP DATABASE "`+name+`" WITH (FORCE)`)
		ck.NoError(err)
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	ck.NoError(err)
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	ck.NoError(err)
	t.Cleanup(pool.Close)
	ck.NoError(store.Migrate(t.Context(), pool))
	return retentionFixture{t, pool, eventlogdb.New(pool), time.Now()}
}

func (f retentionFixture) seed(state string, at time.Time, n, turn, boundary int) string {
	f.t.Helper()
	ck := assert.NewAborting(f.t)
	id := "c_test_" + ulid.Make().String()
	if state != "orphan" {
		_, err := f.pool.Exec(f.t.Context(), `INSERT INTO conversations.child (child_id, kind, status, spawned_at, closed_at)
			VALUES ($1, 'fundi', 'exited', $2, CASE WHEN $3 THEN $2::timestamptz ELSE NULL END)`, id, at, state == "closed")
		ck.NoError(err)
	}
	_, err := f.pool.Exec(f.t.Context(), `INSERT INTO conversations.event_log (child_id, ordinal, type, payload, created_at)
		SELECT $1, n, CASE n WHEN $4 THEN 'turn_end' WHEN $5 THEN 'compaction_boundary' ELSE 'user_message' END, '{}', $2
		FROM generate_series(0,$3::integer-1) AS n`, id, at, n, turn, boundary)
	ck.NoError(err)
	return id
}

func (f retentionFixture) sweep(batch int) int64 {
	f.t.Helper()
	n, err := f.log.Sweep(f.t.Context(), f.now.Add(-time.Hour), batch)
	assert.NewAborting(f.t).NoError(err)
	return n
}

func (f retentionFixture) checkOrdinals(id string, after int32, want ...int32) {
	f.t.Helper()
	ck := assert.NewAborting(f.t)
	rows, err := f.log.Read(f.t.Context(), id, after, 100)
	ck.NoError(err)
	var got []int32
	for _, r := range rows {
		got = append(got, r.Ordinal)
	}
	ck.EqDeep(want, got)
}

func TestSweepKeepsLatestAndTurnEnd(t *testing.T) {
	f := newRetentionFixture(t)
	id := f.seed("open", f.now.Add(-2*time.Hour), 10, 4, -1)
	f.sweep(20)
	f.checkOrdinals(id, -1, 4, 9)
}

func TestSweepKeepsRecentRows(t *testing.T) {
	f := newRetentionFixture(t)
	id := f.seed("open", f.now, 3, -1, -1)
	f.sweep(20)
	f.checkOrdinals(id, -1, 0, 1, 2)
}

func TestSweepAppendContinuesOrdinals(t *testing.T) {
	f := newRetentionFixture(t)
	id := f.seed("open", f.now.Add(-2*time.Hour), 10, -1, -1)
	f.sweep(20)
	f.checkOrdinals(id, -1, 9)
	ck := assert.NewAborting(t)
	n, err := f.log.Append(t.Context(), id, statusEvent(id, "idle"))
	ck.NoError(err)
	ck.Eq(int32(10), n)
}

func TestSweepDeletesClosedAndOrphaned(t *testing.T) {
	f := newRetentionFixture(t)
	closed := f.seed("closed", f.now, 7, 1, 2)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.event_log SET type='child_closed' WHERE child_id=$1 AND ordinal IN (3,5)`, closed)
	assert.NewAborting(t).NoError(err)
	oldOrphan := f.seed("orphan", f.now.Add(-2*time.Hour), 3, -1, -1)
	recentOrphan := f.seed("orphan", f.now, 3, -1, -1)
	f.sweep(20)
	f.checkOrdinals(closed, -1, 2, 5, 6)
	f.checkOrdinals(oldOrphan, -1)
	f.checkOrdinals(recentOrphan, -1, 0, 1, 2)
}

func TestSweepZeroCutoffKeepsLiveRows(t *testing.T) {
	f := newRetentionFixture(t)
	old := f.now.Add(-25 * time.Hour)
	live := f.seed("open", old, 3, -1, -1)
	closed := f.seed("closed", f.now, 3, -1, -1)
	oldOrphan := f.seed("orphan", old, 3, -1, -1)
	recentOrphan := f.seed("orphan", f.now.Add(-23*time.Hour), 3, -1, -1)
	_, err := f.log.Sweep(t.Context(), time.Time{}, 20)
	assert.NewAborting(t).NoError(err)
	f.checkOrdinals(live, -1, 0, 1, 2)
	f.checkOrdinals(closed, -1, 2)
	f.checkOrdinals(oldOrphan, -1)
	f.checkOrdinals(recentOrphan, -1, 0, 1, 2)
}

func TestSweepBatches(t *testing.T) {
	f := newRetentionFixture(t)
	id := f.seed("open", f.now.Add(-2*time.Hour), 8, -1, -1)
	assert.NewAborting(t).Eq(int64(7), f.sweep(2))
	f.checkOrdinals(id, -1, 7)
}

func TestReadAfterSweepStartsAtOldestKept(t *testing.T) {
	f := newRetentionFixture(t)
	id := f.seed("open", f.now.Add(-2*time.Hour), 10, 4, 6)
	f.sweep(20)
	f.checkOrdinals(id, 0, 6, 9)
}

func TestSweepMixedAgeAndNoDeletePages(t *testing.T) {
	f := newRetentionFixture(t)
	id := f.seed("open", f.now, 9, 2, -1)
	ck := assert.NewAborting(t)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.event_log SET created_at=$2
		WHERE child_id=$1 AND ordinal IN (2,3,5,8)`, id, f.now.Add(-2*time.Hour))
	ck.NoError(err)
	// The first page has no deletes and the last page contains the old head.
	ck.Eq(int64(2), f.sweep(2))
	f.checkOrdinals(id, -1, 0, 1, 2, 4, 6, 7, 8)
	ck.Eq(int64(0), f.sweep(2))
}

func TestClosePrunesOnePageAndZeroCutoffSweepFinishes(t *testing.T) {
	f := newRetentionFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const batch = eventlogdb.ClosePruneBatch
	const n = 2*batch + 10
	id := f.seed("open", f.now, n, 1, n-4)
	_, err := f.pool.Exec(ctx, `UPDATE conversations.event_log SET type='child_closed'
		WHERE child_id=$1 AND ordinal IN (2,$2)`, id, n-2)
	ck.NoError(err)
	store := childstoredb.New(f.pool)
	ck.NoError(store.Delete(ctx, id))
	closed, err := store.IsClosed(ctx, id)
	ck.NoError(err)
	ck.True(closed)
	// The first page keeps its own three anchors. The global anchors are
	// beyond the page, and every row beyond the page must be untouched.
	closeSurvivors := func() []int32 {
		t.Helper()
		rows, err := f.log.Read(ctx, id, -1, n)
		ck.NoError(err)
		got := make([]int32, 0, len(rows))
		for _, row := range rows {
			got = append(got, row.Ordinal)
		}
		return got
	}
	want := []int32{1, 2, batch - 1}
	for ordinal := int32(batch); ordinal < n; ordinal++ {
		want = append(want, ordinal)
	}
	ck.EqDeep(want, closeSurvivors())
	ck.NoError(store.Delete(ctx, id))
	ck.EqDeep(want, closeSurvivors())
	deleted, err := f.log.Sweep(ctx, time.Time{}, 101)
	ck.NoError(err)
	ck.Eq(int64(len(want)-3), deleted)
	f.checkOrdinals(id, -1, n-4, n-2, n-1)
	deleted, err = f.log.Sweep(ctx, time.Time{}, 101)
	ck.NoError(err)
	ck.Eq(int64(0), deleted)
	f.checkOrdinals(id, -1, n-4, n-2, n-1)
}

func TestCloseKeepsGlobalWitnessInsideFirstPage(t *testing.T) {
	f := newRetentionFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const batch = eventlogdb.ClosePruneBatch
	const n = batch + 500
	id := f.seed("open", f.now, n, 5, -1)
	ck.NoError(childstoredb.New(f.pool).Delete(ctx, id))
	// The only fork-fit witness is inside the pruned page. The page head
	// survives close too, but only the witness and global head survive sweep.
	var inPage []int32
	ck.NoError(f.pool.QueryRow(ctx, `SELECT array_agg(ordinal ORDER BY ordinal)
		FROM conversations.event_log WHERE child_id=$1 AND ordinal < $2`, id, batch).Scan(&inPage))
	ck.EqDeep([]int32{5, batch - 1}, inPage)
	deleted, err := f.log.Sweep(ctx, time.Time{}, 101)
	ck.NoError(err)
	ck.Eq(int64(n-batch), deleted)
	f.checkOrdinals(id, -1, 5, n-1)
}

func TestSweepWholeBacklog(t *testing.T) {
	if testing.Short() {
		t.Skip("2M-row sweep fixture")
	}
	f := newRetentionFixture(t)
	ck := assert.NewAborting(t)
	// Enough pages to expose repeated full scans, with recent closed rows,
	// old live rows, full script logs, duplicate close events and an orphan.
	const perChild = 10000
	const children = 200
	prefix := "c_test_" + ulid.Make().String()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, closed_at)
		SELECT $1||lpad(i::text,3,'0'), CASE WHEN i % 10 = 0 THEN 'script' ELSE 'fundi' END, 'exited', $2::timestamptz,
		       CASE WHEN i % 2 = 0 THEN $2::timestamptz ELSE NULL END
		FROM generate_series(1,$3::integer-1) i`, prefix, f.now, children)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload, created_at)
		SELECT $1||lpad(i::text,3,'0'), n,
		       CASE WHEN n % 50 = 0 THEN 'turn_end' WHEN n % 50 = 1 THEN 'child_closed' ELSE 'user_message' END, '{}',
		       CASE WHEN i % 2 = 0 AND i <> $4 THEN $2::timestamptz ELSE $2::timestamptz - interval '2 hours' END
		FROM generate_series(1,$4::integer) i CROSS JOIN generate_series(0,$3::integer-1) n`, prefix, f.now, perChild, children)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `ANALYZE conversations.event_log`)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `ANALYZE conversations.child`)
	ck.NoError(err)
	const batch = 10000
	rows, err := f.pool.Query(ctx, "EXPLAIN (COSTS OFF) "+eventlogdb.SweepSQLForTest, prefix+"100", int32(23), f.now, batch, f.now.Add(-time.Hour), true, int32(perChild-1))
	ck.NoError(err)
	var plan []string
	for rows.Next() {
		var line string
		ck.NoError(rows.Scan(&line))
		plan = append(plan, line)
	}
	ck.NoError(rows.Err())
	text := strings.Join(plan, "\n")
	t.Logf("sweep page plan:\n%s", text)
	ck.StrContains(text, "Tid Scan on event_log")
	ck.StrContains(text, "Index Scan using event_log_pkey")
	ck.StrContains(text, "Scan Backward using event_log_pkey")
	ck.StrContains(text, "Scan Backward using event_log_retention_witness_idx")
	ck.StrContains(text, "Scan Backward using event_log_retention_close_idx")
	start := time.Now()
	deleted, err := f.log.Sweep(ctx, f.now.Add(-time.Hour), batch)
	ck.NoError(err)
	const scripts = (children - 1) / 10
	ck.Eq(int64(perChild*(children-scripts)-3*(children-1-scripts)), deleted)
	f.checkOrdinals(prefix+"002", -1, 9950, 9951, 9999)
	f.checkOrdinals(prefix+"199", -1, 9950, 9951, 9999)
	var scriptRows int
	ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.event_log WHERE child_id=$1`, prefix+"100").Scan(&scriptRows))
	ck.Eq(perChild, scriptRows)
	f.checkOrdinals(prefix+"200", -1)
	t.Logf("whole sweep: examined %d rows, deleted %d in %s", perChild*children, deleted, time.Since(start))
}

func TestSweepDoesNotChaseNewAppends(t *testing.T) {
	f := newRetentionFixture(t)
	ck := assert.NewAborting(t)
	id := f.seed("closed", f.now, 3, -1, -1)
	// Each delete appends a fresh row for the same closed child. If the sweep
	// chases those appends it will delete a former head and replace it forever.
	_, err := f.pool.Exec(t.Context(), `CREATE FUNCTION append_after_delete() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		 INSERT INTO conversations.event_log(child_id, ordinal, type, payload)
		 SELECT OLD.child_id, max(ordinal)+1, 'user_message', '{}'
		   FROM conversations.event_log WHERE child_id=OLD.child_id;
		 RETURN OLD;
		END; $$;
		CREATE TRIGGER append_after_delete AFTER DELETE ON conversations.event_log
		FOR EACH ROW EXECUTE FUNCTION append_after_delete()`)
	ck.NoError(err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	n, err := f.log.Sweep(ctx, f.now.Add(-time.Hour), 1)
	ck.NoError(err)
	ck.Eq(int64(3), n)
	f.checkOrdinals(id, -1, 3, 4, 5)
}

func TestSweepResumesAfterDeadlineAndWraps(t *testing.T) {
	f := newRetentionFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	prefix := "c_test_" + ulid.Make().String()
	low, script, live, late := prefix+"0", prefix+"1", prefix+"2", prefix+"3"
	old := f.now.Add(-48 * time.Hour)
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at)
  VALUES ($1,'script','exited',$4), ($2,'fundi','exited',$4), ($3,'fundi','exited',$4)`, script, live, late, old)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET closed_at = $2 WHERE child_id IN ($1, $3)`, script, old, late)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload, created_at)
  SELECT child_id, n, CASE WHEN n=1 THEN 'turn_end' WHEN n=2 THEN 'child_closed' ELSE 'agent_status' END, '{}', $2
  FROM unnest($1::text[]) child_id CROSS JOIN generate_series(0,5) n`, []string{script, live, late}, old)
	ck.NoError(err)

	// Force the next deletable page to exceed the run budget, only after the
	// retained leading pages commit their progress. The in-progress page and its
	// deletion cannot commit while the event row is locked.
	tx, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SELECT ordinal FROM conversations.event_log WHERE child_id=$1 AND ordinal=0 FOR UPDATE`, late)
	ck.NoError(err)
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	n, err := f.log.Sweep(sctx, time.Time{}, 2)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a deadline: %v", err)
	}
	ck.Eq(int64(0), n)
	var generation int64
	var last string
	var ordinal int32
	ck.NoError(f.pool.QueryRow(ctx, `SELECT generation, last_child_id, last_ordinal FROM conversations.event_retention_cursor WHERE started_at IS NOT NULL`).Scan(&generation, &last, &ordinal))
	ck.Eq(live, last)
	ck.Eq(int32(5), ordinal)
	f.checkOrdinals(late, -1, 0, 1, 2, 3, 4, 5)
	// A different connection appends while the blocked deletion transaction
	// still holds its event lock, and both sides append past the original pass.
	added, err := f.log.Append(ctx, late, statusEvent(late, "idle"))
	ck.NoError(err)
	ck.Eq(int32(6), added)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.event_log (child_id, ordinal, type, payload, created_at)
  VALUES ($1,0,'agent_status','{}',$2)`, low, old)
	ck.NoError(err)
	ck.NoError(tx.Rollback(ctx))

	// Reconnect with a fresh pool and Store, as on process restart.
	restartedPool, err := pgxpool.NewWithConfig(ctx, f.pool.Config())
	ck.NoError(err)
	t.Cleanup(restartedPool.Close)
	restarted := eventlogdb.New(restartedPool)
	n, err = restarted.Sweep(ctx, time.Time{}, 2)
	ck.NoError(err)
	ck.Eq(int64(4), n)
	f.checkOrdinals(late, -1, 1, 2, 6)
	f.checkOrdinals(low, -1, 0)
	var finished bool
	var actualGeneration int64
	ck.NoError(f.pool.QueryRow(ctx, `SELECT generation, started_at IS NULL FROM conversations.event_retention_cursor`).Scan(&actualGeneration, &finished))
	ck.True(finished)
	ck.Eq(generation, actualGeneration)
	n, err = restarted.Sweep(ctx, time.Time{}, 2)
	ck.NoError(err)
	ck.Eq(int64(1), n)
	f.checkOrdinals(low, -1)
	f.checkOrdinals(script, -1, 0, 1, 2, 3, 4, 5)
	f.checkOrdinals(live, -1, 0, 1, 2, 3, 4, 5)
	f.checkOrdinals(late, -1, 1, 2, 6)
	added, err = restarted.Append(ctx, late, statusEvent(late, "idle"))
	ck.NoError(err)
	ck.Eq(int32(7), added)
}

func TestSweepPagesPostFenceRowsButDoesNotChaseEarlierChild(t *testing.T) {
	f := newRetentionFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const early, late = "a", "z"
	fence := f.now.Add(-time.Hour).Truncate(time.Microsecond)
	before, after := fence.Add(-time.Minute), fence.Add(time.Minute)
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at, closed_at)
 VALUES ('a','fundi','exited',$1,$1), ('z','fundi','exited',$1,$1)`, before)
	ck.NoError(err)
	insert := func(id string, low, high int32, at time.Time) {
		t.Helper()
		_, err := f.pool.Exec(ctx, `INSERT INTO conversations.event_log(child_id, ordinal, type, payload, created_at)
 SELECT $1, n, CASE n WHEN 1 THEN 'turn_end' WHEN 2 THEN 'child_closed' ELSE 'agent_status' END, '{}', $4
 FROM generate_series($2::integer,$3::integer) n`, id, low, high, at)
		ck.NoError(err)
	}
	insert(early, 0, 0, before)
	insert(late, 0, 3, before)
	// A pass with work behind its fixed time fence but ahead of its cursor.
	_, err = f.pool.Exec(ctx, `UPDATE conversations.event_retention_cursor
 SET generation=1, started_at=$1, end_child_id='z', end_ordinal=3 WHERE singleton`, fence)
	ck.NoError(err)
	insert(early, 1, 7, after)
	page := func(log *eventlogdb.Store, pass *int64, wantChild string, wantTail, wantCeiling int32, wantDeletes int64) {
		t.Helper()
		n, done, err := eventlogdb.SweepPageForTest(log, ctx, time.Time{}, 2, pass)
		ck.NoError(err)
		ck.False(done)
		ck.Eq(wantDeletes, n)
		var child string
		var started time.Time
		var tail, ceiling int32
		ck.NoError(f.pool.QueryRow(ctx, `SELECT started_at, last_child_id, last_ordinal, child_ceiling
 FROM conversations.event_retention_cursor`).Scan(&started, &child, &tail, &ceiling))
		ck.True(started.Equal(fence))
		ck.Eq(wantChild, child)
		ck.Eq(wantTail, tail)
		ck.Eq(wantCeiling, ceiling)
	}
	var first, resumed int64
	page(f.log, &first, early, 1, 7, 1)
	// Every subsequent step gets more newly appended work than it can page.
	// Crash/reconnect before entering the next page; the same fixed ceiling
	// must survive, or even a fast sweeper can be forced to chase this tail.
	restartedPool, err := pgxpool.NewWithConfig(ctx, f.pool.Config())
	ck.NoError(err)
	t.Cleanup(restartedPool.Close)
	restarted := eventlogdb.New(restartedPool)
	for step, tail := range []int32{3, 5, 7} {
		lo := int32(8 + step*3)
		insert(early, lo, lo+2, after)
		page(restarted, &resumed, early, tail, 7, 0)
	}
	ck.Eq(first, resumed)
	insert(early, 17, 19, after)
	page(restarted, &resumed, late, 1, 3, 1)
	insert(early, 20, 22, after)
	page(restarted, &resumed, late, 3, 3, 0)
	n, done, err := eventlogdb.SweepPageForTest(restarted, ctx, time.Time{}, 2, &resumed)
	ck.NoError(err)
	ck.True(done)
	ck.Eq(int64(0), n)
	f.checkOrdinals(early, -1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22)
	f.checkOrdinals(late, -1, 1, 2, 3)

	// A new invocation wraps, with a later time fence. The other invocation
	// still holds the old generation and cannot advance or clear the new one.
	var wrapped int64
	_, done, err = eventlogdb.SweepPageForTest(restarted, ctx, time.Time{}, 2, &wrapped)
	ck.NoError(err)
	ck.False(done)
	ck.Eq(resumed+1, wrapped)
	_, done, err = eventlogdb.SweepPageForTest(f.log, ctx, time.Time{}, 2, &first)
	ck.NoError(err)
	ck.True(done)
	n, err = restarted.Sweep(ctx, time.Time{}, 2)
	ck.NoError(err)
	ck.Eq(int64(19), n)
	f.checkOrdinals(early, -1, 1, 2, 22)
}
