// SPDX-License-Identifier: Apache-2.0

package eventlogdb_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"github.com/oklog/ulid/v2"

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
	closed := f.seed("closed", f.now, 3, -1, -1)
	oldOrphan := f.seed("orphan", f.now.Add(-2*time.Hour), 3, -1, -1)
	recentOrphan := f.seed("orphan", f.now, 3, -1, -1)
	f.sweep(20)
	f.checkOrdinals(closed, -1)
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
	f.checkOrdinals(closed, -1)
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
