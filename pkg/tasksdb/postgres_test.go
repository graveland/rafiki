package tasksdb_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasks/tasktest"
	"go.graveland.dev/rafiki/pkg/tasksdb"

	"github.com/multigres/testkit/assert"
)

func TestTaskPostgresStoreConformance(t *testing.T) {
	pool := testPool(t)

	tasktest.RunConformance(t, func(t *testing.T) (tasks.Store, tasks.Ledger) {
		// Create a fresh conversation row per subtest.
		convID := newTestLedger(t, pool)
		return tasksdb.NewPostgresStore(pool), convID
	}, func(t *testing.T) string {
		a := assert.NewAborting(t)
		key := "task-conformance-" + uuid.NewString()
		var owner string
		a.NoError(pool.QueryRow(t.Context(), `INSERT INTO conversations.users (username, token_sha256) VALUES ($1, $1) RETURNING id::text`, key).Scan(&owner))
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := pool.Exec(ctx, `DELETE FROM conversations.tasks WHERE owner_user_id=$1::uuid`, owner)
			a.NoError(err)
			_, err = pool.Exec(ctx, `DELETE FROM conversations.users WHERE id=$1::uuid`, owner)
			a.NoError(err)
		})
		return owner
	})
}

// testPool connects to RAFIKI_TEST_DSN, skipping the test when it is unset.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	assert.NewAborting(t).NoError(err, "connect")
	t.Cleanup(pool.Close)
	return pool
}

// newTestLedger inserts a fresh conversation row and registers cleanup
// for it and any tasks that get attached to it.
func newTestLedger(t *testing.T, pool *pgxpool.Pool) tasks.Ledger {
	t.Helper()
	l := tasks.ChildLedger("", "c_"+uuid.NewString())
	t.Cleanup(func() {
		// Delete deepest rows first to respect the parent RESTRICT FK.
		for {
			tag, err := pool.Exec(context.Background(), `DELETE FROM conversations.tasks t WHERE t.owner_user_id IS NULL
    AND (t.scope <@ $1::text::ltree OR t.scope = $2::text::ltree) AND NOT EXISTS (SELECT 1 FROM conversations.tasks c WHERE c.parent_id=t.id)`, l.Scope, strings.TrimPrefix(l.Scope, "child."))
			if err != nil {
				t.Error(err)
				break
			}
			if tag.RowsAffected() == 0 {
				break
			}
		}
	})
	return l
}

// The fleet-wide listing path passes no conversation id: a human asking "what is
// every agent doing" has no single conversation to scope to. Before this was
// fixed, loadAll sent "" to a UUID column and every call to the verb failed
// with SQLSTATE 22P02.
func TestTaskPostgresListWithoutScope(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	st := tasksdb.NewPostgresStore(pool)
	ctx := context.Background()

	convA := newTestLedger(t, pool)
	convB := newTestLedger(t, pool)
	if _, err := st.Add(ctx, convA, "", []tasks.NewTask{{Content: "a", ActiveForm: "a-ing"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Add(ctx, convB, "", []tasks.NewTask{{Content: "b", ActiveForm: "b-ing"}}); err != nil {
		t.Fatal(err)
	}

	rows, err := st.List(ctx, tasks.ListFilter{})
	c.NoError(err, "unscoped List failed")
	var sawA, sawB bool
	for _, r := range rows {
		if r.Ledger() == convA {
			sawA = true
		}
		if r.Ledger() == convB {
			sawB = true
		}
	}
	c.False(!sawA || !sawB, "unscoped List must span conversations; sawA=%v sawB=%v", sawA, sawB)

	limited, err := st.List(ctx, tasks.ListFilter{Limit: 1})
	c.NoError(err)
	c.Len(limited, 1, "Limit 1 returned %d rows", len(limited))
}

// Drop must refuse when ANY row in the subtree has a live assignee, and that
// must hold against a CONCURRENT Assign, not just a sequential one. The
// conformance suite structurally cannot express this: memoryStore.Drop holds
// its own mutex across the whole check-and-mutate and is genuinely atomic,
// so the shared suite passes on both stores throughout.
//
// The barrier is a real row lock rather than a sleep, which is what makes the
// outcome deterministic in both directions. An uncommitted UPDATE in tx B
// locks the child row, so BOTH versions of Drop block — the fixed one on its
// `FOR UPDATE`, the unfixed one later on its own UPDATE of the same row. Once
// B commits, READ COMMITTED re-reads the row for whichever statement was
// waiting:
//
//	fixed:   the SELECT ... FOR UPDATE now sees assignee='c_live' -> tasks.ErrAssigned
//	unfixed: the UPDATE re-checks only id and status, both still matching,
//	         and drops a task a live agent is holding.
func TestTaskDropRefusesAgainstAConcurrentAssign(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	st := tasksdb.NewPostgresStore(pool)
	ctx := context.Background()
	conv := newTestLedger(t, pool)

	if _, err := st.Add(ctx, conv, "", []tasks.NewTask{{Content: "parent"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Add(ctx, conv, "1", []tasks.NewTask{{Content: "child"}}); err != nil {
		t.Fatal(err)
	}
	rows, err := st.List(ctx, tasks.ListFilter{Ledger: &conv})
	c.Require().NoError(err)
	var childID string
	for _, r := range rows {
		if r.Handle == "1.1" {
			childID = r.ID
		}
	}
	c.Require().NotEq("", childID, "fixture: no child task; handles = %v", handlesOf(rows))

	// tx B assigns the CHILD and holds the row lock without committing.
	txB, err := pool.Begin(ctx)
	c.Require().NoError(err)
	defer func() { _ = txB.Rollback(ctx) }()
	if _, err := txB.Exec(ctx,
		`UPDATE conversations.tasks SET assignee = 'c_live' WHERE id = $1`, childID,
	); err != nil {
		t.Fatal(err)
	}

	// Drop the PARENT — the child is only reachable through the subtree walk,
	// which is the half a fix that locked "rows with an assignee today" would
	// miss.
	dropCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	dropErr := make(chan error, 1)
	go func() {
		_, err := st.Drop(dropCtx, conv, "1", "no longer needed")
		dropErr <- err
	}()

	select {
	case err := <-dropErr:
		t.Fatalf("Drop returned before the competing assign committed (%v); "+
			"the row lock barrier did not hold, so this run proves nothing", err)
	case <-time.After(500 * time.Millisecond):
		// Blocked on the row lock, as both versions must be.
	}

	c.Require().NoError(txB.Commit(ctx))

	c.Require().ErrorIs(<-dropErr, tasks.ErrAssigned, "Drop returned")

	after, err := st.List(ctx, tasks.ListFilter{Ledger: &conv, IncludeDropped: true})
	c.Require().NoError(err)
	for _, r := range after {
		c.NotEq(tasks.StatusDropped, r.Status, "task %q was dropped despite the refusal; Drop is not atomic", r.Content)
	}
}

// Drop now holds row locks across its whole subtree, which is exactly the
// shape that introduces deadlocks. This hammers the three mutating paths
// against one conversation and fails on SQLSTATE 40P01 specifically — an
// tasks.ErrAssigned or tasks.ErrNotFound from a losing racer is a correct outcome and
// must not be mistaken for one.
func TestTaskConcurrentAddAssignDropDoNotDeadlock(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	st := tasksdb.NewPostgresStore(pool)
	ctx := context.Background()
	conv := newTestLedger(t, pool)

	if _, err := st.Add(ctx, conv, "", []tasks.NewTask{
		{Content: "a"}, {Content: "b"}, {Content: "c"},
	}); err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{"1", "2", "3"} {
		_, err := st.Add(ctx, conv, h, []tasks.NewTask{{Content: "child of " + h}})
		c.NoError(err)
	}

	const rounds = 12
	var wg sync.WaitGroup
	errs := make(chan error, rounds*3)
	start := make(chan struct{})
	for i := range rounds {
		h := []string{"1", "2", "3"}[i%3]
		for _, op := range []func() error{
			func() error { _, err := st.Drop(ctx, conv, h, "racing"); return err },
			func() error { _, err := st.Assign(ctx, conv, h+".1", "c_racer"); return err },
			func() error {
				_, err := st.Add(ctx, conv, h, []tasks.NewTask{{Content: "late"}})
				return err
			},
		} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- op()
			}()
		}
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err == nil {
			continue
		}
		var pgErr *pgconn.PgError
		c.False(errors.As(err, &pgErr) && pgErr.Code == "40P01", "deadlock between Add, Assign and Drop: %v", err)
		// Anything else is a legitimate refusal from a losing racer.
	}
}

func handlesOf(rows []tasks.Task) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.Handle)
	}
	return out
}

// Two agents calling task_add at the same instant in one conversation must
// not both get handle "1". The row lock in Add cannot protect an empty
// partition, so this is enforced by an advisory lock plus a unique
// constraint that treats NULL parent_id as equal.
func TestTaskPostgresConcurrentFirstAddDoesNotDuplicateOrdinal(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	st := tasksdb.NewPostgresStore(pool)
	ctx := context.Background()
	conv := newTestLedger(t, pool)

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = st.Add(ctx, conv, "", []tasks.NewTask{
				{Content: fmt.Sprintf("task %d", i), ActiveForm: "doing"},
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		c.NoError(err, "add %d failed", i)
	}

	rows, err := st.List(ctx, tasks.ListFilter{Ledger: &conv})
	c.NoError(err)
	c.Len(rows, n, "got %d tasks, want", len(rows))
	seen := map[string]bool{}
	for _, r := range rows {
		c.False(seen[r.Handle], "handle %q assigned twice — two tasks share one handle", r.Handle)
		seen[r.Handle] = true
	}
}

// OrphanAssigned returns the rows it changed, one notice's worth per
// conversation, with the same handles List would give them. The conformance
// suite sweeps one conversation at a time; this pins the RETURNING rows'
// grouping across two, and that the sweep's status predicate is what selects
// them rather than the assignee alone.
func TestTaskOrphanAssignedReturnsChangedRowsAcrossLedgers(t *testing.T) {
	c := assert.NewAborting(t)
	pool := testPool(t)
	st := tasksdb.NewPostgresStore(pool)
	ctx := context.Background()

	convA := newTestLedger(t, pool)
	convB := newTestLedger(t, pool)
	// The sweep is global and the test database is shared between runs, so a
	// literal assignee would also match rows an earlier run left behind.
	dead := "c_dead-" + uuid.NewString()

	if _, err := st.Add(ctx, convA, "", []tasks.NewTask{{Content: "a1"}, {Content: "a2"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Add(ctx, convB, "", []tasks.NewTask{{Content: "b1"}}); err != nil {
		t.Fatal(err)
	}
	for _, target := range []struct {
		conv   tasks.Ledger
		handle string
	}{{convA, "1"}, {convA, "2"}, {convB, "1"}} {
		if _, err := st.Assign(ctx, target.conv, target.handle, dead); err != nil {
			t.Fatal(err)
		}
	}
	// A finished task is not unfinished work: it must not come back changed.
	if _, err := st.Update(ctx, convA, []tasks.Change{{Handle: "2", Status: tasks.StatusCompleted}}); err != nil {
		t.Fatal(err)
	}

	rows, err := st.OrphanAssigned(ctx, dead)
	c.Require().NoError(err)
	c.Require().Len(rows, 2, "swept rows")

	byConv := map[tasks.Ledger][]tasks.Task{}
	for _, r := range rows {
		byConv[r.Ledger()] = append(byConv[r.Ledger()], r)
		c.Eq(tasks.StatusOrphaned, r.Status, "row %q", r.Handle)
		c.Eq(dead, r.Assignee, "row %q must retain its assignee", r.Handle)
		c.NotEq("", r.Handle, "returned rows carry the handle List computes")
	}
	c.Len(byConv[convA], 1, "conversation A contributed its one unfinished row")
	c.Len(byConv[convB], 1, "conversation B contributed its one unfinished row")
	c.Eq("1", byConv[convA][0].Handle)
	c.Eq("1", byConv[convB][0].Handle)
}

// Opposite graph edits must serialize even when the target rows differ.
func TestTaskConcurrentBlockerEditsCannotCommitACycle(t *testing.T) {
	a := assert.NewAborting(t)
	pool := testPool(t)
	st := tasksdb.NewPostgresStore(pool)
	l := newTestLedger(t, pool)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := st.Add(ctx, l, "", []tasks.NewTask{{Name: "first"}, {Name: "second"}})
	a.NoError(err)
	for range 8 {
		start := make(chan struct{})
		result := make(chan error, 2)
		for _, edge := range [][2]string{{"first", "second"}, {"second", "first"}} {
			go func() { <-start; _, err := st.SetBlockedBy(ctx, l, edge[0], []string{edge[1]}); result <- err }()
		}
		close(start)
		one, two := <-result, <-result
		if one != nil {
			one, two = two, one
		}
		a.NoError(one, "one edge must commit")
		a.ErrorIs(two, tasks.ErrCycle, "the opposite edge must not commit")
		for _, ref := range []string{"first", "second"} {
			_, err := st.SetBlockedBy(ctx, l, ref, nil)
			a.NoError(err)
		}
	}
}
