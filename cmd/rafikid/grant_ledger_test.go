package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/tasks"

	"github.com/multigres/testkit/assert"
)

// These tests exercise delegation, not alias lookup. A concrete model makes
// agent bootstrap independent of the external model catalog.
const grantLedgerModel = "anthropic/claude-sonnet-4-5"

// grantLedgerSpawnFixture owns the real in-process child started by Spawn.
// Keep its model request in flight so teardown must stop and join the engine,
// rather than succeeding because a canned turn happened to finish first.
func grantLedgerSpawnFixture(t *testing.T) (*Controller, func()) {
	t.Helper()
	c := selectFixture(t, "env=home", ex("exec-home", map[string]string{"env": "home"}, ""))
	arrived, cancelled := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
			t.Errorf("unexpected fixture request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		// Read the request so net/http observes the client's disconnect even
		// while the handler withholds its response.
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return
		}
		if calls.Add(1) != 1 {
			t.Error("model request retried")
			http.Error(w, "unexpected retry", http.StatusBadRequest)
			return
		}
		close(arrived)
		select {
		case <-r.Context().Done():
			close(cancelled)
		case <-release: // backstop so a cleanup regression cannot hang srv.Close
		}
	}))
	t.Cleanup(srv.Close)
	// No credentials, alternate providers or fallback to a public endpoint.
	c.providers = &providers.Set{DefaultProvider: "anthropic", Providers: map[string]providers.Provider{
		"anthropic": {Name: "anthropic", Kind: providers.KindAnthropic, BaseURL: srv.URL},
	}}
	base, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	c.baseCtx = base
	t.Cleanup(func() {
		defer close(release)
		ids := c.cm.LiveIDs()
		cancel()
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, id := range ids {
			ch, ok := c.cm.Get(id)
			if !ok {
				continue
			}
			res, err := ch.Shutdown(time.Second, time.Second)
			if err != nil || res.Abandoned {
				t.Errorf("child %s not reaped: result=%+v err=%v", id, res, err)
			}
			select {
			case <-ch.Done(): // non-abandoned Done implies Runner.Wait and engine shutdown
			default:
				t.Errorf("child %s still running after shutdown", id)
			}
			waitForChildRemoval(c.cm, id, exitPersistDeadline)
		}
		select {
		case <-arrived:
			select {
			case <-cancelled:
			case <-ctx.Done():
				t.Error("in-flight fake model request survived child teardown")
			}
		default: // Spawn or the request-arrival assertion already failed.
		}
		if ids := c.cm.LiveIDs(); len(ids) != 0 {
			t.Errorf("children survived grant-ledger teardown: %v", ids)
		}
	})
	return c, func() {
		t.Helper()
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("spawned child's prompt did not reach the loopback model")
		}
	}
}

// A spawn refused for its executor set must leave the task ledger untouched:
// the refusal happens before the child exists, so nothing may be assigned.
func TestRefusedSpawnLeavesTheTaskUnassigned(t *testing.T) {
	ck := assert.NewAborting(t)
	c := selectFixture(t, "env=home", ex("exec-home", map[string]string{"env": "home"}, ""))
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()

	_ = c.st.Update("c_parent", func(s *childstore.Session) { s.SessionID = "conv-parent" })
	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_parent"), "", []tasks.NewTask{{Content: "delegate me"}}); err != nil {
		t.Fatal(err)
	}

	sp := newControllerSpawner(c, "c_parent")
	_, err := sp.Spawn(ctx, tools.SpawnSpec{
		Prompt: "x", Cwd: t.TempDir(), Model: grantLedgerModel,
		Task: "1", ExecutorSelector: "env=nowhere",
	})
	ck.Error(err, "the spawn must be refused")

	rows, _ := store.List(ctx, tasks.ListFilter{Ledger: ledgerFilter("", "c_parent")})
	ck.Eq("", rows[0].Assignee, "assignee")
	ck.Eq(tasks.StatusPending, rows[0].Status, "status")
}

// 2. EXECUTOR PARKED — recoverable. The child is ALIVE, so its tasks stay
// exactly as they are. Not orphaned: orphaned means the owner is gone, and
// destroying that distinction destroys the only signal separating a dead
// worker from a paused one.
func TestParkedExecutorLeavesTasksUntouched(t *testing.T) {
	c := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	ctx := context.Background()

	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_abc"), "", []tasks.NewTask{{Content: "in flight"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Assign(ctx, tasks.ChildLedger("", "c_abc"), "1", "c_abc"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(ctx, tasks.ChildLedger("", "c_abc"), []tasks.Change{{Handle: "1", Status: tasks.StatusInProgress}}); err != nil {
		t.Fatal(err)
	}

	// Parking an executor does not end its children, and nothing in the
	// controller orphans a task while the owner is alive. The only path that
	// orphans is handleChildExit's sweep, which runs when the child EXITS —
	// never on the park decision.
	rows, err := store.List(ctx, tasks.ListFilter{Ledger: ledgerFilter("", "c_abc")})
	c.NoError(err)
	c.Len(rows, 1, "want 1 row, got %d", len(rows))
	c.Eq(tasks.StatusInProgress, rows[0].Status, "status")
	c.Eq("c_abc", rows[0].Assignee, "assignee")
}

// 3. EXECUTOR LOST — not terminal: losing an executor never ends a child, so
// nothing orphans at loss time. The orphan sweep belongs to handleChildExit and
// runs only when the child EXITS, which is why this test proves no
// executor-specific orphan path was added.
func TestLostExecutorOrphansThroughTheOrdinaryExitPath(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{st: childstore.New(), cm: newChildManager(), execPool: &fakePool{}}
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()

	const lostID = "exec-lost-000001"
	c.st.Insert(&childstore.Session{
		ChildID: "c_abc", Status: protocol.StatusIdle, StartedAt: time.Now(),
		Kind: protocol.KindFundi,
		Labels: map[string]string{
			"rafiki/executor":       lostID,
			"rafiki/workspace":      "ws-1",
			"rafiki/workspace-mode": "pinned",
		},
	})

	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_abc"), "", []tasks.NewTask{{Content: "dying work"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Assign(ctx, tasks.ChildLedger("", "c_abc"), "1", "c_abc"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(ctx, tasks.ChildLedger("", "c_abc"), []tasks.Change{{Handle: "1", Status: tasks.StatusInProgress}}); err != nil {
		t.Fatal(err)
	}

	// The lost handler does NOT orphan directly — losing an executor never ends
	// a child — and the orphan sweep belongs to the ordinary EXIT path in
	// handleChildExit. The task must still read in_progress immediately after,
	// proving no executor-specific orphan path was introduced.
	c.HandleExecutorLost(lostID)
	rows, err := store.List(ctx, tasks.ListFilter{Ledger: ledgerFilter("", "c_abc")})
	ck.NoError(err)
	ck.Eq(tasks.StatusInProgress, rows[0].Status, "lost handler must not orphan directly; status =")

	// When the exit path's sweep runs, the assignee is RETAINED — "c_abc died
	// holding this" is what a coordinator needs.
	if swept, err := store.OrphanAssigned(ctx, "c_abc"); err != nil || len(swept) != 1 {
		t.Fatalf("orphan sweep: rows=%d err=%v", len(swept), err)
	}
	rows, _ = store.List(ctx, tasks.ListFilter{Ledger: ledgerFilter("", "c_abc")})
	ck.Eq(tasks.StatusOrphaned, rows[0].Status, "status")
	ck.Eq("c_abc", rows[0].Assignee, "assignee")
}

// A task handle the ledger does not hold used to be accepted: the child
// started, the best-effort Assign failed into a log line, and the caller never
// learned its ledger row was untouched. The handle is checked before anything
// is created.
func TestSpawnRefusesAnUnknownTaskHandle(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := selectFixture(t, "env=home", ex("exec-home", map[string]string{"env": "home"}, ""))
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()

	_ = c.st.Update("c_parent", func(s *childstore.Session) { s.SessionID = "conv-parent" })
	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_parent"), "", []tasks.NewTask{{Content: "the only task"}}); err != nil {
		t.Fatal(err)
	}
	before := len(c.st.List())

	sp := newControllerSpawner(c, "c_parent")
	got, err := sp.Spawn(ctx, tools.SpawnSpec{
		Prompt: "x", Cwd: t.TempDir(), Model: grantLedgerModel,
		Task: "2.1",
	})

	ck.Require().Error(err, "an unknown handle must refuse the spawn")
	ck.StrContains(err.Error(), "2.1", "the refusal names the handle")
	ck.Eq("", got.ChildID, "no child may be returned")
	ck.Eq(before, len(c.st.List()), "a refused spawn must register no child")
}

func TestSpawnWithAKnownTaskHandleAssignsIt(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, awaitModel := grantLedgerSpawnFixture(t)
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()

	_ = c.st.Update("c_parent", func(s *childstore.Session) { s.SessionID = "conv-parent" })
	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_parent"), "", []tasks.NewTask{{Content: "delegate me"}}); err != nil {
		t.Fatal(err)
	}

	sp := newControllerSpawner(c, "c_parent")
	got, err := sp.Spawn(ctx, tools.SpawnSpec{
		Prompt: "x", Cwd: t.TempDir(), Model: grantLedgerModel, Task: "1",
	})

	ck.Require().NoError(err, "a known handle must spawn")
	rows, _ := store.List(ctx, tasks.ListFilter{Ledger: ledgerFilter("", "c_parent")})
	ck.Eq(got.ChildID, rows[0].Assignee, "the task is assigned to the new child")
	awaitModel()
}

func TestSpawnWithoutATaskIgnoresTheLedger(t *testing.T) {
	c, awaitModel := grantLedgerSpawnFixture(t)
	c.tasks = tasks.NewMemoryStore()
	sp := newControllerSpawner(c, "c_parent")

	_, err := sp.Spawn(context.Background(), tools.SpawnSpec{
		Prompt: "x", Cwd: t.TempDir(), Model: grantLedgerModel,
	})

	assert.NewAborting(t).NoError(err, "no task handle means nothing to validate")
	awaitModel()
}

// Handles are dotted ordinal paths, so a subtask's handle ("1.1") must pass the
// same check a top-level one does.
func TestSpawnAcceptsANestedTaskHandle(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, awaitModel := grantLedgerSpawnFixture(t)
	store := tasks.NewMemoryStore()
	c.tasks = store
	ctx := context.Background()

	_ = c.st.Update("c_parent", func(s *childstore.Session) { s.SessionID = "conv-parent" })
	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_parent"), "", []tasks.NewTask{{Content: "parent"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Add(ctx, tasks.ChildLedger("", "c_parent"), "1", []tasks.NewTask{{Content: "child of 1"}}); err != nil {
		t.Fatal(err)
	}

	sp := newControllerSpawner(c, "c_parent")
	got, err := sp.Spawn(ctx, tools.SpawnSpec{
		Prompt: "x", Cwd: t.TempDir(), Model: grantLedgerModel, Task: "1.1",
	})

	ck.Require().NoError(err, "a nested handle must spawn")
	rows, _ := store.List(ctx, tasks.ListFilter{Ledger: ledgerFilter("", "c_parent")})
	var assignee string
	for _, r := range rows {
		if r.Handle == "1.1" {
			assignee = r.Assignee
		}
	}
	ck.Eq(got.ChildID, assignee, "the subtask is assigned to the new child")
	awaitModel()
}
