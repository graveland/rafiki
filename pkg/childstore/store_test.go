package childstore_test

import (
	"sort"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func newSess(id, name, cwd string) *childstore.Session {
	return &childstore.Session{
		ChildID:   id,
		Name:      name,
		Cwd:       cwd,
		Status:    protocol.StatusIdle,
		StartedAt: time.Now(),
	}
}

func TestStore_InsertAndGet(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "foo", "/x"))

	snap, ok := s.Get("c_1")
	c.True(ok, "missing after insert")
	c.False(snap.Name != "foo" || snap.Cwd != "/x", "got %+v", snap)
}

func TestStore_FindByName_Multiple(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "afk", "/a"))
	s.Insert(newSess("c_2", "afk", "/b"))
	s.Insert(newSess("c_3", "other", "/c"))

	got := s.FindByName("afk")
	c.Len(got, 2, "got %d, want 2", len(got))
	ids := []string{got[0].ChildID, got[1].ChildID}
	sort.Strings(ids)
	c.False(ids[0] != "c_1" || ids[1] != "c_2", "got %v", ids)
}

func TestStore_Rename_UpdatesIndex(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "old", "/x"))

	c.NoError(s.Rename("c_1", "new"))

	c.Empty(s.FindByName("old"), "old name still found")
	if got := s.FindByName("new"); len(got) != 1 || got[0].ChildID != "c_1" {
		t.Fatalf("new name lookup: %v", got)
	}
}

func TestStore_FindByCwd(t *testing.T) {
	s := childstore.New()
	s.Insert(newSess("c_1", "a", "/x"))
	s.Insert(newSess("c_2", "b", "/x"))
	s.Insert(newSess("c_3", "c", "/y"))
	got := s.FindByCwd("/x")
	assert.NewAborting(t).Len(got, 2, "got %d, want 2", len(got))
}

func TestStore_Delete_RemovesFromAllIndexes(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "afk", "/x"))
	s.Delete("c_1")
	_, ok := s.Get("c_1")
	c.False(ok, "still in primary")
	c.Empty(s.FindByName("afk"), "name index leak")
	c.Empty(s.FindByCwd("/x"), "cwd index leak")
	c.Empty(s.FindByStatus(protocol.StatusIdle), "status index leak")
}

func TestStore_VerifyOnRead_FiltersStaleIndex(t *testing.T) {
	c := assert.NewAborting(t)
	// Direct unit test of the verify path: insert under one name,
	// mutate the session's name field through Update, then ensure
	// the old-name lookup returns nothing (verify-on-read filters it).
	s := childstore.New()
	s.Insert(newSess("c_1", "old", "/x"))
	c.NoError(s.Update("c_1", func(sess *childstore.Session) {
		sess.Name = "new"
	})) // bypasses the index update intentionally for this test
	got := s.FindByName("old")
	c.Empty(got, "verify-on-read failed")
}

func TestStore_SetStatus(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "a", "/x"))
	prev, ok := s.SetStatus("c_1", protocol.StatusStreaming)
	c.True(ok, "missing child")
	c.Eq(protocol.StatusIdle, prev, "prev")
	snap, _ := s.Get("c_1")
	c.Eq(protocol.StatusStreaming, snap.Status, "status")
	// Old status should no longer find this child.
	c.Empty(s.FindByStatus(protocol.StatusIdle), "old status index not cleared")
	// New status should find it.
	if got := s.FindByStatus(protocol.StatusStreaming); len(got) != 1 || got[0].ChildID != "c_1" {
		t.Fatalf("new status index missing: %v", got)
	}
}

// StatusExited is terminal for a session instance: a late transition from a
// stop racing the child's own exit must not leave the row non-terminal.
func TestStore_SetStatusUnlessExitedRefusesLeavingExited(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "a", "/x"))

	prev, ok, applied := s.SetStatusUnlessExited("c_1", protocol.StatusStreaming)
	c.True(ok, "row exists")
	c.True(applied, "a live transition applies")
	c.Eq(protocol.StatusIdle, prev, "prev")

	s.MarkExited("c_1", time.Now(), 0, "", nil, nil)
	prev, ok, applied = s.SetStatusUnlessExited("c_1", protocol.StatusShuttingDown)
	c.True(ok, "row exists")
	c.False(applied, "an exited row refuses a transition")
	c.Eq(protocol.StatusExited, prev, "prev stays exited")
	snap, _ := s.Get("c_1")
	c.Eq(protocol.StatusExited, snap.Status, "status stays exited")
	c.Empty(s.FindByStatus(protocol.StatusShuttingDown), "no shutting_down index entry")
	if got := s.FindByStatus(protocol.StatusExited); len(got) != 1 || got[0].ChildID != "c_1" {
		t.Fatalf("exited index missing: %v", got)
	}

	// Setting exited again is an applied no-op; a missing id is not found.
	_, ok, applied = s.SetStatusUnlessExited("c_1", protocol.StatusExited)
	c.True(ok && applied, "exited to exited applies")
	_, ok, applied = s.SetStatusUnlessExited("missing", protocol.StatusIdle)
	c.False(ok || applied, "missing id")
}

// MarkExited and a late competing transition share one lock: whichever runs
// first, the row ends terminal and never shows the stale status.
func TestStore_SetStatusUnlessExitedNeverBeatsMarkExited(t *testing.T) {
	for i := 0; i < 500; i++ {
		s := childstore.New()
		s.Insert(newSess("c_1", "a", "/x"))
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			s.MarkExited("c_1", time.Now(), 0, "", nil, nil)
		}()
		go func() {
			defer wg.Done()
			<-start
			s.SetStatusUnlessExited("c_1", protocol.StatusShuttingDown)
		}()
		close(start)
		wg.Wait()
		snap, _ := s.Get("c_1")
		if snap.Status != protocol.StatusExited {
			t.Fatalf("iteration %d: status = %q, want exited", i, snap.Status)
		}
	}
}

func TestStore_NotFoundPaths(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()

	if _, ok := s.Get("missing"); ok {
		t.Fatal("Get on missing returned ok")
	}
	if err := s.Update("missing", func(*childstore.Session) {}); err != childstore.ErrNotFound {
		t.Fatalf("Update on missing: got %v, want ErrNotFound", err)
	}
	err := s.Rename("missing", "new")
	c.False(err != childstore.ErrNotFound, "Rename on missing: got %v, want ErrNotFound", err)
	_, ok := s.SetStatus("missing", protocol.StatusIdle)
	c.False(ok, "SetStatus on missing returned ok")
	// Delete on missing is a no-op — confirm it doesn't panic.
	s.Delete("missing")
}

func TestStore_SetLabels_SetAndRemove(t *testing.T) {
	c := assert.NewCollecting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "a", "/x"))

	// Set some labels.
	merged, err := s.SetLabels("c_1", map[string]string{"env": "prod", "tier": "fast"}, nil)
	c.Require().NoError(err)
	c.Require().False(merged["env"] != "prod" || merged["tier"] != "fast", "set: got %v", merged)

	// Update one, add one, remove one.
	merged, err = s.SetLabels("c_1", map[string]string{"env": "staging", "owner": "brent"}, []string{"tier"})
	c.Require().NoError(err)
	c.Eq("staging", merged["env"], "update: env")
	c.Eq("brent", merged["owner"], "add: owner")
	_, ok := merged["tier"]
	c.False(ok, "remove: tier still present")

	// Snapshot reflects latest labels.
	snap, _ := s.Get("c_1")
	c.Require().False(snap.Labels["env"] != "staging" || snap.Labels["owner"] != "brent", "snapshot labels: %v", snap.Labels)

	// Returned map is a defensive copy.
	merged["env"] = "MUTATED"
	snap2, _ := s.Get("c_1")
	c.Require().Eq("staging", snap2.Labels["env"], "returned map was not a defensive copy")
}

func TestStore_SetLabels_NotFound(t *testing.T) {
	s := childstore.New()
	_, err := s.SetLabels("missing", map[string]string{"k": "v"}, nil)
	assert.NewAborting(t).False(err != childstore.ErrNotFound, "expected ErrNotFound, got %v", err)
}

func TestStore_SetLabels_RemoveOnly(t *testing.T) {
	c := assert.NewAborting(t)
	s := childstore.New()
	s.Insert(newSess("c_1", "a", "/x"))

	// Remove on empty labels is a no-op.
	merged, err := s.SetLabels("c_1", nil, []string{"nonexistent"})
	c.NoError(err)
	c.Empty(merged, "expected empty, got")
}

func TestStore_ListSortedByStartedAtDesc(t *testing.T) {
	s := childstore.New()
	now := time.Now()
	a := newSess("c_a", "a", "/")
	a.StartedAt = now.Add(-2 * time.Hour)
	b := newSess("c_b", "b", "/")
	b.StartedAt = now.Add(-1 * time.Hour)
	s.Insert(a)
	s.Insert(b)
	got := s.List()
	assert.NewAborting(t).Len(got, 2, "got %d", len(got))
	if got[0].ChildID != "c_b" || got[1].ChildID != "c_a" {
		t.Fatalf("sort wrong: %v %v", got[0].ChildID, got[1].ChildID)
	}
}

// TestSetBudgetAppliesOnlyGivenFields pins the partial-update contract: a nil
// field is left exactly as stored, and an explicit zero is a real value on
// both (0 cost is unlimited, 0 children is "may not spawn").
func TestSetBudgetAppliesOnlyGivenFields(t *testing.T) {
	ck := assert.NewAborting(t)
	cost := func(v float64) *float64 { return &v }
	children := func(v int) *int { return &v }

	s := childstore.New()
	s.Insert(newSess("c_1", "a", "/x"))
	ck.NoError(s.SetBudget("c_1", cost(10), children(4)), "seed")

	// Cost only: the cap stays.
	ck.NoError(s.SetBudget("c_1", cost(20), nil), "cost only")
	snap, _ := s.Get("c_1")
	ck.Eq(20.0, snap.MaxCost, "MaxCost after a cost-only change")
	ck.Eq(4, snap.MaxChildren, "MaxChildren must survive a cost-only change")

	// Children only: the cost stays.
	ck.NoError(s.SetBudget("c_1", nil, children(7)), "children only")
	snap, _ = s.Get("c_1")
	ck.Eq(20.0, snap.MaxCost, "MaxCost must survive a children-only change")
	ck.Eq(7, snap.MaxChildren, "MaxChildren after a children-only change")

	// Both.
	ck.NoError(s.SetBudget("c_1", cost(3), children(1)), "both")
	snap, _ = s.Get("c_1")
	ck.Eq(3.0, snap.MaxCost, "MaxCost after both")
	ck.Eq(1, snap.MaxChildren, "MaxChildren after both")

	// Explicit zeros are stored, not treated as absent.
	ck.NoError(s.SetBudget("c_1", cost(0), children(0)), "explicit zeros")
	snap, _ = s.Get("c_1")
	ck.Eq(0.0, snap.MaxCost, "an explicit 0 cost must be stored")
	ck.Eq(0, snap.MaxChildren, "an explicit 0 children must be stored")
}

func TestSetBudget_NotFound(t *testing.T) {
	s := childstore.New()
	cost := 5.0
	err := s.SetBudget("missing", &cost, nil)
	assert.NewAborting(t).False(err != childstore.ErrNotFound, "SetBudget on missing id: got %v, want ErrNotFound", err)
}
