package tasks

import (
	"context"
	"errors"
	"testing"

	"github.com/multigres/testkit/assert"
)

// noticeRecorder collects every Notice the wrapper reports, in call order.
var noticeTestLedger = ChildLedger("", "conv")

type noticeRecorder struct {
	got []Notice
}

func (r *noticeRecorder) record(n Notice) { r.got = append(r.got, n) }

// errStoreFailed is what errOnWrite returns; the point is that the wrapper
// sees an error, not which error it is.
var errStoreFailed = errors.New("tasks: test store write failed")

// errOnWrite wraps a Store so every mutation returns the conversation's rows
// alongside an error — a write that committed and then failed to report
// returns exactly this, and the wrapper must publish nothing for it.
type errOnWrite struct {
	Store
}

func (s errOnWrite) Update(ctx context.Context, convID Ledger, changes []Change) ([]Task, error) {
	rows, _ := s.List(ctx, ListFilter{Ledger: &convID})
	return rows, errStoreFailed
}

// notifyingMemory returns a wrapped memory store and its recorder. The
// wrapper is synchronous, so every assertion below reads a settled recorder.
func notifyingMemory() (Store, *noticeRecorder) {
	rec := &noticeRecorder{}
	return Notifying(NewMemoryStore(), rec.record), rec
}

func TestNotifyingAddReportsOnlyTheAddedRows(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}, {Content: "b"}}); err != nil {
		t.Fatal(err)
	}
	c.Len(rec.got, 1, "one Add is one notice")
	c.Eq(NoticeAdded, rec.got[0].Kind)
	c.Eq(noticeTestLedger, rec.got[0].Ledger)
	c.Len(rec.got[0].Tasks, 2, "a two-item Add reports both of its rows")

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "c"}}); err != nil {
		t.Fatal(err)
	}
	c.Len(rec.got, 2)
	c.Len(rec.got[1].Tasks, 1, "the second Add must not re-report the rows the first one added")
	c.Eq("3", rec.got[1].Tasks[0].Handle)
}

func TestNotifyingUpdateReportsOnlyNamedHandles(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}, {Content: "b"}, {Content: "c"}}); err != nil {
		t.Fatal(err)
	}
	// Update returns the conversation's full list; only the named row may be
	// reported, or a subscriber repaints rows that did not change.
	if _, err := s.Update(ctx, noticeTestLedger, []Change{{Handle: "2", Status: StatusCompleted}}); err != nil {
		t.Fatal(err)
	}
	c.Len(rec.got, 2, "Add then Update is two notices")
	upd := rec.got[1]
	c.Eq(NoticeUpdated, upd.Kind)
	c.Eq(noticeTestLedger, upd.Ledger)
	c.Len(upd.Tasks, 1, "one named handle reports one row")
	c.Eq("2", upd.Tasks[0].Handle)
	c.Eq(StatusCompleted, upd.Tasks[0].Status)
}

func TestNotifyingDropReportsTheSubtree(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "top"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(ctx, noticeTestLedger, "1", []NewTask{{Content: "kid"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Drop(ctx, noticeTestLedger, "1", "whole branch unnecessary"); err != nil {
		t.Fatal(err)
	}
	c.Len(rec.got, 3, "Add, Add, Drop")
	dropped := rec.got[2]
	c.Eq(NoticeDropped, dropped.Kind)
	c.Eq(noticeTestLedger, dropped.Ledger)
	got := map[string]Task{}
	for _, task := range dropped.Tasks {
		got[task.Handle] = task
	}
	c.Len(dropped.Tasks, 2, "dropping a parent reports its subtree")
	for _, h := range []string{"1", "1.1"} {
		c.Eq(StatusDropped, got[h].Status, "handle %s must be reported dropped", h)
		c.Eq("whole branch unnecessary", got[h].DropReason, "handle %s reason", h)
	}
}

// TestNotifyingDropSkipsTerminalDescendants pins the status half of the
// report filter: a drop moves only the non-terminal rows of its subtree, so a
// completed descendant is NOT announced as dropped with the drop's reason —
// it was not touched, and it reads completed in the ledger.
func TestNotifyingDropSkipsTerminalDescendants(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "top"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(ctx, noticeTestLedger, "1", []NewTask{{Content: "kid"}, {Content: "done"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Update(ctx, noticeTestLedger, []Change{{Handle: "1.1", Status: StatusCompleted}}); err != nil {
		t.Fatal(err)
	}
	before := len(rec.got)
	if _, err := s.Drop(ctx, noticeTestLedger, "1", "dropped the rest"); err != nil {
		t.Fatal(err)
	}

	notices := rec.got[before:]
	c.Len(notices, 1, "the drop is one notice")
	if len(notices) != 1 {
		return
	}
	got := map[string]Task{}
	for _, task := range notices[0].Tasks {
		got[task.Handle] = task
	}
	c.Len(notices[0].Tasks, 2, "the target and the live descendant, not the completed one")
	c.Eq(StatusDropped, got["1"].Status, "the target is reported dropped")
	c.Eq("dropped the rest", got["1"].DropReason)
	c.Eq(StatusDropped, got["1.2"].Status, "the live descendant is reported dropped")
	c.Eq("dropped the rest", got["1.2"].DropReason)
	if completed, ok := got["1.1"]; ok {
		t.Fatalf("the completed descendant was reported as dropped: %#v", completed)
	}

	rows, err := s.List(ctx, ListFilter{Ledger: &noticeTestLedger, IncludeDropped: true})
	c.NoError(err, "List after the drop")
	for _, row := range rows {
		if row.Handle == "1.1" {
			c.Eq(StatusCompleted, row.Status, "the completed descendant keeps its status")
			c.Eq("", row.DropReason, "and no drop reason")
		}
	}
}

// TestNotifyingDropDoesNotReportHandleSiblings pins the dot in the match: a
// drop of "1" reports "1", never "10" or "10.x" — an already-dropped sibling
// subtree still reads StatusDropped, so only the dot keeps it out.
func TestNotifyingDropDoesNotReportHandleSiblings(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	items := make([]NewTask, 10)
	for i := range items {
		items[i] = NewTask{Content: "row"}
	}
	if _, err := s.Add(ctx, noticeTestLedger, "", items); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(ctx, noticeTestLedger, "10", []NewTask{{Content: "kid of ten"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Drop(ctx, noticeTestLedger, "10", "not this one"); err != nil {
		t.Fatal(err)
	}
	before := len(rec.got)
	if _, err := s.Drop(ctx, noticeTestLedger, "1", "only the first"); err != nil {
		t.Fatal(err)
	}

	notices := rec.got[before:]
	c.Len(notices, 1, "the drop is one notice")
	if len(notices) != 1 {
		return
	}
	c.Len(notices[0].Tasks, 1, `dropping "1" reports exactly "1"`)
	c.Eq("1", notices[0].Tasks[0].Handle, `"10" and "10.1" are outside the subtree`)
	c.Eq(StatusDropped, notices[0].Tasks[0].Status)
	c.Eq("only the first", notices[0].Tasks[0].DropReason, "the earlier drop's rows keep their own reason")
}

func TestNotifyingAssignReportsTheRow(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Assign(ctx, noticeTestLedger, "1", "c_worker"); err != nil {
		t.Fatal(err)
	}
	c.Len(rec.got, 2)
	asg := rec.got[1]
	c.Eq(NoticeAssigned, asg.Kind)
	c.Eq(noticeTestLedger, asg.Ledger)
	c.Len(asg.Tasks, 1)
	c.Eq("1", asg.Tasks[0].Handle)
	c.Eq("c_worker", asg.Tasks[0].Assignee)
}

func TestNotifyingOrphanedGroupsByConversation(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	for _, conv := range []string{"conv-b", "conv-a"} {
		if _, err := s.Add(ctx, ChildLedger("", conv), "", []NewTask{{Content: "held"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Assign(ctx, ChildLedger("", conv), "1", "c_dead"); err != nil {
			t.Fatal(err)
		}
	}
	before := len(rec.got)
	if _, err := s.OrphanAssigned(ctx, "c_dead"); err != nil {
		t.Fatal(err)
	}
	notices := rec.got[before:]
	c.Len(notices, 2, "two conversations swept are two notices")
	c.Eq("child.conv-a", notices[0].Ledger.Scope, "notices are ordered by conversation id")
	c.Eq("child.conv-b", notices[1].Ledger.Scope)
	for i, conv := range []string{"conv-a", "conv-b"} {
		c.Eq(NoticeOrphaned, notices[i].Kind)
		c.Len(notices[i].Tasks, 1)
		c.Eq(ChildLedger("", conv), notices[i].Tasks[0].Ledger(), "a notice carries only its own conversation's rows")
		c.Eq(StatusOrphaned, notices[i].Tasks[0].Status)
		c.Eq("1", notices[i].Tasks[0].Handle)
	}
}

func TestNotifyingStaysSilentOnError(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}}); err != nil {
		t.Fatal(err)
	}
	before := len(rec.got)
	_, err := s.Drop(ctx, noticeTestLedger, "1", "")
	c.ErrorIs(err, ErrDropReason, "Drop without a reason")
	c.Len(rec.got[before:], 0, "a refused mutation must report nothing")
}

// TestNotifyingUpdateAndAssignStaySilentOnError pins Update's and Assign's
// error guards: an inner call that returned an error must publish nothing,
// even when it also returned rows.
func TestNotifyingUpdateAndAssignStaySilentOnError(t *testing.T) {
	ctx := context.Background()

	t.Run("update with an unknown handle", func(t *testing.T) {
		c := assert.NewCollecting(t)
		s, rec := notifyingMemory()
		if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}}); err != nil {
			t.Fatal(err)
		}
		before := len(rec.got)
		_, err := s.Update(ctx, noticeTestLedger, []Change{{Handle: "9", Status: StatusCompleted}})
		c.ErrorIs(err, ErrNotFound, "Update of a handle that does not exist")
		c.Len(rec.got[before:], 0, "a failed Update must report nothing")
	})

	t.Run("update that returned rows alongside its error", func(t *testing.T) {
		c := assert.NewCollecting(t)
		inner := NewMemoryStore()
		if _, err := inner.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}}); err != nil {
			t.Fatal(err)
		}
		rec := &noticeRecorder{}
		s := Notifying(errOnWrite{Store: inner}, rec.record)
		_, err := s.Update(ctx, noticeTestLedger, []Change{{Handle: "1", Status: StatusCompleted}})
		c.ErrorIs(err, errStoreFailed, "the inner store's error is returned")
		c.Len(rec.got, 0, "rows returned with an error are not a committed mutation")
	})

	t.Run("assign with an unknown handle", func(t *testing.T) {
		c := assert.NewCollecting(t)
		s, rec := notifyingMemory()
		if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}}); err != nil {
			t.Fatal(err)
		}
		before := len(rec.got)
		_, err := s.Assign(ctx, noticeTestLedger, "9", "c_worker")
		c.ErrorIs(err, ErrNotFound, "Assign of a handle that does not exist")
		c.Len(rec.got[before:], 0, "a failed Assign must report nothing")
	})
}

// TestNotifyingUpdateWithNoChangesIsSilent pins the empty-report guard: an
// Update carrying no changes mutates nothing, so it must not publish the
// empty notice the filter alone would let through.
func TestNotifyingUpdateWithNoChangesIsSilent(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := context.Background()
	s, rec := notifyingMemory()

	if _, err := s.Add(ctx, noticeTestLedger, "", []NewTask{{Content: "a"}}); err != nil {
		t.Fatal(err)
	}
	before := len(rec.got)
	rows, err := s.Update(ctx, noticeTestLedger, nil)
	c.NoError(err, "Update with no changes")
	c.Len(rows, 0, "no changed rows")
	c.Len(rec.got[before:], 0, "an Update that changed nothing must report nothing")
}

func TestNotifyingStaysSilentWhenNothingChanged(t *testing.T) {
	ctx := context.Background()
	s, rec := notifyingMemory()

	t.Run("empty add", func(t *testing.T) {
		c := assert.NewCollecting(t)
		before := len(rec.got)
		got, err := s.Add(ctx, noticeTestLedger, "", nil)
		c.NoError(err)
		c.Len(got, 0)
		c.Len(rec.got[before:], 0, "an Add that added nothing must report nothing")
	})

	t.Run("orphan with no assignee", func(t *testing.T) {
		c := assert.NewCollecting(t)
		before := len(rec.got)
		got, err := s.OrphanAssigned(ctx, "")
		c.NoError(err)
		c.Len(got, 0)
		c.Len(rec.got[before:], 0, `OrphanAssigned("") must report nothing`)
	})

	t.Run("orphan for an assignee holding nothing", func(t *testing.T) {
		c := assert.NewCollecting(t)
		before := len(rec.got)
		got, err := s.OrphanAssigned(ctx, "c_nobody")
		c.NoError(err)
		c.Len(got, 0)
		c.Len(rec.got[before:], 0, "a sweep that changed nothing must report nothing")
	})
}

func TestNotifyingNilNotifyReturnsInner(t *testing.T) {
	inner := NewMemoryStore()
	if got := Notifying(inner, nil); got != inner {
		t.Fatalf("Notifying with a nil notify returned %#v; want the inner store unchanged", got)
	}
}
