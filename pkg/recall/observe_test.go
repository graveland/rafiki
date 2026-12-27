package recall

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

type observingFixture struct {
	Store
	out  Memory
	err  error
	tree DeleteTreeResult
}

func (f *observingFixture) PutMemory(context.Context, string, Memory, PutOpts) (Memory, error) {
	return f.out, f.err
}
func (f *observingFixture) EditMemory(context.Context, string, string, string, string, Writer) (Memory, error) {
	return f.out, f.err
}
func (f *observingFixture) AppendMemory(context.Context, string, string, string, Writer) (Memory, error) {
	return f.out, f.err
}
func (f *observingFixture) VerifyMemory(context.Context, string, string) (Memory, error) {
	return f.out, f.err
}
func (f *observingFixture) MoveMemory(context.Context, string, string, string, Writer, *string) (Memory, error) {
	return f.out, f.err
}
func (f *observingFixture) CopyMemory(context.Context, string, string, string, Writer) (Memory, error) {
	return f.out, f.err
}
func (f *observingFixture) DeleteMemory(context.Context, string, string) error { return f.err }
func (f *observingFixture) DeleteMemoryTree(context.Context, string, string, *int32) (DeleteTreeResult, error) {
	return f.tree, f.err
}
func (f *observingFixture) DeleteMemoriesByID(context.Context, string, []string) ([]MemoryKey, error) {
	return []MemoryKey{{Path: "p.n"}}, f.err
}

func TestObservingReportsEveryContentWrite(t *testing.T) {
	ck := assert.NewAborting(t)
	preview := strings.Repeat("λ", 120)
	f := &observingFixture{out: Memory{Path: "p.n", Body: preview + "overflow\nsecond line"}, tree: DeleteTreeResult{Deleted: 1}}
	var got []Change
	st := Observing(f, func(ch Change) { got = append(got, ch) })
	ctx := WithWriterChild(t.Context(), "c_writer")
	writer := Writer{ChildID: "c_writer"}
	_, err := st.PutMemory(ctx, "owner", f.out, PutOpts{Writer: writer})
	ck.NoError(err)
	_, err = st.EditMemory(ctx, "owner", "p.n", "old", "new", writer)
	ck.NoError(err)
	_, err = st.AppendMemory(ctx, "owner", "p.n", "text", writer)
	ck.NoError(err)
	_, err = st.MoveMemory(ctx, "owner", "source.old", "p.n", writer, nil)
	ck.NoError(err)
	_, err = st.CopyMemory(ctx, "owner", "source.old", "p.n", writer)
	ck.NoError(err)
	ck.NoError(st.DeleteMemory(ctx, "owner", "p.n"))
	_, err = st.DeleteMemoryTree(ctx, "owner", "p", new(int32(1)))
	ck.NoError(err)
	_, err = st.DeleteMemoriesByID(ctx, "owner", []string{"id"})
	ck.NoError(err)
	want := []struct{ op, path, line string }{
		{"put", "p.n", preview}, {"edit", "p.n", preview}, {"append", "p.n", preview},
		{"delete", "source.old", ""}, {"move", "p.n", preview}, {"copy", "p.n", preview},
		{"delete", "p.n", ""}, {"delete_tree", "p", ""}, {"delete", "p.n", ""},
	}
	ck.Len(got, len(want))
	for i, w := range want {
		ch := got[i]
		ck.False(ch.At.IsZero())
		ck.Eq(Change{Kind: "memory", OwnerUserID: "owner", Path: w.path, Op: w.op, WriterChildID: "c_writer", FirstLine: w.line, At: ch.At}, ch)
	}
}

func TestObservingSkipsVerifyAndFailures(t *testing.T) {
	ck := assert.NewAborting(t)
	f := &observingFixture{out: Memory{Unchanged: true}}
	n := 0
	st := Observing(f, func(Change) { n++ })
	ctx := t.Context()
	_, err := st.VerifyMemory(ctx, "owner", "p.n")
	ck.NoError(err)
	_, err = st.PutMemory(ctx, "owner", Memory{}, PutOpts{})
	ck.NoError(err)
	_, err = st.DeleteMemoryTree(ctx, "owner", "p", new(int32(0)))
	ck.NoError(err)
	f.tree = DeleteTreeResult{ActualCount: new(int64(2))}
	result, err := st.DeleteMemoryTree(ctx, "owner", "p", new(int32(1)))
	ck.NoError(err)
	ck.Eq(int32(0), result.Deleted)
	ck.NotNil(result.ActualCount)
	ck.Eq(int64(2), *result.ActualCount)
	f.err = errors.New("failed")
	_, err = st.MoveMemory(ctx, "owner", "p.n", "q.n", Writer{}, nil)
	ck.ErrorIs(err, f.err)
	ck.ErrorIs(st.DeleteMemory(ctx, "owner", "p.n"), f.err)
	ck.Eq(0, n)
}

type reviewDeleteFixture struct {
	observingFixture
	outcome                  ReviewDisposition
	reviewCalls, legacyCalls int
}

func (f *reviewDeleteFixture) DeleteMemoryWithReview(context.Context, string, string) (ReviewDisposition, error) {
	f.reviewCalls++
	return f.outcome, f.err
}

func (f *reviewDeleteFixture) DeleteMemory(context.Context, string, string) error {
	f.legacyCalls++
	return f.err
}

func TestObservingAnnouncesAProposalWithoutItsText(t *testing.T) {
	c := assert.NewAborting(t)
	f := &observingFixture{out: Memory{Path: "user.auto-load.n", Body: "live text", ReviewDisposition: ReviewPending}}
	var got []Change
	st := Observing(f, func(ch Change) { got = append(got, ch) })
	w := Writer{ChildID: "c_writer"}
	_, err := st.PutMemory(t.Context(), "owner", f.out, PutOpts{Writer: w})
	c.NoError(err)
	_, err = st.MoveMemory(t.Context(), "owner", "source.old", "user.auto-load.n", w, nil)
	c.NoError(err)
	c.Len(got, 3)
	for _, i := range []int{0, 2} {
		c.Eq(Change{Kind: "memory", OwnerUserID: "owner", Path: "user.auto-load.n", Op: OpProposal, WriterChildID: "c_writer", At: got[i].At}, got[i])
		c.True(got[i].HumanOnly())
	}
}

func TestObservingDeleteUsesCommittedReceipt(t *testing.T) {
	c := assert.NewAborting(t)
	type deleteReceipt interface {
		DeleteMemoryWithReview(context.Context, string, string) (ReviewDisposition, error)
	}
	f := &reviewDeleteFixture{outcome: ReviewPending}
	var events []Change
	wrapped := Observing(f, func(event Change) { events = append(events, event) })
	store := wrapped.(deleteReceipt)
	ctx := t.Context()
	// The observer must follow the committed receipt, not infer from a key
	// or actor value; the backend alone decides whether the content changed.
	outcome, err := store.DeleteMemoryWithReview(ctx, "owner", "ordinary.not-a-review-key")
	c.NoError(err)
	c.Eq(ReviewPending, outcome)
	c.Len(events, 1)
	c.Eq(OpProposal, events[0].Op)
	c.True(events[0].HumanOnly(), "a proposal is announced to the owner alone")
	events = nil
	f.outcome = ReviewNone
	c.NoError(wrapped.DeleteMemory(ctx, "owner", "user.auto-load.live-change"))
	c.Len(events, 1)
	c.Eq("user.auto-load.live-change", events[0].Path)
	outcome, err = store.DeleteMemoryWithReview(ctx, "owner", "user.auto-load.typed-live-change")
	c.NoError(err)
	c.Eq(ReviewNone, outcome)
	c.Len(events, 2)
	c.Eq("user.auto-load.typed-live-change", events[1].Path)
	f.outcome, f.err = ReviewPending, ErrPendingLocked
	outcome, err = store.DeleteMemoryWithReview(ctx, "owner", "work.denied")
	c.ErrorIs(err, ErrPendingLocked)
	c.Eq(ReviewNone, outcome)
	c.Len(events, 2)
	c.Eq(4, f.reviewCalls)
	c.Eq(0, f.legacyCalls)
	// A legacy-only backend stays usable for ordinary keys and cannot
	// receive a protected delete (its successful receipt would be ambiguous).
	legacy := Observing(&observingFixture{}, func(event Change) { events = append(events, event) })
	outcome, err = legacy.(deleteReceipt).DeleteMemoryWithReview(ctx, "owner", "user.auto-load.protected")
	c.ErrorIs(err, ErrProtectedMemory)
	c.Eq(ReviewNone, outcome)
	c.Len(events, 2)
}

func TestObserveMemoryTreeDeletionUnverifiableReceiptIsHumanOnly(t *testing.T) {
	ck := assert.NewAborting(t)
	var changes []Change
	f := &observingFixture{tree: DeleteTreeResult{Deleted: 1}}
	st := Observing(f, func(ch Change) { changes = append(changes, ch) })
	_, err := st.DeleteMemoryTree(t.Context(), "owner", "projects.demo", new(int32(1)))
	ck.NoError(err)
	ck.Len(changes, 1)
	ck.Eq(OpDeleteTree, changes[0].Op)
	ck.Eq("projects.demo", changes[0].Path)
	ck.Eq("", changes[0].FirstLine)
	ck.True(changes[0].HumanOnly())
}
