package recalldb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryLifecycleRestoreAndBatch(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	var notices []recall.Change
	obs, ok := recall.ObservedMemoryLifecycle(recall.Observing(s, func(ch recall.Change) { notices = append(notices, ch) }))
	c.Eq(true, ok)
	m, err := s.PutMemory(ctx, owner, recall.Memory{Path: "projects.p", Name: "ordinary", Body: "hello"}, recall.PutOpts{})
	c.NoError(err)
	id, err := s.PutProjectIdentity(ctx, recall.ProjectIdentity{Slug: "p", Dirs: []string{"*:/work/p"}})
	c.NoError(err)
	r, err := obs.DeleteMemoryTreeLifecycle(ctx, "projects", new(int32(2)), false)
	c.NoError(err)
	c.Eq(int64(2), r.Memories)
	c.Len(notices, 2)
	for _, ch := range notices {
		c.Eq("delete", ch.Op)
		c.Eq(ch.Name == "identity", ch.HumanOnly())
		c.Eq("", ch.FirstLine)
	}
	q := recall.MemoryTrashQuery{LifecyclePage: recall.LifecyclePage{Limit: 1}, BatchID: r.BatchID}
	page, err := obs.ListMemoryTrash(ctx, q)
	c.NoError(err)
	c.Len(page.Entries, 1)
	c.Eq(owner, page.Entries[0].DeletedBy.OwnerUserID)
	q.PageToken = page.NextPageToken
	next, err := obs.ListMemoryTrash(ctx, q)
	c.NoError(err)
	c.Len(next.Entries, 1)
	c.Eq(false, next.Entries[0].ID == page.Entries[0].ID)
	_, err = s.PutMemory(ctx, owner, recall.Memory{Path: m.Path, Name: m.Name, Body: "replacement"}, recall.PutOpts{})
	c.NoError(err)
	out, err := obs.RestoreMemory(ctx, recall.RestoreMemorySpec{BatchID: r.BatchID})
	c.NoError(err)
	c.Len(out.Conflicts, 1)
	c.Eq(recall.ConflictOccupied, out.Conflicts[0].Kind)
	c.Len(notices, 2)
	out, err = obs.RestoreMemory(ctx, recall.RestoreMemorySpec{BatchID: r.BatchID, SelectedIDs: []string{m.ID}, RestoreAs: &recall.MemoryKey{Path: m.Path, Name: "restored"}})
	c.NoError(err)
	c.Eq(int64(1), out.Memories)
	out, err = obs.RestoreMemory(ctx, recall.RestoreMemorySpec{ID: id.ID})
	c.NoError(err)
	c.Eq(int64(1), out.Memories)
	c.Len(notices, 4)
}

func TestMemoryLifecycleRejectedMovePlaceholder(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	human := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	m, err := s.PutMemory(human, owner, recall.Memory{Path: "user", Name: "hello", Body: "text"}, recall.PutOpts{})
	c.NoError(err)
	dst, err := s.MoveMemory(a, owner, m.Path, m.Name, "user.auto-load", "draft", recall.Writer{}, nil)
	c.NoError(err)
	out, _, err := s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: m.ID})
	c.NoError(err)
	c.Len(out.Conflicts, 1)
	pending, err := s.ListPendingMemories(human, recall.LifecyclePage{})
	c.NoError(err)
	c.Len(pending.Pending, 1)
	proof := recall.ReviewProof{ID: dst.ID, ExpectReviewGeneration: pending.Pending[0].ReviewGeneration, ExpectPendingSHA256: recall.MemorySHA256("text"), ExpectLiveSHA256: recall.MemorySHA256("")}
	_, err = s.RejectMemory(human, proof)
	c.NoError(err)
	_, _, err = s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: dst.ID, RestoreAs: &recall.MemoryKey{Path: "user", Name: "renamed"}})
	c.ErrorIs(err, recall.ErrInvalidInstruction)
	out, _, err = s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{ID: m.ID})
	c.NoError(err)
	c.Eq(int64(1), out.Memories)
}

func TestMemoryLifecycleNamespaceTimeout(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	m, err := s.PutMemory(ctx, owner, recall.Memory{Path: "user", Name: "m", Body: "m"}, recall.PutOpts{})
	c.NoError(err)
	holder, err := p.Begin(ctx)
	c.NoError(err)
	defer holder.Rollback(context.Background())
	c.NoError(LockMemoryNamespace(ctx, holder, owner))
	_, _, err = s.DeleteMemoriesLifecycle(ctx, []string{m.ID}, false)
	c.ErrorIs(err, recall.ErrMemoryWriteTimeout)
	deadline, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, _, err = s.DeleteMemoriesLifecycle(deadline, []string{m.ID}, false)
	c.ErrorIs(err, context.DeadlineExceeded)
	cancelled, stop := context.WithCancel(ctx)
	stop()
	_, _, err = s.DeleteMemoriesLifecycle(cancelled, []string{m.ID}, false)
	c.ErrorIs(err, context.Canceled)
	c.NoError(holder.Rollback(ctx))
	_, err = s.GetMemory(ctx, owner, m.Path, m.Name)
	c.NoError(err)
	r, _, err := s.DeleteMemoriesLifecycle(ctx, []string{m.ID}, false)
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
}

func TestMemoryLifecycleLiftBudgetAndHiddenIDs(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	other := insertUser(t, p, "other")
	human := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: owner, ChildID: "c_fixture"})
	anchor, err := s.PutProjectIdentity(human, recall.ProjectIdentity{Slug: "p"})
	c.NoError(err)
	foreign, err := s.PutProjectIdentity(humanMemoryContext(t.Context(), other), recall.ProjectIdentity{Slug: "p"})
	c.NoError(err)
	var ids []string
	for i := range lifecycleNoticeCap {
		m, err := s.PutMemory(human, owner, recall.Memory{Path: "projects.p", Name: fmt.Sprint(i), Body: "x"}, recall.PutOpts{})
		c.NoError(err)
		ids = append(ids, m.ID)
	}
	for _, bad := range []string{anchor.ID, foreign.ID, uuid.NewString(), "invalid"} {
		_, _, err := s.DeleteMemoriesLifecycle(a, []string{ids[0], bad}, false)
		c.ErrorIs(err, recall.ErrProtectedMemory)
		_, err = s.DeleteMemoriesByID(a, owner, []string{ids[0], bad})
		c.ErrorIs(err, recall.ErrProtectedMemory)
	}
	// Even row lock contention must not identify an otherwise-hidden anchor.
	holder, err := p.Begin(human)
	c.NoError(err)
	defer holder.Rollback(context.Background())
	c.NoError(holdMemoryRow(anchor.ID)(human, holder))
	bounded, stop := context.WithTimeout(a, 500*time.Millisecond)
	defer stop()
	_, _, err = s.DeleteMemoriesLifecycle(bounded, []string{ids[0], anchor.ID}, false)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	c.NoError(holder.Rollback(human))

	_, _, err = s.DeleteMemoriesLifecycle(a, ids[:1], true)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, _, err = s.DeleteMemoryTreeLifecycle(human, "projects", new(int32(lifecycleNoticeCap+1)), true)
	c.ErrorIs(err, recall.ErrLifecycleConflict)
	r, keys, err := s.DeleteMemoriesLifecycle(human, ids, true)
	c.NoError(err)
	c.Eq(int64(lifecycleNoticeCap), r.Memories)
	c.Len(keys, lifecycleNoticeCap)
}

func TestMemoryLifecycleRestoreRechecksRecreatedKey(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	m, err := s.PutMemory(ctx, owner, recall.Memory{Path: "p", Name: "n", Body: "gone"}, recall.PutOpts{})
	c.NoError(err)
	c.NoError(s.DeleteMemory(ctx, owner, m.Path, m.Name))
	var result recall.LifecycleResult
	errs := blockedMemoryWrites(t, s, func(ctx context.Context, tx pgx.Tx) error {
		if err := LockMemoryNamespace(ctx, tx, owner); err != nil {
			return err
		}
		_, err := s.PutMemoryTx(humanMemoryContext(ctx, owner), tx, owner, recall.Memory{Path: m.Path, Name: m.Name, Body: "replacement"}, recall.PutOpts{})
		return err
	}, func(ctx context.Context) error {
		var err error
		result, _, err = s.RestoreMemoryLifecycle(humanMemoryContext(ctx, owner), recall.RestoreMemorySpec{ID: m.ID})
		return err
	})
	c.NoError(errs[0])
	c.Len(result.Conflicts, 1)
	c.Eq(recall.ConflictOccupied, result.Conflicts[0].Kind)
}
