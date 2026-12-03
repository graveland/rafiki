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
	defer func() { _ = holder.Rollback(context.Background()) }()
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
	const liftedMembers = 101
	var ids []string
	for i := range liftedMembers {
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
	defer func() { _ = holder.Rollback(context.Background()) }()
	c.NoError(holdMemoryRow(anchor.ID)(human, holder))
	bounded, stop := context.WithTimeout(a, 500*time.Millisecond)
	defer stop()
	_, _, err = s.DeleteMemoriesLifecycle(bounded, []string{ids[0], anchor.ID}, false)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	c.NoError(holder.Rollback(human))

	_, _, err = s.DeleteMemoriesLifecycle(a, ids[:1], true)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	r, keys, err := s.DeleteMemoriesLifecycle(human, ids, true)
	c.NoError(err)
	c.Eq(int64(liftedMembers), r.Memories)
	c.Len(keys, liftedMembers)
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

func TestMemoryLifecycleRestoreAsPermanentlyConsumesSource(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	src, err := s.PutMemory(ctx, owner, recall.Memory{Path: "p", Name: "original", Body: "audit"}, recall.PutOpts{})
	c.NoError(err)
	moved, err := s.MoveMemory(ctx, owner, src.Path, src.Name, "p", "moved", recall.Writer{}, nil)
	c.NoError(err)
	c.NoError(s.DeleteMemory(ctx, owner, moved.Path, moved.Name))
	var batch string
	c.NoError(p.QueryRow(ctx, `SELECT delete_batch_id::text FROM conversations.memory WHERE id=$1::uuid`, src.ID).Scan(&batch))
	spec := recall.RestoreMemorySpec{BatchID: batch, SelectedIDs: []string{src.ID}, RestoreAs: &recall.MemoryKey{Path: "outside", Name: "replacement"}}
	r, changes, err := s.RestoreMemoryLifecycle(ctx, spec)
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
	c.Len(changes, 1)
	dst, err := s.GetMemory(ctx, owner, "outside", "replacement")
	c.NoError(err)
	c.True(dst.ID != src.ID)
	var link, originalMove, auditBatch string
	var kept bool
	c.NoError(p.QueryRow(ctx, `SELECT restored_to_memory_id::text,moved_to_memory_id::text,delete_batch_id::text,deleted_at IS NOT NULL AND body='audit' AND path='p' AND name='original' FROM conversations.memory WHERE id=$1::uuid`, src.ID).Scan(&link, &originalMove, &auditBatch, &kept))
	c.True(kept)
	c.Eq(dst.ID, link)
	c.Eq(moved.ID, originalMove)
	c.Eq(batch, auditBatch)
	trash, err := s.ListMemoryTrash(ctx, recall.MemoryTrashQuery{BatchID: batch})
	c.NoError(err)
	c.Len(trash.Entries, 0)
	for i := range 3 {
		switch i {
		case 1:
			_, err = s.MoveMemory(ctx, owner, dst.Path, dst.Name, "further", "replacement", recall.Writer{}, nil)
			c.NoError(err)
		case 2:
			c.NoError(s.DeleteMemory(ctx, owner, "further", "replacement"))
		}
		for _, retry := range []recall.RestoreMemorySpec{spec, {ID: src.ID}, {BatchID: batch}} {
			r, ch, err := s.RestoreMemoryLifecycle(ctx, retry)
			c.ErrorIs(err, recall.ErrNotFound)
			c.Eq(int64(0), r.Memories)
			c.Len(ch, 0)
		}
	}

}

func TestMemoryLifecycleRestoreAsCommitRollbackKeepsSourceEligible(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	m, err := s.PutMemory(ctx, owner, recall.Memory{Path: "p", Name: "before", Body: "audit"}, recall.PutOpts{})
	c.NoError(err)
	c.NoError(s.DeleteMemory(ctx, owner, m.Path, m.Name))
	_, err = p.Exec(ctx, `CREATE FUNCTION conversations.fail_restore_link() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refuse restoration at commit'; END $$;
 CREATE CONSTRAINT TRIGGER fail_restore_link AFTER UPDATE ON conversations.memory DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.restored_to_memory_id IS NOT NULL) EXECUTE FUNCTION conversations.fail_restore_link()`)
	c.NoError(err)
	var notices []recall.Change
	observed, ok := recall.ObservedMemoryLifecycle(recall.Observing(s, func(ch recall.Change) { notices = append(notices, ch) }))
	c.True(ok)
	spec := recall.RestoreMemorySpec{ID: m.ID, RestoreAs: &recall.MemoryKey{Path: "q", Name: "after"}}
	r, err := observed.RestoreMemory(ctx, spec)
	c.ErrorContains(err, "refuse restoration at commit")
	c.Eq(int64(0), r.Memories)
	c.Len(notices, 0)
	var remains bool
	c.NoError(p.QueryRow(ctx, `SELECT deleted_at IS NOT NULL AND restored_to_memory_id IS NULL FROM conversations.memory WHERE id=$1::uuid`, m.ID).Scan(&remains))
	c.True(remains)
	_, err = s.GetMemory(ctx, owner, "q", "after")
	c.ErrorIs(err, recall.ErrNotFound)
	_, err = p.Exec(ctx, `DROP TRIGGER fail_restore_link ON conversations.memory`)
	c.NoError(err)
	r, err = observed.RestoreMemory(ctx, spec)
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
	c.Len(notices, 1)
}

func TestMemoryLifecycleLegacyTombstonesRemainNonrestorable(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner, other := insertUser(t, p, "owner"), insertUser(t, p, "other")
	human := humanMemoryContext(t.Context(), owner)
	insert := func(owner, name string) string {
		var id string
		c.NoError(p.QueryRow(human, `INSERT INTO conversations.memory(owner_user_id,path,name,body,deleted_at) VALUES($1,'p',$2,'legacy',now()) RETURNING id::text`, owner, name).Scan(&id))
		return id
	}
	legacy, foreign := insert(owner, "legacy"), insert(other, "foreign")
	m, err := s.PutMemory(human, owner, recall.Memory{Path: "p", Name: "stamped", Body: "stamped body"}, recall.PutOpts{})
	c.NoError(err)
	c.NoError(s.DeleteMemory(human, owner, m.Path, m.Name))
	var batch string
	c.NoError(p.QueryRow(human, `SELECT delete_batch_id::text FROM conversations.memory WHERE id=$1`, m.ID).Scan(&batch))
	trash, err := s.ListMemoryTrash(human, recall.MemoryTrashQuery{})
	c.NoError(err)
	c.Len(trash.Entries, 1)
	c.Eq(m.ID, trash.Entries[0].ID)
	as := &recall.MemoryKey{Path: "p", Name: "replacement"}
	missing := uuid.NewString()
	for _, id := range []string{legacy, foreign, missing} {
		for _, spec := range []recall.RestoreMemorySpec{
			{ID: id}, {ID: id, RestoreAs: as}, {BatchID: id},
			{BatchID: batch, SelectedIDs: []string{m.ID, id}}, {BatchID: batch, SelectedIDs: []string{id}, RestoreAs: as},
		} {
			r, changes, err := s.RestoreMemoryLifecycle(human, spec)
			c.ErrorIs(err, recall.ErrNotFound)
			c.Eq(int64(0), r.Memories)
			c.Len(changes, 0)
		}
	}
	r, changes, err := s.RestoreMemoryLifecycle(human, recall.RestoreMemorySpec{BatchID: batch, SelectedIDs: []string{m.ID}})
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
	c.Len(changes, 1)
	got, err := s.GetMemory(human, owner, m.Path, m.Name)
	c.NoError(err)
	c.Eq(m.ID, got.ID)
	c.Eq("stamped body", got.Body)
	var retained int
	c.NoError(p.QueryRow(human, `SELECT count(*) FROM conversations.memory WHERE id IN ($1,$2) AND deleted_at IS NOT NULL AND delete_batch_id IS NULL AND restored_to_memory_id IS NULL AND body='legacy'`, legacy, foreign).Scan(&retained))
	c.Eq(2, retained)
}
