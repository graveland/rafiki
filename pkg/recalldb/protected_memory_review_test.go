// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestProtectedMemoryAnchorReadsRequireBoundHuman(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	foreign := humanMemoryContext(t.Context(), insertUser(t, st.pool, "foreign-reader"))
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	m, err := st.PutMemory(h, owner, recall.Memory{Path: "projects.repo", Name: "identity", Body: "anchor-text", Meta: []byte(`{"dirs":["*:/private"]}`)}, recall.PutOpts{})
	c.NoError(err)
	ordinary, err := st.PutMemory(h, owner, recall.Memory{Path: "Projects.repo", Name: "identity", Body: "ordinary-text"}, recall.PutOpts{})
	c.NoError(err)
	for _, read := range []func(context.Context, string, string, string) (recall.Memory, error){st.GetMemory, st.InspectMemory} {
		for _, ctx := range []context.Context{a, t.Context()} {
			got, err := read(ctx, owner, m.Path, m.Name)
			c.ErrorIs(err, recall.ErrProtectedMemory)
			c.Eq("", got.ID)
		}
		_, err := read(foreign, owner, m.Path, m.Name)
		c.ErrorIs(err, recall.ErrNoOwner)
	}
	for _, read := range []func(context.Context, string, string) (recall.Memory, error){st.MemoryByID, st.InspectMemoryByID} {
		for _, ctx := range []context.Context{a, t.Context()} {
			got, err := read(ctx, owner, m.ID)
			c.ErrorIs(err, recall.ErrNotFound)
			c.Eq("", got.ID)
			c.Eq("", got.Body)
			c.Len(got.Meta, 0)
		}
		_, err := read(foreign, owner, m.ID)
		c.ErrorIs(err, recall.ErrNoOwner)
		_, err = read(foreign, owner, ordinary.ID)
		c.ErrorIs(err, recall.ErrNoOwner)
		got, err := read(a, owner, ordinary.ID)
		c.NoError(err)
		c.Eq(ordinary.Body, got.Body)
	}
	still, err := st.InspectMemoryByID(h, owner, m.ID)
	c.NoError(err)
	c.True(still.ReadAt == nil, "denied by-ID GET must not bump read metadata")
	got, err := st.GetMemory(h, owner, m.Path, m.Name)
	c.NoError(err)
	c.Eq(m.Body, got.Body)
	got, err = st.MemoryByID(h, owner, m.ID)
	c.NoError(err)
	c.Eq(m.Body, got.Body)
	c.EqDeep(m.Meta, got.Meta)
}

func TestProtectedMemoryInstructionVerifyOnlyStampsUnproposedLive(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	for _, kind := range []recall.ActorKind{recall.ActorTopLevelAgent, recall.ActorChildAgent} {
		a := recall.Actor{Kind: kind, OwnerUserID: owner}
		if kind == recall.ActorChildAgent {
			a.ChildID = "c_verify"
		}
		ctx := recall.WithActor(t.Context(), a)
		live, err := st.PutMemory(h, owner, recall.Memory{Path: "user.auto-load", Name: string(kind), Body: "live"}, recall.PutOpts{})
		c.NoError(err)
		_, err = st.pool.Exec(h, `UPDATE conversations.memory SET verified_at = NULL WHERE id = $1::uuid`, live.ID)
		c.NoError(err)
		verified, err := st.VerifyMemory(ctx, owner, live.Path, live.Name)
		c.NoError(err)
		c.NotNil(verified.VerifiedAt)
		c.Eq(live.Body, verified.Body)
		c.Eq(live.Version, verified.Version)
		c.Eq(recall.ReviewNone, verified.WriteReviewDisposition())
		page, err := st.ListPendingMemories(h, recall.LifecyclePage{})
		c.NoError(err)
		c.Len(page.Pending, 0)
		in := live
		in.Body = "proposal"
		_, err = st.PutMemory(ctx, owner, in, recall.PutOpts{})
		c.NoError(err)
		_, err = st.VerifyMemory(ctx, owner, live.Path, live.Name)
		c.ErrorIs(err, recall.ErrPendingLocked)
		still, err := st.InspectMemory(h, owner, live.Path, live.Name)
		c.NoError(err)
		c.Eq(verified.Body, still.Body)
		c.Eq(verified.Version, still.Version)
		c.True(verified.VerifiedAt.Equal(*still.VerifiedAt))
		page, err = st.ListPendingMemories(h, recall.LifecyclePage{})
		c.NoError(err)
		c.Len(page.Pending, 1)
		c.Eq("proposal", page.Pending[0].PendingBody)
		_, err = st.RejectMemory(h, pendingProof(page.Pending[0]))
		c.NoError(err)
	}
}

func TestProtectedMemorySystemCannotMutateOrdinaryKeys(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	x := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorSystem, OwnerUserID: owner})
	live, err := st.PutMemory(h, owner, recall.Memory{Path: "p.q.r", Name: "rule", Body: "original"}, recall.PutOpts{})
	c.NoError(err)
	w := recall.Writer{}
	next := live
	next.Body = "changed"
	_, err = st.PutMemory(x, owner, next, recall.PutOpts{})
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.EditMemory(x, owner, live.Path, live.Name, live.Body, next.Body, w)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.AppendMemory(x, owner, live.Path, live.Name, "append", w)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.VerifyMemory(x, owner, live.Path, live.Name)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.MoveMemory(x, owner, live.Path, live.Name, live.Path, "moved", w, nil)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.CopyMemory(x, owner, live.Path, live.Name, live.Path, "copied", w)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	c.ErrorIs(st.DeleteMemory(x, owner, live.Path, live.Name), recall.ErrProtectedMemory)
	disp, err := st.DeleteMemoryWithReview(x, owner, live.Path, live.Name)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	c.Eq(recall.ReviewNone, disp)
	_, err = st.DeleteMemoryTree(x, owner, live.Path, new(int32(1)))
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.DeleteMemoriesByID(x, owner, []string{live.ID})
	c.ErrorIs(err, recall.ErrProtectedMemory)
	tx, err := st.pool.Begin(x)
	c.NoError(err)
	defer func() { _ = tx.Rollback(x) }()
	c.NoError(LockMemoryNamespace(x, tx, owner))
	_, err = st.PutMemoryTx(x, tx, owner, next, recall.PutOpts{})
	c.ErrorIs(err, recall.ErrProtectedMemory)
	var n int
	c.NoError(tx.QueryRow(x, `SELECT count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid`, owner).Scan(&n))
	c.Eq(1, n)
	still, err := st.InspectMemory(h, owner, live.Path, live.Name)
	c.NoError(err)
	c.EqDeep(live, still)
}

func TestProtectedMemoryUpsertConflictsWithLateProposalWithoutNamespaceLock(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner}
	m := recall.Memory{Path: "user.auto-load", Name: "race", Body: "proposal bytes"}
	errs := blockedMemoryWrites(t, st, func(ctx context.Context, tx pgx.Tx) error {
		if err := LockMemoryNamespace(ctx, tx, owner); err != nil {
			return err
		}
		_, err := st.PutMemoryTx(recall.WithActor(ctx, a), tx, owner, m, recall.PutOpts{})
		return err
	}, func(ctx context.Context) error {
		// Deliberately break the production caller precondition. The locked
		// SELECT cannot see the uncommitted insert. Only the real upsert
		// blocks on its unique key; releasing the blocker commits the proposal.
		return pgx.BeginTxFunc(ctx, st.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			candidate := m
			candidate.Body = "must not become live"
			_, err := st.PutMemoryTx(humanMemoryContext(ctx, owner), tx, owner, candidate, recall.PutOpts{})
			return err
		})
	})
	c.ErrorIs(errs[0], recall.ErrPendingLocked)
	page, err := st.ListPendingMemories(h, recall.LifecyclePage{})
	c.NoError(err)
	c.Len(page.Pending, 1)
	c.Eq("", page.Pending[0].LiveBody)
	c.Eq(m.Body, page.Pending[0].PendingBody)
}

func TestProtectedMemoryAgentBulkAndTreeDeleteLimits(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	child := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: owner, ChildID: "c_bulk"})
	put := func(path, name string) recall.Memory {
		m, err := st.PutMemory(h, owner, recall.Memory{Path: path, Name: name, Body: name}, recall.PutOpts{})
		c.NoError(err)
		return m
	}
	const deep = "p.q.r"
	var ids []string
	for i := range 26 {
		ids = append(ids, put(deep, fmt.Sprintf("row-%d", i)).ID)
	}
	shallow := put("projects.one", "ordinary")
	shallowOrdinaryOnly := put("p.shallow", "ordinary")
	instruction := put("projects.one.auto-load", "rule")
	anchor := put("projects.one", "identity")
	for _, tc := range []struct {
		ctx   context.Context
		path  string
		count int32
		want  error
	}{
		{child, deep, 26, recall.ErrProtectedMemory},
		{child, "p.q.empty", 0, recall.ErrProtectedMemory},
		{a, shallow.Path, 2, recall.ErrProtectedMemory},
		{a, shallowOrdinaryOnly.Path, 1, recall.ErrProtectedMemory},
		{a, instruction.Path, 1, recall.ErrProtectedMemory},
		{a, instruction.Path + ".empty", 0, recall.ErrProtectedMemory},
		{a, "shared.q.r", 0, recall.ErrReservedPath},
		{a, deep, 26, recall.ErrLifecycleConflict},
	} {
		result, err := st.DeleteMemoryTree(tc.ctx, owner, tc.path, &tc.count)
		c.ErrorIs(err, tc.want, tc.path)
		c.Eq(int32(0), result.Deleted)
	}
	for _, ctx := range []context.Context{a, child} {
		out, err := st.DeleteMemoriesByID(ctx, owner, ids)
		c.ErrorIs(err, recall.ErrLifecycleConflict)
		c.Len(out, 0)
		for _, protected := range []recall.Memory{instruction, anchor} {
			out, err = st.DeleteMemoriesByID(ctx, owner, []string{ids[0], protected.ID})
			c.ErrorIs(err, recall.ErrProtectedMemory, protected.Path)
			c.Len(out, 0)
		}
	}
	var stamps int
	c.NoError(st.pool.QueryRow(h, `SELECT count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid AND (deleted_at IS NOT NULL OR delete_batch_id IS NOT NULL OR pending_body IS NOT NULL)`, owner).Scan(&stamps))
	c.Eq(0, stamps, "refusals must leave every target live, unstamped and unproposed")
	keys, err := st.DeleteMemoriesByID(child, owner, ids[:25])
	c.NoError(err)
	c.Len(keys, 25)
	for i := range 24 {
		put(deep, fmt.Sprintf("tree-%d", i))
	}
	result, err := st.DeleteMemoryTree(a, owner, deep, new(int32(25)))
	c.NoError(err)
	c.Eq(int32(25), result.Deleted)
	for _, kind := range []recall.ActorKind{recall.ActorTopLevelAgent, recall.ActorChildAgent} {
		var batches, total int
		c.NoError(st.pool.QueryRow(h, `SELECT count(DISTINCT delete_batch_id),count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NOT NULL AND deleted_by_user=owner_user_id AND deleted_by_kind=$2`, owner, string(kind)).Scan(&batches, &total))
		c.Eq(1, batches)
		c.Eq(25, total)
	}
}
