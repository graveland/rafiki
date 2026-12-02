// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasksdb"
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
		got, err := read(a, owner, m.Path, m.Name)
		c.ErrorIs(err, recall.ErrProtectedMemory)
		c.Eq("", got.ID)
		_, err = read(foreign, owner, m.Path, m.Name)
		c.ErrorIs(err, recall.ErrNoOwner)
	}
	for _, read := range []func(context.Context, string, string) (recall.Memory, error){st.MemoryByID, st.InspectMemoryByID} {
		got, err := read(a, owner, m.ID)
		c.ErrorIs(err, recall.ErrNotFound)
		c.Eq("", got.ID)
		c.Eq("", got.Body)
		c.Len(got.Meta, 0)
		_, err = read(foreign, owner, m.ID)
		c.ErrorIs(err, recall.ErrNoOwner)
		_, err = read(foreign, owner, ordinary.ID)
		c.ErrorIs(err, recall.ErrNoOwner)
		got, err = read(a, owner, ordinary.ID)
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

func TestProtectedMemoryPublicReadsFailClosed(t *testing.T) {
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	m, err := st.PutMemory(h, owner, recall.Memory{Path: "ordinary", Name: "note", Body: "fixture"}, recall.PutOpts{})
	assert.NewAborting(t).NoError(err)
	q := recall.SearchQuery{Text: "fixture", MemoryOwner: owner}
	for _, tc := range []struct {
		name  string
		actor recall.Actor
		want  error
	}{
		{"unbound", recall.Actor{}, recall.ErrNoOwner},
		{"foreign", recall.Actor{Kind: recall.ActorHuman, OwnerUserID: insertUser(t, st.pool, "foreign-public-reader")}, recall.ErrNoOwner},
		{"unknown kind", recall.Actor{Kind: "bogus", OwnerUserID: owner}, recall.ErrNoOwner},
		{"child missing id", recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: owner}, recall.ErrProtectedMemory},
		{"human with child id", recall.Actor{Kind: recall.ActorHuman, OwnerUserID: owner, ChildID: "c_forged"}, recall.ErrProtectedMemory},
		{"system", recall.Actor{Kind: recall.ActorSystem, OwnerUserID: owner}, recall.ErrProtectedMemory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx := t.Context()
			if tc.actor.Kind != recall.ActorInvalid {
				ctx = recall.WithActor(ctx, tc.actor)
			}
			for _, read := range []func(context.Context, string, string, string) (recall.Memory, error){st.GetMemory, st.InspectMemory} {
				out, err := read(ctx, owner, m.Path, m.Name)
				ck.ErrorIs(err, tc.want)
				ck.Eq("", out.ID)
			}
			for _, read := range []func(context.Context, string, string) (recall.Memory, error){st.MemoryByID, st.InspectMemoryByID} {
				out, err := read(ctx, owner, m.ID)
				ck.ErrorIs(err, tc.want)
				ck.Eq("", out.ID)
			}
			_, err := st.SearchBM25(ctx, q, recall.SourceMemory)
			ck.ErrorIs(err, tc.want)
			_, err = st.SearchVector(ctx, q, recall.SourceMemory, "fixture", []float32{1})
			ck.ErrorIs(err, tc.want)
			_, err = st.MemoryTree(ctx, owner, "ordinary", recall.TreeOpts{})
			ck.ErrorIs(err, tc.want)
			_, _, err = st.MemoryTreeOutline(ctx, owner, "ordinary", 0)
			ck.ErrorIs(err, tc.want)
			_, err = st.MemoryPaths(ctx, owner, "ordinary", 0)
			ck.ErrorIs(err, tc.want)
			_, err = st.MemoryPathsPage(ctx, owner, "ordinary", recall.PathsOpts{Children: true})
			ck.ErrorIs(err, tc.want)
		})
	}
}

func TestProtectedMemoryGuardedRowTimeoutReleasesNamespace(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	hardDeadline, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	writeCtx := humanMemoryContext(hardDeadline, owner)
	first := recall.Memory{Path: "p", Name: "held", Body: "original"}
	_, err := st.PutMemory(writeCtx, owner, first, recall.PutOpts{})
	ck.NoError(err)
	blocker, err := st.pool.Begin(hardDeadline)
	ck.NoError(err)
	defer func() { _ = blocker.Rollback(context.Background()) }()
	_, err = blocker.Exec(hardDeadline, `SELECT id FROM conversations.memory WHERE owner_user_id=$1 AND name='held' FOR UPDATE`, owner)
	ck.NoError(err)
	done := make(chan error, 1)
	go func() {
		_, err := st.AppendMemory(writeCtx, owner, first.Path, first.Name, " do not commit", recall.Writer{})
		done <- err
	}()
	// The blocker can see the guarded writer waiting on its row and already
	// holding an advisory lock. Never release the blocker to make the test pass.
	for {
		var waiting bool
		ck.NoError(blocker.QueryRow(hardDeadline, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("writer ended before SQL contention barrier: %v", err)
		case <-hardDeadline.Done():
			t.Fatal("writer did not reach row lock")
		case <-time.After(10 * time.Millisecond):
		}
	}
	select {
	case err = <-done:
		ck.ErrorIs(err, recall.ErrMemoryWriteTimeout)
		ck.Eq(recall.ErrMemoryWriteTimeout.Error(), err.Error())
	case <-hardDeadline.Done():
		t.Fatal("server failed to bound row wait")
	}
	var before string
	ck.NoError(blocker.QueryRow(hardDeadline, `SELECT body FROM conversations.memory WHERE owner_user_id=$1 AND name='held'`, owner).Scan(&before))
	ck.Eq(first.Body, before)
	progress, progressCancel := context.WithTimeout(writeCtx, 2*time.Second)
	defer progressCancel()
	_, err = st.PutMemory(progress, owner, recall.Memory{Path: "p", Name: "other", Body: "progress"}, recall.PutOpts{})
	ck.NoError(err, "same owner can write a different row while blocker still holds the first")
	// The statement setting applies for external/enlisted callers too and is
	// local to the transaction, not carried into the next use of the connection.
	conn, err := st.pool.Acquire(hardDeadline)
	ck.NoError(err)
	defer conn.Release()
	var beforeStmt, beforeLock string
	ck.NoError(conn.QueryRow(hardDeadline, `SELECT current_setting('statement_timeout'), current_setting('lock_timeout')`).Scan(&beforeStmt, &beforeLock))
	tx, err := conn.Begin(hardDeadline)
	ck.NoError(err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	ck.NoError(LockMemoryNamespace(hardDeadline, tx, owner))
	var stmt, lock bool
	ck.NoError(tx.QueryRow(hardDeadline, `SELECT current_setting('statement_timeout')::interval = interval '15s', current_setting('lock_timeout')::interval = interval '5s'`).Scan(&stmt, &lock))
	ck.True(stmt)
	ck.True(lock)
	ck.NoError(tx.Rollback(hardDeadline))
	var afterStmt, afterLock string
	ck.NoError(conn.QueryRow(hardDeadline, `SELECT current_setting('statement_timeout'), current_setting('lock_timeout')`).Scan(&afterStmt, &afterLock))
	ck.Eq(beforeStmt, afterStmt)
	ck.Eq(beforeLock, afterLock)
}

func TestProtectedMemoryTimeoutClassification(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, state := range []string{"55P03", "57014"} {
		err := fmt.Errorf("fixture: %w", &pgconn.PgError{Code: state, Message: "private SQL at private.host"})
		ck.Eq(recall.ErrMemoryWriteTimeout, MapGuardedMemoryError(t.Context(), err))
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		ck.Eq(context.Canceled, MapGuardedMemoryError(canceled, err))
		elapsed, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer stop()
		ck.Eq(context.DeadlineExceeded, MapGuardedMemoryError(elapsed, err))
		ck.Eq(recall.ErrMemoryWriteTimeout, tasksdb.MapMemoryNamespaceWaitError(t.Context(), elapsed, fmt.Errorf("private host: %w", context.DeadlineExceeded)))
		ck.Eq(context.DeadlineExceeded, tasksdb.MapMemoryNamespaceWaitError(elapsed, elapsed, context.DeadlineExceeded))
	}
	ck.True(errors.Is(MapGuardedMemoryError(t.Context(), fmt.Errorf("private host: %w", context.Canceled)), context.Canceled))
	unknown := &pgconn.PgError{Code: "08006", Message: "lost connection during commit"}
	ck.Eq(error(unknown), MapGuardedMemoryError(t.Context(), unknown), "ambiguous commit must not be treated as a safe retry")
}
