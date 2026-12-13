// SPDX-License-Identifier: Apache-2.0

package compactopsdb_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/store"
)

func fixture(t *testing.T) (*pgxpool.Pool, *compactopsdb.Store, compactops.Op) {
	t.Helper()
	c := assert.NewAborting(t)
	ctx := t.Context()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(ctx, dsn)
	c.NoError(err)
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(ctx, pool))
	op := compactops.Op{ChildID: uuid.NewString(), OwnerUserID: "owner", DaemonID: uuid.NewString(),
		ChildKind: "fundi", Handover: "my hand-over", HandoverSource: "memory", HandoverRef: "project.handover",
		PinsDigest: "digest", HeadNodeID: "head"}
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.child_compaction WHERE child_id = $1`, op.ChildID)
		c.NoError(err)
	})
	return pool, compactopsdb.New(pool), op
}

func TestCompactOpAdmitAdvanceAndRecover(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	_, s, input := fixture(t)
	op, err := s.Admit(ctx, input)
	c.NoError(err)
	c.True(strings.HasPrefix(op.ID, "cop_"))
	id, err := uuid.Parse(strings.TrimPrefix(op.ID, "cop_"))
	c.NoError(err)
	c.Eq(uuid.Version(7), id.Version())
	c.Eq(compactops.PhaseAdmitted, op.Phase)
	c.True(!op.CreatedAt.IsZero())
	c.True(op.CreatedAt.Equal(op.UpdatedAt))
	c.Eq(input.HandoverRef, op.HandoverRef)
	c.Eq(input.PinsDigest, op.PinsDigest)
	c.Eq(input.HeadNodeID, op.HeadNodeID)
	_, err = s.Admit(ctx, input)
	c.True(errors.Is(err, compactops.ErrBusy))
	got, ok, err := s.Unfinished(ctx, input.ChildID)
	c.NoError(err)
	c.True(ok)
	c.EqDeep(op, got)
	_, err = s.Advance(ctx, op.ID, compactops.PhaseDraining, compactops.PhaseDone, compactops.Fields{})
	c.True(errors.Is(err, compactops.ErrPhase))
	boundary, session := "root", "session"
	done, err := s.Advance(ctx, op.ID, compactops.PhaseAdmitted, compactops.PhaseDone,
		compactops.Fields{BoundaryNodeID: &boundary, NewSessionID: &session})
	c.NoError(err)
	c.Eq(boundary, done.BoundaryNodeID)
	c.Eq(session, done.NewSessionID)
	c.True(!done.UpdatedAt.Before(op.UpdatedAt))
	_, ok, err = s.Unfinished(ctx, input.ChildID)
	c.NoError(err)
	c.False(ok)
	retry := input
	retry.ID = op.ID
	got, err = s.Admit(ctx, retry)
	c.NoError(err)
	c.EqDeep(done, got)
	retry.OwnerUserID = "other-owner"
	_, err = s.Admit(ctx, retry)
	c.True(errors.Is(err, compactops.ErrBusy))
	second, err := s.Admit(ctx, input)
	c.NoError(err)
	ops, err := s.ForDaemon(ctx, input.DaemonID)
	c.NoError(err)
	c.EqDeep([]compactops.Op{second}, ops)
	otherDaemon := uuid.NewString()
	reason := "relaunch failed"
	failed, err := s.Advance(ctx, second.ID, compactops.PhaseAdmitted, compactops.PhaseFailed,
		compactops.Fields{Error: &reason, DaemonID: &otherDaemon})
	c.NoError(err)
	c.Eq(reason, failed.Error)
	ops, err = s.ForDaemon(ctx, input.DaemonID)
	c.NoError(err)
	c.Eq(0, len(ops))
	ops, err = s.ForDaemon(ctx, otherDaemon)
	c.NoError(err)
	c.EqDeep([]compactops.Op{failed}, ops)
	_, err = s.Get(ctx, "missing_"+op.ID)
	c.True(errors.Is(err, compactops.ErrNotFound))
}

func TestCompactOpCancelRacesAdvance(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	_, s, input := fixture(t)
	for range 8 {
		op, err := s.Admit(ctx, input)
		c.NoError(err)
		start := make(chan struct{})
		advanced := make(chan error, 1)
		type cancellation struct {
			won bool
			err error
		}
		cancelled := make(chan cancellation, 1)
		go func() {
			<-start
			_, err := s.Advance(ctx, op.ID, compactops.PhaseAdmitted, compactops.PhaseDone, compactops.Fields{})
			advanced <- err
		}()
		go func() {
			<-start
			_, ok, err := s.CancelUnfinished(ctx, input.ChildID, "killed")
			cancelled <- cancellation{ok, err}
		}()
		close(start)
		advanceErr := <-advanced
		cancel := <-cancelled
		c.NoError(cancel.err)
		got, err := s.Get(ctx, op.ID)
		c.NoError(err)
		if cancel.won {
			c.True(errors.Is(advanceErr, compactops.ErrPhase))
			c.Eq(compactops.PhaseCancelled, got.Phase)
			c.Eq("killed", got.Error)
		} else {
			c.NoError(advanceErr)
			c.Eq(compactops.PhaseDone, got.Phase)
		}
	}
}

type txExec struct{ pgx.Tx }

func (x txExec) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := x.Tx.Exec(ctx, sql, args...)
	return tag.RowsAffected(), err
}

var _ conv.TxExec = txExec{}

func TestCompactOpAdvanceTxDeterministic(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, s, input := fixture(t)
	op, err := s.Admit(ctx, input)
	c.NoError(err)
	at := op.UpdatedAt.Add(time.Minute)
	root := "root"
	fields := compactops.Fields{BoundaryNodeID: &root, UpdatedAt: &at}
	var first compactops.Op
	for i := range 2 {
		tx, err := pool.Begin(ctx)
		c.NoError(err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		x := txExec{Tx: tx}
		c.NoError(compactopsdb.AdvanceTx(ctx, x, op.ID, compactops.PhaseAdmitted, compactops.PhaseDone, fields))
		c.True(errors.Is(compactopsdb.AdvanceTx(ctx, x, op.ID, compactops.PhaseAdmitted, compactops.PhaseDone, fields), compactops.ErrPhase))
		var got compactops.Op
		c.NoError(tx.QueryRow(ctx, `SELECT phase, boundary_node_id, updated_at FROM conversations.child_compaction WHERE id = $1`, op.ID).
			Scan(&got.Phase, &got.BoundaryNodeID, &got.UpdatedAt))
		c.True(at.Equal(got.UpdatedAt))
		c.Eq(root, got.BoundaryNodeID)
		c.Eq(compactops.PhaseDone, got.Phase)
		if i == 0 {
			first = got
			c.NoError(tx.Rollback(ctx)) // Replay the hook after a rolled-back transaction.
			continue
		}
		c.EqDeep(first, got)
		c.NoError(tx.Commit(ctx))
	}
	got, err := s.Get(ctx, op.ID)
	c.NoError(err)
	c.Eq(first.Phase, got.Phase)
	c.Eq(first.BoundaryNodeID, got.BoundaryNodeID)
	c.True(first.UpdatedAt.Equal(got.UpdatedAt))
}

func TestCompactOpConcurrentAdmit(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	_, s, input := fixture(t)
	start := make(chan struct{})
	type result struct {
		op  compactops.Op
		err error
	}
	results := make(chan result, 2)
	// A retried request races its first delivery. Both callers get the same op.
	input.ID = "cop_" + uuid.Must(uuid.NewV7()).String()
	for range 2 {
		go func() {
			<-start
			op, err := s.Admit(ctx, input)
			results <- result{op, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	c.NoError(first.err)
	c.NoError(second.err)
	c.EqDeep(first.op, second.op)
}
