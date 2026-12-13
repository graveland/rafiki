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
	"go.graveland.dev/rafiki/pkg/msg"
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
	op := compactops.Op{ChildID: uuid.NewString(), DaemonID: uuid.NewString(),
		ChildKind: "fundi", Handover: "my hand-over", HandoverSource: "memory", HandoverRef: "project.handover",
		PinsDigest: "digest", HeadNodeID: "head"}
	c.NoError(seedChild(ctx, pool, op))
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.child_compaction WHERE child_id = $1`, op.ChildID)
		c.NoError(err)
		_, err = pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id = $1`, op.ChildID)
		c.NoError(err)
	})
	return pool, compactopsdb.New(pool), op
}

func seedChild(ctx context.Context, pool *pgxpool.Pool, op compactops.Op) error {
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1, $2, $3, now(), 'idle')`, op.ChildID, op.ChildKind, op.DaemonID)
	return err
}

func TestCompactOpAdmitAdvanceAndRecover(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, s, input := fixture(t)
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
	got, ok, err := s.Open(ctx, input.ChildID)
	c.NoError(err)
	c.True(ok)
	c.EqDeep(op, got)
	_, err = s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseDraining, compactops.PhaseDone, compactops.Fields{})
	c.True(errors.Is(err, compactops.ErrPhase))
	boundary, session := "root", "session"
	done, err := s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone,
		compactops.Fields{BoundaryNodeID: &boundary, NewSessionID: &session})
	c.NoError(err)
	c.Eq(boundary, done.BoundaryNodeID)
	c.Eq(session, done.NewSessionID)
	c.True(!done.UpdatedAt.Before(op.UpdatedAt))
	_, ok, err = s.Open(ctx, input.ChildID)
	c.NoError(err)
	c.False(ok)
	retry := input
	retry.ID = op.ID
	got, err = s.Admit(ctx, retry)
	c.NoError(err)
	c.EqDeep(done, got)
	retry.ChildID = uuid.NewString()
	c.NoError(seedChild(ctx, pool, retry))
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id=$1`, retry.ChildID)
		c.NoError(err)
	})
	_, err = s.Admit(ctx, retry)
	c.True(errors.Is(err, compactops.ErrIDConflict))
	second, err := s.Admit(ctx, input)
	c.NoError(err)
	reason := "relaunch failed"
	failed, err := s.Advance(ctx, second.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseFailed, compactops.Fields{Error: &reason})
	c.NoError(err)
	c.Eq(reason, failed.Error)
	got, ok, err = s.Open(ctx, input.ChildID)
	c.NoError(err)
	c.True(ok)
	c.EqDeep(failed, got)
	ops, err := s.ForDaemon(ctx, input.DaemonID)
	c.NoError(err)
	c.EqDeep([]compactops.Op{failed}, ops)
	_, err = s.Admit(ctx, input)
	c.True(errors.Is(err, compactops.ErrBusy))
	input.ID = failed.ID
	got, err = s.Admit(ctx, input)
	c.NoError(err)
	c.EqDeep(failed, got)
	cancelled, ok, err := s.CancelOpen(ctx, input.ChildID, input.DaemonID, "killed")
	c.NoError(err)
	c.True(ok)
	c.Eq(compactops.PhaseCancelled, cancelled.Phase)
	got, err = s.Admit(ctx, input)
	c.NoError(err)
	c.EqDeep(cancelled, got)
	ops, err = s.ForDaemon(ctx, input.DaemonID)
	c.NoError(err)
	c.Eq(0, len(ops))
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
			_, err := s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone, compactops.Fields{})
			advanced <- err
		}()
		go func() {
			<-start
			_, ok, err := s.CancelOpen(ctx, input.ChildID, input.DaemonID, "killed")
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
	_, err = s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone, fields)
	c.True(errors.Is(err, compactops.ErrTimestamp))
	var first compactops.Op
	for i := range 2 {
		tx, err := pool.Begin(ctx)
		c.NoError(err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		x := txExec{Tx: tx}
		c.True(errors.Is(compactopsdb.AdvanceTx(ctx, x, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone, compactops.Fields{}), compactops.ErrTimestamp))
		zero := time.Time{}
		c.True(errors.Is(compactopsdb.AdvanceTx(ctx, x, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone, compactops.Fields{UpdatedAt: &zero}), compactops.ErrTimestamp))
		c.NoError(compactopsdb.AdvanceTx(ctx, x, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone, fields))
		c.True(errors.Is(compactopsdb.AdvanceTx(ctx, x, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone, fields), compactops.ErrPhase))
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

func TestCompactOpAdjacentAdvanceAndOwnershipTakeover(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, s, input := fixture(t)
	op, err := s.Admit(ctx, input)
	c.NoError(err)
	_, err = s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDraining, compactops.Fields{})
	c.NoError(err)
	newDaemon := uuid.NewString()
	_, err = pool.Exec(ctx, `UPDATE conversations.child SET daemon_id=$2 WHERE child_id=$1`, input.ChildID, newDaemon)
	c.NoError(err)
	_, err = s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseDraining, compactops.PhaseDone, compactops.Fields{})
	c.True(errors.Is(err, compactops.ErrPhase))
	tx, err := pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	stamp := op.UpdatedAt
	err = compactopsdb.AdvanceTx(ctx, txExec{tx}, op.ID, input.DaemonID, compactops.PhaseDraining, compactops.PhaseDone, compactops.Fields{UpdatedAt: &stamp})
	c.True(errors.Is(err, compactops.ErrPhase))
	c.NoError(tx.Rollback(ctx))
	_, ok, err := s.CancelOpen(ctx, input.ChildID, input.DaemonID, "stale daemon")
	c.NoError(err)
	c.False(ok)
	old, err := s.ForDaemon(ctx, input.DaemonID)
	c.NoError(err)
	c.Eq(0, len(old))
	recovered, err := s.ForDaemon(ctx, newDaemon)
	c.NoError(err)
	c.Eq(1, len(recovered))
	c.Eq(compactops.PhaseDraining, recovered[0].Phase)
	cancelled, ok, err := s.CancelOpen(ctx, input.ChildID, newDaemon, "killed")
	c.NoError(err)
	c.True(ok)
	c.Eq(compactops.PhaseCancelled, cancelled.Phase)
	c.Eq(newDaemon, cancelled.DaemonID)
}

func TestCompactOpDistinctIDsRace(t *testing.T) {
	c := assert.NewAborting(t)
	_, s, input := fixture(t)
	start, result := make(chan struct{}), make(chan error, 2)
	for range 2 {
		req := input
		req.ID = uuid.NewString()
		go func() { <-start; _, err := s.Admit(t.Context(), req); result <- err }()
	}
	close(start)
	a, b := <-result, <-result
	if a != nil {
		a, b = b, a
	}
	c.NoError(a)
	c.True(errors.Is(b, compactops.ErrBusy))
}

func TestCompactOpAmbiguousCommitUsesOriginalBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, s, input := fixture(t)
	var convID string
	c.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation (origin_entrypoint, driven_by) VALUES ('test','server') RETURNING id::text`).Scan(&convID))
	t.Cleanup(func() {
		bg := context.Background()
		_, err := pool.Exec(bg, `UPDATE conversations.conversation SET head_id=NULL WHERE id=$1`, convID)
		c.NoError(err)
		for range 3 {
			_, err = pool.Exec(bg, `DELETE FROM conversations.conversation_message m WHERE conversation_id=$1 AND NOT EXISTS (SELECT 1 FROM conversations.conversation_message n WHERE n.parent_id=m.id OR n.derived_from_id=m.id)`, convID)
			c.NoError(err)
		}
		_, err = pool.Exec(bg, `DELETE FROM conversations.conversation WHERE id=$1`, convID)
		c.NoError(err)
	})
	h := conv.NewStore(store.NewConvBackend(pool), conv.Options{}).Open(convID, conv.AsOwner())
	user := func(text string) conv.NewNode {
		return conv.NewNode{Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: text}}}}
	}
	initial, err := h.Append(ctx, conv.Append{FromHead: true, Nodes: []conv.NewNode{user("old head")}})
	c.NoError(err)
	input.HeadNodeID = initial.Nodes[0].ID
	op, err := s.Admit(ctx, input)
	c.NoError(err)
	_, err = s.DoneBoundary(ctx, op.ID, input.DaemonID)
	c.True(errors.Is(err, compactops.ErrPhase))
	stamp := op.UpdatedAt.Add(time.Second)
	appendClear := func() (conv.Result, error) {
		return h.Append(ctx, conv.Append{Root: conv.KindClear, DerivedFromHead: true,
			Nodes: []conv.NewNode{user("clear boundary"), user("handover for " + op.ID)},
			Finalize: func(ctx context.Context, x conv.TxExec, res conv.Result) error {
				return compactopsdb.AdvanceTx(ctx, x, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDone,
					compactops.Fields{UpdatedAt: &stamp, BoundaryNodeID: &res.Nodes[0].ID})
			},
		})
	}
	first, err := appendClear()
	c.NoError(err)
	// Model a committed response lost to the caller: a blind retry would
	// derive a new root from the new head. The lost CAS must roll that back.
	_, err = appendClear()
	c.True(errors.Is(err, compactops.ErrPhase))
	witness, err := s.DoneBoundary(ctx, op.ID, input.DaemonID)
	c.NoError(err)
	c.Eq(first.Nodes[0].ID, witness)
	roots, err := h.Roots(ctx)
	c.NoError(err)
	c.Eq(2, len(roots))
	var head string
	c.NoError(pool.QueryRow(ctx, `SELECT head_id::text FROM conversations.conversation WHERE id=$1`, convID).Scan(&head))
	c.Eq(first.Nodes[1].ID, head)
}

func TestCompactOpConcurrentAdoptionFencesStaleWriters(t *testing.T) {
	for _, action := range []string{"advance", "advance-tx", "cancel"} {
		t.Run(action, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			pool, s, input := fixture(t)
			op, err := s.Admit(ctx, input)
			c.NoError(err)
			adoption, err := pool.Begin(ctx)
			c.NoError(err)
			defer func() { _ = adoption.Rollback(ctx) }()
			var blocker int
			c.NoError(adoption.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blocker))
			next := uuid.NewString()
			// Execute the adoption UPDATE but withhold its commit while the stale
			// statement starts. A plain ownership read sees the previous daemon.
			_, err = adoption.Exec(ctx, `UPDATE conversations.child SET daemon_id=$2,
 labels=labels || jsonb_build_object('rafiki/daemon',$2::text),updated_at=now()
 WHERE child_id=$1 AND closed_at IS NULL`, input.ChildID, next)
			c.NoError(err)
			type outcome struct {
				err       error
				cancelled bool
			}
			result := make(chan outcome, 1)
			go func() {
				switch action {
				case "advance":
					_, err := s.Advance(ctx, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDraining, compactops.Fields{})
					result <- outcome{err: err}
				case "advance-tx":
					err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
						return compactopsdb.AdvanceTx(ctx, txExec{tx}, op.ID, input.DaemonID, compactops.PhaseAdmitted, compactops.PhaseDraining, compactops.Fields{UpdatedAt: &op.UpdatedAt})
					})
					result <- outcome{err: err}
				case "cancel":
					_, ok, err := s.CancelOpen(ctx, input.ChildID, input.DaemonID, "stale cancellation")
					result <- outcome{err: err, cancelled: ok}
				}
			}()
			// Observe an actual PostgreSQL row-lock wait, not a timing assumption.
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			for {
				var blocked bool
				c.NoError(pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
 AND query LIKE 'WITH owned_child AS MATERIALIZED (%' AND $1=ANY(pg_blocking_pids(pid)))`, blocker).Scan(&blocked))
				if blocked {
					break
				}
				select {
				case got := <-result:
					t.Fatalf("stale writer completed before adoption committed: %+v", got)
				case <-ctx.Done():
					t.Fatal("stale writer never waited for adoption")
				case <-tick.C:
				}
			}
			c.NoError(adoption.Commit(ctx))
			select {
			case got := <-result:
				if action == "cancel" {
					c.NoError(got.err)
					c.False(got.cancelled)
				} else {
					c.True(errors.Is(got.err, compactops.ErrPhase), "%v", got.err)
				}
			case <-ctx.Done():
				t.Fatal("stale writer did not complete")
			}
			still, ok, err := s.Open(ctx, input.ChildID)
			c.NoError(err)
			c.True(ok)
			c.EqDeep(op, still)
			_, ok, err = s.CancelOpen(ctx, input.ChildID, next, "new owner")
			c.NoError(err)
			c.True(ok)
		})
	}
}
