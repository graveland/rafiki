// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/schedules"
	"go.graveland.dev/rafiki/pkg/schedulesdb"
	"go.graveland.dev/rafiki/pkg/users"
)

func (c *Controller) validateChildAdoption(ctx context.Context, req protocol.SpawnRequest, owner users.Identity) error {
	from := req.AdoptChildrenFrom
	if c.pool == nil || c.forks == nil {
		return &connectapi.ControllerError{Code: protocol.ErrFailedPrecondition, Message: "child adoption requires a database"}
	}
	source, err := c.forkSource(ctx, from)
	if err != nil {
		return err
	}
	if source.OwnerUserID != owner.UserID || !c.mayRead(ctx, owner, "", source) {
		return notVisibleErr(from)
	}
	if req.Kind == protocol.KindScript {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "child adoption requires a fundi or claude destination"}
	}
	if req.ParentChildID != "" {
		if req.ParentChildID == from {
			return adoptionPrecondition(childstoredb.ErrAdoptCycle)
		}
		parents, err := c.ancestorsOf(ctx, req.ParentChildID)
		if err != nil {
			return err
		}
		if slices.Contains(parents, from) {
			return adoptionPrecondition(childstoredb.ErrAdoptCycle)
		}
	}
	return nil
}

func adoptionPrecondition(err error) error {
	return &connectapi.ControllerError{Code: protocol.ErrFailedPrecondition, Message: err.Error(), Err: err}
}

func spawnContinuityError(req protocol.SpawnRequest, childID string, err error) error {
	switch {
	case errors.Is(err, childstore.ErrNameTaken):
		return &connectapi.ControllerError{Code: protocol.ErrAlreadyExists, Message: "an adopted child would collide with a sibling name", Err: err}
	case errors.Is(err, childstoredb.ErrAdoptSource):
		return notVisibleErr(req.AdoptChildrenFrom)
	case errors.Is(err, childstoredb.ErrAdoptCycle), errors.Is(err, childstoredb.ErrAdoptRemote),
		errors.Is(err, childstoredb.ErrAdoptBridge), errors.Is(err, childstoredb.ErrAdoptNative), errors.Is(err, childstoredb.ErrAdoptSandbox):
		return adoptionPrecondition(err)
	}
	return &connectapi.ControllerError{Code: protocol.ErrSpawnFailed,
		Message: fmt.Sprintf("spawn %s: could not transfer switch state", childID), Err: err}
}

func (c *Controller) commitSpawnContinuity(ctx context.Context, req protocol.SpawnRequest, childID string) ([]schedules.Job, []string, error) {
	if req.AdoptChildrenFrom == "" {
		moved, err := c.moveSpawnSchedules(ctx, req.CarrySchedulesFrom, childID)
		return moved, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	tx, err := c.pool.Begin(work)
	if err != nil {
		return nil, nil, fmt.Errorf("begin switch transaction: %w", err)
	}
	defer tx.Rollback(work) //nolint:errcheck // no-op after commit
	changes, err := childstoredb.AdoptChildrenTx(work, tx, req.AdoptChildrenFrom, childID, c.daemonID)
	if err != nil {
		return nil, nil, err
	}
	var moved []schedules.Job
	if req.CarrySchedulesFrom != "" {
		moved, err = schedulesdb.MoveTx(work, tx, req.CarrySchedulesFrom, childID)
		if err != nil {
			return nil, nil, err
		}
	}
	if err := tx.Commit(work); err != nil {
		var serverError *pgconn.PgError
		if errors.Is(err, pgx.ErrTxCommitRollback) || errors.As(err, &serverError) || pgconn.SafeToRetry(err) {
			return nil, nil, fmt.Errorf("commit switch transaction: %w", err)
		}
		if len(changes) != 0 {
			// Read a direct member from a new transaction after the old writer
			// releases it. A direct edge witnesses the whole atomic transaction.
			witness := changes[slices.IndexFunc(changes, func(row childstoredb.AdoptedChild) bool { return row.Parent == childID })]
			observed, readErr := c.readAdoptionWitness(ctx, witness.ID, childID, req.AdoptChildrenFrom)
			if readErr == nil && !observed {
				return nil, nil, fmt.Errorf("switch transaction did not commit: %w", err)
			}
			if readErr != nil {
				c.reconcileAdoption(req.AdoptChildrenFrom, childID, witness.ID, changes)
				return moved, nil, fmt.Errorf("%w: %w", schedules.ErrMoveUncertain, err)
			}
		} else if len(moved) != 0 {
			return moved, nil, fmt.Errorf("%w: %w", schedules.ErrMoveUncertain, err)
		}
	}
	return moved, c.applyAdoptedChildren(work, req.AdoptChildrenFrom, childID, changes), nil
}

func (c *Controller) readAdoptionWitness(ctx context.Context, id, dest, source string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var parent string
	if err := c.pool.QueryRow(ctx, `SELECT parent_id FROM conversations.child WHERE child_id=$1 FOR SHARE`, id).Scan(&parent); err != nil {
		return false, err
	}
	switch parent {
	case dest:
		return true, nil
	case source:
		return false, nil
	default:
		return false, errors.New("adoption witness no longer names either endpoint")
	}
}

func (c *Controller) reconcileAdoption(source, dest, witness string, changes []childstoredb.AdoptedChild) {
	c.at("reconcile-adoption:"+dest, c.now().Add(time.Second), func() {
		c.lineageBirth.Lock()
		defer c.lineageBirth.Unlock()
		ctx := c.controlContext()
		committed, err := c.readAdoptionWitness(ctx, witness, dest, source)
		if err != nil {
			slog.Warn("adoption: commit still unconfirmed", "childId", dest, "error", err)
			c.reconcileAdoption(source, dest, witness, changes)
			return
		}
		if !committed {
			return
		}
		ids := c.applyAdoptedChildren(ctx, source, dest, changes)
		if snap, ok := c.st.Get(dest); ok {
			c.publishSpawnLineage(dest, snap.Labels[childstore.LabelParent], snap.Name, snap.Kind, ids)
		}
	})
}

func (c *Controller) applyAdoptedChildren(ctx context.Context, source, dest string, changes []childstoredb.AdoptedChild) []string {
	if len(changes) == 0 {
		return nil
	}
	var direct []string
	for _, row := range changes {
		// A concurrently closed row may have left memory after commit; do not
		// revive it. The durable mutation is already complete in one write.
		_, _ = c.st.SetLabels(row.ID, map[string]string{childstore.LabelParent: row.Parent, childstore.LabelRoot: row.Root}, nil)
		if row.Parent == dest {
			direct = append(direct, row.ID)
		}
	}
	budgetCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budgetSweepTimeout)
	c.sweepBudgets(budgetCtx)
	cancel()
	for _, id := range direct {
		c.releaseHeldSchedules(id)
		c.releaseHeldInbox(id)
		c.refreshDisplayState(id)
	}
	c.refreshDisplayState(source)
	c.refreshDisplayState(dest)
	return direct
}
