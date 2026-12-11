// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// The tool passes its daemon-bound recall binding, not any actor in the
// arguments. This is the same ingress attribution as an ordinary memory put.
func (b *recallBinding) BindTaskResolutionActor(ctx context.Context) context.Context {
	return b.bindActor(ctx)
}

type taskResolutionStore struct {
	tasks.Store
	db     *tasksdb.PostgresStore
	c      *Controller
	child  string
	notify func(tasks.Notice)
}

var _ tasks.ResolutionWriter = taskResolutionStore{}

func (s taskResolutionStore) UpdateTaskResolution(ctx context.Context, l tasks.Ledger, changes []tasks.ResolutionChange) ([]tasks.Task, error) {
	var observe func(context.Context, []recall.Memory)
	// A child's resolution body becomes a memory row that is never deleted, so
	// it is refused when it carries one of the child's owner's secret values.
	// A user's own resolution is not checked: the value is theirs, and memory
	// is where they may keep it.
	childCaller := recall.ActorFromContext(ctx).Kind == recall.ActorChildAgent
	for _, ch := range changes {
		if ch.Resolution == nil {
			continue
		}
		a := recall.ActorFromContext(ctx)
		if a.OwnerUserID == "" || a.OwnerUserID != l.OwnerUserID || a.ChildID != s.child {
			return nil, recall.ErrNoOwner
		}
		if s.c.recall == nil || s.c.recall.render == nil {
			return nil, connectapi.ErrMemoryGuardUnavailable
		}
		var ok bool
		observe, ok = recall.EnlistedMemoryObserver(s.c.recall.st)
		if !ok {
			return nil, connectapi.ErrMemoryGuardUnavailable
		}
		break
	}
	var committed []recall.Memory
	positions := make(map[string]int)
	rows, err := s.db.UpdateWithResolution(ctx, l, changes, func(tx pgx.Tx, t tasks.Task, body string) error {
		// The refusal is inside the transaction on purpose: a rejected body
		// rolls back the task rows too, so a refusal persists nothing at all.
		if childCaller {
			if err := s.c.refuseSecretInput(l.OwnerUserID, body); err != nil {
				return err
			}
		}
		m, err := s.c.recall.render.PutMemoryTx(ctx, tx, l.OwnerUserID, recall.Memory{Path: l.Scope + ".tasks." + t.Handle + ".resolution", Body: body}, recall.PutOpts{Writer: actorMemoryWriter(ctx)})
		if err == nil {
			if i, ok := positions[m.ID]; ok {
				if !m.Unchanged {
					committed[i] = m
				}
			} else {
				positions[m.ID] = len(committed)
				committed = append(committed, m)
			}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if observe != nil {
		observe(ctx, committed)
	}
	if len(rows) > 0 {
		s.notify(tasks.Notice{Kind: tasks.NoticeUpdated, Ledger: l, Tasks: rows})
	}
	return rows, nil
}
