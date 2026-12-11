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

// refuseChildResolution refuses a CHILD's resolution body when it carries one of
// that child's owner's secret values, and accepts it otherwise. The owner is the
// bound ACTOR's, never the ledger's: the two must match before a write runs (see
// the gate in UpdateTaskResolution), and the design names the calling child as
// the identity whose values it may leak. A user caller is never refused.
func (s taskResolutionStore) refuseChildResolution(actor recall.Actor, body string) error {
	if actor.Kind != recall.ActorChildAgent {
		return nil
	}
	return s.c.refuseSecretInput(actor.OwnerUserID, body)
}

func (s taskResolutionStore) UpdateTaskResolution(ctx context.Context, l tasks.Ledger, changes []tasks.ResolutionChange) ([]tasks.Task, error) {
	var observe func(context.Context, []recall.Memory)
	// The bound actor decides both the authority gate below and whose secret
	// set a resolution body is checked against (refuseChildResolution).
	actor := recall.ActorFromContext(ctx)
	for _, ch := range changes {
		if ch.Resolution == nil {
			continue
		}
		if actor.OwnerUserID == "" || actor.OwnerUserID != l.OwnerUserID || actor.ChildID != s.child {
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
		if err := s.refuseChildResolution(actor, body); err != nil {
			return err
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
