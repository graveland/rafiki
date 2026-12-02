// SPDX-License-Identifier: Apache-2.0

package tasksdb

import (
	"context"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

// RenameMember is the task row evidence collected under the owner lock. The
// translated scopes are injective, and an empty destination means none of the
// handle, alias or sibling ordinal uniqueness domains can collide there.
type RenameMember struct {
	ID, Scope, Handle, Name, Content string
	Revision                         int64
}

// PlanRenameTx reads both endpoints under the caller's owner lock, then takes
// all participating old/new ledger locks in lexical order. No task row locks
// are taken until the caller combines the task IDs with the memory IDs.
func PlanRenameTx(ctx context.Context, tx pgx.Tx, owner, source, destination string, limit int) (list []RenameMember, occupied bool, err error) {
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.tasks WHERE owner_user_id=$1::uuid AND scope <@ $2::ltree)`, owner, destination).Scan(&occupied); err != nil || occupied {
		return
	}
	var fetchLimit *int
	if limit >= 0 {
		fetchLimit = new(limit + 1)
	}
	rows, err := tx.Query(ctx, `SELECT id::text,scope::text,handle::text,coalesce(name,''),content,move_revision FROM conversations.tasks WHERE owner_user_id=$1::uuid AND scope <@ $2::ltree ORDER BY id LIMIT $3`, owner, source, fetchLimit)
	if err != nil {
		return nil, false, err
	}
	list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[RenameMember])
	if err != nil || (limit >= 0 && len(list) > limit) {
		return
	}
	scopes := []string{source, destination}
	for _, m := range list {
		next := destination + strings.TrimPrefix(m.Scope, source)
		if err = recall.ValidLedgerScope(next); err != nil {
			return
		}
		scopes = append(scopes, m.Scope, next)
	}
	err = LockLedgers(ctx, tx, owner, scopes...)
	return
}

type NamespaceRow struct {
	ID   string
	Task bool
}

// LockNamespaceRows takes task and memory locks in one UUID order. Call only
// with the owner and all participating ledger locks already held.
func LockNamespaceRows(ctx context.Context, tx pgx.Tx, owner string, rows []NamespaceRow) error {
	slices.SortFunc(rows, func(a, b NamespaceRow) int {
		if n := strings.Compare(a.ID, b.ID); n != 0 {
			return n
		}
		if a.Task == b.Task {
			return 0
		}
		if a.Task {
			return 1
		}
		return -1
	})
	for _, r := range slices.Compact(rows) {
		rel := "memory"
		if r.Task {
			rel = "tasks"
		}
		var id string
		err := tx.QueryRow(ctx, `SELECT id::text FROM conversations.`+rel+` WHERE owner_user_id=$1::uuid AND id=$2::uuid FOR UPDATE`, owner, r.ID).Scan(&id)
		if err != nil {
			return err
		}
	}
	return nil
}

// RenameScopeTx updates one enlisted member and returns its new actual revision.
func RenameScopeTx(ctx context.Context, tx pgx.Tx, owner string, m RenameMember, next string) (int64, error) {
	var revision int64
	err := tx.QueryRow(ctx, `UPDATE conversations.tasks SET scope=$4::ltree,updated_at=clock_timestamp()
 WHERE owner_user_id=$1::uuid AND id=$2::uuid AND move_revision=$3 RETURNING move_revision`, owner, m.ID, m.Revision, next).Scan(&revision)
	return revision, nameError(err)
}

// ResolutionFunc enlists the memory upsert in the same transaction. The
// callback must not begin a transaction, use a pool, or publish notices.
type ResolutionFunc func(pgx.Tx, tasks.Task, string) error

func (ps *PostgresStore) UpdateWithResolution(ctx context.Context, l tasks.Ledger, changes []tasks.ResolutionChange, save ResolutionFunc) ([]tasks.Task, error) {
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) ([]tasks.Task, error) {
		targets := make([]tasks.Task, len(changes))
		rows := make([]NamespaceRow, 0, len(changes)*2)
		for i, ch := range changes {
			if ch.Status != nil && !ch.Status.UserSettable() {
				return nil, tasks.ErrInvalidStatus
			}
			if ch.Name != nil && *ch.Name != "" && !tasks.ValidName(*ch.Name) {
				return nil, tasks.ErrBadName
			}
			t, err := resolve(ctx, tx, l, ch.Ref)
			if err != nil {
				return nil, err
			}
			targets[i] = t
			rows = append(rows, NamespaceRow{ID: t.ID, Task: true})
			if ch.Resolution != nil {
				if l.OwnerUserID == "" || save == nil {
					return nil, recall.ErrNoOwner
				}
				if err := recall.ValidLedgerScope(l.Scope); err != nil {
					return nil, err
				}
				if ch.Status != nil && *ch.Status != tasks.StatusCompleted {
					return nil, tasks.ErrInvalidStatus
				}
				var id *string
				if err := tx.QueryRow(ctx, `SELECT (SELECT id::text FROM conversations.memory WHERE owner_user_id=$1::uuid AND path=$2::ltree AND name='resolution' AND deleted_at IS NULL)`, l.OwnerUserID, l.Scope+".tasks."+t.Handle).Scan(&id); err != nil {
					return nil, err
				}
				if id != nil {
					rows = append(rows, NamespaceRow{ID: *id})
				}
			}
		}
		if l.OwnerUserID == "" {
			ids := make([]string, 0, len(targets))
			for _, t := range targets {
				ids = append(ids, t.ID)
			}
			if err := lockRows(ctx, tx, ids); err != nil {
				return nil, err
			}
		} else if err := LockNamespaceRows(ctx, tx, l.OwnerUserID, rows); err != nil {
			return nil, err
		}
		saved := make(map[string]tasks.Task, len(targets))
		for i, ch := range changes {
			t := targets[i]
			if ch.Resolution != nil {
				if err := save(tx, t, *ch.Resolution); err != nil {
					return nil, err
				}
			}
			if ch.Name == nil && ch.Status == nil {
				continue
			}
			t, err := scanTask(tx.QueryRow(ctx, `UPDATE `+table+` SET updated_at=clock_timestamp(),status=coalesce($2,status),name=CASE WHEN $3::text IS NULL THEN name ELSE nullif($3,'') END WHERE id=$1 RETURNING `+columns, t.ID, ch.Status, ch.Name))
			if err != nil {
				return nil, nameError(err)
			}
			saved[t.ID] = t
		}
		out := make([]tasks.Task, 0, len(saved))
		for _, t := range saved {
			out = append(out, t)
		}
		tasks.SortTasks(out)
		return out, nil
	})
}
