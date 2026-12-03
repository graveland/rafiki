// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func lifecycleHuman(ctx context.Context) (recall.Actor, error) {
	a := recall.ActorFromContext(ctx)
	if !a.NamedHuman() {
		return a, recall.ErrProtectedMemory
	}
	return memoryMutationActor(ctx, a.OwnerUserID)
}

type trashCursor struct {
	Owner, Batch string
	ID           uuid.UUID
}

func (s *Store) ListMemoryTrash(ctx context.Context, q recall.MemoryTrashQuery) (recall.MemoryTrashPage, error) {
	a, err := lifecycleHuman(ctx)
	if err != nil {
		return recall.MemoryTrashPage{}, err
	}
	var batch *uuid.UUID
	if q.BatchID != "" {
		u, e := uuid.Parse(q.BatchID)
		if e != nil || u == uuid.Nil {
			return recall.MemoryTrashPage{}, recall.ErrNotFound
		}
		batch = &u
		q.BatchID = u.String()
	}
	limit := q.Limit
	if limit == 0 {
		limit = recall.MaxMemoryLifecyclePage
	}
	seek := trashCursor{Owner: a.OwnerUserID, Batch: q.BatchID}
	if limit < 1 || limit > recall.MaxMemoryLifecyclePage || len(q.PageToken) > 4096 {
		return recall.MemoryTrashPage{}, recall.ErrTreePage
	}
	if q.PageToken != "" {
		bytes, e := base64.RawURLEncoding.DecodeString(q.PageToken)
		if e != nil || json.Unmarshal(bytes, &seek) != nil || seek.Owner != a.OwnerUserID || seek.Batch != q.BatchID || seek.ID == uuid.Nil {
			return recall.MemoryTrashPage{}, recall.ErrTreePage
		}
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text,path::text,name,coalesce(delete_batch_id::text,''),deleted_at,coalesce(deleted_by_kind,''),coalesce(deleted_by_user::text,''),moved_to_memory_id IS NOT NULL
 FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NOT NULL AND delete_batch_id IS NOT NULL AND restored_to_memory_id IS NULL AND ($2::uuid IS NULL OR delete_batch_id=$2) AND id>$3 ORDER BY id LIMIT $4`, a.OwnerUserID, batch, seek.ID, limit+1)
	if err != nil {
		return recall.MemoryTrashPage{}, err
	}
	defer rows.Close()
	var out recall.MemoryTrashPage
	for rows.Next() {
		if len(out.Entries) == limit {
			seek.ID = uuid.MustParse(out.Entries[limit-1].ID)
			bytes, _ := json.Marshal(seek)
			out.NextPageToken = base64.RawURLEncoding.EncodeToString(bytes)
			break
		}
		var r recall.MemoryTrashEntry
		if err := rows.Scan(&r.ID, &r.Path, &r.Name, &r.BatchID, &r.DeletedAt, &r.DeletedBy.Kind, &r.DeletedBy.OwnerUserID, &r.MoveTombstone); err != nil {
			return recall.MemoryTrashPage{}, err
		}
		out.Entries = append(out.Entries, r)
	}
	return out, rows.Err()
}

type lifecycleMemory struct {
	lockedMemory
	movedTo, batch string
	rekey          bool
}

func scanLifecycleMemory(row pgx.CollectableRow) (m lifecycleMemory, err error) {
	err = row.Scan(append(memoryScanDest(&m.Memory), &m.pending, &m.generation, &m.movedTo, &m.batch)...)
	return m, err
}

const lifecycleMemoryColumns = memoryColumns + pendingColumns + `,coalesce(moved_to_memory_id::text,''),coalesce(delete_batch_id::text,'')`

func canonicalLifecycleIDs(ids []string) ([]string, error) {
	out := make([]string, 0, min(len(ids), lifecycleCap))
	seen := make(map[uuid.UUID]bool)
	for _, id := range ids {
		u, e := uuid.Parse(id)
		if e != nil || u == uuid.Nil {
			return nil, recall.ErrNotFound
		}
		if !seen[u] {
			out = append(out, u.String())
			seen[u] = true
		}
	}
	return out, nil
}

type restoreCheck struct{ Occupied, Pending, MoveLive, Rooted bool }

func (s *Store) RestoreMemoryLifecycle(ctx context.Context, spec recall.RestoreMemorySpec) (r recall.LifecycleResult, changes []recall.Change, err error) {
	a, err := lifecycleHuman(ctx)
	if err != nil {
		return r, nil, err
	}
	owner := a.OwnerUserID
	if (spec.ID == "") == (spec.BatchID == "") || (spec.ID != "" && len(spec.SelectedIDs) != 0) {
		return r, nil, recall.ErrNotFound
	}
	group := spec.BatchID != ""
	targetText := spec.ID
	if group {
		targetText = spec.BatchID
	}
	target, e := uuid.Parse(targetText)
	if e != nil || target == uuid.Nil {
		return r, nil, recall.ErrNotFound
	}
	selected, err := canonicalLifecycleIDs(spec.SelectedIDs)
	if err != nil {
		return r, nil, err
	}
	if spec.RestoreAs != nil && group && len(selected) != 1 {
		return r, nil, recall.ErrLifecycleConflict
	}
	err = s.lifecycleTx(ctx, owner, func(ctx context.Context, tx pgx.Tx) error {
		// Legacy unstamped rows are ineligible even by ID or restore-as.
		// Exclude them in the same owner-scoped lookup as missing/foreign rows.
		rows, err := tx.Query(ctx, `SELECT `+lifecycleMemoryColumns+` FROM conversations.memory
 WHERE owner_user_id=$1::uuid AND deleted_at IS NOT NULL AND delete_batch_id IS NOT NULL AND restored_to_memory_id IS NULL
 AND ((NOT $2 AND id=$3) OR ($2 AND delete_batch_id=$3)) AND (cardinality($4::text[])=0 OR id=ANY($4::text[]::uuid[]))
 ORDER BY id FOR UPDATE`, owner, group, target, selected)
		if err != nil {
			return err
		}
		ms, err := pgx.CollectRows(rows, scanLifecycleMemory)
		if err != nil {
			return err
		}
		if len(ms) == 0 || (len(selected) > 0 && len(ms) != len(selected)) {
			return recall.ErrNotFound
		}
		// Capture occupation, pending, linked-move and task-note membership in
		// one bounded statement against the exact post-restore keys.
		ids, paths, names := make([]string, len(ms)), make([]string, len(ms)), make([]string, len(ms))
		scopes, handles := make([]string, len(ms)), make([]string, len(ms))
		noteValid := make([]bool, len(ms))
		for i, m := range ms {
			ids[i], paths[i], names[i] = m.ID, m.Path, m.Name
			if spec.RestoreAs != nil {
				paths[i], names[i] = spec.RestoreAs.Path, spec.RestoreAs.Name
			}
			old, wasNote := taskNote(m.Path)
			next, isNote := taskNote(paths[i])
			noteValid[i] = (!wasNote && !isNote) || (wasNote && isNote && old == next)
			if isNote && noteValid[i] {
				scopes[i], handles[i] = next.scope, next.handle
			}
			if err := recall.ValidWritePath(paths[i]); err != nil {
				return err
			}
		}
		checks, err := tx.Query(ctx, `SELECT live.id IS NOT NULL, live.pending_body IS NOT NULL, moved.id IS NOT NULL, v.scope='' OR (t.id IS NOT NULL AND t.created_at<=gone.created_at AND NOT EXISTS (
          SELECT 1 FROM conversations.memory_rename_member tm
          JOIN conversations.memory_rename_batch b ON b.owner_user_id=tm.owner_user_id AND b.id=tm.batch_id
          WHERE tm.owner_user_id=$1::uuid AND tm.member_kind='task' AND tm.member_id=t.id
          AND (b.created_at>=gone.deleted_at OR b.undone_at>=gone.deleted_at OR
            (b.created_at>=gone.created_at AND NOT EXISTS (SELECT 1 FROM conversations.memory_rename_member mm
              WHERE mm.owner_user_id=tm.owner_user_id AND mm.batch_id=tm.batch_id AND mm.member_kind='memory' AND mm.member_id=gone.id)))) )
        FROM unnest($2::text[],$3::text[],$4::text[],$5::text[],$6::text[]) WITH ORDINALITY v(id,path,name,scope,handle,ordinal)
        JOIN conversations.memory gone ON gone.id=v.id::uuid AND gone.owner_user_id=$1::uuid
        LEFT JOIN conversations.memory live ON live.owner_user_id=$1::uuid AND live.path=v.path::ltree AND live.name=v.name AND live.deleted_at IS NULL
        LEFT JOIN conversations.memory moved ON moved.owner_user_id=$1::uuid AND moved.id=gone.moved_to_memory_id AND moved.deleted_at IS NULL
        LEFT JOIN conversations.tasks t ON t.owner_user_id=$1::uuid AND t.scope=nullif(v.scope,'')::ltree AND t.handle=nullif(v.handle,'')::ltree ORDER BY v.ordinal`, owner, ids, paths, names, scopes, handles)
		if err != nil {
			return err
		}
		check, err := pgx.CollectRows(checks, pgx.RowToStructByPos[restoreCheck])
		if err != nil {
			return err
		}
		if len(check) != len(ms) {
			return recall.ErrLifecycleConflict
		}
		keys := make(map[recall.MemoryKey]bool)
		anchors := newIdentityBatch()
		for i := range ms {
			m := &ms[i]
			if err := guardKey(ctx, owner, m.Path, m.Name, m.pending != nil); err != nil {
				return err
			}
			wasPlaceholder := m.Body == "" && m.generation != 0 && recall.ClassifyKey(m.Path, m.Name) == recall.KeyInstruction
			if spec.RestoreAs != nil {
				m.rekey = m.Path != spec.RestoreAs.Path || m.Name != spec.RestoreAs.Name
				m.Path, m.Name = spec.RestoreAs.Path, spec.RestoreAs.Name
			}
			if err := validateLifecycleDestination(ctx, owner, m.lockedMemory); err != nil {
				return err
			}
			if wasPlaceholder {
				return recall.ErrInvalidInstruction
			}
			if m.ValidUntil != nil && !m.ValidUntil.After(time.Now()) {
				r.Conflicts = append(r.Conflicts, lifecycleConflict(recall.ConflictIneligible, *m))
				continue
			}
			if !noteValid[i] || !check[i].Rooted {
				r.Conflicts = append(r.Conflicts, lifecycleConflict(recall.ConflictIneligible, *m))
				continue
			}
			key := recall.MemoryKey{Path: m.Path, Name: m.Name}
			occupied, pending, moveLive := check[i].Occupied, check[i].Pending, check[i].MoveLive
			if pending || occupied || moveLive || keys[key] {
				kind := recall.ConflictOccupied
				if pending {
					kind = recall.ConflictPending
				}
				r.Conflicts = append(r.Conflicts, lifecycleConflict(kind, *m))
				continue
			}
			keys[key] = true
			m.Meta, err = anchors.validate(ctx, tx, owner, key, m.Meta)
			if err != nil {
				return err
			}
		}
		if len(r.Conflicts) != 0 {
			return nil
		}
		var inplace []string
		var metas []json.RawMessage
		for _, m := range ms {
			// A re-key consumes the original tombstone without losing its original
			// path or audit. Inverse needs that evidence even when the replacement
			// is outside both endpoints, or itself moved or tombstoned later.
			if m.rekey {
				restored, err := writeMemory(ctx, tx, memoryInsert, owner, recall.Memory{Path: m.Path, Name: m.Name, Body: m.Body, Meta: m.Meta, ValidUntil: m.ValidUntil, Version: m.Version + 1}, recall.Writer{})
				if err != nil {
					return err
				}
				tag, err := tx.Exec(ctx, `UPDATE conversations.memory SET restored_to_memory_id=$3::uuid
      WHERE owner_user_id=$1::uuid AND id=$2::uuid AND deleted_at IS NOT NULL AND delete_batch_id IS NOT NULL AND restored_to_memory_id IS NULL`, owner, m.ID, restored.ID)
				if err != nil {
					return err
				}
				if tag.RowsAffected() != 1 {
					return recall.ErrLifecycleConflict
				}
				changes = append(changes, lifecycleChange("restore", m.Path, m.Name, m.Body))
				continue
			}

			inplace = append(inplace, m.ID)
			metas = append(metas, m.Meta)
			changes = append(changes, lifecycleChange("restore", m.Path, m.Name, m.Body))
		}
		if len(inplace) > 0 {
			tag, err := tx.Exec(ctx, `UPDATE conversations.memory m SET meta=v.meta,deleted_at=NULL,deleted_by_kind=NULL,deleted_by_user=NULL,delete_batch_id=NULL,moved_to_memory_id=NULL,approved_at=NULL,approved_by_user=NULL,version=version+1,updated_at=clock_timestamp(),updated_by_child_id=NULL,updated_by_conversation_id=NULL,embedding=NULL,embedding_model=NULL
            FROM unnest($2::text[],$3::jsonb[]) v(id,meta) WHERE m.owner_user_id=$1::uuid AND m.id=v.id::uuid AND deleted_at IS NOT NULL AND pending_body IS NULL AND restored_to_memory_id IS NULL`, owner, inplace, metas)
			if err != nil {
				return mapMemoryWriteError(err)
			}
			if tag.RowsAffected() != int64(len(inplace)) {
				return recall.ErrLifecycleConflict
			}
		}
		r.Memories = int64(len(ms))
		r.BatchID = ms[0].batch
		if len(ms) > lifecycleCap {
			return memwatchdb.EnlistLifecycleRefresh(ctx, tx, owner, a.ChildID, changes)
		}
		return nil
	})
	if err != nil {
		return recall.LifecycleResult{}, nil, err
	}
	return r, changes, nil
}

func lifecycleConflict(kind recall.MemoryConflictKind, m lifecycleMemory) recall.MemoryConflict {
	return recall.MemoryConflict{Kind: kind, ID: m.ID, MemoryKey: recall.MemoryKey{Path: m.Path, Name: m.Name}}
}

func validateLifecycleDestination(ctx context.Context, owner string, m lockedMemory) error {
	if err := recall.ValidWritePath(m.Path); err != nil {
		return err
	}
	if err := guardKey(ctx, owner, m.Path, m.Name, m.pending != nil); err != nil {
		return err
	}
	a := recall.ActorFromContext(ctx)
	class := recall.ClassifyKey(m.Path, m.Name)
	if class != recall.KeyOrdinary && !a.NamedHuman() {
		return recall.ErrProtectedMemory
	}
	if class == recall.KeyInstruction && (m.ValidUntil != nil || m.Body == "") {
		return recall.ErrInvalidInstruction
	}
	return checkMemorySize(len(m.Body))
}

type identityBatch struct{ dirs, remotes map[string]bool }

func newIdentityBatch() identityBatch {
	return identityBatch{make(map[string]bool), make(map[string]bool)}
}
func (b identityBatch) validate(ctx context.Context, tx pgx.Tx, owner string, key recall.MemoryKey, meta json.RawMessage, exclude ...string) (json.RawMessage, error) {
	normalized, err := ValidateIdentityMetaTx(ctx, tx, owner, key, meta, exclude...)
	if err != nil || recall.ClassifyKey(key.Path, key.Name) != recall.KeyAnchor {
		return normalized, err
	}
	id, _, err := identityMeta(strings.TrimPrefix(key.Path, "projects."), normalized)
	if err != nil {
		return nil, err
	}
	for _, k := range id.Dirs {
		if b.dirs[k] {
			return nil, recall.ErrInvalidProjectIdentity
		}
		b.dirs[k] = true
	}
	for _, k := range id.Remotes {
		if b.remotes[k] {
			return nil, recall.ErrInvalidProjectIdentity
		}
		b.remotes[k] = true
	}
	return normalized, nil
}

func lifecycleChange(op, path, name, body string) recall.Change {
	return recall.Change{Kind: "memory", Op: op, Path: path, Name: name, FirstLine: recall.ChangeFirstLine(body)}
}

const lifecycleTransactionBudget = 30 * time.Second

func (s *Store) lifecycleTx(parent context.Context, owner string, write func(context.Context, pgx.Tx) error) error {
	return s.lifecycleTxBounded(parent, owner, lifecycleTransactionBudget, write)
}

func (s *Store) lifecycleTxBounded(parent context.Context, owner string, budget time.Duration, write func(context.Context, pgx.Tx) error) error {
	return s.lifecycleTxWithTimeouts(parent, owner, budget, budget, write)
}

func (s *Store) lifecycleTxWithTimeouts(parent context.Context, owner string, clientBudget, serverBudget time.Duration, write func(context.Context, pgx.Tx) error) error {
	if _, err := memoryMutationActor(parent, owner); err != nil {
		return err
	}
	// The watchdog spans checkout, all statements, and commit. On PG 17+ the
	// server also terminates any transaction that outlives the budget, including
	// a connection whose client went away before it could send rollback.
	ctx, cancel := context.WithTimeout(parent, clientBudget)
	defer cancel()
	tx, err := tasksdb.BeginNamespaceWrite(ctx, s.pool)
	if err != nil {
		return MapGuardedMemoryError(parent, err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(parent), memoryNamespaceWait)
		defer stop()
		_ = tx.Rollback(cleanup)
	}()
	if _, err = tx.Exec(ctx, `SELECT CASE WHEN current_setting('transaction_timeout',true) IS NOT NULL
 THEN set_config('transaction_timeout',$1,true) END`, serverBudget.String()); err == nil {
		if err = LockMemoryNamespace(ctx, tx, owner); err == nil {
			err = write(ctx, tx)
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		// This transaction did not enter commit. An internal deadline is a known
		// refusal, unlike I/O failures during a commit.
		var pgErr *pgconn.PgError
		if parent.Err() == nil && (ctx.Err() == context.DeadlineExceeded || (errors.As(err, &pgErr) && pgErr.Code == "25P04")) {
			return recall.ErrMemoryWriteTimeout
		}
		return MapGuardedMemoryError(parent, err)
	}
	// Once Commit is called, a deadline or lost response may conceal a
	// committed write. Preserve the error without known-refusal mapping.
	return tx.Commit(ctx)
}

func lifecycleNoRow(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return recall.ErrNotFound
	}
	return err
}
