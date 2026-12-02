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
	"go.graveland.dev/rafiki/pkg/recall"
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
 FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NOT NULL AND restored_to_memory_id IS NULL AND ($2::uuid IS NULL OR delete_batch_id=$2) AND id>$3 ORDER BY id LIMIT $4`, a.OwnerUserID, batch, seek.ID, limit+1)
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
	out := make([]string, 0, min(len(ids), lifecycleNoticeCap))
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
		if len(out) > lifecycleNoticeCap {
			return nil, recall.ErrLifecycleConflict
		}
	}
	return out, nil
}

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
	_, err = s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		rows, err := tx.Query(ctx, `SELECT `+lifecycleMemoryColumns+` FROM conversations.memory
 WHERE owner_user_id=$1::uuid AND deleted_at IS NOT NULL AND restored_to_memory_id IS NULL
 AND ((NOT $2 AND id=$3) OR ($2 AND delete_batch_id=$3)) AND (cardinality($4::text[])=0 OR id=ANY($4::text[]::uuid[]))
 ORDER BY id LIMIT $5 FOR UPDATE`, owner, group, target, selected, lifecycleNoticeCap+1)
		if err != nil {
			return recall.Memory{}, err
		}
		ms, err := pgx.CollectRows(rows, scanLifecycleMemory)
		if err != nil {
			return recall.Memory{}, err
		}
		if len(ms) == 0 || (len(selected) > 0 && len(ms) != len(selected)) {
			return recall.Memory{}, recall.ErrNotFound
		}
		if len(ms) > lifecycleNoticeCap {
			r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictCap}}
			return recall.Memory{}, nil
		}
		keys := make(map[recall.MemoryKey]bool)
		anchors := newIdentityBatch()
		for i := range ms {
			m := &ms[i]
			if err := guardKey(ctx, owner, m.Path, m.Name, m.pending != nil); err != nil {
				return recall.Memory{}, err
			}
			wasPlaceholder := m.Body == "" && m.generation != 0 && recall.ClassifyKey(m.Path, m.Name) == recall.KeyInstruction
			if spec.RestoreAs != nil {
				m.rekey = m.Path != spec.RestoreAs.Path || m.Name != spec.RestoreAs.Name
				m.Path, m.Name = spec.RestoreAs.Path, spec.RestoreAs.Name
			}
			if err := validateLifecycleDestination(ctx, owner, m.lockedMemory); err != nil {
				return recall.Memory{}, err
			}
			if wasPlaceholder {
				return recall.Memory{}, recall.ErrInvalidInstruction
			}
			if m.ValidUntil != nil && !m.ValidUntil.After(time.Now()) {
				r.Conflicts = append(r.Conflicts, lifecycleConflict(recall.ConflictIneligible, *m))
				continue
			}
			key := recall.MemoryKey{Path: m.Path, Name: m.Name}
			var occupied, pending, moveLive bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.memory WHERE `+memoryKey+`), EXISTS(SELECT 1 FROM conversations.memory WHERE `+memoryKey+` AND pending_body IS NOT NULL), EXISTS(SELECT 1 FROM conversations.memory WHERE owner_user_id=$1::uuid AND id=nullif($4,'')::uuid AND deleted_at IS NULL)`, owner, m.Path, m.Name, m.movedTo).Scan(&occupied, &pending, &moveLive); err != nil {
				return recall.Memory{}, err
			}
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
				return recall.Memory{}, err
			}
		}
		if len(r.Conflicts) != 0 {
			return recall.Memory{}, nil
		}
		for _, m := range ms {
			// A re-key consumes the original tombstone without losing its original
			// path or audit. Inverse needs that evidence even when the replacement
			// is outside both endpoints, or itself moved or tombstoned later.
			if m.rekey {
				restored, err := writeMemory(ctx, tx, memoryInsert, owner, recall.Memory{Path: m.Path, Name: m.Name, Body: m.Body, Meta: m.Meta, ValidUntil: m.ValidUntil, Version: m.Version + 1}, recall.Writer{})
				if err != nil {
					return recall.Memory{}, err
				}
				tag, err := tx.Exec(ctx, `UPDATE conversations.memory SET restored_to_memory_id=$3::uuid
      WHERE owner_user_id=$1::uuid AND id=$2::uuid AND deleted_at IS NOT NULL AND restored_to_memory_id IS NULL`, owner, m.ID, restored.ID)
				if err != nil {
					return recall.Memory{}, err
				}
				if tag.RowsAffected() != 1 {
					return recall.Memory{}, recall.ErrLifecycleConflict
				}
				changes = append(changes, lifecycleChange("restore", m.Path, m.Name, m.Body))
				continue
			}

			tag, err := tx.Exec(ctx, `UPDATE conversations.memory SET path=$3::ltree,name=$4,meta=$5::jsonb,deleted_at=NULL,deleted_by_kind=NULL,deleted_by_user=NULL,delete_batch_id=NULL,moved_to_memory_id=NULL,approved_at=NULL,approved_by_user=NULL,version=version+1,updated_at=clock_timestamp(),updated_by_child_id=NULL,updated_by_conversation_id=NULL,embedding=NULL,embedding_model=NULL
    WHERE owner_user_id=$1::uuid AND id=$2::uuid AND deleted_at IS NOT NULL AND pending_body IS NULL AND restored_to_memory_id IS NULL`, owner, m.ID, m.Path, m.Name, m.Meta)
			if err != nil {
				return recall.Memory{}, mapMemoryWriteError(err)
			}
			if tag.RowsAffected() != 1 {
				return recall.Memory{}, recall.ErrLifecycleConflict
			}
			changes = append(changes, lifecycleChange("restore", m.Path, m.Name, m.Body))
		}
		r.Memories = int64(len(ms))
		r.BatchID = ms[0].batch
		return recall.Memory{}, nil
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

func (s *Store) lifecycleTx(ctx context.Context, owner string, write func(pgx.Tx) error) error {
	_, err := s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) { return recall.Memory{}, write(tx) })
	return err
}

func lifecycleNoRow(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return recall.ErrNotFound
	}
	return err
}
