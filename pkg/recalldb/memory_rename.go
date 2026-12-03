// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

type renameMember struct {
	ID, OldPath, NewPath, OldName, NewName string
	Version, ReviewGeneration              int64
	PriorMeta                              json.RawMessage
}

type renameAudit struct {
	Kind     string          `json:"kind"`
	ID       string          `json:"id"`
	OldPath  string          `json:"oldpath"`
	NewPath  string          `json:"newpath"`
	OldName  *string         `json:"oldname"`
	NewName  *string         `json:"newname"`
	Revision int64           `json:"revision"`
	Review   *int64          `json:"review"`
	Meta     json.RawMessage `json:"meta"`
}

type renamedTask struct {
	ID, OldScope, NewScope string
	Revision               int64
}

func pathWithin(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+".")
}

func (s *Store) MoveMemoryTreeLifecycle(ctx context.Context, spec recall.MoveMemoryTreeSpec) (r recall.LifecycleResult, changes []recall.Change, err error) {
	a := recall.ActorFromContext(ctx)
	owner := a.OwnerUserID
	if _, err = memoryMutationActor(ctx, owner); err != nil {
		return r, nil, err
	}
	if !a.NamedHuman() && a.Kind != recall.ActorTopLevelAgent {
		return r, nil, recall.ErrProtectedMemory
	}
	if spec.ExpectCount != nil && *spec.ExpectCount < 0 {
		return r, nil, recall.ErrExpectedCount
	}
	inverse := spec.InverseBatchID != ""
	if inverse && (!a.NamedHuman() || spec.Source != "" || spec.Destination != "") {
		return r, nil, recall.ErrProtectedMemory
	}
	source, destination := spec.Source, spec.Destination
	var batch uuid.UUID
	if inverse {
		batch, err = uuid.Parse(spec.InverseBatchID)
		if err != nil || batch == uuid.Nil {
			return r, nil, recall.ErrNotFound
		}
	}
	err = s.lifecycleTx(ctx, owner, func(ctx context.Context, tx pgx.Tx) error {
		if spec.LiftCaps && !a.NamedHuman() {
			return recall.ErrProtectedMemory
		}
		var since time.Time
		var members map[string]renameMember
		var taskMembers map[string]renamedTask
		if inverse {
			err := tx.QueryRow(ctx, `SELECT destination::text,source::text,created_at FROM conversations.memory_rename_batch WHERE owner_user_id=$1::uuid AND id=$2 AND undone_at IS NULL`, owner, batch).Scan(&source, &destination, &since)
			if err != nil {
				return lifecycleNoRow(err)
			}
			rows, err := tx.Query(ctx, `SELECT member_id::text,old_path::text,new_path::text,old_name,new_name,post_move_generation,post_move_review_generation,prior_identity FROM conversations.memory_rename_member WHERE owner_user_id=$1::uuid AND batch_id=$2 AND member_kind='memory'`, owner, batch)
			if err != nil {
				return err
			}
			list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[renameMember])
			if err != nil {
				return err
			}
			members = make(map[string]renameMember, len(list))
			for _, m := range list {
				members[m.ID] = m
			}
			tr, err := tx.Query(ctx, `SELECT member_id::text,old_path::text,new_path::text,post_move_generation FROM conversations.memory_rename_member WHERE owner_user_id=$1::uuid AND batch_id=$2 AND member_kind='task'`, owner, batch)
			if err != nil {
				return err
			}
			taskMembers = make(map[string]renamedTask)
			for tr.Next() {
				var m renamedTask
				if err := tr.Scan(&m.ID, &m.OldScope, &m.NewScope, &m.Revision); err != nil {
					tr.Close()
					return err
				}
				taskMembers[m.ID] = m
			}
			if err = tr.Err(); err != nil {
				return err
			}

		}
		if err := renameEndpoint(a, source); err != nil {
			return err
		}
		if err := renameEndpoint(a, destination); err != nil {
			return err
		}
		if pathWithin(source, destination) || pathWithin(destination, source) {
			return recall.ErrLifecycleConflict
		}
		limit := lifecycleCap
		if spec.LiftCaps {
			limit = -1
		}
		movedTasks, occupiedTasks, err := tasksdb.PlanRenameTx(ctx, tx, owner, source, destination, limit)
		if err != nil {
			return err
		}
		if limit >= 0 && len(movedTasks) > limit {
			r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictCap}}
			return nil
		}

		var occupied bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.memory WHERE owner_user_id=$1::uuid AND path <@ $2::ltree AND deleted_at IS NULL)`, owner, destination).Scan(&occupied); err != nil {
			return err
		}
		if occupied || occupiedTasks {
			kind := recall.ConflictOccupied
			if inverse {
				kind = recall.ConflictDiverged
			}
			r.Conflicts = []recall.MemoryConflict{{Kind: kind}}
			return nil
		}
		var fetchLimit *int
		if limit >= 0 {
			limit -= len(movedTasks)
			fetchLimit = new(limit + 1)
		}
		// Count cheaply and lock the two tables together in UUID order.
		idRows, err := tx.Query(ctx, `SELECT id::text FROM conversations.memory WHERE owner_user_id=$1::uuid AND path <@ $2::ltree AND deleted_at IS NULL ORDER BY id LIMIT $3`, owner, source, fetchLimit)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(idRows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if limit >= 0 && len(ids) > limit {
			r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictCap}}
			return nil
		}
		locks := make([]tasksdb.NamespaceRow, 0, len(ids)+len(movedTasks))
		for _, id := range ids {
			locks = append(locks, tasksdb.NamespaceRow{ID: id})
		}
		for _, m := range movedTasks {
			locks = append(locks, tasksdb.NamespaceRow{ID: m.ID, Task: true})
		}
		if err = tasksdb.LockNamespaceRows(ctx, tx, owner, locks); err != nil {
			return err
		}

		rows, err := tx.Query(ctx, `SELECT `+lifecycleMemoryColumns+` FROM conversations.memory WHERE owner_user_id=$1::uuid AND path <@ $2::ltree AND deleted_at IS NULL AND id=ANY($3::text[]::uuid[]) ORDER BY id`, owner, source, ids)
		if err != nil {
			return err
		}
		ms, err := pgx.CollectRows(rows, scanLifecycleMemory)
		if err != nil {
			return err
		}
		if limit >= 0 && len(ms) > limit {
			r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictCap}}
			return nil
		}
		if inverse {
			var historicalChange bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.memory WHERE owner_user_id=$1::uuid AND (path <@ $2::ltree OR path <@ $3::ltree) AND deleted_at >= $4)
    OR EXISTS(SELECT 1 FROM conversations.memory_rename_batch WHERE owner_user_id=$1::uuid AND id<>$5 AND created_at >= $4 AND (source <@ $2::ltree OR source @> $2::ltree OR source <@ $3::ltree OR source @> $3::ltree OR destination <@ $2::ltree OR destination @> $2::ltree OR destination <@ $3::ltree OR destination @> $3::ltree))`, owner, source, destination, since, batch).Scan(&historicalChange); err != nil {
				return err
			}
			if len(ms) != len(members) || len(movedTasks) != len(taskMembers) || historicalChange {
				r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictDiverged}}
				return nil
			}
		}
		noteMembers := make(map[taskNoteKey]tasksdb.RenameMember, len(movedTasks))
		for _, m := range movedTasks {
			noteMembers[taskNoteKey{m.Scope, m.Handle}] = m
			if inverse {
				prev, ok := taskMembers[m.ID]
				if !ok || prev.Revision != m.Revision || prev.NewScope != m.Scope || prev.OldScope != destination+strings.TrimPrefix(m.Scope, source) {
					r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictDiverged}}
					return nil
				}
			}
		}
		count := int64(len(ms) + len(movedTasks))
		if spec.ExpectCount != nil && *spec.ExpectCount != count {
			r.ActualCount = &count
			return nil
		}
		if count == 0 {
			return recall.ErrNotFound
		}
		move := make([]renameMember, 0, len(ms))
		excluded := make([]string, 0, len(ms))
		for i := range ms {
			m := &ms[i]
			if !a.NamedHuman() && recall.ClassifyKey(m.Path, m.Name) != recall.KeyOrdinary {
				return recall.ErrProtectedMemory
			}
			if err := guardKey(ctx, owner, m.Path, m.Name, m.pending != nil); err != nil {
				return err
			}
			record := renameMember{ID: m.ID, OldPath: m.Path, NewPath: destination + strings.TrimPrefix(m.Path, source), OldName: m.Name, NewName: m.Name, Version: m.Version + 1, ReviewGeneration: m.generation}
			if recall.ClassifyKey(m.Path, m.Name) == recall.KeyAnchor {
				record.PriorMeta = m.Meta
			}
			if inverse {
				prev, ok := members[m.ID]
				if !ok || prev.Version != m.Version || prev.ReviewGeneration != m.generation || prev.NewPath != m.Path || prev.NewName != m.Name || prev.OldPath != record.NewPath || prev.OldName != m.Name {
					r.Conflicts = []recall.MemoryConflict{{Kind: recall.ConflictDiverged}}
					return nil
				}
				if prev.PriorMeta != nil {
					m.Meta = prev.PriorMeta
				}
			}
			if err := validateMovedNote(m.Path, record.NewPath, source, destination, m.CreatedAt, noteMembers); err != nil {
				r.Conflicts = []recall.MemoryConflict{lifecycleConflict(recall.ConflictIneligible, *m)}
				return nil
			}
			m.Path = record.NewPath
			if err := validateLifecycleDestination(ctx, owner, m.lockedMemory); err != nil {
				return err
			}
			move = append(move, record)
			excluded = append(excluded, m.ID)
		}
		anchors := newIdentityBatch()
		for i := range ms {
			m := &ms[i]
			var err error
			m.Meta, err = anchors.validate(ctx, tx, owner, recall.MemoryKey{Path: m.Path, Name: m.Name}, m.Meta, excluded...)
			if err != nil {
				return err
			}
		}
		if !inverse {
			if err := tx.QueryRow(ctx, `INSERT INTO conversations.memory_rename_batch(owner_user_id,source,destination,created_at) VALUES($1::uuid,$2::ltree,$3::ltree,clock_timestamp()) RETURNING id`, owner, source, destination).Scan(&batch); err != nil {
				return err
			}
		}
		if len(ms) > 0 {
			paths := make([]string, len(ms))
			metas := make([]json.RawMessage, len(ms))
			for i, m := range ms {
				ids[i], paths[i], metas[i] = m.ID, m.Path, m.Meta
				v := move[i]
				changes = append(changes, lifecycleChange("delete", v.OldPath, v.OldName, ""), lifecycleChange("move", m.Path, m.Name, m.Body))
			}
			tag, err := tx.Exec(ctx, `UPDATE conversations.memory m SET path=v.path::ltree,meta=v.meta,version=version+1,updated_at=clock_timestamp(),embedding=NULL,embedding_model=NULL
            FROM unnest($2::text[],$3::text[],$4::jsonb[]) v(id,path,meta) WHERE m.owner_user_id=$1::uuid AND m.id=v.id::uuid AND pending_body IS NULL AND deleted_at IS NULL`, owner, ids, paths, metas)
			if err != nil {
				return mapMemoryWriteError(err)
			}
			if tag.RowsAffected() != int64(len(ms)) {
				return recall.ErrLifecycleConflict
			}
		}
		tIDs, tScopes, tRevisions := make([]string, len(movedTasks)), make([]string, len(movedTasks)), make([]int64, len(movedTasks))
		for i, m := range movedTasks {
			next := destination + strings.TrimPrefix(m.Scope, source)
			tIDs[i], tScopes[i], tRevisions[i] = m.ID, next, m.Revision
			changes = append(changes, recall.Change{Kind: "task", Op: "delete", Path: m.Scope + ".tasks." + m.Handle, Name: m.Name}, recall.Change{Kind: "task", Op: tasks.NoticeUpdated, Path: next + ".tasks." + m.Handle, Name: m.Name, FirstLine: recall.ChangeFirstLine(m.Content)})
		}
		revisions, err := tasksdb.RenameScopesTx(ctx, tx, owner, tIDs, tScopes, tRevisions)
		if err != nil {
			return err
		}
		if !inverse {
			audit := make([]renameAudit, len(ms)+len(movedTasks))
			for i, m := range move {
				audit[i] = renameAudit{"memory", m.ID, m.OldPath, m.NewPath, &m.OldName, &m.NewName, m.Version, &m.ReviewGeneration, m.PriorMeta}
			}
			for i, m := range movedTasks {
				audit[len(ms)+i] = renameAudit{"task", m.ID, m.Scope, tScopes[i], nil, nil, revisions[m.ID], nil, nil}
			}
			_, err := tx.Exec(ctx, `INSERT INTO conversations.memory_rename_member(owner_user_id,batch_id,member_kind,member_id,old_path,new_path,old_name,new_name,post_move_generation,post_move_review_generation,prior_identity)
          SELECT $1::uuid,$2,v.kind,v.id::uuid,v.oldpath::ltree,v.newpath::ltree,v.oldname,v.newname,v.revision,coalesce(v.review,0),v.meta FROM jsonb_to_recordset($3::jsonb) v(kind text,id text,oldpath text,newpath text,oldname text,newname text,revision bigint,review bigint,meta jsonb)`, owner, batch, audit)
			if err != nil {
				return err
			}
		}

		if inverse {
			if _, err := tx.Exec(ctx, `UPDATE conversations.memory_rename_batch SET undone_at=clock_timestamp() WHERE owner_user_id=$1::uuid AND id=$2`, owner, batch); err != nil {
				return err
			}
		}
		r.BatchID = batch.String()
		r.EffectiveSource = source
		r.Memories = int64(len(ms))
		r.Tasks = int64(len(movedTasks))
		if spec.LiftCaps {
			return memwatchdb.EnlistLifecycleRefresh(ctx, tx, owner, a.ChildID, changes)
		}
		return nil
	})
	if err != nil {
		return recall.LifecycleResult{}, nil, err
	}
	return r, changes, nil
}
