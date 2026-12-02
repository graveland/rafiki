// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.graveland.dev/rafiki/pkg/recall"
)

const (
	memoryNamespaceWait    = 5 * time.Second
	memoryStatementTimeout = 15 * time.Second
)

// LockMemoryNamespace must be taken before row or ledger locks by transactions
// that write the namespace. It installs transaction-local bounds for subsequent
// statements (including enlisted lifecycle/ledger work). The caller must
// roll back on error. Keep the owner canonical across all callers.
func LockMemoryNamespace(ctx context.Context, tx pgx.Tx, owner string) error {
	id, err := uuid.Parse(owner)
	if err != nil || id == uuid.Nil {
		return recall.ErrNoOwner
	}
	wait, cancel := context.WithTimeout(ctx, memoryNamespaceWait)
	defer cancel()
	if _, err := tx.Exec(wait, `SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)`, memoryNamespaceWait.String(), memoryStatementTimeout.String()); err != nil {
		return mapMemoryNamespaceWaitError(ctx, wait, err)
	}
	_, err = tx.Exec(wait, `SELECT pg_advisory_xact_lock(hashtextextended('rafiki.memory.namespace:' || $1::uuid::text, 0))`, id.String())
	return mapMemoryNamespaceWaitError(ctx, wait, err)
}

func mapMemoryNamespaceWaitError(ctx, wait context.Context, err error) error {
	// The internal advisory acquisition timer may fire before the caller's
	// context. There has been no mutation at this point.
	if err != nil && ctx.Err() == nil && wait.Err() == context.DeadlineExceeded && errors.Is(err, context.DeadlineExceeded) {
		return recall.ErrMemoryWriteTimeout
	}
	return MapGuardedMemoryError(ctx, err)
}

// MapGuardedMemoryError normalizes known database timeout failures at guarded
// transaction boundaries, including caller-owned/enlisted lifecycle writes.
// Call after rollback/commit has returned. Do not turn unknown/ambiguous
// transaction failures into a retry suggestion or retain raw PostgreSQL text.
func MapGuardedMemoryError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "55P03" || pgErr.Code == "57014") {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return recall.ErrMemoryWriteTimeout
	}
	return err
}

func memoryActor(ctx context.Context, owner string) (recall.Actor, error) {
	a := recall.ActorFromContext(ctx)
	id, err := uuid.Parse(owner)
	if err != nil || id == uuid.Nil || a.OwnerUserID != id.String() {
		return recall.Actor{}, recall.ErrNoOwner
	}
	switch a.Kind {
	case recall.ActorHuman, recall.ActorSystem, recall.ActorTopLevelAgent:
		if a.ChildID != "" {
			return recall.Actor{}, recall.ErrProtectedMemory
		}
	case recall.ActorChildAgent:
		if a.ChildID == "" {
			return recall.Actor{}, recall.ErrProtectedMemory
		}
	default:
		return recall.Actor{}, recall.ErrNoOwner
	}
	return a, nil
}

// Public memory reads have no system caller. Internal renderer/maintenance
// reads use their own purpose-specific entry points, not this authority.
func memoryReadActor(ctx context.Context, owner string) (recall.Actor, error) {
	a, err := memoryActor(ctx, owner)
	if err == nil && a.Kind == recall.ActorSystem {
		return recall.Actor{}, recall.ErrProtectedMemory
	}
	return a, err
}

// Mirror ClassifyKey for the exact anchor. All predicates use a single memory
// relation (which may be aliased). Place this before paging and aggregation.
const excludeMemoryAnchor = ` AND NOT (path ~ 'projects.*{1}' AND name = 'identity')`

func memoryAnchorFilter(showAnchors bool) string {
	if showAnchors {
		return ""
	}
	return excludeMemoryAnchor
}

// System has no implicit memory write authority. A maintenance operation
// that needs it must define its own narrowly scoped authorizer.
func memoryMutationActor(ctx context.Context, owner string) (recall.Actor, error) {
	a, err := memoryActor(ctx, owner)
	if err == nil && a.Kind == recall.ActorSystem {
		return recall.Actor{}, recall.ErrProtectedMemory
	}
	return a, err
}

// GuardMemoryMutation checks authorization and pending presence read from an
// already locked actual row. Computed destinations use the same classifier;
// callers must also enforce operation-specific class/cap/content rules.
func GuardMemoryMutation(ctx context.Context, owner string, key recall.MemoryKey, pending bool) error {
	if err := validMemoryKey(owner, key.Path, key.Name); err != nil {
		return err
	}
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return err
	}
	switch recall.ClassifyKey(key.Path, key.Name) {
	case recall.KeyReserved:
		return recall.ErrReservedPath
	case recall.KeyAnchor:
		if !a.NamedHuman() {
			return recall.ErrProtectedMemory
		}
	case recall.KeyInstruction:
		if !a.NamedHuman() && !agentInstruction(ctx, key.Path, key.Name) {
			return recall.ErrProtectedMemory
		}
	}
	if pending {
		return recall.ErrPendingLocked
	}
	return nil
}

func agentInstruction(ctx context.Context, path, name string) bool {
	a := recall.ActorFromContext(ctx)
	return recall.ClassifyKey(path, name) == recall.KeyInstruction && (a.Kind == recall.ActorTopLevelAgent || a.Kind == recall.ActorChildAgent)
}

const pendingColumns = `, pending_body, review_generation`
const clearPending = `pending_body = NULL, pending_by_kind = NULL, pending_by_child = NULL, pending_in_conversation = NULL, pending_at = NULL`

type lockedMemory struct {
	recall.Memory
	pending    *string
	generation int64
}

func scanLockedMemory(row pgx.Row) (lockedMemory, error) {
	var m lockedMemory
	if err := row.Scan(append(memoryScanDest(&m.Memory), &m.pending, &m.generation)...); err != nil {
		return lockedMemory{}, errNoRows(err)
	}
	return m, nil
}

func (s *Store) readEffectiveInstruction(ctx context.Context, bump bool, owner, path, name string) (recall.Memory, error) {
	const columns = memoryColumns + pendingColumns
	query := `SELECT ` + columns + ` FROM conversations.memory WHERE ` + memoryKey
	if bump {
		query = `WITH bumped AS (
		 UPDATE conversations.memory SET read_at=now() WHERE ` + memoryKey + `
		 AND published AND pending_body IS NULL AND (read_at IS NULL OR read_at < now() - interval '1 hour') RETURNING *
		) SELECT ` + columns + ` FROM bumped UNION ALL ` + query + ` AND NOT EXISTS (SELECT 1 FROM bumped)`
	}
	m, err := scanLockedMemory(s.pool.QueryRow(ctx, query, owner, path, name))
	if err != nil {
		return recall.Memory{}, err
	}
	if m.pending != nil {
		m.Body = *m.pending
		m.Size = len(m.Body)
	}
	if m.Body == "" {
		return recall.Memory{}, recall.ErrNotFound
	}
	return m.Memory, nil
}

func lockMemory(ctx context.Context, tx pgx.Tx, owner, path, name string) (lockedMemory, error) {
	return scanLockedMemory(tx.QueryRow(ctx, `SELECT `+memoryColumns+pendingColumns+` FROM conversations.memory WHERE `+memoryKey+` FOR UPDATE`, owner, path, name))
}

func (s *Store) guardedMemoryTx(ctx context.Context, owner string, fn func(pgx.Tx) (recall.Memory, error)) (recall.Memory, error) {
	if _, err := memoryMutationActor(ctx, owner); err != nil {
		return recall.Memory{}, err
	}
	out, err := s.memoryTx(ctx, func(tx pgx.Tx) (recall.Memory, error) {
		if err := LockMemoryNamespace(ctx, tx, owner); err != nil {
			return recall.Memory{}, err
		}
		return fn(tx)
	})
	return out, MapGuardedMemoryError(ctx, err)
}

func guardKey(ctx context.Context, owner, path, name string, pending bool) error {
	return GuardMemoryMutation(ctx, owner, recall.MemoryKey{Path: path, Name: name}, pending)
}

// PutMemory writes on the live key, or proposes an instruction change.
func (s *Store) PutMemory(ctx context.Context, owner string, m recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) { return s.PutMemoryTx(ctx, tx, owner, m, opts) })
}

// PutMemoryTx is PutMemory in a caller-owned READ COMMITTED transaction. The
// caller must already hold LockMemoryNamespace, and observe only after commit.
func (s *Store) PutMemoryTx(ctx context.Context, tx pgx.Tx, owner string, m recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	if err := guardKey(ctx, owner, m.Path, m.Name, false); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(m.Path); err != nil {
		return recall.Memory{}, err
	}
	current, err := lockMemory(ctx, tx, owner, m.Path, m.Name)
	missing := errors.Is(err, recall.ErrNotFound)
	if err != nil && !missing {
		return recall.Memory{}, err
	}
	if current.pending != nil {
		return recall.Memory{}, recall.ErrPendingLocked
	}
	if opts.ExpectMemoryID != nil {
		expected, err := uuid.Parse(*opts.ExpectMemoryID)
		if err != nil {
			return recall.Memory{}, recall.ErrMemoryID
		}
		if missing || current.ID != expected.String() {
			return recall.Memory{}, recall.ErrMemoryIDMismatch
		}
	}
	query := memoryUpsert
	if opts.ExpectVersion != nil {
		want := *opts.ExpectVersion
		if want == 0 {
			if !missing {
				return recall.Memory{}, recall.ErrExists
			}
			query = memoryInsert
		} else if missing || current.Version != want {
			return recall.Memory{}, fmt.Errorf("%w: have %d, want %d", recall.ErrVersionMismatch, current.Version, want)
		}
	}
	m.Version = 1
	return saveMemory(ctx, tx, owner, m, current, query, opts.Writer)
}

func saveMemory(ctx context.Context, tx pgx.Tx, owner string, m recall.Memory, current lockedMemory, query string, w recall.Writer) (recall.Memory, error) {
	class := recall.ClassifyKey(m.Path, m.Name)
	switch class {
	case recall.KeyAnchor:
		meta, err := ValidateIdentityMetaTx(ctx, tx, owner, recall.MemoryKey{Path: m.Path, Name: m.Name}, m.Meta, current.ID)
		if err != nil {
			return recall.Memory{}, err
		}
		m.Meta = meta
	case recall.KeyInstruction:
		if m.Body == "" || m.ValidUntil != nil {
			return recall.Memory{}, recall.ErrInvalidInstruction
		}
		if agentInstruction(ctx, m.Path, m.Name) {
			if len(m.Meta) != 0 {
				want := current.Meta
				if len(want) == 0 {
					want = []byte("{}")
				}
				var equal bool
				if err := tx.QueryRow(ctx, `SELECT $1::jsonb = $2::jsonb`, m.Meta, want).Scan(&equal); err != nil || !equal {
					return recall.Memory{}, recall.ErrInvalidInstruction
				}
			}
			return proposeMemory(ctx, tx, owner, m, current.ID)
		}
	}
	return writeMemory(ctx, tx, query, owner, m, w)
}

func proposeMemory(ctx context.Context, tx pgx.Tx, owner string, m recall.Memory, id string) (recall.Memory, error) {
	if err := checkMemorySize(len(m.Body)); err != nil {
		return recall.Memory{}, err
	}
	actor := recall.ActorFromContext(ctx)
	var row pgx.Row
	if id == "" {
		row = tx.QueryRow(ctx, `INSERT INTO conversations.memory
   (owner_user_id,path,name,body,pending_body,pending_by_kind,pending_by_child,pending_in_conversation,pending_at,review_generation)
   VALUES ($1::uuid,$2::ltree,$3,'',$4,$5,nullif($6,''),nullif($7,'')::uuid,now(),nextval('conversations.memory_review_generation_seq')) RETURNING `+memoryColumns,
			owner, m.Path, m.Name, m.Body, string(actor.Kind), actor.ChildID, actor.ConversationID)
	} else {
		row = tx.QueryRow(ctx, `UPDATE conversations.memory SET pending_body=$3,pending_by_kind=$4,pending_by_child=nullif($5,''),pending_in_conversation=nullif($6,'')::uuid,
   pending_at=now(),review_generation=nextval('conversations.memory_review_generation_seq')
   WHERE owner_user_id=$1::uuid AND id=$2::uuid AND deleted_at IS NULL AND pending_body IS NULL RETURNING `+memoryColumns,
			owner, id, m.Body, string(actor.Kind), actor.ChildID, actor.ConversationID)
	}
	out, err := scanMemory(row)
	if err != nil {
		return recall.Memory{}, mapMemoryWriteError(err)
	}
	out.ReviewDisposition = recall.ReviewPending
	return out, nil
}

// EditMemory replaces one exact match in the locked live memory.
func (s *Store) EditMemory(ctx context.Context, owner, path, name, oldString, newString string, w recall.Writer) (recall.Memory, error) {
	return s.mutateMemory(ctx, owner, path, name, w, func(m *recall.Memory, missing bool) error {
		if missing {
			return recall.ErrNotFound
		}
		if oldString == "" {
			return recall.ErrEditEmptyMatch
		}
		first := strings.Index(m.Body, oldString)
		if first < 0 {
			return recall.ErrEditNoMatch
		}
		if strings.Contains(m.Body[first+1:], oldString) {
			return recall.ErrEditAmbiguous
		}
		if oldString == newString {
			return recall.ErrEditNoop
		}
		if err := checkMemorySize(len(m.Body) - len(oldString) + len(newString)); err != nil {
			return err
		}
		m.Body = m.Body[:first] + newString + m.Body[first+len(oldString):]
		return nil
	})
}

// AppendMemory appends to the locked memory, or makes a new one when absent.
func (s *Store) AppendMemory(ctx context.Context, owner, path, name, text string, w recall.Writer) (recall.Memory, error) {
	return s.mutateMemory(ctx, owner, path, name, w, func(m *recall.Memory, missing bool) error {
		separator := ""
		if !missing && !strings.HasSuffix(m.Body, "\n") {
			separator = "\n"
		}
		if err := checkMemorySize(len(m.Body) + len(separator) + len(text)); err != nil {
			return err
		}
		m.Body += separator + text
		return nil
	})
}

func (s *Store) mutateMemory(ctx context.Context, owner, path, name string, w recall.Writer, edit func(*recall.Memory, bool) error) (recall.Memory, error) {
	if err := guardKey(ctx, owner, path, name, false); err != nil {
		return recall.Memory{}, err
	}
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		cur, err := lockMemory(ctx, tx, owner, path, name)
		missing := errors.Is(err, recall.ErrNotFound)
		if err != nil && !missing {
			return recall.Memory{}, err
		}
		if cur.pending != nil {
			return recall.Memory{}, recall.ErrPendingLocked
		}
		m := cur.Memory
		if missing {
			if err := recall.ValidWritePath(path); err != nil {
				return recall.Memory{}, err
			}
			m = recall.Memory{Path: path, Name: name, Version: 1}
		}
		if err := edit(&m, missing); err != nil {
			return recall.Memory{}, err
		}
		return saveMemory(ctx, tx, owner, m, cur, memoryUpsert, w)
	})
}

// VerifyMemory confirms the live body without creating or resolving a proposal.
func (s *Store) VerifyMemory(ctx context.Context, owner, path, name string) (recall.Memory, error) {
	if err := guardKey(ctx, owner, path, name, false); err != nil {
		return recall.Memory{}, err
	}
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		m, err := lockMemory(ctx, tx, owner, path, name)
		if err != nil {
			return recall.Memory{}, err
		}
		if m.pending != nil {
			return recall.Memory{}, recall.ErrPendingLocked
		}
		return scanMemory(tx.QueryRow(ctx, `UPDATE conversations.memory SET verified_at=now() WHERE `+memoryKey+` AND pending_body IS NULL RETURNING `+memoryColumns, owner, path, name))
	})
}

var _ recall.MemoryReviewStore = (*Store)(nil)

// ListPendingMemories is owner-scoped keyset pagination by immutable row ID.
func (s *Store) ListPendingMemories(ctx context.Context, page recall.LifecyclePage) (recall.PendingMemoryPage, error) {
	a := recall.ActorFromContext(ctx)
	if !a.NamedHuman() {
		return recall.PendingMemoryPage{}, recall.ErrProtectedMemory
	}
	if _, err := memoryActor(ctx, a.OwnerUserID); err != nil {
		return recall.PendingMemoryPage{}, err
	}
	limit := page.Limit
	if limit == 0 {
		limit = recall.MaxMemoryLifecyclePage
	}
	cursor := uuid.Nil
	if page.PageToken != "" {
		var err error
		cursor, err = uuid.Parse(page.PageToken)
		if err != nil {
			return recall.PendingMemoryPage{}, recall.ErrTreePage
		}
	}
	if limit < 1 || limit > recall.MaxMemoryLifecyclePage {
		return recall.PendingMemoryPage{}, recall.ErrTreePage
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text,path::text,name,body,pending_body,review_generation,
   pending_by_kind,coalesce(pending_by_child,''),coalesce(pending_in_conversation::text,''),pending_at
   FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NULL AND pending_body IS NOT NULL
   AND id>$2::uuid ORDER BY id LIMIT $3`, a.OwnerUserID, cursor, limit+1)
	if err != nil {
		return recall.PendingMemoryPage{}, err
	}
	defer rows.Close()
	var out recall.PendingMemoryPage
	for rows.Next() {
		var r recall.PendingMemory
		r.Proposer.OwnerUserID = a.OwnerUserID
		if err := rows.Scan(&r.ID, &r.Path, &r.Name, &r.LiveBody, &r.PendingBody, &r.ReviewGeneration, &r.Proposer.Kind, &r.Proposer.ChildID, &r.Proposer.ConversationID, &r.PendingAt); err != nil {
			return recall.PendingMemoryPage{}, err
		}
		if len(out.Pending) == limit {
			out.NextPageToken = out.Pending[limit-1].ID
			break
		}
		out.Pending = append(out.Pending, r)
	}
	return out, rows.Err()
}

func (s *Store) ApproveMemory(ctx context.Context, p recall.ReviewProof) (recall.ReviewResult, error) {
	return s.decideMemory(ctx, p, true)
}
func (s *Store) RejectMemory(ctx context.Context, p recall.ReviewProof) (recall.ReviewResult, error) {
	return s.decideMemory(ctx, p, false)
}

func (s *Store) decideMemory(ctx context.Context, p recall.ReviewProof, approve bool) (recall.ReviewResult, error) {
	a := recall.ActorFromContext(ctx)
	if !a.NamedHuman() {
		return recall.ReviewResult{}, recall.ErrProtectedMemory
	}
	if err := p.Validate(); err != nil {
		return recall.ReviewResult{}, err
	}
	id, err := uuid.Parse(p.ID)
	if err != nil {
		return recall.ReviewResult{}, recall.ErrStaleReview
	}
	var out recall.ReviewResult
	m, err := s.guardedMemoryTx(ctx, a.OwnerUserID, func(tx pgx.Tx) (recall.Memory, error) {
		row, err := scanLockedMemory(tx.QueryRow(ctx, `SELECT `+memoryColumns+pendingColumns+` FROM conversations.memory
  WHERE owner_user_id=$1::uuid AND id=$2::uuid AND deleted_at IS NULL FOR UPDATE`, a.OwnerUserID, id))
		if errors.Is(err, recall.ErrNotFound) {
			return recall.Memory{}, recall.ErrStaleReview
		}
		if err != nil {
			return recall.Memory{}, err
		}
		if recall.ClassifyKey(row.Path, row.Name) != recall.KeyInstruction || row.pending == nil || row.generation != p.ExpectReviewGeneration ||
			recall.MemorySHA256(row.Body) != p.ExpectLiveSHA256 || recall.MemorySHA256(*row.pending) != p.ExpectPendingSHA256 {
			return recall.Memory{}, recall.ErrStaleReview
		}
		const match = ` WHERE owner_user_id=$1::uuid AND id=$2::uuid`
		const approved = `,approved_at=now(),approved_by_user=$1::uuid`
		if (!approve && row.Body == "") || (approve && *row.pending == "") {
			out.BatchID = uuid.NewString()
			stamps := `,deleted_at=now(),deleted_by_kind='human',deleted_by_user=$1::uuid,delete_batch_id=$3::uuid`
			if approve {
				stamps += approved
			}
			_, err := tx.Exec(ctx, `UPDATE conversations.memory SET `+clearPending+stamps+match, a.OwnerUserID, id, out.BatchID)
			return recall.Memory{}, err
		}
		if !approve {
			return scanMemory(tx.QueryRow(ctx, `UPDATE conversations.memory SET `+clearPending+match+` RETURNING `+memoryColumns, a.OwnerUserID, id))
		}
		if row.ValidUntil != nil {
			return recall.Memory{}, recall.ErrInvalidInstruction
		}
		// Do not list body in the unchanged update, including when a legacy row
		// is only being rejected. PostgreSQL applies the body-size trigger to rewrites.
		update := clearPending + approved + `,verified_at=now()`
		args := []any{a.OwnerUserID, id}
		unchanged := row.Body == *row.pending
		if !unchanged {
			update += `,body=$3,updated_at=now(),version=version+1,updated_by_child_id=NULL,updated_by_conversation_id=NULL,embedding=NULL,embedding_model=NULL`
			args = append(args, *row.pending)
		}
		changed, err := scanMemory(tx.QueryRow(ctx, `UPDATE conversations.memory SET `+update+match+` RETURNING `+memoryColumns, args...))
		changed.Unchanged = unchanged
		return changed, err
	})
	if err != nil {
		return recall.ReviewResult{}, err
	}
	if m.ID != "" {
		out.Memory = &m
	}
	return out, nil
}
