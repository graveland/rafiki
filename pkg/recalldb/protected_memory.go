// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

const memoryNamespaceWait = tasksdb.MemoryNamespaceWait

// LockMemoryNamespace takes the owner lock and installs transaction-local
// wait bounds. Task writers take the exact same lock before ledger/row locks.
func LockMemoryNamespace(ctx context.Context, tx pgx.Tx, owner string) error {
	return tasksdb.LockMemoryNamespace(ctx, tx, owner)
}

// MapGuardedMemoryError normalizes only known rolled-back timeout errors.
func MapGuardedMemoryError(ctx context.Context, err error) error {
	return tasksdb.MapGuardedMemoryError(ctx, err)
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
const excludeMemoryAnchor = ` AND NOT path ~ 'projects.*{1}.identity'`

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
	if err := validMemoryKey(owner, key.Path); err != nil {
		return err
	}
	a, err := memoryMutationActor(ctx, owner)
	if err != nil {
		return err
	}
	switch memoryClass(key.Path) {
	case recall.KeyReserved:
		return recall.ErrReservedPath
	case recall.KeyAnchor:
		if !a.NamedHuman() {
			return recall.ErrProtectedMemory
		}
	case recall.KeyInstruction:
		if !a.NamedHuman() && !agentInstruction(ctx, key.Path) {
			return recall.ErrProtectedMemory
		}
	}
	if pending {
		return recall.ErrPendingLocked
	}
	return nil
}

func agentInstruction(ctx context.Context, path string) bool {
	a := recall.ActorFromContext(ctx)
	return memoryClass(path) == recall.KeyInstruction && (a.Kind == recall.ActorTopLevelAgent || a.Kind == recall.ActorChildAgent)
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

func (s *Store) readEffectiveInstruction(ctx context.Context, bump bool, owner, path string) (recall.Memory, error) {
	const columns = memoryColumns + pendingColumns
	query := `SELECT ` + columns + ` FROM conversations.memory WHERE ` + memoryKey
	if bump {
		query = `WITH bumped AS (
		 UPDATE conversations.memory SET read_at=now() WHERE ` + memoryKey + `
		 AND published AND pending_body IS NULL AND (read_at IS NULL OR read_at < now() - interval '1 hour') RETURNING *
		) SELECT ` + columns + ` FROM bumped UNION ALL ` + query + ` AND NOT EXISTS (SELECT 1 FROM bumped)`
	}
	m, err := scanLockedMemory(s.pool.QueryRow(ctx, query, owner, path))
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

func lockMemory(ctx context.Context, tx pgx.Tx, owner, path string) (lockedMemory, error) {
	return scanLockedMemory(tx.QueryRow(ctx, `SELECT `+memoryColumns+pendingColumns+` FROM conversations.memory WHERE `+memoryKey+` FOR UPDATE`, owner, path))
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

func guardKey(ctx context.Context, owner, path string, pending bool) error {
	return GuardMemoryMutation(ctx, owner, recall.MemoryKey{Path: path}, pending)
}

// PutMemory writes on the live key, or proposes an instruction change.
func (s *Store) PutMemory(ctx context.Context, owner string, m recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) { return s.PutMemoryTx(ctx, tx, owner, m, opts) })
}

// PutMemoryTx is PutMemory in a caller-owned READ COMMITTED transaction. The
// caller must already hold LockMemoryNamespace, and observe only after commit.
func (s *Store) PutMemoryTx(ctx context.Context, tx pgx.Tx, owner string, m recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	if err := guardKey(ctx, owner, m.Path, false); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(m.Path); err != nil {
		return recall.Memory{}, err
	}
	current, err := lockMemory(ctx, tx, owner, m.Path)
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
	return s.saveMemory(ctx, tx, owner, m, current, query, opts.Writer)
}

func (s *Store) saveMemory(ctx context.Context, tx pgx.Tx, owner string, m recall.Memory, current lockedMemory, query string, w recall.Writer) (recall.Memory, error) {
	class := memoryClass(m.Path)
	switch class {
	case recall.KeyAnchor:
		meta, err := ValidateIdentityMetaTx(ctx, tx, owner, recall.MemoryKey{Path: m.Path}, m.Meta, current.ID)
		if err != nil {
			return recall.Memory{}, err
		}
		m.Meta = meta
	case recall.KeyInstruction:
		if m.Body == "" || m.ValidUntil != nil {
			return recall.Memory{}, recall.ErrInvalidInstruction
		}
		if agentInstruction(ctx, m.Path) {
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
			return s.proposeMemory(ctx, tx, owner, m, current.ID)
		}
	}
	return writeMemory(ctx, tx, query, owner, m, w)
}

func (s *Store) proposeMemory(ctx context.Context, tx pgx.Tx, owner string, m recall.Memory, id string) (recall.Memory, error) {
	if err := checkMemorySize(len(m.Body)); err != nil {
		return recall.Memory{}, err
	}
	actor := recall.ActorFromContext(ctx)
	var row pgx.Row
	if id == "" {
		row = tx.QueryRow(ctx, `INSERT INTO conversations.memory
   (owner_user_id,path,body,pending_body,pending_by_kind,pending_by_child,pending_in_conversation,pending_at,review_generation)
   VALUES ($1::uuid,$2::ltree,'',$3,$4,nullif($5,''),nullif($6,'')::uuid,now(),nextval('conversations.memory_review_generation_seq')) RETURNING `+memoryColumns,
			owner, m.Path, m.Body, string(actor.Kind), actor.ChildID, actor.ConversationID)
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
	s.queueProposal(ctx, tx, Proposal{Owner: owner, MemoryID: out.ID, AgentID: actor.ChildID, Waits: true})
	return out, nil
}

// Proposal is a proposed change of an instruction that was made or decided.
type Proposal struct {
	Owner, MemoryID string
	// AgentID is the agent that made it.
	AgentID string
	// Waits says whether it waits for a decision.
	Waits bool
}

// ProposalQueue takes a proposal in the transaction that made or decided it, so
// that what it queues commits with the change.
type ProposalQueue interface {
	ProposalChangedTx(ctx context.Context, tx pgx.Tx, p Proposal) error
}

// SetProposalQueue installs the queue every later proposal goes to. Call it
// before the store is used.
func (s *Store) SetProposalQueue(q ProposalQueue) { s.proposals = q }

// queueProposal hands p to the queue. It works in a savepoint: a notification
// that cannot be queued must not cost the change.
func (s *Store) queueProposal(ctx context.Context, tx pgx.Tx, p Proposal) {
	if s.proposals == nil {
		return
	}
	if err := pgx.BeginFunc(ctx, tx, func(tx pgx.Tx) error { return s.proposals.ProposalChangedTx(ctx, tx, p) }); err != nil {
		slog.Warn("memory: queue notifications", "memory", p.MemoryID, "error", err)
	}
}

// EditMemory replaces one exact match in the locked live memory.
func (s *Store) EditMemory(ctx context.Context, owner, path, oldString, newString string, w recall.Writer) (recall.Memory, error) {
	return s.mutateMemory(ctx, owner, path, w, func(m *recall.Memory, missing bool) error {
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
func (s *Store) AppendMemory(ctx context.Context, owner, path, text string, w recall.Writer) (recall.Memory, error) {
	return s.mutateMemory(ctx, owner, path, w, func(m *recall.Memory, missing bool) error {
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

func (s *Store) mutateMemory(ctx context.Context, owner, path string, w recall.Writer, edit func(*recall.Memory, bool) error) (recall.Memory, error) {
	if err := guardKey(ctx, owner, path, false); err != nil {
		return recall.Memory{}, err
	}
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		cur, err := lockMemory(ctx, tx, owner, path)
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
			m = recall.Memory{Path: path, Version: 1}
		}
		if err := edit(&m, missing); err != nil {
			return recall.Memory{}, err
		}
		return s.saveMemory(ctx, tx, owner, m, cur, memoryUpsert, w)
	})
}

// VerifyMemory confirms the live body without creating or resolving a proposal.
func (s *Store) VerifyMemory(ctx context.Context, owner, path string) (recall.Memory, error) {
	if err := guardKey(ctx, owner, path, false); err != nil {
		return recall.Memory{}, err
	}
	return s.guardedMemoryTx(ctx, owner, func(tx pgx.Tx) (recall.Memory, error) {
		m, err := lockMemory(ctx, tx, owner, path)
		if err != nil {
			return recall.Memory{}, err
		}
		if m.pending != nil {
			return recall.Memory{}, recall.ErrPendingLocked
		}
		return scanMemory(tx.QueryRow(ctx, `UPDATE conversations.memory SET verified_at=now() WHERE `+memoryKey+` AND pending_body IS NULL RETURNING `+memoryColumns, owner, path))
	})
}

var _ recall.MemoryReviewStore = (*Store)(nil)

// ListPendingMemories lists the owner's pending proposals in path order. A
// page token is a row ID that resolves to the exclusive starting path.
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
	if limit < 1 || limit > recall.MaxMemoryLifecyclePage {
		return recall.PendingMemoryPage{}, recall.ErrTreePage
	}
	var afterPath *string
	if page.PageToken != "" {
		cursor, err := uuid.Parse(page.PageToken)
		if err != nil || cursor == uuid.Nil {
			return recall.PendingMemoryPage{}, recall.ErrTreePage
		}
		var path string
		err = s.pool.QueryRow(ctx, `SELECT path::text FROM conversations.memory WHERE owner_user_id=$1::uuid AND id=$2::uuid`, a.OwnerUserID, cursor).Scan(&path)
		if errors.Is(err, pgx.ErrNoRows) {
			return recall.PendingMemoryPage{}, recall.ErrTreePage
		}
		if err != nil {
			return recall.PendingMemoryPage{}, err
		}
		afterPath = &path
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text,path::text,body,pending_body,review_generation,
   pending_by_kind,coalesce(pending_by_child,''),coalesce(pending_in_conversation::text,''),pending_at
   FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NULL AND pending_body IS NOT NULL
   AND ($2::ltree IS NULL OR path > $2::ltree)
   ORDER BY path LIMIT $3`, a.OwnerUserID, afterPath, limit+1)
	if err != nil {
		return recall.PendingMemoryPage{}, err
	}
	defer rows.Close()
	var out recall.PendingMemoryPage
	for rows.Next() {
		var r recall.PendingMemory
		r.Proposer.OwnerUserID = a.OwnerUserID
		if err := rows.Scan(&r.ID, &r.Path, &r.LiveBody, &r.PendingBody, &r.ReviewGeneration, &r.Proposer.Kind, &r.Proposer.ChildID, &r.Proposer.ConversationID, &r.PendingAt); err != nil {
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
		if memoryClass(row.Path) != recall.KeyInstruction || row.pending == nil || row.generation != p.ExpectReviewGeneration ||
			recall.MemorySHA256(row.Body) != p.ExpectLiveSHA256 || recall.MemorySHA256(*row.pending) != p.ExpectPendingSHA256 {
			return recall.Memory{}, recall.ErrStaleReview
		}
		out.Path = row.Path
		s.queueProposal(ctx, tx, Proposal{Owner: a.OwnerUserID, MemoryID: row.ID})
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
