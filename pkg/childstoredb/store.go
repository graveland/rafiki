// SPDX-License-Identifier: Apache-2.0

// Package childstoredb is the Postgres implementation of
// childstore.ChildStore. It owns every SQL statement against
// conversations.child, keeping the controller free of them.
package childstoredb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
)

// Store persists child records to conversations.child.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Store backed by pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

var _ childstore.ChildStore = (*Store)(nil)

const upsertSQL = `
INSERT INTO conversations.child
    (child_id, conversation_id, owner_user_id, kind, name, cwd, config_dir,
     pid, daemon_id, ns_token, provider, model, thinking, session_file, session_dir,
     session_id, no_session, status, last_status, spawned_at, last_activity,
     exited_at, exit_code, exit_signal, executor_selector, workspace_mode, executor_set,
     max_depth, max_cost, max_children, config, labels, result, skip_derived_index,
     pending_question, last_turn_error, notify_policy, workspace_tools)
VALUES ($1, $2::uuid, $3::uuid, $4, $5, $6, $7,
        $8, $9, $10, $11, $12, $13, $14, $15,
        $16, $17, $18, $19, $20, $21,
        $22, $23, $24, $25, $26, $27,
        $28, $29, $30, $31, $32, $33, $34,
        $35, $36, $37, $38)
ON CONFLICT (child_id) DO UPDATE SET
    status            = EXCLUDED.status,
    last_status       = COALESCE(EXCLUDED.last_status, conversations.child.last_status),
    conversation_id   = COALESCE(EXCLUDED.conversation_id, conversations.child.conversation_id),
    owner_user_id     = COALESCE(EXCLUDED.owner_user_id, conversations.child.owner_user_id),
    name              = EXCLUDED.name,
    cwd               = EXCLUDED.cwd,
    config_dir        = EXCLUDED.config_dir,
    pid               = EXCLUDED.pid,
    daemon_id         = EXCLUDED.daemon_id,
    ns_token          = EXCLUDED.ns_token,
    provider          = EXCLUDED.provider,
    model             = EXCLUDED.model,
    thinking          = EXCLUDED.thinking,
    session_file      = EXCLUDED.session_file,
    session_dir       = EXCLUDED.session_dir,
    session_id        = EXCLUDED.session_id,
    no_session        = EXCLUDED.no_session,
    last_activity     = EXCLUDED.last_activity,
    exited_at         = EXCLUDED.exited_at,
    exit_code         = EXCLUDED.exit_code,
    exit_signal       = EXCLUDED.exit_signal,
    executor_selector = EXCLUDED.executor_selector,
    workspace_mode    = EXCLUDED.workspace_mode,
    max_depth         = EXCLUDED.max_depth,
    max_cost          = EXCLUDED.max_cost,
    max_children      = EXCLUDED.max_children,
    config            = EXCLUDED.config,
    labels            = EXCLUDED.labels - 'rafiki/daraja-notice-mask' || CASE
      WHEN coalesce(conversations.child.labels->>'rafiki/daraja-notice-launch','') = coalesce(EXCLUDED.labels->>'rafiki/daraja-notice-launch','')
      THEN CASE WHEN EXCLUDED.status='idle' AND NOT (EXCLUDED.labels ? 'rafiki/daraja-notice-launch')
        THEN jsonb_strip_nulls(jsonb_build_object('rafiki/daraja-notice-mask',
            ((conversations.child.labels->>'rafiki/daraja-notice-mask')::int & ~8)::text))
        ELSE jsonb_strip_nulls(jsonb_build_object('rafiki/daraja-notice-mask', conversations.child.labels->>'rafiki/daraja-notice-mask')) END
      ELSE '{}'::jsonb END,
    result            = EXCLUDED.result,
    pending_question  = EXCLUDED.pending_question,
    last_turn_error   = EXCLUDED.last_turn_error,
    skip_derived_index = EXCLUDED.skip_derived_index,
    notify_policy     = EXCLUDED.notify_policy,
    workspace_tools   = EXCLUDED.workspace_tools,
    closed_at         = NULL,
    updated_at        = now()`

const unmanagedChildFence = `NOT (conversations.child.labels ? 'rafiki/daraja-notice-launch')`

// upsertLiveSQL is upsertSQL with the conflict update gated on the row still
// being live. The WHERE belongs to the DO UPDATE action: a conflicting row that
// fails it is left EXACTLY as it was — closed_at included — and the statement
// reports zero rows. Upsert distinguishes a tombstone from a managed fence.
//
// This is what makes a native thread child's birth safe against a concurrent
// close: the caller's "is this row closed?" read and its write cannot be one
// statement, so the WRITE is the authority. A row written after its tombstone
// was stamped stays tombstoned.
const upsertLiveSQL = upsertSQL + `
WHERE conversations.child.closed_at IS NULL AND ` + unmanagedChildFence

// Full row writes can only update the committed launch under the same owner.
const upsertManagedSQL = upsertSQL + `
WHERE conversations.child.closed_at IS NULL
  AND conversations.child.daemon_id IS NOT DISTINCT FROM EXCLUDED.daemon_id
  AND conversations.child.owner_user_id IS NOT DISTINCT FROM EXCLUDED.owner_user_id
  AND conversations.child.labels->>'rafiki/daraja-notice-launch' = EXCLUDED.labels->>'rafiki/daraja-notice-launch'`

// Upsert writes rec, creating the row or updating it in place.
//
// An unmanaged upsert without RefuseIfClosed may clear closed_at. Snapshot
// writers set RefuseIfClosed to preserve tombstones. Managed writes always
// refuse closed rows and require the same daemon, owner, and launch on conflict.
// With RefuseIfClosed, a matching tombstone returns childstore.ErrClosed.
//
// executor_set is deliberately absent from the conflict update: a fresh row
// gets it from the INSERT and every later change goes through SetExecutorSet,
// so a full-row write built from a stale snapshot can never undo a set update.
//
// workspace_project is absent from both INSERT and UPDATE: only
// SetWorkspaceProject writes the first snapshot, once the row exists.
//
// The two COALESCEs are load-bearing. last_status is written once, by the exit
// path, and an ordinary status write must not blank it or the recovery
// predicate loses the only value it reads. conversation_id becomes known after
// the row already exists, and a later write that has not re-read it must not
// erase the correlation.
//
// A write that would give a live child the name of a live sibling fails, and
// the error wraps childstore.ErrNameTaken: the name rule is enforced by the
// child_sibling_name_live index, not by a pre-read, so two racing spawns cannot
// both pass a check and both write. Re-upserting a row with its own name is not
// a conflict — ON CONFLICT (child_id) updates in place.
func (s *Store) Upsert(ctx context.Context, rec childstore.ChildRecord) error {
	sql := upsertSQL + ` WHERE ` + unmanagedChildFence
	if rec.RefuseIfClosed {
		sql = upsertLiveSQL
	}
	if rec.Labels[childstore.DarajaLaunchLabel] != "" {
		sql = upsertManagedSQL
	}
	return s.writeChild(ctx, rec, sql)
}

// UpsertSnapshot is the runtime writer. Unmanaged snapshots cannot
// overwrite a foreign claim. The only exception is a fundi engine holding
// the exact live lease for the row's existing conversation. Hold a share lock
// on that lease through the child write so stale holders cannot take it back.
func (s *Store) UpsertSnapshot(ctx context.Context, rec childstore.ChildRecord, lease conv.Lease) error {
	if rec.Labels[childstore.DarajaLaunchLabel] != "" {
		return s.Upsert(ctx, rec)
	}
	const owned = `(COALESCE(NULLIF(conversations.child.daemon_id,''), EXCLUDED.daemon_id) = EXCLUDED.daemon_id
	 AND COALESCE(NULLIF(conversations.child.labels->>'rafiki/daemon',''), EXCLUDED.daemon_id) = EXCLUDED.daemon_id)`
	if rec.Labels["rafiki/native-subagent"] == "1" {
		// A native thread follows its parent's ownership, never its own
		// lease. Require the same stored parent and confirm its durable
		// ownership before transferring an already claimed thread row.
		const parentOwned = ` OR (conversations.child.labels->>'rafiki/parent' = EXCLUDED.labels->>'rafiki/parent'
		 AND EXISTS (SELECT 1 FROM conversations.child p WHERE p.child_id=EXCLUDED.labels->>'rafiki/parent'
		 AND p.closed_at IS NULL AND p.daemon_id=EXCLUDED.daemon_id
		 AND p.labels->>'rafiki/daemon'=EXCLUDED.daemon_id FOR SHARE))`
		return s.writeChild(ctx, rec, upsertLiveSQL+` AND (`+owned+parentOwned+`)`)
	}
	if rec.Kind != "fundi" || !lease.Held() || lease.Holder != rec.DaemonID || lease.ConversationID != rec.ConversationID {
		return s.writeChild(ctx, rec, upsertLiveSQL+` AND `+owned)
	}
	const fenced = ` AND EXISTS (SELECT 1 FROM conversations.conversation_lease l
	 WHERE l.conversation_id=EXCLUDED.conversation_id AND l.holder=EXCLUDED.daemon_id
	 AND l.token=$39::uuid AND l.expires_at>clock_timestamp() FOR SHARE)
	 AND (` + owned + ` OR conversations.child.conversation_id=EXCLUDED.conversation_id)`
	return s.writeChild(ctx, rec, upsertLiveSQL+fenced, lease.Token)
}

func (s *Store) writeChild(ctx context.Context, rec childstore.ChildRecord, sql string, extra ...any) error {
	config, err := json.Marshal(rec.Config)
	if err != nil {
		return fmt.Errorf("childstoredb: marshal config: %w", err)
	}
	labels := rec.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	labelsJSON, err := json.Marshal(labels)
	if err != nil {
		return fmt.Errorf("childstoredb: marshal labels: %w", err)
	}

	args := []any{
		rec.ChildID, nullString(rec.ConversationID), nullString(rec.OwnerUserID),
		rec.Kind, rec.Name, rec.Cwd, rec.ConfigDir,
		nullInt(rec.PID), rec.DaemonID, rec.NSToken, rec.Provider, rec.Model, rec.Thinking,
		rec.SessionFile, rec.SessionDir, rec.SessionID, rec.NoSession,
		rec.Status, nullString(rec.LastStatus),
		rec.SpawnedAt, nullTime(rec.LastActivity), nullTime(rec.ExitedAt),
		rec.ExitCode, rec.ExitSignal,
		rec.ExecutorSelector, rec.WorkspaceMode, rec.ExecutorSet,
		rec.MaxDepth, rec.MaxCost, rec.MaxChildren,
		config, labelsJSON, nullString(rec.Result), rec.SkipDerivedIndex,
		nullString(rec.PendingQuestion), nullString(rec.LastTurnError), rec.NotifyPolicy,
		rec.WorkspaceTools}
	tag, err := s.pool.Exec(ctx, sql, append(args, extra...)...)
	if err != nil {
		if isSiblingNameViolation(err) {
			return fmt.Errorf("childstoredb: upsert %s: %w", rec.ChildID, childstore.ErrNameTaken)
		}
		return fmt.Errorf("childstoredb: upsert %s: %w", rec.ChildID, err)
	}
	if tag.RowsAffected() == 0 {
		if !rec.RefuseIfClosed {
			return fmt.Errorf("childstoredb: child write fenced for %s", rec.ChildID)
		}
		closed, err := s.snapshotTombstoned(ctx, rec)
		if err != nil {
			return fmt.Errorf("childstoredb: check fenced child %s: %w", rec.ChildID, err)
		}
		if closed {
			return fmt.Errorf("childstoredb: upsert %s: %w", rec.ChildID, childstore.ErrClosed)
		}
		return fmt.Errorf("childstoredb: child write fenced for %s", rec.ChildID)
	}
	return nil
}

// snapshotTombstoned classifies a rejected snapshot write without changing any
// row. A managed tombstone permits cleanup only for the same daemon, owner,
// and launch, matching the identity predicates in upsertManagedSQL.
func (s *Store) snapshotTombstoned(ctx context.Context, rec childstore.ChildRecord) (bool, error) {
	launch := rec.Labels[childstore.DarajaLaunchLabel]
	if launch == "" {
		return s.IsClosed(ctx, rec.ChildID)
	}
	var closed bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.child
		WHERE child_id = $1 AND closed_at IS NOT NULL
		  AND daemon_id IS NOT DISTINCT FROM $2
		  AND owner_user_id IS NOT DISTINCT FROM $3::uuid
		  AND labels->>'rafiki/daraja-notice-launch' = $4)`,
		rec.ChildID, rec.DaemonID, nullString(rec.OwnerUserID), launch).Scan(&closed)
	return closed, err
}

// SetExecutorSet writes the executor_set column of a live row and nothing else.
func (s *Store) SetExecutorSet(ctx context.Context, childID string, set []string) error {
	if _, err := s.pool.Exec(ctx,
		`UPDATE conversations.child SET executor_set = $2
		  WHERE child_id = $1 AND closed_at IS NULL`, childID, set); err != nil {
		return fmt.Errorf("childstoredb: set executor set %s: %w", childID, err)
	}
	return nil
}

// SetWorkspaceProject saves the first non-nil project snapshot on a live row.
func (s *Store) SetWorkspaceProject(ctx context.Context, childID string, project *childstore.WorkspaceProjectContext) error {
	if project == nil {
		return nil
	}
	data, err := json.Marshal(project)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `UPDATE conversations.child SET workspace_project = $2::jsonb
		WHERE child_id = $1 AND closed_at IS NULL AND workspace_project IS NULL`, childID, data)
	if err != nil {
		return fmt.Errorf("childstoredb: set workspace project %s: %w", childID, err)
	}
	return nil
}

// isSiblingNameViolation reports whether err is the child_sibling_name_live
// unique violation and nothing else. Matching on the constraint name as well as
// the SQLSTATE is deliberate: the sibling-name rule has a caller-visible
// meaning (pick another name), while every other 23505 on this table is a bug,
// and mapping those to ErrNameTaken would make a caller retry a broken write
// forever.
func isSiblingNameViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "child_sibling_name_live"
}

// NameHolder returns the live child holding name among ownerUserID's children
// of parentID, found by exactly the predicate child_sibling_name_live indexes.
//
// The empty name is answered without a query: the index exempts empty names
// (`coalesce(name,”) <> ”`), so no row can hold one and a query would only
// find unindexed rows the rule does not cover.
func (s *Store) NameHolder(ctx context.Context, ownerUserID, parentID, name string) (string, string, bool, error) {
	if name == "" {
		return "", "", false, nil
	}
	var childID, status string
	err := s.pool.QueryRow(ctx, nameHolderSQL, ownerUserID, parentID, name).Scan(&childID, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, fmt.Errorf("childstoredb: name holder %q: %w", name, err)
	}
	return childID, status, true, nil
}

// nameHolderSQL mirrors child_sibling_name_live term for term: the same two
// coalesces (an empty owner is an anonymous owner; an absent parent is top
// level), the same live filter. parent_id is the generated column migration
// 0076 derives from labels->>'rafiki/parent'. An index and a query that
// disagree answer "free" for a name the next Upsert then refuses.
const nameHolderSQL = `
SELECT child_id, status
  FROM conversations.child
 WHERE coalesce(owner_user_id::text, '') = $1
   AND coalesce(parent_id, '') = $2
   AND name = $3
   AND closed_at IS NULL
 LIMIT 1`

// Delete tombstones the child and prunes one page of its event buffer in one
// transaction. Scripts are never pruned. The sweep handles the remainder. A
// missing or already closed child requires no prune.
func (s *Store) Delete(ctx context.Context, childID string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE conversations.child SET closed_at = now()
		  WHERE child_id = $1 AND closed_at IS NULL`, childID)
		if err != nil {
			return fmt.Errorf("childstoredb: tombstone %s: %w", childID, err)
		}
		if tag.RowsAffected() != 0 {
			if err := eventlogdb.PruneClosedChild(ctx, tx, childID); err != nil {
				return fmt.Errorf("childstoredb: prune event log for %s: %w", childID, err)
			}
		}
		return ctx.Err()
	})
}

// IsClosed reports whether childID's row exists with a close tombstone. A
// missing row is false, not an error: "no such row" and "a live row" are the
// same answer to the caller (its id may be reused freely), and only a tombstone
// forbids it.
//
// This is the one question List cannot answer — List returns live rows only,
// by design — and it exists because a native thread child's id is
// deterministic: the same (parent, thread) is rematerialized on every turn, so
// a live parent's thread can address a row an earlier close tombstoned.
func (s *Store) IsClosed(ctx context.Context, childID string) (bool, error) {
	var closed bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM conversations.child
		                 WHERE child_id = $1 AND closed_at IS NOT NULL)`, childID).Scan(&closed)
	if err != nil {
		return false, fmt.Errorf("childstoredb: is closed %s: %w", childID, err)
	}
	return closed, nil
}

// adoptSQL re-stamps ownership and nothing else.
//
// Three properties are load-bearing:
//
//   - daemon_id and the rafiki/daemon label move TOGETHER. Recovery's ownership
//     predicate reads the column; Close's gate reads the label. A stamp that
//     moved only one would leave the two gates disagreeing — the exact
//     failure (uncloseable rows) this exists to fix.
//   - status is untouched. An adopted corpse stays exited; an adopted live
//     row stays idle/streaming and is resumed. Row content belongs to the
//     child's own writes, never to the boot scan.
//   - ns_token is untouched, deliberately. It is the namespace proof for the
//     recorded PID (recoverOne's orphan signal), not an ownership column: the
//     PID in an adopted row belongs to the previous pod's namespace, and
//     stamping ours would license a SIGTERM at a PID that is not ours.
//
// updated_at IS bumped: the row was just written and the freshness gate reads
// honestly. A sibling daemon booting inside foreignFreshGrace then classifies
// the row foreignLive instead of adopting it too — the desired behaviour,
// because the conversation lease, not the stamp, decides who actually runs
// the child.
//
// The closed_at guard keeps the stamp a no-op on a row closed in the race
// between List and this write; it must never re-open a closed row (only Upsert
// asserts liveness — see its doc comment).
const adoptSQL = `
UPDATE conversations.child SET
    daemon_id  = $2,
    labels     = labels || jsonb_build_object('rafiki/daemon', $2::text),
    updated_at = now()
WHERE child_id = $1 AND closed_at IS NULL`

func (s *Store) AdoptOwnership(ctx context.Context, childID, daemonID string) error {
	if _, err := s.pool.Exec(ctx, adoptSQL, childID, daemonID); err != nil {
		return fmt.Errorf("childstoredb: adopt ownership %s: %w", childID, err)
	}
	return nil
}

// ObserveOwnership reads just the generation needed by an explicit local
// Claude resume of a foreign placeholder. Adoption still uses a separate CAS.
func (s *Store) ObserveOwnership(ctx context.Context, childID string) (childstore.ChildRecord, error) {
	r := childstore.ChildRecord{ChildID: childID}
	err := s.pool.QueryRow(ctx, `SELECT coalesce(daemon_id,''), coalesce(conversation_id::text,''), updated_at
	 FROM conversations.child WHERE child_id=$1 AND closed_at IS NULL`, childID).Scan(&r.DaemonID, &r.ConversationID, &r.UpdatedAt)
	return r, err
}

// AdoptObservedOwnership is boot recovery's compare-and-swap form of adoption.
// Its returned revision is the only adopted generation recovery may mark exited.
func (s *Store) AdoptObservedOwnership(ctx context.Context, rec childstore.ChildRecord, daemonID string) (time.Time, error) {
	var updated time.Time
	err := s.pool.QueryRow(ctx, adoptSQL+` AND updated_at=$3 AND coalesce(daemon_id,'')=$4
	AND NOT EXISTS (SELECT 1 FROM conversations.conversation_lease l WHERE l.conversation_id=child.conversation_id AND l.expires_at>clock_timestamp())
	RETURNING updated_at`, rec.ChildID, daemonID, rec.UpdatedAt, rec.DaemonID).Scan(&updated)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	return updated, err
}

// MarkRecoveryExited records an abandoned launch without upserting a snapshot.
// ANY newer write (even a non-lifecycle update to this row), ownership
// transfer or close makes the observed generation obsolete. An exact
// surviving generation with a live lease is retried after the lease has lapsed.
func (s *Store) MarkRecoveryExited(ctx context.Context, rec childstore.ChildRecord, daemonID string) (marked, retry bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var id string
	err = tx.QueryRow(ctx, `SELECT child_id FROM conversations.child
		WHERE child_id=$1 AND closed_at IS NULL AND updated_at=$2 AND status=$3
		AND coalesce(daemon_id,'')=$4 AND coalesce(labels->>'rafiki/daemon',$4)=$4 FOR UPDATE`,
		rec.ChildID, rec.UpdatedAt, rec.Status, rec.DaemonID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil // superseded (including an already committed attempt)
	}
	if err != nil {
		return false, false, err
	}
	// Use a fresh snapshot after waiting for the child lock. We never take an
	// owner namespace or task lock here; the sweep will recheck all fences.
	tag, err := tx.Exec(ctx, `UPDATE conversations.child c SET status='exited',last_status=c.status,
		exited_at=clock_timestamp(),pid=NULL,daemon_id=nullif($2,''),labels=CASE WHEN $2='' THEN c.labels
		ELSE c.labels || jsonb_build_object('rafiki/daemon',$2::text) END,updated_at=clock_timestamp()
		WHERE c.child_id=$1 AND NOT EXISTS (SELECT 1 FROM conversations.conversation_lease l
		WHERE l.conversation_id=c.conversation_id AND l.expires_at>clock_timestamp())`, id, daemonID)
	if err != nil {
		return false, false, err
	}
	if tag.RowsAffected() == 0 {
		return false, true, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return false, false, err
	}
	return true, false, nil
}

const listSQL = `
SELECT child_id, COALESCE(conversation_id::text, ''), COALESCE(owner_user_id::text, ''),
       kind, COALESCE(name,''), COALESCE(cwd,''), COALESCE(config_dir,''),
       COALESCE(pid, 0), COALESCE(daemon_id,''), COALESCE(ns_token,''),
       COALESCE(provider,''), COALESCE(model,''), COALESCE(thinking,''),
       COALESCE(session_file,''), COALESCE(session_dir,''), COALESCE(session_id,''),
       no_session, status, COALESCE(last_status,''),
       spawned_at, last_activity, exited_at, exit_code, COALESCE(exit_signal,''),
       COALESCE(executor_selector,''), COALESCE(workspace_mode,''), executor_set, skip_derived_index,
       max_depth, max_cost, max_children, config, labels, COALESCE(result, ''),
       COALESCE(pending_question, ''), COALESCE(last_turn_error, ''), notify_policy, workspace_tools, updated_at,
       workspace_project
  FROM conversations.child
 WHERE closed_at IS NULL`

// List returns every live child row.
//
// Tombstones (Delete above) are excluded here rather than by any caller: List
// drives recovery, and a tombstoned row that reached it would be resumed as a
// live child — a closed agent coming back from the dead on daemon restart.
//
// It returns all the live ones rather than filtering further: the caller loads every row into
// the in-memory store (so rafiki list shows the same set it always did) and
// applies the recovery predicate itself.
func (s *Store) List(ctx context.Context) ([]childstore.ChildRecord, error) {
	rows, err := s.pool.Query(ctx, listSQL)
	if err != nil {
		return nil, fmt.Errorf("childstoredb: list: %w", err)
	}
	defer rows.Close()

	var out []childstore.ChildRecord
	for rows.Next() {
		var (
			rec          childstore.ChildRecord
			lastActivity *time.Time
			exitedAt     *time.Time
			configJSON   []byte
			labelsJSON   []byte
			projectJSON  []byte
		)
		if err := rows.Scan(
			&rec.ChildID, &rec.ConversationID, &rec.OwnerUserID,
			&rec.Kind, &rec.Name, &rec.Cwd, &rec.ConfigDir,
			&rec.PID, &rec.DaemonID, &rec.NSToken,
			&rec.Provider, &rec.Model, &rec.Thinking,
			&rec.SessionFile, &rec.SessionDir, &rec.SessionID,
			&rec.NoSession, &rec.Status, &rec.LastStatus,
			&rec.SpawnedAt, &lastActivity, &exitedAt, &rec.ExitCode, &rec.ExitSignal,
			&rec.ExecutorSelector, &rec.WorkspaceMode, &rec.ExecutorSet, &rec.SkipDerivedIndex,
			&rec.MaxDepth, &rec.MaxCost, &rec.MaxChildren,
			&configJSON, &labelsJSON, &rec.Result,
			&rec.PendingQuestion, &rec.LastTurnError, &rec.NotifyPolicy, &rec.WorkspaceTools, &rec.UpdatedAt, &projectJSON,
		); err != nil {
			return nil, fmt.Errorf("childstoredb: scan: %w", err)
		}
		if lastActivity != nil {
			rec.LastActivity = *lastActivity
		}
		if exitedAt != nil {
			rec.ExitedAt = *exitedAt
		}
		if err := json.Unmarshal(configJSON, &rec.Config); err != nil {
			return nil, fmt.Errorf("childstoredb: decode config for %s: %w", rec.ChildID, err)
		}
		if projectJSON != nil {
			if err := json.Unmarshal(projectJSON, &rec.WorkspaceProject); err != nil {
				return nil, fmt.Errorf("childstoredb: decode workspace project for %s: %w", rec.ChildID, err)
			}
		}
		if err := decodeChildLabels(labelsJSON, &rec.Labels); err != nil {
			return nil, fmt.Errorf("childstoredb: decode labels for %s: %w", rec.ChildID, err)
		}
		if len(rec.Labels) == 0 {
			rec.Labels = nil
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// nullString maps "" to SQL NULL, so an unknown uuid column stays NULL rather
// than failing a cast on the empty string.
func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullInt(i int) any {
	if i == 0 {
		return nil
	}
	return i
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func decodeChildLabels(raw []byte, out *map[string]string) error {
	if err := json.Unmarshal(raw, out); err != nil {
		var labels map[string]json.RawMessage
		if json.Unmarshal(raw, &labels) != nil {
			return err
		}
		const mask = "rafiki/daraja-notice-mask"
		var bits int
		if labels[mask] == nil || json.Unmarshal(labels[mask], &bits) != nil {
			return err
		}
		labels[mask] = json.RawMessage(fmt.Sprintf("%q", fmt.Sprint(bits)))
		corrected, marshalErr := json.Marshal(labels)
		if marshalErr != nil {
			return marshalErr
		}
		return json.Unmarshal(corrected, out)
	}
	return nil
}
