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
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/inject"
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
     last_turn_error, notify_policy, workspace_tools, secret_set, provider_keys,
     claude_mcp_servers, claude_tools, tool_set, skill_set, mcp_server_set)
VALUES ($1, $2::uuid, $3::uuid, $4, $5, $6, $7,
        $8, $9, $10, $11, $12, $13, $14, $15,
        $16, $17, $18, $19, $20, $21,
        $22, $23, $24, $25, $26, $27,
        $28, $29, $30, $31, $32, $33, $34,
        $35, $36, $37, $38, $39, $40, $41, $42, $43, $44)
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
    labels            = (EXCLUDED.labels - 'rafiki/parent' - 'rafiki/root' - 'rafiki/daraja-notice-mask' - 'rafiki/compaction-kill-op' - 'rafiki/compaction-op' - 'rafiki/compaction-head') ||
      jsonb_strip_nulls(jsonb_build_object(
        'rafiki/parent', conversations.child.labels->>'rafiki/parent',
        'rafiki/root', conversations.child.labels->>'rafiki/root',
        'rafiki/compaction-kill-op', conversations.child.labels->>'rafiki/compaction-kill-op',
        'rafiki/compaction-op', conversations.child.labels->>'rafiki/compaction-op',
        'rafiki/compaction-head', conversations.child.labels->>'rafiki/compaction-head')) || CASE
      WHEN coalesce(conversations.child.labels->>'rafiki/daraja-notice-launch','') = coalesce(EXCLUDED.labels->>'rafiki/daraja-notice-launch','')
      THEN CASE WHEN EXCLUDED.status='idle' AND NOT (EXCLUDED.labels ? 'rafiki/daraja-notice-launch')
        THEN jsonb_strip_nulls(jsonb_build_object('rafiki/daraja-notice-mask',
            ((conversations.child.labels->>'rafiki/daraja-notice-mask')::int & ~8)::text))
        ELSE jsonb_strip_nulls(jsonb_build_object('rafiki/daraja-notice-mask', conversations.child.labels->>'rafiki/daraja-notice-mask')) END
      ELSE '{}'::jsonb END,
    result            = EXCLUDED.result,
    last_turn_error   = EXCLUDED.last_turn_error,
    skip_derived_index = EXCLUDED.skip_derived_index,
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
// executor_set, secret_set, notify_policy, context_warning, provider_keys,
// claude_mcp_servers, claude_tools, tool_set, skill_set and mcp_server_set are
// deliberately absent from the conflict update, so a full-row write built from
// a stale snapshot can never undo a settings update. A fresh row gets
// executor_set, secret_set, notify_policy, provider_keys, claude_mcp_servers,
// claude_tools, tool_set, skill_set and mcp_server_set from the INSERT;
// context_warning starts NULL and is written only by SetChildSettings. Every
// later change to those columns goes through the dedicated column writers
// (SetExecutorSet, SetSecretSet, SetNotifyPolicy and SetChildSettings).
// workspace_tools is not a dedicated-writer column: it is in the conflict
// update below.
//
// Compaction association keys on an existing row belong to the launch-intent
// and compaction CAS statements. A same-launch snapshot can predate consume,
// so preserve the existing association (including its absence) on UPDATE.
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
// both pass a check and both write. ON CONFLICT (child_id) updates an existing
// row in place, but concurrent first inserts of the same ID can still hit
// the non-arbiter name index. The daemon serializes its snapshot writes per ID.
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

func (s *Store) writeChild(ctx context.Context, rec childstore.ChildRecord, sql string) error {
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
	providerKeys, err := marshalProviderKeys(rec.ProviderKeys)
	if err != nil {
		return fmt.Errorf("childstoredb: marshal provider keys for %s: %w", rec.ChildID, err)
	}

	tag, err := s.pool.Exec(ctx, sql,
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
		nullString(rec.LastTurnError), rec.NotifyPolicy,
		rec.WorkspaceTools, rec.SecretSet, providerKeys,
		rec.ClaudeMCPServers, rec.ClaudeTools,
		rec.ToolSet, rec.SkillSet, rec.MCPServerSet)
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

// SetSecretSet writes the secret_set column of a live row and nothing else.
func (s *Store) SetSecretSet(ctx context.Context, childID string, set []string) error {
	return s.SetChildSettings(ctx, childID, childstore.SettingsWrite{SecretSet: &set})
}

// SetNotifyPolicy writes the notify_policy column of a live row and nothing
// else.
func (s *Store) SetNotifyPolicy(ctx context.Context, childID string, policy string) error {
	return s.SetChildSettings(ctx, childID, childstore.SettingsWrite{NotifyPolicy: &policy})
}

// SetChildSettings writes the present settings columns of a live row and
// nothing else, in one statement so a multi-field edit lands atomically.
func (s *Store) SetChildSettings(ctx context.Context, childID string, write childstore.SettingsWrite) error {
	args := []any{childID}
	var sets []string
	add := func(column string, value any) {
		args = append(args, value)
		sets = append(sets, fmt.Sprintf("%s = $%d", column, len(args)))
	}
	if write.ClearSelector {
		add("executor_selector", "")
	}
	if write.SecretSet != nil {
		add("secret_set", *write.SecretSet)
	}
	if write.NotifyPolicy != nil {
		add("notify_policy", *write.NotifyPolicy)
	}
	if write.ContextWarning != nil {
		var level any = *write.ContextWarning
		if *write.ContextWarning == 0 {
			level = nil
		}
		add("context_warning", level)
	}
	if write.ProviderKeys != nil {
		keys, err := marshalProviderKeys(*write.ProviderKeys)
		if err != nil {
			return fmt.Errorf("childstoredb: marshal provider keys for %s: %w", childID, err)
		}
		args = append(args, keys)
		sets = append(sets, fmt.Sprintf("provider_keys = $%d", len(args)))
	}
	if write.ClaudeMCPServers != nil {
		add("claude_mcp_servers", *write.ClaudeMCPServers)
	}
	if write.ClaudeTools != nil {
		add("claude_tools", *write.ClaudeTools)
	}
	if write.ToolSet != nil {
		add("tool_set", *write.ToolSet)
	}
	if write.SkillSet != nil {
		add("skill_set", *write.SkillSet)
	}
	if write.MCPServerSet != nil {
		add("mcp_server_set", *write.MCPServerSet)
	}
	if len(sets) == 0 {
		return nil
	}
	sql := `UPDATE conversations.child SET ` + strings.Join(sets, ", ") + `
		  WHERE child_id = $1 AND closed_at IS NULL`
	if _, err := s.pool.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("childstoredb: set child settings %s: %w", childID, err)
	}
	return nil
}

// marshalProviderKeys encodes a provider key selection for a JSONB column,
// keeping nil (SQL NULL, a row from before user keys) distinct from an empty
// map ({}).
func marshalProviderKeys(keys map[string]string) (any, error) {
	if keys == nil {
		return nil, nil
	}
	data, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	return data, nil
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
	return s.delete(ctx, childID, nil)
}

// DeleteOwned fences the daemon-local Close claim against cross-daemon adoption.
func (s *Store) DeleteOwned(ctx context.Context, childID, daemonID string) error {
	return s.delete(ctx, childID, &daemonID)
}

// CloseClaudeRecovery finalizes an owned Claude recovery placeholder for the
// exact held operation. Recovery may have loaded Exited from a durable row
// that still says idle; this tombstone is not a receipt from its executor.
func (s *Store) CloseClaudeRecovery(ctx context.Context, childID, daemonID, opID string) (unconfirmed bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var labels map[string]string
		var closed bool
		// Use the same child -> operation lock order as phase and init writes.
		if err := tx.QueryRow(ctx, `SELECT labels, closed_at IS NOT NULL FROM conversations.child
 WHERE child_id=$1 AND coalesce(daemon_id,'')=$2 AND kind='claude' FOR UPDATE`, childID, daemonID).Scan(&labels, &closed); err != nil {
			return fmt.Errorf("lock owned Claude recovery child: %w", err)
		}
		unconfirmed = childstore.IsDaraja(labels) && labels["rafiki/daraja-exit-confirmed"] != "true"
		if closed {
			return nil // a retry after losing the tombstone commit acknowledgment
		}
		reason := "closed during Claude compaction recovery"
		if unconfirmed {
			reason += "; remote Claude stop unconfirmed; check the pinned executor"
		}
		// An explicit fresh Resume can have staged a new hand-over op without
		// consuming the Kill marker yet. A crash or Close can interrupt it
		// here. Cancel only that provably associated op, under the same lock.
		if labels[childstore.ClaudeKillOpLabel] == opID {
			if _, err := tx.Exec(ctx, `UPDATE conversations.child_compaction
 SET phase='cancelled',daemon_id=$3,error=$4,updated_at=now()
 WHERE child_id=$1 AND id=$2||'-resume' AND child_kind='claude' AND phase NOT IN ('done','cancelled')`,
				childID, opID, daemonID, reason); err != nil {
				return err
			}
		}
		// Keep a committed boundary and any earlier diagnostic; Close cancels
		// recovery, not the already committed conversation change.
		tag, err := tx.Exec(ctx, `UPDATE conversations.child_compaction o
 SET phase=CASE WHEN phase='done' THEN phase ELSE 'cancelled' END,
     daemon_id=$3, error=concat_ws('; ', NULLIF(error,''), $4::text), updated_at=now()
 WHERE o.child_id=$1 AND o.id=$2 AND o.child_kind='claude'
   AND NOT EXISTS (SELECT 1 FROM conversations.child_compaction other
       WHERE other.child_id=$1 AND other.id<>$2 AND other.phase NOT IN ('done','cancelled'))`, childID, opID, daemonID, reason)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("close fenced by Claude recovery operation")
		}
		// Do not record delivery/consumption without a witness. Later normal
		// close cleanup handles the rest of the inbox, including after crash.
		if _, err := tx.Exec(ctx, `UPDATE conversations.agent_inbox
 SET state='dropped', drop_reason=$4, updated_at=now()
 WHERE child_id=$1 AND id=$2 AND source=$3 AND state IN ('pending','sent')`, childID, opID, string(inject.KindHandover), reason); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE conversations.child SET status='exited', closed_at=now()
 WHERE child_id=$1`, childID); err != nil {
			return err
		}
		return eventlogdb.PruneClosedChild(ctx, tx, childID)
	})
	return unconfirmed, err
}

func (s *Store) delete(ctx context.Context, childID string, daemonID *string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if daemonID != nil {
			var mine bool
			err := tx.QueryRow(ctx, `SELECT coalesce(daemon_id,'') IN ('',$2) FROM conversations.child WHERE child_id=$1 FOR UPDATE`, childID, *daemonID).Scan(&mine)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			if !mine {
				return errors.New("childstoredb: close fenced by child ownership")
			}
		}
		tag, err := tx.Exec(ctx, `UPDATE conversations.child SET closed_at=now() WHERE child_id=$1 AND closed_at IS NULL`, childID)
		if err != nil {
			return fmt.Errorf("childstoredb: tombstone %s: %w", childID, err)
		}
		if tag.RowsAffected() != 0 {
			if err := cancelTombstonedCompaction(ctx, tx, childID); err != nil {
				return err
			}
			if err := eventlogdb.PruneClosedChild(ctx, tx, childID); err != nil {
				return fmt.Errorf("childstoredb: prune event log for %s: %w", childID, err)
			}
		}
		return ctx.Err()
	})
}

// cancelTombstonedCompaction runs after the tombstone has locked the child
// row, in the same transaction. An admitted or failed operation cannot survive
// either a normal close or an exact unsent Daraja reservation cleanup.
func cancelTombstonedCompaction(ctx context.Context, tx pgx.Tx, childID string) error {
	_, err := tx.Exec(ctx, `UPDATE conversations.child_compaction op SET phase='cancelled',
   daemon_id=coalesce(c.daemon_id,''), error='closed', updated_at=now()
  FROM conversations.child c WHERE c.child_id=$1 AND op.child_id=c.child_id
    AND op.phase IN ('admitted','draining','relaunching','delivering','failed')`, childID)
	return err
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

const recordsSQL = `
SELECT child_id, COALESCE(conversation_id::text, ''), COALESCE(owner_user_id::text, ''),
       kind, COALESCE(name,''), COALESCE(cwd,''), COALESCE(config_dir,''),
       COALESCE(pid, 0), COALESCE(daemon_id,''), COALESCE(ns_token,''),
       COALESCE(provider,''), COALESCE(model,''), COALESCE(thinking,''),
       COALESCE(session_file,''), COALESCE(session_dir,''), COALESCE(session_id,''),
       no_session, status, COALESCE(last_status,''),
       spawned_at, last_activity, exited_at, exit_code, COALESCE(exit_signal,''),
       COALESCE(executor_selector,''), COALESCE(workspace_mode,''), executor_set, skip_derived_index,
       max_depth, max_cost, max_children, config, labels, COALESCE(result, ''),
       COALESCE(last_turn_error, ''), notify_policy, coalesce(context_warning, 0), workspace_tools, updated_at,
       workspace_project, secret_set, provider_keys, closed_at,
       claude_mcp_servers, claude_tools, tool_set, skill_set, mcp_server_set
  FROM conversations.child
 WHERE `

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
	return s.records(ctx, `closed_at IS NULL`)
}

// Closed returns the row of one closed child, or false when the child is not
// closed or does not exist.
func (s *Store) Closed(ctx context.Context, childID string) (childstore.ChildRecord, bool, error) {
	recs, err := s.records(ctx, `closed_at IS NOT NULL AND child_id = $1`, childID)
	if err != nil || len(recs) == 0 {
		return childstore.ChildRecord{}, false, err
	}
	return recs[0], true, nil
}

func (s *Store) records(ctx context.Context, where string, args ...any) ([]childstore.ChildRecord, error) {
	rows, err := s.pool.Query(ctx, recordsSQL+where, args...)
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
			closedAt     *time.Time
			configJSON   []byte
			labelsJSON   []byte
			projectJSON  []byte
			keysJSON     []byte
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
			&rec.LastTurnError, &rec.NotifyPolicy, &rec.ContextWarning, &rec.WorkspaceTools, &rec.UpdatedAt, &projectJSON, &rec.SecretSet, &keysJSON, &closedAt,
			&rec.ClaudeMCPServers, &rec.ClaudeTools,
			&rec.ToolSet, &rec.SkillSet, &rec.MCPServerSet,
		); err != nil {
			return nil, fmt.Errorf("childstoredb: scan: %w", err)
		}
		if lastActivity != nil {
			rec.LastActivity = *lastActivity
		}
		if exitedAt != nil {
			rec.ExitedAt = *exitedAt
		}
		if closedAt != nil {
			rec.ClosedAt = *closedAt
		}
		if err := json.Unmarshal(configJSON, &rec.Config); err != nil {
			return nil, fmt.Errorf("childstoredb: decode config for %s: %w", rec.ChildID, err)
		}
		if projectJSON != nil {
			if err := json.Unmarshal(projectJSON, &rec.WorkspaceProject); err != nil {
				return nil, fmt.Errorf("childstoredb: decode workspace project for %s: %w", rec.ChildID, err)
			}
		}
		if keysJSON != nil {
			if err := json.Unmarshal(keysJSON, &rec.ProviderKeys); err != nil {
				return nil, fmt.Errorf("childstoredb: decode provider keys for %s: %w", rec.ChildID, err)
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
