// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/inbox"
)

// CommitDarajaIntent reserves a fresh ID or replaces exactly the observed
// generation on an open, owned row. It does not authorize remote task release.
func (s *Store) CommitDarajaIntent(ctx context.Context, rec childstore.ChildRecord, prior string, fresh bool) error {
	if fresh {
		insert, _, _ := strings.Cut(upsertSQL, "ON CONFLICT (child_id)")
		return s.writeChild(ctx, rec, insert)
	}
	tag, err := s.pool.Exec(ctx, `UPDATE conversations.child SET
   labels=(labels - 'rafiki/daraja-notice-mask' - 'rafiki/daraja-exit-confirmed' - 'rafiki/compaction-op' - 'rafiki/compaction-head' - 'rafiki/compaction-kill-op') ||
      jsonb_build_object('rafiki/daraja-notice-launch',$5::text,'rafiki/daraja-launch-intent','true','rafiki/executor',$6::text) ||
      jsonb_strip_nulls(jsonb_build_object('rafiki/compaction-op',nullif($7::text,''),
       'rafiki/compaction-head',nullif($8::text,''),'rafiki/compaction-exact-capture',nullif($9::text,''))),
   updated_at=now()
   WHERE child_id=$1 AND closed_at IS NULL AND coalesce(daemon_id,'')=$2
     AND owner_user_id IS NOT DISTINCT FROM $3 AND coalesce(labels->>'rafiki/daraja-notice-launch','')=$4
     AND coalesce(labels->>'rafiki/compaction-kill-op','')=$10
     AND ($10='' OR (labels->>'rafiki/executor'=$6 AND EXISTS (
       SELECT 1 FROM conversations.child_compaction o WHERE o.id=$7
       AND o.child_id=$1 AND o.phase='delivering' AND o.child_kind='claude' FOR SHARE)))`,
		rec.ChildID, rec.DaemonID, nullString(rec.OwnerUserID), prior, rec.Labels[childstore.DarajaLaunchLabel], rec.Labels["rafiki/executor"],
		rec.Labels["rafiki/compaction-op"], rec.Labels["rafiki/compaction-head"], rec.Labels["rafiki/compaction-exact-capture"], rec.Labels[childstore.ClaudeKillOpLabel])
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("daraja launch intent fenced by missing, closed, foreign or newer child row")
	}
	return err
}

// CancelUnsentDarajaIntent releases an exact fresh reservation after a
// failed commit acknowledgement, before Admin.Launch could be invoked.
func (s *Store) CancelUnsentDarajaIntent(ctx context.Context, rec childstore.ChildRecord) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE conversations.child SET closed_at=now()
 WHERE child_id=$1 AND closed_at IS NULL AND status='spawning'
 AND coalesce(daemon_id,'')=$2 AND owner_user_id IS NOT DISTINCT FROM $3
 AND labels->>'rafiki/daraja-notice-launch'=$4 AND labels->>'rafiki/daraja-initial-intent'='true'`, rec.ChildID, rec.DaemonID, nullString(rec.OwnerUserID), rec.Labels[childstore.DarajaLaunchLabel])
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		return cancelTombstonedCompaction(ctx, tx, rec.ChildID)
	})
}

// QueueDarajaNotice commits the inbox row and string dedup label together.
// Boot observations use the uncertainty bit but skip old exited rows without
// work. The independent wrapper outcome bit cannot be masked by a disconnect.
func (s *Store) QueueDarajaNotice(ctx context.Context, id, daemon, launch, body string, kind inbox.LifecycleObservation) (bool, error) {
	mask := kind
	if kind == inbox.LifecycleBoot {
		mask = inbox.LifecycleUncertain
	}
	var queued bool
	err := s.pool.QueryRow(ctx, `WITH marked AS (
 UPDATE conversations.child c
 SET labels = c.labels || jsonb_build_object('rafiki/daraja-notice-mask',
   (coalesce(c.labels->>'rafiki/daraja-notice-mask','0')::int | $5::int)::text)
 FROM conversations.child parent
 WHERE c.child_id=$1 AND c.parent_id=parent.child_id AND c.child_id<>parent.child_id
 AND c.owner_user_id IS NOT DISTINCT FROM parent.owner_user_id AND parent.closed_at IS NULL
 AND ($5::int=8 OR (coalesce(nullif(c.labels->>'rafiki/daraja-notice-launch',''),c.labels->>'rafiki/daraja-pgid','')<>''
   AND c.labels->>'rafiki/daraja-exit-confirmed' IS DISTINCT FROM 'true'))
 AND (coalesce(c.labels->>'rafiki/daraja-notice-mask','0')::int & $5::int)=0
 AND ($6::int<>16 OR c.status<>'exited' OR c.labels->>'rafiki/daraja-launch-intent'='true'
   OR EXISTS (SELECT 1 FROM conversations.tasks t WHERE t.assignee=c.child_id AND t.status IN ('pending','in_progress','blocked')))
 AND (($6::int=2 AND c.closed_at IS NOT NULL) OR ($6::int<>2 AND c.closed_at IS NULL
     AND coalesce(c.daemon_id,'')=$2 AND coalesce(c.labels->>'rafiki/daraja-notice-launch','')=$3))
 RETURNING parent.child_id
 ), queued AS (INSERT INTO conversations.agent_inbox(id,child_id,mode,source,coalesce_key,body)
 SELECT uuidv7()::text,child_id,'prompt',$7,'daraja-state:' || $1 || ':' || $5::text || ':' || $3,$4 FROM marked RETURNING id)
 SELECT EXISTS (SELECT 1 FROM queued)`, id, daemon, launch, body, mask, kind, inbox.DarajaNoticeSource).Scan(&queued)
	if err != nil || queued || kind == inbox.LifecycleClosed {
		return queued, err
	}
	// A second snapshot distinguishes a dedup/recipient exclusion from an
	// observation fenced by an intent that won after the UPDATE began.
	var stale bool
	err = s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.child
  WHERE child_id=$1 AND closed_at IS NULL AND coalesce(daemon_id,'')=$2
  AND coalesce(labels->>'rafiki/daraja-notice-launch','')<>$3)`, id, daemon, launch).Scan(&stale)
	if err == nil && stale {
		return false, inbox.ErrStaleLifecycleObservation
	}
	return false, err
}

// QueueWorkerSilence uses the lifecycle queue's prompt-only delivery gates.
// Serialize against each worker's row, then take a fresh snapshot for dedup.
func (s *Store) QueueWorkerSilence(ctx context.Context, id, daemon, launch, noticeID, body string) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Lock in a separate statement so the dedup read has a fresh snapshot
	// even after waiting for another enqueuer's commit.
	if _, err := tx.Exec(ctx, `SELECT child_id FROM conversations.child WHERE child_id=$1 FOR UPDATE`, id); err != nil {
		return false, err
	}
	var queued, lag bool
	err = tx.QueryRow(ctx, `WITH eligible AS (
 SELECT p.child_id AS recipient, c.status
 FROM conversations.child c JOIN conversations.child p ON p.child_id=c.parent_id AND p.child_id<>c.child_id
 WHERE c.child_id=$1 AND coalesce(c.daemon_id,'')=$2 AND c.closed_at IS NULL AND p.closed_at IS NULL
 AND coalesce(c.labels->>'rafiki/daraja-notice-launch','')=$3 AND p.owner_user_id IS NOT DISTINCT FROM c.owner_user_id
 AND c.notify_policy='result'
 AND NOT EXISTS (SELECT 1 FROM conversations.agent_inbox i WHERE i.id=$6 OR
   (i.child_id=p.child_id AND i.source=$4 AND i.coalesce_key='worker-silence:' || c.child_id AND i.state IN ('pending','sent')))
 ), inserted AS (
 INSERT INTO conversations.agent_inbox(id,child_id,mode,source,coalesce_key,body)
 SELECT $6,recipient,'prompt',$4,'worker-silence:' || $1,$5 FROM eligible
 WHERE status IN ('running','streaming','tool_running')
 ON CONFLICT (id) DO NOTHING RETURNING id
 ) SELECT EXISTS (SELECT 1 FROM inserted),
 EXISTS (SELECT 1 FROM eligible WHERE status NOT IN ('running','streaming','tool_running'))`, id, daemon, launch, inbox.WorkerSilenceSource, body, noticeID).Scan(&queued, &lag)
	if err != nil {
		return false, err
	}
	if lag {
		return false, inbox.ErrWorkerSilenceStatusLag
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return queued, nil
}

// MarkClaudeCompactionKill binds operator intent to the owned child, current
// managed generation and observed operation phase, before any executor call.
func (s *Store) MarkClaudeCompactionKill(ctx context.Context, rec childstore.ChildRecord, opID string, phase compactops.Phase) error {
	var accepted string
	return s.pool.QueryRow(ctx, `WITH owned AS MATERIALIZED (
 SELECT child_id FROM conversations.child WHERE child_id=$1 AND coalesce(daemon_id,'')=$2
 AND closed_at IS NULL AND kind='claude' AND coalesce(owner_user_id::text,'')=$3
 AND labels->>'rafiki/executor'=$4 AND labels->>'rafiki/daraja-notice-launch'=$5
 AND coalesce(labels->>'rafiki/compaction-kill-op',$6)=$6 FOR UPDATE
 ), current_op AS MATERIALIZED (
 SELECT o.child_id FROM owned JOIN conversations.child_compaction o USING (child_id)
 WHERE o.id=$6 AND o.phase=$7 AND o.child_kind='claude' AND o.owner_user_id=$3 FOR SHARE OF o
 ) UPDATE conversations.child SET labels=labels || jsonb_build_object('rafiki/compaction-kill-op',$6::text),updated_at=now()
 WHERE child_id=(SELECT child_id FROM current_op) RETURNING child_id`, rec.ChildID, rec.DaemonID, rec.OwnerUserID, rec.Labels["rafiki/executor"], rec.Labels[childstore.DarajaLaunchLabel], opID, phase).Scan(&accepted)
}
