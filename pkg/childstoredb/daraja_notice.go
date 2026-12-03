// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"errors"
	"strings"

	"go.graveland.dev/rafiki/pkg/childstore"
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
   labels=(labels - 'rafiki/daraja-notice-mask' - 'rafiki/daraja-exit-confirmed') ||
      jsonb_build_object('rafiki/daraja-notice-launch',$5::text,'rafiki/daraja-launch-intent','true','rafiki/executor',$6::text),
   updated_at=now()
   WHERE child_id=$1 AND closed_at IS NULL AND coalesce(daemon_id,'')=$2
     AND owner_user_id IS NOT DISTINCT FROM $3 AND coalesce(labels->>'rafiki/daraja-notice-launch','')=$4`,
		rec.ChildID, rec.DaemonID, nullString(rec.OwnerUserID), prior, rec.Labels[childstore.DarajaLaunchLabel], rec.Labels["rafiki/executor"])
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("daraja launch intent fenced by missing, closed, foreign or newer child row")
	}
	return err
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
