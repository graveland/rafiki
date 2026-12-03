// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"go.graveland.dev/rafiki/pkg/inbox"
)

// QueueDarajaNotice commits the inbox row and its dedup marker together. The
// marker belongs to this launch, not the inbox retention window, and is not
// evidence of process death. Parent and owner come from durable lineage.
// An empty launch key on historical rows is a single legacy generation.
func (s *Store) QueueDarajaNotice(ctx context.Context, id, daemon, launch, body string, closed bool) (bool, error) {
	mask := 1
	if closed {
		mask = 2
	}
	tag, err := s.pool.Exec(ctx, `WITH marked AS (
 UPDATE conversations.child c
 SET labels = c.labels || jsonb_build_object('rafiki/daraja-notice-mask', coalesce((c.labels->>'rafiki/daraja-notice-mask')::int,0) | $5::int)
 FROM conversations.child parent
 WHERE c.child_id=$1 AND c.parent_id=parent.child_id AND c.child_id<>parent.child_id
 AND c.owner_user_id IS NOT DISTINCT FROM parent.owner_user_id AND parent.closed_at IS NULL
 AND coalesce(c.labels->>'rafiki/daraja-pgid','')<>''
 AND c.labels->>'rafiki/daraja-exit-confirmed' IS DISTINCT FROM 'true'
 AND (coalesce(c.labels->>'rafiki/daraja-notice-mask','0')::int & $5::int)=0
 AND ( ($6::bool AND c.closed_at IS NOT NULL)
    OR (NOT $6::bool AND c.closed_at IS NULL AND coalesce(c.daemon_id,'')=$2
        AND coalesce(c.labels->>'rafiki/daraja-notice-launch','')=$3))
 RETURNING parent.child_id
 ) INSERT INTO conversations.agent_inbox(id,child_id,mode,source,coalesce_key,body)
 SELECT uuidv7()::text,child_id,'prompt',$7,'daraja-state:' || $1 || ':' || $5::text,$4 FROM marked`, id, daemon, launch, body, mask, closed, inbox.DarajaNoticeSource)
	return tag.RowsAffected() != 0, err
}
