// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"sync"
)

// stampConversationKeysSQL copies a child row's provider-key selection onto the
// conversations linked to it: its own conversation (child.conversation_id), a
// claude root thread (external_ref = child_id), and a claude subagent thread
// (external_ref starting with child_id + ":"). The '_' and '%' in the LIKE
// pattern are escaped because child ids contain '_'.
//
// The child_id:% arm skips a conversation that is another child's own
// conversation: a native Task subagent's branch conversation is stamped from
// its own native child row when it has one, and the parent's stamp must not
// overwrite it.
var stampConversationKeysSQL = `
WITH me AS (
    SELECT ch.child_id,
           ch.provider_keys,
           COALESCE(ch.conversation_id,
                    (SELECT v.id FROM conversations.conversation v
                      WHERE v.external_ref = ch.child_id
                      ORDER BY v.created_at LIMIT 1)) AS conv_id
      FROM conversations.child ch WHERE ch.child_id = $1
)
UPDATE conversations.conversation c
   SET provider_keys = me.provider_keys
  FROM me
 WHERE (c.id = me.conv_id
        OR c.external_ref = $1
        OR (c.external_ref LIKE replace(replace($1,'_','\_'),'%','\%') || ':%' ESCAPE '\'
            AND NOT EXISTS (SELECT 1 FROM conversations.child own
                             WHERE own.conversation_id = c.id
                               AND own.child_id <> $1)))`

// conversationKeyStampKey identifies one child's last stamped selection on a
// Controller. Keyed by the Controller pointer so two controllers in one process
// (tests) never share a memo.
type conversationKeyStampKey struct {
	c     *Controller
	child string
}

// conversationKeyStamps remembers the provider_keys value last stamped for a
// child. Unlike the parent memo, this records the VALUE rather than "done":
// the selection is allowed to change later, and a change must be stamped
// again.
var conversationKeyStamps sync.Map

// conversationKeysMemoValue renders a child's selection for comparison. NULL
// (nil) and an explicit empty map are distinct and must stay distinct.
func conversationKeysMemoValue(keys map[string]string) string {
	if keys == nil {
		return "null"
	}
	b, err := json.Marshal(keys)
	if err != nil {
		// A map[string]string always marshals; fall back to a value that never
		// matches so the stamp still runs.
		return "?"
	}
	return string(b)
}

// stampConversationKeys copies the child's current provider-key selection onto
// its conversations. It follows later changes: it remembers the last value
// stamped per child, so an unchanged selection costs no query at all and a
// changed one stamps again. A zero-row stamp (no linked conversation exists
// yet) is not memoized, so the next row write retries. The stamp never touches
// updated_at.
func (c *Controller) stampConversationKeys(ctx context.Context, childID string) error {
	if c.pool == nil || c.st == nil {
		return nil
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return nil
	}
	value := conversationKeysMemoValue(snap.ProviderKeys)
	key := conversationKeyStampKey{c: c, child: childID}
	if last, ok := conversationKeyStamps.Load(key); ok && last.(string) == value {
		return nil
	}
	tag, err := c.pool.Exec(ctx, stampConversationKeysSQL, childID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		conversationKeyStamps.Store(key, value)
	}
	return nil
}
