// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
)

// stampConversationKeysSQL copies a child row's provider-key selection onto the
// conversations linked to it: its own conversation (child.conversation_id), a
// claude root thread (external_ref = child_id), and a claude subagent thread
// (external_ref starting with child_id + ":"). The prefix is a byte-order range
// (';' follows ':'), which conversation_external_ref_c_idx serves; a LIKE built
// from a parameter cannot use an index.
//
// The child_id: arm skips a conversation that is another child's own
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
        OR ((c.external_ref COLLATE "C" >= $1 || ':' AND c.external_ref COLLATE "C" < $1 || ';')
            AND NOT EXISTS (SELECT 1 FROM conversations.child own
                             WHERE own.conversation_id = c.id
                               AND own.child_id <> $1)))
   RETURNING c.provider_keys::text`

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

// conversationKeysMemoJSON canonicalizes the provider_keys JSON the stamp
// returned from the database, so a failed settings persist cannot memoize a
// value the DB does not hold: the memo records what the UPDATE actually wrote.
func conversationKeysMemoJSON(raw *string) string {
	if raw == nil {
		return "null"
	}
	var keys map[string]string
	if err := json.Unmarshal([]byte(*raw), &keys); err != nil {
		return "?"
	}
	return conversationKeysMemoValue(keys)
}

// stampConversationKeys copies the child's current provider-key selection onto
// its conversations. It follows later changes: it remembers on the Controller
// the last value the database stamped per child, so an unchanged selection
// costs no query and a changed one stamps again. A zero-row stamp (no linked
// conversation exists yet) is not memoized, so the next row write retries. The
// memo is dropped when the child closes. The stamp never touches updated_at.
func (c *Controller) stampConversationKeys(ctx context.Context, childID string) error {
	if c.pool == nil || c.st == nil {
		return nil
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return nil
	}
	want := conversationKeysMemoValue(snap.ProviderKeys)
	if last, ok := c.conversationKeyStamps.Load(childID); ok && last.(string) == want {
		return nil
	}
	rows, err := c.pool.Query(ctx, stampConversationKeysSQL, childID)
	if err != nil {
		return err
	}
	defer rows.Close()
	stamped := ""
	updated := false
	for rows.Next() {
		var raw *string
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		if !updated {
			stamped = conversationKeysMemoJSON(raw)
			updated = true
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if updated {
		c.conversationKeyStamps.Store(childID, stamped)
	}
	return nil
}

// forgetConversationKeyStamp drops a closed child's memo entry.
func (c *Controller) forgetConversationKeyStamp(childID string) {
	c.conversationKeyStamps.Delete(childID)
}
