// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/childstore"
)

// forkSourceSQL reads the durable child row whether or not it is closed: a
// closed child is exactly the case a fork or a tag still needs, because its
// conversation history outlives its process.
//
// The conversation id falls back to the child's root thread, because a claude
// child leaves child.conversation_id NULL and links by external_ref. The bare
// child id is the root thread; a "<child>:<thread>" ref does not match this
// equality and is deliberately not picked.
//
// Parent and root come from their generated columns (migration 0076), not from
// a labels decode: the columns are what the lineage walk and the sibling-name
// index use, so this cannot disagree with them.
const forkSourceSQL = `
SELECT c.child_id,
       COALESCE(c.owner_user_id::text, ''),
       c.kind,
       COALESCE(c.conversation_id::text,
                (SELECT v.id::text
                   FROM conversations.conversation v
                  WHERE v.external_ref = c.child_id
                  ORDER BY v.created_at
                  LIMIT 1), ''),
       COALESCE(c.parent_id, ''),
       COALESCE(c.root_id, ''),
       c.closed_at IS NOT NULL,
       COALESCE(c.config->>'appendSystemPrompt', ''),
       c.tool_set,
       c.mcp_server_set,
       c.skill_set,
       c.config->'mcpChain',
       COALESCE(c.config->>'mcpConfig', ''),
       c.config->'mcpServers',
       COALESCE((c.config->>'noMcp')::boolean, false),
       c.config->'extraArgs'
  FROM conversations.child c
 WHERE c.child_id = $1`

// ForkSource returns what forking or tagging a child needs to know about it.
// ok is false for an unknown child.
func (s *Store) ForkSource(ctx context.Context, childID string) (childstore.ForkSource, bool, error) {
	var src childstore.ForkSource
	var chainJSON, serversJSON, extraJSON []byte
	err := s.pool.QueryRow(ctx, forkSourceSQL, childID).Scan(
		&src.ChildID, &src.OwnerUserID, &src.Kind, &src.ConversationID,
		&src.ParentID, &src.RootID, &src.Closed, &src.AppendSystemPrompt,
		&src.ToolSet, &src.MCPServerSet, &src.SkillSet, &chainJSON,
		&src.MCPConfig, &serversJSON, &src.NoMCP, &extraJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return childstore.ForkSource{}, false, nil
	}
	if err != nil {
		return childstore.ForkSource{}, false, fmt.Errorf("childstoredb: fork source %s: %w", childID, err)
	}
	// A legacy row stores no chain; a value that no longer decodes copies
	// nothing rather than refusing the fork (nothing about MCP refuses a spawn).
	if len(chainJSON) > 0 {
		if err := json.Unmarshal(chainJSON, &src.MCPChain); err != nil {
			src.MCPChain = nil
		}
	}
	src.MCPServers = decodeStringArray(serversJSON)
	src.ExtraArgs = decodeStringArray(extraJSON)
	return src, true, nil
}

// decodeStringArray decodes a JSON string array from a row's config column;
// absent (nil) and undecodable values answer nil.
func decodeStringArray(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	var out []string
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}
