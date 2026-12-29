-- Drops the two claude tool-selection lists from the child row and the preset row.
ALTER TABLE conversations.child
  DROP COLUMN IF EXISTS claude_mcp_servers,
  DROP COLUMN IF EXISTS claude_tools;
ALTER TABLE conversations.presets
  DROP COLUMN IF EXISTS claude_mcp_servers,
  DROP COLUMN IF EXISTS claude_tools;
