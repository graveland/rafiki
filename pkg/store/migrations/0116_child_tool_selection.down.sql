-- Drops the operator's edited tool, skill and MCP server selections.
ALTER TABLE conversations.child
  DROP COLUMN IF EXISTS tool_set,
  DROP COLUMN IF EXISTS skill_set,
  DROP COLUMN IF EXISTS mcp_server_set;
