-- What an operator chose after the spawn for a child's tools, skills and MCP
-- servers. NULL means never edited, and the spawn's own choice in config
-- applies; an empty array means none; {all} means everything.
ALTER TABLE conversations.child
  ADD COLUMN IF NOT EXISTS tool_set text[] NULL,
  ADD COLUMN IF NOT EXISTS skill_set text[] NULL,
  ADD COLUMN IF NOT EXISTS mcp_server_set text[] NULL;
