-- Which of Claude Code's own MCP servers and built-in tools a claude child gets.
-- NULL means no choice was stored: the child keeps everything Claude Code loads.
-- An empty array means none.
ALTER TABLE conversations.child
  ADD COLUMN IF NOT EXISTS claude_mcp_servers text[] NULL,
  ADD COLUMN IF NOT EXISTS claude_tools text[] NULL;
ALTER TABLE conversations.presets
  ADD COLUMN IF NOT EXISTS claude_mcp_servers text[] NULL,
  ADD COLUMN IF NOT EXISTS claude_tools text[] NULL;
