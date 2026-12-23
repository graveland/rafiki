-- 0106_preset_claude_mcp_servers.up.sql
-- A claude preset may name the MCP servers its child connects, so drop the
-- claude arm's mcp_servers IS NULL requirement. The arm keeps refusing the
-- other fundi-only knobs, and the script arm (presets_script_check) still
-- refuses mcp_servers.
ALTER TABLE conversations.presets DROP CONSTRAINT presets_check;
ALTER TABLE conversations.presets ADD CONSTRAINT presets_check
    CHECK (kind <> 'claude' OR (thinking IS NULL AND tools IS NULL AND skills IS NULL
           AND context_files IS NULL AND system_prompt IS NULL));
