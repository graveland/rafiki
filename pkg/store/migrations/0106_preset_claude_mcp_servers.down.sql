-- 0106_preset_claude_mcp_servers.down.sql
-- Restore 0040's exact presets_check, including the claude arm's
-- mcp_servers IS NULL requirement.
ALTER TABLE conversations.presets DROP CONSTRAINT presets_check;
ALTER TABLE conversations.presets ADD CONSTRAINT presets_check
    CHECK (kind <> 'claude' OR (thinking IS NULL AND tools IS NULL AND skills IS NULL
           AND mcp_servers IS NULL AND context_files IS NULL AND system_prompt IS NULL));
