-- tool_times records when each tool call the row's tool_result blocks answer
-- ran (pkg/conv ToolTime). Shape:
--   {"<tool_use_id>": {"started_at": "<RFC3339Nano UTC>", "ended_at": "<RFC3339Nano UTC>"}}
-- A member that is not known is left out, a call with neither has no entry, and
-- a message with no entries stores NULL. It is set on the row holding the
-- tool_result blocks and is outside the path hash, exactly like origin:
-- identity does not change.
ALTER TABLE conversations.conversation_message ADD COLUMN tool_times JSONB;

COMMENT ON COLUMN conversations.conversation_message.tool_times IS 'Tool-call timings for the tool_result blocks this row answers, keyed by tool_use_id: {"<id>": {"started_at": RFC3339Nano UTC, "ended_at": RFC3339Nano UTC}}. Either member is absent when unknown. NULL when the row has no timed call. Outside the path hash.';
