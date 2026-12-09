-- Replace the content-only index if it exists. Keep an already narrow index
-- in place so applying this SQL again does not rebuild it.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_index
         WHERE indexrelid = to_regclass('conversations.conversation_turn_prefix_content_idx')
           AND pg_get_expr(indpred, indrelid) = '(prefix_content IS NOT NULL)'
    ) THEN
        DROP INDEX conversations.conversation_turn_prefix_content_idx;
    END IF;
END;
$$;

-- Look up stored envelopes for a known key. Keyless rows are not candidates.
CREATE INDEX IF NOT EXISTS conversation_turn_prefix_content_idx
    ON conversations.conversation_turn (conversation_id, prefix_key, created_at DESC, id DESC)
    WHERE prefix_content IS NOT NULL AND prefix_key IS NOT NULL;
