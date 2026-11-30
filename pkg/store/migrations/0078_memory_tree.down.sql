DROP INDEX IF EXISTS conversations.memory_meta_gin;
DROP TRIGGER IF EXISTS memory_body_cap ON conversations.memory;
DROP FUNCTION IF EXISTS conversations.check_memory_body_cap();
ALTER TABLE conversations.memory
    DROP COLUMN IF EXISTS updated_by_conversation_id,
    DROP COLUMN IF EXISTS updated_by_child_id,
    DROP COLUMN IF EXISTS read_at,
    DROP COLUMN IF EXISTS valid_until,
    DROP COLUMN IF EXISTS verified_at,
    DROP COLUMN IF EXISTS version;
