-- The embedding backfill takes the newest windows first with a LIMIT; this
-- lets it walk windows in that order and stop, instead of sorting them all.
CREATE INDEX IF NOT EXISTS conversation_window_created_at_idx
    ON conversations.conversation_window (created_at);
