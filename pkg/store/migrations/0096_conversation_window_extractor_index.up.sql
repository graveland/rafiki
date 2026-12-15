-- The recall indexer's stale-extractor cleanup looks for windows written by an
-- older extractor on every full pass. Without an index on extractor_version
-- that lookup reads the whole of conversation_window (text and embeddings
-- included) once a minute even when nothing is stale; with it, "nothing
-- stale" is a single index probe.
CREATE INDEX IF NOT EXISTS conversation_window_extractor_version
    ON conversations.conversation_window (extractor_version, conversation_id);
