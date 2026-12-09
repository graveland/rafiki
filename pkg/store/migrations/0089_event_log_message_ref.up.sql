ALTER TABLE conversations.event_log
    ADD COLUMN ref_conversation_id UUID,
    ADD COLUMN ref_node_id UUID,
    ADD COLUMN ref_ts_seconds BIGINT,
    ADD COLUMN ref_ts_nanos INTEGER,
    ALTER COLUMN payload DROP NOT NULL,
    ADD CONSTRAINT event_log_payload_or_ref CHECK (
        (payload IS NOT NULL AND ref_node_id IS NULL AND ref_conversation_id IS NULL
         AND ref_ts_seconds IS NULL AND ref_ts_nanos IS NULL)
     OR (payload IS NULL AND ref_node_id IS NOT NULL AND ref_conversation_id IS NOT NULL
         AND ref_ts_seconds IS NOT NULL AND ref_ts_seconds BETWEEN -62135596800 AND 253402300799
         AND ref_ts_nanos IS NOT NULL AND ref_ts_nanos BETWEEN 0 AND 999999999
         AND type IN ('user_message', 'assistant_message')));
