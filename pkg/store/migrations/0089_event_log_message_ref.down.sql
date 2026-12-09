DO $$
BEGIN
    LOCK TABLE conversations.event_log IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM conversations.event_log WHERE ref_node_id IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot downgrade event_log while message references exist';
    END IF;
    ALTER TABLE conversations.event_log
        DROP CONSTRAINT event_log_payload_or_ref,
        DROP COLUMN ref_conversation_id,
        DROP COLUMN ref_node_id,
        DROP COLUMN ref_ts_seconds,
        DROP COLUMN ref_ts_nanos,
        ALTER COLUMN payload SET NOT NULL;
END;
$$;
