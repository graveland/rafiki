-- NULL is also the upgrade state for a partially completed 0090 pass.
ALTER TABLE conversations.event_retention_cursor
 ADD COLUMN child_ceiling integer,
 ADD CONSTRAINT event_retention_child_ceiling CHECK (
    child_ceiling IS NULL OR (
        started_at IS NOT NULL AND last_ordinal >= 0 AND child_ceiling >= last_ordinal
        AND (last_child_id, child_ceiling) <= (end_child_id, end_ordinal)
    )
 );

-- Current replay anchors must not scan an arbitrarily long append tail.
CREATE INDEX event_log_retention_witness_idx ON conversations.event_log (child_id, ordinal)
 WHERE type IN ('turn_end', 'compaction_boundary');
CREATE INDEX event_log_retention_close_idx ON conversations.event_log (child_id, ordinal)
 WHERE type = 'child_closed';
