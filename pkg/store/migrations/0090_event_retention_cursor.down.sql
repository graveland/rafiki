-- Discards the sweep checkpoint only. It does not restore pruned events.
DROP TABLE conversations.event_retention_cursor;
