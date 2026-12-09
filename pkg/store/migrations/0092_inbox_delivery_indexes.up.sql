-- NULL for pre-upgrade rows. Read those as singletons, without rewriting or
-- re-encoding any already accepted payloads during migration.
ALTER TABLE conversations.agent_inbox ADD COLUMN peer_payload_bytes integer;

-- Source-aware reads and sender-key seeks avoid scanning held peer payloads.
CREATE INDEX agent_inbox_pending_ordinary ON conversations.agent_inbox (child_id, accepted_at, id)
WHERE state = 'pending' AND source <> '!agent-message';
CREATE INDEX agent_inbox_pending_source ON conversations.agent_inbox (child_id, source, accepted_at, id)
WHERE state = 'pending';
CREATE INDEX agent_inbox_pending_peer_sender ON conversations.agent_inbox (child_id, coalesce_key, accepted_at, id)
WHERE state = 'pending' AND source = '!agent-message';
