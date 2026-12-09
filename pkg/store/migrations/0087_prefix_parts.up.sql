-- Large values of a stored request envelope, stored once per distinct value
-- and referenced from conversation_turn.prefix_content as {"$part": "<hex>"}.
-- hash addresses canonical pre-JSONB input (pkg/prefixpart). The stored JSONB
-- value can have a different numeric spelling and need not hash back to it.
CREATE TABLE IF NOT EXISTS conversations.prefix_part (
    hash       BYTEA       PRIMARY KEY,
    content    JSONB       NOT NULL,
    bytes      INTEGER     NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- sha256 (hex) of the envelope with known-volatile fields removed
-- (pkg/prefixpart.Key). The comparison key for envelope reuse and prefix
-- stats; prefix_hash is still written for continuity.
ALTER TABLE conversations.conversation_turn ADD COLUMN IF NOT EXISTS prefix_key TEXT;

-- Look up an earlier stored envelope for the same conversation and key.
CREATE INDEX IF NOT EXISTS conversation_turn_prefix_content_idx
    ON conversations.conversation_turn (conversation_id, prefix_key, created_at DESC, id DESC)
    WHERE prefix_content IS NOT NULL;
