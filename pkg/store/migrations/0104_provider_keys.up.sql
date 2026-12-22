-- 0104_provider_keys.up.sql
-- One API key per rafiki user, provider and name. Values are AES-256-GCM
-- ciphertext (pkg/secretbox) under RAFIKI_SECRETS_KEY, bound by associated data to
-- owner|provider-key|provider|name. Kept apart from secret_definition because an
-- agent can use a secret through bash and must never reach a provider key.
CREATE TABLE IF NOT EXISTS conversations.provider_key (
    owner_user_id UUID        NOT NULL REFERENCES conversations.users(id),
    provider      TEXT        NOT NULL,
    name          TEXT        NOT NULL CHECK (name <> 'central'),
    is_default    BOOLEAN     NOT NULL DEFAULT false,
    key_id        TEXT        NOT NULL,
    sealed        BYTEA       NOT NULL,
    hint          TEXT        NOT NULL DEFAULT '',
    version       BIGINT      NOT NULL DEFAULT 1,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (owner_user_id, provider, name)
);
CREATE UNIQUE INDEX IF NOT EXISTS provider_key_default
    ON conversations.provider_key (owner_user_id, provider) WHERE is_default;

-- NULL = the row predates user keys and uses the daemon's key everywhere.
ALTER TABLE conversations.child ADD COLUMN IF NOT EXISTS provider_keys JSONB;
-- NULL = the preset does not choose keys.
ALTER TABLE conversations.presets ADD COLUMN IF NOT EXISTS provider_keys JSONB;
-- The selection the conversation ran under. Background work on it runs after its
-- child is gone, and a client-driven session has no child row at all.
ALTER TABLE conversations.conversation ADD COLUMN IF NOT EXISTS provider_keys JSONB;

-- Which key a parked batch call is submitted, polled and recovered with. NULL
-- owner = the daemon's key.
ALTER TABLE conversations.batch_call ADD COLUMN IF NOT EXISTS key_owner UUID;
ALTER TABLE conversations.batch_call ADD COLUMN IF NOT EXISTS key_name TEXT NOT NULL DEFAULT 'central';

ALTER TABLE conversations.users ADD COLUMN IF NOT EXISTS background_llm BOOLEAN NOT NULL DEFAULT true;

-- A key background work could not use. Pending work needing it is skipped until
-- blocked_until, so one owner's dead key cannot hold up the queue.
CREATE TABLE IF NOT EXISTS conversations.provider_key_block (
    owner_user_id UUID        NOT NULL REFERENCES conversations.users(id),
    provider      TEXT        NOT NULL,
    name          TEXT        NOT NULL,
    reason        TEXT        NOT NULL,
    blocked_until TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (owner_user_id, provider, name)
);
