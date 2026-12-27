-- context_warned_tokens is the prompt size the last context warning named.
-- Read it only while context_warned is true: a reset need not clear it.
ALTER TABLE conversations.child ADD COLUMN IF NOT EXISTS context_warned_tokens bigint NOT NULL DEFAULT 0;
