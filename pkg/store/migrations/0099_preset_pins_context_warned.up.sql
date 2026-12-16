-- Presets carry unresolved pin specs. The child warning flag deduplicates
-- context notices across daemon restarts and resets at a conversation boundary.
ALTER TABLE conversations.presets ADD COLUMN IF NOT EXISTS pins jsonb;
ALTER TABLE conversations.child ADD COLUMN IF NOT EXISTS context_warned boolean NOT NULL DEFAULT false;
