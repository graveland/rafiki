-- The daemon tells the operator things too: trouble of a top-level agent, and the
-- result it recorded. They are notices of another kind, so that apps and phones
-- get them the same way.
ALTER TABLE conversations.operator_notice ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'notice';
-- Set when it no longer holds: the trouble is over, or a newer result replaced it.
ALTER TABLE conversations.operator_notice ADD COLUMN IF NOT EXISTS closed_at timestamptz;
CREATE INDEX IF NOT EXISTS operator_notice_open_idx ON conversations.operator_notice (agent_id, kind)
  WHERE closed_at IS NULL AND kind <> 'notice';
