-- What agents tell the operator without asking anything (notify_operator,
-- pkg/pushdb). A notice is kept for a week: long enough for a phone or a Mac
-- that was off, and the agent's conversation has the text after that.
CREATE TABLE IF NOT EXISTS conversations.operator_notice (
  id          text COLLATE "C" PRIMARY KEY,   -- n_<ulid>, so it sorts by time
  owner       text NOT NULL CHECK (owner <> ''),
  agent_id    text NOT NULL,
  agent_name  text NOT NULL,
  title       text NOT NULL,
  body        text NOT NULL DEFAULT '',
  created_at  timestamptz NOT NULL DEFAULT now(),
  seen_at     timestamptz                     -- shown to the operator at a computer
);
CREATE INDEX IF NOT EXISTS operator_notice_owner_idx ON conversations.operator_notice (owner, id);
CREATE INDEX IF NOT EXISTS operator_notice_agent_idx ON conversations.operator_notice (agent_id, created_at);
