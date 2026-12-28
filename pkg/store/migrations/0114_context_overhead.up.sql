-- One row per distinct request overhead a conversation has had. It holds names
-- and sizes only, never schema or prompt text.
CREATE TABLE IF NOT EXISTS conversations.context_overhead (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  conversation_id uuid NOT NULL REFERENCES conversations.conversation(id) ON DELETE CASCADE,
  child_id        text NOT NULL,
  measure_key     text NOT NULL,
  signature       text NOT NULL DEFAULT '',
  loading         boolean NOT NULL,
  overhead_tokens bigint NOT NULL,
  groups          jsonb NOT NULL,
  warning         text NOT NULL DEFAULT '',
  measured_at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (conversation_id, measure_key)
);
CREATE INDEX IF NOT EXISTS context_overhead_signature_idx
  ON conversations.context_overhead (signature, id DESC) WHERE signature <> '';
CREATE INDEX IF NOT EXISTS context_overhead_child_idx
  ON conversations.context_overhead (child_id, id DESC);
