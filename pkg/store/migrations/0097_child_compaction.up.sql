-- A compaction is a durable phase machine. At most one operation may hold
-- a child; an owning daemon can recover its unfinished and failed operations.
CREATE TABLE IF NOT EXISTS conversations.child_compaction (
  id               text PRIMARY KEY,
  child_id         text NOT NULL,
  owner_user_id    text NOT NULL DEFAULT '',
  daemon_id        text NOT NULL DEFAULT '',
  child_kind       text NOT NULL CHECK (child_kind IN ('fundi', 'claude')),
  phase            text NOT NULL CHECK (phase IN ('admitted', 'draining', 'relaunching', 'delivering', 'done', 'cancelled', 'failed')),
  handover         text NOT NULL CHECK (handover <> ''),
  handover_source  text NOT NULL CHECK (handover_source IN ('text', 'file', 'memory')),
  handover_ref     text NOT NULL DEFAULT '',
  pins_digest      text NOT NULL DEFAULT '',
  head_node_id     text NOT NULL DEFAULT '',
  boundary_node_id text NOT NULL DEFAULT '',
  new_session_id   text NOT NULL DEFAULT '',
  error            text NOT NULL DEFAULT '',
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS child_compaction_one_unfinished ON conversations.child_compaction (child_id)
  WHERE phase IN ('admitted', 'draining', 'relaunching', 'delivering');
CREATE INDEX IF NOT EXISTS child_compaction_by_daemon ON conversations.child_compaction (daemon_id, phase)
  WHERE phase IN ('admitted', 'draining', 'relaunching', 'delivering', 'failed');
