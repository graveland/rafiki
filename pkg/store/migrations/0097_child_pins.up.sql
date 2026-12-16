-- A child owns its pending launch pins. Text is stored verbatim; memory pins
-- store only a reference. Tombstones are excluded from the ordered live set.
CREATE TABLE IF NOT EXISTS conversations.child_pin (
  id            text PRIMARY KEY,
  child_id      text NOT NULL,
  owner_user_id text NOT NULL DEFAULT '',
  source        text NOT NULL CHECK (source IN ('operator', 'agent')),
  kind          text NOT NULL CHECK (kind IN ('text', 'memory')),
  body          text NOT NULL DEFAULT '',
  path          text NOT NULL DEFAULT '',
  why           text NOT NULL DEFAULT '',
  created_at    timestamptz NOT NULL DEFAULT now(),
  deleted_at    timestamptz,
  CHECK ((kind = 'text' AND body <> '' AND path = '') OR (kind = 'memory' AND path <> '' AND body = ''))
);
CREATE INDEX IF NOT EXISTS child_pin_live ON conversations.child_pin (child_id, created_at, id) WHERE deleted_at IS NULL;
