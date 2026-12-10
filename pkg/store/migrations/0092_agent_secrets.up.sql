-- Named secrets for agents. A definition is a per-owner record with no value:
-- a name, a description, a source, and a field-to-env mapping. Only the
-- rafiki source stores values here, sealed by pkg/secretsdb with
-- RAFIKI_SECRETS_KEY; a vault definition is a pointer and stores nothing.
--
-- (owner, name) is unique among LIVE rows, so a deleted name can be
-- re-created; a tombstoned row is kept while a Vault lease or resolution may
-- still reference its id.
CREATE TABLE IF NOT EXISTS conversations.secret_definition (
  id          uuid PRIMARY KEY,
  owner       text NOT NULL,
  name        text NOT NULL,
  version     bigint NOT NULL DEFAULT 1,
  description text NOT NULL DEFAULT '',
  source      text NOT NULL CHECK (source IN ('rafiki','vault')),
  path        text NOT NULL DEFAULT '',
  kv_version  bigint NOT NULL DEFAULT 0,
  all_fields  boolean NOT NULL DEFAULT false,
  fields      jsonb NOT NULL DEFAULT '[]',
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  deleted_at  timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS secret_definition_owner_name_live
  ON conversations.secret_definition (owner, name) WHERE deleted_at IS NULL;

-- One sealed blob per field, bound by associated data to
-- owner|secret|definition_id|field. key_id records which key sealed it, so a
-- rotation reads as "sealed under another key" rather than corruption.
CREATE TABLE IF NOT EXISTS conversations.secret_value (
  definition_id uuid NOT NULL REFERENCES conversations.secret_definition(id),
  field         text NOT NULL,
  key_id        text NOT NULL,
  sealed        bytea NOT NULL,
  updated_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (definition_id, field)
);

-- NULL = no set was stored on this row (it predates secrets), read as the
-- empty set (none). A non-NULL list is the child's own set of patterns.
ALTER TABLE conversations.child ADD COLUMN IF NOT EXISTS secret_set text[];

-- TRI-STATE like the other preset allowlists: NULL = the preset does not set
-- it (the spawner's value stands), '{}' = none, a list = that set.
ALTER TABLE conversations.presets ADD COLUMN IF NOT EXISTS secrets text[];
