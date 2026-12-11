-- Vault state for the Vault secret source. A child's Vault token is sealed
-- (pkg/secretbox, RAFIKI_SECRETS_KEY) and bound by associated data to its
-- owner and child id; a resolution is the sealed env->value set a call
-- produced, so the scrubber can hide it for the rest of the lease.
--
-- A resolution row is static (child_id NULL, one live row per owner +
-- definition + digest) or dynamic (child_id set, per child and definition
-- version). Ending a row nulls sealed: a revoke or expiry crypto-shreds the
-- values rather than leaving them to be read later.
CREATE TABLE IF NOT EXISTS conversations.vault_token (
  child_id    text PRIMARY KEY,
  owner       text NOT NULL,
  accessor    text NOT NULL,
  key_id      text NOT NULL,
  sealed      bytea NOT NULL,
  expires_at  timestamptz NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  revoked_at  timestamptz
);

CREATE TABLE IF NOT EXISTS conversations.vault_resolution (
  id               uuid PRIMARY KEY,
  owner            text NOT NULL,
  child_id         text,            -- NULL for a static (owner-scoped) row
  definition_id    uuid NOT NULL,
  version          bigint NOT NULL,
  lease_id         text NOT NULL DEFAULT '',
  lease_expires_at timestamptz,
  digest           text NOT NULL,   -- sha256 hex of the canonical env->value JSON
  scrub_fields     text[] NOT NULL DEFAULT '{}', -- env names whose values must be scrubbed
  key_id           text NOT NULL DEFAULT '',
  sealed           bytea,           -- NULL once ended (crypto-shred)
  last_resolved_at timestamptz NOT NULL DEFAULT now(),
  ended_at         timestamptz
);

CREATE UNIQUE INDEX IF NOT EXISTS vault_resolution_static_live
  ON conversations.vault_resolution (owner, definition_id, digest)
  WHERE child_id IS NULL AND ended_at IS NULL;

CREATE INDEX IF NOT EXISTS vault_resolution_owner_live
  ON conversations.vault_resolution (owner) WHERE ended_at IS NULL;

CREATE INDEX IF NOT EXISTS vault_resolution_child_live
  ON conversations.vault_resolution (child_id) WHERE ended_at IS NULL AND child_id IS NOT NULL;
