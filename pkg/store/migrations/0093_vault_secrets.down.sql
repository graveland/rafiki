-- Reverse 0093_vault_secrets. Dropping each table drops its indexes and the
-- partial unique index with it.
DROP TABLE IF EXISTS conversations.vault_resolution;
DROP TABLE IF EXISTS conversations.vault_token;
