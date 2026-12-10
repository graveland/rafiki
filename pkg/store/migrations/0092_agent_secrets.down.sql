-- Reverse 0092_agent_secrets: drop what the up migration created, in reverse
-- order. The unique index belongs to secret_definition, so it goes before the
-- table it indexes.
ALTER TABLE conversations.presets DROP COLUMN IF EXISTS secrets;
ALTER TABLE conversations.child DROP COLUMN IF EXISTS secret_set;

DROP TABLE IF EXISTS conversations.secret_value;
DROP INDEX IF EXISTS conversations.secret_definition_owner_name_live;
DROP TABLE IF EXISTS conversations.secret_definition;
