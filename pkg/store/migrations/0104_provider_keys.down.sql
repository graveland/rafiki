-- 0104_provider_keys.down.sql
DROP TABLE IF EXISTS conversations.provider_key_block;
DROP TABLE IF EXISTS conversations.provider_key;
ALTER TABLE conversations.child DROP COLUMN IF EXISTS provider_keys;
ALTER TABLE conversations.presets DROP COLUMN IF EXISTS provider_keys;
ALTER TABLE conversations.conversation DROP COLUMN IF EXISTS provider_keys;
ALTER TABLE conversations.batch_call DROP COLUMN IF EXISTS key_owner;
ALTER TABLE conversations.batch_call DROP COLUMN IF EXISTS key_name;
ALTER TABLE conversations.users DROP COLUMN IF EXISTS background_llm;
