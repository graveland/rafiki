ALTER TABLE conversations.conversation_turn DROP COLUMN IF EXISTS prefix_key;
DROP TABLE IF EXISTS conversations.prefix_part;
