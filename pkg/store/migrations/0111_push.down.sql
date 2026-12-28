-- Reverse 0111_push. Phones register again after the tables come back, because
-- the server key goes with them.
DROP TABLE IF EXISTS conversations.push_activity;
DROP TABLE IF EXISTS conversations.push_shown;
DROP TABLE IF EXISTS conversations.push_outbox;
DROP VIEW IF EXISTS conversations.push_device_live;
DROP TABLE IF EXISTS conversations.push_device;
DROP TABLE IF EXISTS conversations.push_server_key;
