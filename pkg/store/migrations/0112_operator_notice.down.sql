-- Reverse 0112_operator_notice.
DELETE FROM conversations.push_outbox WHERE kind = 'notice';
DROP TABLE IF EXISTS conversations.operator_notice;
