-- Reverse 0113_notice_kinds.
DELETE FROM conversations.push_outbox WHERE kind IN ('trouble', 'result');
DELETE FROM conversations.operator_notice WHERE kind <> 'notice';
DROP INDEX IF EXISTS conversations.operator_notice_open_idx;
ALTER TABLE conversations.operator_notice DROP COLUMN IF EXISTS closed_at;
ALTER TABLE conversations.operator_notice DROP COLUMN IF EXISTS kind;
