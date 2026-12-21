-- 0103_child_context_warning.down.sql
ALTER TABLE conversations.child DROP CONSTRAINT IF EXISTS child_context_warning_range;
ALTER TABLE conversations.child DROP COLUMN IF EXISTS context_warning;
