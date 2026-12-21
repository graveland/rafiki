-- 0103_child_context_warning.up.sql
ALTER TABLE conversations.child ADD COLUMN IF NOT EXISTS context_warning double precision;
ALTER TABLE conversations.child ADD CONSTRAINT child_context_warning_range
    CHECK (context_warning IS NULL OR (context_warning >= 0.3 AND context_warning <= 0.9));
COMMENT ON COLUMN conversations.child.context_warning IS
    'Operator-set warning level as a fraction of the model window; NULL is the adaptive default. Written only by the settings writer.';
