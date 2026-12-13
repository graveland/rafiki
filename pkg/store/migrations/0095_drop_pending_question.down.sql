-- Reverse 0095_drop_pending_question. The column comes back EMPTY: the
-- content it held was a per-turn operator note, and nothing reconstructs it.
-- It is nullable text so a row that predates the migration reads as NULL, the
-- same NULL ⇄ "" contract the daemon used.
ALTER TABLE conversations.child ADD COLUMN IF NOT EXISTS pending_question text;
