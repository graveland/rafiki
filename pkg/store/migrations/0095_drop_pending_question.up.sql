-- The stored pending question is gone: a question is a record in
-- conversations.question now (0094), not a per-child string, so a top-level
-- agent's question reaches the operator through that record and the display
-- state derives waiting_on=question from the open operator-turn questions.
--
-- Every older daemon reads AND writes this column on ordinary child
-- persistence (pkg/childstoredb's upsert and list), so every daemon must be
-- stopped before this runs.
ALTER TABLE conversations.child DROP COLUMN IF EXISTS pending_question;
