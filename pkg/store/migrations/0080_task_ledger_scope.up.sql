ALTER TABLE conversations.tasks
    ADD COLUMN owner_user_id uuid REFERENCES conversations.users(id),
    ADD COLUMN scope ltree,
    ADD COLUMN handle ltree,
    ADD COLUMN name text;

-- Match literal thread prefixes; underscores in child IDs are not wildcards.
-- Native thread rows (parent:thread) cannot own a ledger. Exclude them
-- before ranking exact matches so their branch resolves to the parent.
WITH m AS (
    SELECT DISTINCT ON (t.id) t.id, ch.child_id,
           coalesce(ch.owner_user_id, c.owner_user_id) AS owner
      FROM conversations.tasks t
      JOIN conversations.conversation c ON c.id = t.conversation_id
      JOIN conversations.child ch
        ON strpos(ch.child_id, ':') = 0
        AND (ch.conversation_id = c.id OR ch.session_id = c.id::text
        OR c.external_ref = ch.child_id OR starts_with(c.external_ref, ch.child_id || ':'))
     ORDER BY t.id,
              (ch.conversation_id = c.id OR ch.session_id = c.id::text OR c.external_ref = ch.child_id) DESC NULLS LAST,
              ch.child_id
)
UPDATE conversations.tasks t
   SET owner_user_id = m.owner, scope = ('child.' || m.child_id)::ltree
  FROM m WHERE m.id = t.id;

UPDATE conversations.tasks t
   SET owner_user_id = c.owner_user_id, scope = ('unmapped.' || t.conversation_id::text)::ltree
  FROM conversations.conversation c
 WHERE c.id = t.conversation_id AND t.scope IS NULL;

DO $$
DECLARE n bigint;
BEGIN
    SELECT count(*) INTO n FROM conversations.tasks WHERE scope <@ 'unmapped';
    IF n > 0 THEN
        RAISE NOTICE '0080: % task rows had no child and were kept under unmapped.<conversation_id>', n;
    END IF;
END $$;

WITH RECURSIVE h AS (
    SELECT id, ordinal::text::ltree AS handle FROM conversations.tasks WHERE parent_id IS NULL
    UNION ALL
    SELECT t.id, h.handle || t.ordinal::text FROM conversations.tasks t JOIN h ON t.parent_id = h.id
)
UPDATE conversations.tasks t SET handle = h.handle FROM h WHERE t.id = h.id;

ALTER TABLE conversations.tasks
    ALTER COLUMN scope SET NOT NULL,
    ALTER COLUMN handle SET NOT NULL,
    ALTER COLUMN conversation_id DROP NOT NULL,
    DROP CONSTRAINT tasks_conversation_id_fkey,
    ADD CONSTRAINT tasks_conversation_id_fkey
        FOREIGN KEY (conversation_id) REFERENCES conversations.conversation(id) ON DELETE SET NULL,
    DROP CONSTRAINT tasks_ordinal_unique,
    ADD CONSTRAINT tasks_ordinal_unique UNIQUE NULLS NOT DISTINCT (owner_user_id, scope, parent_id, ordinal);

CREATE UNIQUE INDEX tasks_handle_key ON conversations.tasks (owner_user_id, scope, handle) NULLS NOT DISTINCT;
CREATE UNIQUE INDEX tasks_name_key ON conversations.tasks (owner_user_id, scope, name) NULLS NOT DISTINCT WHERE name IS NOT NULL;
CREATE INDEX tasks_scope_gist ON conversations.tasks USING gist (scope);

CREATE TABLE conversations.task_blocker (
    task_id uuid NOT NULL REFERENCES conversations.tasks(id) ON DELETE CASCADE,
    blocker_id uuid NOT NULL REFERENCES conversations.tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, blocker_id),
    CHECK (task_id <> blocker_id)
);
CREATE INDEX task_blocker_blocker ON conversations.task_blocker (blocker_id);
