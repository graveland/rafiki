DROP TABLE conversations.task_blocker;
DROP INDEX conversations.tasks_scope_gist, conversations.tasks_name_key, conversations.tasks_handle_key;

-- A retained row cannot lose its parent without losing its old address.
-- Retain the FK and refuse that downgrade rather than silently reparent it.
-- NO ACTION permits deleting a whole provenance-less subtree in one statement.
ALTER TABLE conversations.tasks DROP CONSTRAINT tasks_parent_id_fkey,
    ADD CONSTRAINT tasks_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES conversations.tasks(id);
DELETE FROM conversations.tasks WHERE conversation_id IS NULL;
ALTER TABLE conversations.tasks
    DROP CONSTRAINT tasks_parent_id_fkey,
    ADD CONSTRAINT tasks_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES conversations.tasks(id) ON DELETE RESTRICT,
    DROP CONSTRAINT tasks_ordinal_unique,
    ADD CONSTRAINT tasks_ordinal_unique UNIQUE NULLS NOT DISTINCT (conversation_id, parent_id, ordinal),
    DROP CONSTRAINT tasks_conversation_id_fkey,
    ADD CONSTRAINT tasks_conversation_id_fkey FOREIGN KEY (conversation_id) REFERENCES conversations.conversation(id) ON DELETE CASCADE,
    ALTER COLUMN conversation_id SET NOT NULL,
    DROP COLUMN owner_user_id,
    DROP COLUMN scope,
    DROP COLUMN handle,
    DROP COLUMN name;
