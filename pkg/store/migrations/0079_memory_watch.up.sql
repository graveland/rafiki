-- A child's subscription to changes under an ltree prefix of its owner's
-- memory tree. child_id is a childID, not a FK, for the same reason as
-- conversations.tasks.assignee. Rows are tombstoned (closed_at) when the child
-- closes, never deleted.
CREATE TABLE conversations.memory_watch (
    id            uuid PRIMARY KEY DEFAULT uuidv7(),
    owner_user_id uuid NOT NULL REFERENCES conversations.users(id),
    child_id      text NOT NULL,
    prefix        ltree NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    closed_at     timestamptz NULL
);
CREATE UNIQUE INDEX memory_watch_open_key
    ON conversations.memory_watch (child_id, prefix) WHERE closed_at IS NULL;
CREATE INDEX memory_watch_open_prefix
    ON conversations.memory_watch USING gist (prefix) WHERE closed_at IS NULL;
