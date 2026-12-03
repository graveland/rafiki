LOCK TABLE conversations.memory IN ACCESS EXCLUSIVE MODE;
LOCK TABLE conversations.memory_rename_member IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM conversations.memory WHERE nlevel(path) < 2) OR EXISTS (
        SELECT 1 FROM conversations.memory_rename_member
        WHERE member_kind = 'memory' AND (nlevel(old_path) < 2 OR nlevel(new_path) < 2)
    ) THEN
        RAISE EXCEPTION 'migration 0086 down refused: split key has an empty parent';
    END IF;
    IF EXISTS (
        SELECT 1 FROM conversations.memory WHERE deleted_at IS NULL
        GROUP BY owner_user_id, subpath(path, 0, nlevel(path) - 1), subpath(path, -1)::text
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'migration 0086 down refused: live split keys collide';
    END IF;
END $$;

DROP INDEX conversations.memory_live_key;
DROP INDEX conversations.memory_render_instruction_live;
DROP INDEX conversations.memory_render_instruction_prospective;
DROP INDEX conversations.memory_render_instruction_pending;
DROP INDEX conversations.memory_render_background;
DROP INDEX conversations.memory_render_directory;
DROP INDEX conversations.tasks_render_directory;
ALTER TABLE conversations.memory
    DROP CONSTRAINT memory_pending_class,
    DROP CONSTRAINT memory_unpublished_has_pending,
    DROP CONSTRAINT memory_instruction_no_expiry,
    DROP COLUMN instruction_root;
ALTER TABLE conversations.memory_rename_member DROP CONSTRAINT memory_rename_member_keys;

ALTER TABLE conversations.memory DROP CONSTRAINT memory_key_shape, ADD COLUMN name text;
UPDATE conversations.memory SET name = subpath(path, -1)::text, path = subpath(path, 0, nlevel(path) - 1), embedding = NULL, embedding_model = NULL;
ALTER TABLE conversations.memory ALTER COLUMN name SET NOT NULL;

ALTER TABLE conversations.memory_rename_member ADD COLUMN old_name text, ADD COLUMN new_name text;
UPDATE conversations.memory_rename_member
    SET old_name = subpath(old_path, -1)::text, old_path = subpath(old_path, 0, nlevel(old_path) - 1),
        new_name = subpath(new_path, -1)::text, new_path = subpath(new_path, 0, nlevel(new_path) - 1)
    WHERE member_kind = 'memory';
ALTER TABLE conversations.memory_rename_member
    ADD CONSTRAINT memory_rename_member_keys CHECK ((member_kind = 'memory' AND old_name IS NOT NULL AND new_name IS NOT NULL)
        OR (member_kind = 'task' AND old_name IS NULL AND new_name IS NULL AND prior_identity IS NULL AND post_move_review_generation = 0));

ALTER TABLE conversations.memory
    ADD COLUMN instruction_root ltree GENERATED ALWAYS AS (
        CASE WHEN path <@ 'user.auto-load' THEN 'user.auto-load'::ltree
             WHEN path ~ 'projects.*{1}.auto-load.*' THEN subpath(path, 0, 3) END
    ) STORED,
    ADD CONSTRAINT memory_instruction_no_expiry CHECK (valid_until IS NULL OR instruction_root IS NULL),
    ADD CONSTRAINT memory_pending_class CHECK (pending_body IS NULL OR
        path ~ 'user.auto-load.*' OR path ~ 'projects.*{1}.auto-load.*'),
    ADD CONSTRAINT memory_unpublished_has_pending CHECK (published OR deleted_at IS NOT NULL
        OR coalesce(pending_body, '') <> ''
        OR NOT (path ~ 'user.auto-load.*' OR path ~ 'projects.*{1}.auto-load.*'));

CREATE UNIQUE INDEX memory_live_key ON conversations.memory (owner_user_id, path, name) WHERE deleted_at IS NULL;

CREATE INDEX memory_render_instruction_live ON conversations.memory
    (owner_user_id, instruction_root, (path::text) COLLATE "C", name COLLATE "C", id)
    WHERE deleted_at IS NULL AND instruction_root IS NOT NULL AND published;
CREATE INDEX memory_render_instruction_prospective ON conversations.memory
    (owner_user_id, instruction_root, (path::text) COLLATE "C", name COLLATE "C", id)
    WHERE deleted_at IS NULL AND instruction_root IS NOT NULL AND coalesce(pending_body,body) <> '';
CREATE INDEX memory_render_instruction_pending ON conversations.memory
    (owner_user_id, instruction_root, (path::text) COLLATE "C", name COLLATE "C", id)
    WHERE deleted_at IS NULL AND instruction_root IS NOT NULL AND pending_body IS NOT NULL;

-- Exclude non-background paths before sampling. Ordinary finite lifetimes
-- are still filtered at snapshot time after bounded sampling.
CREATE INDEX memory_render_background ON conversations.memory (owner_user_id,path,name)
    WHERE deleted_at IS NULL AND instruction_root IS NULL
      AND NOT (path ~ 'projects.*{1}' AND name = 'identity') AND NOT path ~ '*.tasks.*'
      AND (path <@ 'user' OR path <@ 'projects');

-- Directory traversal seeks to the next distinct slug. An exact slug then
-- seeks its live deadline range; a heavily populated slug is still one step.
CREATE INDEX memory_render_directory ON conversations.memory
    (owner_user_id, (subpath(path, 1, 1)::text) COLLATE "C", (coalesce(valid_until, 'infinity'::timestamptz)))
    WHERE deleted_at IS NULL AND path <@ 'projects' AND nlevel(path) >= 2
      AND NOT path ~ 'projects.auto-load|shared.*'
      AND (published OR (name = 'identity' AND nlevel(path) = 2));
CREATE INDEX tasks_render_directory ON conversations.tasks
    (owner_user_id, (subpath(scope, 1, 1)::text) COLLATE "C")
    WHERE scope <@ 'projects' AND nlevel(scope) >= 2 AND NOT scope ~ 'projects.auto-load|shared.*';
