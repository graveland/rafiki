LOCK TABLE conversations.memory IN ACCESS EXCLUSIVE MODE;
LOCK TABLE conversations.memory_rename_member IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    invalid_names bigint;
    live_collisions bigint;
    invalid_keys bigint;
BEGIN
    -- PostgreSQL bounds each regular-expression repetition at 255.
    SELECT count(*) INTO invalid_names FROM conversations.memory WHERE name COLLATE "C" !~ '^[A-Za-z0-9_-][A-Za-z0-9_-]{0,255}$';
    -- Audit members must also retain round-trippable keys for inverse moves.
    SELECT invalid_names + count(*) INTO invalid_names FROM conversations.memory_rename_member
        WHERE member_kind = 'memory' AND (old_name COLLATE "C" !~ '^[A-Za-z0-9_-][A-Za-z0-9_-]{0,255}$' OR new_name COLLATE "C" !~ '^[A-Za-z0-9_-][A-Za-z0-9_-]{0,255}$');
    WITH keys AS (
        SELECT owner_user_id, deleted_at,
               CASE WHEN name COLLATE "C" ~ '^[A-Za-z0-9_-][A-Za-z0-9_-]{0,255}$' THEN path || text2ltree(name) END AS path
        FROM conversations.memory
    ), audit_keys AS (
        SELECT CASE WHEN old_name COLLATE "C" ~ '^[A-Za-z0-9_-][A-Za-z0-9_-]{0,255}$' THEN old_path || text2ltree(old_name) END AS old_key,
               CASE WHEN new_name COLLATE "C" ~ '^[A-Za-z0-9_-][A-Za-z0-9_-]{0,255}$' THEN new_path || text2ltree(new_name) END AS new_key
        FROM conversations.memory_rename_member WHERE member_kind = 'memory'
    ), collisions AS (
        SELECT count(*) AS members FROM keys WHERE deleted_at IS NULL AND path IS NOT NULL
        GROUP BY owner_user_id, path HAVING count(*) > 1
    )
    SELECT (SELECT coalesce(sum(members), 0) FROM collisions),
           (SELECT count(*) FROM keys WHERE path IS NOT NULL AND NOT (nlevel(path) >= 2 AND NOT (path ~ 'projects|child.*{1}') AND subpath(path, -1)::text <> 'auto-load')) +
           (SELECT count(*) FROM audit_keys WHERE EXISTS (
               SELECT 1 FROM (VALUES (old_key), (new_key)) AS endpoint(path)
               WHERE NOT (nlevel(path) >= 2 AND NOT (path ~ 'projects|child.*{1}') AND subpath(path, -1)::text <> 'auto-load')
           ))
    INTO live_collisions, invalid_keys;
    IF invalid_names <> 0 OR live_collisions <> 0 OR invalid_keys <> 0 THEN
        RAISE EXCEPTION 'migration 0086 refused: stop all memory writers and renderers; an operator must rename or delete the offending memory rows (including tombstones) or correct their rename audit rows before retrying. No rows were changed. Invalid name rows: %; live collision rows: %; invalid namespace rows: %.',
            invalid_names, live_collisions, invalid_keys;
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

UPDATE conversations.memory SET path = path || text2ltree(name), embedding = NULL, embedding_model = NULL;
UPDATE conversations.memory_rename_member SET old_path = old_path || text2ltree(old_name), new_path = new_path || text2ltree(new_name) WHERE member_kind = 'memory';

ALTER TABLE conversations.memory
    ALTER COLUMN path SET NOT NULL,
    DROP COLUMN name,
    ADD CONSTRAINT memory_key_shape CHECK (nlevel(path) >= 2 AND NOT (path ~ 'projects|child.*{1}') AND subpath(path, -1)::text <> 'auto-load');

ALTER TABLE conversations.memory
    ADD COLUMN instruction_root ltree GENERATED ALWAYS AS (
        CASE WHEN path ~ 'user.auto-load.*{1,}' THEN 'user.auto-load'::ltree
             WHEN path ~ 'projects.*{1}.auto-load.*{1,}' THEN subpath(path, 0, 3) END
    ) STORED,
    ADD CONSTRAINT memory_instruction_no_expiry CHECK (valid_until IS NULL OR instruction_root IS NULL),
    ADD CONSTRAINT memory_pending_class CHECK (pending_body IS NULL OR
        path ~ 'user.auto-load.*{1,}' OR path ~ 'projects.*{1}.auto-load.*{1,}'),
    ADD CONSTRAINT memory_unpublished_has_pending CHECK (published OR deleted_at IS NOT NULL
        OR coalesce(pending_body, '') <> ''
        OR NOT (path ~ 'user.auto-load.*{1,}' OR path ~ 'projects.*{1}.auto-load.*{1,}'));

CREATE UNIQUE INDEX memory_live_key ON conversations.memory (owner_user_id, path) WHERE deleted_at IS NULL;

CREATE INDEX memory_render_instruction_live ON conversations.memory
    (owner_user_id, instruction_root, (path::text) COLLATE "C", id)
    WHERE deleted_at IS NULL AND instruction_root IS NOT NULL AND published;
CREATE INDEX memory_render_instruction_prospective ON conversations.memory
    (owner_user_id, instruction_root, (path::text) COLLATE "C", id)
    WHERE deleted_at IS NULL AND instruction_root IS NOT NULL AND coalesce(pending_body,body) <> '';
CREATE INDEX memory_render_instruction_pending ON conversations.memory
    (owner_user_id, instruction_root, (path::text) COLLATE "C", id)
    WHERE deleted_at IS NULL AND instruction_root IS NOT NULL AND pending_body IS NOT NULL;

-- Exclude non-background paths before sampling. Ordinary finite lifetimes
-- are still filtered at snapshot time after bounded sampling.
CREATE INDEX memory_render_background ON conversations.memory (owner_user_id,path)
    WHERE deleted_at IS NULL AND instruction_root IS NULL
      AND NOT path ~ 'projects.*{1}.identity' AND NOT path ~ '*.tasks.*{1,}'
      AND (path <@ 'user' OR path <@ 'projects');

-- Directory traversal seeks to the next distinct slug. An exact slug then
-- seeks its live deadline range; a heavily populated slug is still one step.
CREATE INDEX memory_render_directory ON conversations.memory
    (owner_user_id, (subpath(path, 1, 1)::text) COLLATE "C", (coalesce(valid_until, 'infinity'::timestamptz)))
    WHERE deleted_at IS NULL AND path <@ 'projects' AND nlevel(path) >= 2
      AND NOT path <@ 'projects.auto-load'
      AND (published OR path ~ 'projects.*{1}.identity');
CREATE INDEX tasks_render_directory ON conversations.tasks
    (owner_user_id, (subpath(scope, 1, 1)::text) COLLATE "C")
    WHERE scope <@ 'projects' AND nlevel(scope) >= 2 AND NOT scope <@ 'projects.auto-load';

ALTER TABLE conversations.memory_rename_member
    DROP COLUMN old_name,
    DROP COLUMN new_name,
    ADD CONSTRAINT memory_rename_member_keys CHECK (member_kind = 'memory'
        OR (member_kind = 'task' AND prior_identity IS NULL AND post_move_review_generation = 0));
