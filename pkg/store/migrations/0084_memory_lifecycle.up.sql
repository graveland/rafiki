-- No adoption or rewrite of protected keys, including tombstones.
DO $$
DECLARE
    expiring_instructions bigint;
    legacy_instructions bigint;
    legacy_anchors bigint;
BEGIN
    -- Hold the preflight and DDL in the migrator's transaction. The cutover
    -- still requires all writers/renderers stopped.
    LOCK TABLE conversations.memory IN ACCESS EXCLUSIVE MODE;
    -- Match the instruction_root and memory_render_background predicates
    -- below. Do not filter by owner, deleted_at, body or metadata.
    SELECT count(*) FILTER (WHERE instruction AND valid_until IS NOT NULL),
           count(*) FILTER (WHERE instruction),
           count(*) FILTER (WHERE anchor)
        INTO expiring_instructions, legacy_instructions, legacy_anchors
        FROM (SELECT valid_until,
                     (path <@ 'user.auto-load' OR path ~ 'projects.*{1}.auto-load.*') AS instruction,
                     (path ~ 'projects.*{1}' AND name = 'identity') AS anchor
              FROM conversations.memory) AS legacy;
    -- Preserve the expiry-specific diagnostic and constraint identity.
    IF expiring_instructions <> 0 THEN
        RAISE EXCEPTION USING
            ERRCODE = 'check_violation',
            CONSTRAINT = 'memory_instruction_no_expiry',
            -- The daemon formats PostgreSQL's primary message, not its HINT.
            MESSAGE = format('memory_instruction_no_expiry: migration 0084 refused: %s incompatible legacy instruction row(s) carry valid_until (including tombstones). Stop all memory writers and renderers. An operator must inspect and explicitly resolve the incompatible legacy rows before retrying. This migration does not convert, delete, or migrate those rows.', expiring_instructions);
    END IF;
    IF legacy_instructions <> 0 OR legacy_anchors <> 0 THEN
        RAISE EXCEPTION 'migration 0084 refused: % legacy instruction row(s) and % legacy identity anchor row(s) (including tombstones). Stop all memory writers and renderers. An operator must inspect and explicitly resolve the protected legacy rows before retrying. This migration leaves the rows unchanged.',
            legacy_instructions, legacy_anchors;
    END IF;
END $$;

CREATE SEQUENCE conversations.memory_review_generation_seq AS bigint NO CYCLE;

ALTER TABLE conversations.memory
    ADD COLUMN pending_body text,
    ADD COLUMN pending_by_kind text,
    ADD COLUMN pending_by_child text,
    ADD COLUMN pending_in_conversation uuid,
    ADD COLUMN pending_at timestamptz,
    ADD COLUMN approved_at timestamptz,
    ADD COLUMN approved_by_user uuid REFERENCES conversations.users(id),
    ADD COLUMN instruction_root ltree GENERATED ALWAYS AS (
        CASE WHEN path <@ 'user.auto-load' THEN 'user.auto-load'::ltree
             WHEN path ~ 'projects.*{1}.auto-load.*' THEN subpath(path, 0, 3) END
    ) STORED,
    ADD CONSTRAINT memory_instruction_no_expiry CHECK (valid_until IS NULL OR instruction_root IS NULL),
    ADD COLUMN published boolean GENERATED ALWAYS AS (body <> '') STORED,
    ADD COLUMN review_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN deleted_by_kind text,
    ADD COLUMN deleted_by_user uuid REFERENCES conversations.users(id),
    ADD COLUMN delete_batch_id uuid,
    ADD COLUMN moved_to_memory_id uuid REFERENCES conversations.memory(id),
    ADD COLUMN restored_to_memory_id uuid REFERENCES conversations.memory(id),
    ADD CONSTRAINT memory_restore_consumed_source CHECK (
        restored_to_memory_id IS NULL OR (deleted_at IS NOT NULL AND restored_to_memory_id <> id)),
    ADD CONSTRAINT memory_pending_class CHECK (pending_body IS NULL OR
        path ~ 'user.auto-load.*' OR path ~ 'projects.*{1}.auto-load.*'),
    ADD CONSTRAINT memory_pending_size CHECK (octet_length(pending_body) <= 16384),
    ADD CONSTRAINT memory_pending_metadata CHECK (
        (pending_body IS NULL AND pending_by_kind IS NULL AND pending_at IS NULL
            AND pending_by_child IS NULL AND pending_in_conversation IS NULL)
        OR (pending_body IS NOT NULL AND pending_at IS NOT NULL AND pending_by_kind IS NOT NULL
            AND pending_by_kind IN ('top_level_agent', 'child_agent') AND deleted_at IS NULL
            AND (pending_by_child IS NULL OR (pending_by_kind = 'child_agent' AND pending_by_child <> '')))),
    ADD CONSTRAINT memory_review_generation CHECK (
        review_generation >= 0 AND ((pending_body IS NULL AND approved_at IS NULL) OR review_generation > 0)),
    ADD CONSTRAINT memory_approved_metadata CHECK ((approved_at IS NULL) = (approved_by_user IS NULL)),
    ADD CONSTRAINT memory_approval_owner CHECK (approved_by_user IS NULL OR approved_by_user = owner_user_id),
    ADD CONSTRAINT memory_human_delete_owner CHECK (deleted_by_kind <> 'human' OR deleted_by_user = owner_user_id),
    ADD CONSTRAINT memory_unpublished_has_pending CHECK (published OR deleted_at IS NOT NULL
        OR coalesce(pending_body, '') <> ''
        OR NOT (path ~ 'user.auto-load.*' OR path ~ 'projects.*{1}.auto-load.*')),
    ADD CONSTRAINT memory_delete_metadata CHECK (
        (deleted_by_kind IS NULL AND deleted_by_user IS NULL AND delete_batch_id IS NULL AND moved_to_memory_id IS NULL)
        OR (deleted_at IS NOT NULL AND delete_batch_id IS NOT NULL AND deleted_by_user IS NOT NULL
            AND deleted_by_kind IS NOT NULL AND deleted_by_kind IN ('human', 'top_level_agent', 'child_agent', 'system')));

CREATE INDEX memory_owner_delete_batch_idx
    ON conversations.memory (owner_user_id, delete_batch_id, id)
    WHERE deleted_at IS NOT NULL AND delete_batch_id IS NOT NULL;

-- Per-root binary order with qualifying rows only. Instructions cannot
-- expire (validated above), so no expired/pending-only heap walk precedes
-- the published LIMIT. Keep body and pending text out of the keys.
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

CREATE TABLE conversations.memory_rename_batch (
    owner_user_id uuid NOT NULL REFERENCES conversations.users(id),
    id uuid NOT NULL DEFAULT uuidv7(),
    source ltree NOT NULL,
    destination ltree NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    undone_at timestamptz,
    PRIMARY KEY (owner_user_id, id),
    CONSTRAINT memory_rename_batch_disjoint CHECK (NOT (source <@ destination OR source @> destination))
);

-- Member IDs are historical; do not cascade away evidence if a target vanishes.
-- prior_identity stores only the prior mapping metadata, never a memory body.
CREATE TABLE conversations.memory_rename_member (
    owner_user_id uuid NOT NULL,
    batch_id uuid NOT NULL,
    member_kind text NOT NULL CHECK (member_kind IN ('memory', 'task')),
    member_id uuid NOT NULL,
    old_path ltree NOT NULL,
    new_path ltree NOT NULL,
    old_name text,
    new_name text,
    post_move_generation bigint NOT NULL CHECK (post_move_generation > 0),
    post_move_review_generation bigint NOT NULL DEFAULT 0 CHECK (post_move_review_generation >= 0),
    prior_identity jsonb,
    PRIMARY KEY (owner_user_id, batch_id, member_kind, member_id),
    FOREIGN KEY (owner_user_id, batch_id) REFERENCES conversations.memory_rename_batch(owner_user_id, id),
    CONSTRAINT memory_rename_member_keys CHECK ((member_kind = 'memory' AND old_name IS NOT NULL AND new_name IS NOT NULL)
        OR (member_kind = 'task' AND old_name IS NULL AND new_name IS NULL AND prior_identity IS NULL AND post_move_review_generation = 0))
);

-- Tasks previously had timestamps but no revision, and multiple writes in one
-- transaction can share now(). Compare this revision rather than task position.
ALTER TABLE conversations.tasks ADD COLUMN move_revision bigint NOT NULL DEFAULT 1;
CREATE FUNCTION conversations.task_move_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.move_revision := OLD.move_revision + 1;
    RETURN NEW;
END $$;
CREATE TRIGGER task_move_revision BEFORE UPDATE ON conversations.tasks
    FOR EACH ROW EXECUTE FUNCTION conversations.task_move_revision();
