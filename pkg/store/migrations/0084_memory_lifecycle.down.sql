-- Stop all writers first. Keep the lock, refusal, and DDL in one statement so
-- psql autocommit cannot continue into destructive DDL after a refusal.
DO $$
BEGIN
    LOCK TABLE conversations.memory, conversations.memory_rename_batch,
        conversations.memory_rename_member IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM conversations.memory WHERE pending_body IS NOT NULL
        OR review_generation <> 0 OR approved_at IS NOT NULL OR delete_batch_id IS NOT NULL
        OR restored_to_memory_id IS NOT NULL)
        OR EXISTS (SELECT 1 FROM conversations.memory_rename_batch) THEN
        RAISE EXCEPTION 'memory lifecycle state exists; refusing to discard pending, review, delete, restore or rename records';
    END IF;

    IF EXISTS (SELECT 1 FROM conversations.memory WHERE deleted_at IS NULL
        AND (instruction_root IS NOT NULL OR (path ~ 'projects.*{1}' AND name = 'identity'))) THEN
        RAISE EXCEPTION 'live protected memory exists; refusing to downgrade with live instruction or identity anchor rows';
    END IF;

    DROP TRIGGER task_move_revision ON conversations.tasks;
    DROP FUNCTION conversations.task_move_revision();
    ALTER TABLE conversations.tasks DROP COLUMN move_revision;
    DROP TABLE conversations.memory_rename_member, conversations.memory_rename_batch;
    DROP INDEX conversations.memory_owner_delete_batch_idx, conversations.memory_render_directory,
        conversations.tasks_render_directory, conversations.memory_render_instruction_live,
        conversations.memory_render_instruction_prospective, conversations.memory_render_instruction_pending,
        conversations.memory_render_background;
    ALTER TABLE conversations.memory DROP CONSTRAINT memory_instruction_no_expiry;
    ALTER TABLE conversations.memory
        DROP COLUMN pending_body,
        DROP COLUMN pending_by_kind,
        DROP COLUMN pending_by_child,
        DROP COLUMN pending_in_conversation,
        DROP COLUMN pending_at,
        DROP COLUMN approved_at,
        DROP COLUMN approved_by_user,
        DROP COLUMN published,
        DROP COLUMN instruction_root,
        DROP COLUMN review_generation,
        DROP COLUMN deleted_by_kind,
        DROP COLUMN deleted_by_user,
        DROP COLUMN delete_batch_id,
        DROP COLUMN moved_to_memory_id,
        DROP COLUMN restored_to_memory_id;
    DROP SEQUENCE conversations.memory_review_generation_seq;
END $$;
