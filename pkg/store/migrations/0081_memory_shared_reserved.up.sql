-- Refuse the upgrade with repair instructions; never rewrite old rows.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM conversations.tasks WHERE scope <@ 'shared') THEN
        RAISE EXCEPTION 'task ledgers exist at or below reserved scope shared; move them to valid non-shared scopes before migrating';
    END IF;
    IF EXISTS (SELECT 1 FROM conversations.memory WHERE path <@ 'shared') THEN
        RAISE EXCEPTION 'memory rows (including tombstones) exist at or below reserved path shared; move them to valid non-shared paths before migrating';
    END IF;
END $$;

-- The shared tree has no design yet, so no memory key may exist at or below it.
-- Validated as it is added: no such row exists, tombstones included.
ALTER TABLE conversations.memory
    ADD CONSTRAINT memory_shared_reserved CHECK (NOT (path <@ 'shared'));
