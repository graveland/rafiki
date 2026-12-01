-- The shared tree has no design yet, so no memory key may exist at or below it.
-- Validated as it is added: no such row exists, tombstones included.
ALTER TABLE conversations.memory
    ADD CONSTRAINT memory_shared_reserved CHECK (NOT (path <@ 'shared'));
