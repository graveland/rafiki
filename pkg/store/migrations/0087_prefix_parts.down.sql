DO $$
BEGIN
    -- A transaction-wide snapshot can predate writers that committed before
    -- the locks were granted. Require a fresh snapshot for the guard.
    IF current_setting('transaction_isolation') NOT IN ('read committed', 'read uncommitted') THEN
        RAISE EXCEPTION '0087 downgrade requires READ COMMITTED isolation';
    END IF;
    -- Stop the compactor before downgrading. Its turn read holds ACCESS SHARE
    -- through the transaction, so it can deadlock with these parts-first
    -- locks when it later tries to insert parts.
    LOCK TABLE conversations.prefix_part IN ACCESS EXCLUSIVE MODE;
    -- Exclude writers between the guard and removal of the split marker.
    LOCK TABLE conversations.conversation_turn IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (
        SELECT 1 FROM conversations.conversation_turn
         WHERE prefix_key IS NOT NULL AND prefix_content IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'cannot downgrade 0087 while keyed prefix content exists';
    END IF;
    ALTER TABLE conversations.conversation_turn DROP COLUMN prefix_key;
    DROP TABLE conversations.prefix_part;
END;
$$;
