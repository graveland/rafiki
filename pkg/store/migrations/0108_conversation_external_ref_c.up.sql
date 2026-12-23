-- A claude child's thread conversations are external_ref = child_id:<thread>,
-- looked up as the range [child_id:, child_id;) in byte order. The range is only
-- equal to the prefix under COLLATE "C", whatever the database's collation, so
-- it needs its own index.
CREATE INDEX IF NOT EXISTS conversation_external_ref_c_idx
    ON conversations.conversation ((external_ref COLLATE "C"))
    WHERE external_ref IS NOT NULL;
