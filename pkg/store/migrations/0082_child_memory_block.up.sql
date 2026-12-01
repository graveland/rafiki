-- The memory block rendered into a child's system prompt at spawn. Written once,
-- before launch, and read by every resume, so a resumed child keeps the text it
-- started with. A child with no row predates the block; a row with eligible = false
-- is a child that deliberately has none. No foreign key to conversations.child: the
-- row is committed before the child row exists.
CREATE TABLE conversations.child_memory_block (
    child_id         text PRIMARY KEY,
    owner_user_id    uuid NULL REFERENCES conversations.users(id),
    renderer_version int NOT NULL,
    project          text NULL,
    match_rule       text NOT NULL,
    eligible         boolean NOT NULL,
    digest           bytea NOT NULL,
    body             text NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);
