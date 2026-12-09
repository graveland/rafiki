-- One checkpoint per database. Page deletions and progress commit together.
-- A NULL started_at means the next sweep starts a new pass.
CREATE TABLE conversations.event_retention_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    generation bigint NOT NULL DEFAULT 0,
    started_at timestamptz,
    last_child_id text NOT NULL DEFAULT '',
    last_ordinal integer NOT NULL DEFAULT -1,
    end_child_id text NOT NULL DEFAULT '',
    end_ordinal integer NOT NULL DEFAULT -1
);

INSERT INTO conversations.event_retention_cursor DEFAULT VALUES;
