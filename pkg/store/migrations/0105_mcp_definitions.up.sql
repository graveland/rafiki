-- 0105_mcp_definitions.up.sql
-- One MCP server definition per rafiki user and name. Holds no secret: header and env
-- values may contain {secret:name.field} references, resolved when the daemon connects.
-- executor_id has no foreign key: a deleted executor leaves the definition in place and
-- the connection reports it.
CREATE TABLE IF NOT EXISTS conversations.mcp_definition (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_user_id UUID        NOT NULL REFERENCES conversations.users(id),
    name          TEXT        NOT NULL,
    norm_name     TEXT        GENERATED ALWAYS AS (translate(name, '.-', '__')) STORED,
    version       BIGINT      NOT NULL DEFAULT 1,
    method        TEXT        NOT NULL CHECK (method IN ('http', 'stdio')),
    url           TEXT        NOT NULL DEFAULT '',
    argv          TEXT[]      NOT NULL DEFAULT '{}',
    executor_id   TEXT        NOT NULL DEFAULT '',
    headers       JSONB       NOT NULL DEFAULT '{}',
    env           JSONB       NOT NULL DEFAULT '{}',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at    TIMESTAMPTZ,
    CHECK (method <> 'stdio' OR executor_id <> '')
);
-- Two names that normalize alike would give two servers the same tool names.
CREATE UNIQUE INDEX IF NOT EXISTS mcp_definition_live
    ON conversations.mcp_definition (owner_user_id, norm_name) WHERE deleted_at IS NULL;

-- The last tool list each server gave this owner. owner_key is the user id, or '' for
-- agents with no owner. Derived data: any row may be deleted.
CREATE TABLE IF NOT EXISTS conversations.mcp_tool_cache (
    owner_key  TEXT        NOT NULL,
    server     TEXT        NOT NULL,
    digest     TEXT        NOT NULL,
    tools      JSONB       NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (owner_key, server)
);
