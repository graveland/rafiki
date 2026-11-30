ALTER TABLE conversations.memory
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN verified_at timestamptz NULL,
    ADD COLUMN valid_until timestamptz NULL,
    ADD COLUMN read_at timestamptz NULL,
    ADD COLUMN updated_by_child_id text NULL,
    ADD COLUMN updated_by_conversation_id uuid NULL;

-- Existing oversized bodies remain readable and their metadata can change.
-- New bodies and changes to an existing body must meet the cap.
CREATE FUNCTION conversations.check_memory_body_cap() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF octet_length(NEW.body) > 16384 AND
       (TG_OP = 'INSERT' OR NEW.body IS DISTINCT FROM OLD.body) THEN
        RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'memory body exceeds 16384 bytes';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER memory_body_cap
    BEFORE INSERT OR UPDATE OF body ON conversations.memory
    FOR EACH ROW EXECUTE FUNCTION conversations.check_memory_body_cap();

CREATE INDEX memory_meta_gin ON conversations.memory USING gin (meta)
    WHERE deleted_at IS NULL;
