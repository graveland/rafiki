-- Only the expected content-only index can be replaced. Keep the expected
-- keyed index in place, and refuse any incompatible use of the reserved name.
DO $$
DECLARE
    index_oid oid := pg_catalog.to_regclass('conversations.conversation_turn_prefix_content_idx');
    saved_path text := pg_catalog.current_setting('search_path');
    saved_quotes text := pg_catalog.current_setting('quote_all_identifiers');
    definition text;
    is_valid boolean;
    is_ready boolean;
    is_live boolean;
    is_exclusion boolean;
    usable boolean;
    expected_base constant text := 'CREATE INDEX conversation_turn_prefix_content_idx ON conversations.conversation_turn'
        || ' USING btree (conversation_id, prefix_key, created_at DESC, id DESC) WHERE ';
BEGIN
    IF index_oid IS NOT NULL THEN
        -- Fix qualification and quoting for the complete deparsed definition.
        -- Exclusion and lifecycle flags are not part of CREATE INDEX output.
        PERFORM pg_catalog.set_config('search_path', 'pg_catalog', true);
        PERFORM set_config('quote_all_identifiers', 'off', true);
        SELECT pg_get_indexdef(i.indexrelid), i.indisvalid, i.indisready, i.indislive, i.indisexclusion,
               i.indrelid = 'conversations.conversation_turn'::regclass
                   AND c.relkind = 'i' AND NOT c.relispartition AND c.reloptions IS NULL
                   AND NOT i.indisexclusion AND i.indisvalid AND i.indisready AND i.indislive
          INTO definition, is_valid, is_ready, is_live, is_exclusion, usable
          FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
         WHERE i.indexrelid = index_oid;
        PERFORM set_config('quote_all_identifiers', saved_quotes, true);
        PERFORM pg_catalog.set_config('search_path', saved_path, true);

        IF usable AND definition = expected_base || '((prefix_content IS NOT NULL) AND (prefix_key IS NOT NULL))' THEN
            RETURN;
        END IF;
        IF usable AND definition = expected_base || '(prefix_content IS NOT NULL)' THEN
            DROP INDEX conversations.conversation_turn_prefix_content_idx;
        ELSE
            RAISE EXCEPTION 'incompatible definition for reserved index name conversations.conversation_turn_prefix_content_idx'
                USING DETAIL = CASE WHEN definition IS NULL THEN 'The existing relation is not an index.'
                                    ELSE pg_catalog.format('%s [indisvalid=%s, indisready=%s, indislive=%s, indisexclusion=%s]',
                                                           definition, is_valid::text, is_ready::text, is_live::text, is_exclusion::text)
                               END,
                      HINT = 'Inspect the existing relation and index validity before retrying migration 0088.';
        END IF;
    END IF;

    -- Look up stored envelopes for a known key. Keyless rows are not candidates.
    CREATE INDEX conversation_turn_prefix_content_idx
        ON conversations.conversation_turn (conversation_id, prefix_key, created_at DESC, id DESC)
        WHERE prefix_content IS NOT NULL AND prefix_key IS NOT NULL;
END;
$$;
