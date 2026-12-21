-- Keep the provider-reported 1h count as a subset, not extra input tokens.
-- Legacy rows have no classification and keep their 5m estimates.
ALTER TABLE conversations.conversation_turn ADD COLUMN cache_creation_1h_tokens bigint;
ALTER TABLE conversations.model_pricing ADD COLUMN cache_write_1h_usd double precision;

-- Keep the SQL-only reports consistent with routing.ModelPricing.
CREATE FUNCTION conversations.cache_write_cost(total bigint, one_hour bigint,
    rate_5m double precision, rate_1h double precision, input_rate double precision)
RETURNS double precision LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$
    SELECT (coalesce(total, 0) - n) * coalesce(rate_5m, 0) +
           n * coalesce(nullif(rate_1h, 0), greatest(coalesce(rate_5m, 0), 2 * coalesce(input_rate, 0)))
    FROM (SELECT least(greatest(coalesce(one_hour, 0), 0), greatest(coalesce(total, 0), 0)) AS n) counts;
$$;

CREATE OR REPLACE VIEW conversations.v_turn AS
SELECT t.id,
       t.conversation_id,
       t.created_at,
       t.status,
       coalesce(t.model, '(unset)')         AS model,
       coalesce(t.source, '(unset)')        AS source,
       au.username                          AS author_username,
       t.author_kind,
       coalesce(t.upstream, '(unset)')      AS upstream,
       t.protocol,
       t.stop_reason,
       t.latency_ms,
       t.prefix_hash,
       t.error,
       coalesce(t.input_tokens, 0)          AS input_tokens,
       coalesce(t.output_tokens, 0)         AS output_tokens,
       coalesce(t.cache_read_tokens, 0)     AS cache_read_tokens,
       coalesce(t.cache_creation_tokens, 0) AS cache_creation_tokens,
       coalesce(c.owner_username, '(unattributed)')    AS owner_username,
       coalesce(c.origin_entrypoint, '(unattributed)') AS origin_entrypoint,
       coalesce(c.driven_by, '(unattributed)')         AS driven_by,
       coalesce(t.input_tokens, 0)          * coalesce(p.prompt_usd, 0)      AS input_usd,
       coalesce(t.output_tokens, 0)         * coalesce(p.completion_usd, 0)  AS output_usd,
       coalesce(t.cache_read_tokens, 0)     * coalesce(p.cache_read_usd, 0)  AS cache_read_usd,
       conversations.cache_write_cost(t.cache_creation_tokens, t.cache_creation_1h_tokens, p.cache_write_usd, p.cache_write_1h_usd, p.prompt_usd) AS cache_write_usd,
       CASE WHEN p.cache_read_usd IS NULL THEN NULL
            ELSE coalesce(t.cache_read_tokens, 0) * (coalesce(p.prompt_usd, 0) - p.cache_read_usd)
       END AS cache_saved_usd,
       (p.model_id IS NULL
        OR p.prompt_usd IS NULL
        OR p.completion_usd IS NULL
        OR (coalesce(t.cache_read_tokens, 0)     > 0 AND p.cache_read_usd  IS NULL)
        OR (coalesce(t.cache_creation_tokens, 0) > greatest(coalesce(t.cache_creation_1h_tokens, 0), 0) AND p.cache_write_usd IS NULL)) AS unpriced
FROM conversations.conversation_turn t
LEFT JOIN conversations.v_conversation c ON c.id = t.conversation_id
LEFT JOIN conversations.users au ON au.id = t.author_user_id
LEFT JOIN conversations.model_pricing p ON p.model_id = t.model;
