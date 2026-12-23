package recalldb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/recall"
)

// ExtractCursors lists the conversations the extractor must (re)visit:
// messages beyond the highest ordinal already read (extracted_ordinal),
// conversations with messages never read, or any window still on an older
// extractor version. The stale-version windows are deleted here (derived data,
// rebuilt wholesale) and their conversations' extracted_ordinal cleared, so
// those cursors come back with Tail=nil and extract from scratch.
func (s *Store) ExtractCursors(ctx context.Context, excluded []string, limit int) ([]recall.ExtractCursor, error) {
	if err := s.dropStaleWindows(ctx, excluded); err != nil {
		return nil, err
	}
	return s.extractCursors(ctx, excluded, nil, limit)
}

// staleWindowBatch bounds how many conversations one cleanup statement
// rebuilds, so a large upgrade deletes in many short transactions instead of
// one that holds every affected conversation row locked until it ends.
const staleWindowBatch = 200

// dropStaleWindows deletes every window of a conversation that carries any
// window with an older extractor version, and clears what those conversations
// had read: a conversation with no windows and a stale extracted_ordinal would
// look caught up. Excluded conversations are never touched. The stale set is
// found through conversation_window_extractor_version, so a pass with nothing
// stale is one index probe, and the loop runs until a batch comes back short.
func (s *Store) dropStaleWindows(ctx context.Context, excluded []string) error {
	for {
		tag, err := s.pool.Exec(ctx, `WITH stale AS (
				SELECT DISTINCT w.conversation_id
				  FROM conversations.conversation_window w
				  JOIN conversations.conversation c ON c.id = w.conversation_id
				 WHERE w.extractor_version < $2
				   AND c.origin_entrypoint <> ALL($1)
				 LIMIT $3),
			gone AS (
				DELETE FROM conversations.conversation_window w
				USING stale s
				WHERE w.conversation_id = s.conversation_id
				RETURNING 1)
			UPDATE conversations.conversation SET extracted_ordinal = NULL
			 WHERE id IN (SELECT conversation_id FROM stale)`,
			excludedArg(excluded), recall.ExtractorVersion, staleWindowBatch)
		if err != nil {
			return err
		}
		if tag.RowsAffected() < staleWindowBatch {
			return nil
		}
	}
}

// ExtractCursorsFor is ExtractCursors restricted to ids, without the
// stale-version cleanup (the full pass owns that). A conversation of an
// excluded entrypoint is never returned.
func (s *Store) ExtractCursorsFor(ctx context.Context, excluded []string, ids []string) ([]recall.ExtractCursor, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	return s.extractCursors(ctx, excluded, ids, len(ids))
}

// extractCursors runs the pending-conversation query, over ids when non-nil.
func (s *Store) extractCursors(ctx context.Context, excluded []string, ids []string, limit int) ([]recall.ExtractCursor, error) {
	var b sqlb
	b.WriteString(`SELECT c.id::text, coalesce(c.owner_user_id::text, ''), coalesce(c.name, ''), ` + repoBaseSQL + `, c.origin_entrypoint,
			c.created_at, c.updated_at,
			(SELECT max(m.ordinal) FROM conversations.conversation_message m WHERE m.conversation_id = c.id),
			` + lastActivitySQL + `,
			coalesce(` + stoppedSQL + `, false),
			lw.id::text, coalesce(lw.owner_user_id::text, ''), lw.seq, lw.ordinal_from, lw.ordinal_to, lw.text, lw.sealed, lw.extractor_version
		FROM conversations.conversation c
		LEFT JOIN LATERAL (SELECT * FROM conversations.conversation_window w
		                   WHERE w.conversation_id = c.id ORDER BY w.seq DESC LIMIT 1) lw ON TRUE
		WHERE c.origin_entrypoint <> ALL(` + b.arg(excludedArg(excluded)) + `)
		  AND (
		      (c.extracted_ordinal IS NULL AND EXISTS (SELECT 1 FROM conversations.conversation_message m2
		                                               WHERE m2.conversation_id = c.id))
		      OR c.extracted_ordinal < (SELECT max(m3.ordinal) FROM conversations.conversation_message m3
		                                WHERE m3.conversation_id = c.id)
		      OR EXISTS (SELECT 1 FROM conversations.conversation_window w2
		                 WHERE w2.conversation_id = c.id AND w2.extractor_version < ` + b.arg(recall.ExtractorVersion) + `)
		  )`)
	if ids != nil {
		b.WriteString(` AND c.id = ANY(` + b.arg(ids) + `::uuid[])`)
	}
	b.WriteString(`
		ORDER BY c.updated_at DESC
		LIMIT ` + strconv.Itoa(limit))
	rows, err := s.pool.Query(ctx, b.String(), b.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.ExtractCursor
	for rows.Next() {
		var c recall.ExtractCursor
		var repo, entrypoint string
		var maxOrdinal sql.NullInt64
		var updatedAt time.Time
		var winID, winText sql.NullString
		var winOwner string
		var winSeq, winFrom, winTo, winVersion sql.NullInt64
		var sealed sql.NullBool
		if err := rows.Scan(&c.Conversation.ID, &c.Conversation.OwnerUserID, &c.Conversation.Name, &repo, &entrypoint,
			&c.Conversation.CreatedAt, &updatedAt,
			&maxOrdinal, &c.Conversation.LastAt, &c.Conversation.Stopped,
			&winID, &winOwner, &winSeq, &winFrom, &winTo, &winText, &sealed, &winVersion); err != nil {
			return nil, err
		}
		c.Conversation.Repo = repo
		c.Conversation.Kind = kindOf(entrypoint)
		c.Conversation.MaxOrdinal = int(maxOrdinal.Int64)
		if winID.Valid {
			c.Tail = &recall.Window{
				ID:               winID.String,
				ConversationID:   c.Conversation.ID,
				OwnerUserID:      winOwner,
				Seq:              int(winSeq.Int64),
				OrdinalFrom:      int(winFrom.Int64),
				OrdinalTo:        int(winTo.Int64),
				Text:             winText.String,
				Sealed:           sealed.Bool,
				ExtractorVersion: int(winVersion.Int64),
			}
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// markDerivedSkipSQL sets conversation c's derived_skip from whether a
// flagged child links to it. It reuses linkageSQL so claude children (no
// conversation_id, linked by external_ref) are covered like fundi ones. Run
// once per WriteWindows call, in the same transaction as the windows.
const markDerivedSkipSQL = `UPDATE conversations.conversation c
	SET derived_skip = EXISTS (SELECT 1 FROM conversations.child ch
	                           WHERE (` + linkageSQL + `) AND ch.skip_derived_index)
	WHERE c.id = $1::uuid`

// MarkDerivedSkip runs markDerivedSkipSQL for one conversation and reports
// the resulting derived_skip. The summarizer calls it for each candidate
// immediately before summarising so a flagged conversation is skipped even
// when extraction (which marks it) has not reached it yet. A conversation id
// that names no row is recall.ErrNotFound.
func (s *Store) MarkDerivedSkip(ctx context.Context, conversationID string) (bool, error) {
	uid, ok := parseID(conversationID)
	if !ok {
		return false, recall.ErrNotFound
	}
	var skip bool
	err := s.pool.QueryRow(ctx, markDerivedSkipSQL+` RETURNING c.derived_skip`, uid).Scan(&skip)
	if err != nil {
		return false, errNoRows(err)
	}
	return skip, nil
}

// excludedArg normalizes an exclusion list for `<> ALL(...)`: a nil slice
// would bind as an untyped NULL and null out the whole predicate.
func excludedArg(excluded []string) []string {
	if excluded == nil {
		return []string{}
	}
	return excluded
}

// MessagesFrom reads a conversation's messages from an ordinal, oldest first.
func (s *Store) MessagesFrom(ctx context.Context, conversationID string, fromOrdinal int) ([]recall.Message, error) {
	uid, ok := parseID(conversationID)
	if !ok {
		return nil, recall.ErrNotFound
	}
	rows, err := s.pool.Query(ctx, `SELECT m.ordinal, m.role, coalesce(m.kind, ''), m.content, m.created_at
		FROM conversations.conversation_message m
		WHERE m.conversation_id = $1::uuid AND m.ordinal >= $2
		ORDER BY m.ordinal`, uid, fromOrdinal)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// WriteWindows upserts one conversation's windows in one transaction, keyed
// on (conversation_id, seq). On update the embedding columns clear only when
// the text changed; sealed, ordinals and updated_at are always stamped. It also
// stamps conversation.derived_skip, even when ws is empty, and raises
// conversation.extracted_ordinal to through (the highest ordinal the caller
// read; negative leaves it alone), which is what stops a conversation whose
// last messages carry no text from looking unread on every pass.
func (s *Store) WriteWindows(ctx context.Context, conversationID string, ws []recall.Window, through int) error {
	uid, ok := parseID(conversationID)
	if !ok {
		return recall.ErrNotFound
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, w := range ws {
		if _, err := tx.Exec(ctx, `INSERT INTO conversations.conversation_window
				(conversation_id, owner_user_id, seq, ordinal_from, ordinal_to, text, sealed, extractor_version)
			VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (conversation_id, seq) DO UPDATE SET
				text = EXCLUDED.text,
				sealed = EXCLUDED.sealed,
				ordinal_from = EXCLUDED.ordinal_from,
				ordinal_to = EXCLUDED.ordinal_to,
				extractor_version = EXCLUDED.extractor_version,
				embedding = CASE WHEN conversation_window.text IS DISTINCT FROM EXCLUDED.text
				                 THEN NULL ELSE conversation_window.embedding END,
				embedding_model = CASE WHEN conversation_window.text IS DISTINCT FROM EXCLUDED.text
				                       THEN NULL ELSE conversation_window.embedding_model END,
				updated_at = now()`,
			uid, nullUUID(w.OwnerUserID), w.Seq, w.OrdinalFrom, w.OrdinalTo, w.Text, w.Sealed, w.ExtractorVersion); err != nil {
			return err
		}
	}
	// Mark the conversation in the same transaction, before this tick's embed
	// and summary passes read it. The child flag is set at spawn and immutable,
	// so the mark cannot go stale.
	if _, err := tx.Exec(ctx, markDerivedSkipSQL, uid); err != nil {
		return err
	}
	if through >= 0 {
		if _, err := tx.Exec(ctx, `UPDATE conversations.conversation
				SET extracted_ordinal = greatest(coalesce(extracted_ordinal, -1), $2)
			 WHERE id = $1::uuid`, uid, through); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// conversationChildJoinSQL finds the authoritative child row for a
// conversation c: its own conversation_id first, then external_ref equal to
// the child id, then a thread child_id:<thread>. Closed rows are included; the
// thread arm skips a conversation that is another child's own so a native Task
// subagent branch is never attributed to its parent.
const conversationChildJoinSQL = `
LEFT JOIN LATERAL (
    SELECT x.provider_keys
      FROM (
        SELECT ch.provider_keys, 0 AS priority, ch.closed_at, ch.spawned_at, ch.child_id
          FROM conversations.child ch
         WHERE ch.conversation_id = c.id
        UNION ALL
        SELECT ch.provider_keys, 1, ch.closed_at, ch.spawned_at, ch.child_id
          FROM conversations.child ch
         WHERE ch.child_id = c.external_ref
        UNION ALL
        SELECT ch.provider_keys, 2, ch.closed_at, ch.spawned_at, ch.child_id
          FROM conversations.child ch
         WHERE c.external_ref IS NOT NULL
           AND ch.child_id = ANY (ARRAY(
                 SELECT left(c.external_ref, pos - 1)
                   FROM generate_series(1, length(c.external_ref)) AS pos
                  WHERE substr(c.external_ref, pos, 1) = ':'))
           AND c.external_ref LIKE replace(replace(ch.child_id,'_','\_'),'%','\%') || ':%' ESCAPE '\'
           AND NOT EXISTS (SELECT 1 FROM conversations.child own
                            WHERE own.conversation_id = c.id AND own.child_id <> ch.child_id)
      ) x
     ORDER BY x.priority, x.closed_at NULLS FIRST, x.spawned_at DESC, x.child_id
     LIMIT 1
) ch ON c.provider_keys IS NULL AND c.owner_user_id IS NOT NULL`

// conversationKeyNameSQL returns a non-null SQL expression for the key a
// conversation resolves for providerArg, assuming the conversation alias c and
// conversationChildJoinSQL's ch. It yields a stored key name, "central" for a
// central-only row (ownerless, a legacy NULL conversation with no linked child,
// or a linked child whose map is NULL), or "" meaning the owner's default:
// NULL with a linked child uses that child's map; {} or a map without the
// provider uses the owner's default, then central.
func conversationKeyNameSQL(providerArg string) string {
	return `CASE
        WHEN c.owner_user_id IS NULL THEN 'central'
        WHEN c.provider_keys IS NOT NULL THEN coalesce(nullif(c.provider_keys->>` + providerArg + `, ''), '')
        WHEN ch.provider_keys IS NOT NULL THEN coalesce(nullif(ch.provider_keys->>` + providerArg + `, ''), '')
        ELSE 'central'
      END`
}

// backgroundOwnerFilterSQL returns the pending-work predicates for rows whose
// owner column is ownerCol: background work off always excludes the owner, and
// with a provider the query also excludes rows whose (owner, provider,
// effective name) has a live provider_key_block. keyNameExpr is the
// conversation key-name expression (conversationKeyNameSQL), or "" for
// memories (no conversation; effective name is the owner's default, then
// central). With no provider the block filter is skipped and the query keeps
// its old shape apart from the background-off filter.
func backgroundOwnerFilterSQL(b *sqlb, provider, ownerCol, keyNameExpr string) string {
	filter := " AND (" + ownerCol + " IS NULL OR EXISTS (SELECT 1 FROM conversations.users u WHERE u.id = " + ownerCol +
		" AND u.background_llm))"
	if provider == "" {
		return filter
	}
	p := b.arg(provider)
	named := "NULL::text"
	if keyNameExpr != "" {
		named = "nullif(" + keyNameExpr + ", '')"
	}
	defaultName := "(SELECT pk.name FROM conversations.provider_key pk WHERE pk.owner_user_id = " + ownerCol +
		" AND pk.provider = " + p + " AND pk.is_default)"
	effective := "CASE WHEN " + ownerCol + " IS NULL THEN 'central' ELSE coalesce(" + named + ", " + defaultName + ", 'central') END"
	return filter + " AND NOT EXISTS (SELECT 1 FROM conversations.provider_key_block b WHERE b.owner_user_id = " + ownerCol +
		" AND b.provider = " + p + " AND b.name = " + effective + " AND b.blocked_until > now())"
}

// PendingEmbeds collects rows missing a vector for model: memories (live),
// summaries, and windows that are sealed or whose conversation is stopped.
// Conversation-derived rows exclude the daemon's own machine conversations.
// provider is the provider whose user keys apply ("" when the embedding
// endpoint uses only its own key); when set, rows using a currently blocked
// key are excluded. Rows of owners who turned background work off are always
// excluded. Each source gets an even share of limit, so one table cannot
// starve the others; sources order their rows oldest first.
func (s *Store) PendingEmbeds(ctx context.Context, model string, limit int, providers ...string) ([]recall.EmbedItem, error) {
	provider := ""
	if len(providers) > 0 {
		provider = providers[0]
	}
	return s.PendingEmbedsUntil(ctx, model, limit, provider, time.Time{})
}

// PendingEmbedsUntil is PendingEmbeds with an ownerless-work exclusion
// deadline: while ownerlessUnusableUntil is in the future and a provider is
// configured, ownerless rows are left out so a dead central key cannot fill
// every batch's LIMIT. The rows are never dropped or marked done.
func (s *Store) PendingEmbedsUntil(ctx context.Context, model string, limit int, provider string, ownerlessUnusableUntil time.Time) ([]recall.EmbedItem, error) {
	if limit <= 0 {
		return nil, nil
	}
	per := (limit + 2) / 3
	excludeOwnerless := provider != "" && ownerlessUnusableUntil.After(time.Now())

	memories, err := s.pendingMemoryEmbeds(ctx, model, provider, excludeOwnerless, per)
	if err != nil {
		return nil, err
	}
	summaries, err := s.pendingSummaryEmbeds(ctx, model, provider, excludeOwnerless, per)
	if err != nil {
		return nil, err
	}
	windows, err := s.pendingWindowEmbeds(ctx, model, provider, excludeOwnerless, per)
	if err != nil {
		return nil, err
	}
	out := make([]recall.EmbedItem, 0, len(memories)+len(summaries)+len(windows))
	out = append(out, memories...)
	out = append(out, summaries...)
	out = append(out, windows...)
	return out, nil
}

func (s *Store) pendingMemoryEmbeds(ctx context.Context, model, provider string, excludeOwnerless bool, per int) ([]recall.EmbedItem, error) {
	var b sqlb
	modelArg := b.arg(model)
	b.WriteString(`SELECT m.id::text, m.path::text, m.body, coalesce(m.owner_user_id::text, '')
		FROM conversations.memory m
		WHERE (m.embedding IS NULL OR m.embedding_model IS DISTINCT FROM ` + modelArg + `) AND m.deleted_at IS NULL AND m.published`)
	b.WriteString(backgroundOwnerFilterSQL(&b, provider, "m.owner_user_id", ""))
	if excludeOwnerless {
		b.WriteString(" AND m.owner_user_id IS NOT NULL")
	}
	b.WriteString(` ORDER BY m.updated_at LIMIT ` + strconv.Itoa(per))
	rows, err := s.pool.Query(ctx, b.String(), b.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.EmbedItem
	for rows.Next() {
		var it recall.EmbedItem
		var path, body string
		if err := rows.Scan(&it.ID, &path, &body, &it.OwnerUserID); err != nil {
			return nil, err
		}
		it.Source = recall.SourceMemory
		it.Text = path + "\n\n" + body
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *Store) pendingSummaryEmbeds(ctx context.Context, model, provider string, excludeOwnerless bool, per int) ([]recall.EmbedItem, error) {
	var b sqlb
	modelArg := b.arg(model)
	excludedSQL := b.arg(excludedArg(recall.ExcludedEntrypoints))
	keyNameExpr := "''::text"
	filterExpr := ""
	if provider != "" {
		providerArg := b.arg(provider)
		keyNameExpr = conversationKeyNameSQL(providerArg)
		filterExpr = keyNameExpr
	}
	b.WriteString(`SELECT s.id::text, s.title, s.summary, coalesce(c.name, ''), ` + repoBaseSQL + `, c.origin_entrypoint, c.created_at,
			coalesce(c.owner_user_id::text, ''), ` + keyNameExpr + `
		FROM conversations.conversation_summary s
		JOIN conversations.conversation c ON c.id = s.conversation_id`)
	if provider != "" {
		b.WriteString(conversationChildJoinSQL)
	}
	b.WriteString(`
		WHERE (s.embedding IS NULL OR s.embedding_model IS DISTINCT FROM ` + modelArg + `)
		  AND c.origin_entrypoint <> ALL(` + excludedSQL + `)
		  AND NOT c.derived_skip`)
	b.WriteString(backgroundOwnerFilterSQL(&b, provider, "c.owner_user_id", filterExpr))
	if excludeOwnerless {
		b.WriteString(" AND c.owner_user_id IS NOT NULL")
	}
	b.WriteString(` ORDER BY s.created_at LIMIT ` + strconv.Itoa(per))
	rows, err := s.pool.Query(ctx, b.String(), b.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.EmbedItem
	for rows.Next() {
		var it recall.EmbedItem
		var title, summary, repo, entrypoint string
		var meta recall.ConversationMeta
		if err := rows.Scan(&it.ID, &title, &summary, &meta.Name, &repo, &entrypoint, &meta.CreatedAt,
			&it.OwnerUserID, &it.KeyName); err != nil {
			return nil, err
		}
		meta.Repo = repo
		meta.Kind = kindOf(entrypoint)
		meta.OwnerUserID = it.OwnerUserID
		it.Source = recall.SourceSummary
		it.Text = recall.EmbedHeader(meta) + title + "\n\n" + summary
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *Store) pendingWindowEmbeds(ctx context.Context, model, provider string, excludeOwnerless bool, per int) ([]recall.EmbedItem, error) {
	var b sqlb
	modelArg := b.arg(model)
	excludedSQL := b.arg(excludedArg(recall.ExcludedEntrypoints))
	keyNameExpr := "''::text"
	filterExpr := ""
	if provider != "" {
		providerArg := b.arg(provider)
		keyNameExpr = conversationKeyNameSQL(providerArg)
		filterExpr = keyNameExpr
	}
	b.WriteString(`SELECT w.id::text, w.text, coalesce(c.name, ''), ` + repoBaseSQL + `, c.origin_entrypoint, c.created_at,
			coalesce(c.owner_user_id::text, ''), ` + keyNameExpr + `
		FROM conversations.conversation_window w
		JOIN conversations.conversation c ON c.id = w.conversation_id`)
	if provider != "" {
		b.WriteString(conversationChildJoinSQL)
	}
	b.WriteString(`
		WHERE (w.embedding IS NULL OR w.embedding_model IS DISTINCT FROM ` + modelArg + `)
		  AND c.origin_entrypoint <> ALL(` + excludedSQL + `)
		  AND (w.sealed OR coalesce(` + stoppedSQL + `, false))
		  AND NOT c.derived_skip`)
	b.WriteString(backgroundOwnerFilterSQL(&b, provider, "c.owner_user_id", filterExpr))
	if excludeOwnerless {
		b.WriteString(" AND c.owner_user_id IS NOT NULL")
	}
	b.WriteString(` ORDER BY w.created_at LIMIT ` + strconv.Itoa(per))
	rows, err := s.pool.Query(ctx, b.String(), b.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.EmbedItem
	for rows.Next() {
		var it recall.EmbedItem
		var text, repo, entrypoint string
		var meta recall.ConversationMeta
		if err := rows.Scan(&it.ID, &text, &meta.Name, &repo, &entrypoint, &meta.CreatedAt,
			&it.OwnerUserID, &it.KeyName); err != nil {
			return nil, err
		}
		meta.Repo = repo
		meta.Kind = kindOf(entrypoint)
		meta.OwnerUserID = it.OwnerUserID
		it.Source = recall.SourceWindow
		it.Text = recall.EmbedHeader(meta) + text
		out = append(out, it)
	}
	return out, rows.Err()
}

// ConversationKeySelection reads a conversation's owner and authoritative
// provider-key map for background work: the conversation's own provider_keys
// when present, else its linked child row's (closed rows included). centralOnly
// is true when the row must resolve to central for every provider: a SQL-NULL
// conversation with no linked child, or a linked child whose map is NULL.
func ConversationKeySelection(ctx context.Context, pool *pgxpool.Pool, conversationID string) (owner string, keys map[string]string, centralOnly bool, err error) {
	var convRaw, childRaw []byte
	err = pool.QueryRow(ctx, `SELECT coalesce(c.owner_user_id::text, ''), c.provider_keys, ch.provider_keys
		FROM conversations.conversation c`+conversationChildJoinSQL+`
		WHERE c.id = $1::uuid`, conversationID).Scan(&owner, &convRaw, &childRaw)
	if err != nil {
		return "", nil, false, err
	}
	if convRaw != nil {
		if err := json.Unmarshal(convRaw, &keys); err != nil {
			return "", nil, false, err
		}
		return owner, keys, false, nil
	}
	if childRaw == nil {
		return owner, nil, true, nil
	}
	if err := json.Unmarshal(childRaw, &keys); err != nil {
		return "", nil, false, err
	}
	return owner, keys, false, nil
}

var _ recall.EffectiveKeyNameStore = (*Store)(nil)

// EffectiveProviderKeyName names the key a group's background request spends:
// the group's named key when keyName is non-empty, else the owner's default
// key for provider, else "central". It is the same effective-name rule the
// pending queries filter provider_key_block by.
func (s *Store) EffectiveProviderKeyName(ctx context.Context, owner, provider, keyName string) (string, error) {
	if owner == "" {
		return "central", nil
	}
	uid, ok := parseID(owner)
	if !ok {
		return "", recall.ErrNotFound
	}
	var name string
	err := s.pool.QueryRow(ctx, `SELECT coalesce(nullif($3, ''), (SELECT pk.name FROM conversations.provider_key pk
			WHERE pk.owner_user_id = $1::uuid AND pk.provider = $2 AND pk.is_default), 'central')`,
		uid, provider, keyName).Scan(&name)
	if err != nil {
		return "", err
	}
	return name, nil
}

// BlockProviderKey marks owner's key unusable for background work until until.
// A later live block replaces the reason and extends the expiry, never
// shortens it: a short transient deferral must not lift a live one-hour key
// block on the same name. A block whose until is already in the past (or
// immediately so) still writes its own expiry, which is how a block is cleared.
func (s *Store) BlockProviderKey(ctx context.Context, owner, provider, name, reason string, until time.Time) error {
	if owner == "" {
		return nil
	}
	uid, ok := parseID(owner)
	if !ok {
		return recall.ErrNotFound
	}
	if provider == "" || name == "" {
		return errors.New("recalldb: a provider key block needs a provider and a name")
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO conversations.provider_key_block
			(owner_user_id, provider, name, reason, blocked_until)
		VALUES ($1::uuid, $2, $3, $4, $5)
		ON CONFLICT (owner_user_id, provider, name) DO UPDATE SET
			reason = EXCLUDED.reason,
			blocked_until = CASE WHEN EXCLUDED.blocked_until <= now() THEN EXCLUDED.blocked_until
				ELSE GREATEST(conversations.provider_key_block.blocked_until, EXCLUDED.blocked_until) END`,
		uid, provider, name, reason, until)
	return err
}

// SetEmbeddings writes one transaction of (row, vector) pairs, table chosen
// per item's source. Conversation writes are not guarded against concurrent tail
// updates: a window re-extracted mid-embed would get its fresh embedding
// overwritten with a vector of the slightly older text, and stays that way
// until its next text change clears the embedding again. updated_at is not
// comparable here (the embed batch read it before the change), so the race is
// accepted.
func (s *Store) SetEmbeddings(ctx context.Context, model string, items []recall.EmbedItem, vecs [][]float32) error {
	if len(items) != len(vecs) {
		return errors.New("recalldb: embed items and vectors differ in length")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	order := make([]int, len(items))
	for i := range items {
		order[i] = i
	}
	// Retain the item/vector pairing while taking memory locks in the same
	// UUID order as the lifecycle transaction. Non-memory locks are disjoint.
	slices.SortStableFunc(order, func(i, j int) int {
		if items[i].Source != items[j].Source {
			return strings.Compare(string(items[i].Source), string(items[j].Source))
		}
		if items[i].Source == recall.SourceMemory {
			return strings.Compare(strings.ToLower(items[i].ID), strings.ToLower(items[j].ID))
		}
		return 0
	})
	for _, i := range order {
		it := items[i]
		table := ""
		switch it.Source {
		case recall.SourceMemory:
			table = "conversations.memory"
		case recall.SourceWindow:
			table = "conversations.conversation_window"
		case recall.SourceSummary:
			table = "conversations.conversation_summary"
		default:
			return errors.New("recalldb: unknown embed source " + strconv.Quote(string(it.Source)))
		}
		predicate := `id = $1::uuid`
		args := []any{it.ID, vecText(vecs[i]), model}
		if it.Source == recall.SourceMemory {
			predicate += ` AND deleted_at IS NULL AND published AND (path::text || chr(10) || chr(10) || body) COLLATE "C" = $4`
			args = append(args, it.Text)
		}
		if _, err := tx.Exec(ctx, `UPDATE `+table+` SET embedding = $2::vector, embedding_model = $3 WHERE `+predicate, args...); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
