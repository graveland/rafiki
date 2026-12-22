package recalldb

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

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

// backgroundOwnerFilterSQL returns the pending-work predicates for rows whose
// owner column is ownerCol: exclude rows whose owner turned background work
// off, and rows whose (owner, provider, effective key name) has a live
// provider_key_block. keyExpr is the conversation's provider_keys JSONB
// expression, or "" for memories (which have no conversation, so their
// effective name is the owner's default, else central). An empty provider
// returns "" so the query keeps its old shape when no provider is involved.
func backgroundOwnerFilterSQL(b *sqlb, provider, ownerCol, keyExpr string) string {
	if provider == "" {
		return ""
	}
	p := b.arg(provider)
	named := "NULL::text"
	if keyExpr != "" {
		named = "nullif(" + keyExpr + "->>" + p + ", '')"
	}
	defaultName := "(SELECT pk.name FROM conversations.provider_key pk WHERE pk.owner_user_id = " + ownerCol +
		" AND pk.provider = " + p + " AND pk.is_default)"
	effective := "CASE WHEN " + ownerCol + " IS NULL THEN 'central' ELSE coalesce(" + named + ", " + defaultName + ", 'central') END"
	return " AND (" + ownerCol + " IS NULL OR EXISTS (SELECT 1 FROM conversations.users u WHERE u.id = " + ownerCol + " AND u.background_llm))" +
		" AND NOT EXISTS (SELECT 1 FROM conversations.provider_key_block b WHERE b.owner_user_id = " + ownerCol +
		" AND b.provider = " + p + " AND b.name = " + effective + " AND b.blocked_until > now())"
}

// PendingEmbeds collects rows missing a vector for model: memories (live),
// summaries, and windows that are sealed or whose conversation is stopped.
// Conversation-derived rows exclude the daemon's own machine conversations.
// provider is the provider whose user keys apply ("" when the embedding
// endpoint uses only its own key); when set, rows of owners who turned
// background work off and rows using a currently blocked key are excluded.
// Each source gets an even share of limit, so one table cannot starve the
// others; sources order their rows oldest first.
func (s *Store) PendingEmbeds(ctx context.Context, model string, limit int, providers ...string) ([]recall.EmbedItem, error) {
	if limit <= 0 {
		return nil, nil
	}
	provider := ""
	if len(providers) > 0 {
		provider = providers[0]
	}
	per := (limit + 2) / 3

	memories, err := s.pendingMemoryEmbeds(ctx, model, provider, per)
	if err != nil {
		return nil, err
	}
	summaries, err := s.pendingSummaryEmbeds(ctx, model, provider, per)
	if err != nil {
		return nil, err
	}
	windows, err := s.pendingWindowEmbeds(ctx, model, provider, per)
	if err != nil {
		return nil, err
	}
	out := make([]recall.EmbedItem, 0, len(memories)+len(summaries)+len(windows))
	out = append(out, memories...)
	out = append(out, summaries...)
	out = append(out, windows...)
	return out, nil
}

func (s *Store) pendingMemoryEmbeds(ctx context.Context, model, provider string, per int) ([]recall.EmbedItem, error) {
	var b sqlb
	modelArg := b.arg(model)
	b.WriteString(`SELECT m.id::text, m.path::text, m.body, coalesce(m.owner_user_id::text, '')
		FROM conversations.memory m
		WHERE (m.embedding IS NULL OR m.embedding_model IS DISTINCT FROM ` + modelArg + `) AND m.deleted_at IS NULL AND m.published`)
	b.WriteString(backgroundOwnerFilterSQL(&b, provider, "m.owner_user_id", ""))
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

func (s *Store) pendingSummaryEmbeds(ctx context.Context, model, provider string, per int) ([]recall.EmbedItem, error) {
	var b sqlb
	modelArg := b.arg(model)
	excludedSQL := b.arg(excludedArg(recall.ExcludedEntrypoints))
	providerArg := b.arg(provider)
	keyNameExpr := "coalesce(c.provider_keys->>" + providerArg + ", '')"
	b.WriteString(`SELECT s.id::text, s.title, s.summary, coalesce(c.name, ''), ` + repoBaseSQL + `, c.origin_entrypoint, c.created_at,
			coalesce(c.owner_user_id::text, ''), ` + keyNameExpr + `
		FROM conversations.conversation_summary s
		JOIN conversations.conversation c ON c.id = s.conversation_id
		WHERE (s.embedding IS NULL OR s.embedding_model IS DISTINCT FROM ` + modelArg + `)
		  AND c.origin_entrypoint <> ALL(` + excludedSQL + `)
		  AND NOT c.derived_skip`)
	b.WriteString(backgroundOwnerFilterSQL(&b, provider, "c.owner_user_id", "c.provider_keys"))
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

func (s *Store) pendingWindowEmbeds(ctx context.Context, model, provider string, per int) ([]recall.EmbedItem, error) {
	var b sqlb
	modelArg := b.arg(model)
	excludedSQL := b.arg(excludedArg(recall.ExcludedEntrypoints))
	providerArg := b.arg(provider)
	keyNameExpr := "coalesce(c.provider_keys->>" + providerArg + ", '')"
	b.WriteString(`SELECT w.id::text, w.text, coalesce(c.name, ''), ` + repoBaseSQL + `, c.origin_entrypoint, c.created_at,
			coalesce(c.owner_user_id::text, ''), ` + keyNameExpr + `
		FROM conversations.conversation_window w
		JOIN conversations.conversation c ON c.id = w.conversation_id
		WHERE (w.embedding IS NULL OR w.embedding_model IS DISTINCT FROM ` + modelArg + `)
		  AND c.origin_entrypoint <> ALL(` + excludedSQL + `)
		  AND (w.sealed OR coalesce(` + stoppedSQL + `, false))
		  AND NOT c.derived_skip`)
	b.WriteString(backgroundOwnerFilterSQL(&b, provider, "c.owner_user_id", "c.provider_keys"))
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

// BlockProviderKey marks owner's key unusable for background work until until.
// A later block replaces the reason and expiry.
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
			blocked_until = EXCLUDED.blocked_until`,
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
