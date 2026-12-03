// SPDX-License-Identifier: Apache-2.0

// Package recalldb is the Postgres implementation of recall.Store: memory
// CRUD, per-source BM25 and vector search, context expansion, the background
// indexer's working set, summaries, and shared state. Migration 0036 defines
// the base schema; 0078 adds memory versioning, staleness, and the body cap.
package recalldb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// Store implements recall.Store on Postgres. Memory semantics: a tombstoned
// row (deleted_at IS NOT NULL) is never returned and its live-key slot is
// freed for a fresh Put.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a recall.Store backed by pool, which must point at a database
// with the recall schema and memory version columns.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

var _ recall.Store = (*Store)(nil)

// InstalledExtensions reports which of the two recall extensions this database
// actually has. Migration 0036 creates each one only when the server ships it,
// so an install can be missing either: without pg_textsearch there are no bm25
// indexes and no search, without vector the embedding columns are bytea
// placeholders and vector search is unavailable. The daemon probes once at
// startup and degrades by the answer rather than by its config.
func (s *Store) InstalledExtensions(ctx context.Context) (textsearch, vector bool, err error) {
	have, err := s.installedExtensions(ctx, "pg_textsearch", "vector")
	if err != nil {
		return false, false, err
	}
	return have["pg_textsearch"], have["vector"], nil
}

// installedExtensions reports, per NAME, whether this database has it. Each
// name is answered independently against pg_extension, so nothing is
// positional (a caller cannot get the two recall flags crossed) and a name the
// server does not ship answers false rather than erroring; the whole point of
// the probe, and what makes it testable with an extension this repo knows
// nothing about.
func (s *Store) installedExtensions(ctx context.Context, names ...string) (map[string]bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT extname FROM pg_extension WHERE extname = ANY($1)`, names)
	if err != nil {
		return nil, fmt.Errorf("recalldb: read installed extensions: %w", err)
	}
	defer rows.Close()
	have := make(map[string]bool, len(names))
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("recalldb: read installed extensions: %w", err)
		}
		have[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("recalldb: read installed extensions: %w", err)
	}
	return have, nil
}

// sqlb assembles a query while collecting positional bind values; fragments
// appended after earlier args keep their own numbering, so helpers that bind
// (scopeFilter) must be invoked in the same left-to-right order their
// placeholders appear.
type sqlb struct {
	strings.Builder
	args []any
}

// arg binds v and returns its placeholder.
func (b *sqlb) arg(v any) string {
	b.args = append(b.args, v)
	return "$" + strconv.Itoa(len(b.args))
}

// scopeFilter returns the owner predicate for scope, binding the owner id.
// The caller must have rejected !scope.Valid() already; alias "" omits the
// column prefix.
func scopeFilter(b *sqlb, scope recall.Scope, alias, col string) string {
	column := col
	if alias != "" {
		column = alias + "." + col
	}
	if scope.All {
		return "TRUE"
	}
	b.args = append(b.args, scope.OwnerUserID)
	return column + " = $" + strconv.Itoa(len(b.args)) + "::uuid"
}

// nullUUID maps "" to SQL NULL for nullable uuid columns.
func nullUUID(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// kindOf labels a conversation from its origin entrypoint.
func kindOf(originEntrypoint string) string {
	if originEntrypoint == "agent" {
		return "fundi"
	}
	return "claude"
}

// repoBaseSQL renders basename(repo_root) as "" for NULL; the conversation
// table must be aliased c.
const repoBaseSQL = "coalesce(regexp_replace(c.repo_root, '^.*/', ''), '')"

// linkageSQL matches child rows linked to conversation c (Global Constraints,
// with the _/% escapes so c_1:sub cannot match cX1:sub).
const linkageSQL = `ch.conversation_id = c.id
 OR ch.child_id = c.external_ref
 OR c.external_ref LIKE replace(replace(ch.child_id,'_','\_'),'%','\%') || ':%' ESCAPE '\'`

// lastActivitySQL is the newest conversation_message.created_at for c.
const lastActivitySQL = `(SELECT max(m.created_at) FROM conversations.conversation_message m
 WHERE m.conversation_id = c.id)`

// quietIntervalSQL renders recall.QuietPeriod for the stopped/eligibility rules.
var quietIntervalSQL = "interval '" + strconv.FormatInt(int64(recall.QuietPeriod/time.Second), 10) + " seconds'"

// stoppedSQL is the "Stopped" rule verbatim: conversation closed, or a linked
// child exited, or quiet with no live linked child. Evaluates to NULL when
// the conversation has no messages at all; wrap in coalesce where a bool is
// required.
var stoppedSQL = "(c.closed_at IS NOT NULL" +
	" OR EXISTS (SELECT 1 FROM conversations.child ch WHERE (" + linkageSQL + ") AND ch.status = 'exited')" +
	" OR (NOT EXISTS (SELECT 1 FROM conversations.child ch WHERE (" + linkageSQL + ") AND ch.closed_at IS NULL AND ch.status <> 'exited')" +
	" AND " + lastActivitySQL + " < now() - " + quietIntervalSQL + "))"

// pgxRow is the single-row scan surface shared by pgx.Row and pgx.Rows.
type pgxRow interface {
	Scan(dest ...any) error
}

// pgxRows is the multi-row surface of pgx.Rows.
type pgxRows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close()
}

// errNoRows maps a single-row scan miss to recall.ErrNotFound exactly.
func errNoRows(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return recall.ErrNotFound
	}
	return err
}

// parseID validates a uuid id; anything else is simply not a row we have.
func parseID(id string) (string, bool) {
	if _, err := uuid.Parse(id); err != nil {
		return "", false
	}
	return id, true
}

// --- memories ---

const memoryKey = `owner_user_id = $1::uuid AND path = $2::ltree AND deleted_at IS NULL`

const memoryColumns = memoryColumnsBeforeBody + `body` + memoryColumnsAfterBody

const memoryColumnsBeforeBody = `id::text, owner_user_id::text, path::text, `
const memoryColumnsAfterBody = `, meta` + memoryColumnsAfterMeta
const memoryColumnsAfterMeta = `, created_at, updated_at, version, verified_at, valid_until, read_at,
 coalesce(updated_by_child_id, ''), coalesce(updated_by_conversation_id::text, ''), octet_length(body)`

const memoryInsert = `INSERT INTO conversations.memory AS m
 (owner_user_id, path, body, meta, valid_until, verified_at, version,
  updated_by_child_id, updated_by_conversation_id)
 VALUES ($1::uuid, $2::ltree, $3, $4::jsonb, $5, now(), $6, nullif($7, ''), nullif($8, '')::uuid)`

const memoryConflict = ` ON CONFLICT (owner_user_id, path) WHERE deleted_at IS NULL`

// Metadata is compared in its stored JSONB form, not by JSON key ordering or whitespace.
const memoryChanged = `(m.body, m.meta, m.valid_until) IS DISTINCT FROM (excluded.body, excluded.meta, excluded.valid_until)`

const memoryUpsert = memoryInsert + memoryConflict + ` DO UPDATE SET
 body = excluded.body, meta = excluded.meta, valid_until = excluded.valid_until,
 version = CASE WHEN ` + memoryChanged + ` THEN m.version + 1 ELSE m.version END,
 updated_at = CASE WHEN ` + memoryChanged + ` THEN now() ELSE m.updated_at END,
 verified_at = excluded.verified_at,
 updated_by_child_id = CASE WHEN ` + memoryChanged + ` THEN excluded.updated_by_child_id ELSE m.updated_by_child_id END,
 updated_by_conversation_id = CASE WHEN ` + memoryChanged + ` THEN excluded.updated_by_conversation_id ELSE m.updated_by_conversation_id END,
 embedding = CASE WHEN m.body IS DISTINCT FROM excluded.body THEN NULL ELSE m.embedding END,
 embedding_model = CASE WHEN m.body IS DISTINCT FROM excluded.body THEN NULL ELSE m.embedding_model END
 WHERE m.pending_body IS NULL`

func validMemoryKey(owner, path string) error {
	if owner == "" {
		return recall.ErrNoOwner
	}
	err := recall.ValidWritePath(path)
	if err != nil && !legacyChildKey(path) {
		return err
	}
	return nil
}

// Existing child entries with noncanonical child IDs are addressable, but
// cannot be created or used as new destinations.
func legacyChildKey(path string) bool {
	return strings.HasPrefix(path, "child.") && strings.Count(path, ".") >= 2 && recall.Leaf(path) != "auto-load" && recall.ValidPath(path) == nil
}

// Only writable keys reach the domain classifier. Addressable child entries
// outside the write grammar are ordinary and cannot match a protected root.
func memoryClass(path string) recall.KeyClass {
	if recall.ValidWritePath(path) == nil {
		return recall.ClassifyKey(path)
	}
	if legacyChildKey(path) {
		return recall.KeyOrdinary
	}
	return recall.KeyReserved
}

func checkMemorySize(n int) error {
	if n > recall.MemoryBodyMaxBytes {
		return fmt.Errorf("%w: %d bytes exceeds %d; store a short description and point at the full document with meta.ref", recall.ErrBodyTooLarge, n, recall.MemoryBodyMaxBytes)
	}
	return nil
}

type memoryQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func writeMemory(ctx context.Context, db memoryQuerier, query, owner string, m recall.Memory, w recall.Writer) (recall.Memory, error) {
	if err := checkMemorySize(len(m.Body)); err != nil {
		return recall.Memory{}, err
	}
	if len(m.Meta) == 0 {
		m.Meta = []byte("{}")
	}
	out, err := scanMemory(db.QueryRow(ctx, query+` RETURNING `+memoryColumns+`, coalesce(old.version = new.version, false)`,
		owner, m.Path, m.Body, m.Meta, m.ValidUntil, m.Version, w.ChildID, w.ConversationID), true)
	// This upsert can return zero rows only when its conflict predicate
	// refuses an actual pending row, even on a stale missing-row snapshot.
	if query == memoryUpsert && errors.Is(err, recall.ErrNotFound) {
		return recall.Memory{}, recall.ErrPendingLocked
	}
	return out, mapMemoryWriteError(err)
}

func mapMemoryWriteError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case pgErr.Code == "23505" && pgErr.ConstraintName == "memory_live_key":
			return recall.ErrExists
		case pgErr.Code == "23514" && pgErr.ConstraintName == "memory_instruction_no_expiry":
			return recall.ErrInvalidInstruction
		case pgErr.Code == "23514" && pgErr.ConstraintName == "memory_shared_reserved":
			return recall.ErrReservedPath
		}
	}
	return err
}

func (s *Store) memoryTx(ctx context.Context, fn func(pgx.Tx) (recall.Memory, error)) (recall.Memory, error) {
	tx, err := tasksdb.BeginNamespaceWrite(ctx, s.pool)
	if err != nil {
		return recall.Memory{}, err
	}
	defer func() {
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), memoryNamespaceWait)
		defer cancel()
		_ = tx.Rollback(rollback)
	}()
	out, err := fn(tx)
	if err != nil {
		return recall.Memory{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return recall.Memory{}, err
	}
	return out, nil
}

// GetMemory reads a live memory and refreshes its read timestamp if stale.
func (s *Store) GetMemory(ctx context.Context, owner, path string) (recall.Memory, error) {
	return s.memoryAtKey(ctx, true, owner, path)
}

// InspectMemory reads a live memory without updating it.
func (s *Store) InspectMemory(ctx context.Context, owner, path string) (recall.Memory, error) {
	return s.memoryAtKey(ctx, false, owner, path)
}

func (s *Store) memoryAtKey(ctx context.Context, bump bool, owner, path string) (recall.Memory, error) {
	if err := validMemoryKey(owner, path); err != nil {
		return recall.Memory{}, err
	}
	a, err := memoryReadActor(ctx, owner)
	if err != nil {
		return recall.Memory{}, err
	}
	switch memoryClass(path) {
	case recall.KeyReserved:
		return recall.Memory{}, recall.ErrReservedPath
	case recall.KeyAnchor:
		if !a.NamedHuman() {
			return recall.Memory{}, recall.ErrProtectedMemory
		}
	case recall.KeyInstruction:
		if agentInstruction(ctx, path) {
			return s.readEffectiveInstruction(ctx, bump, owner, path)
		}
		return s.readMemory(ctx, bump, memoryKey+` AND published`, owner, path)
	}
	return s.readMemory(ctx, bump, memoryKey, owner, path)
}

// MemoryByID reads a live memory by ID and refreshes its read timestamp if stale.
func (s *Store) MemoryByID(ctx context.Context, owner, id string) (recall.Memory, error) {
	return s.memoryAtID(ctx, true, owner, id)
}

// InspectMemoryByID reads a live memory by ID without updating it.
func (s *Store) InspectMemoryByID(ctx context.Context, owner, id string) (recall.Memory, error) {
	return s.memoryAtID(ctx, false, owner, id)
}

func (s *Store) memoryAtID(ctx context.Context, bump bool, owner, id string) (recall.Memory, error) {
	a, err := memoryReadActor(ctx, owner)
	if err != nil {
		return recall.Memory{}, err
	}
	uid, ok := parseID(id)
	if !ok {
		return recall.Memory{}, recall.ErrNotFound
	}
	where := `owner_user_id = $1::uuid AND id = $2::uuid AND deleted_at IS NULL AND (published OR pending_body IS NULL)
	 AND NOT (path <@ 'shared'::ltree)`
	where += memoryAnchorFilter(a.NamedHuman())
	return s.readMemory(ctx, bump, where, owner, uid)
}

func (s *Store) readMemory(ctx context.Context, bump bool, where string, args ...any) (recall.Memory, error) {
	if !bump {
		return scanMemory(s.pool.QueryRow(ctx, `SELECT `+memoryColumns+` FROM conversations.memory WHERE `+where, args...))
	}
	// The SELECT sees the statement snapshot. Use RETURNING, not that snapshot,
	// for any row whose read_at was changed by this statement.
	return scanMemory(s.pool.QueryRow(ctx, `WITH bumped AS (
  UPDATE conversations.memory SET read_at = now() WHERE `+where+`
   AND pending_body IS NULL AND (read_at IS NULL OR read_at < now() - interval '1 hour') RETURNING *
 ) SELECT `+memoryColumns+` FROM bumped
 UNION ALL SELECT `+memoryColumns+` FROM conversations.memory WHERE `+where+`
 AND NOT EXISTS (SELECT 1 FROM bumped)`, args...))
}

func memorySubtree(owner, prefix string, depth int) *sqlb {
	b := new(sqlb)
	b.WriteString(subtreePredicate(b, "path", owner, prefix, depth) + ` AND deleted_at IS NULL`)
	return b
}

func visibleMemorySubtree(owner, prefix string, depth int, showAnchors bool) *sqlb {
	b := memorySubtree(owner, prefix, depth)
	b.WriteString(memoryAnchorFilter(showAnchors))
	return b
}

// subtreePredicate uses a SQL identifier supplied by the caller, never user input.
func subtreePredicate(b *sqlb, column, owner, prefix string, depth int) string {
	where := `owner_user_id = ` + b.arg(owner) + `::uuid`
	rootLevel := "0"
	if prefix != "" {
		path := b.arg(prefix) + `::ltree`
		where += ` AND ` + column + ` <@ ` + path
		rootLevel = `nlevel(` + path + `)`
	}
	if depth > 0 {
		where += ` AND nlevel(` + column + `) <= ` + rootLevel + ` + ` + b.arg(int64(depth)) + `::bigint`
	}
	return where
}

// pathSources projects each source in the same namespace without joining rows
// on path: multiple memories and tasks at one path must not multiply counts.
func pathSources(b *sqlb, owner, prefix string) string {
	return `(SELECT path, updated_at, id, false AS is_task FROM conversations.memory WHERE ` + b.String() + `
		UNION ALL SELECT scope, updated_at, id, true FROM conversations.tasks WHERE ` + subtreePredicate(b, "scope", owner, prefix, 0) + `) AS entries`
}

// pathNodes expands only the requested levels. Deeper entries still contribute
// to the subtree counts of the returned nodes.
func pathNodes(b *sqlb, sources, prefix string, depth int) string {
	start := "1"
	if prefix != "" {
		start = `nlevel(` + b.arg(prefix) + `::ltree) + 1`
	}
	end := "nlevel(path)"
	if depth > 0 {
		end = `least(nlevel(path), ` + start + ` - 1 + ` + b.arg(int64(depth)) + `::bigint)`
	}
	return sources + ` CROSS JOIN LATERAL generate_series(` + start + `, ` + end + `) AS levels(n)
        CROSS JOIN LATERAL (SELECT subpath(entries.path, 0, n::integer) AS node) AS nodes`
}

// MemoryPaths counts visible live memories and task rows at or below each node.
func (s *Store) MemoryPaths(ctx context.Context, owner, prefix string, depth int) ([]recall.PathCount, error) {
	a, err := memoryReadActor(ctx, owner)
	if err != nil {
		return nil, err
	}
	if prefix != "" {
		if err := recall.ValidPath(prefix); err != nil {
			return nil, err
		}
	}
	b := visibleMemorySubtree(owner, prefix, 0, a.NamedHuman())
	nodes := pathNodes(b, pathSources(b, owner, prefix), prefix, depth)
	rows, err := s.pool.Query(ctx, `SELECT node::text, bool_or(NOT is_task AND path = node), count(*) FILTER (WHERE NOT is_task), count(*) FILTER (WHERE is_task), max(updated_at)
		FROM `+nodes+` GROUP BY node ORDER BY node`, b.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.PathCount
	for rows.Next() {
		var p recall.PathCount
		if err := rows.Scan(&p.Path, &p.Memory, &p.Memories, &p.Tasks, &p.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func scanMemory(row pgxRow, write ...bool) (recall.Memory, error) {
	var m recall.Memory
	dest := memoryScanDest(&m)
	if len(write) != 0 && write[0] {
		dest = append(dest, &m.Unchanged)
	}
	if err := row.Scan(dest...); err != nil {
		return recall.Memory{}, errNoRows(err)
	}
	return m, nil
}

func memoryScanDest(m *recall.Memory) []any {
	return []any{&m.ID, &m.OwnerUserID, &m.Path, &m.Body, &m.Meta, &m.CreatedAt, &m.UpdatedAt,
		&m.Version, &m.VerifiedAt, &m.ValidUntil, &m.ReadAt, &m.UpdatedByChildID, &m.UpdatedByConversationID, &m.Size}
}

// --- context expansion ---

// Conversation reads one conversation's metadata under scope.
func (s *Store) Conversation(ctx context.Context, scope recall.Scope, conversationID string) (recall.ConversationMeta, error) {
	if !scope.Valid() {
		return recall.ConversationMeta{}, recall.ErrInvalidScope
	}
	uid, ok := parseID(conversationID)
	if !ok {
		return recall.ConversationMeta{}, recall.ErrNotFound
	}
	var b sqlb
	b.WriteString(`SELECT c.id::text, coalesce(c.owner_user_id::text, ''), coalesce(c.name, ''), ` + repoBaseSQL + `, c.origin_entrypoint,
			c.created_at, c.updated_at,
			(SELECT max(m.ordinal) FROM conversations.conversation_message m WHERE m.conversation_id = c.id),
			` + lastActivitySQL + `,
			coalesce(` + stoppedSQL + `, false)
		FROM conversations.conversation c
		WHERE c.id = ` + b.arg(uid) + `::uuid AND ` + scopeFilter(&b, scope, "c", "owner_user_id"))
	c, err := scanConversationMeta(s.pool.QueryRow(ctx, b.String(), b.args...))
	if err != nil {
		return recall.ConversationMeta{}, errNoRows(err)
	}
	return c, nil
}

// Messages reads a conversation's messages in [fromOrdinal, toOrdinal]; a
// negative toOrdinal is unbounded.
func (s *Store) Messages(ctx context.Context, scope recall.Scope, conversationID string, fromOrdinal, toOrdinal int) ([]recall.Message, error) {
	if !scope.Valid() {
		return nil, recall.ErrInvalidScope
	}
	uid, ok := parseID(conversationID)
	if !ok {
		return nil, recall.ErrNotFound
	}
	var b sqlb
	b.WriteString(`SELECT m.ordinal, m.role, coalesce(m.kind, ''), m.content, m.created_at
		FROM conversations.conversation_message m
		JOIN conversations.conversation c ON c.id = m.conversation_id
		WHERE m.conversation_id = ` + b.arg(uid) + `::uuid AND m.ordinal >= ` + b.arg(fromOrdinal))
	if toOrdinal >= 0 {
		b.WriteString(` AND m.ordinal <= ` + b.arg(toOrdinal))
	}
	b.WriteString(` AND ` + scopeFilter(&b, scope, "c", "owner_user_id") + ` ORDER BY m.ordinal`)
	rows, err := s.pool.Query(ctx, b.String(), b.args...)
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

// Window reads one window under scope.
func (s *Store) Window(ctx context.Context, scope recall.Scope, id string) (recall.Window, error) {
	if !scope.Valid() {
		return recall.Window{}, recall.ErrInvalidScope
	}
	uid, ok := parseID(id)
	if !ok {
		return recall.Window{}, recall.ErrNotFound
	}
	var b sqlb
	b.WriteString(`SELECT w.id::text, w.conversation_id::text, coalesce(w.owner_user_id::text, ''), w.seq, w.ordinal_from, w.ordinal_to,
			w.text, w.sealed, w.extractor_version
		FROM conversations.conversation_window w
		JOIN conversations.conversation c ON c.id = w.conversation_id
		WHERE w.id = ` + b.arg(uid) + `::uuid AND ` + scopeFilter(&b, scope, "w", "owner_user_id"))
	var w recall.Window
	var sealed bool
	err := s.pool.QueryRow(ctx, b.String(), b.args...).
		Scan(&w.ID, &w.ConversationID, &w.OwnerUserID, &w.Seq, &w.OrdinalFrom, &w.OrdinalTo, &w.Text, &sealed, &w.ExtractorVersion)
	if err != nil {
		return recall.Window{}, errNoRows(err)
	}
	w.Sealed = sealed
	return w, nil
}

// Summary reads one summary under scope.
func (s *Store) Summary(ctx context.Context, scope recall.Scope, id string) (recall.Summary, error) {
	if !scope.Valid() {
		return recall.Summary{}, recall.ErrInvalidScope
	}
	uid, ok := parseID(id)
	if !ok {
		return recall.Summary{}, recall.ErrNotFound
	}
	var b sqlb
	b.WriteString(`SELECT s.id::text, s.conversation_id::text, coalesce(s.owner_user_id::text, ''), s.level, s.seq, s.ordinal_from, s.ordinal_to,
			s.title, s.summary, s.prompt_version, s.model, s.input_tokens, s.output_tokens, s.total_cost_usd, s.created_at
		FROM conversations.conversation_summary s
		JOIN conversations.conversation c ON c.id = s.conversation_id
		WHERE s.id = ` + b.arg(uid) + `::uuid AND ` + scopeFilter(&b, scope, "s", "owner_user_id"))
	var sm recall.Summary
	err := s.pool.QueryRow(ctx, b.String(), b.args...).
		Scan(&sm.ID, &sm.ConversationID, &sm.OwnerUserID, &sm.Level, &sm.Seq, &sm.OrdinalFrom, &sm.OrdinalTo,
			&sm.Title, &sm.Summary, &sm.PromptVersion, &sm.Model, &sm.InputTokens, &sm.OutputTokens, &sm.TotalCostUSD, &sm.CreatedAt)
	if err != nil {
		return recall.Summary{}, errNoRows(err)
	}
	return sm, nil
}

func scanMessage(row pgxRow) (recall.Message, error) {
	var m recall.Message
	var content []byte
	if err := row.Scan(&m.Ordinal, &m.Role, &m.Kind, &content, &m.CreatedAt); err != nil {
		return recall.Message{}, err
	}
	// pgx clones into a *[]byte target, so content is already this row's own.
	m.Content = content
	return m, nil
}

// scanConversationMeta fills ConversationMeta from the shape Conversation and
// ExtractCursors select.
func scanConversationMeta(row pgxRow) (recall.ConversationMeta, error) {
	var c recall.ConversationMeta
	var repo, entrypoint string
	var maxOrdinal sql.NullInt64
	var lastAt sql.NullTime
	var updatedAt time.Time // selected for ordering, not part of the meta
	if err := row.Scan(&c.ID, &c.OwnerUserID, &c.Name, &repo, &entrypoint, &c.CreatedAt, &updatedAt,
		&maxOrdinal, &lastAt, &c.Stopped); err != nil {
		return recall.ConversationMeta{}, err
	}
	c.Repo = repo
	c.Kind = kindOf(entrypoint)
	c.MaxOrdinal = int(maxOrdinal.Int64)
	c.LastAt = lastAt.Time
	return c, nil
}

// --- state + coordination ---

func (s *Store) GetState(ctx context.Context, key string) (string, bool, error) {
	var value string
	err := s.pool.QueryRow(ctx,
		`SELECT value FROM conversations.recall_state WHERE key = $1`, key).
		Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

func (s *Store) SetState(ctx context.Context, key, value string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO conversations.recall_state (key, value)
		VALUES ($1, $2) ON CONFLICT (key)
		DO UPDATE SET value = EXCLUDED.value, updated_at = now()`, key, value)
	return err
}

func (s *Store) AddState(ctx context.Context, key string, delta float64) error {
	// Numeric add keeps decimal precision; the stored text round-trips through
	// GetState and Status's ParseFloat.
	_, err := s.pool.Exec(ctx, `INSERT INTO conversations.recall_state (key, value)
		VALUES ($1, (0::numeric + $2::numeric)::text) ON CONFLICT (key)
		DO UPDATE SET value = (coalesce(conversations.recall_state.value, '0')::numeric + $2::numeric)::text,
		              updated_at = now()`, key, delta)
	return err
}

// TryLock holds the recall indexer advisory lock for the worker's life. The
// lock lives on one dedicated pool connection; release unlocks, then returns
// the connection.
func (s *Store) TryLock(ctx context.Context) (release func(), ok bool, err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, false, err
	}
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('rafiki.recall.indexer'))`).Scan(&locked); err != nil {
		conn.Release()
		return nil, false, err
	}
	if !locked {
		conn.Release()
		return nil, false, nil
	}
	return func() {
		// The unlock must run even when the caller's ctx is already done.
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(hashtext('rafiki.recall.indexer'))`)
		conn.Release()
	}, true, nil
}

// Status reports index state. EmbeddingModel stays empty: the daemon fills it
// from its configured embedder.
func (s *Store) Status(ctx context.Context) (recall.Status, error) {
	var st recall.Status
	var backfillSince sql.NullString
	err := s.pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM conversations.conversation c WHERE c.origin_entrypoint <> ALL($1)),
			(SELECT count(*) FROM conversations.conversation_window),
			(SELECT count(*) FROM conversations.conversation_window w
			   JOIN conversations.conversation c ON c.id = w.conversation_id
			   WHERE w.embedding IS NULL AND NOT c.derived_skip),
			(SELECT count(*) FROM conversations.conversation_summary),
			(SELECT count(*) FROM conversations.conversation_summary s
			   JOIN conversations.conversation c ON c.id = s.conversation_id
			   WHERE s.embedding IS NULL AND NOT c.derived_skip),
			(SELECT count(*) FROM conversations.memory WHERE deleted_at IS NULL),
			(SELECT coalesce(sum(total_cost_usd), 0) FROM conversations.conversation_summary),
			(SELECT value FROM conversations.recall_state WHERE key = 'backfill_since')`,
		recall.ExcludedEntrypoints,
	).Scan(&st.Conversations, &st.Windows, &st.WindowsUnembedded, &st.Summaries, &st.SummariesPending,
		&st.Memories, &st.SummaryCostUSD, &backfillSince)
	if err != nil {
		return recall.Status{}, err
	}
	if backfillSince.Valid {
		if t, perr := time.Parse(time.RFC3339, strings.TrimSpace(backfillSince.String)); perr == nil {
			st.BackfillSince = &t
		}
	}
	st.BackfillBudgetUSD = stateFloat(ctx, s.pool, "backfill_budget_usd")
	st.BackfillSpentUSD = stateFloat(ctx, s.pool, "backfill_spent_usd")
	return st, nil
}

func stateFloat(ctx context.Context, pool *pgxpool.Pool, key string) float64 {
	var value sql.NullString
	if err := pool.QueryRow(ctx, `SELECT value FROM conversations.recall_state WHERE key = $1`, key).Scan(&value); err != nil || !value.Valid {
		return 0
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(value.String), 64)
	if err != nil {
		return 0
	}
	return f
}

// indexHash names a vector index for one (model, dims) pair.
func indexHash(model string, dims int) string {
	sum := sha256.Sum256([]byte(model + ":" + strconv.Itoa(dims)))
	return hex.EncodeToString(sum[:])[:10]
}
