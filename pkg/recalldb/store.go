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
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/recall"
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
// server does not ship answers false rather than erroring — the whole point of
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

const memoryKey = `owner_user_id = $1::uuid AND path = $2::ltree AND name = $3 AND deleted_at IS NULL`

const memoryColumns = memoryColumnsBeforeBody + `body` + memoryColumnsAfterBody

const memoryColumnsBeforeBody = `id::text, owner_user_id::text, path::text, name, `
const memoryColumnsAfterBody = `, meta` + memoryColumnsAfterMeta
const memoryColumnsAfterMeta = `, created_at, updated_at, version, verified_at, valid_until, read_at,
 coalesce(updated_by_child_id, ''), coalesce(updated_by_conversation_id::text, ''), octet_length(body)`

const memoryInsert = `INSERT INTO conversations.memory AS m
 (owner_user_id, path, name, body, meta, valid_until, verified_at, version,
  updated_by_child_id, updated_by_conversation_id)
 VALUES ($1::uuid, $2::ltree, $3, $4, $5::jsonb, $6, now(), $7, nullif($8, ''), nullif($9, '')::uuid)`

const memoryConflict = ` ON CONFLICT (owner_user_id, path, name) WHERE deleted_at IS NULL`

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
 embedding_model = CASE WHEN m.body IS DISTINCT FROM excluded.body THEN NULL ELSE m.embedding_model END`

func validMemoryKey(owner, path, name string) error {
	if owner == "" {
		return recall.ErrNoOwner
	}
	if err := recall.ValidPath(path); err != nil {
		return err
	}
	return recall.ValidName(name)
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
		owner, m.Path, m.Name, m.Body, m.Meta, m.ValidUntil, m.Version, w.ChildID, w.ConversationID), true)
	return out, mapMemoryWriteError(err)
}

func mapMemoryWriteError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case pgErr.Code == "23505" && pgErr.ConstraintName == "memory_live_key":
			return recall.ErrExists
		case pgErr.Code == "23514" && pgErr.ConstraintName == "memory_shared_reserved":
			return recall.ErrReservedPath
		}
	}
	return err
}

func lockMemory(ctx context.Context, tx pgx.Tx, owner, path, name string) (recall.Memory, error) {
	return scanMemory(tx.QueryRow(ctx, `SELECT `+memoryColumns+` FROM conversations.memory WHERE `+memoryKey+` FOR UPDATE`, owner, path, name))
}

func (s *Store) memoryTx(ctx context.Context, fn func(pgx.Tx) (recall.Memory, error)) (recall.Memory, error) {
	var out recall.Memory
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var err error
		out, err = fn(tx)
		return err
	})
	if err != nil {
		return recall.Memory{}, err
	}
	return out, nil
}

// PutMemory writes on the live key, optionally checking the locked row's ID and version.
func (s *Store) PutMemory(ctx context.Context, owner string, m recall.Memory, o recall.PutOpts) (recall.Memory, error) {
	if err := validMemoryKey(owner, m.Path, m.Name); err != nil {
		return recall.Memory{}, err
	}
	if err := checkMemorySize(len(m.Body)); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(m.Path); err != nil {
		return recall.Memory{}, err
	}
	var expected uuid.UUID
	if o.ExpectMemoryID != nil {
		var err error
		expected, err = uuid.Parse(*o.ExpectMemoryID)
		if err != nil {
			return recall.Memory{}, recall.ErrMemoryID
		}
	}
	m.Version = 1
	if o.ExpectVersion == nil && o.ExpectMemoryID == nil {
		return writeMemory(ctx, s.pool, memoryUpsert, owner, m, o.Writer)
	}
	return s.memoryTx(ctx, func(tx pgx.Tx) (recall.Memory, error) {
		current, err := lockMemory(ctx, tx, owner, m.Path, m.Name)
		missing := errors.Is(err, recall.ErrNotFound)
		if err != nil && !missing {
			return recall.Memory{}, err
		}
		if o.ExpectMemoryID != nil && (missing || current.ID != expected.String()) {
			return recall.Memory{}, recall.ErrMemoryIDMismatch
		}
		if o.ExpectVersion == nil {
			return writeMemory(ctx, tx, memoryUpsert, owner, m, o.Writer)
		}
		want := *o.ExpectVersion
		if want == 0 {
			if !missing {
				return recall.Memory{}, recall.ErrExists
			}
			return writeMemory(ctx, tx, memoryInsert, owner, m, o.Writer)
		}
		if missing || current.Version != want {
			return recall.Memory{}, fmt.Errorf("%w: have %d, want %d", recall.ErrVersionMismatch, current.Version, want)
		}
		return writeMemory(ctx, tx, memoryUpsert, owner, m, o.Writer)
	})
}

// EditMemory replaces one exact match in the locked live memory.
func (s *Store) EditMemory(ctx context.Context, owner, path, name, oldString, newString string, w recall.Writer) (recall.Memory, error) {
	if err := validMemoryKey(owner, path, name); err != nil {
		return recall.Memory{}, err
	}
	return s.memoryTx(ctx, func(tx pgx.Tx) (recall.Memory, error) {
		m, err := lockMemory(ctx, tx, owner, path, name)
		if err != nil {
			return recall.Memory{}, err
		}
		if oldString == "" {
			return recall.Memory{}, recall.ErrEditEmptyMatch
		}
		first := strings.Index(m.Body, oldString)
		if first < 0 {
			return recall.Memory{}, recall.ErrEditNoMatch
		}
		if strings.Contains(m.Body[first+1:], oldString) {
			return recall.Memory{}, recall.ErrEditAmbiguous
		}
		if oldString == newString {
			return recall.Memory{}, recall.ErrEditNoop
		}
		if err := checkMemorySize(len(m.Body) - len(oldString) + len(newString)); err != nil {
			return recall.Memory{}, err
		}
		m.Body = m.Body[:first] + newString + m.Body[first+len(oldString):]
		return writeMemory(ctx, tx, memoryUpsert, owner, m, w)
	})
}

// AppendMemory appends to the locked memory, or makes a new one when absent.
func (s *Store) AppendMemory(ctx context.Context, owner, path, name, text string, w recall.Writer) (recall.Memory, error) {
	if err := validMemoryKey(owner, path, name); err != nil {
		return recall.Memory{}, err
	}
	return s.memoryTx(ctx, func(tx pgx.Tx) (recall.Memory, error) {
		for {
			m, err := lockMemory(ctx, tx, owner, path, name)
			if errors.Is(err, recall.ErrNotFound) {
				if err := recall.ValidWritePath(path); err != nil {
					return recall.Memory{}, err
				}
				m = recall.Memory{Path: path, Name: name, Body: text, Version: 1}
				out, err := writeMemory(ctx, tx, memoryInsert+memoryConflict+` DO NOTHING`, owner, m, w)
				if errors.Is(err, recall.ErrNotFound) {
					// A concurrent insert chose the live row. Lock it on a fresh snapshot.
					continue
				}
				return out, err
			}
			if err != nil {
				return recall.Memory{}, err
			}
			separator := ""
			if !strings.HasSuffix(m.Body, "\n") {
				separator = "\n"
			}
			if err := checkMemorySize(len(m.Body) + len(separator) + len(text)); err != nil {
				return recall.Memory{}, err
			}
			m.Body += separator + text
			return writeMemory(ctx, tx, memoryUpsert, owner, m, w)
		}
	})
}

// VerifyMemory confirms a live memory without changing its version or writer.
func (s *Store) VerifyMemory(ctx context.Context, owner, path, name string) (recall.Memory, error) {
	if err := validMemoryKey(owner, path, name); err != nil {
		return recall.Memory{}, err
	}
	return scanMemory(s.pool.QueryRow(ctx, `UPDATE conversations.memory SET verified_at = now() WHERE `+memoryKey+` RETURNING `+memoryColumns, owner, path, name))
}

// GetMemory reads a live memory and refreshes its read timestamp if stale.
func (s *Store) GetMemory(ctx context.Context, owner, path, name string) (recall.Memory, error) {
	return s.memoryAtKey(ctx, true, owner, path, name)
}

// InspectMemory reads a live memory without updating it.
func (s *Store) InspectMemory(ctx context.Context, owner, path, name string) (recall.Memory, error) {
	return s.memoryAtKey(ctx, false, owner, path, name)
}

func (s *Store) memoryAtKey(ctx context.Context, bump bool, owner, path, name string) (recall.Memory, error) {
	if err := validMemoryKey(owner, path, name); err != nil {
		return recall.Memory{}, err
	}
	return s.readMemory(ctx, bump, memoryKey, owner, path, name)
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
	if owner == "" {
		return recall.Memory{}, recall.ErrNoOwner
	}
	uid, ok := parseID(id)
	if !ok {
		return recall.Memory{}, recall.ErrNotFound
	}
	return s.readMemory(ctx, bump, `owner_user_id = $1::uuid AND id = $2::uuid AND deleted_at IS NULL`, owner, uid)
}

func (s *Store) readMemory(ctx context.Context, bump bool, where string, args ...any) (recall.Memory, error) {
	if !bump {
		return scanMemory(s.pool.QueryRow(ctx, `SELECT `+memoryColumns+` FROM conversations.memory WHERE `+where, args...))
	}
	// The SELECT sees the statement snapshot. Use RETURNING, not that snapshot,
	// for any row whose read_at was changed by this statement.
	return scanMemory(s.pool.QueryRow(ctx, `WITH bumped AS (
  UPDATE conversations.memory SET read_at = now() WHERE `+where+`
   AND (read_at IS NULL OR read_at < now() - interval '1 hour') RETURNING *
 ) SELECT `+memoryColumns+` FROM bumped
 UNION ALL SELECT `+memoryColumns+` FROM conversations.memory WHERE `+where+`
 AND NOT EXISTS (SELECT 1 FROM bumped)`, args...))
}

func memorySubtree(owner, prefix string, depth int) *sqlb {
	b := new(sqlb)
	b.WriteString(subtreePredicate(b, "path", owner, prefix, depth) + ` AND deleted_at IS NULL`)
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
func pathSources(b *sqlb, owner, prefix string, depth int) string {
	return `(SELECT path, updated_at, id, false AS is_task FROM conversations.memory WHERE ` + b.String() + `
		UNION ALL SELECT scope, updated_at, id, true FROM conversations.tasks WHERE ` + subtreePredicate(b, "scope", owner, prefix, depth) + `) AS entries`
}

// MemoryPaths counts live memories and task rows on each stored path under prefix.
func (s *Store) MemoryPaths(ctx context.Context, owner, prefix string, depth int) ([]recall.PathCount, error) {
	if owner == "" {
		return nil, recall.ErrNoOwner
	}
	if prefix != "" {
		if err := recall.ValidPath(prefix); err != nil {
			return nil, err
		}
	}
	b := memorySubtree(owner, prefix, depth)
	sources := pathSources(b, owner, prefix, depth)
	rows, err := s.pool.Query(ctx, `SELECT path::text, count(*) FILTER (WHERE NOT is_task), count(*) FILTER (WHERE is_task), max(updated_at)
		FROM `+sources+` GROUP BY path ORDER BY entries.path`, b.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.PathCount
	for rows.Next() {
		var p recall.PathCount
		if err := rows.Scan(&p.Path, &p.Memories, &p.Tasks, &p.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// MoveMemory tombstones the source and inserts a new live row atomically.
func (s *Store) MoveMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w recall.Writer, expectSourceID *string) (recall.Memory, error) {
	return s.transferMemory(ctx, owner, fromPath, fromName, toPath, toName, w, true, expectSourceID)
}

// CopyMemory inserts a new live row without changing the source.
func (s *Store) CopyMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w recall.Writer) (recall.Memory, error) {
	return s.transferMemory(ctx, owner, fromPath, fromName, toPath, toName, w, false, nil)
}

func (s *Store) transferMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w recall.Writer, move bool, expectSourceID *string) (recall.Memory, error) {
	if err := validMemoryKey(owner, fromPath, fromName); err != nil {
		return recall.Memory{}, err
	}
	if err := validMemoryKey(owner, toPath, toName); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(toPath); err != nil {
		return recall.Memory{}, err
	}
	var expected uuid.UUID
	if expectSourceID != nil {
		var err error
		expected, err = uuid.Parse(*expectSourceID)
		if err != nil {
			return recall.Memory{}, recall.ErrSourceID
		}
	}
	return s.memoryTx(ctx, func(tx pgx.Tx) (recall.Memory, error) {
		src, err := lockMemory(ctx, tx, owner, fromPath, fromName)
		if expectSourceID != nil && (errors.Is(err, recall.ErrNotFound) || (err == nil && src.ID != expected.String())) {
			return recall.Memory{}, recall.ErrSourceMismatch
		}
		if err != nil {
			return recall.Memory{}, err
		}
		version := src.Version
		src.Path, src.Name, src.Version = toPath, toName, 1
		if move {
			src.Version = version + 1
		}
		// Insert first so an occupied target (including the source key) always
		// conflicts. Both changes only become visible when the transaction commits.
		out, err := writeMemory(ctx, tx, memoryInsert, owner, src, w)
		if err != nil {
			return recall.Memory{}, err
		}
		if move {
			if _, err := tx.Exec(ctx, `UPDATE conversations.memory SET deleted_at = now() WHERE id = $1::uuid`, src.ID); err != nil {
				return recall.Memory{}, err
			}
		}
		return out, nil
	})
}

// DeleteMemory tombstones the live row; zero rows affected is not found.
func (s *Store) DeleteMemory(ctx context.Context, owner, path, name string) error {
	if err := validMemoryKey(owner, path, name); err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `UPDATE conversations.memory SET deleted_at = now() WHERE `+memoryKey, owner, path, name)
	if err == nil && tag.RowsAffected() == 0 {
		return recall.ErrNotFound
	}
	return err
}

// DeleteMemoryTree counts and tombstones the same live, owner-scoped subtree.
func (s *Store) DeleteMemoryTree(ctx context.Context, owner, path string, expectCount *int32) (recall.DeleteTreeResult, error) {
	if expectCount == nil || *expectCount < 0 {
		return recall.DeleteTreeResult{}, recall.ErrExpectedCount
	}
	if owner == "" {
		return recall.DeleteTreeResult{}, recall.ErrNoOwner
	}
	if err := recall.ValidPath(path); err != nil {
		return recall.DeleteTreeResult{}, err
	}
	// Lock and count exact IDs. A later insert is outside the confirmation and
	// must not be picked up by a fresh subtree predicate during the update.
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return recall.DeleteTreeResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	b := memorySubtree(owner, path, 0)
	rows, err := tx.Query(ctx, `SELECT id FROM conversations.memory WHERE `+b.String()+` ORDER BY id FOR UPDATE`, b.args...)
	if err != nil {
		return recall.DeleteTreeResult{}, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[pgtype.UUID])
	if err != nil {
		return recall.DeleteTreeResult{}, err
	}
	count := int64(len(ids))
	if count != int64(*expectCount) {
		return recall.DeleteTreeResult{ActualCount: &count}, nil
	}
	if count > 0 {
		tag, err := tx.Exec(ctx, `UPDATE conversations.memory SET deleted_at = now()
 WHERE owner_user_id = $1::uuid AND deleted_at IS NULL AND id = ANY($2::uuid[])`, owner, ids)
		if err != nil {
			return recall.DeleteTreeResult{}, err
		}
		if tag.RowsAffected() != count {
			return recall.DeleteTreeResult{}, fmt.Errorf("subtree delete matched %d locked rows but updated %d", count, tag.RowsAffected())
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return recall.DeleteTreeResult{}, err
	}
	return recall.DeleteTreeResult{Deleted: int32(count)}, nil
}

// DeleteMemoriesByID tombstones only the owner's live rows among ids.
// Malformed and unknown IDs are ignored.
func (s *Store) DeleteMemoriesByID(ctx context.Context, owner string, ids []string) ([]recall.MemoryKey, error) {
	if owner == "" {
		return nil, recall.ErrNoOwner
	}
	valid := make([]string, 0, len(ids))
	for _, id := range ids {
		if parsed, err := uuid.Parse(id); err == nil {
			valid = append(valid, parsed.String())
		}
	}
	if len(valid) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `UPDATE conversations.memory SET deleted_at = now()
 WHERE owner_user_id = $1::uuid AND deleted_at IS NULL AND id = ANY($2::text[]::uuid[])
 RETURNING path::text, name`, owner, valid)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[recall.MemoryKey])
}

func scanMemory(row pgxRow, write ...bool) (recall.Memory, error) {
	var m recall.Memory
	dest := []any{&m.ID, &m.OwnerUserID, &m.Path, &m.Name, &m.Body, &m.Meta, &m.CreatedAt, &m.UpdatedAt,
		&m.Version, &m.VerifiedAt, &m.ValidUntil, &m.ReadAt, &m.UpdatedByChildID, &m.UpdatedByConversationID, &m.Size}
	if len(write) != 0 && write[0] {
		dest = append(dest, &m.Unchanged)
	}
	if err := row.Scan(dest...); err != nil {
		return recall.Memory{}, errNoRows(err)
	}
	return m, nil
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
