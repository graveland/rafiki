// SPDX-License-Identifier: Apache-2.0

// Package mcpdefsdb is the Postgres store for per-user MCP server definitions
// and their cached tool lists. It is the only package that touches pgx on the
// definitions path; pkg/mcpdefs holds the pgx-free domain types and rules.
//
// The tables hold no secret: header and env values carry {secret:name.field}
// references, resolved by the daemon when it connects. No method here returns
// a resolved value.
package mcpdefsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/mcpdefs"
)

var (
	// ErrNotFound says no live definition has that owner and name.
	ErrNotFound = errors.New("mcpdefsdb: MCP definition not found")
	// ErrNameTaken says another live definition of the same owner already has
	// this normalized name.
	ErrNameTaken = errors.New("mcpdefsdb: another definition has the same normalized name")
	// ErrTooMany says the owner already has the maximum number of live
	// definitions, or that a cached tool list exceeds its size cap.
	ErrTooMany = errors.New("mcpdefsdb: too many")
)

const (
	// maxLiveDefinitions is the cap on one owner's live definitions.
	maxLiveDefinitions = 100
	// maxToolsBytes is the cap on a cached tool list.
	maxToolsBytes = 1 << 20
	// liveNameIndex is the partial unique index on (owner, normalized name)
	// among live rows. It is the authority for ErrNameTaken.
	liveNameIndex = "mcp_definition_live"
)

// Store is the Postgres-backed MCP definition store.
type Store struct {
	pool *pgxpool.Pool
}

// New creates a Store over pool.
func New(pool *pgxpool.Pool) *Store {
	if pool == nil {
		panic("mcpdefsdb: nil pool")
	}
	return &Store{pool: pool}
}

// definitionCols is every column a Definition carries, in scan order.
const definitionCols = `id::text, owner_user_id::text, name, version, method, url,
	argv, executor_id, headers, env, updated_at`

// scanDefinition scans one row in definitionCols order.
func scanDefinition(row pgx.Row) (mcpdefs.Definition, error) {
	var (
		d            mcpdefs.Definition
		method       string
		argv         []string
		headers, env []byte
	)
	if err := row.Scan(&d.ID, &d.Owner, &d.Name, &d.Version, &method, &d.URL,
		&argv, &d.ExecutorID, &headers, &env, &d.UpdatedAt); err != nil {
		return mcpdefs.Definition{}, err
	}
	d.Method = mcpdefs.Method(method)
	if argv == nil {
		argv = []string{}
	}
	d.Argv = argv
	var err error
	if d.Headers, err = decodeMap(headers); err != nil {
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: decode headers: %w", err)
	}
	if d.Env, err = decodeMap(env); err != nil {
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: decode env: %w", err)
	}
	return d, nil
}

// encodeMap marshals a string map for a jsonb column. A nil map is stored as
// {}, never JSON null.
func encodeMap(m map[string]string) ([]byte, error) {
	if m == nil {
		m = map[string]string{}
	}
	return json.Marshal(m)
}

// decodeMap reads a jsonb string map. A SQL NULL or JSON null reads back as an
// empty map, never nil.
func decodeMap(raw []byte) (map[string]string, error) {
	out := map[string]string{}
	if len(raw) == 0 || string(raw) == "null" {
		return out, nil
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if out == nil {
		out = map[string]string{}
	}
	return out, nil
}

// lockLiveOwner locks the owner's users row and requires a live user. This is
// the row a usersdb tombstone UPDATE conflicts with, and it serializes this
// owner's definitions, so a tombstone cannot slip between the check and the
// write and the 100-definition cap cannot be raced past.
func lockLiveOwner(ctx context.Context, tx pgx.Tx, owner string) error {
	var live bool
	// FOR NO KEY UPDATE conflicts with the tombstone UPDATE and with itself,
	// but not with the FOR KEY SHARE the definitions' foreign key takes.
	err := tx.QueryRow(ctx,
		`SELECT deleted_at IS NULL FROM conversations.users WHERE id = $1::uuid FOR NO KEY UPDATE`, owner).Scan(&live)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("mcpdefsdb: owner %s does not exist", owner)
	}
	if err != nil {
		return fmt.Errorf("mcpdefsdb: lock owner: %w", err)
	}
	if !live {
		return fmt.Errorf("mcpdefsdb: owner %s is deleted", owner)
	}
	return nil
}

// Put validates d and inserts a new live row or updates the live row with the
// same exact name, bumping its version and keeping its id. A different live
// name that normalizes to the same name is ErrNameTaken, decided by the unique
// index. At most 100 live definitions may belong to one owner, and a
// tombstoned owner is refused.
func (s *Store) Put(ctx context.Context, owner string, d mcpdefs.Definition) (mcpdefs.Definition, error) {
	if owner == "" {
		return mcpdefs.Definition{}, errors.New("mcpdefsdb: owner is required")
	}
	if err := d.Validate(); err != nil {
		return mcpdefs.Definition{}, err
	}
	headers, err := encodeMap(d.Headers)
	if err != nil {
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: encode headers: %w", err)
	}
	env, err := encodeMap(d.Env)
	if err != nil {
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: encode env: %w", err)
	}
	argv := d.Argv
	if argv == nil {
		argv = []string{}
	}

	// An exact-name upsert cannot use ON CONFLICT on the live normalized-name
	// index: that would overwrite a different name normalizing alike instead
	// of refusing it. The exact-name read is only for this upsert's id and
	// version; a normalized-name collision is left to the unique index.
	stored, err := s.putOnce(ctx, owner, d, argv, headers, env)
	if err == nil {
		return stored, nil
	}
	if isLiveNameViolation(err) {
		return mcpdefs.Definition{}, ErrNameTaken
	}
	return mcpdefs.Definition{}, err
}

// isLiveNameViolation reports whether err is the unique-index violation the
// live normalized-name index raises.
func isLiveNameViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == liveNameIndex
}

// putOnce writes one definition in a transaction holding the owner row lock.
func (s *Store) putOnce(ctx context.Context, owner string, d mcpdefs.Definition, argv []string, headers, env []byte) (mcpdefs.Definition, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockLiveOwner(ctx, tx, owner); err != nil {
		return mcpdefs.Definition{}, err
	}

	var (
		id      string
		version int64
	)
	err = tx.QueryRow(ctx, `
		SELECT id::text, version
		FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND name = $2 AND deleted_at IS NULL
		FOR UPDATE`, owner, d.Name).Scan(&id, &version)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		var liveCount int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM conversations.mcp_definition
			WHERE owner_user_id = $1::uuid AND deleted_at IS NULL`, owner).Scan(&liveCount); err != nil {
			return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: count definitions: %w", err)
		}
		if liveCount >= maxLiveDefinitions {
			return mcpdefs.Definition{}, fmt.Errorf("%w: an owner may have at most %d live definitions", ErrTooMany, maxLiveDefinitions)
		}
		id = uuid.NewString()
		stored, err := scanDefinition(tx.QueryRow(ctx, `
			INSERT INTO conversations.mcp_definition
				(id, owner_user_id, name, version, method, url, argv, executor_id, headers, env)
			VALUES ($1::uuid, $2::uuid, $3, 1, $4, $5, $6, $7, $8::jsonb, $9::jsonb)
			RETURNING `+definitionCols,
			id, owner, d.Name, string(d.Method), d.URL, argv, d.ExecutorID, headers, env))
		if err != nil {
			return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: insert definition: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: commit definition: %w", err)
		}
		return stored, nil
	case err != nil:
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: read definition: %w", err)
	default:
		version++
		stored, err := scanDefinition(tx.QueryRow(ctx, `
			UPDATE conversations.mcp_definition
			SET version = $3, method = $4, url = $5, argv = $6, executor_id = $7,
				headers = $8::jsonb, env = $9::jsonb, updated_at = now()
			WHERE id = $1::uuid AND owner_user_id = $2::uuid
			RETURNING `+definitionCols,
			id, owner, version, string(d.Method), d.URL, argv, d.ExecutorID, headers, env))
		if err != nil {
			return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: update definition: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: commit definition: %w", err)
		}
		return stored, nil
	}
}

// Delete tombstones the owner's live definition with that exact name. A
// missing live definition is ErrNotFound. Re-adding the name later allocates a
// new id.
func (s *Store) Delete(ctx context.Context, owner, name string) error {
	if owner == "" {
		return ErrNotFound
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE conversations.mcp_definition
		SET deleted_at = now(), updated_at = now()
		WHERE owner_user_id = $1::uuid AND name = $2 AND deleted_at IS NULL`, owner, name)
	if err != nil {
		return fmt.Errorf("mcpdefsdb: delete definition: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// DeleteOwner tombstones every live definition of the owner and deletes the
// owner's cached tool lists. It is the cleanup that follows user removal and
// is idempotent.
func (s *Store) DeleteOwner(ctx context.Context, owner string) error {
	if owner == "" {
		return errors.New("mcpdefsdb: owner is required")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("mcpdefsdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE conversations.mcp_definition
		SET deleted_at = now(), updated_at = now()
		WHERE owner_user_id = $1::uuid AND deleted_at IS NULL`, owner); err != nil {
		return fmt.Errorf("mcpdefsdb: tombstone definitions: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM conversations.mcp_tool_cache WHERE owner_key = $1`, owner); err != nil {
		return fmt.Errorf("mcpdefsdb: delete cached tools: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("mcpdefsdb: commit owner delete: %w", err)
	}
	return nil
}

// List returns the owner's live definitions, ordered by name. It never returns
// a nil slice.
func (s *Store) List(ctx context.Context, owner string) ([]mcpdefs.Definition, error) {
	if owner == "" {
		return []mcpdefs.Definition{}, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND deleted_at IS NULL
		ORDER BY name`, owner)
	if err != nil {
		return nil, fmt.Errorf("mcpdefsdb: list definitions: %w", err)
	}
	defer rows.Close()

	out := make([]mcpdefs.Definition, 0)
	for rows.Next() {
		d, err := scanDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("mcpdefsdb: scan definition: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mcpdefsdb: list definitions: %w", err)
	}
	return out, nil
}

// Get returns the owner's live definition with that exact name, or
// ErrNotFound. Another owner's name is ErrNotFound.
func (s *Store) Get(ctx context.Context, owner, name string) (mcpdefs.Definition, error) {
	if owner == "" {
		return mcpdefs.Definition{}, ErrNotFound
	}
	d, err := scanDefinition(s.pool.QueryRow(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND name = $2 AND deleted_at IS NULL`, owner, name))
	if errors.Is(err, pgx.ErrNoRows) {
		return mcpdefs.Definition{}, ErrNotFound
	}
	if err != nil {
		return mcpdefs.Definition{}, fmt.Errorf("mcpdefsdb: read definition: %w", err)
	}
	return d, nil
}

// Live reports whether the owner has a live definition with that id. A
// tombstoned, missing, malformed or other-owner id is false.
func (s *Store) Live(ctx context.Context, owner, id string) (bool, error) {
	if _, err := uuid.Parse(owner); err != nil {
		return false, nil
	}
	if _, err := uuid.Parse(id); err != nil {
		return false, nil
	}
	var live bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM conversations.mcp_definition
			WHERE owner_user_id = $1::uuid AND id = $2::uuid AND deleted_at IS NULL)`,
		owner, id).Scan(&live)
	if err != nil {
		return false, fmt.Errorf("mcpdefsdb: read definition liveness: %w", err)
	}
	return live, nil
}

// CachedTools is one server's last successfully fetched tool list.
type CachedTools struct {
	Digest    string
	Tools     json.RawMessage
	FetchedAt time.Time
}

// SaveTools stores server's tool list under the owner's cache, replacing any
// previous row for that owner and server. More than 1 MiB of tools is refused.
func (s *Store) SaveTools(ctx context.Context, ownerKey, server, digest string, tools json.RawMessage) error {
	if server == "" {
		return errors.New("mcpdefsdb: server is required")
	}
	if digest == "" {
		return errors.New("mcpdefsdb: digest is required")
	}
	if len(tools) > maxToolsBytes {
		return fmt.Errorf("%w: cached tool list is %d bytes; the limit is %d bytes (1 MiB)", ErrTooMany, len(tools), maxToolsBytes)
	}
	raw := []byte(tools)
	if len(raw) == 0 {
		raw = []byte("null")
	}
	// The guard keeps a cache write from recreating a removed user's row: an
	// empty ownerKey is the ownerless key, and any other ownerKey must name a
	// live user. FOR SHARE serializes the guard with the tombstone UPDATE of
	// users.deleted_at: if that UPDATE was in flight, the lock wait rechecks
	// the row under READ COMMITTED and the EXISTS turns false. The ON CONFLICT
	// branch only runs for a row the SELECT produced.
	_, err := s.pool.Exec(ctx, `
		INSERT INTO conversations.mcp_tool_cache (owner_key, server, digest, tools, fetched_at)
		SELECT $1::text, $2::text, $3::text, $4::jsonb, now()
		WHERE $1::text = '' OR EXISTS (
			SELECT 1 FROM conversations.users u
			WHERE u.id::text = $1::text AND u.deleted_at IS NULL
			FOR SHARE)
		ON CONFLICT (owner_key, server)
		DO UPDATE SET digest = EXCLUDED.digest, tools = EXCLUDED.tools, fetched_at = now()`,
		ownerKey, server, digest, raw)
	if err != nil {
		return fmt.Errorf("mcpdefsdb: save tools: %w", err)
	}
	return nil
}

// LoadTools returns the cached tool list for server only when the stored row
// carries digest. A missing row or a different digest answers (nil, false,
// nil).
func (s *Store) LoadTools(ctx context.Context, ownerKey, server, digest string) (json.RawMessage, bool, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT tools FROM conversations.mcp_tool_cache
		WHERE owner_key = $1 AND server = $2 AND digest = $3`,
		ownerKey, server, digest).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("mcpdefsdb: load tools: %w", err)
	}
	return json.RawMessage(append([]byte(nil), raw...)), true, nil
}

// ListTools returns every cached tool list of the owner, keyed by server. It
// never returns a nil map.
func (s *Store) ListTools(ctx context.Context, ownerKey string) (map[string]CachedTools, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT server, digest, tools, fetched_at
		FROM conversations.mcp_tool_cache
		WHERE owner_key = $1
		ORDER BY server`, ownerKey)
	if err != nil {
		return nil, fmt.Errorf("mcpdefsdb: list tools: %w", err)
	}
	defer rows.Close()

	out := make(map[string]CachedTools)
	for rows.Next() {
		var (
			server, digest string
			raw            []byte
			fetchedAt      time.Time
		)
		if err := rows.Scan(&server, &digest, &raw, &fetchedAt); err != nil {
			return nil, fmt.Errorf("mcpdefsdb: scan cached tools: %w", err)
		}
		out[server] = CachedTools{
			Digest:    digest,
			Tools:     json.RawMessage(append([]byte(nil), raw...)),
			FetchedAt: fetchedAt,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mcpdefsdb: list tools: %w", err)
	}
	return out, nil
}
