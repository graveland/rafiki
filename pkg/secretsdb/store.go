// SPDX-License-Identifier: Apache-2.0

// Package secretsdb is the Postgres store for secret definitions and their
// sealed values. It is the only package that touches pgx on the secrets path;
// pkg/secrets holds the pgx-free domain types.
//
// Values are never stored usable: a sealed value is AES-256-GCM ciphertext
// under RAFIKI_SECRETS_KEY (pkg/secretbox), bound by associated data to its
// (owner, definition id, field) position, so a row copied to another owner or
// definition fails to open instead of yielding someone else's value.
//
// No method here returns a value over any API other than to its in-process
// caller. The daemon hands values to an executor at exec time; nothing else
// reads them.
package secretsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
)

var (
	// ErrNoKey says the daemon holds no RAFIKI_SECRETS_KEY, so nothing can be
	// sealed or opened. Definition CRUD still works.
	ErrNoKey = errors.New("secretsdb: sealing requires RAFIKI_SECRETS_KEY")
	// ErrNotFound says no live definition has that owner and name.
	ErrNotFound = errors.New("secretsdb: secret definition not found")
	// ErrNotSealed says the definition is served by Vault, so it carries no
	// sealed values here.
	ErrNotSealed = errors.New("secretsdb: definition is not sealed")
	// ErrMissingValue says a definition field has no stored value. The error
	// names the field.
	ErrMissingValue = errors.New("secretsdb: definition field has no stored value")
	// ErrInvalidEdit says an edit was refused because of what is already
	// stored, not because the definition itself is malformed: flipping a field
	// to scrub:true whose stored value is below the minimum. It is the
	// caller's to fix, so a surface maps it to InvalidArgument rather than an
	// internal failure.
	ErrInvalidEdit = errors.New("secretsdb: definition edit refused")
)

// Store is the Postgres-backed secret store.
type Store struct {
	pool *pgxpool.Pool
	box  *secretbox.Box
}

var _ secrets.ScrubSource = (*Store)(nil)

// New creates a Store over pool. A nil box is allowed: every sealed operation
// then returns ErrNoKey while definition CRUD keeps working, which is what a
// daemon without RAFIKI_SECRETS_KEY must do.
func New(pool *pgxpool.Pool, box *secretbox.Box) *Store {
	if pool == nil {
		panic("secretsdb: nil pool")
	}
	return &Store{pool: pool, box: box}
}

// aad is the associated data a value ciphertext is bound to:
// owner|secret|definition_id|field. It is authenticated but not encrypted.
//
// This is the ONE place the shape is built, used by both Seal and Open, so the
// two can never disagree. The owner is lowercased so the binding is stable
// across the two sides that build it and an owner id is case-insensitive on
// the wire: a caller that spelled it in another case would otherwise seal a
// row that a differently-spelled reader cannot open.
func aad(owner, definitionID, field string) []byte {
	return []byte(strings.ToLower(owner) + "|secret|" + definitionID + "|" + field)
}

// definitionCols is every column a Definition carries, in scan order. id is
// read as text and deleted_at is read only to derive the deleted flag.
const definitionCols = `id::text, owner, name, version, description, source, path,
	kv_version, all_fields, fields, deleted_at`

// scanDefinition scans one row in definitionCols order plus its deleted flag.
func scanDefinition(row pgx.Row) (secrets.Definition, bool, error) {
	var (
		d         secrets.Definition
		deletedAt *time.Time
	)
	err := row.Scan(&d.ID, &d.Owner, &d.Name, &d.Version, &d.Description, &d.Source,
		&d.Path, &d.KVVersion, &d.AllFields, &d.Fields, &deletedAt)
	if err != nil {
		return secrets.Definition{}, false, err
	}
	if d.Fields == nil {
		d.Fields = []secrets.Field{}
	}
	return d, deletedAt != nil, nil
}

// marshalFields encodes a definition's fields for the jsonb column. A nil
// slice is stored as [], never JSON null.
func marshalFields(fields []secrets.Field) ([]byte, error) {
	if fields == nil {
		fields = []secrets.Field{}
	}
	return json.Marshal(fields)
}

// DefinitionRow is a definition plus the two facts only the store knows: which
// field keys carry a sealed value, and when the row last changed. HasValue
// names KEYS, never values.
//
// It exists so a read surface can show what it may show without a second read
// per definition: the Connect manager's row is this shape.
type DefinitionRow struct {
	Definition secrets.Definition
	HasValue   []string
	UpdatedAt  time.Time
}

// definitionRowCols is definitionCols followed by the two facts a DefinitionRow
// adds. The trailing array is the KEYS that have a stored value, so nothing has
// to be decrypted to answer "values set".
const definitionRowCols = definitionCols + `, updated_at,
	COALESCE(ARRAY(SELECT v.field FROM conversations.secret_value v
		WHERE v.definition_id = conversations.secret_definition.id
		ORDER BY v.field), '{}'::text[])`

// scanDefinitionRow scans one row in definitionRowCols order. It repeats the
// definition's field order rather than nesting a scanDefinition call because
// pgx scans one row once; the two lists must stay in definitionCols order.
func scanDefinitionRow(row pgx.Row) (DefinitionRow, error) {
	var (
		r         DefinitionRow
		d         = &r.Definition
		deletedAt *time.Time
	)
	err := row.Scan(&d.ID, &d.Owner, &d.Name, &d.Version, &d.Description, &d.Source,
		&d.Path, &d.KVVersion, &d.AllFields, &d.Fields, &deletedAt, &r.UpdatedAt, &r.HasValue)
	if err != nil {
		return DefinitionRow{}, err
	}
	if d.Fields == nil {
		d.Fields = []secrets.Field{}
	}
	if r.HasValue == nil {
		r.HasValue = []string{}
	}
	return r, nil
}

// PutDefinition validates d and inserts a new live row or updates the live row
// with that name, bumping its version. A source change from rafiki to vault
// deletes the definition's sealed values in the same transaction. It returns
// the stored definition, whose ID is stable across edits.
//
// A concurrent first write of the same name loses the unique-index race; the
// loser retries once, by which point the winner's row is visible and the
// retry takes the update branch.
func (s *Store) PutDefinition(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, error) {
	if owner == "" {
		return secrets.Definition{}, errors.New("secretsdb: owner is required")
	}
	if err := d.Validate(); err != nil {
		return secrets.Definition{}, err
	}
	fields, err := marshalFields(d.Fields)
	if err != nil {
		return secrets.Definition{}, fmt.Errorf("secretsdb: encode fields: %w", err)
	}

	for attempt := 0; ; attempt++ {
		stored, err := s.putDefinitionOnce(ctx, owner, d, fields)
		if err == nil {
			return stored, nil
		}
		var pgErr *pgconn.PgError
		if attempt == 0 && errors.As(err, &pgErr) && pgErr.Code == "23505" {
			continue
		}
		return secrets.Definition{}, err
	}
}

// PutDefinitionIfAbsent inserts d as a new live definition only when the owner
// has none with that name, and reports whether THIS call created it. Unlike
// PutDefinition it never enters the update branch, so a row that appeared
// between a caller's read and its write keeps the owner's last edit instead of
// being overwritten by whatever the caller was about to insert.
//
// The conflict target is the live partial unique index, so a tombstoned row of
// the same name does not count as existing: the new definition is created
// beside it, exactly as PutDefinition would. Inputs are validated the same way
// PutDefinition validates them.
func (s *Store) PutDefinitionIfAbsent(ctx context.Context, owner string, d secrets.Definition) (secrets.Definition, bool, error) {
	if owner == "" {
		return secrets.Definition{}, false, errors.New("secretsdb: owner is required")
	}
	if err := d.Validate(); err != nil {
		return secrets.Definition{}, false, err
	}
	fields, err := marshalFields(d.Fields)
	if err != nil {
		return secrets.Definition{}, false, fmt.Errorf("secretsdb: encode fields: %w", err)
	}

	id := uuid.NewString()
	row, deletedAtInsert, err := scanDefinition(s.pool.QueryRow(ctx, `
		INSERT INTO conversations.secret_definition
			(id, owner, name, version, description, source, path, kv_version, all_fields, fields)
		VALUES ($1::uuid, $2, $3, 1, $4, $5, $6, $7, $8, $9::jsonb)
		ON CONFLICT (owner, name) WHERE deleted_at IS NULL DO NOTHING
		RETURNING `+definitionCols, id, owner, d.Name, d.Description, d.Source, d.Path, d.KVVersion, d.AllFields, fields))
	if err == nil {
		if deletedAtInsert {
			// The insert wrote a live row, so deleted_at is NULL by construction;
			// a true here means the RETURNING shape disagrees with definitionCols.
			return secrets.Definition{}, false, errors.New("secretsdb: inserted definition reads back as deleted")
		}
		return row, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return secrets.Definition{}, false, fmt.Errorf("secretsdb: insert definition: %w", err)
	}
	// The conflict branch: read the live row that won. This is not a retry of
	// the insert. The winner committed before ON CONFLICT could decide, so a
	// READ COMMITTED SELECT sees it.
	stored, deleted, err := scanDefinition(s.pool.QueryRow(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.secret_definition
		WHERE owner = $1 AND name = $2 AND deleted_at IS NULL`, owner, d.Name))
	if err != nil {
		return secrets.Definition{}, false, fmt.Errorf("secretsdb: read existing definition: %w", err)
	}
	if deleted {
		// scanDefinition reads deleted_at only to derive this flag; the WHERE
		// clause excludes a tombstone, so reaching here means the row changed
		// under the read.
		return secrets.Definition{}, false, errors.New("secretsdb: a definition appeared between the insert and its read")
	}
	return stored, false, nil
}

func (s *Store) putDefinitionOnce(ctx context.Context, owner string, d secrets.Definition, fields []byte) (secrets.Definition, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return secrets.Definition{}, fmt.Errorf("secretsdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		id        string
		oldSource secrets.SourceKind
		oldFields []secrets.Field
		version   int64
	)
	err = tx.QueryRow(ctx, `
		SELECT id::text, source, version, fields
		FROM conversations.secret_definition
		WHERE owner = $1 AND name = $2 AND deleted_at IS NULL
		FOR UPDATE`, owner, d.Name).Scan(&id, &oldSource, &version, &oldFields)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		id = uuid.NewString()
		version = 1
		_, err = tx.Exec(ctx, `
			INSERT INTO conversations.secret_definition
				(id, owner, name, version, description, source, path, kv_version, all_fields, fields)
			VALUES ($1::uuid, $2, $3, 1, $4, $5, $6, $7, $8, $9::jsonb)`,
			id, owner, d.Name, d.Description, d.Source, d.Path, d.KVVersion, d.AllFields, fields)
		if err != nil {
			return secrets.Definition{}, fmt.Errorf("secretsdb: insert definition: %w", err)
		}
	case err != nil:
		return secrets.Definition{}, fmt.Errorf("secretsdb: read definition: %w", err)
	default:
		version++
		_, err = tx.Exec(ctx, `
			UPDATE conversations.secret_definition
			SET version = $3, description = $4, source = $5, path = $6,
				kv_version = $7, all_fields = $8, fields = $9::jsonb, updated_at = now()
			WHERE id = $1::uuid AND owner = $2`,
			id, owner, version, d.Description, d.Source, d.Path, d.KVVersion, d.AllFields, fields)
		if err != nil {
			return secrets.Definition{}, fmt.Errorf("secretsdb: update definition: %w", err)
		}
		if oldSource == secrets.SourceRafiki && d.Source == secrets.SourceVault {
			// A source change invalidates every sealed value, whatever its key.
			if _, err := tx.Exec(ctx,
				`DELETE FROM conversations.secret_value WHERE definition_id = $1::uuid`, id); err != nil {
				return secrets.Definition{}, fmt.Errorf("secretsdb: delete values on source change: %w", err)
			}
		} else {
			// Prune values for fields this edit removed or renamed. Leaving
			// them would resurrect an old plaintext if the same key were added
			// back later, because the id (and so the AAD) is unchanged.
			keys := make([]string, 0, len(d.Fields))
			for _, f := range d.Fields {
				keys = append(keys, f.Key)
			}
			if _, err := tx.Exec(ctx, `
				DELETE FROM conversations.secret_value
				WHERE definition_id = $1::uuid AND field <> ALL($2::text[])`, id, keys); err != nil {
				return secrets.Definition{}, fmt.Errorf("secretsdb: prune removed fields: %w", err)
			}
		}
		if err := s.checkScrubFlips(ctx, tx, owner, id, oldFields, d.Fields); err != nil {
			return secrets.Definition{}, fmt.Errorf("%w: definition %q: %w", ErrInvalidEdit, d.Name, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return secrets.Definition{}, fmt.Errorf("secretsdb: commit definition: %w", err)
	}

	d.ID = id
	d.Owner = owner
	d.Version = version
	return d, nil
}

// checkScrubFlips enforces the minimum-length rule when an edit turns a field
// from scrub:false to scrub:true. A short value was legal as a declared
// non-secret; once the field is scrubbed it is not, and scrubbing a short value
// would mangle ordinary output, so the edit is refused rather than storing a
// value the scrubber cannot safely mask. A field with no stored value needs no
// check: the next PutValue enforces the rule.
func (s *Store) checkScrubFlips(ctx context.Context, tx pgx.Tx, owner, id string, oldFields, newFields []secrets.Field) error {
	for _, nf := range newFields {
		if !nf.Scrub {
			continue
		}
		old, ok := fieldByKey(oldFields, nf.Key)
		if !ok || old.Scrub {
			continue
		}
		var (
			keyID  string
			sealed []byte
		)
		err := tx.QueryRow(ctx, `
			SELECT key_id, sealed FROM conversations.secret_value
			WHERE definition_id = $1::uuid AND field = $2`, id, nf.Key).Scan(&keyID, &sealed)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("field %q: read stored value: %w", nf.Key, err)
		}
		if s.box == nil {
			return fmt.Errorf("field %q: cannot verify the stored value when flipping to scrub:true: %w",
				nf.Key, ErrNoKey)
		}
		plaintext, err := s.box.Open(keyID, sealed, aad(owner, id, nf.Key))
		if err != nil {
			return fmt.Errorf("field %q: stored value cannot be decrypted: %w", nf.Key, err)
		}
		if err := secrets.CheckValue(nf, plaintext); err != nil {
			return fmt.Errorf("field %q: cannot switch to scrub:true: %w", nf.Key, err)
		}
	}
	return nil
}

// fieldByKey finds a field in fields by its source key.
func fieldByKey(fields []secrets.Field, key string) (secrets.Field, bool) {
	for _, f := range fields {
		if f.Key == key {
			return f, true
		}
	}
	return secrets.Field{}, false
}

// DeleteDefinition tombstones a live definition and deletes its sealed values
// in the same transaction. The tombstone row is kept so a later Vault lease
// reference still resolves its id.
func (s *Store) DeleteDefinition(ctx context.Context, owner, name string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("secretsdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var id string
	err = tx.QueryRow(ctx, `
		UPDATE conversations.secret_definition
		SET deleted_at = now(), updated_at = now()
		WHERE owner = $1 AND name = $2 AND deleted_at IS NULL
		RETURNING id::text`, owner, name).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("secretsdb: delete definition: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM conversations.secret_value WHERE definition_id = $1::uuid`, id); err != nil {
		return fmt.Errorf("secretsdb: delete values: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("secretsdb: commit delete: %w", err)
	}
	return nil
}

// ListDefinitions returns the owner's live definitions, ordered by name.
func (s *Store) ListDefinitions(ctx context.Context, owner string) ([]secrets.Definition, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.secret_definition
		WHERE owner = $1 AND deleted_at IS NULL
		ORDER BY name`, owner)
	if err != nil {
		return nil, fmt.Errorf("secretsdb: list definitions: %w", err)
	}
	defer rows.Close()

	defs := make([]secrets.Definition, 0)
	for rows.Next() {
		d, _, err := scanDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("secretsdb: scan definition: %w", err)
		}
		defs = append(defs, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("secretsdb: list definitions: %w", err)
	}
	return defs, nil
}

// ListVaultDefinitions returns every owner's live definition whose source is
// vault, ordered by owner then name. It is the daemon's own sweep read, never a
// verb: each definition carries its Owner, and a caller that groups by it acts
// as that owner only.
func (s *Store) ListVaultDefinitions(ctx context.Context) ([]secrets.Definition, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.secret_definition
		WHERE source = $1 AND deleted_at IS NULL
		ORDER BY owner, name`, secrets.SourceVault)
	if err != nil {
		return nil, fmt.Errorf("secretsdb: list vault definitions: %w", err)
	}
	defer rows.Close()

	defs := make([]secrets.Definition, 0)
	for rows.Next() {
		d, _, err := scanDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("secretsdb: scan definition: %w", err)
		}
		defs = append(defs, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("secretsdb: list vault definitions: %w", err)
	}
	return defs, nil
}

// ListRows returns the owner's live definitions with the field keys that carry
// a sealed value and each row's last-change time, ordered by name. It is the
// read a management surface shows; ListDefinitions stays the shape resolution
// and the spawn-time typo check need.
func (s *Store) ListRows(ctx context.Context, owner string) ([]DefinitionRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+definitionRowCols+`
		FROM conversations.secret_definition
		WHERE owner = $1 AND deleted_at IS NULL
		ORDER BY name`, owner)
	if err != nil {
		return nil, fmt.Errorf("secretsdb: list definitions: %w", err)
	}
	defer rows.Close()

	out := make([]DefinitionRow, 0)
	for rows.Next() {
		r, err := scanDefinitionRow(rows)
		if err != nil {
			return nil, fmt.Errorf("secretsdb: scan definition: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("secretsdb: list definitions: %w", err)
	}
	return out, nil
}

// GetLiveRow returns the owner's live definition with that name in the row
// shape ListRows returns, or ErrNotFound.
func (s *Store) GetLiveRow(ctx context.Context, owner, name string) (DefinitionRow, error) {
	r, err := scanDefinitionRow(s.pool.QueryRow(ctx, `
		SELECT `+definitionRowCols+`
		FROM conversations.secret_definition
		WHERE owner = $1 AND name = $2 AND deleted_at IS NULL`, owner, name))
	if errors.Is(err, pgx.ErrNoRows) {
		return DefinitionRow{}, ErrNotFound
	}
	if err != nil {
		return DefinitionRow{}, fmt.Errorf("secretsdb: read definition: %w", err)
	}
	return r, nil
}

// GetLive returns the owner's live definition with that name, or ErrNotFound.
func (s *Store) GetLive(ctx context.Context, owner, name string) (secrets.Definition, error) {
	d, _, err := scanDefinition(s.pool.QueryRow(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.secret_definition
		WHERE owner = $1 AND name = $2 AND deleted_at IS NULL`, owner, name))
	if errors.Is(err, pgx.ErrNoRows) {
		return secrets.Definition{}, ErrNotFound
	}
	if err != nil {
		return secrets.Definition{}, fmt.Errorf("secretsdb: read definition: %w", err)
	}
	return d, nil
}

// GetByID returns the definition with that id whether or not it is tombstoned,
// with the deleted flag. It takes no owner because the id is an opaque global
// handle; every other read is owner-scoped. A missing id is ErrNotFound.
func (s *Store) GetByID(ctx context.Context, id string) (secrets.Definition, bool, error) {
	d, deleted, err := scanDefinition(s.pool.QueryRow(ctx, `
		SELECT `+definitionCols+`
		FROM conversations.secret_definition
		WHERE id = $1::uuid`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return secrets.Definition{}, false, ErrNotFound
	}
	if err != nil {
		return secrets.Definition{}, false, fmt.Errorf("secretsdb: read definition by id: %w", err)
	}
	return d, deleted, nil
}

// PutValue seals one field value and stores it, bumping the definition's
// version in the same transaction. It refuses a vault definition, an unknown
// field, a value below the minimum length, and a daemon without a key.
func (s *Store) PutValue(ctx context.Context, owner, name, field string, value []byte) error {
	if s.box == nil {
		return ErrNoKey
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("secretsdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		id     string
		source secrets.SourceKind
		fields []secrets.Field
	)
	err = tx.QueryRow(ctx, `
		SELECT id::text, source, fields
		FROM conversations.secret_definition
		WHERE owner = $1 AND name = $2 AND deleted_at IS NULL
		FOR UPDATE`, owner, name).Scan(&id, &source, &fields)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("secretsdb: read definition: %w", err)
	}
	if source != secrets.SourceRafiki {
		return fmt.Errorf("%w: %q is served by %s", ErrNotSealed, name, source)
	}

	var target *secrets.Field
	for i := range fields {
		if fields[i].Key == field {
			target = &fields[i]
			break
		}
	}
	if target == nil {
		return fmt.Errorf("secretsdb: definition %q has no field %q", name, field)
	}
	if err := secrets.CheckValue(*target, value); err != nil {
		return fmt.Errorf("secretsdb: definition %q: %w", name, err)
	}

	sealed := s.box.Seal(value, aad(owner, id, field))
	if _, err := tx.Exec(ctx, `
		INSERT INTO conversations.secret_value (definition_id, field, key_id, sealed, updated_at)
		VALUES ($1::uuid, $2, $3, $4, now())
		ON CONFLICT (definition_id, field)
		DO UPDATE SET key_id = EXCLUDED.key_id, sealed = EXCLUDED.sealed, updated_at = now()`,
		id, field, s.box.KeyID(), sealed); err != nil {
		return fmt.Errorf("secretsdb: store value: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE conversations.secret_definition
		SET version = version + 1, updated_at = now()
		WHERE id = $1::uuid`, id); err != nil {
		return fmt.Errorf("secretsdb: bump definition version: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("secretsdb: commit value: %w", err)
	}
	return nil
}

// Values opens every field of def and returns env name -> plaintext. A field
// with no stored value is ErrMissingValue naming the field; a ciphertext sealed
// under another key surfaces secretbox.ErrUnknownKey wrapped with the
// definition name.
func (s *Store) Values(ctx context.Context, owner string, def secrets.Definition) (map[string][]byte, error) {
	if s.box == nil {
		return nil, ErrNoKey
	}
	values := make(map[string][]byte, len(def.Fields))
	for _, f := range def.Fields {
		var (
			keyID  string
			sealed []byte
		)
		err := s.pool.QueryRow(ctx, `
			SELECT key_id, sealed
			FROM conversations.secret_value
			WHERE definition_id = $1::uuid AND field = $2`, def.ID, f.Key).Scan(&keyID, &sealed)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: definition %q field %q", ErrMissingValue, def.Name, f.Key)
		}
		if err != nil {
			return nil, fmt.Errorf("secretsdb: read value: %w", err)
		}
		plaintext, err := s.box.Open(keyID, sealed, aad(owner, def.ID, f.Key))
		if errors.Is(err, secretbox.ErrUnknownKey) {
			return nil, fmt.Errorf("secretsdb: definition %q field %q: %w", def.Name, f.Key, err)
		}
		if err != nil {
			return nil, fmt.Errorf("secretsdb: definition %q field %q cannot be decrypted: %w", def.Name, f.Key, err)
		}
		values[f.Env] = plaintext
	}
	return values, nil
}

// OwnerSealedValues returns every live sealed value of the owner whose field
// has Scrub true, labelled with its definition and field. It is the owner's
// sealed half of the scrub set: field-level, not per child, because children of
// one owner share executors and files.
//
// A row that cannot be decrypted (a rotated or corrupt key) is skipped and
// reported in a joined, non-nil error alongside the values that did decrypt, so
// a caller can keep scrubbing the rest instead of failing open on one bad row.
// The non-nil error means the caller must not treat the result as complete.
func (s *Store) OwnerSealedValues(ctx context.Context, owner string) ([]secrets.ScrubValue, error) {
	if s.box == nil {
		return nil, ErrNoKey
	}
	rows, err := s.pool.Query(ctx, `
		SELECT d.id::text, d.name, d.fields, v.field, v.key_id, v.sealed
		FROM conversations.secret_definition d
		JOIN conversations.secret_value v ON v.definition_id = d.id
		WHERE d.owner = $1 AND d.deleted_at IS NULL
		ORDER BY d.name, v.field`, owner)
	if err != nil {
		return nil, fmt.Errorf("secretsdb: list sealed values: %w", err)
	}
	defer rows.Close()

	out := make([]secrets.ScrubValue, 0)
	var failures []error
	for rows.Next() {
		var (
			id     string
			name   string
			fields []secrets.Field
			field  string
			keyID  string
			sealed []byte
		)
		if err := rows.Scan(&id, &name, &fields, &field, &keyID, &sealed); err != nil {
			return out, fmt.Errorf("secretsdb: scan sealed value: %w", err)
		}
		if !scrubbed(fields, field) {
			continue
		}
		value, err := s.box.Open(keyID, sealed, aad(owner, id, field))
		if err != nil {
			failures = append(failures,
				fmt.Errorf("definition %q field %q cannot be decrypted: %w", name, field, err))
			continue
		}
		out = append(out, secrets.ScrubValue{Name: name, Field: field, Value: value})
	}
	if err := rows.Err(); err != nil {
		return out, fmt.Errorf("secretsdb: list sealed values: %w", err)
	}
	if len(failures) > 0 {
		return out, fmt.Errorf("secretsdb: %d sealed value(s) could not be decrypted: %w",
			len(failures), errors.Join(failures...))
	}
	return out, nil
}

// scrubbed reports whether field is present in fields with Scrub true. A value
// row whose field is no longer listed is not part of the scrub set.
func scrubbed(fields []secrets.Field, field string) bool {
	for _, f := range fields {
		if f.Key == field {
			return f.Scrub
		}
	}
	return false
}

// ScrubValues makes *Store a secrets.ScrubSource.
func (s *Store) ScrubValues(ctx context.Context, owner string) ([]secrets.ScrubValue, error) {
	return s.OwnerSealedValues(ctx, owner)
}
