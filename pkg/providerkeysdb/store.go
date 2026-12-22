// SPDX-License-Identifier: Apache-2.0

// Package providerkeysdb is the Postgres store for per-user provider API keys.
// It is the only package that touches pgx on the provider-key path;
// pkg/providerkeys holds the pgx-free domain types and selection rules.
//
// Values are never stored usable: a sealed key is AES-256-GCM ciphertext under
// RAFIKI_SECRETS_KEY (pkg/secretbox), bound by associated data to its
// (owner, provider, name) position, so a row copied to another owner, provider
// or name fails to open instead of yielding someone else's key.
//
// Only Open and OpenAll return a value, and only to their in-process caller.
// No error here carries a value; key names may appear.
package providerkeysdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/secretbox"
)

var (
	// ErrNoSecretsKey is providerkeys.ErrProviderKeyNoKey under the store's
	// historical name: the daemon holds no RAFIKI_SECRETS_KEY, so no key can be
	// sealed or opened. Listing still works. The error IS the domain sentinel,
	// so an adapter maps it without a second translation.
	ErrNoSecretsKey = providerkeys.ErrProviderKeyNoKey
	// ErrUndecryptable says a stored key was sealed under another
	// RAFIKI_SECRETS_KEY. It must be added again; nothing can recover it.
	ErrUndecryptable = errors.New("stored provider key cannot be opened with the current RAFIKI_SECRETS_KEY; add it again")
)

// Store is the Postgres-backed provider key store.
type Store struct {
	pool *pgxpool.Pool
	box  *secretbox.Box
}

// New creates a Store over pool. A nil box is allowed: Put and the opens then
// return ErrNoSecretsKey while List, Delete and the settings calls keep
// working, which is what a daemon without RAFIKI_SECRETS_KEY must do.
func New(pool *pgxpool.Pool, box *secretbox.Box) *Store {
	if pool == nil {
		panic("providerkeysdb: nil pool")
	}
	return &Store{pool: pool, box: box}
}

// aad is the associated data a sealed key is bound to:
// owner|provider-key|provider|name. It is authenticated but not encrypted.
//
// This is the ONE place the shape is built, used by both seal and open, so the
// two can never disagree. The owner is lowercased so the binding is stable
// across the two sides and an owner id spelled in another case still opens.
func aad(owner, provider, name string) []byte {
	return []byte(strings.ToLower(owner) + "|provider-key|" + provider + "|" + name)
}

// rowCols is every column a Row carries, in scan order. The sealed value and
// key id are never selected for a listing.
const rowCols = `provider, name, hint, is_default, version, created_at, updated_at`

func scanRow(row pgx.Row) (providerkeys.Row, error) {
	var r providerkeys.Row
	err := row.Scan(&r.Provider, &r.Name, &r.Hint, &r.Default, &r.Version, &r.CreatedAt, &r.UpdatedAt)
	return r, err
}

// cleanValue trims one trailing newline from a submitted key and refuses a
// value shorter than 8 bytes or containing whitespace or control characters.
// No error quotes the value.
func cleanValue(value string) (string, error) {
	if strings.HasSuffix(value, "\r\n") {
		value = value[:len(value)-2]
	} else if strings.HasSuffix(value, "\n") {
		value = value[:len(value)-1]
	}
	if len(value) < 8 {
		return "", fmt.Errorf("%w: provider key value must be at least 8 bytes", providerkeys.ErrProviderKeyInvalid)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", fmt.Errorf("%w: provider key value must not contain whitespace or control characters", providerkeys.ErrProviderKeyInvalid)
		}
	}
	return value, nil
}

// lockOwnerProvider serializes writes to one owner's keys for one provider.
// A row lock cannot do it: the first Put has no row to lock yet, and two
// SetDefault calls would lock different rows and then deadlock against each
// other on the unique default index. A transaction-scoped advisory lock is
// released at commit or rollback.
func lockOwnerProvider(ctx context.Context, tx pgx.Tx, owner, provider string) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		strings.ToLower(owner)+"|"+provider); err != nil {
		return fmt.Errorf("providerkeysdb: lock provider keys: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		SELECT 1 FROM conversations.provider_key
		WHERE owner_user_id = $1::uuid AND provider = $2
		FOR UPDATE`, owner, provider); err != nil {
		return fmt.Errorf("providerkeysdb: lock provider keys: %w", err)
	}
	return nil
}

func requireOwner(owner string) error {
	if owner == "" {
		return errors.New("providerkeysdb: owner is required")
	}
	return nil
}

// clearOwnerBlocks removes every key-block row of owner inside tx. A key write
// means the operator touched the keys, so pending work that was skipped for a
// dead key is allowed to try again.
func clearOwnerBlocks(ctx context.Context, tx pgx.Tx, owner string) error {
	if _, err := tx.Exec(ctx,
		`DELETE FROM conversations.provider_key_block WHERE owner_user_id = $1::uuid`, owner); err != nil {
		return fmt.Errorf("providerkeysdb: clear key blocks: %w", err)
	}
	return nil
}

// Put seals value and stores it as owner's key name for provider, bumping the
// version of an existing row. The first key for a provider becomes its default,
// and makeDefault makes this key the default. It clears the owner's key blocks
// in the same transaction.
func (s *Store) Put(ctx context.Context, owner, provider, name, value string, makeDefault bool) (providerkeys.Row, error) {
	if s.box == nil {
		return providerkeys.Row{}, ErrNoSecretsKey
	}
	if err := requireOwner(owner); err != nil {
		return providerkeys.Row{}, err
	}
	if provider == "" {
		return providerkeys.Row{}, fmt.Errorf("%w: provider is required", providerkeys.ErrProviderKeyInvalid)
	}
	if err := providerkeys.ValidName(name); err != nil {
		return providerkeys.Row{}, err
	}
	clean, err := cleanValue(value)
	if err != nil {
		return providerkeys.Row{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return providerkeys.Row{}, fmt.Errorf("providerkeysdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockOwnerProvider(ctx, tx, owner, provider); err != nil {
		return providerkeys.Row{}, err
	}

	isDefault := makeDefault
	if !isDefault {
		var existingDefault bool
		err := tx.QueryRow(ctx, `
			SELECT is_default FROM conversations.provider_key
			WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3`,
			owner, provider, name).Scan(&existingDefault)
		switch {
		case err == nil:
			isDefault = existingDefault
		case errors.Is(err, pgx.ErrNoRows):
			// A new key is the default only when it is the provider's first.
			var count int64
			if err := tx.QueryRow(ctx, `
				SELECT count(*) FROM conversations.provider_key
				WHERE owner_user_id = $1::uuid AND provider = $2`,
				owner, provider).Scan(&count); err != nil {
				return providerkeys.Row{}, fmt.Errorf("providerkeysdb: count provider keys: %w", err)
			}
			isDefault = count == 0
		default:
			return providerkeys.Row{}, fmt.Errorf("providerkeysdb: read provider key: %w", err)
		}
	}
	if makeDefault {
		// Clear the old default before the upsert so the partial unique index
		// never sees two defaults.
		if _, err := tx.Exec(ctx, `
			UPDATE conversations.provider_key SET is_default = false
			WHERE owner_user_id = $1::uuid AND provider = $2 AND name <> $3 AND is_default`,
			owner, provider, name); err != nil {
			return providerkeys.Row{}, fmt.Errorf("providerkeysdb: clear default: %w", err)
		}
	}

	sealed := s.box.Seal([]byte(clean), aad(owner, provider, name))
	row, err := scanRow(tx.QueryRow(ctx, `
		INSERT INTO conversations.provider_key
			(owner_user_id, provider, name, is_default, key_id, sealed, hint, version)
		VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, 1)
		ON CONFLICT (owner_user_id, provider, name) DO UPDATE SET
			is_default = EXCLUDED.is_default,
			key_id = EXCLUDED.key_id,
			sealed = EXCLUDED.sealed,
			hint = EXCLUDED.hint,
			version = conversations.provider_key.version + 1,
			updated_at = now()
		RETURNING `+rowCols,
		owner, provider, name, isDefault, s.box.KeyID(), sealed, providerkeys.Hint(clean)))
	if err != nil {
		return providerkeys.Row{}, fmt.Errorf("providerkeysdb: store provider key: %w", err)
	}
	if err := clearOwnerBlocks(ctx, tx, owner); err != nil {
		return providerkeys.Row{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return providerkeys.Row{}, fmt.Errorf("providerkeysdb: commit provider key: %w", err)
	}
	return row, nil
}

// List returns owner's stored keys with their metadata, ordered by provider
// then name. No value is read.
func (s *Store) List(ctx context.Context, owner string) ([]providerkeys.Row, error) {
	if err := requireOwner(owner); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+rowCols+`
		FROM conversations.provider_key
		WHERE owner_user_id = $1::uuid
		ORDER BY provider, name`, owner)
	if err != nil {
		return nil, fmt.Errorf("providerkeysdb: list provider keys: %w", err)
	}
	defer rows.Close()

	out := make([]providerkeys.Row, 0)
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, fmt.Errorf("providerkeysdb: scan provider key: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("providerkeysdb: list provider keys: %w", err)
	}
	return out, nil
}

// SetDefault makes name the default key for provider, clearing the previous
// default in the same transaction. A missing key is *providerkeys.MissingError.
// It clears the owner's key blocks in the same transaction.
func (s *Store) SetDefault(ctx context.Context, owner, provider, name string) error {
	if err := requireOwner(owner); err != nil {
		return err
	}
	if provider == "" || name == "" {
		return fmt.Errorf("%w: SetDefault needs a provider and a name", providerkeys.ErrProviderKeyInvalid)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("providerkeysdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockOwnerProvider(ctx, tx, owner, provider); err != nil {
		return err
	}

	var present bool
	err = tx.QueryRow(ctx, `
		SELECT true FROM conversations.provider_key
		WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3
		FOR UPDATE`, owner, provider, name).Scan(&present)
	if errors.Is(err, pgx.ErrNoRows) {
		return &providerkeys.MissingError{Provider: provider, Name: name}
	}
	if err != nil {
		return fmt.Errorf("providerkeysdb: read provider key: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE conversations.provider_key SET is_default = false
		WHERE owner_user_id = $1::uuid AND provider = $2 AND is_default AND name <> $3`,
		owner, provider, name); err != nil {
		return fmt.Errorf("providerkeysdb: clear default: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE conversations.provider_key SET is_default = true
		WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3`,
		owner, provider, name); err != nil {
		return fmt.Errorf("providerkeysdb: set default: %w", err)
	}
	if err := clearOwnerBlocks(ctx, tx, owner); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("providerkeysdb: commit default: %w", err)
	}
	return nil
}

// Delete removes one key. Deleting the default promotes nothing: the provider
// is left with no default. A missing key is *providerkeys.MissingError. It
// clears the owner's key blocks in the same transaction.
func (s *Store) Delete(ctx context.Context, owner, provider, name string) error {
	if err := requireOwner(owner); err != nil {
		return err
	}
	if provider == "" || name == "" {
		return fmt.Errorf("%w: Delete needs a provider and a name", providerkeys.ErrProviderKeyInvalid)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("providerkeysdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockOwnerProvider(ctx, tx, owner, provider); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM conversations.provider_key
		WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3`,
		owner, provider, name)
	if err != nil {
		return fmt.Errorf("providerkeysdb: delete provider key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return &providerkeys.MissingError{Provider: provider, Name: name}
	}
	if err := clearOwnerBlocks(ctx, tx, owner); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("providerkeysdb: commit delete: %w", err)
	}
	return nil
}

// DeleteOwner removes every key and key block of owner. It is the user-removal
// path.
func (s *Store) DeleteOwner(ctx context.Context, owner string) error {
	if err := requireOwner(owner); err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("providerkeysdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`DELETE FROM conversations.provider_key WHERE owner_user_id = $1::uuid`, owner); err != nil {
		return fmt.Errorf("providerkeysdb: delete owner keys: %w", err)
	}
	if err := clearOwnerBlocks(ctx, tx, owner); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("providerkeysdb: commit owner delete: %w", err)
	}
	return nil
}

// Open returns the value and version of the key ref names. A missing row is
// *providerkeys.MissingError. A key sealed under another RAFIKI_SECRETS_KEY is
// ErrUndecryptable. The central key is not stored here.
func (s *Store) Open(ctx context.Context, ref providerkeys.Ref) (value string, version int64, err error) {
	if ref.Provider == "" || ref.Name == "" {
		return "", 0, fmt.Errorf("%w: a key reference needs a provider and a name", providerkeys.ErrProviderKeyInvalid)
	}
	if ref.Name == providerkeys.Central {
		return "", 0, fmt.Errorf("providerkeysdb: %q is the daemon's own key and is not stored here", providerkeys.Central)
	}
	if ref.Owner == "" {
		return "", 0, errors.New("providerkeysdb: a key reference needs an owner")
	}
	if s.box == nil {
		return "", 0, ErrNoSecretsKey
	}

	var (
		keyID  string
		sealed []byte
	)
	err = s.pool.QueryRow(ctx, `
		SELECT key_id, sealed, version FROM conversations.provider_key
		WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3`,
		ref.Owner, ref.Provider, ref.Name).Scan(&keyID, &sealed, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, &providerkeys.MissingError{Provider: ref.Provider, Name: ref.Name}
	}
	if err != nil {
		return "", 0, fmt.Errorf("providerkeysdb: read provider key: %w", err)
	}

	plaintext, err := s.box.Open(keyID, sealed, aad(ref.Owner, ref.Provider, ref.Name))
	if errors.Is(err, secretbox.ErrUnknownKey) {
		return "", 0, ErrUndecryptable
	}
	if err != nil {
		return "", 0, fmt.Errorf("providerkeysdb: provider key %q for %s cannot be opened: %w",
			ref.Name, ref.Provider, err)
	}
	return string(plaintext), version, nil
}

// OpenAll returns every key value of owner for the scrub set. A row that
// cannot be opened is skipped and reported in a joined, non-nil error alongside
// the values that did open, so a caller keeps scrubbing the rest instead of
// failing open on one bad row. The non-nil error means the result is not
// complete.
func (s *Store) OpenAll(ctx context.Context, owner string) ([]string, error) {
	if err := requireOwner(owner); err != nil {
		return nil, err
	}
	if s.box == nil {
		return nil, ErrNoSecretsKey
	}
	rows, err := s.pool.Query(ctx, `
		SELECT provider, name, key_id, sealed FROM conversations.provider_key
		WHERE owner_user_id = $1::uuid
		ORDER BY provider, name`, owner)
	if err != nil {
		return nil, fmt.Errorf("providerkeysdb: list provider keys: %w", err)
	}
	defer rows.Close()

	out := make([]string, 0)
	var failures []error
	for rows.Next() {
		var (
			provider string
			name     string
			keyID    string
			sealed   []byte
		)
		if err := rows.Scan(&provider, &name, &keyID, &sealed); err != nil {
			return out, fmt.Errorf("providerkeysdb: scan provider key: %w", err)
		}
		value, err := s.box.Open(keyID, sealed, aad(owner, provider, name))
		if err != nil {
			if errors.Is(err, secretbox.ErrUnknownKey) {
				failures = append(failures,
					fmt.Errorf("provider key %q for %s: %w", name, provider, ErrUndecryptable))
			} else {
				failures = append(failures,
					fmt.Errorf("provider key %q for %s cannot be opened: %w", name, provider, err))
			}
			continue
		}
		out = append(out, string(value))
	}
	if err := rows.Err(); err != nil {
		return out, fmt.Errorf("providerkeysdb: list provider keys: %w", err)
	}
	if len(failures) > 0 {
		return out, fmt.Errorf("providerkeysdb: %d provider key(s) could not be opened: %w",
			len(failures), errors.Join(failures...))
	}
	return out, nil
}

// BackgroundEnabled reports whether owner allows background work to spend
// their keys. An ownerless row has no setting to turn off and answers true.
func (s *Store) BackgroundEnabled(ctx context.Context, owner string) (bool, error) {
	if owner == "" {
		return true, nil
	}
	var on bool
	err := s.pool.QueryRow(ctx,
		`SELECT background_llm FROM conversations.users WHERE id = $1::uuid`, owner).Scan(&on)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, fmt.Errorf("providerkeysdb: user %s not found", owner)
	}
	if err != nil {
		return false, fmt.Errorf("providerkeysdb: read background spend setting: %w", err)
	}
	return on, nil
}

// SetBackground turns owner's background spending on or off. It clears the
// owner's key blocks in the same transaction.
func (s *Store) SetBackground(ctx context.Context, owner string, on bool) error {
	if err := requireOwner(owner); err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("providerkeysdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx,
		`UPDATE conversations.users SET background_llm = $2 WHERE id = $1::uuid`, owner, on)
	if err != nil {
		return fmt.Errorf("providerkeysdb: set background spend setting: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("providerkeysdb: user %s not found", owner)
	}
	if err := clearOwnerBlocks(ctx, tx, owner); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("providerkeysdb: commit background spend setting: %w", err)
	}
	return nil
}

// Block records that ref could not be used, until when, so pending background
// work needing it is skipped. A later block replaces the reason and the expiry.
func (s *Store) Block(ctx context.Context, ref providerkeys.Ref, reason string, until time.Time) error {
	if ref.Owner == "" || ref.Provider == "" || ref.Name == "" {
		return errors.New("providerkeysdb: a key block needs an owner, a provider and a name")
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO conversations.provider_key_block
			(owner_user_id, provider, name, reason, blocked_until)
		VALUES ($1::uuid, $2, $3, $4, $5)
		ON CONFLICT (owner_user_id, provider, name) DO UPDATE SET
			reason = EXCLUDED.reason,
			blocked_until = EXCLUDED.blocked_until`,
		ref.Owner, ref.Provider, ref.Name, reason, until)
	if err != nil {
		return fmt.Errorf("providerkeysdb: block provider key: %w", err)
	}
	return nil
}

// Unblock removes every key block of owner.
func (s *Store) Unblock(ctx context.Context, owner string) error {
	if err := requireOwner(owner); err != nil {
		return err
	}
	if _, err := s.pool.Exec(ctx,
		`DELETE FROM conversations.provider_key_block WHERE owner_user_id = $1::uuid`, owner); err != nil {
		return fmt.Errorf("providerkeysdb: clear key blocks: %w", err)
	}
	return nil
}
