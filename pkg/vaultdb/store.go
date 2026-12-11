// SPDX-License-Identifier: Apache-2.0

// Package vaultdb is the Postgres store for Vault state: a child's sealed
// Vault token and the sealed env->value sets a call resolved.
//
// It is daemon-only, like pkg/secretsdb: it owns a pool and seals with
// RAFIKI_SECRETS_KEY (pkg/secretbox). Every ciphertext is bound by associated
// data to the row that holds it, so a blob copied to another owner, child or
// resolution fails to open instead of yielding someone else's value.
//
// A resolution row is the scrubber's memory of what a call exposed: the
// daemon writes the sealed values BEFORE it returns the environment, so no
// output can carry a value the scrubber has not learned yet.
package vaultdb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// ErrNoKey says the daemon holds no RAFIKI_SECRETS_KEY, so nothing can be
// sealed or opened. Vault stays disabled in that state.
var ErrNoKey = errors.New("vaultdb: sealing requires RAFIKI_SECRETS_KEY")

// ErrTokenRevoked says a child's token row is revoked, so no new token may be
// stored for it. A revoked row is final: it is what an ended child leaves
// behind, and reviving it would make a late resolve mint a fresh credential for
// a child whose use of the owner's secrets has already ended.
var ErrTokenRevoked = errors.New("vaultdb: the child's token is revoked")

// Store is the Postgres-backed Vault store.
type Store struct {
	pool *pgxpool.Pool
	box  *secretbox.Box
}

var _ secrets.ScrubSource = (*Store)(nil)

// New creates a Store over pool. A nil box is allowed: every method then
// returns ErrNoKey, which is what a daemon without a key must do rather than
// storing a plaintext credential.
func New(pool *pgxpool.Pool, box *secretbox.Box) *Store {
	if pool == nil {
		panic("vaultdb: nil pool")
	}
	return &Store{pool: pool, box: box}
}

// tokenAAD binds a sealed token to its owner and child id. It is the ONE place
// the shape is built, used by both seal and open.
func tokenAAD(owner, childID string) []byte {
	return []byte(strings.ToLower(owner) + "|vault-token|" + childID)
}

// resolutionAAD binds a sealed env->value set to its owner and row id.
func resolutionAAD(owner, id string) []byte {
	return []byte(strings.ToLower(owner) + "|vault-resolution|" + id)
}

// encodeValues renders a value set for sealing and hashing. encoding/json
// writes map keys in sorted order, so the digest of one set is stable; values
// are []byte and therefore base64 in the JSON, which is fine for a digest.
func encodeValues(values map[string][]byte) ([]byte, error) {
	if values == nil {
		values = map[string][]byte{}
	}
	return json.Marshal(values)
}

// digestOf is the sha256 hex of an encoded value set.
func digestOf(encoded []byte) string {
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// TokenRow is one live child token. The token itself is not here: open it
// with Token.
type TokenRow struct {
	ChildID   string
	Owner     string
	ExpiresAt time.Time
}

// LeaseRow is one live dynamic resolution, which is one Vault lease when
// LeaseID is non-empty.
type LeaseRow struct {
	ID           string
	ChildID      string
	Owner        string
	DefinitionID string
	Version      int64
	LeaseID      string
	LeaseExpires *time.Time
}

// PutToken seals token and stores it as the child's live token, replacing any
// previous live row. accessor is Vault's token accessor, for a revoke that no
// longer has the token.
//
// A REVOKED row is never revived and an EXPIRED row is: a child whose token was
// revoked has ended its use of the owner's secrets, so a late resolve must not
// turn that tombstone back into a live credential. The ON CONFLICT update is
// therefore restricted to a row whose revoked_at is NULL, and a refusal answers
// ErrTokenRevoked. An expired row (revoked_at NULL) is replaced in place.
func (s *Store) PutToken(ctx context.Context, owner, childID, accessor, token string, expiresAt time.Time) error {
	if s.box == nil {
		return ErrNoKey
	}
	if owner == "" || childID == "" {
		return errors.New("vaultdb: owner and child id are required")
	}
	sealed := s.box.Seal([]byte(token), tokenAAD(owner, childID))
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO conversations.vault_token
			(child_id, owner, accessor, key_id, sealed, expires_at, created_at, revoked_at)
		VALUES ($1, $2, $3, $4, $5, $6, now(), NULL)
		ON CONFLICT (child_id) DO UPDATE SET
			owner = EXCLUDED.owner, accessor = EXCLUDED.accessor,
			key_id = EXCLUDED.key_id, sealed = EXCLUDED.sealed,
			expires_at = EXCLUDED.expires_at, created_at = now(),
			revoked_at = conversations.vault_token.revoked_at
		WHERE conversations.vault_token.revoked_at IS NULL`,
		childID, owner, accessor, s.box.KeyID(), sealed, expiresAt)
	if err != nil {
		return fmt.Errorf("vaultdb: store token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// The conflict row is revoked, so the update was filtered out and the
		// insert wrote nothing. The sealed bytes never left this process.
		return ErrTokenRevoked
	}
	return nil
}

// Token opens the child's live token. A revoked or expired row is ok=false; a
// row that cannot be opened is an error, so a rotated key reads as a broken
// token rather than a missing one.
//
// The row's accessor is returned for a live row AND for a dead one, because it
// is the token's GENERATION: a deferred cleanup binds its tombstone to it so a
// token minted since is not revoked by a retry meant for the old one
// (MarkTokenRevokedIfAccessor).
func (s *Store) Token(ctx context.Context, childID string) (owner, accessor, token string, expiresAt time.Time, ok bool, err error) {
	if s.box == nil {
		return "", "", "", time.Time{}, false, ErrNoKey
	}
	var (
		keyID  string
		sealed []byte
		live   bool
	)
	err = s.pool.QueryRow(ctx, `
		SELECT owner, accessor, key_id, sealed, expires_at,
		       revoked_at IS NULL AND expires_at > now()
		FROM conversations.vault_token
		WHERE child_id = $1`, childID).
		Scan(&owner, &accessor, &keyID, &sealed, &expiresAt, &live)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", "", time.Time{}, false, nil
	}
	if err != nil {
		return "", "", "", time.Time{}, false, fmt.Errorf("vaultdb: read token: %w", err)
	}
	if !live {
		// A revoked or expired row is read for its generation only. Its
		// ciphertext may be empty by construction, so it is never opened.
		return owner, accessor, "", expiresAt, false, nil
	}
	plaintext, err := s.box.Open(keyID, sealed, tokenAAD(owner, childID))
	if err != nil {
		return owner, accessor, "", expiresAt, false, fmt.Errorf("vaultdb: open token for %q: %w", childID, err)
	}
	return owner, accessor, string(plaintext), expiresAt, true, nil
}

// TouchToken records a renewed token's new expiry. A revoked row is left
// alone, which is the right outcome for a renew racing a revoke.
func (s *Store) TouchToken(ctx context.Context, childID string, expiresAt time.Time) error {
	if s.box == nil {
		return ErrNoKey
	}
	if _, err := s.pool.Exec(ctx, `
		UPDATE conversations.vault_token SET expires_at = $2
		WHERE child_id = $1 AND revoked_at IS NULL`, childID, expiresAt); err != nil {
		return fmt.Errorf("vaultdb: touch token: %w", err)
	}
	return nil
}

// MarkTokenRevoked revokes the child's token and ends every live resolution of
// that child in one transaction. The sealed bytes are emptied or nulled so
// nothing can be read back after the revoke. Static rows are owner-scoped and
// belong to no child, so they stay.
//
// This is the DIRECT end-of-use path, which revokes whatever the row holds. A
// DEFERRED cleanup uses MarkTokenRevokedIfAccessor instead.
func (s *Store) MarkTokenRevoked(ctx context.Context, childID string) error {
	_, err := s.markTokenRevoked(ctx, childID, nil)
	return err
}

// MarkTokenRevokedIfAccessor is MarkTokenRevoked bound to one token
// GENERATION: it writes only when the row still holds the token whose accessor
// is accessor, and reports whether it changed a row. A row a later PutToken
// replaced is a different, live credential, so neither that row nor its live
// resolutions are touched.
//
// A deferred cleanup uses this: a renewal failure's tombstone can be retried
// after the child logged in again, and the new token is not the one the
// failure was about.
func (s *Store) MarkTokenRevokedIfAccessor(ctx context.Context, childID, accessor string) (bool, error) {
	return s.markTokenRevoked(ctx, childID, &accessor)
}

// markTokenRevoked tombstones the child's token and ends its live resolutions
// in one transaction. A non-nil accessor restricts the tombstone to that token
// generation, and then the resolutions are ended only when it matched: a
// resolution of a newer token belongs to a credential that is still live.
func (s *Store) markTokenRevoked(ctx context.Context, childID string, accessor *string) (bool, error) {
	if s.box == nil {
		return false, ErrNoKey
	}
	if childID == "" {
		return false, errors.New("vaultdb: child id is required")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("vaultdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if accessor != nil {
		tag, err := tx.Exec(ctx, `
			UPDATE conversations.vault_token
			SET revoked_at = COALESCE(revoked_at, now()), sealed = ''::bytea
			WHERE child_id = $1 AND accessor = $2`, childID, *accessor)
		if err != nil {
			return false, fmt.Errorf("vaultdb: revoke token: %w", err)
		}
		if tag.RowsAffected() == 0 {
			// The row is gone or holds another token now, so nothing here is the
			// credential this tombstone was meant for. Leave the live resolutions
			// of the newer token alone.
			return false, nil
		}
	} else if _, err := tx.Exec(ctx, `
		UPDATE conversations.vault_token
		SET revoked_at = COALESCE(revoked_at, now()), sealed = ''::bytea
		WHERE child_id = $1`, childID); err != nil {
		return false, fmt.Errorf("vaultdb: revoke token: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE conversations.vault_resolution
		SET ended_at = now(), sealed = NULL
		WHERE child_id = $1 AND ended_at IS NULL`, childID); err != nil {
		return false, fmt.Errorf("vaultdb: end child resolutions: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("vaultdb: commit revoke: %w", err)
	}
	return true, nil
}

// ClearTokenRevocation reopens a revoked child's token row for the RESUME
// transition, and for nothing else: a resumed child is a new use of the owner's
// secrets, so its next resolve logs in with a fresh token.
//
// A revoke emptied the row's ciphertext, so the row must never read back as
// live. Clearing revoked_at alone would expose empty sealed bytes to Token
// (which opens what it finds and reports an error), so the same statement stamps
// expires_at to now: the row reads as expired, Token misses, and the next
// PutToken (allowed once revoked_at is NULL) replaces it. The update is limited
// to a REVOKED row, so a resume of a child whose token is still live cannot
// expire that token. No ciphertext is read or written, which is why this needs
// no sealing box.
//
// It reports whether it changed a row. A row that does not exist, or is not
// revoked, is a no-op, and the caller must not treat that as a reopen: only a
// row this call actually reopened may have a tombstone put back on a failed
// relaunch.
func (s *Store) ClearTokenRevocation(ctx context.Context, childID string) (bool, error) {
	if childID == "" {
		return false, errors.New("vaultdb: child id is required")
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE conversations.vault_token
		SET revoked_at = NULL, expires_at = now()
		WHERE child_id = $1 AND revoked_at IS NOT NULL`, childID)
	if err != nil {
		return false, fmt.Errorf("vaultdb: clear token revocation: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// LiveTokens returns every unrevoked, unexpired child token.
func (s *Store) LiveTokens(ctx context.Context) ([]TokenRow, error) {
	if s.box == nil {
		return nil, ErrNoKey
	}
	rows, err := s.pool.Query(ctx, `
		SELECT child_id, owner, expires_at
		FROM conversations.vault_token
		WHERE revoked_at IS NULL AND expires_at > now()
		ORDER BY child_id`)
	if err != nil {
		return nil, fmt.Errorf("vaultdb: list tokens: %w", err)
	}
	defer rows.Close()

	out := make([]TokenRow, 0)
	for rows.Next() {
		var r TokenRow
		if err := rows.Scan(&r.ChildID, &r.Owner, &r.ExpiresAt); err != nil {
			return nil, fmt.Errorf("vaultdb: scan token: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("vaultdb: list tokens: %w", err)
	}
	return out, nil
}

// PutDynamic seals a value set this call resolved from a leased Vault secret
// and stores it for the child and definition version. scrubbed names the envs
// whose values must be scrubbed, recorded on the row so a later definition edit
// cannot drop a still-live value from the scrub set. It returns the row id.
//
// The insert holds the child's token row FOR SHARE: a resolve that races a
// revoke either locks the row first (and the revoke then ends its row too) or
// sees revoked_at and refuses. A revoked child never gains a live row after the
// revoke committed.
func (s *Store) PutDynamic(ctx context.Context, owner, childID, definitionID string, version int64, leaseID string, leaseExpires time.Time, values map[string][]byte, scrubbed []string) (string, error) {
	if s.box == nil {
		return "", ErrNoKey
	}
	if owner == "" || childID == "" || definitionID == "" {
		return "", errors.New("vaultdb: owner, child id and definition id are required")
	}
	encoded, err := encodeValues(values)
	if err != nil {
		return "", fmt.Errorf("vaultdb: encode values: %w", err)
	}
	id := uuid.NewString()
	sealed := s.box.Seal(encoded, resolutionAAD(owner, id))
	var leaseExpiry *time.Time
	if !leaseExpires.IsZero() {
		leaseExpiry = &leaseExpires
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("vaultdb: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var revokedAt *time.Time
	err = tx.QueryRow(ctx, `
		SELECT revoked_at FROM conversations.vault_token
		WHERE child_id = $1
		FOR SHARE`, childID).Scan(&revokedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("vaultdb: child %q has no live Vault token", childID)
	}
	if err != nil {
		return "", fmt.Errorf("vaultdb: read child token: %w", err)
	}
	if revokedAt != nil {
		return "", fmt.Errorf("vaultdb: child %q has no live Vault token", childID)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO conversations.vault_resolution
			(id, owner, child_id, definition_id, version, lease_id, lease_expires_at,
			 digest, scrub_fields, key_id, sealed, last_resolved_at)
		VALUES ($1::uuid, $2, $3, $4::uuid, $5, $6, $7, $8, $9, $10, $11, now())`,
		id, owner, childID, definitionID, version, leaseID, leaseExpiry,
		digestOf(encoded), nonNilStrings(scrubbed), s.box.KeyID(), sealed); err != nil {
		return "", fmt.Errorf("vaultdb: store resolution: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("vaultdb: commit resolution: %w", err)
	}
	return id, nil
}

// ActiveDynamic opens the live resolution of this child for this definition
// version. An ended row or one whose lease has expired is ok=false, so the
// caller re-reads Vault rather than trusting a value the lease no longer
// covers.
func (s *Store) ActiveDynamic(ctx context.Context, childID, definitionID string, version int64) (id string, values map[string][]byte, leaseID string, ok bool, err error) {
	if s.box == nil {
		return "", nil, "", false, ErrNoKey
	}
	var (
		owner  string
		keyID  string
		sealed []byte
	)
	err = s.pool.QueryRow(ctx, `
		SELECT id::text, owner, key_id, sealed, lease_id
		FROM conversations.vault_resolution
		WHERE child_id = $1 AND definition_id = $2::uuid AND version = $3
		  AND ended_at IS NULL
		  AND (lease_expires_at IS NULL OR lease_expires_at > now())
		ORDER BY last_resolved_at DESC
		LIMIT 1`, childID, definitionID, version).
		Scan(&id, &owner, &keyID, &sealed, &leaseID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, "", false, nil
	}
	if err != nil {
		return "", nil, "", false, fmt.Errorf("vaultdb: read resolution: %w", err)
	}
	plaintext, err := s.box.Open(keyID, sealed, resolutionAAD(owner, id))
	if err != nil {
		return "", nil, "", false, fmt.Errorf("vaultdb: open resolution %s: %w", id, err)
	}
	if err := json.Unmarshal(plaintext, &values); err != nil {
		return "", nil, "", false, fmt.Errorf("vaultdb: decode resolution %s: %w", id, err)
	}
	return id, values, leaseID, true, nil
}

// TouchLease records a renewed lease's new expiry.
func (s *Store) TouchLease(ctx context.Context, id string, leaseExpires time.Time) error {
	if s.box == nil {
		return ErrNoKey
	}
	if _, err := s.pool.Exec(ctx, `
		UPDATE conversations.vault_resolution SET lease_expires_at = $2
		WHERE id = $1::uuid AND ended_at IS NULL`, id, leaseExpires); err != nil {
		return fmt.Errorf("vaultdb: touch lease: %w", err)
	}
	return nil
}

// EndResolution ends a resolution and nulls its sealed bytes, so the row keeps
// its history but can never yield the values again.
func (s *Store) EndResolution(ctx context.Context, id string) error {
	if s.box == nil {
		return ErrNoKey
	}
	if _, err := s.pool.Exec(ctx, `
		UPDATE conversations.vault_resolution SET ended_at = now(), sealed = NULL
		WHERE id = $1::uuid AND ended_at IS NULL`, id); err != nil {
		return fmt.Errorf("vaultdb: end resolution: %w", err)
	}
	return nil
}

// LiveLeases returns every live dynamic resolution. A KV v2 read has no lease
// and is stored static, so every row here carries a lease id.
func (s *Store) LiveLeases(ctx context.Context) ([]LeaseRow, error) {
	if s.box == nil {
		return nil, ErrNoKey
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, child_id, owner, definition_id::text, version, lease_id, lease_expires_at
		FROM conversations.vault_resolution
		WHERE child_id IS NOT NULL AND ended_at IS NULL AND lease_id <> ''
		ORDER BY child_id, id`)
	if err != nil {
		return nil, fmt.Errorf("vaultdb: list leases: %w", err)
	}
	defer rows.Close()

	out := make([]LeaseRow, 0)
	for rows.Next() {
		var r LeaseRow
		if err := rows.Scan(&r.ID, &r.ChildID, &r.Owner, &r.DefinitionID, &r.Version,
			&r.LeaseID, &r.LeaseExpires); err != nil {
			return nil, fmt.Errorf("vaultdb: scan lease: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("vaultdb: list leases: %w", err)
	}
	return out, nil
}

// PutStatic seals an owner-scoped value set that has no lease. scrubbed names
// the envs whose values must be scrubbed; it is recorded on the row so a later
// definition edit cannot drop a still-live value from the scrub set. A set with
// the digest of an already-live static row is not stored twice: the live row's
// last_resolved_at is bumped and its scrub_fields is UNIONED with the incoming
// set. The values are identical by digest, so a value the definition no longer
// marks scrub:true is still reachable and must stay scrubbed; replacing the set
// would be fail-open.
func (s *Store) PutStatic(ctx context.Context, owner, definitionID string, version int64, values map[string][]byte, scrubbed []string) error {
	if s.box == nil {
		return ErrNoKey
	}
	if owner == "" || definitionID == "" {
		return errors.New("vaultdb: owner and definition id are required")
	}
	encoded, err := encodeValues(values)
	if err != nil {
		return fmt.Errorf("vaultdb: encode values: %w", err)
	}
	id := uuid.NewString()
	sealed := s.box.Seal(encoded, resolutionAAD(owner, id))
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO conversations.vault_resolution
			(id, owner, child_id, definition_id, version, lease_id, lease_expires_at,
			 digest, scrub_fields, key_id, sealed, last_resolved_at)
		VALUES ($1::uuid, $2, NULL, $3::uuid, $4, '', NULL, $5, $6, $7, $8, now())
		ON CONFLICT (owner, definition_id, digest)
			WHERE child_id IS NULL AND ended_at IS NULL
		DO UPDATE SET last_resolved_at = now(),
			scrub_fields = ARRAY(
				SELECT DISTINCT unnest(conversations.vault_resolution.scrub_fields || EXCLUDED.scrub_fields)
				ORDER BY 1)`,
		id, owner, definitionID, version, digestOf(encoded), nonNilStrings(scrubbed),
		s.box.KeyID(), sealed); err != nil {
		return fmt.Errorf("vaultdb: store static resolution: %w", err)
	}
	return nil
}

// ExpireStatic ends static rows the owner has not read since before. It
// returns how many rows it ended, so the caller knows whether any owner's
// scrub set shrank.
func (s *Store) ExpireStatic(ctx context.Context, before time.Time) (int64, error) {
	if s.box == nil {
		return 0, ErrNoKey
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE conversations.vault_resolution
		SET ended_at = now(), sealed = NULL
		WHERE child_id IS NULL AND ended_at IS NULL AND last_resolved_at < $1`, before)
	if err != nil {
		return 0, fmt.Errorf("vaultdb: expire static resolutions: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ScrubValues makes *Store a secrets.ScrubSource. It opens every live row of
// the owner, static and dynamic, and reports each env listed in that row's
// scrub_fields under its definition name and env name. Membership is fixed when
// the resolution is written, so editing the definition (flipping a field to
// scrub:false, or removing it) cannot drop a still-live sealed value from the
// scrub set: that would be fail-open. A tombstoned definition's live values are
// still included for the same reason: the tombstone removes the name from
// listing, not the value from output that may already be in flight.
//
// The definition is joined for its NAME only. A row that cannot be opened is
// skipped and reported in a joined error beside the values that did open, so one
// rotated key does not make the scrub set empty.
func (s *Store) ScrubValues(ctx context.Context, owner string) ([]secrets.ScrubValue, error) {
	if s.box == nil {
		return nil, ErrNoKey
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.id::text, r.owner, r.key_id, r.sealed, d.name, r.scrub_fields
		FROM conversations.vault_resolution r
		JOIN conversations.secret_definition d ON d.id = r.definition_id
		WHERE r.owner = $1 AND r.ended_at IS NULL AND r.sealed IS NOT NULL
		ORDER BY d.name, r.id`, owner)
	if err != nil {
		return nil, fmt.Errorf("vaultdb: list resolutions: %w", err)
	}
	defer rows.Close()

	out := make([]secrets.ScrubValue, 0)
	var failures []error
	for rows.Next() {
		var (
			id          string
			rowOwner    string
			keyID       string
			sealed      []byte
			name        string
			scrubFields []string
		)
		if err := rows.Scan(&id, &rowOwner, &keyID, &sealed, &name, &scrubFields); err != nil {
			return out, fmt.Errorf("vaultdb: scan resolution: %w", err)
		}
		plaintext, err := s.box.Open(keyID, sealed, resolutionAAD(rowOwner, id))
		if err != nil {
			failures = append(failures, fmt.Errorf("resolution %s: %w", id, err))
			continue
		}
		var values map[string][]byte
		if err := json.Unmarshal(plaintext, &values); err != nil {
			failures = append(failures, fmt.Errorf("resolution %s: decode: %w", id, err))
			continue
		}
		for env, value := range values {
			if !slices.Contains(scrubFields, env) {
				continue
			}
			out = append(out, secrets.ScrubValue{Name: name, Field: env, Value: value})
		}
	}
	if err := rows.Err(); err != nil {
		return out, fmt.Errorf("vaultdb: list resolutions: %w", err)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Field < out[j].Field
	})
	if len(failures) > 0 {
		return out, fmt.Errorf("vaultdb: %d resolution(s) could not be opened: %w",
			len(failures), errors.Join(failures...))
	}
	return out, nil
}

// nonNilStrings makes a nil slice the empty array, because a nil []string is
// SQL NULL and scrub_fields is NOT NULL.
func nonNilStrings(ss []string) []string {
	if ss == nil {
		return []string{}
	}
	return ss
}
