// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const memoryReentryFormat = 2

type protectedRow struct {
	Owner, ID, Path                   string
	Version, Generation               int64
	Deleted                           bool
	BodySHA256, MetaSHA256, RowSHA256 string
}

// MemoryReentrySnapshot is an opaque, complete inventory of protected rows,
// from one database snapshot. Its serialized form is private operator evidence.
type MemoryReentrySnapshot struct {
	Format      int
	Cluster     string
	Database    string
	DatabaseOID uint32
	Count       int
	Rows        []protectedRow
}

// CaptureMemoryReentry reads every protected key for every owner, including
// pending placeholders and all tombstones (even consumed or expired). It does
// not prove that writers have stopped. Operators must fence them externally.
func CaptureMemoryReentry(ctx context.Context, pool *pgxpool.Pool) (MemoryReentrySnapshot, error) {
	var out MemoryReentrySnapshot
	// Do not propagate driver/SQL errors: a server error can include row values
	// or sensitive connection information.
	failure := errors.New("protected inventory capture failed; check the intended PostgreSQL primary, migration 0086 and maintenance-role access; keep rendering disabled")
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, failure
	}
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SET LOCAL row_security = off;
 SET LOCAL search_path = pg_catalog, public;
 SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, YMD';
 SET LOCAL IntervalStyle = 'iso_8601'; SET LOCAL bytea_output = 'hex'; SET LOCAL extra_float_digits = 3`)
	if err != nil {
		return out, failure
	}
	// A physical replica shares the cluster/database identity but may be
	// stale. Refuse it rather than comparing against pre-rollback bytes.
	err = tx.QueryRow(ctx, `SELECT system_identifier::text, datname, oid FROM pg_control_system(), pg_database WHERE datname=current_database() AND NOT pg_is_in_recovery()`).Scan(&out.Cluster, &out.Database, &out.DatabaseOID)
	if err != nil {
		return out, failure
	}
	// Hash exact UTF-8 text, canonical stored JSONB text, and all remaining
	// persisted fields in PostgreSQL. The last hash includes lifecycle stamps,
	// attribution, pending digest, validation timestamps and derived fields.
	rows, err := tx.Query(ctx, `SELECT owner_user_id::text, id::text, path::text, version, review_generation, deleted_at IS NOT NULL,
   encode(sha256(convert_to(body,'UTF8')),'hex'),
   encode(sha256(convert_to(meta::text,'UTF8')),'hex'),
   encode(sha256(convert_to(((to_jsonb(m) - ARRAY['body','meta','pending_body']) ||
     jsonb_build_object('pending_sha256',encode(sha256(convert_to(pending_body,'UTF8')),'hex')))::text,'UTF8')),'hex')
 FROM conversations.memory m
 WHERE path ~ 'user.auto-load.*{1,}' OR path ~ 'projects.*{1}.auto-load.*{1,}' OR path ~ 'projects.*{1}.identity'
 ORDER BY owner_user_id,id`)
	if err != nil {
		return out, failure
	}
	out.Rows = make([]protectedRow, 0)
	for rows.Next() {
		var r protectedRow
		if err := rows.Scan(&r.Owner, &r.ID, &r.Path, &r.Version, &r.Generation, &r.Deleted, &r.BodySHA256, &r.MetaSHA256, &r.RowSHA256); err != nil {
			rows.Close()
			return MemoryReentrySnapshot{}, failure
		}
		out.Rows = append(out.Rows, r)
	}
	if rows.Err() != nil || tx.Commit(ctx) != nil {
		return MemoryReentrySnapshot{}, failure
	}
	out.Format, out.Count = memoryReentryFormat, len(out.Rows)
	if !out.valid() {
		return MemoryReentrySnapshot{}, failure
	}
	return out, nil
}

func reentrySHA(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

func isReentrySHA(s string) bool {
	decoded, err := hex.DecodeString(s)
	return err == nil && len(decoded) == sha256.Size && hex.EncodeToString(decoded) == s
}

func (s MemoryReentrySnapshot) valid() bool {
	cluster, err := strconv.ParseUint(s.Cluster, 10, 64)
	if s.Format != memoryReentryFormat || err != nil || cluster == 0 || s.Database == "" || s.DatabaseOID == 0 || s.Rows == nil || len(s.Rows) != s.Count {
		return false
	}
	prev := ""
	seen := make(map[string]bool, len(s.Rows))
	for _, r := range s.Rows {
		key := r.Owner + r.ID
		owner, e1 := uuid.Parse(r.Owner)
		id, e2 := uuid.Parse(r.ID)
		if key <= prev || e1 != nil || owner == uuid.Nil || owner.String() != r.Owner || e2 != nil || id == uuid.Nil || id.String() != r.ID || seen[r.ID] || r.Path == "" || !isReentrySHA(r.BodySHA256) || !isReentrySHA(r.MetaSHA256) || !isReentrySHA(r.RowSHA256) {
			return false
		}
		seen[r.ID], prev = true, key
	}
	return true
}

// WriteMemoryReentryBaseline only creates a new 0600 file. Store the returned
// digest separately from the file in the trusted cutover record, not a sidecar
// that can be replaced along with it. No digest is returned on partial write.
func WriteMemoryReentryBaseline(path string, snapshot MemoryReentrySnapshot) (string, error) {
	failure := errors.New("could not create private protected inventory (requires a new file in a trusted directory)")
	if !snapshot.valid() {
		return "", failure
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		return "", failure
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", failure
	}
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return "", failure
	}
	return reentrySHA(data), nil
}

// ReadMemoryReentryBaseline refuses missing, changed, insecure or incomplete
// input, even if it could be interpreted as an empty inventory.
func ReadMemoryReentryBaseline(path, digest string) (MemoryReentrySnapshot, error) {
	var out MemoryReentrySnapshot
	failure := errors.New("protected baseline missing, untrusted or incomplete; keep rendering disabled and require review of every current protected entry")
	info, err := os.Lstat(path)
	if err != nil || !isReentrySHA(digest) || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return out, failure
	}
	f, err := os.Open(path)
	if err != nil {
		return out, failure
	}
	defer func() { _ = f.Close() }()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) || actual.Mode().Perm()&0077 != 0 {
		return out, failure
	}
	data, err := io.ReadAll(f)
	if err != nil || reentrySHA(data) != digest || json.Unmarshal(data, &out) != nil {
		return MemoryReentrySnapshot{}, failure
	}
	if out.Format != 0 && out.Format != memoryReentryFormat {
		return MemoryReentrySnapshot{}, errors.New("protected baseline format is unsupported; keep rendering disabled and require review of every current protected entry")
	}
	if !out.valid() {
		return MemoryReentrySnapshot{}, failure
	}
	// The writer emits one canonical document; reject duplicate JSON fields,
	// missing fields, unknown fields and noncanonical encodings.
	canonical, err := json.Marshal(out)
	if err != nil || !bytes.Equal(canonical, data) {
		return MemoryReentrySnapshot{}, failure
	}
	return out, nil
}

type MemoryReentryDifference struct{ Kind, Owner, ID string }

// CompareMemoryReentry compares owner/ID, and reports no row contents. Owner
// changes surface as removal for the old owner and addition for the new one.
func CompareMemoryReentry(baseline, current MemoryReentrySnapshot) ([]MemoryReentryDifference, error) {
	if !baseline.valid() || !current.valid() || baseline.Cluster != current.Cluster || baseline.Database != current.Database || baseline.DatabaseOID != current.DatabaseOID {
		return nil, errors.New("protected inventory cannot be compared to the baseline for this database; keep rendering disabled and require owner review")
	}
	var differences []MemoryReentryDifference
	i, j := 0, 0
	for i < len(baseline.Rows) || j < len(current.Rows) {
		switch {
		case j == len(current.Rows) || (i < len(baseline.Rows) && baseline.Rows[i].Owner+baseline.Rows[i].ID < current.Rows[j].Owner+current.Rows[j].ID):
			r := baseline.Rows[i]
			differences = append(differences, MemoryReentryDifference{"removed", r.Owner, r.ID})
			i++
		case i == len(baseline.Rows) || current.Rows[j].Owner+current.Rows[j].ID < baseline.Rows[i].Owner+baseline.Rows[i].ID:
			r := current.Rows[j]
			differences = append(differences, MemoryReentryDifference{"added", r.Owner, r.ID})
			j++
		default:
			if baseline.Rows[i] != current.Rows[j] {
				r := current.Rows[j]
				differences = append(differences, MemoryReentryDifference{"changed", r.Owner, r.ID})
			}
			i++
			j++
		}
	}
	return differences, nil
}
