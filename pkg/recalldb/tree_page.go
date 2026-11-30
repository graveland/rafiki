// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/recall"
)

const (
	memoryPreviewColumns        = memoryColumnsBeforeBody + `left(split_part(body, chr(10), 1), 120)` + memoryColumnsAfterBody
	memoryPreviewColumnsBounded = memoryColumnsBeforeBody + `left(split_part(body, chr(10), 1), 120)` +
		memoryMetaBound + memoryColumnsAfterMeta
	memoryMetaBound = `, CASE WHEN octet_length(meta::text) <= 8192 THEN meta END`
	memoryTreeOrder = ` ORDER BY memory.path, memory.name`
	treePageBytes   = 16 << 20
)

// MemoryTree returns a bounded keyset page over the owner's live subtree.
func (s *Store) MemoryTree(ctx context.Context, owner, path string, o recall.TreeOpts) (recall.TreePage, error) {
	if o.LegacyUnpaged {
		return s.memoryTreeUnpaged(ctx, owner, path, o)
	}
	b, err := treeSubtree(owner, path, o.Depth)
	if err != nil {
		return recall.TreePage{}, err
	}
	limit := o.Limit
	if limit < 0 || limit > recall.TreePageLimit {
		return recall.TreePage{}, fmt.Errorf("%w: limit must be between 0 and %d", recall.ErrTreePage, recall.TreePageLimit)
	}
	if limit == 0 {
		limit = recall.TreePageLimit
	}
	token := o.PageToken
	o.PageToken = ""
	o.Limit = 0 // Allow the caller to resize subsequent pages.
	key, err := json.Marshal(treeQuery{Owner: owner, Path: path, Options: o})
	if err != nil {
		return recall.TreePage{}, fmt.Errorf("%w: invalid filter timestamp", recall.ErrTreePage)
	}
	scope := sha256.Sum256(key)
	asOf := time.Now().UTC().Truncate(time.Microsecond)
	ctx, cancel := context.WithTimeout(ctx, treePageTimeout)
	defer cancel()
	var page recall.TreePage
	err = withTreePageSnapshot(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		page, err = readTreePage(ctx, tx, owner, o, token, limit, scope, asOf, b)
		return err
	})
	return page, err
}

func readTreePage(ctx context.Context, tx pgx.Tx, owner string, o recall.TreeOpts, token string, limit int, scope [sha256.Size]byte, asOf time.Time, b *sqlb) (recall.TreePage, error) {
	if token != "" {
		cursor, err := treeCursor(ctx, tx, owner, token, scope, b)
		if err != nil {
			return recall.TreePage{}, err
		}
		asOf = cursor
	}
	if o.ExpiredOnly {
		b.WriteString(` AND valid_until <= ` + b.arg(asOf))
	}
	if o.UnverifiedSince != nil {
		b.WriteString(` AND coalesce(verified_at, updated_at) < ` + b.arg(ceilMicrosecond(*o.UnverifiedSince)))
	}
	if o.UnreadSince != nil {
		b.WriteString(` AND (read_at IS NULL OR read_at < ` + b.arg(ceilMicrosecond(*o.UnreadSince)) + `)`)
	}
	columns := memoryColumns
	if o.OmitBody {
		columns = memoryPreviewColumns
	}
	where, countArgs := b.String(), b.args
	rows, err := tx.Query(ctx, `SELECT `+columns+` FROM conversations.memory WHERE `+where+memoryTreeOrder+` LIMIT `+b.arg(limit+1), b.args...)
	if err != nil {
		return recall.TreePage{}, err
	}
	defer rows.Close()
	var page recall.TreePage
	remaining := treePageBytes - 512 // Envelope and cursor.
	for rows.Next() {
		if len(page.Rows) == limit {
			page.NextPageToken = encodeTreeCursor(scope, asOf, page.Rows[len(page.Rows)-1].ID)
			break
		}
		m, err := scanMemory(rows)
		if err != nil {
			return recall.TreePage{}, err
		}
		// A JSON string byte can need up to six bytes after escaping. The
		// fixed allowance covers field names, identifiers and timestamps.
		size := treeRowBytes(m)
		if size > treePageBytes-512 {
			m.Truncated = true
			m.Body, _, _ = strings.Cut(m.Body, "\n")
			if len(m.Body) > 480 {
				m.Body = cutUTF8(m.Body, 480)
			}
			if treeRowBytes(m) > treePageBytes-512 {
				m.Meta = nil // GetMemory still returns the complete metadata.
			}
			size = treeRowBytes(m)
		}
		if size > remaining {
			if len(page.Rows) == 0 {
				return recall.TreePage{}, fmt.Errorf("%w: memory row exceeds the page byte budget", recall.ErrTreePage)
			}
			page.NextPageToken = encodeTreeCursor(scope, asOf, page.Rows[len(page.Rows)-1].ID)
			break
		}
		page.Rows = append(page.Rows, m)
		remaining -= size
	}
	if err := rows.Err(); err != nil {
		return recall.TreePage{}, err
	}
	if page.NextPageToken != "" {
		rows.Close()
		if err := rows.Err(); err != nil {
			return recall.TreePage{}, err
		}
		var count int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM conversations.memory WHERE `+where, countArgs...).Scan(&count); err != nil {
			return recall.TreePage{}, err
		}
		page.RemainingCount = count - int64(len(page.Rows))
	}
	return page, nil
}

func treeRowBytes(m recall.Memory) int {
	return 512 + 6*(len(m.Path)+len(m.Name)+len(m.Body)+len(m.Meta)+len(m.UpdatedByChildID))
}

func cutUTF8(s string, limit int) string {
	for limit < len(s) && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit]
}

func (s *Store) memoryTreeUnpaged(ctx context.Context, owner, path string, o recall.TreeOpts) (recall.TreePage, error) {
	if owner == "" {
		return recall.TreePage{}, recall.ErrNoOwner
	}
	if err := recall.ValidPath(path); err != nil {
		return recall.TreePage{}, err
	}
	columns := memoryColumns
	if o.OmitBody {
		columns = memoryPreviewColumns
	}
	b := memorySubtree(owner, path, o.Depth)
	// The unqualified ORDER BY uses the projected path::text, then name.
	rows, err := s.pool.Query(ctx, `SELECT `+columns+` FROM conversations.memory WHERE `+b.String()+` ORDER BY path, name`, b.args...)
	if err != nil {
		return recall.TreePage{}, err
	}
	defer rows.Close()
	var page recall.TreePage
	for rows.Next() {
		m, err := scanMemory(rows)
		if err != nil {
			return recall.TreePage{}, err
		}
		page.Rows = append(page.Rows, m)
	}
	return page, rows.Err()
}

// ceilMicrosecond preserves a strict-before comparison with microsecond-precision Postgres values.
func ceilMicrosecond(t time.Time) time.Time {
	return t.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
}

type treeQuery struct {
	Owner, Path string
	Options     recall.TreeOpts
}

const (
	treeCursorPayload = 1 + sha256.Size + 8 + 16
	treeCursorBytes   = treeCursorPayload + 8
)

func encodeTreeCursor(scope [sha256.Size]byte, asOf time.Time, id string) string {
	var data [treeCursorBytes]byte
	data[0] = 1
	copy(data[1:], scope[:])
	binary.BigEndian.PutUint64(data[33:], uint64(asOf.UnixMicro()))
	uid := uuid.MustParse(id) // Selected from a UUID column.
	copy(data[41:], uid[:])
	checksum := sha256.Sum256(data[:treeCursorPayload])
	copy(data[treeCursorPayload:], checksum[:])
	return base64.RawURLEncoding.EncodeToString(data[:])
}

func treeCursor(ctx context.Context, tx pgx.Tx, owner, token string, scope [sha256.Size]byte, b *sqlb) (time.Time, error) {
	badToken := fmt.Errorf("%w: invalid page_token for this query", recall.ErrTreePage)
	if len(token) != base64.RawURLEncoding.EncodedLen(treeCursorBytes) {
		return time.Time{}, badToken
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(data) != treeCursorBytes || data[0] != 1 || !bytes.Equal(data[1:33], scope[:]) {
		return time.Time{}, badToken
	}
	// Check accidental corruption, not authorization. Owner identity comes
	// from the caller and both SQL reads enforce it independently of the token.
	checksum := sha256.Sum256(data[:treeCursorPayload])
	if !bytes.Equal(data[treeCursorPayload:], checksum[:8]) {
		return time.Time{}, badToken
	}
	asOf := time.UnixMicro(int64(binary.BigEndian.Uint64(data[33:41]))).UTC()
	if asOf.Year() < 1 || asOf.Year() > 9999 {
		return time.Time{}, badToken
	}
	// A move inserts a new ID, and deletes leave a tombstone. The owner-scoped
	// anchor still provides its original ordering key after either mutation.
	var path, name string
	err = tx.QueryRow(ctx, `SELECT path::text, name FROM conversations.memory WHERE owner_user_id = $1::uuid AND id = $2::uuid`, owner, uuid.UUID(data[41:treeCursorPayload]).String()).Scan(&path, &name)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, badToken
	}
	if err != nil {
		return time.Time{}, err
	}
	b.WriteString(` AND (path, name) > (` + b.arg(path) + `::ltree, ` + b.arg(name) + `::text)`)
	return asOf, nil
}

func treeSubtree(owner, path string, depth int) (*sqlb, error) {
	if owner == "" {
		return nil, recall.ErrNoOwner
	}
	if path != "" {
		if err := recall.ValidPath(path); err != nil {
			return nil, err
		}
	}
	if depth < 0 {
		return nil, fmt.Errorf("%w: depth must be nonnegative", recall.ErrTreePage)
	}
	return memorySubtree(owner, path, depth), nil
}

// MemoryTreeOutline returns enough previews to fill the agent's character
// budget and counts all matches in the same statement snapshot. A rendered
// line is longer than ten runes even without its path, name or preview.
func (s *Store) MemoryTreeOutline(ctx context.Context, owner, path string, depth int) ([]recall.Memory, int, error) {
	b, err := treeSubtree(owner, path, depth)
	if err != nil {
		return nil, 0, err
	}
	rows, err := s.pool.Query(ctx, `SELECT path::text, name, left(split_part(body, chr(10), 1), 120), octet_length(body), version, count(*) OVER () FROM conversations.memory WHERE `+b.String()+memoryTreeOrder+` LIMIT `+b.arg(recall.TreeMaxChars/10+1), b.args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []recall.Memory
	var total int
	for rows.Next() {
		var m recall.Memory
		if err := rows.Scan(&m.Path, &m.Name, &m.Body, &m.Size, &m.Version, &total); err != nil {
			return nil, 0, err
		}
		out = append(out, m)
	}
	return out, total, rows.Err()
}
