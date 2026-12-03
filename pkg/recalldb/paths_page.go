// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/recall"
)

const (
	treePageTimeout             = 5 * time.Second
	memoryPreviewColumnsBounded = memoryColumnsBeforeBody + `left(split_part(body, chr(10), 1), 120),
		CASE WHEN octet_length(meta::text) <= 8192 THEN meta END` + memoryColumnsAfterMeta
)

func withTreePageSnapshot(ctx context.Context, pool *pgxpool.Pool, statementTimeout time.Duration, read func(pgx.Tx) error) error {
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', $1, true), set_config('work_mem', '4MB', true)`, statementTimeout.String()); err != nil {
			return err
		}
		return read(tx)
	})
	return pathsPageError(ctx, err)
}

func pathsPageError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	// A canceled caller takes precedence over any concurrent database error.
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return recall.ErrPathsPageTimeout
	}
	// SQLSTATE 57014 also covers explicit query cancellation. PostgreSQL's
	// message distinguishes statement_timeout from those other cancellations.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "57014" && pgErr.Message == "canceling statement due to statement timeout" {
		return recall.ErrPathsPageTimeout
	}
	return err
}

const pathsPageBytes = treePageBytes - 512 // Envelope and cursor.

// MemoryPaths returns a complete node listing or refuses if it cannot fit in one page.
func (s *Store) MemoryPaths(ctx context.Context, owner, prefix string, depth int) ([]recall.PathCount, error) {
	page, err := s.memoryPathListing(ctx, owner, prefix, recall.PathsOpts{Depth: depth}, pathsPageBytes, false)
	return page.Paths, err
}

// MemoryPathsPage returns one bounded page of memory and task path nodes.
func (s *Store) MemoryPathsPage(ctx context.Context, owner, prefix string, o recall.PathsOpts) (recall.PathsPage, error) {
	return s.memoryPathsPage(ctx, owner, prefix, o, pathsPageBytes)
}

func (s *Store) memoryPathsPage(ctx context.Context, owner, prefix string, o recall.PathsOpts, budget int) (recall.PathsPage, error) {
	return s.memoryPathListing(ctx, owner, prefix, o, budget, true)
}

func (s *Store) memoryPathListing(ctx context.Context, owner, prefix string, o recall.PathsOpts, budget int, paged bool) (recall.PathsPage, error) {
	if o.Limit < 0 || o.Limit > recall.TreePageLimit {
		return recall.PathsPage{}, fmt.Errorf("%w: limit must be between 0 and %d", recall.ErrTreePage, recall.TreePageLimit)
	}
	if o.Depth < 0 {
		return recall.PathsPage{}, fmt.Errorf("%w: depth must be nonnegative", recall.ErrTreePage)
	}
	if o.Children && o.Depth != 0 {
		return recall.PathsPage{}, fmt.Errorf("%w: children requires zero depth", recall.ErrTreePage)
	}
	a, err := memoryReadActor(ctx, owner)
	if err != nil {
		return recall.PathsPage{}, err
	}
	showAnchors := a.NamedHuman()
	b, err := treeSubtree(owner, prefix, 0, showAnchors)
	if err != nil {
		return recall.PathsPage{}, err
	}
	limit, token := o.Limit, o.PageToken
	if limit == 0 {
		limit = recall.TreePageLimit
	}
	o.Limit, o.PageToken = 0, ""
	query, err := json.Marshal(struct {
		Owner, Prefix string
		Options       recall.PathsOpts
		ShowAnchors   bool
	}{owner, prefix, o, showAnchors})
	if err != nil {
		return recall.PathsPage{}, err
	}
	scope := sha256.Sum256(query)
	var cursor pathsCursor
	if token != "" {
		cursor, err = decodePathsCursor(token, scope)
		if err != nil {
			return recall.PathsPage{}, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, treePageTimeout)
	defer cancel()
	maxBytes := budget
	var page recall.PathsPage
	err = withTreePageSnapshot(ctx, s.pool, treePageTimeout, func(tx pgx.Tx) error {
		last, more, err := readPathGroups(ctx, tx, owner, prefix, o, b, cursor, limit, &budget, &page, showAnchors)
		if err != nil {
			return err
		}

		if more {
			if !paged {
				return &recall.MemoryPathsLimitError{MaxNodes: limit, MaxBytes: maxBytes}
			}
			if len(page.Paths) == 0 {
				return fmt.Errorf("%w: path row exceeds the page byte budget", recall.ErrTreePage)
			}
			page.NextPageToken = encodePathsCursor(last, scope)
		}
		return nil
	})
	if err != nil {
		return recall.PathsPage{}, err
	}
	return page, nil
}

func readPathGroups(ctx context.Context, tx pgx.Tx, owner, prefix string, o recall.PathsOpts, b *sqlb, anchor pathsCursor, limit int, budget *int, page *recall.PathsPage, showAnchors bool) (pathsCursor, bool, error) {
	sources := pathSources(b, owner, prefix)
	depth := o.Depth
	if o.Children {
		depth = 1
	}
	nodes := pathNodes(b, sources, prefix, depth)
	where := "true"
	if anchor.id != uuid.Nil {
		// A representative row and the node level recover the seek key.
		// Memory tombstones and dropped tasks retain their path.
		table, column, visibility := "conversations.memory", "path", memoryAnchorFilter(showAnchors)
		if anchor.phase == pathsTaskGroup {
			table, column, visibility = "conversations.tasks", "scope", ""
		}
		var orderKey string
		if err := tx.QueryRow(ctx, `SELECT subpath(`+column+`, 0, $3)::text FROM `+table+` WHERE owner_user_id = $1::uuid AND id = $2::uuid AND nlevel(`+column+`) >= $3`+visibility, owner, anchor.id, anchor.level).Scan(&orderKey); err != nil {
			return pathsCursor{}, false, pathsAnchorError(err)
		}
		where = `node > ` + b.arg(orderKey) + `::ltree`
	}
	rows, err := tx.Query(ctx, `SELECT node::text, bool_or(NOT is_task AND path = node), count(*) FILTER (WHERE NOT is_task), count(*) FILTER (WHERE is_task), max(updated_at),
        coalesce(min(id::text) FILTER (WHERE NOT is_task), min(id::text))::uuid, nlevel(node)
        FROM `+nodes+` WHERE `+where+` GROUP BY node ORDER BY node LIMIT `+b.arg(limit+1), b.args...)
	if err != nil {
		return pathsCursor{}, false, err
	}
	defer rows.Close()
	var last pathsCursor
	for rows.Next() {
		if len(page.Paths) == limit {
			rows.Close()
			return last, true, rows.Err()
		}
		var p recall.PathCount
		var id uuid.UUID
		var level int32
		if err := rows.Scan(&p.Path, &p.Memory, &p.Memories, &p.Tasks, &p.UpdatedAt, &id, &level); err != nil {
			return pathsCursor{}, false, err
		}
		size := 128 + 6*len(p.Path)
		if size > *budget {
			rows.Close()
			return last, true, rows.Err()
		}
		*budget -= size
		page.Paths = append(page.Paths, p)
		last = pathsCursor{phase: pathsMemoryGroup, id: id, level: level}
		if p.Memories == 0 {
			last.phase = pathsTaskGroup
		}
	}
	return last, false, rows.Err()
}

var errPathsCursor = fmt.Errorf("%w: invalid page_token for this query", recall.ErrTreePage)

func pathsAnchorError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return errPathsCursor
	}
	return err
}

// The cursor stores only the phase, a representative row ID, its node level and a
// MAC. It allocates no server-side pagination state and is local to this daemon.
type pathsCursor struct {
	phase byte
	id    uuid.UUID
	level int32
}

const (
	pathsMemoryGroup byte = iota
	pathsTaskGroup
)

var pathsCursorKey = rand.Text()

const pathsCursorBytes = 1 + 16 + 4 + sha256.Size

func pathsCursorMAC(scope [sha256.Size]byte, data []byte) []byte {
	mac := hmac.New(sha256.New, []byte(pathsCursorKey))
	mac.Write(scope[:])
	mac.Write(data)
	return mac.Sum(nil)
}

func encodePathsCursor(cursor pathsCursor, scope [sha256.Size]byte) string {
	var data [pathsCursorBytes]byte
	data[0] = cursor.phase
	copy(data[1:17], cursor.id[:])
	binary.BigEndian.PutUint32(data[17:21], uint32(cursor.level))
	copy(data[21:], pathsCursorMAC(scope, data[:21]))
	return base64.RawURLEncoding.EncodeToString(data[:])
}

func decodePathsCursor(token string, scope [sha256.Size]byte) (pathsCursor, error) {
	if len(token) != base64.RawURLEncoding.EncodedLen(pathsCursorBytes) {
		return pathsCursor{}, errPathsCursor
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(data) != pathsCursorBytes || data[0] > pathsTaskGroup || !hmac.Equal(data[21:], pathsCursorMAC(scope, data[:21])) {
		return pathsCursor{}, errPathsCursor
	}
	return pathsCursor{phase: data[0], id: uuid.UUID(data[1:17]), level: int32(binary.BigEndian.Uint32(data[17:21]))}, nil
}
