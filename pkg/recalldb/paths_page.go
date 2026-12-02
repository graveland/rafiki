// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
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

// MemoryPathsPage returns an index page, optionally followed by direct memory
// previews in the same snapshot and within the same row and byte budgets.
func (s *Store) MemoryPathsPage(ctx context.Context, owner, prefix string, o recall.PathsOpts) (recall.PathsPage, error) {
	return s.memoryPathsPage(ctx, owner, prefix, o, treePageBytes-512)
}

func (s *Store) memoryPathsPage(ctx context.Context, owner, prefix string, o recall.PathsOpts, budget int) (recall.PathsPage, error) {
	if o.Limit < 0 || o.Limit > recall.TreePageLimit {
		return recall.PathsPage{}, fmt.Errorf("%w: limit must be between 0 and %d", recall.ErrTreePage, recall.TreePageLimit)
	}
	if o.Children && o.Depth != 0 || o.IncludeMemories && !o.Children {
		return recall.PathsPage{}, fmt.Errorf("%w: children requires zero depth; include_memories requires children", recall.ErrTreePage)
	}
	a, err := memoryReadActor(ctx, owner)
	if err != nil {
		return recall.PathsPage{}, err
	}
	showAnchors := a.NamedHuman()
	b, err := treeSubtree(owner, prefix, o.Depth, showAnchors)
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
		cursor, err = decodePathsCursor(token, scope, o.IncludeMemories)
		if err != nil {
			return recall.PathsPage{}, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, treePageTimeout)
	defer cancel()
	var page recall.PathsPage
	err = withTreePageSnapshot(ctx, s.pool, treePageTimeout, func(tx pgx.Tx) error {
		var last pathsCursor
		var more bool
		if cursor.phase != pathsDirect {
			var err error
			last, more, err = readPathGroups(ctx, tx, owner, prefix, o, b, cursor, limit, &budget, &page, showAnchors)
			if err != nil {
				return err
			}
		}
		// Direct memories follow all paths. If paths fill this page, only
		// test whether there is a direct row to continue to.
		if !more && o.IncludeMemories {
			directLast, directMore, err := readDirectPreviews(ctx, tx, owner, prefix, cursor.id, cursor.phase == pathsDirect, limit-len(page.Paths), &budget, &page, showAnchors)
			if err != nil {
				return err
			}
			more = directMore
			if directLast != uuid.Nil {
				last = pathsCursor{phase: pathsDirect, id: directLast}
			}
		}
		if more {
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
	sources := pathSources(b, owner, prefix, o.Depth)
	key := "entries.path"
	where := "true"
	if o.Children {
		level := `nlevel(` + b.arg(prefix) + `::ltree)`
		where = `nlevel(path) > ` + level
		key = `CASE WHEN nlevel(path) > ` + level + ` THEN subpath(path, 0, ` + level + ` + 1) END`
	}
	if anchor.id != uuid.Nil {
		// Memory tombstones and dropped tasks retain the original order key.
		var orderKey string
		table, column := "conversations.memory", "path"
		if anchor.phase == pathsTaskGroup {
			table, column = "conversations.tasks", "scope"
		}
		keySQL := column
		args := []any{owner, anchor.id}
		if o.Children {
			keySQL = `subpath(` + column + `, 0, nlevel($3::ltree) + 1)`
			args = append(args, prefix)
		}
		var visibility string
		if anchor.phase == pathsMemoryGroup {
			visibility = memoryAnchorFilter(showAnchors)
		}
		if err := tx.QueryRow(ctx, `SELECT `+keySQL+`::text FROM `+table+` WHERE owner_user_id = $1::uuid AND id = $2::uuid`+visibility, args...).Scan(&orderKey); err != nil {
			return pathsCursor{}, false, pathsAnchorError(err)
		}
		where += ` AND ` + key + ` > ` + b.arg(orderKey) + `::ltree`
	}
	// Prefer an immutable memory anchor on mixed groups, and use a task UUID
	// where there is no memory. No body or metadata participates in grouping.
	rows, err := tx.Query(ctx, `SELECT (`+key+`)::text, count(*) FILTER (WHERE NOT is_task), count(*) FILTER (WHERE is_task), max(updated_at),
		coalesce(min(id::text) FILTER (WHERE NOT is_task), min(id::text))::uuid
		FROM `+sources+` WHERE `+where+` GROUP BY `+key+` ORDER BY `+key+` LIMIT `+b.arg(limit+1), b.args...)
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
		if err := rows.Scan(&p.Path, &p.Memories, &p.Tasks, &p.UpdatedAt, &id); err != nil {
			return pathsCursor{}, false, err
		}
		size := 128 + 6*len(p.Path)
		if size > *budget {
			if len(page.Paths) == 0 {
				return pathsCursor{}, false, fmt.Errorf("%w: path row exceeds the page byte budget", recall.ErrTreePage)
			}
			rows.Close()
			return last, true, rows.Err()
		}
		*budget -= size
		page.Paths = append(page.Paths, p)
		last = pathsCursor{phase: pathsMemoryGroup, id: id}
		if p.Memories == 0 {
			last.phase = pathsTaskGroup
		}
	}
	return last, false, rows.Err()
}

func readDirectPreviews(ctx context.Context, tx pgx.Tx, owner, prefix string, anchor uuid.UUID, direct bool, slots int, budget *int, page *recall.PathsPage, showAnchors bool) (uuid.UUID, bool, error) {
	b := visibleMemorySubtree(owner, "", 0, showAnchors)
	b.WriteString(` AND path = ` + b.arg(prefix) + `::ltree`)
	if direct {
		var name string
		if err := tx.QueryRow(ctx, `SELECT name FROM conversations.memory WHERE owner_user_id = $1::uuid AND id = $2::uuid AND path = $3::ltree`+memoryAnchorFilter(showAnchors), owner, anchor, prefix).Scan(&name); err != nil {
			return uuid.Nil, false, pathsAnchorError(err)
		}
		b.WriteString(` AND name > ` + b.arg(name))
	}
	if slots == 0 {
		var more bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.memory WHERE `+b.String()+`)`, b.args...).Scan(&more)
		return uuid.Nil, more, err
	}
	// Only project bounded metadata; GetMemory returns the full row.
	columns := memoryPreviewColumnsBounded
	rows, err := tx.Query(ctx, `SELECT `+columns+` FROM conversations.memory WHERE `+b.String()+` ORDER BY memory.name LIMIT `+b.arg(slots+1), b.args...)
	if err != nil {
		return uuid.Nil, false, err
	}
	defer rows.Close()
	var last uuid.UUID
	for rows.Next() {
		if len(page.Memories) == slots {
			rows.Close()
			return last, true, rows.Err()
		}
		m, err := scanMemory(rows)
		if err != nil {
			return uuid.Nil, false, err
		}
		m.Truncated = m.Meta == nil
		size := treeRowBytes(m)
		if size > *budget {
			if len(page.Paths)+len(page.Memories) == 0 {
				return uuid.Nil, false, fmt.Errorf("%w: memory preview exceeds the page byte budget", recall.ErrTreePage)
			}
			rows.Close()
			return last, true, rows.Err()
		}
		*budget -= size
		page.Memories = append(page.Memories, m)
		last = uuid.MustParse(m.ID) // Selected from a UUID column.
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

// The cursor stores only the phase, a representative immutable row ID and a
// MAC. It allocates no server-side pagination state and is local to this daemon.
type pathsCursor struct {
	phase byte
	id    uuid.UUID
}

const (
	pathsMemoryGroup byte = iota
	pathsDirect
	pathsTaskGroup
)

var pathsCursorKey = rand.Text()

const pathsCursorBytes = 1 + 16 + sha256.Size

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
	copy(data[17:], pathsCursorMAC(scope, data[:17]))
	return base64.RawURLEncoding.EncodeToString(data[:])
}

func decodePathsCursor(token string, scope [sha256.Size]byte, includeMemories bool) (pathsCursor, error) {
	if len(token) != base64.RawURLEncoding.EncodedLen(pathsCursorBytes) {
		return pathsCursor{}, errPathsCursor
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(data) != pathsCursorBytes || data[0] > pathsTaskGroup || data[0] == pathsDirect && !includeMemories || !hmac.Equal(data[17:], pathsCursorMAC(scope, data[:17])) {
		return pathsCursor{}, errPathsCursor
	}
	return pathsCursor{phase: data[0], id: uuid.UUID(data[1:17])}, nil
}
