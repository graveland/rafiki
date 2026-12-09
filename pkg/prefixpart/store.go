// SPDX-License-Identifier: Apache-2.0

package prefixpart

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Execer executes the part insert, using either a pool or a transaction.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Querier executes or queries SQL through a pgx pool or transaction.
type Querier interface {
	Execer
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// RowsExec adapts a driver-independent executor such as conv.TxExec to Execer.
type RowsExec func(ctx context.Context, sql string, args ...any) (int64, error)

// Exec forwards the statement to the underlying executor. StoreParts only
// needs its error, so the command tag is empty.
func (f RowsExec) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	_, err := f(ctx, sql, args...)
	return pgconn.CommandTag{}, err
}

// StoreParts inserts a batch idempotently in ascending hash order. To keep
// that lock order across a transaction, gather and deduplicate all parts and
// call StoreParts once per transaction. An empty batch issues no statement.
func StoreParts(ctx context.Context, x Execer, parts []Part) error {
	if len(parts) == 0 {
		return nil
	}
	parts = slices.Clone(parts)
	slices.SortFunc(parts, func(a, b Part) int { return bytes.Compare(a.Hash[:], b.Hash[:]) })
	hashes := make([][]byte, len(parts))
	contents := make([]json.RawMessage, len(parts))
	sizes := make([]int32, len(parts))
	for i := range parts {
		hashes[i] = parts[i].Hash[:]
		contents[i] = parts[i].Content
		sizes[i] = int32(len(parts[i].Content))
	}
	_, err := x.Exec(ctx, `INSERT INTO conversations.prefix_part (hash, content, bytes)
SELECT * FROM unnest($1::bytea[], $2::jsonb[], $3::int[])
ORDER BY 1 ON CONFLICT (hash) DO NOTHING`, hashes, contents, sizes)
	if err != nil {
		return fmt.Errorf("prefixpart: store parts: %w", err)
	}
	return nil
}

// ExpandPrefix returns canonical JSON. Set split only when row metadata proves
// the envelope was written by Split. Unsplit envelopes are canonicalized without
// inspecting markers. Split envelopes need at most one query to fetch parts.
func ExpandPrefix(ctx context.Context, q Querier, envelope []byte, split bool) ([]byte, error) {
	if !split {
		return Canonical(envelope)
	}
	refs, err := Refs(envelope)
	if err != nil {
		return nil, err
	}
	contents := make(map[[32]byte][]byte, len(refs))
	if len(refs) > 0 {
		hashes := make([][]byte, len(refs))
		for i := range refs {
			hashes[i] = refs[i][:]
		}
		rows, err := q.Query(ctx, `SELECT hash, content FROM conversations.prefix_part WHERE hash = ANY($1)`, hashes)
		if err != nil {
			return nil, fmt.Errorf("prefixpart: query parts: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var hash, content []byte
			if err := rows.Scan(&hash, &content); err != nil {
				return nil, fmt.Errorf("prefixpart: read part: %w", err)
			}
			if len(hash) != 32 {
				return nil, fmt.Errorf("prefixpart: invalid stored hash length %d", len(hash))
			}
			contents[[32]byte(hash)] = content
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("prefixpart: read parts: %w", err)
		}
	}
	return Expand(envelope, func(hash [32]byte) ([]byte, bool) {
		content, ok := contents[hash]
		return content, ok
	})
}
