// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

const compactPrefixesVacuum = `To return the freed space to the operating system, stop the daemon and run:
  rafikid db psql -- -c 'VACUUM FULL conversations.conversation_turn'`

func newDbCompactPrefixesCmd() *cobra.Command {
	var opts compactPrefixesOptions
	cmd := &cobra.Command{
		Use:   "compact-prefixes",
		Short: "Deduplicate stored request envelopes in completed turns",
		Long: `Deduplicate stored request envelopes in resumable batches. Upgrade every
daemon writer on this database before running; upgraded daemons may stay online.
Pending and error turns are not rewritten. Use --dry-run to inventory rows.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if opts.batch < 1 {
				return errors.New("--batch must be positive")
			}
			db, err := cmd.Flags().GetString("db")
			if err != nil {
				return err
			}
			if db == "" {
				return errors.New("--db (or RAFIKI_DB) is required")
			}
			ctx := cmd.Context()
			pool, closePool, err := openResolvedDatabasePool(ctx, db)
			if err != nil {
				return err
			}
			defer closePool()
			opts.progress = cmd.ErrOrStderr()
			_, err = compactPrefixes(ctx, pool, opts)
			if err != nil || opts.dryRun {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), compactPrefixesVacuum)
			return err
		},
	}
	cmd.Flags().IntVar(&opts.batch, "batch", 200, "maximum turns per transaction")
	cmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "report counts without compacting any turns")
	return cmd
}

type compactPrefixesOptions struct {
	batch          int
	dryRun         bool
	progress       io.Writer
	conversationID string // Empty in the CLI; tests scope every query to their own conversation.
	afterBatch     func() // Called after each nonempty batch commits.
	storeParts     func(context.Context, prefixpart.Execer, []prefixpart.Part) error
}

var compactPrefixesSplit = prefixpart.Split

type compactPrefixesStats struct {
	converted, parts, before, after int64
	skipped                         int64 // Selected but not converted, including concurrent winners.
}

type compactPrefixesInventory struct {
	envelopes, missing, jsonNull, incomplete, keyed int64
}

func compactPrefixes(ctx context.Context, pool *pgxpool.Pool, opts compactPrefixesOptions) (compactPrefixesStats, error) {
	var total compactPrefixesStats
	var inventory compactPrefixesInventory
	var scope any
	if opts.conversationID != "" {
		scope = opts.conversationID
	}
	if err := pool.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE status = 'complete' AND prefix_key IS NULL AND prefix_content <> 'null'::jsonb),
		count(*) FILTER (WHERE status = 'complete' AND prefix_key IS NULL AND prefix_content IS NULL),
		count(*) FILTER (WHERE status = 'complete' AND prefix_key IS NULL AND prefix_content = 'null'::jsonb),
		count(*) FILTER (WHERE status <> 'complete' AND prefix_key IS NULL),
		count(*) FILTER (WHERE prefix_key IS NOT NULL)
	FROM conversations.conversation_turn WHERE ($1::uuid IS NULL OR conversation_id = $1)`, scope).Scan(
		&inventory.envelopes, &inventory.missing, &inventory.jsonNull, &inventory.incomplete, &inventory.keyed); err != nil {
		return total, fmt.Errorf("compact-prefixes: inventory: %w", err)
	}
	if _, err := fmt.Fprintf(opts.progress, "Starting inventory: %d complete envelopes, %d complete rows without an envelope, %d JSON null envelopes (unchanged), %d pending/error rows without a key (excluded), %d already keyed rows (excluded)\n",
		inventory.envelopes, inventory.missing, inventory.jsonNull, inventory.incomplete, inventory.keyed); err != nil || opts.dryRun {
		return total, err
	}
	if opts.storeParts == nil {
		opts.storeParts = prefixpart.StoreParts
	}
	batchCount := 0
	for _, phase := range []compactPrefixPhase{compactEnvelopes, compactMissing} {
		var cursor compactPrefixCursor
		for {
			next, stats, err := compactPrefixBatch(ctx, pool, opts, phase, cursor, scope)
			if err != nil {
				return total, fmt.Errorf("compact-prefixes: %s batch %d: %w", phase, batchCount+1, err)
			}
			if !next.id.Valid {
				break
			}
			cursor = next
			total.converted += stats.converted
			total.parts += stats.parts
			total.before += stats.before
			total.after += stats.after
			total.skipped += stats.skipped
			batchCount++
			if batchCount%10 == 0 {
				if _, err := fmt.Fprintf(opts.progress, "Batch %d (%s): %s\n", batchCount, phase, stats); err != nil {
					return total, err
				}
			}
			if opts.afterBatch != nil {
				opts.afterBatch()
			}
		}
	}
	_, err := fmt.Fprintf(opts.progress, "Compaction complete: %s. Starting inventory excluded %d pending/error and %d already keyed rows.\n", total, inventory.incomplete, inventory.keyed)
	return total, err
}

func (s compactPrefixesStats) String() string {
	return fmt.Sprintf("%d rows converted, %d parts written, prefix_content bytes before/after: %d/%d; %d selected but not converted (JSON null, no usable predecessor, or concurrent change)",
		s.converted, s.parts, s.before, s.after, s.skipped)
}

type compactPrefixPhase string

const (
	compactEnvelopes compactPrefixPhase = "envelopes"
	compactMissing   compactPrefixPhase = "missing envelopes"
)

type compactPrefixCursor struct {
	createdAt time.Time
	id        pgtype.UUID
}

type compactPrefixRow struct {
	compactPrefixCursor
	raw, rewritten []byte
	key            string
	before         int64
}

func compactPrefixBatch(ctx context.Context, pool *pgxpool.Pool, opts compactPrefixesOptions, phase compactPrefixPhase, cursor compactPrefixCursor, scope any) (compactPrefixCursor, compactPrefixesStats, error) {
	var next compactPrefixCursor
	var stats compactPrefixesStats
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		rows, err := selectCompactPrefixRows(ctx, tx, phase, cursor, scope, opts.batch)
		if err != nil || len(rows) == 0 {
			return err
		}
		next = rows[len(rows)-1].compactPrefixCursor
		if phase == compactEnvelopes {
			parts, err := proveCompactPrefixes(rows)
			if err != nil {
				return err
			}
			// All writers take part locks in hash order before modifying turn rows.
			// One call for the entire deduplicated batch preserves that order.
			exec := prefixpart.RowsExec(func(ctx context.Context, sql string, args ...any) (int64, error) {
				tag, err := tx.Exec(ctx, sql, args...)
				stats.parts += tag.RowsAffected()
				return tag.RowsAffected(), err
			})
			if err := opts.storeParts(ctx, exec, parts); err != nil {
				return err
			}
		}
		return updateCompactPrefixRows(ctx, tx, phase, rows, &stats)
	})
	return next, stats, err
}

func selectCompactPrefixRows(ctx context.Context, tx pgx.Tx, phase compactPrefixPhase, cursor compactPrefixCursor, scope any, batch int) ([]compactPrefixRow, error) {
	var after any
	if cursor.id.Valid {
		after = cursor.createdAt
	}
	const page = `
		WHERE status = 'complete' AND prefix_key IS NULL
		AND ($1::uuid IS NULL OR conversation_id = $1)
		AND ($2::timestamptz IS NULL OR (created_at, id) > ($2, $3::uuid))`
	const order = ` ORDER BY created_at, id LIMIT $4`
	if phase == compactEnvelopes {
		// Limit the keys before fetching and sizing potentially toasted payloads.
		rows, err := tx.Query(ctx, `WITH page AS MATERIALIZED (
			SELECT id, created_at FROM conversations.conversation_turn`+page+` AND prefix_content IS NOT NULL`+order+`
		) SELECT t.id, t.created_at, t.prefix_content, pg_column_size(t.prefix_content)::bigint
		  FROM page JOIN conversations.conversation_turn t USING (id, created_at)
		  ORDER BY t.created_at, t.id`, scope, after, cursor.id, batch)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, func(row pgx.CollectableRow) (r compactPrefixRow, err error) {
			err = row.Scan(&r.id, &r.createdAt, &r.raw, &r.before)
			return r, err
		})
	}
	rows, err := tx.Query(ctx, `SELECT id, created_at FROM conversations.conversation_turn`+page+` AND prefix_content IS NULL`+order, scope, after, cursor.id, batch)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (r compactPrefixRow, err error) {
		err = row.Scan(&r.id, &r.createdAt)
		return r, err
	})
}

func proveCompactPrefixes(rows []compactPrefixRow) ([]prefixpart.Part, error) {
	all := make(map[[32]byte]prefixpart.Part)
	for i := range rows {
		r := &rows[i]
		if err := proveCompactPrefix(r, all); err != nil {
			return nil, fmt.Errorf("turn %s: %w", r.id.String(), err)
		}
	}
	return slices.Collect(maps.Values(all)), nil
}

func proveCompactPrefix(r *compactPrefixRow, all map[[32]byte]prefixpart.Part) error {
	// Capture the expected bytes from raw JSONB before handing input to Split.
	want, err := prefixpart.Canonical(r.raw)
	if err != nil {
		return err
	}
	r.key, err = prefixpart.Key(r.raw)
	if err != nil || r.key == "" { // JSON null has no key or parts.
		return err
	}
	rewritten, parts, err := compactPrefixesSplit(r.raw)
	if err != nil {
		return err
	}
	local := make(map[[32]byte][]byte, len(parts))
	for _, p := range parts {
		if prior, ok := all[p.Hash]; ok && !bytes.Equal(prior.Content, p.Content) {
			return errors.New("split proof: conflicting contents for a part address")
		}
		local[p.Hash] = p.Content
		all[p.Hash] = p
	}
	got, err := prefixpart.Expand(rewritten, func(hash [32]byte) ([]byte, bool) {
		v, ok := local[hash]
		return v, ok
	})
	if err != nil {
		return fmt.Errorf("split proof: %w", err)
	}
	if !bytes.Equal(got, want) {
		return errors.New("split proof: expanded bytes differ from canonical source")
	}
	r.rewritten = rewritten
	return nil
}

const updateCompactEnvelope = `UPDATE conversations.conversation_turn
	SET prefix_content = $3::jsonb, prefix_key = $4
	WHERE id = $1 AND created_at = $2 AND status = 'complete' AND prefix_key IS NULL`

// Use the nearest stored envelope, not the nearest usable envelope. An error
// or JSON null can be the only witness to a newer prefix, so do not reach past
// it to an older key. A changed hash also makes inheritance unsafe.
const updateCompactMissing = `WITH predecessor AS MATERIALIZED (
	SELECT p.prefix_key, p.status, p.prefix_hash
	FROM conversations.conversation_turn t JOIN conversations.conversation_turn p
	  ON p.conversation_id = t.conversation_id AND (p.created_at, p.id) < (t.created_at, t.id)
	WHERE t.id = $1 AND t.created_at = $2 AND p.prefix_content IS NOT NULL
	ORDER BY p.created_at DESC, p.id DESC LIMIT 1
) UPDATE conversations.conversation_turn t SET prefix_key = p.prefix_key
	FROM predecessor p WHERE t.id = $1 AND t.created_at = $2 AND t.status = 'complete'
	AND t.prefix_key IS NULL AND t.prefix_content IS NULL
	AND p.status = 'complete' AND p.prefix_key IS NOT NULL AND p.prefix_hash IS NOT DISTINCT FROM t.prefix_hash`

func updateCompactPrefixRows(ctx context.Context, tx pgx.Tx, phase compactPrefixPhase, rows []compactPrefixRow, stats *compactPrefixesStats) error {
	batch := &pgx.Batch{}
	var ids []pgtype.UUID
	var times []time.Time
	for _, r := range rows {
		if phase == compactMissing {
			batch.Queue(updateCompactMissing, r.id, r.createdAt).Exec(func(tag pgconn.CommandTag) error {
				stats.converted += tag.RowsAffected()
				return nil
			})
		} else if r.key != "" {
			batch.Queue(updateCompactEnvelope, r.id, r.createdAt, r.rewritten, r.key).Exec(func(tag pgconn.CommandTag) error {
				if tag.RowsAffected() > 0 {
					stats.converted++
					stats.before += r.before
					ids = append(ids, r.id)
					times = append(times, r.createdAt)
				}
				return nil
			})
		}
	}
	if batch.Len() > 0 {
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
	}
	stats.skipped = int64(len(rows)) - stats.converted
	if len(ids) == 0 {
		return nil
	}
	// Read the stored tuple after the write, once TOAST has had a chance to
	// compress the replacement. The old sizes come from the selected tuples.
	return tx.QueryRow(ctx, `SELECT coalesce(sum(pg_column_size(t.prefix_content)), 0)
		FROM unnest($1::uuid[], $2::timestamptz[]) k(id, created_at)
		JOIN conversations.conversation_turn t USING (id, created_at)`, ids, times).Scan(&stats.after)
}
