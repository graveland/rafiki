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
daemon reader and writer on this database before running. All readers must
understand split prefixes before any writer starts storing them.
Only complete turns are rewritten. The inventory estimates the stored
prefix bytes that remain on keyless turns without complete status.
Use --dry-run to report the inventory without writing any rows.`,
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
	cmd.Flags().IntVar(&opts.batch, "batch", 200, "maximum turns per transaction; lower to reduce memory use")
	cmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "report row counts and estimated residual prefix bytes without writes")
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
	residual                                        compactPrefixResidue
}

type compactPrefixResidue struct {
	rows, bytes int64
}

func (r compactPrefixResidue) String() string {
	return fmt.Sprintf("%d keyless rows without complete status with stored prefix content (%d bytes estimated)", r.rows, r.bytes)
}

// Among keyless rows, this is the complement of the complete-status filter,
// even if status becomes nullable.
const compactLegacyIncomplete = `status IS DISTINCT FROM 'complete' AND prefix_key IS NULL`

// pg_column_size uses the stored datum or the TOAST pointer's size metadata,
// without fetching the envelope. SQL NULL contributes no bytes; JSON null does.
const compactResidueColumns = `
	count(*) FILTER (WHERE ` + compactLegacyIncomplete + ` AND prefix_content IS NOT NULL),
	coalesce(sum(pg_column_size(prefix_content)) FILTER (WHERE ` + compactLegacyIncomplete + `), 0)`

func compactPrefixes(ctx context.Context, pool *pgxpool.Pool, opts compactPrefixesOptions) (compactPrefixesStats, error) {
	var total compactPrefixesStats
	var inventory compactPrefixesInventory
	var scope any
	if opts.conversationID != "" {
		scope = opts.conversationID
	}
	if err := pool.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE status = 'complete' AND prefix_key IS NULL AND prefix_content IS NOT NULL AND NOT (`+compactJSONNull+`)),
		count(*) FILTER (WHERE status = 'complete' AND prefix_key IS NULL AND prefix_content IS NULL),
		count(*) FILTER (WHERE status = 'complete' AND prefix_key IS NULL AND `+compactJSONNull+`),
		count(*) FILTER (WHERE `+compactLegacyIncomplete+`),
		count(*) FILTER (WHERE prefix_key IS NOT NULL), `+compactResidueColumns+`
	FROM conversations.conversation_turn WHERE ($1::uuid IS NULL OR conversation_id = $1)`, scope).Scan(
		&inventory.envelopes, &inventory.missing, &inventory.jsonNull, &inventory.incomplete, &inventory.keyed,
		&inventory.residual.rows, &inventory.residual.bytes); err != nil {
		return total, fmt.Errorf("compact-prefixes: inventory (requires the prefix-parts migration): %w", err)
	}
	if _, err := fmt.Fprintf(opts.progress, "Starting inventory: %d complete envelopes, %d complete rows without an envelope, %d JSON null envelopes (unchanged), %d keyless rows without complete status (excluded), %d already keyed rows (excluded); %s\n",
		inventory.envelopes, inventory.missing, inventory.jsonNull, inventory.incomplete, inventory.keyed, inventory.residual); err != nil || opts.dryRun {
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
				if _, err := fmt.Fprintf(opts.progress, "Batch %d (%s): %d of %d starting candidates examined; %s\n", batchCount, phase,
					total.converted+total.skipped, inventory.envelopes+inventory.missing+inventory.jsonNull, total); err != nil {
					return total, err
				}
			}
			if opts.afterBatch != nil {
				opts.afterBatch()
			}
		}
	}
	var remaining compactPrefixResidue
	if err := pool.QueryRow(ctx, `SELECT `+compactResidueColumns+`
	FROM conversations.conversation_turn WHERE ($1::uuid IS NULL OR conversation_id = $1)`, scope).Scan(&remaining.rows, &remaining.bytes); err != nil {
		return total, fmt.Errorf("compact-prefixes: final inventory: %w", err)
	}
	_, err := fmt.Fprintf(opts.progress, "Compaction complete: %s. Starting inventory excluded %d keyless rows without complete status and %d already keyed rows. Final inventory: %s\n",
		total, inventory.incomplete, inventory.keyed, remaining)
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
	raw, rewritten, want []byte
	xmin                 pgtype.Uint32
	key                  string
	before               int64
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
		if phase == compactMissing {
			return inheritCompactPrefixes(ctx, tx, rows, &stats)
		}
		return updateCompactPrefixRows(ctx, tx, rows, &stats)
	})
	return next, stats, err
}

// JSON null fits in a short inline datum. Check storage size first so
// inventory does not decompress large envelopes just to classify them.
const compactJSONNull = `CASE WHEN pg_column_size(prefix_content) < 32 THEN prefix_content = 'null'::jsonb ELSE false END`

func compactPrefixPageQuery(phase compactPrefixPhase, cursor compactPrefixCursor, scope any, batch int) (string, []any) {
	columns, contentFilter := "id, created_at", "IS NULL"
	if phase == compactEnvelopes {
		columns, contentFilter = "id, created_at, prefix_content, pg_column_size(prefix_content)::bigint, xmin", "IS NOT NULL"
	}
	query := `SELECT ` + columns + ` FROM conversations.conversation_turn
		WHERE status = 'complete' AND prefix_key IS NULL AND prefix_content ` + contentFilter
	args := []any{batch}
	// Give the cached generic plan a direct PK range condition. The first
	// page has no cursor predicate, and unscoped runs have no scope predicate.
	if cursor.id.Valid {
		query += ` AND (id, created_at) > ($2, $3)`
		args = append(args, cursor.id, cursor.createdAt)
	}
	if scope != nil {
		query += fmt.Sprintf(` AND conversation_id = $%d`, len(args)+1)
		args = append(args, scope)
	}
	return query + ` ORDER BY id, created_at LIMIT $1`, args
}

func selectCompactPrefixRows(ctx context.Context, tx pgx.Tx, phase compactPrefixPhase, cursor compactPrefixCursor, scope any, batch int) ([]compactPrefixRow, error) {
	query, args := compactPrefixPageQuery(phase, cursor, scope, batch)
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (r compactPrefixRow, err error) {
		if phase == compactEnvelopes {
			err = row.Scan(&r.id, &r.createdAt, &r.raw, &r.before, &r.xmin)
		} else {
			err = row.Scan(&r.id, &r.createdAt)
		}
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
	r.want, r.rewritten = want, rewritten
	r.raw = nil
	return nil
}

// Check the exact source row version before writing. A concurrent change
// wins without reversing the part-before-turn lock order.
const updateCompactEnvelope = `UPDATE conversations.conversation_turn
	SET prefix_content = $3::jsonb, prefix_key = $4
	WHERE id = $1 AND created_at = $2 AND status = 'complete' AND prefix_key IS NULL AND xmin = $5::xid`

// Lock phase 2 targets in PK order so overlapping compactions cannot deadlock.
// Read predecessors in the same statement. For each conversation in this batch,
// seed the chronological walk with its nearest stored envelope before the
// batch's time range, then merge in any stored envelopes in the range. Each
// selected turn inherits from the nearest stored envelope, even when that
// envelope cannot supply a key. Include timestamp ties and sort by turn ID.
// Each numbered run starts with its stored envelope, except run zero, whose
// first row has no stored status or key. Carry that first row's fields through
// the run with a window. Materialize the eligible writes so the planner cannot
// probe the update target while matching predecessors.
const updateCompactMissing = `WITH targets AS MATERIALIZED (
	SELECT t.id, t.created_at, t.conversation_id, t.prefix_hash, t.xmin AS version
	FROM unnest($1::uuid[], $2::timestamptz[]) k(id, created_at)
	JOIN conversations.conversation_turn t USING (id, created_at)
	WHERE t.status = 'complete' AND t.prefix_key IS NULL AND t.prefix_content IS NULL
	ORDER BY t.id, t.created_at FOR UPDATE OF t
), bounds AS (
	SELECT conversation_id, min(created_at) AS lo, max(created_at) AS hi
	FROM targets GROUP BY conversation_id
), envelopes AS (
	SELECT b.conversation_id, p.* FROM bounds b CROSS JOIN LATERAL (
		SELECT id, created_at, prefix_hash, status, prefix_key
		FROM conversations.conversation_turn
		WHERE conversation_id = b.conversation_id AND created_at < b.lo AND prefix_content IS NOT NULL
		ORDER BY created_at DESC, id DESC LIMIT 1
	) p
	UNION ALL
	SELECT b.conversation_id, p.id, p.created_at, p.prefix_hash, p.status, p.prefix_key
	FROM bounds b JOIN conversations.conversation_turn p ON p.conversation_id = b.conversation_id
	AND p.created_at BETWEEN b.lo AND b.hi AND p.prefix_content IS NOT NULL
), timeline AS (
	SELECT *, count(*) FILTER (WHERE stored) OVER (PARTITION BY conversation_id ORDER BY created_at, id) AS envelope_number
	FROM (
		SELECT conversation_id, id, created_at, prefix_hash, status, prefix_key, true AS stored, NULL::xid AS version FROM envelopes
		UNION ALL
		SELECT conversation_id, id, created_at, prefix_hash, NULL, NULL, false, version FROM targets
	) events
), predecessors AS (
	SELECT id, created_at, version, prefix_hash, stored,
		first_value(status) OVER run AS predecessor_status,
		first_value(prefix_key) OVER run AS predecessor_key,
		first_value(prefix_hash) OVER run AS predecessor_hash
	FROM timeline
	WINDOW run AS (PARTITION BY conversation_id, envelope_number ORDER BY created_at, id)
), writes AS MATERIALIZED (
	SELECT id, created_at, version, predecessor_key FROM predecessors
	WHERE NOT stored AND predecessor_status = 'complete' AND predecessor_key IS NOT NULL
	AND predecessor_hash = prefix_hash
) UPDATE conversations.conversation_turn t SET prefix_key = w.predecessor_key
	FROM writes w
	WHERE t.id = w.id AND t.created_at = w.created_at AND t.xmin = w.version
	AND t.status = 'complete' AND t.prefix_key IS NULL AND t.prefix_content IS NULL`

func inheritCompactPrefixes(ctx context.Context, tx pgx.Tx, rows []compactPrefixRow, stats *compactPrefixesStats) error {
	ids, times := compactPrefixKeys(rows)
	tag, err := tx.Exec(ctx, updateCompactMissing, ids, times)
	stats.converted = tag.RowsAffected()
	stats.skipped = int64(len(rows)) - stats.converted
	return err
}

func compactPrefixKeys(rows []compactPrefixRow) ([]pgtype.UUID, []time.Time) {
	ids, times := make([]pgtype.UUID, len(rows)), make([]time.Time, len(rows))
	for i, r := range rows {
		ids[i], times[i] = r.id, r.createdAt
	}
	return ids, times
}

func updateCompactPrefixRows(ctx context.Context, tx pgx.Tx, rows []compactPrefixRow, stats *compactPrefixesStats) error {
	batch := &pgx.Batch{}
	var written []compactPrefixRow
	for _, r := range rows {
		if r.key == "" {
			continue
		}
		batch.Queue(updateCompactEnvelope, r.id, r.createdAt, r.rewritten, r.key, r.xmin).Exec(func(tag pgconn.CommandTag) error {
			if tag.RowsAffected() > 0 {
				written = append(written, r)
				stats.before += r.before
			}
			return nil
		})
	}
	if batch.Len() > 0 {
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
	}
	stats.converted = int64(len(written))
	stats.skipped = int64(len(rows)) - stats.converted
	if len(written) == 0 {
		return nil
	}
	return verifyCompactPrefixRows(ctx, tx, written, stats)
}

// Prove what another reader will see, including pre-existing parts retained
// by ON CONFLICT DO NOTHING. Fetch persisted envelopes and parts in separate
// batch queries; neither verification trusts the proposed rewritten bytes.
func verifyCompactPrefixRows(ctx context.Context, tx pgx.Tx, written []compactPrefixRow, stats *compactPrefixesStats) error {
	ids, times := compactPrefixKeys(written)
	rows, err := tx.Query(ctx, `SELECT t.prefix_content, t.prefix_key, pg_column_size(t.prefix_content)::bigint
		FROM unnest($1::uuid[], $2::timestamptz[]) WITH ORDINALITY k(id, created_at, ord)
		JOIN conversations.conversation_turn t USING (id, created_at) ORDER BY k.ord`, ids, times)
	if err != nil {
		return err
	}
	defer rows.Close()

	stored := make([][]byte, 0, len(written))
	refs := make(map[[32]byte]struct{})
	for rows.Next() {
		r := written[len(stored)]
		var raw []byte
		var key *string
		var size int64
		if err := rows.Scan(&raw, &key, &size); err != nil {
			return fmt.Errorf("turn %s: read stored prefix: %w", r.id.String(), err)
		}
		if key == nil || *key != r.key || raw == nil {
			return fmt.Errorf("turn %s: stored prefix or key differs from expected format", r.id.String())
		}
		partRefs, err := prefixpart.Refs(raw)
		if err != nil {
			return fmt.Errorf("turn %s: read stored prefix references: %w", r.id.String(), err)
		}
		for _, hash := range partRefs {
			refs[hash] = struct{}{}
		}
		stored = append(stored, raw)
		stats.after += size
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(stored) != len(written) {
		return errors.New("stored prefix proof: a rewritten turn is missing")
	}
	parts, err := readCompactParts(ctx, tx, refs)
	if err != nil {
		return err
	}
	for i, raw := range stored {
		got, err := prefixpart.Expand(raw, func(hash [32]byte) ([]byte, bool) {
			v, ok := parts[hash]
			return v, ok
		})
		if err != nil {
			return fmt.Errorf("turn %s: stored prefix proof: %w", written[i].id.String(), err)
		}
		if !bytes.Equal(got, written[i].want) {
			return fmt.Errorf("turn %s: stored prefix proof: expanded bytes differ from canonical source", written[i].id.String())
		}
	}
	return nil
}

func readCompactParts(ctx context.Context, tx pgx.Tx, refs map[[32]byte]struct{}) (map[[32]byte][]byte, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	hashes := make([][]byte, 0, len(refs))
	for hash := range refs {
		hashes = append(hashes, hash[:])
	}
	rows, err := tx.Query(ctx, `SELECT hash, content FROM conversations.prefix_part WHERE hash = ANY($1)`, hashes)
	if err != nil {
		return nil, fmt.Errorf("read stored parts: %w", err)
	}
	defer rows.Close()
	parts := make(map[[32]byte][]byte, len(refs))
	for rows.Next() {
		var hash, content []byte
		if err := rows.Scan(&hash, &content); err != nil {
			return nil, err
		}
		parts[[32]byte(hash)] = content // Only the requested 32-byte addresses can match.
	}
	return parts, rows.Err()
}
