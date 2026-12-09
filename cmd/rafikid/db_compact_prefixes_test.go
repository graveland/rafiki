// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

func compactFixture(t *testing.T) (*pgxpool.Pool, compactPrefixesOptions) {
	t.Helper()
	pool := openTestPool(t)
	return pool, compactScope(t, pool)
}

func compactScope(t *testing.T, pool *pgxpool.Pool) compactPrefixesOptions {
	t.Helper()
	scope := uuid.NewString()
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.conversation_turn WHERE conversation_id = $1`, scope)
		assert.NewCollecting(t).NoError(err)
	})
	return compactPrefixesOptions{batch: 200, conversationID: scope, progress: io.Discard}
}

func compactSeed(t *testing.T, pool *pgxpool.Pool, opts compactPrefixesOptions, offset int, status string, envelope []byte, key *string, hash any) string {
	t.Helper()
	id := uuid.NewString()
	_, err := pool.Exec(t.Context(), `INSERT INTO conversations.conversation_turn
		(id, conversation_id, ordinal, status, created_at, prefix_content, prefix_key, prefix_hash)
		VALUES ($1, $2, 0, $3, $4, $5::jsonb, $6, $7)`, id, opts.conversationID, status,
		time.Unix(int64(offset), 0), envelope, key, hash)
	assert.NewAborting(t).NoError(err)
	return id
}

type compactSnapshot struct {
	raw    []byte
	key    *string
	status string
	size   int64
	tid    string
}

func compactRead(t *testing.T, pool *pgxpool.Pool, id string) compactSnapshot {
	t.Helper()
	var s compactSnapshot
	assert.NewAborting(t).NoError(pool.QueryRow(t.Context(), `SELECT prefix_content, prefix_key, status,
		coalesce(pg_column_size(prefix_content), 0), ctid::text FROM conversations.conversation_turn WHERE id = $1`, id).
		Scan(&s.raw, &s.key, &s.status, &s.size, &s.tid))
	return s
}

func compactTestEnvelope(t *testing.T, pool *pgxpool.Pool, model string) []byte {
	t.Helper()
	// Include numerics inside and outside a part, and a literal reference marker.
	wire := fmt.Appendf(nil, `{"model":%q,"n":-0,"tools":[{"description":%q,"n":1e3,"exact":12345678901234567890}],"metadata":{"$part":%q}}`,
		model, uuid.NewString()+strings.Repeat("x", 1500), uuid.NewString())
	var raw []byte
	c := assert.NewAborting(t)
	c.NoError(pool.QueryRow(t.Context(), `SELECT $1::jsonb`, wire).Scan(&raw))
	_, parts, err := prefixpart.Split(raw)
	c.NoError(err)
	hashes := make([][]byte, 0, len(parts))
	for _, p := range parts {
		hashes = append(hashes, p.Hash[:])
	}
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.prefix_part WHERE hash = ANY($1)`, hashes)
		assert.NewCollecting(t).NoError(err)
	})
	return raw
}

func compactPartCount(t *testing.T, pool *pgxpool.Pool, raw []byte) int64 {
	t.Helper()
	c := assert.NewAborting(t)
	_, parts, err := prefixpart.Split(raw)
	c.NoError(err)
	var n int64
	for _, p := range parts {
		var count int64
		c.NoError(pool.QueryRow(t.Context(), `SELECT count(*) FROM conversations.prefix_part WHERE hash=$1`, p.Hash[:]).Scan(&count))
		n += count
	}
	return n
}

func TestCompactPrefixesConvertsAndExpands(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	opts.batch = 1
	a, b := compactTestEnvelope(t, pool, "a"), compactTestEnvelope(t, pool, "b")
	one := compactSeed(t, pool, opts, 1, "complete", a, nil, "hash-a")
	two := compactSeed(t, pool, opts, 2, "complete", nil, nil, "hash-a")
	three := compactSeed(t, pool, opts, 3, "complete", b, nil, "hash-b")
	jsonNull := compactSeed(t, pool, opts, 4, "complete", []byte("null"), nil, "hash-b")
	afterNull := compactSeed(t, pool, opts, 5, "complete", nil, nil, "hash-b")
	noPredecessor := compactSeed(t, pool, opts, 0, "complete", nil, nil, "hash-a")
	before := compactRead(t, pool, one).size + compactRead(t, pool, three).size
	nulls := []string{jsonNull, afterNull, noPredecessor}
	unchanged := make([]compactSnapshot, len(nulls))
	for i, id := range nulls {
		unchanged[i] = compactRead(t, pool, id)
	}
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(int64(3), stats.converted)
	c.Eq(int64(4), stats.parts)
	c.Eq(int64(3), stats.skipped)
	c.Eq(before, stats.before)
	c.Eq(compactRead(t, pool, one).size+compactRead(t, pool, three).size, stats.after)
	for id, orig := range map[string][]byte{one: a, three: b} {
		s := compactRead(t, pool, id)
		c.Eq(false, bytes.Equal(orig, s.raw))
		want, err := prefixpart.Canonical(orig)
		c.NoError(err)
		got, err := prefixpart.ExpandPrefix(t.Context(), pool, s.raw, true)
		c.NoError(err)
		c.EqDeep(want, got)
		key, err := prefixpart.Key(orig)
		c.NoError(err)
		c.NotNil(s.key)
		c.Eq(key, *s.key)
	}
	c.EqDeep(compactRead(t, pool, one).key, compactRead(t, pool, two).key)
	c.Eq(false, *compactRead(t, pool, one).key == *compactRead(t, pool, three).key)
	for i, id := range nulls {
		c.EqDeep(unchanged[i], compactRead(t, pool, id))
	}
}

func TestCompactPrefixesResumes(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a := compactTestEnvelope(t, pool, "resume")
	first := compactSeed(t, pool, opts, 1, "complete", a, nil, "hash")
	second := compactSeed(t, pool, opts, 2, "complete", a, nil, "hash")
	if second < first {
		first, second = second, first
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opts.batch, opts.afterBatch = 1, cancel
	stats, err := compactPrefixes(ctx, pool, opts)
	c.Eq(true, errors.Is(err, context.Canceled))
	c.Eq(int64(1), stats.converted)
	already := compactRead(t, pool, first)
	c.NotNil(already.key)
	c.Nil(compactRead(t, pool, second).key)
	var progress bytes.Buffer
	opts.afterBatch, opts.progress = nil, &progress
	stats, err = compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(int64(1), stats.converted)
	c.Eq(int64(0), stats.parts)
	c.StrContains(progress.String(), "1 already keyed rows")
	c.EqDeep(already, compactRead(t, pool, first)) // ctid also detects a byte-identical update.
	c.EqDeep(already.key, compactRead(t, pool, second).key)
}

func TestCompactPrefixesSkipsNewRows(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	raw := compactTestEnvelope(t, pool, "new")
	rewritten, parts, err := prefixpart.Split(raw)
	c.NoError(err)
	key, err := prefixpart.Key(raw)
	c.NoError(err)
	c.NoError(prefixpart.StoreParts(t.Context(), pool, parts))
	id := compactSeed(t, pool, opts, 1, "complete", rewritten, &key, "hash")
	before := compactRead(t, pool, id)
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(compactPrefixesStats{}, stats)
	c.EqDeep(before, compactRead(t, pool, id))
}

func TestCompactPrefixesDryRunReportsLegacyResidueWithoutWrites(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	var progress bytes.Buffer
	opts.dryRun, opts.progress = true, &progress

	// An empty scope (and later SQL NULL alone) must give a zero-byte sum.
	other := compactScope(t, pool)
	// Mix compressible text with enough unique data to stay oversized after compression.
	var model strings.Builder
	model.WriteString(strings.Repeat("x", 48*1024))
	for range 256 {
		model.WriteString(uuid.NewString())
	}
	raw := compactTestEnvelope(t, pool, model.String())
	compactSeed(t, pool, other, 1, "error", raw, nil, nil)
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(compactPrefixesStats{}, stats)
	c.StrContains(progress.String(), "0 keyless rows without complete status with stored prefix content (0 bytes estimated)")

	missing := compactSeed(t, pool, opts, 1, "unrecognized", nil, nil, nil)
	progress.Reset()
	_, err = compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.StrContains(progress.String(), "1 keyless rows without complete status (excluded)")
	c.StrContains(progress.String(), "0 keyless rows without complete status with stored prefix content (0 bytes estimated)")

	pending := compactSeed(t, pool, opts, 2, "pending", raw, nil, nil)
	failed := compactSeed(t, pool, opts, 3, "error", fmt.Appendf(nil, `{"model":%q}`, uuid.NewString()), nil, nil)
	jsonNull := compactSeed(t, pool, opts, 4, "unrecognized", []byte("null"), nil, nil)
	complete := compactSeed(t, pool, opts, 5, "complete", raw, nil, nil)
	key, err := prefixpart.Key(raw)
	c.NoError(err)
	keyed := compactSeed(t, pool, opts, 6, "error", []byte(`{}`), &key, nil)
	before := make(map[string]compactSnapshot)
	for _, id := range []string{missing, pending, failed, jsonNull, complete, keyed} {
		before[id] = compactRead(t, pool, id)
	}
	c.Eq(true, before[pending].size > 2048)
	c.Eq(true, before[pending].size < int64(len(raw)))
	c.Eq(true, before[jsonNull].size > 0)
	wantBytes := before[pending].size + before[failed].size + before[jsonNull].size
	progress.Reset()
	stats, err = compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(compactPrefixesStats{}, stats)
	c.Eq(fmt.Sprintf("Starting inventory: 1 complete envelopes, 0 complete rows without an envelope, 0 JSON null envelopes (unchanged), 4 keyless rows without complete status (excluded), 1 already keyed rows (excluded); 3 keyless rows without complete status with stored prefix content (%d bytes estimated)\n", wantBytes), progress.String())
	for id, snapshot := range before {
		c.EqDeep(snapshot, compactRead(t, pool, id))
	}
	c.Eq(int64(0), compactPartCount(t, pool, raw))
}

func TestCompactPrefixesSelfCheckRefuses(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a, b := compactTestEnvelope(t, pool, "valid"), compactTestEnvelope(t, pool, "bad")
	first := compactSeed(t, pool, opts, 1, "complete", a, nil, "a")
	bad := compactSeed(t, pool, opts, 2, "complete", b, nil, "b")
	beforeFirst, beforeBad := compactRead(t, pool, first), compactRead(t, pool, bad)
	original := compactPrefixesSplit
	t.Cleanup(func() { compactPrefixesSplit = original })
	compactPrefixesSplit = func(raw []byte) ([]byte, []prefixpart.Part, error) {
		if bytes.Equal(raw, b) {
			// The output expands cleanly but is not the source. Mutate the input,
			// too, to detect a check against bytes captured only after the split.
			copy(raw, `{"different":true}`)
			return []byte(`{"different":true}`), nil, nil
		}
		return original(raw)
	}
	opts.storeParts = func(context.Context, prefixpart.Execer, []prefixpart.Part) error {
		t.Error("StoreParts called before the whole batch passed its split proof")
		return errors.New("premature store")
	}
	_, err := compactPrefixes(t.Context(), pool, opts)
	c.NotNil(err)
	c.StrContains(err.Error(), bad)
	c.StrContains(err.Error(), "expanded bytes differ")
	c.EqDeep(beforeFirst, compactRead(t, pool, first))
	c.EqDeep(beforeBad, compactRead(t, pool, bad))
	c.Eq(int64(0), compactPartCount(t, pool, a))
}

func TestCompactPrefixesRollsBackBatchOnUpdateError(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a, b := compactTestEnvelope(t, pool, "first"), compactTestEnvelope(t, pool, "last")
	first := compactSeed(t, pool, opts, 1, "complete", a, nil, "a")
	last := compactSeed(t, pool, opts, 2, "complete", b, nil, "b")
	beforeFirst, beforeLast := compactRead(t, pool, first), compactRead(t, pool, last)
	original := compactPrefixesSplit
	t.Cleanup(func() { compactPrefixesSplit = original })
	var lastRewrite []byte
	compactPrefixesSplit = func(raw []byte) ([]byte, []prefixpart.Part, error) {
		rewritten, parts, err := original(raw)
		if bytes.Equal(raw, b) {
			lastRewrite = rewritten
		}
		return rewritten, parts, err
	}
	opts.storeParts = func(ctx context.Context, x prefixpart.Execer, parts []prefixpart.Part) error {
		if err := prefixpart.StoreParts(ctx, x, parts); err != nil {
			return err
		}
		// Inject a database-side update failure after proof and part insertion.
		lastRewrite[0] = '!'
		return nil
	}
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NotNil(err)
	c.StrContains(err.Error(), "invalid input syntax for type json")
	c.Eq(compactPrefixesStats{}, stats)
	c.EqDeep(beforeFirst, compactRead(t, pool, first))
	c.EqDeep(beforeLast, compactRead(t, pool, last))
	c.Eq(int64(0), compactPartCount(t, pool, a)+compactPartCount(t, pool, b))
}

func TestCompactPrefixesDryRunWritesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	raw := compactTestEnvelope(t, pool, "dry")
	with := compactSeed(t, pool, opts, 1, "complete", raw, nil, "hash")
	without := compactSeed(t, pool, opts, 2, "complete", nil, nil, "hash")
	null := compactSeed(t, pool, opts, 3, "complete", []byte(`null`), nil, "hash")
	beforeWith, beforeWithout, beforeNull := compactRead(t, pool, with), compactRead(t, pool, without), compactRead(t, pool, null)
	var progress bytes.Buffer
	opts.dryRun, opts.progress = true, &progress
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(compactPrefixesStats{}, stats)
	c.StrContains(progress.String(), "1 complete envelopes, 1 complete rows without an envelope, 1 JSON null envelopes")
	c.EqDeep(beforeWith, compactRead(t, pool, with))
	c.EqDeep(beforeWithout, compactRead(t, pool, without))
	c.EqDeep(beforeNull, compactRead(t, pool, null))
	c.Eq(int64(0), compactPartCount(t, pool, raw))
}

func TestCompactPrefixesStoresDeduplicatedPartsOnce(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a, b := compactTestEnvelope(t, pool, "a"), compactTestEnvelope(t, pool, "b")
	one := compactSeed(t, pool, opts, 1, "complete", a, nil, "a")
	compactSeed(t, pool, opts, 2, "complete", b, nil, "b")
	compactSeed(t, pool, opts, 3, "complete", a, nil, "a")
	calls := 0
	opts.storeParts = func(ctx context.Context, x prefixpart.Execer, parts []prefixpart.Part) error {
		calls++
		c.Eq(4, len(parts))
		c.Nil(compactRead(t, pool, one).key)
		return prefixpart.StoreParts(ctx, x, parts)
	}
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(1, calls)
	c.Eq(int64(3), stats.converted)
	c.Eq(int64(4), stats.parts)
}

func TestCompactPrefixesRechecksStatusAndExcludesLegacyLateWrites(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a, b := compactTestEnvelope(t, pool, "eligible"), compactTestEnvelope(t, pool, "late")
	eligible := compactSeed(t, pool, opts, 1, "complete", a, nil, "a")
	pending := compactSeed(t, pool, opts, 2, "pending", b, nil, "b")
	late := compactSeed(t, pool, opts, 3, "error", nil, nil, "b")
	racing := compactSeed(t, pool, opts, 4, "complete", a, nil, "a")
	missing := compactSeed(t, pool, opts, 5, "complete", nil, nil, "a")
	pendingMissing := compactSeed(t, pool, opts, 2, "pending", nil, nil, "a")
	errorMissing := compactSeed(t, pool, opts, 2, "error", nil, nil, "a")
	mismatched := compactSeed(t, pool, opts, 2, "complete", nil, nil, "b")
	unchanged := make(map[string]compactSnapshot)
	for _, id := range []string{pending, pendingMissing, errorMissing, mismatched, missing} {
		unchanged[id] = compactRead(t, pool, id)
	}
	var progress bytes.Buffer
	opts.progress = &progress
	opts.storeParts = func(ctx context.Context, x prefixpart.Execer, parts []prefixpart.Part) error {
		_, err := pool.Exec(ctx, `UPDATE conversations.conversation_turn SET prefix_content = $2::jsonb WHERE id = $1`, late, b)
		if err != nil {
			return err
		}
		_, err = pool.Exec(ctx, `UPDATE conversations.conversation_turn SET status = 'unrecognized', prefix_content = $2::jsonb WHERE id = $1`, racing, b)
		if err != nil {
			return err
		}
		return prefixpart.StoreParts(ctx, x, parts)
	}
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(int64(1), stats.converted)
	c.NotNil(compactRead(t, pool, eligible).key)
	for id, before := range unchanged {
		c.EqDeep(before, compactRead(t, pool, id))
	}
	startBytes := unchanged[pending].size
	endBytes := startBytes
	for _, id := range []string{late, racing} {
		s := compactRead(t, pool, id)
		c.EqDeep(b, s.raw)
		c.Nil(s.key)
		endBytes += s.size
	}
	c.StrContains(progress.String(), fmt.Sprintf("; 1 keyless rows without complete status with stored prefix content (%d bytes estimated)\n", startBytes))
	c.StrContains(progress.String(), fmt.Sprintf("Final inventory: 3 keyless rows without complete status with stored prefix content (%d bytes estimated)\n", endBytes))
	c.Eq(int64(0), compactPartCount(t, pool, b))
}

func TestCompactPrefixesConcurrentRunsAndLiveWriter(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a := compactTestEnvelope(t, pool, "shared")
	live := compactSeed(t, pool, opts, 1, "complete", a, nil, "before")
	legacy := compactSeed(t, pool, opts, 2, "complete", a, nil, "before")
	missing := compactSeed(t, pool, opts, 3, "complete", nil, nil, "before")
	rewritten, parts, err := prefixpart.Split(a)
	c.NoError(err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	opts.storeParts = func(ctx context.Context, x prefixpart.Execer, parts []prefixpart.Part) error {
		ready <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-start:
			return prefixpart.StoreParts(ctx, x, parts)
		}
	}
	type result struct {
		stats compactPrefixesStats
		err   error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			stats, err := compactPrefixes(ctx, pool, opts)
			results <- result{stats, err}
		}()
	}
	defer func() {
		cancel()
		for range 2 {
			<-results
		}
	}()
	for range 2 {
		select {
		case <-ctx.Done():
			c.NoError(ctx.Err(), "both compactions must reach the part insert")
		case <-ready:
		}
	}
	// Model the upgraded writer committing parts and the final turn row in
	// one transaction, while both backfill batches hold older candidate reads.
	liveKey := "live-key"
	c.NoError(pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := prefixpart.StoreParts(ctx, tx, parts); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE conversations.conversation_turn SET prefix_content=$2::jsonb, prefix_key=$3 WHERE id=$1`, live, rewritten, liveKey)
		return err
	}))
	before := compactRead(t, pool, live)
	close(start)
	first, second := <-results, <-results
	// Keep the deferred drain valid on both success and early failure.
	results <- first
	results <- second
	c.NoError(first.err)
	c.NoError(second.err)
	c.Eq(int64(2), first.stats.converted+second.stats.converted)
	c.Eq(int64(0), first.stats.parts+second.stats.parts)
	legacyKey := compactRead(t, pool, legacy).key
	c.NotNil(legacyKey)
	c.EqDeep(legacyKey, compactRead(t, pool, missing).key)
	c.EqDeep(before, compactRead(t, pool, live))
}

func TestCompactPrefixesReadBackRejectsConflictingPart(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	good := compactTestEnvelope(t, pool, "good")
	bad := compactTestEnvelope(t, pool, "conflict")
	one := compactSeed(t, pool, opts, 1, "complete", good, nil, "good")
	two := compactSeed(t, pool, opts, 2, "complete", bad, nil, "bad")
	beforeOne, beforeTwo := compactRead(t, pool, one), compactRead(t, pool, two)
	_, parts, err := prefixpart.Split(bad)
	c.NoError(err)
	conflict := parts[0]
	conflict.Content = []byte(`{"different":true}`)
	c.NoError(prefixpart.StoreParts(t.Context(), pool, []prefixpart.Part{conflict}))

	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NotNil(err)
	c.StrContains(err.Error(), two)
	c.StrContains(err.Error(), "stored prefix proof: expanded bytes differ")
	c.Eq(compactPrefixesStats{}, stats)
	c.EqDeep(beforeOne, compactRead(t, pool, one))
	c.EqDeep(beforeTwo, compactRead(t, pool, two))
	c.Eq(int64(0), compactPartCount(t, pool, good))
	c.Eq(int64(1), compactPartCount(t, pool, bad))
}

func TestCompactPrefixesReadBackRejectsChangedStoredEnvelope(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	raw := compactTestEnvelope(t, pool, "source")
	id := compactSeed(t, pool, opts, 1, "complete", raw, nil, "hash")
	before := compactRead(t, pool, id)
	ctx := t.Context()
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		rows, err := selectCompactPrefixRows(ctx, tx, compactEnvelopes, compactPrefixCursor{}, opts.conversationID, opts.batch)
		c.NoError(err)
		c.Eq(1, len(rows))
		parts, err := proveCompactPrefixes(rows)
		c.NoError(err)
		c.NoError(prefixpart.StoreParts(ctx, tx, parts))
		var stats compactPrefixesStats
		c.NoError(updateCompactPrefixRows(ctx, tx, rows, &stats))
		c.Eq(int64(1), stats.converted)

		// Change only an inline field, leaving the key and real part references
		// intact. Expanding the proposed rewrite would still match the source.
		tag, err := tx.Exec(ctx, `UPDATE conversations.conversation_turn
			SET prefix_content = jsonb_set(prefix_content, '{model}', '"different"'::jsonb, false)
			WHERE id = $1 AND created_at = $2`, rows[0].id, rows[0].createdAt)
		c.NoError(err)
		c.Eq(int64(1), tag.RowsAffected())
		return verifyCompactPrefixRows(ctx, tx, rows, &stats)
	})
	c.NotNil(err)
	c.StrContains(err.Error(), id)
	c.StrContains(err.Error(), "stored prefix proof: expanded bytes differ")
	c.EqDeep(before, compactRead(t, pool, id))
	c.Eq(int64(0), compactPartCount(t, pool, raw))
}

func TestCompactPrefixesDoesNotOverwriteChangedSource(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	a, b := compactTestEnvelope(t, pool, "old"), compactTestEnvelope(t, pool, "changed")
	id := compactSeed(t, pool, opts, 1, "complete", a, nil, "same")
	var changed compactSnapshot
	opts.storeParts = func(ctx context.Context, x prefixpart.Execer, parts []prefixpart.Part) error {
		_, err := pool.Exec(ctx, `UPDATE conversations.conversation_turn SET prefix_content = $2::jsonb WHERE id = $1`, id, b)
		if err != nil {
			return err
		}
		changed = compactRead(t, pool, id)
		return prefixpart.StoreParts(ctx, x, parts)
	}
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.Eq(int64(0), stats.converted)
	c.Eq(int64(1), stats.skipped)
	c.EqDeep(b, changed.raw)
	c.EqDeep(changed, compactRead(t, pool, id))
}

func TestCompactPrefixesRejectsNonObjectEnvelope(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	id := compactSeed(t, pool, opts, 1, "complete", []byte(`["invalid"]`), nil, "hash")
	before := compactRead(t, pool, id)
	stats, err := compactPrefixes(t.Context(), pool, opts)
	c.NotNil(err)
	c.StrContains(err.Error(), id)
	c.StrContains(err.Error(), "envelope must be an object")
	c.Eq(compactPrefixesStats{}, stats)
	c.EqDeep(before, compactRead(t, pool, id))
}

func TestCompactPrefixesMissingUsesNearestStoredEnvelopeInTimeOrder(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	key := "known-key"
	// At the same timestamp, assign chronological roles by the UUID tie-breaker.
	var ids []string
	for range 3 {
		ids = append(ids, compactSeed(t, pool, opts, 2, "complete", nil, nil, "hash"))
	}
	slices.Sort(ids)
	compactSeed(t, pool, opts, 1, "complete", []byte(`{}`), &key, "hash")
	after := compactSeed(t, pool, opts, 3, "complete", nil, nil, "hash")
	compactSeed(t, pool, opts, 4, "complete", []byte(`{}`), &key, nil)
	nullHash := compactSeed(t, pool, opts, 5, "complete", nil, nil, nil)
	// Leave a complete object unkeyed after phase 1, simulating a writer
	// adding the envelope late. It must be a barrier even with a matching hash.
	ctx := t.Context()
	c.NoError(pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE conversations.conversation_turn SET prefix_content = '{}'::jsonb WHERE id = $1`, ids[1])
		if err != nil {
			return err
		}
		var stats compactPrefixesStats
		rows, err := selectCompactPrefixRows(ctx, tx, compactMissing, compactPrefixCursor{}, opts.conversationID, opts.batch)
		if err != nil {
			return err
		}
		if err := inheritCompactPrefixes(ctx, tx, rows, &stats); err != nil {
			return err
		}
		c.Eq(int64(1), stats.converted)
		return nil
	}))
	c.EqDeep(&key, compactRead(t, pool, ids[0]).key)
	for _, id := range []string{ids[1], ids[2], after, nullHash} {
		c.Nil(compactRead(t, pool, id).key)
	}
}

func TestCompactPrefixesMissingIsolatesInterleavedConversations(t *testing.T) {
	c := assert.NewAborting(t)
	pool, a := compactFixture(t)
	b := compactScope(t, pool)
	key, hash := uuid.NewString(), uuid.NewString()
	// A seeds its walk from before its bounds. B has an in-range unkeyed
	// barrier. Time ranges overlap and every hash matches, so only the
	// conversation boundary keeps A's key away from B's targets.
	compactSeed(t, pool, a, 20, "complete", []byte(`{}`), &key, hash)
	aFirst := compactSeed(t, pool, a, 40, "complete", nil, nil, hash)
	aLast := compactSeed(t, pool, a, 80, "complete", nil, nil, hash)
	bFirst := compactSeed(t, pool, b, 10, "complete", nil, nil, hash)
	bMiddle := compactSeed(t, pool, b, 25, "complete", nil, nil, hash)
	barrier := compactSeed(t, pool, b, 30, "complete", []byte(`{}`), nil, hash)
	bLast := compactSeed(t, pool, b, 50, "complete", nil, nil, hash)
	unchanged := make(map[string]compactSnapshot)
	for _, id := range []string{bFirst, bMiddle, barrier, bLast} {
		unchanged[id] = compactRead(t, pool, id)
	}

	ctx := t.Context()
	c.NoError(pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// Read only our fixtures from the shared test database, then run a
		// single inheritance batch spanning both conversations.
		aRows, err := selectCompactPrefixRows(ctx, tx, compactMissing, compactPrefixCursor{}, a.conversationID, a.batch)
		c.NoError(err)
		bRows, err := selectCompactPrefixRows(ctx, tx, compactMissing, compactPrefixCursor{}, b.conversationID, b.batch)
		c.NoError(err)
		c.Eq(2, len(aRows))
		c.Eq(3, len(bRows))
		var stats compactPrefixesStats
		c.NoError(inheritCompactPrefixes(ctx, tx, append(aRows, bRows...), &stats))
		c.Eq(int64(2), stats.converted)
		c.Eq(int64(3), stats.skipped)
		return nil
	}))
	for _, id := range []string{aFirst, aLast} {
		s := compactRead(t, pool, id)
		c.EqDeep(&key, s.key)
		c.Nil(s.raw)
	}
	for id, before := range unchanged {
		c.EqDeep(before, compactRead(t, pool, id))
	}
}

func TestCompactPrefixesSparseGenericPlanBoundsUpdateProbes(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	ctx := t.Context()
	c.NoError(pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var version int
		c.NoError(tx.QueryRow(ctx, `SELECT current_setting('server_version_num')::int`).Scan(&version))
		if version < 180000 {
			t.Fatalf("probe regression requires PostgreSQL 18 or newer for EXPLAIN Index Searches; server_version_num=%d", version)
		}

		// A session-local table keeps planner statistics and row mutations
		// independent of other tests. Hash-based UUIDv4 IDs scatter a PK page
		// across time, and only about one row in 401 has no key.
		_, err := tx.Exec(ctx, `CREATE TEMP TABLE compact_sparse_turn (
			id uuid, created_at timestamptz, conversation_id uuid, status text,
			prefix_hash text, prefix_content jsonb, prefix_key text,
			PRIMARY KEY (id, created_at)
		) ON COMMIT DROP;
		INSERT INTO compact_sparse_turn
		SELECT overlay(overlay(md5(g::text) placing '4' from 13) placing 'a' from 17)::uuid,
			'2020-01-01Z'::timestamptz + g * interval '1 second',
			md5((g % 250)::text)::uuid, 'complete', 'matching',
			CASE WHEN (g / 250) % 3 = 0 THEN jsonb_build_object('model', 'synthetic', 'padding', repeat(md5(g::text), 12)) END,
			CASE WHEN g % 401 <> 0 THEN 'seed' END
		FROM generate_series(0, 349999) AS s(g);
		CREATE INDEX ON compact_sparse_turn (conversation_id, created_at DESC);
		CREATE INDEX ON compact_sparse_turn (conversation_id, prefix_key, created_at DESC, id DESC) WHERE prefix_content IS NOT NULL;
		ANALYZE compact_sparse_turn;
		SET LOCAL random_page_cost = 1.1;
		SET LOCAL plan_cache_mode = force_generic_plan;`)
		c.NoError(err)
		const batch = 200
		var ids []pgtype.UUID
		var times []time.Time
		c.NoError(tx.QueryRow(ctx, `SELECT array_agg(id ORDER BY id, created_at), array_agg(created_at ORDER BY id, created_at)
			FROM (SELECT id, created_at FROM compact_sparse_turn WHERE status = 'complete'
				AND prefix_key IS NULL AND prefix_content IS NULL AND id > '80000000-0000-0000-0000-000000000000'
				ORDER BY id, created_at LIMIT $1) page`, batch).Scan(&ids, &times))
		c.Eq(batch, len(ids))
		query := strings.ReplaceAll(updateCompactMissing, "conversations.conversation_turn", "pg_temp.compact_sparse_turn")
		_, err = tx.Exec(ctx, `PREPARE compact_sparse_update(uuid[], timestamptz[]) AS `+query)
		c.NoError(err)
		// EXPLAIN EXECUTE goes through the prepared UPDATE's plan cache.
		// Quote the arrays as SQL literals for the utility statement.
		var explain string
		c.NoError(tx.QueryRow(ctx, `SELECT format(
			'EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE compact_sparse_update(%L, %L)',
			$1::uuid[], $2::timestamptz[])`, ids, times).Scan(&explain))
		var raw []byte
		c.NoError(tx.QueryRow(ctx, explain).Scan(&raw))
		var genericPlans, customPlans int64
		c.NoError(tx.QueryRow(ctx, `SELECT generic_plans, custom_plans FROM pg_prepared_statements
			WHERE name = 'compact_sparse_update'`).Scan(&genericPlans, &customPlans))
		c.Eq(int64(1), genericPlans)
		c.Eq(int64(0), customPlans)
		var result []struct{ Plan compactExplainNode }
		c.NoError(json.Unmarshal(raw, &result))
		c.Eq(1, len(result))
		// The lock-selection scan witnesses that EXPLAIN reports real probe
		// counts. Bound the combined work without pinning the final join type.
		lockProbes, err := result[0].Plan.targetProbes("t_1")
		c.NoError(err)
		if lockProbes < batch {
			t.Fatalf("lock-selection Index Searches: %d, want at least %d", lockProbes, batch)
		}
		updateProbes, err := result[0].Plan.targetProbes("t")
		c.NoError(err)
		probes := lockProbes + updateProbes
		t.Logf("generic plans: %d, custom plans: %d, lock probes: %d, total target probes: %d", genericPlans, customPlans, lockProbes, probes)
		c.Eq(true, probes <= 2*batch, fmt.Sprintf("target probes: %d, bound: %d", probes, 2*batch))
		var converted int
		c.NoError(tx.QueryRow(ctx, `SELECT count(*) FROM pg_temp.compact_sparse_turn WHERE id = ANY($1) AND prefix_key = 'seed'`, ids).Scan(&converted))
		c.Eq(batch, converted)
		return nil
	}))
}

type compactExplainNode struct {
	Alias         string
	NodeType      string `json:"Node Type"`
	ActualLoops   int    `json:"Actual Loops"`
	IndexSearches *int   `json:"Index Searches"`
	Plans         []compactExplainNode
}

func (p compactExplainNode) targetProbes(alias string) (int, error) {
	n := 0
	if p.Alias == alias {
		switch p.NodeType {
		case "Bitmap Heap Scan":
			// The heap scan names the relation, but the bitmap index nodes
			// reporting Index Searches have no Alias. Refuse this shape
			// rather than silently treating its searches as zero.
			return 0, fmt.Errorf("EXPLAIN Bitmap Heap Scan on %s: cannot bound target Index Searches", alias)
		case "Index Scan", "Index Only Scan":
			if p.IndexSearches == nil {
				return 0, fmt.Errorf("EXPLAIN %s on %s did not report Index Searches", p.NodeType, alias)
			}
			n = *p.IndexSearches
		default:
			// A one-pass scan can feed a hash join, but repeated scans
			// do work the Index Searches bound cannot account for.
			if p.ActualLoops > 1 && strings.HasSuffix(p.NodeType, " Scan") {
				return 0, fmt.Errorf("EXPLAIN %s on %s ran %d loops: repeated non-index target scan", p.NodeType, alias, p.ActualLoops)
			}
		}
	}
	for _, child := range p.Plans {
		probes, err := child.targetProbes(alias)
		if err != nil {
			return 0, err
		}
		n += probes
	}
	return n, nil
}

func TestCompactPrefixesExplainTargetProbes(t *testing.T) {
	const bitmapScan = `{"Node Type":"Bitmap Heap Scan","Alias":%q,"Actual Loops":1,"Plans":[
		{"Node Type":"BitmapAnd","Plans":[
			{"Node Type":"Bitmap Index Scan","Index Searches":10000},
			{"Node Type":"Bitmap Index Scan","Index Searches":10000}
		]}
	]}`
	for _, tc := range []struct {
		name, alias, scan, wantErr string
		wantProbes                 int
	}{
		{"update bitmap", "t", fmt.Sprintf(bitmapScan, "t"), "EXPLAIN Bitmap Heap Scan on t: cannot bound target Index Searches", 0},
		{"lock bitmap", "t_1", fmt.Sprintf(bitmapScan, "t_1"), "EXPLAIN Bitmap Heap Scan on t_1: cannot bound target Index Searches", 0},
		{"predecessor bitmap", "t", fmt.Sprintf(bitmapScan, "p"), "", 200},
		{"repeated update seq scan", "t", `{"Node Type":"Seq Scan","Alias":"t","Actual Loops":200}`, "EXPLAIN Seq Scan on t ran 200 loops: repeated non-index target scan", 0},
		{"repeated lock tid scan", "t_1", `{"Node Type":"Tid Scan","Alias":"t_1","Actual Loops":2}`, "EXPLAIN Tid Scan on t_1 ran 2 loops: repeated non-index target scan", 0},
		{"single update seq scan", "t", `{"Node Type":"Seq Scan","Alias":"t","Actual Loops":1}`, "", 200},
		{"repeated predecessor seq scan", "t", `{"Node Type":"Seq Scan","Alias":"p","Actual Loops":200}`, "", 200},
		{"index only", "t", `{"Node Type":"Index Only Scan","Alias":"t","Index Searches":1}`, "", 201},
		{"missing searches", "t", `{"Node Type":"Index Scan","Alias":"t"}`, "EXPLAIN Index Scan on t did not report Index Searches", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			var node compactExplainNode
			c.NoError(json.Unmarshal([]byte(fmt.Sprintf(`{"Node Type":"ModifyTable","Alias":"t","Plans":[
				{"Node Type":"Nested Loop","Plans":[{"Node Type":"Index Scan","Alias":%q,"Index Searches":200},%s]}
			]}`, tc.alias, tc.scan)), &node))
			probes, err := node.targetProbes(tc.alias)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("targetProbes counted %d probes, want error: %s", probes, tc.wantErr)
				}
				c.Eq(tc.wantErr, err.Error())
				return
			}
			c.NoError(err)
			c.Eq(tc.wantProbes, probes)
		})
	}
}

func TestCompactPrefixesReportsCumulativeProgress(t *testing.T) {
	c := assert.NewAborting(t)
	pool, opts := compactFixture(t)
	var progress bytes.Buffer
	opts.batch, opts.progress = 1, &progress
	raw := compactTestEnvelope(t, pool, "progress")
	for i := range 11 {
		compactSeed(t, pool, opts, i, "complete", raw, nil, "hash")
	}
	_, err := compactPrefixes(t.Context(), pool, opts)
	c.NoError(err)
	c.StrContains(progress.String(), "10 of 11 starting candidates examined; 10 rows converted")
}
