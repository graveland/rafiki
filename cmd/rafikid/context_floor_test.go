// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const (
	floorTestWindow = 1_000_000
	floorTestModel  = "anthropic/claude-opus-5"
)

type floorFixture struct {
	*forkFixture
}

func newFloorFixture(t *testing.T) *floorFixture {
	t.Helper()
	f := newForkFixture(t)
	f.ctrl.daemonID = uniqueForkName("daemon")
	f.ctrl.SetCatalog(seedTestCatalog(t, map[string]int{floorTestModel: floorTestWindow}))
	return &floorFixture{forkFixture: f}
}

// addChild creates a child whose conversation window the synthetic catalog
// knows, and persists its child row so the warning path can write to it.
func (f *floorFixture) addChild(t *testing.T, mutate func(*childstore.Session)) (childID, convID string) {
	t.Helper()
	convID = f.conversation(t)
	childID = uniqueForkName("floor")
	sess := &childstore.Session{
		ChildID:     childID,
		OwnerUserID: f.owner,
		Kind:        protocol.KindFundi,
		Provider:    "anthropic",
		Model:       "claude-opus-5",
		SessionID:   convID,
		StartedAt:   time.Now(),
		Status:      protocol.StatusIdle,
	}
	if mutate != nil {
		mutate(sess)
	}
	f.ctrl.st.Insert(sess)
	if err := f.ctrl.writeRecord(childID); err != nil {
		t.Fatalf("write child row: %v", err)
	}
	return childID, convID
}

func (f *floorFixture) snapshot(t *testing.T, childID string) childstore.Snapshot {
	t.Helper()
	snap, ok := f.ctrl.st.Get(childID)
	if !ok {
		t.Fatalf("child %s missing from the store", childID)
	}
	return snap
}

func insertFloorOp(t *testing.T, pool *pgxpool.Pool, childID, phase, handover string, at time.Time) {
	t.Helper()
	_, err := pool.Exec(t.Context(), `INSERT INTO conversations.child_compaction
		(id, child_id, child_kind, phase, handover, handover_source, created_at, updated_at)
		VALUES ($1, $2, 'fundi', $3, $4, 'text', $5, $5)`,
		"cop_"+uuid.NewString(), childID, phase, handover, at)
	assert.NewAborting(t).NoError(err, "insert compaction operation")
}

func insertFloorTurn(t *testing.T, pool *pgxpool.Pool, convID, status string, input, cacheRead, cacheCreation *int64, at time.Time) {
	t.Helper()
	_, err := pool.Exec(t.Context(), `INSERT INTO conversations.conversation_turn
		(conversation_id, ordinal, status, input_tokens, cache_read_tokens, cache_creation_tokens, created_at)
		VALUES ($1::uuid, 0, $2, $3, $4, $5, $6)`,
		convID, status, input, cacheRead, cacheCreation, at)
	assert.NewAborting(t).NoError(err, "insert conversation turn")
}

func int64Ptr(v int64) *int64 { return &v }

func closedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), os.Getenv("RAFIKI_TEST_DSN"))
	assert.NewAborting(t).NoError(err, "open pool")
	pool.Close()
	return pool
}

func TestContextFloorForNoDoneOperation(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, nil)
	f.insertOp(t, id, "admitted", "still running", time.Now().Add(-time.Minute))
	got, err := f.ctrl.contextFloorFor(t.Context(), id)
	a.NoError(err)
	a.Eq(contextFloor{}, got)
}

func (f *floorFixture) insertOp(t *testing.T, childID, phase, handover string, at time.Time) {
	t.Helper()
	insertFloorOp(t, f.pool, childID, phase, handover, at)
}

func TestContextFloorForFirstAndLastCall(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", strings.Repeat("h", 400), at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(100_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(110_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(100_000), int64Ptr(15_000), int64Ptr(5_000), at.Add(3*time.Minute))
	got, err := f.ctrl.contextFloorFor(t.Context(), id)
	a.NoError(err)
	a.Eq(contextFloor{Found: true, Baseline: 100_000, Current: 120_000, Calls: 3, HandoverBytes: 400}, got)
}

func TestContextFloorForIgnoresCallsBeforeTheBoundary(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(500_000), int64Ptr(0), int64Ptr(0), at.Add(-time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(500_000), int64Ptr(0), int64Ptr(0), at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(200_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	got, err := f.ctrl.contextFloorFor(t.Context(), id)
	a.NoError(err)
	a.Eq(contextFloor{Found: true, Baseline: 200_000, Current: 200_000, Calls: 1, HandoverBytes: 8}, got)
}

func TestContextFloorForIgnoresIncompleteAndNullUsage(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", strings.Repeat("x", 100), at)
	insertFloorTurn(t, f.pool, convID, "pending", int64Ptr(400_000), int64Ptr(0), int64Ptr(0), at.Add(-time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(300_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "pending", int64Ptr(400_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	insertFloorTurn(t, f.pool, convID, "error", int64Ptr(500_000), int64Ptr(0), int64Ptr(0), at.Add(3*time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", nil, int64Ptr(0), int64Ptr(0), at.Add(4*time.Minute))
	got, err := f.ctrl.contextFloorFor(t.Context(), id)
	a.NoError(err)
	a.Eq(contextFloor{Found: true, Baseline: 300_000, Current: 300_000, Calls: 1, Pending: 1, HandoverBytes: 100}, got)
}

func TestContextFloorForUsesTheLatestDoneOperation(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	old := time.Now().Add(-2 * time.Hour)
	t0 := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "older handover", old)
	f.insertOp(t, id, "failed", strings.Repeat("f", 999), t0.Add(30*time.Second))
	f.insertOp(t, id, "done", strings.Repeat("n", 80), t0)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(500_000), int64Ptr(0), int64Ptr(0), old.Add(time.Hour))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(100_000), int64Ptr(0), int64Ptr(0), t0.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(120_000), int64Ptr(0), int64Ptr(0), t0.Add(2*time.Minute))
	got, err := f.ctrl.contextFloorFor(t.Context(), id)
	a.NoError(err)
	a.Eq(contextFloor{Found: true, Baseline: 100_000, Current: 120_000, Calls: 2, HandoverBytes: 80}, got)
}

func TestRaisedWarningThreshold(t *testing.T) {
	a := assert.NewAborting(t)
	a.Eq(650_000.0, raisedWarningThreshold(650_000, 1_000_000, 0), "no baseline")
	a.Eq(650_000.0, raisedWarningThreshold(650_000, 1_000_000, -5), "negative baseline")
	a.Eq(600_000.0, raisedWarningThreshold(600_000, 1_000_000, 400_000), "headroom still below base")
	a.Eq(700_000.0, raisedWarningThreshold(500_000, 1_000_000, 550_000), "headroom above floor")
	a.Eq(900_000.0, raisedWarningThreshold(500_000, 1_000_000, 800_000), "capped")
	a.Eq(650_000.0, raisedWarningThreshold(650_000, 1_000_000, 500_000), "exact base")
}

func TestFloorNoticeApplicability(t *testing.T) {
	a := assert.NewAborting(t)
	found := contextFloor{Found: true, Baseline: 600}
	a.Eq("", floorNotice(1_200, 1_000_000, contextFloor{Baseline: 600}), "no done operation")
	a.Eq("", floorNotice(1_200, 1_000_000, contextFloor{Found: true, Baseline: 0}), "no complete call yet")
	a.True(floorNotice(1_200, 1_000_000, found) != "", "baseline*2 == n applies")
	a.Eq("", floorNotice(1_201, 1_000_000, found), "baseline*2 == n-1 does not apply")
}

func TestFloorNoticeVariants(t *testing.T) {
	a := assert.NewAborting(t)
	varA := contextFloor{Found: true, Baseline: 100_000, HandoverBytes: 400_000, Calls: 3}
	a.Eq("Your last compaction left you at 10% (100000 tokens), and the hand-over alone was about 100000 tokens. Compacting again frees at most 50000 tokens. Keep only what exists nowhere else; point to the ledgers and documents for the rest. Compact again only if it will free meaningful space.",
		floorNotice(150_000, 1_000_000, varA), "variant A")
	boundary := contextFloor{Found: true, Baseline: 100_000, HandoverBytes: 200_000, Calls: 3}
	a.True(strings.Contains(floorNotice(150_000, 1_000_000, boundary), "the hand-over alone was about 50000 tokens"), "handoverTokens*2 == baseline chooses variant A")
	varB := contextFloor{Found: true, Baseline: 100_000, HandoverBytes: 40_000, Calls: 4}
	a.Eq("Your last compaction left you at 10% (100000 tokens). After it your prompt grew 50000 tokens over 4 calls; the hand-over was about 10000 tokens. Compacting again frees at most 50000 tokens. Write the next hand-over for the current step only and begin from it without re-reading. Compact again only if it will free meaningful space.",
		floorNotice(150_000, 1_000_000, varB), "variant B")
}

func TestFloorNoticeNegativeGrowthClampsAtZero(t *testing.T) {
	a := assert.NewAborting(t)
	got := floorNotice(600_000, 1_000_000, contextFloor{Found: true, Baseline: 950_000, Calls: 1})
	a.Eq("Your last compaction left you at 95% (950000 tokens). After it your prompt grew 0 tokens over 1 calls; the hand-over was about 0 tokens. Compacting again frees at most 0 tokens. Write the next hand-over for the current step only and begin from it without re-reading. Compact again only if it will free meaningful space.", got)
	a.StrContains(got, "frees at most 0 tokens")
	a.False(regexp.MustCompile(`-\d`).MatchString(got), "negative token figure: %s", got)
}

func TestRefuseUselessCompactionNoCallSince(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, nil)
	f.insertOp(t, id, "done", "handover", time.Now().Add(-time.Hour))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id)
	a.EqualError(err, "compact: you compacted moments ago and have made no model call since; continue from your hand-over")
}

func TestRefuseUselessCompactionGrowthBelowMinimum(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(570_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id)
	a.EqualError(err, "compact: your prompt is 570000 tokens, only 10000 above the 560000 it started at after your last compaction; compacting again frees at most that much. Continue the current step")
}

func TestRefuseUselessCompactionSingleCallNoGrowthRefused(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id)
	a.EqualError(err, "compact: your prompt is 560000 tokens, only 0 above the 560000 it started at after your last compaction; compacting again frees at most that much. Continue the current step")
}

func TestRefuseUselessCompactionAboveTheCapAdmits(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	at := time.Now().Add(-time.Hour)

	aboveCap, convID := f.addChild(t, nil)
	f.insertOp(t, aboveCap, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(950_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(980_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, aboveCap), aboveCap), "Current at or above the cap admits despite small growth")

	atCap, convID2 := f.addChild(t, nil)
	f.insertOp(t, atCap, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(870_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(900_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, atCap), atCap), "Current exactly at the cap admits")

	belowCap, convID3 := f.addChild(t, nil)
	f.insertOp(t, belowCap, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID3, "complete", int64Ptr(850_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID3, "complete", int64Ptr(880_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, belowCap), belowCap)
	a.EqualError(err, "compact: your prompt is 880000 tokens, only 30000 above the 850000 it started at after your last compaction; compacting again frees at most that much. Continue the current step")
}

func TestRefuseUselessCompactionGrowthAtMinimumIsAdmitted(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	at := time.Now().Add(-time.Hour)
	admitted, convID := f.addChild(t, nil)
	f.insertOp(t, admitted, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(660_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, admitted), admitted), "growth exactly compactMinGrowth*w is admitted")

	refused, convID2 := f.addChild(t, nil)
	f.insertOp(t, refused, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(659_999), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, refused), refused)
	a.EqualError(err, "compact: your prompt is 659999 tokens, only 99999 above the 560000 it started at after your last compaction; compacting again frees at most that much. Continue the current step")
}

func TestRefuseUselessCompactionNoOperationAdmits(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, nil)
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id))
}

func TestRefuseUselessCompactionUnknownWindowAdmits(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, func(s *childstore.Session) { s.Model = "claude-unknown" })
	f.insertOp(t, id, "done", "handover", time.Now().Add(-time.Hour))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id))
}

func TestRefuseUselessCompactionDatabaseErrorFailsOpen(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, nil)
	f.insertOp(t, id, "done", "handover", time.Now().Add(-time.Hour))
	f.ctrl.pool = closedPool(t)
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id))
}

func TestRefuseUselessCompactionPendingCallAdmits(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	at := time.Now().Add(-time.Hour)

	noCalls, convID := f.addChild(t, nil)
	f.insertOp(t, noCalls, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "pending", int64Ptr(570_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, noCalls), noCalls), "pending call with no completed call admits")

	lowGrowth, convID2 := f.addChild(t, nil)
	f.insertOp(t, lowGrowth, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(570_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	insertFloorTurn(t, f.pool, convID2, "pending", int64Ptr(570_000), int64Ptr(0), int64Ptr(0), at.Add(3*time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, lowGrowth), lowGrowth), "pending call admits below-minimum growth")
}

func TestRefuseUselessCompactionDoesNotDependOnTheWarningSwitch(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	f.ctrl.contextWarning = 0
	id, _ := f.addChild(t, nil)
	f.insertOp(t, id, "done", "handover", time.Now().Add(-time.Hour))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id)
	a.EqualError(err, "compact: you compacted moments ago and have made no model call since; continue from your hand-over")
}

func TestRefuseUselessCompactionZeroUsageAdmits(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	at := time.Now().Add(-time.Hour)

	zeroUsage, convID := f.addChild(t, nil)
	f.insertOp(t, zeroUsage, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(0), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, zeroUsage), zeroUsage), "complete call with input_tokens=0 is unknown usage, not a floor")

	zeroThenReal, convID2 := f.addChild(t, nil)
	f.insertOp(t, zeroThenReal, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(0), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID2, "complete", int64Ptr(50_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	a.NoError(f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, zeroThenReal), zeroThenReal), "a zero-usage first call leaves an unknown baseline")
}

func TestRefuseUselessCompactionBelowBaselineClampsDisplay(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(600_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(550_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	err := f.ctrl.refuseUselessCompaction(t.Context(), f.snapshot(t, id), id)
	a.EqualError(err, "compact: your prompt is 550000 tokens, only 0 above the 600000 it started at after your last compaction; compacting again frees at most that much. Continue the current step")
	if err != nil {
		a.StrContains(err.Error(), "only 0 above")
		a.False(strings.Contains(err.Error(), "-"), "negative figure in refusal: %s", err.Error())
	}
}

func TestContextFloorForHonorsCallerContext(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, func(s *childstore.Session) {
		s.Kind = protocol.KindClaude
		s.SessionID = "claude-session"
	})
	got, err := f.ctrl.contextFloorFor(t.Context(), id)
	a.NoError(err)
	a.Eq(contextFloor{}, got)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = f.ctrl.contextFloorFor(ctx, id)
	a.Error(err, "a cancelled caller context must reach the claude conversation lookup")
}
