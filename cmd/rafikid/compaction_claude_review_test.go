// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"

	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestCompactionClaudeBootOnlyDrivesUnconsumedDone(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.inboxStore = inboxdb.New(f.pool)
	op, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "hand-over"))
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.agent_inbox WHERE id=$1`, op.ID)
	})
	_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDone, compactops.Fields{})
	a.NoError(err)
	rec := childstore.ChildRecord{ChildID: id, Kind: protocol.KindClaude, Status: string(protocol.StatusIdle), Labels: map[string]string{claudeCutOpLabel: op.ID}}
	_, drive, seal, err := c.claudeBootDecision(t.Context(), rec, ownedByMe)
	a.NoError(err)
	a.True(drive)
	a.True(seal)
	a.NoError(c.inboxStore.MarkConsumed(t.Context(), []string{op.ID}))
	a.False(c.recoverClaudeCompaction(t.Context(), rec, ownedByMe), "ordinary recovery must rebind the live launch")
}

type bootCompactionOpenFault struct {
	compactops.Store
	calls int
}

func (s *bootCompactionOpenFault) Open(ctx context.Context, id string) (compactops.Op, bool, error) {
	s.calls++
	if s.calls == 1 {
		return compactops.Op{}, false, errors.New("injected transient operation read failure")
	}
	return s.Store.Open(ctx, id)
}

func TestCompactionClaudeBootRetriesOnlyAffectedChild(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	wrapped := &bootCompactionOpenFault{Store: c.compactions}
	c.compactions = wrapped
	ordinary := childstore.ChildRecord{ChildID: "c_ordinary", Kind: protocol.KindClaude, Status: string(protocol.StatusIdle)}
	a.False(c.recoverClaudeCompaction(t.Context(), ordinary, ownedByMe))
	a.Eq(0, wrapped.calls)
	c.holdCompaction(id, op.ID)
	marked := ordinary
	marked.ChildID = id
	a.True(c.recoverClaudeCompaction(t.Context(), marked, ownedByMe))
	a.Eq(2, wrapped.calls)
	_, held := c.compactionHeld(id)
	a.True(held)
}

func TestCompactionClaudeBootSealsFailedSessionBeforeCapture(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	_, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{})
	a.NoError(err)
	producer := newCaptureHarness(t).c
	producer.compactions = c.compactions
	producer.captureStore = capture.NewCaptureStore(f.pool)
	mux, _ := captureMounted(t, producer, producer.captureStore, nil, nil)
	a.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), id, "", "old session", true, captureOld)))
	a.NoError(producer.captureStore.MarkClearPending(t.Context(), id))
	rec := childstore.ChildRecord{ChildID: id, Kind: protocol.KindClaude, Status: string(protocol.StatusExited), SessionID: captureNew, Labels: map[string]string{claudeCutOpLabel: op.ID}}
	a.True(producer.recoverClaudeCompaction(t.Context(), rec, ownedByMe))
	a.Eq(http.StatusServiceUnavailable, captureServe(mux, captureHTTPRequest(t.Context(), id, "", "surviving replacement", true, captureNew)))
	var pending bool
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT clear_pending FROM conversations.conversation WHERE external_ref=$1`, id).Scan(&pending))
	a.True(pending)
}

func TestCompactionClaudeRestoreFencesOwnerAndIntent(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	producer := newCaptureHarness(t).c
	producer.captureStore = capture.NewCaptureStore(f.pool)
	mux, _ := captureMounted(t, producer, producer.captureStore, nil, nil)
	a.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), id, "", "previous history", true, captureOld)))
	var cid string
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT id::text FROM conversations.conversation WHERE external_ref=$1`, id).Scan(&cid))
	a.NoError(producer.captureStore.MarkClearPending(t.Context(), id))
	launch := uuid.NewString()
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.SessionID = captureNew
		s.Labels[claudeCutOpLabel] = op.ID
		s.Labels[childstore.DarajaLaunchLabel] = launch
		s.Labels["rafiki/executor"] = "pin"
	}))
	snap, _ := c.st.Get(id)
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$1,session_id=$2,daemon_id='stale-owner-check' WHERE child_id=$3`, snap.Labels, captureNew, id)
	a.NoError(err)
	a.True(errors.Is(c.restoreClaudeCutSession(t.Context(), op, snap, captureOld, cid), errDarajaBindingMismatch))
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id=$1,labels=labels||jsonb_build_object('rafiki/daraja-notice-launch','successor'::text) WHERE child_id=$2`, c.daemonID, id)
	a.NoError(err)
	a.True(errors.Is(c.restoreClaudeCutSession(t.Context(), op, snap, captureOld, cid), errDarajaBindingMismatch))
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$1 WHERE child_id=$2`, snap.Labels, id)
	a.NoError(err)
	a.NoError(c.restoreClaudeCutSession(t.Context(), op, snap, captureOld, cid))
	var session string
	var pending, marked bool
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT c.session_id,k.clear_pending,c.labels ? 'rafiki/compaction-op' FROM conversations.child c JOIN conversations.conversation k ON k.external_ref=c.child_id WHERE c.child_id=$1`, id).Scan(&session, &pending, &marked))
	a.Eq(captureOld, session)
	a.False(pending)
	a.False(marked)
}

func TestCompactionClaudeDeliveryAssociationLossFailsAndReleases(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	op, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	c.holdCompaction(id, op.ID)
	run := c.compactRuns[id]
	run.claude = &claudeCompactionRun{}
	c.finishOrDeliverClaudeCompaction(t.Context(), op, run)
	op, err = c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseFailed, op.Phase)
	_, held := c.compactionHeld(id)
	a.False(held)
}

func TestCompactionClaudeMissingLocalChildFailsAndReleases(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.holdCompaction(id, op.ID)
	c.st.Delete(id)
	c.driveClaudeCompaction(op, c.compactRuns[id])
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseFailed, got.Phase)
	a.StrContains(got.Error, "not tracked")
	_, held := c.compactionHeld(id)
	a.False(held)
}

func TestCompactionClaudeClearDisarmIsExactAndRestoresCapture(t *testing.T) {
	a := assert.NewAborting(t)
	f := newCaptureCutFixture(t, newCaptureHarness(t), nil, true)
	c := f.c
	c.baseCtx = t.Context()
	a.True(c.bindCaptureReplacement(f.cut, captureNew))
	a.Eq(http.StatusOK, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
	w, ok := c.captureWitness(f.cut)
	a.True(ok)
	a.True(c.finishCaptureCut(f.cut, w))
	closure, err := c.closeCaptureIntake(t.Context(), f.child, captureNew, time.Second)
	a.NoError(err)
	a.NoError(c.captureStore.MarkClearPending(t.Context(), f.child))
	a.True(c.armCaptureClear(closure))
	arm := &captureClearArm{cut: closure, uuid: uuid.NewString()}
	c.clearExpected.Store(f.child, arm)
	c.abortFencedClearArm(f.child, &captureClearArm{cut: closure}, false)
	_, stillArmed := c.clearExpected.Load(f.child)
	a.True(stillArmed)
	c.disarmFencedClear(f.child, nil)
	_, stillArmed = c.clearExpected.Load(f.child)
	a.False(stillArmed)
	a.Eq(http.StatusOK, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", "continue after no reset", true, captureNew)))
	a.Eq(http.StatusServiceUnavailable, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", "late old session", true, captureOld)))
}

func TestCompactionClaudeCaptureStartupRefusesBeforeBootScan(t *testing.T) {
	a := assert.NewAborting(t)
	var ready recoveryGate
	h := captureStartupGate(ready.isDone, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	result := func(path string) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, nil))
		return w.Code
	}
	a.Eq(http.StatusServiceUnavailable, result("/v1/messages"))
	a.Eq(http.StatusNoContent, result("/healthz"))
	ready.markDone()
	a.Eq(http.StatusNoContent, result("/v1/messages"))
}

func TestCompactionClaudeRetiringExitTailRunsOnceOnRelease(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.holdCompaction(id, op.ID)
	ch := new(child.Child)
	c.compactRuns[id].claude = &claudeCompactionRun{retiring: ch}
	runs := 0
	a.True(c.deferClaudeCompactionExit(id, ch, func() { runs++ }))
	a.Eq(0, runs)
	c.releaseCompaction(id)
	c.releaseCompaction(id)
	a.Eq(1, runs)
}

func TestCompactionClaudeRependFencesOwnershipAndPhase(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.inboxStore = inboxdb.New(f.pool)
	op, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "original"))
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.agent_inbox WHERE id=$1`, op.ID)
	})
	_, err = c.inboxStore.Reject(t.Context(), []string{op.ID}, "fixture")
	a.NoError(err)
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=labels||jsonb_build_object('rafiki/compaction-op',$1::text),daemon_id='foreign-repend-fixture' WHERE child_id=$2`, op.ID, id)
	a.NoError(err)
	state := func() string {
		var state string
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT state FROM conversations.agent_inbox WHERE id=$1`, op.ID).Scan(&state))
		return state
	}
	a.NoError(c.rependClaudeHandover(t.Context(), op, "wrong owner"))
	a.Eq("dropped", state())
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id=$1 WHERE child_id=$2`, c.daemonID, id)
	a.NoError(err)
	_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.rependClaudeHandover(t.Context(), op, "wrong phase"))
	a.Eq("dropped", state())
	_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, compactops.PhaseFailed, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.rependClaudeHandover(t.Context(), op, "explicit retry"))
	a.Eq("pending", state())
}

func TestCompactionClaudeBootWitnessFindsWithheldEnvelope(t *testing.T) {
	a := assert.NewAborting(t)
	f := newCaptureCutFixture(t, newCaptureHarness(t), nil, true, withheldHandover)
	f.c.pool = f.pool
	a.True(f.c.bindCaptureReplacement(f.cut, captureNew))
	a.Eq(http.StatusOK, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
	op := compactops.Op{ID: "cop_capture_fixture", HandoverSource: "text", Handover: "text withheld by launch"}
	bootSpec := captureHandoverSpec{Conversation: f.convID, PreviousHead: f.oldHead, Text: compactionEnvelope(op, op.Handover)}
	_, found, err := f.c.readClaudeCutWitness(t.Context(), op, bootSpec)
	a.NoError(err)
	a.True(found)
}

func TestCompactionClaudeNoChildStoreOpensCaptureStartupGate(t *testing.T) {
	a := assert.NewAborting(t)
	c := newTestController(t)
	c.loadChildren(c.baseCtx)
	a.True(c.claudeCaptureBoot.isDone())
}

func TestCompactionClaudeStaleReservedRowDoesNotPoisonReplay(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires the enabled candidate overlay")
	}
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.inboxStore = inboxdb.New(f.pool)
	op, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "reserved"))
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.agent_inbox WHERE child_id=$1`, id)
	})
	var writes []string
	q := inbox.NewQueue(inbox.QueueConfig{Store: c.inboxStore, Deliver: func(ctx context.Context, b inbox.Batch) (bool, error) {
		if b.Source == claudeHandoverSource {
			return c.deliverInbox(ctx, b)
		}
		writes = append(writes, b.Frags...)
		return false, nil
	}})
	a.True(errors.Is(q.DeliverAll(t.Context(), id), errInboxCompactionHeld))
	_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseCancelled, compactops.Fields{})
	a.NoError(err)
	_, err = q.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "later operator prompt"})
	a.NoError(err)
	a.NoError(q.DeliverAll(t.Context(), id))
	a.EqDeep([]string{"later operator prompt"}, writes)
	var state string
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT state FROM conversations.agent_inbox WHERE id=$1`, op.ID).Scan(&state))
	a.Eq("dropped", state)
}

type unavailableCompactionSeed struct{ compactops.Store }

func (unavailableCompactionSeed) ForDaemon(context.Context, string) ([]compactops.Op, error) {
	return nil, errors.New("fixture compaction seed read failed")
}

type oneFailedBootInventory struct {
	seedChildStore
	failed bool // only the caller and its subsequent scheduler retry use this
}

func (s *oneFailedBootInventory) List(ctx context.Context) ([]childstore.ChildRecord, error) {
	if !s.failed {
		s.failed = true
		return nil, errors.New("fixture inventory read failed")
	}
	return s.seedChildStore.List(ctx)
}

func TestCompactionClaudeBootDegradedGateKeepsSuspectSealed(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires the enabled candidate overlay")
	}
	for _, listFailed := range []bool{false, true} {
		t.Run(fmt.Sprintf("inventory-failure=%t", listFailed), func(t *testing.T) {
			a := assert.NewAborting(t)
			c := newTestController(t)
			ordinary, suspect := "c_"+uuid.NewString(), "c_"+uuid.NewString()
			recs := []childstore.ChildRecord{
				{ChildID: ordinary, Kind: protocol.KindClaude, SessionID: captureOld},
				{ChildID: suspect, Kind: protocol.KindClaude, SessionID: captureNew, Labels: map[string]string{claudeCutOpLabel: "cop_suspect"}},
			}
			c.compactions = unavailableCompactionSeed{}
			c.children = &seedChildStore{recs: recs}
			if listFailed {
				c.children = &oneFailedBootInventory{seedChildStore: seedChildStore{recs: recs}}
			}
			mux, _ := captureMounted(t, c, capture.NewCaptureStore(openTestPool(t)), nil, nil)
			h := captureStartupGate(c.claudeCaptureBoot.isDone, mux)
			probe := func(id, session string) int {
				return captureServe(h, captureHTTPRequest(t.Context(), id, "", "startup request", true, session))
			}
			c.loadChildren(c.baseCtx)
			if listFailed {
				a.Eq(http.StatusServiceUnavailable, probe(suspect, captureNew))
			}
			deadline := time.Now().Add(5 * time.Second)
			for !c.claudeCaptureBoot.isDone() && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			a.Eq(http.StatusOK, probe(ordinary, captureOld))
			a.Eq(http.StatusServiceUnavailable, probe(suspect, captureNew))
		})
	}
}

func TestCompactionClaudeCloseRefusesExitedBootPlaceholder(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires the enabled candidate overlay")
	}
	a := assert.NewAborting(t)
	c := newTestController(t)
	const id = "c_recovering"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited})
	c.holdCompaction(id, "cop_recovering")
	a.Error(c.Close(id))
	_, exists := c.st.Get(id)
	a.True(exists)
	c.releaseCompaction(id)
	a.NoError(c.Close(id))
}

func TestCompactionClaudeDoneReservedRowSurvivesGenericDelivery(t *testing.T) {
	if !claudeCompactionAvailable {
		t.Skip("requires the enabled candidate overlay")
	}
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.inboxStore = inboxdb.New(f.pool)
	op, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "reserved"))
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.agent_inbox WHERE id=$1`, op.ID)
	})
	a.NoError(c.st.Update(id, func(s *childstore.Session) {
		s.SessionID = captureNew
		s.Labels[claudeCutOpLabel] = op.ID
		s.Labels[claudeCutHeadLabel] = "fixture-head"
		s.Labels[childstore.DarajaLaunchLabel] = "fixture-launch"
		s.Labels["rafiki/executor"] = "fixture-pin"
	}))
	snap, _ := c.st.Get(id)
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=$1,session_id=$2 WHERE child_id=$3`, snap.Labels, snap.SessionID, id)
	a.NoError(err)
	op, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDone, compactops.Fields{})
	a.NoError(err)
	q := inbox.NewQueue(inbox.QueueConfig{Store: c.inboxStore, Deliver: c.deliverInbox})
	a.True(errors.Is(q.DeliverAll(t.Context(), id), errInboxCompactionHeld), "no in-memory hold; the durable intent must protect the row")
	state, err := c.claudeHandoverState(t.Context(), op)
	a.NoError(err)
	a.Eq("pending", state)

	// Exercise the store half separately: a drop racing the live attempt
	// must not commit the label removal when consumption refuses the row.
	n, err := c.inboxStore.Reject(t.Context(), []string{op.ID}, "fixture dropped legacy row")
	a.NoError(err)
	a.Eq(1, n)
	a.True(errors.Is(c.consumeClaudeHandover(t.Context(), op, snap, false), errDarajaBindingMismatch))
	var label, head string
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT coalesce(labels->>'rafiki/compaction-op',''),coalesce(labels->>'rafiki/compaction-head','') FROM conversations.child WHERE child_id=$1`, id).Scan(&label, &head))
	a.Eq(op.ID, label, "failed consume must retain the durable boot fence")
	a.Eq("fixture-head", head)
	state, err = c.claudeHandoverState(t.Context(), op)
	a.NoError(err)
	a.Eq("dropped", state)
	// The dormant boot association can outlast the ordinary inbox TTL.
	// Roll only this fixture's acceptance past the sweep cutoff.
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.agent_inbox SET accepted_at=$2 WHERE id=$1`, op.ID, time.Now().Add(-48*time.Hour))
	a.NoError(err)
	_, err = c.inboxStore.Sweep(t.Context(), time.Now().Add(-24*time.Hour))
	a.NoError(err)
	state, err = c.claudeHandoverState(t.Context(), op)
	a.NoError(err)
	a.Eq("dropped", state)
}
