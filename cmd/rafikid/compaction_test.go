// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/store"
	"golang.org/x/sys/unix"
)

func TestCompactionFileReadCapability(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts fundi.RuntimeOptions
		want bool
	}{
		{name: "no_executor", opts: fundi.RuntimeOptions{Tools: "read", ExecutorTools: []string{"read"}}},
		{name: "builtin_read_excluded", opts: fundi.RuntimeOptions{Executor: &boundExecutor{}, Tools: "compact", ExecutorTools: []string{"read"}}},
		{name: "builtins_disabled", opts: fundi.RuntimeOptions{Executor: &boundExecutor{}, NoBuiltinTools: true, ExecutorTools: []string{"read"}}},
		{name: "executor_read_excluded", opts: fundi.RuntimeOptions{Executor: &boundExecutor{}, Tools: "read", ExecutorTools: []string{"bash"}}},
		{name: "executor_serves_nothing", opts: fundi.RuntimeOptions{Executor: &boundExecutor{}, Tools: "read", ExecutorTools: []string{}}},
		{name: "unknown_executor_tools", opts: fundi.RuntimeOptions{Executor: &boundExecutor{}, Tools: "compact,read"}, want: true},
		{name: "executor_serves_read", opts: fundi.RuntimeOptions{Executor: &boundExecutor{}, Tools: "compact,read", ExecutorTools: []string{"read"}}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := compactionFileReadAllowed(tc.opts); got != tc.want {
				t.Fatalf("compactionFileReadAllowed = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestCompactionAdmissionLocalSecretPath(t *testing.T) {
	// The relative name is clean; only the resolved path contains the secret.
	// This workspace does not exist, so an early open would fail instead.
	c := &Controller{}
	c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}}
	snap := childstore.Snapshot{Kind: protocol.KindClaude, Cwd: filepath.Join(t.TempDir(), scrubSecret), OwnerUserID: "owner"}
	text, _, ref, err := (compactService{c: c, fileRead: fixedCapability(true)}).resolve(t.Context(), snap, "", "missing", "")
	if err == nil || !strings.Contains(err.Error(), "contains the value of secret") {
		t.Fatalf("want secret refusal before opening workspace, got %v", err)
	}
	a := assert.NewAborting(t)
	a.False(strings.Contains(err.Error(), scrubSecret))
	a.Eq("", text)
	a.Eq("", ref)
}

func TestCompactionAdmissionSources(t *testing.T) {
	c := &Controller{}
	a := assert.NewAborting(t)
	dir := t.TempDir()
	snap := childstore.Snapshot{Kind: protocol.KindClaude, Cwd: dir, OwnerUserID: "owner"}
	a.NoError(os.WriteFile(filepath.Join(dir, "good"), []byte("valid\n"), 0600))
	a.NoError(os.WriteFile(filepath.Join(dir, "big"), []byte(strings.Repeat("a", maxHandover+1)), 0600))
	a.NoError(os.Symlink(t.TempDir(), filepath.Join(dir, "link")))
	c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}}
	for _, tc := range []struct {
		name, text, file, memory, want string
		canRead                        bool
	}{
		{name: "none", want: "exactly one"},
		{name: "mixed", text: "x", file: "good", want: "exactly one"},
		{name: "whitespace", text: " \n", want: "UTF-8"},
		{name: "invalid utf8", text: "\xff", want: "UTF-8"},
		{name: "oversize", text: strings.Repeat("a", maxHandover+1), want: "32 KiB"},
		{name: "secret", text: scrubSecret, want: "secret"},
		{name: "memory capability", memory: "project.a", want: "memory read capability"},
		{name: "file capability", file: "good", want: "file read capability"},
		{name: "traversal", file: "../outside", want: "outside the workspace", canRead: true},
		{name: "directory", file: ".", want: "must be regular", canRead: true},
		{name: "oversize file", file: "big", want: "32 KiB", canRead: true},
		{name: "symlink escape", file: "link/anything", want: "cannot open workspace file", canRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := (compactService{c: c, fileRead: fixedCapability(tc.canRead)}).resolve(t.Context(), snap, tc.text, tc.file, tc.memory)
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
	text, source, ref, err := (compactService{c: c, fileRead: fixedCapability(true)}).resolve(t.Context(), snap, "", "good", "")
	a.NoError(err)
	a.Eq("valid\n", text)
	a.Eq("file", source)
	a.Eq(filepath.Join(dir, "good"), ref)
}

type noOpenCompaction struct {
	compactops.Store
	opens atomic.Int32
}

func (s *noOpenCompaction) Open(context.Context, string) (compactops.Op, bool, error) {
	s.opens.Add(1)
	return compactops.Op{}, false, nil
}

func TestCompactionAdmissionLifecycleAndBudget(t *testing.T) {
	c := newTestController(t)
	storage := &noOpenCompaction{}
	c.compactions = storage
	a := assert.NewAborting(t)
	id := spawnTestChild(t, c, nil)
	s := compactService{c: c, childID: id}
	refuse := func(want string) {
		t.Helper()
		_, end, err := s.Compact(t.Context(), "one", "", "")
		a.False(end)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("want %q; got %v", want, err)
		}
	}
	refuse("requires an owned managed Claude launch")
	c.claudeDeliveries.beginAbort(id)
	refuse("abort is in progress")
	c.claudeDeliveries.cancelAbort(id)
	a.True(c.spawnClaims.tryClaimStopped(id))
	refuse("lifecycle operation")
	c.spawnClaims.release(id)
	a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Kind = protocol.KindFundi }))
	c.breaches.mark(id)
	refuse("budget-halted")
	a.Eq(int32(0), storage.opens.Load(), "halted admission must never reach storage")
	c.breaches.clear(id)
	for _, kind := range []string{protocol.KindScript, protocol.KindFundi} {
		a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Kind = kind; s.Native = kind == protocol.KindFundi }))
		refuse("live registered agent")
	}
	s.childID = "missing"
	refuse("live registered agent")
}

func TestCompactionHoldDelivery(t *testing.T) {
	c, q := budgetHoldController(t)
	a := assert.NewAborting(t)
	id := spawnTestChild(t, c, nil)
	c.holdCompaction(id, "cop_test")
	for _, mode := range []inbox.Mode{inbox.ModePrompt, inbox.ModeSteer, inbox.ModeAbort} {
		_, err := c.deliverInbox(t.Context(), inbox.Batch{ChildID: id, Mode: mode, IDs: []string{"message"}})
		a.True(errors.Is(err, errInboxCompactionHeld))
		a.True(quietDeferral(err))
	}
	for _, frame := range []string{`{"type":"abort"}`, `{"type":"new_session"}`} {
		a.EqualError(c.Send(id, json.RawMessage(frame)), compactBusy().Error())
	}
	c.deliverOrphans(id, []inbox.Inbound{{ChildID: id, Mode: inbox.ModePrompt, Text: "orphan behind compact"}})
	c.compactMu.Lock()
	n := len(c.compactOrphans[id])
	c.compactMu.Unlock()
	a.Eq(1, n)
	c.schedGate.open = true
	// With the hold check removed, flushPeers must attempt to inspect the nil
	// queue; use an installed peer row in other tests to exercise actual flush.
	c.flushPeers(nil, id)
	a.NoError(c.Send(id, json.RawMessage(`{"type":"prompt","message":"held durable"}`)))
	a.EqDeep([]string{"held durable"}, pendingTexts(t, q, id))
	c.deliverOrphans(id, c.releaseCompaction(id))
	waitForChildFrame(t, c, id, "prompt")
}

func compactionFixture(t *testing.T) (*forkFixture, string, compactops.Op) {
	t.Helper()
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.compactions = compactopsdb.New(f.pool)
	op, err := c.compactions.Admit(t.Context(), compactops.Op{ChildID: id, OwnerUserID: f.owner, DaemonID: c.daemonID, ChildKind: protocol.KindClaude, Handover: "test", HandoverSource: "text"})
	a.NoError(err)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child_compaction WHERE id=$1`, op.ID)
	})
	return f, id, op
}

func TestCompactionRecoverySeedsHoldBeforeReplay(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	a.NoError(c.seedCompactionHolds(t.Context()))
	got, held := c.compactionHeld(id)
	a.True(held)
	a.Eq(op.ID, got)
	_, err := c.deliverInbox(t.Context(), inbox.Batch{ChildID: id})
	a.True(errors.Is(err, errInboxCompactionHeld))
	_, err = c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{})
	a.NoError(err)
	c.releaseCompaction(id)
	a.NoError(c.seedCompactionHolds(t.Context()))
	_, held = c.compactionHeld(id)
	a.False(held, "failed operations are open but not holds")
}

type recoveryCompactionProbe struct {
	compactops.Store
	open func(context.Context, string) (compactops.Op, bool, error)
}

func (*recoveryCompactionProbe) ForDaemon(context.Context, string) ([]compactops.Op, error) {
	return nil, nil
}

func (s *recoveryCompactionProbe) Open(ctx context.Context, id string) (compactops.Op, bool, error) {
	return s.open(ctx, id)
}

func TestCompactionRecoveryStoppedLookupUsesBootContext(t *testing.T) {
	a := assert.NewAborting(t)
	c := newTestController(t)
	const id = "c_stopped_compaction"
	c.children = &seedChildStore{recs: []childstore.ChildRecord{{
		ChildID: id, Kind: protocol.KindFundi, Status: string(protocol.StatusExited),
	}}}
	ctx, cancel := context.WithCancel(c.baseCtx)
	defer cancel()
	calls := 0
	c.compactions = &recoveryCompactionProbe{open: func(queryCtx context.Context, childID string) (compactops.Op, bool, error) {
		calls++
		a.Eq(id, childID)
		deadline, bounded := queryCtx.Deadline()
		a.True(bounded && time.Until(deadline) <= 5*time.Second, "stopped-row lookup is bounded")
		cancel()
		a.Eq(context.Canceled, queryCtx.Err(), "lookup observes cancellation of the boot walk")
		return compactops.Op{}, false, queryCtx.Err()
	}}
	c.loadChildren(ctx)
	a.Eq(1, calls)
}

func liveCompaction(t *testing.T, c *Controller, id string) compactops.Op {
	t.Helper()
	ch, live := c.cm.Get(id)
	a := assert.NewAborting(t)
	a.True(live)
	snap, _ := c.st.Get(id)
	op, err := c.compactions.Admit(t.Context(), compactops.Op{ChildID: id, OwnerUserID: snap.OwnerUserID, DaemonID: c.daemonID, ChildKind: protocol.KindFundi, Handover: "test", HandoverSource: "text"})
	a.NoError(err)
	// Install the live association without scheduling the first attempt.
	// Kill and exit will kick the driver through the normal paths.
	c.holdCompaction(id, op.ID)
	c.compactMu.Lock()
	c.compactRuns[id].runner = ch
	c.compactMu.Unlock()
	return op
}

func TestCompactionKillWins(t *testing.T) {
	a := assert.NewAborting(t)
	f := newForkFixture(t)
	c := f.ctrl
	c.compactions = compactopsdb.New(f.pool)
	id := spawnFundiChild(t, c)
	ch, _ := c.cm.Get(id)
	op := liveCompaction(t, c, id)
	var writes atomic.Int32
	c.sendFrameFn = func(string, json.RawMessage) error { writes.Add(1); return nil }
	_, end, err := (compactService{c: c, childID: id}).Compact(t.Context(), "second handover", "", "")
	a.EqualError(err, compactBusy().Error())
	a.False(end)
	res, err := c.Kill(t.Context(), id, 0, 0)
	a.NoError(err)
	a.False(res.Abandoned)
	assertRunnerStopped(t, ch.Done())
	c.driveCompaction(id, op.ID)
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
	_, held := c.compactionHeld(id)
	a.False(held)
	a.Eq(int32(0), writes.Load())
}

type compactionOpenFault struct {
	compactops.Store
	unavailable atomic.Bool
	started     chan struct{}
	once        sync.Once
}

func (s *compactionOpenFault) Open(ctx context.Context, id string) (compactops.Op, bool, error) {
	if s.unavailable.Load() {
		s.once.Do(func() { close(s.started) })
		<-ctx.Done()
		return compactops.Op{}, false, ctx.Err()
	}
	return s.Store.Open(ctx, id)
}

func assertRunnerStopped(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("runner remained live")
	}
}

func TestCompactionKillStopsBeforeStorageTimeout(t *testing.T) {
	for _, state := range []string{"no_op", "admitted", "done"} {
		t.Run(state, func(t *testing.T) {
			a := assert.NewAborting(t)
			f := newForkFixture(t)
			c := f.ctrl
			db := compactopsdb.New(f.pool)
			fault := &compactionOpenFault{Store: db, started: make(chan struct{})}
			c.compactions = fault
			id := spawnFundiChild(t, c)
			ch, _ := c.cm.Get(id)
			var op compactops.Op
			if state != "no_op" {
				op = liveCompaction(t, c, id)
			}
			fault.unavailable.Store(true)
			killed := make(chan error, 1)
			go func() { _, err := c.Kill(t.Context(), id, 0, 0); killed <- err }()
			assertRunnerStopped(t, ch.Done())
			select {
			case <-fault.started:
			case <-time.After(3 * time.Second):
				t.Fatal("Kill never checked cancellation")
			}
			a.StrContains(connectapi.ConnectErr(<-killed).Error(), "child stopped; compaction cancellation was not confirmed")
			_, held := c.compactionHeld(id)
			a.Eq(state != "no_op", held)
			if !held {
				return
			}
			got, err := db.Get(t.Context(), op.ID)
			a.NoError(err)
			a.Eq(compactops.PhaseAdmitted, got.Phase)
			fault.unavailable.Store(false)
			if state == "done" {
				// A commit can win before cancellation has a durable answer.
				boundary := "committed-but-unwitnessed"
				_, err := db.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDone, compactops.Fields{BoundaryNodeID: &boundary})
				a.NoError(err)
			}
			c.openScheduleGate(t.Context())
			deadline := time.Now().Add(4 * time.Second)
			for time.Now().Before(deadline) {
				if _, held = c.compactionHeld(id); !held {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			a.False(held, "reconcile the stopped operation without dispatch or reattach")
			got, err = db.Get(t.Context(), op.ID)
			a.NoError(err)
			want := compactops.PhaseCancelled
			if state == "done" {
				want = compactops.PhaseDone
			}
			a.Eq(want, got.Phase)
			_, live := c.cm.Get(id)
			a.False(live)
		})
	}
}

func TestCompactionKillStopsUnderLifecycleContention(t *testing.T) {
	c := newTestController(t)
	a := assert.NewAborting(t)
	id := spawnFundiChild(t, c)
	ch, _ := c.cm.Get(id)
	a.True(c.spawnClaims.tryClaim(id))
	released := false
	defer func() {
		if !released {
			c.spawnClaims.release(id)
		}
	}()
	done := make(chan error, 1)
	go func() { _, err := c.Kill(t.Context(), id, 0, 0); done <- err }()
	assertRunnerStopped(t, ch.Done())
	a.True(c.spawnClaims.relaunching(id), "Kill did not steal the active claim")
	c.spawnClaims.release(id)
	released = true
	select {
	case err := <-done:
		a.NoError(err)
	case <-time.After(3 * time.Second):
		t.Fatal("Kill did not complete after claim release")
	}
}

// The driver owns the claim but hasn't installed its replacement runner.
// A waiting Kill must leave a stop mark for the driver's pre-dispatch check,
// even if Kill's wait times out before the driver releases the claim.
func TestCompactionKillFundiBeforeReplacementIsTracked(t *testing.T) {
	a := assert.NewAborting(t)
	c := newTestController(t)
	const id = "c_fundi_relaunch"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindFundi, Status: protocol.StatusExited})
	c.holdCompaction(id, "operation")
	a.True(c.spawnClaims.tryClaimStopped(id))
	defer c.spawnClaims.release(id)
	base, cancel := context.WithCancel(t.Context())
	cancel() // deterministically take the bounded wait's timeout branch
	c.baseCtx = base
	_, err := c.Kill(t.Context(), id, 0, 0)
	a.True(err != nil)
	a.StrContains(err.Error(), "lifecycle reconciliation timed out")
	a.False(c.spawnClaims.tryClaimStopped(id), "Kill did not steal the driver claim")
	killed, lost := c.compactionStop(c.compactRuns[id])
	a.True(killed, "the driver must see Kill before it dispatches to a replacement")
	a.False(lost)
}

func TestCompactionLeaseLossStopsUnderLifecycleContention(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(map[bool]string{false: "unheld", true: "held"}[held], func(t *testing.T) {
			a := assert.NewAborting(t)
			f := newForkFixture(t)
			c := f.ctrl
			c.daemonID = "test-old-holder"
			c.leases = store.NewLeases(f.pool)
			c.compactions = compactopsdb.New(f.pool)
			id := spawnFundiChild(t, c)
			ch, _ := c.cm.Get(id)
			c.heldLeasesMu.Lock()
			old := c.heldLeases[id]
			c.heldLeasesMu.Unlock()
			a.True(old.Held())
			var op compactops.Op
			if held {
				op = liveCompaction(t, c, id)
			}
			a.True(c.spawnClaims.tryClaim(id))
			defer c.spawnClaims.release(id)
			_, err := f.pool.Exec(t.Context(), `UPDATE conversations.conversation_lease SET expires_at=now()-interval '1 second' WHERE conversation_id=$1::uuid`, old.ConversationID)
			a.NoError(err)
			peer, won, err := c.leases.Acquire(t.Context(), old.ConversationID, "test-new-holder", time.Minute)
			a.NoError(err)
			a.True(won)
			_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id=$2 WHERE child_id=$1`, id, peer.Holder)
			a.NoError(err)
			c.renewLeasesOnce(t.Context())
			assertRunnerStopped(t, ch.Done())
			a.True(waitForChildRemoval(c.cm, id, 3*time.Second))
			a.True(c.spawnClaims.relaunching(id))
			a.False(c.holdsLease(id))
			won, err = c.leases.Renew(t.Context(), peer, time.Minute)
			a.NoError(err)
			a.True(won, "the old runner cannot release the successor's lease")
			var currentOwner string
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT daemon_id FROM conversations.child WHERE child_id=$1`, id).Scan(&currentOwner))
			a.Eq(peer.Holder, currentOwner, "exit cannot overwrite the adopted row")
			if held {
				got, err := c.compactions.Get(t.Context(), op.ID)
				a.NoError(err)
				a.Eq(compactops.PhaseAdmitted, got.Phase, "lease loss is not an operator cancel")
			}
		})
	}
}

func TestCompactionLeaseLossResumePersistsExitAfterReacquire(t *testing.T) {
	a := assert.NewAborting(t)
	f := newForkFixture(t)
	c := f.ctrl
	c.daemonID = "test-old-holder"
	c.leases = store.NewLeases(f.pool)
	id := spawnFundiChild(t, c)
	c.heldLeasesMu.Lock()
	old := c.heldLeases[id]
	c.heldLeasesMu.Unlock()
	a.True(old.Held())
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.conversation_lease SET expires_at=now()-interval '1 second' WHERE conversation_id=$1::uuid`, old.ConversationID)
	a.NoError(err)
	peer, won, err := c.leases.Acquire(t.Context(), old.ConversationID, "test-new-holder", time.Minute)
	a.NoError(err)
	a.True(won)
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id=$2 WHERE child_id=$1`, id, peer.Holder)
	a.NoError(err)
	c.renewLeasesOnce(t.Context())
	a.True(waitForChildRemoval(c.cm, id, 3*time.Second))
	snap, _ := c.st.Get(id)
	a.Eq(leaseLostReason, snap.LastRetryError)

	readRow := func() (string, string) {
		t.Helper()
		var owner, status string
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT daemon_id, status FROM conversations.child WHERE child_id=$1`, id).Scan(&owner, &status))
		return owner, status
	}
	// A refused engine startup can still reach activation. It must not
	// erase the loss marker or overwrite the peer's row.
	_, _ = c.Resume(t.Context(), id, "")
	a.True(waitForChildRemoval(c.cm, id, 3*time.Second))
	a.False(c.holdsLease(id))
	snap, _ = c.st.Get(id)
	a.Eq(leaseLostReason, snap.LastRetryError)
	owner, status := readRow()
	a.Eq(peer.Holder, owner)
	a.Eq(string(protocol.StatusIdle), status)

	a.NoError(c.leases.Release(t.Context(), peer))
	_, err = c.Resume(t.Context(), id, "")
	a.NoError(err)
	a.True(c.holdsLease(id))
	snap, _ = c.st.Get(id)
	a.Eq("", snap.LastRetryError, "successful reacquisition clears the loss marker")
	owner, status = readRow()
	a.Eq(c.daemonID, owner)
	a.Eq(string(protocol.StatusIdle), status)
	_, err = c.Kill(t.Context(), id, 0, 0)
	a.NoError(err)
	a.True(waitForChildRemoval(c.cm, id, 3*time.Second))
	owner, status = readRow()
	a.Eq(c.daemonID, owner)
	a.Eq(string(protocol.StatusExited), status, "replacement exit must be durable")
}

func TestCompactionResumeOfFailedCancels(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	_, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{})
	a.NoError(err)
	a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Status = protocol.StatusExited }))
	_, _ = c.Resume(t.Context(), id, "")
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
}

func TestCompactionPreStopFailureCancelsAndReleases(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.holdCompaction(id, op.ID)
	c.schedGate.open = true
	c.compactRuns[id].deadline = time.Now().Add(-time.Second)
	c.driveCompaction(id, op.ID)
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
	a.NotEq("", got.Error)
	_, held := c.compactionHeld(id)
	a.False(held)
}

func TestCompactionPublishesCompactingWhileHeld(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.holdCompaction(id, op.ID)
	c.handleStatusChange(id, protocol.StatusStreaming, protocol.StatusIdle)
	snap, _ := c.st.Get(id)
	a.Eq(protocol.StatusStreaming, snap.Status)
	a.Eq(protocol.StatusCompacting, c.publishedChildStatus(id, snap.Status))
	check := func(want string) {
		t.Helper()
		var state string
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT payload->'agentStatus'->>'state' FROM conversations.event_log WHERE child_id=$1 AND type='agent_status' ORDER BY ordinal DESC LIMIT 1`, id).Scan(&state))
		a.Eq(want, state)
	}
	check(string(protocol.StatusCompacting))
	c.releaseCompaction(id)
	check(string(protocol.StatusStreaming))
}

func TestDisplayStateCompactionFailedBeatsExited(t *testing.T) {
	a := assert.NewAborting(t)
	f := displayFacts{Status: protocol.StatusExited, CompactionError: "test failure"}
	state, on := computeDisplayState(f)
	a.Eq(protocol.DisplayFailed, state)
	a.Eq("compaction failed: test failure", displayMessage(f, state, on))
}

func TestCompactionCloseTombstoneCancels(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	// The normal, bulk, cascade, and abortSpawn tombstones all converge on
	// Delete. This also exercises a direct storage caller.
	a.NoError(f.store.Delete(t.Context(), id))
	got, err := f.ctrl.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
	closed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.True(closed)
}

func TestCompactionAdmissionExecutorFile(t *testing.T) {
	a := assert.NewAborting(t)
	c := &Controller{}
	root := t.TempDir()
	dir := filepath.Join(root, "workspace")
	a.NoError(os.Mkdir(dir, 0700))
	outside := filepath.Join(root, "outside")
	a.NoError(os.Mkdir(outside, 0700))
	const body = "remote hand-over\n"
	for file, content := range map[string]string{
		"good": body, "max": strings.Repeat("é", maxHandover/2),
		"big": strings.Repeat("a", maxHandover+1), "invalid": "\xff", "blank": " \n",
		"secret": scrubSecret,
	} {
		a.NoError(os.WriteFile(filepath.Join(dir, file), []byte(content), 0600))
	}
	a.NoError(os.WriteFile(filepath.Join(outside, "good"), []byte(body), 0600))
	a.NoError(os.Symlink(outside, filepath.Join(dir, "ancestor")))
	a.NoError(os.Symlink(filepath.Join(dir, "good"), filepath.Join(dir, "leaf")))
	a.NoError(unix.Mkfifo(filepath.Join(dir, "fifo"), 0600))
	// A real executor.Server connected over the reverse HTTP/2 pool transport.
	var readTreeCalls atomic.Int32
	wireCloseResumeExecutor(t, c, root, "executor", "executor-owner", func(r *http.Request) {
		if r.URL.Path == executorpbconnect.ExecutorServiceReadTreeProcedure {
			readTreeCalls.Add(1)
		}
	})
	c.execPoolConn.SetScrubber(func(owner string) *scrub.Scrubber {
		a.Eq("executor-owner", owner)
		return scrub.New([]scrub.Value{{Name: "fixture", Field: "token", Value: []byte(scrubSecret)}})
	})
	const childSecret = "fixture-child-owner-only-value"
	c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{onlyOwner: "child-owner", values: []secrets.ScrubValue{{Name: "fixture", Field: "value", Value: []byte(childSecret)}}}}
	a.NoError(os.WriteFile(filepath.Join(dir, "child-secret"), []byte(childSecret), 0600))

	for _, tc := range []struct {
		name, file, want, executor string
		denyRead                   bool
	}{
		{name: "relative", file: "./good", want: body},
		{name: "absolute", file: filepath.Join(dir, "good"), want: body},
		{name: "symlinked_ancestor", file: "ancestor/good", want: body},
		{name: "exact_byte_limit", file: "max", want: strings.Repeat("é", maxHandover/2)},
		{name: "capability", file: "good", denyRead: true, want: "file read capability"},
		{name: "relative_escape", file: "../outside/good", want: "outside the workspace"},
		{name: "absolute_escape", file: filepath.Join(outside, "good"), want: "outside the workspace"},
		{name: "directory", file: ".", want: "must be regular, not a directory"},
		{name: "final_symlink", file: "leaf", want: "cannot read executor hand-over file"},
		{name: "fifo", file: "fifo", want: "cannot read executor hand-over file"},
		{name: "missing", file: "missing", want: "cannot read executor hand-over file"},
		{name: "size", file: "big", want: "exceeds 32 KiB"},
		{name: "invalid_utf8", file: "invalid", want: "nonempty UTF-8"},
		{name: "blank", file: "blank", want: "nonempty UTF-8"},
		{name: "executor_secret", file: "secret", want: "contains a secret value"},
		{name: "child_secret", file: "child-secret", want: "contains the value of secret"},
		{name: "secret_ref", file: childSecret, want: "contains the value of secret"},
		{name: "disconnected", file: "good", executor: "missing-executor", want: "bound executor unavailable"},
		{name: "unbound", file: "good", executor: "-", want: "no bound executor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			id := tc.executor
			switch id {
			case "":
				id = "executor"
			case "-":
				id = ""
			}
			snap := childstore.Snapshot{Kind: protocol.KindFundi, Cwd: dir, OwnerUserID: "child-owner", Labels: map[string]string{"rafiki/executor": id}}
			s := compactService{c: c, fileRead: fixedCapability(!tc.denyRead)}
			before := readTreeCalls.Load()
			text, source, ref, err := s.resolve(t.Context(), snap, "", tc.file, "")
			switch tc.name {
			case "secret_ref":
				a.Eq(before, readTreeCalls.Load())
			case "missing":
				// A missing nonsecret file still reaches ReadTree; prove the
				// observer would see a request for the missing secret path too.
				a.Eq(before+1, readTreeCalls.Load())
			}
			switch tc.name {
			case "relative", "absolute", "symlinked_ancestor", "exact_byte_limit":
				a.NoError(err)
				a.Eq(tc.want, text)
				a.Eq("file", source)
				wantRef := tc.file
				if !filepath.IsAbs(wantRef) {
					wantRef = filepath.Join(dir, wantRef)
				}
				a.Eq(wantRef, ref)
			default:
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("want %q, got %v", tc.want, err)
				}
				a.Eq("", text)
				a.Eq("", ref)
				if strings.Contains(err.Error(), scrubSecret) || strings.Contains(err.Error(), childSecret) {
					t.Fatal("refusal leaked secret bytes")
				}
			}
		})
	}
}

func TestCompactionUnsentDarajaTombstoneCancelsExactReservation(t *testing.T) {
	a := assert.NewAborting(t)
	f := newForkFixture(t)
	c := f.ctrl
	c.compactions = compactopsdb.New(f.pool)
	id := uniqueForkName("compact-intent")
	rec := childstore.ChildRecord{ChildID: id, OwnerUserID: f.owner, Kind: protocol.KindClaude, Status: string(protocol.StatusSpawning), SpawnedAt: time.Now(), DaemonID: uniqueForkName("daemon"), Labels: map[string]string{childstore.DarajaLaunchLabel: "original", "rafiki/daraja-initial-intent": "true"}}
	a.NoError(f.store.CommitDarajaIntent(t.Context(), rec, "", true))
	op, err := c.compactions.Admit(t.Context(), compactops.Op{ChildID: id, OwnerUserID: f.owner, DaemonID: rec.DaemonID, ChildKind: rec.Kind, Handover: "test", HandoverSource: "text"})
	a.NoError(err)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child_compaction WHERE id=$1`, op.ID)
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id=$1`, id)
	})
	wrong := rec
	wrong.DaemonID = "foreign"
	a.NoError(f.store.CancelUnsentDarajaIntent(t.Context(), wrong))
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseAdmitted, got.Phase)
	a.NoError(f.store.CancelUnsentDarajaIntent(t.Context(), rec))
	got, err = c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
	closed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.True(closed)
}

func TestCompactionCloseOwnership(t *testing.T) {
	for _, owner := range []string{"unclaimed", "foreign"} {
		t.Run(owner, func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id, op := compactionFixture(t)
			c := f.ctrl
			var daemonID any
			if owner == "foreign" {
				daemonID = "another-daemon"
			}
			_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id=$2 WHERE child_id=$1`, id, daemonID)
			a.NoError(err)
			// Exercise the common production tombstone, after the in-memory
			// gate, as if the row's owner changed before DeleteOwned took its lock.
			err = c.tombstoneChild(id)
			want := compactops.PhaseCancelled
			if owner == "foreign" {
				a.EqualError(err, "close "+id+": childstoredb: close fenced by child ownership")
				want = compactops.PhaseAdmitted
			} else {
				a.NoError(err)
			}
			got, err := c.compactions.Get(t.Context(), op.ID)
			a.NoError(err)
			a.Eq(want, got.Phase)
			closed, err := f.store.IsClosed(t.Context(), id)
			a.NoError(err)
			a.Eq(owner == "unclaimed", closed)
		})
	}
}

type displayCompactionReads struct {
	compactops.Store
	calls, singles int
	timeout        bool
	deadline       time.Duration
}

func (s *displayCompactionReads) FailedErrors(ctx context.Context, ids []string) (map[string]string, error) {
	s.calls++
	if d, ok := ctx.Deadline(); ok {
		s.deadline = time.Until(d)
	}
	if s.timeout {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Store.FailedErrors(ctx, ids)
}

func (s *displayCompactionReads) Open(ctx context.Context, id string) (compactops.Op, bool, error) {
	s.singles++
	return s.Store.Open(ctx, id)
}

func TestDisplayStateCompactionBatch(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	reason := "fixture failure"
	_, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{Error: &reason})
	a.NoError(err)
	a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Status = protocol.StatusExited }))
	for i := range 40 {
		c.st.Insert(&childstore.Session{ChildID: fmt.Sprintf("c_batch_%d", i), Status: protocol.StatusExited})
	}
	store := &displayCompactionReads{Store: c.compactions}
	c.compactions = store
	kept := c.st.List()
	for _, timeout := range []bool{false, true} {
		store.timeout = timeout
		start := time.Now()
		sums := c.summariesFor(kept)
		a.True(time.Since(start) < displayStateScheduleTimeout+time.Second, "one shared read deadline for the listing")
		a.True(store.deadline > 0 && store.deadline <= displayStateScheduleTimeout)
		a.Eq(0, store.singles)
		a.Eq(len(kept), len(sums))
		for _, sum := range sums {
			if !timeout && sum.ChildID == id {
				a.Eq(protocol.DisplayFailed, sum.DisplayState)
			} else {
				a.Eq(protocol.DisplayExited, sum.DisplayState)
			}
		}
	}
	a.Eq(2, store.calls, "one query per list, including timeout")
}

func TestClaudeCompactServiceCarriesReadCapabilities(t *testing.T) {
	a := assert.NewAborting(t)
	dir := t.TempDir()
	a.NoError(os.WriteFile(filepath.Join(dir, "handover"), []byte("state\n"), 0o600))
	snap := childstore.Snapshot{Kind: protocol.KindClaude, Cwd: dir, OwnerUserID: "owner"}

	c := &Controller{recall: &recallRuntime{}}
	s := claudeCompactService(c, "child")
	a.Eq("child", s.childID)
	a.True(s.canMemoryRead())
	a.True(s.canReadFiles())
	text, source, _, err := s.resolve(t.Context(), snap, "", "handover", "")
	a.NoError(err)
	a.Eq("state\n", text)
	a.Eq("file", source)
	// The memory arm reads the hand-over as the child's OWNER, through the
	// recall store, and is not refused for want of the capability.
	st := &fakeRecallStore{memory: recall.Memory{Path: "projects.x.handover", Body: "from memory\n"}}
	c.recall = &recallRuntime{st: st}
	text, source, _, err = s.resolve(t.Context(), snap, "", "", "projects.x.handover")
	a.NoError(err)
	a.Eq("from memory\n", text)
	a.Eq("memory", source)
	a.Eq("owner", st.getOwner)
	a.Eq("projects.x.handover", st.getPath)

	// Without recall wired the memory capability is genuinely absent.
	a.False(claudeCompactService(&Controller{}, "child").canMemoryRead())
}
