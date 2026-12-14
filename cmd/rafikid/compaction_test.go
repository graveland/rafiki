// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
)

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
			_, _, _, err := (compactService{c: c, fileRead: tc.canRead}).resolve(t.Context(), snap, tc.text, tc.file, tc.memory)
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
	text, source, ref, err := (compactService{c: c, fileRead: true}).resolve(t.Context(), snap, "", "good", "")
	a.NoError(err)
	a.Eq("valid\n", text)
	a.Eq("file", source)
	a.Eq(filepath.Join(dir, "good"), ref)
}

func TestCompactionAdmissionLifecycleAndBudget(t *testing.T) {
	c := newTestController(t)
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
	refuse("not available for claude")
	c.claudeDeliveries.beginAbort(id)
	refuse("abort is in progress")
	c.claudeDeliveries.cancelAbort(id)
	a.True(c.spawnClaims.tryClaimStopped(id))
	refuse("lifecycle operation")
	c.spawnClaims.release(id)
	a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Kind = protocol.KindFundi }))
	c.compactions = compactopsdb.New(nil) // halted admission must never reach storage
	c.breaches.mark(id)
	refuse("budget-halted")
	c.breaches.clear(id)
	for _, kind := range []string{protocol.KindScript, protocol.KindFundi} {
		a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Kind = kind; s.Native = kind == protocol.KindFundi }))
		refuse("live registered agent")
	}
	s.childID = "missing"
	refuse("live registered agent")
	c.compactions = nil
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

func TestCompactionKillWins(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.holdCompaction(id, op.ID)
	c.schedGate.open = true
	writes := 0
	c.sendFrameFn = func(string, json.RawMessage) error { writes++; return nil }
	// The durable child exists but has no attached process; Kill still has to
	// win over a pending recovery's compact frame.
	_, _ = c.Kill(t.Context(), id, 0, 0)
	c.driveCompaction(id, op.ID)
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseCancelled, got.Phase)
	_, held := c.compactionHeld(id)
	a.False(held)
	a.Eq(0, writes)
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

func TestCompactionFailureMovesToFailedAndReleases(t *testing.T) {
	a := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	c.holdCompaction(id, op.ID)
	c.schedGate.open = true
	c.compactRuns[id].deadline = time.Now().Add(-time.Second)
	c.driveCompaction(id, op.ID)
	got, err := c.compactions.Get(t.Context(), op.ID)
	a.NoError(err)
	a.Eq(compactops.PhaseFailed, got.Phase)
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

func TestCompactionAdmissionExecutorFileFailsClosed(t *testing.T) {
	a := assert.NewAborting(t)
	s := compactService{c: &Controller{}, fileRead: true}
	dir := t.TempDir()
	a.NoError(os.WriteFile(filepath.Join(dir, "exists"), []byte("must not read daemon-local file"), 0600))
	for _, snap := range []childstore.Snapshot{
		{Kind: protocol.KindFundi, Cwd: dir},
		{Kind: protocol.KindFundi, Cwd: dir, Labels: map[string]string{"rafiki/executor": "executor"}},
		{Kind: protocol.KindClaude, Cwd: dir, Labels: map[string]string{"rafiki/executor": "executor"}},
	} {
		text, _, _, err := s.resolve(t.Context(), snap, "", "exists", "")
		a.EqualError(err, "compact: confined executor file reads are unavailable")
		a.Eq("", text)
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
