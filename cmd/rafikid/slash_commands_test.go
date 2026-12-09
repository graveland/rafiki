package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// fakeClearMarker records the /clear marks it is asked to make, and can fail on
// demand so the mark-before-arm ordering is testable.
type fakeClearMarker struct {
	mu    sync.Mutex
	calls []string
	err   error
}

func (f *fakeClearMarker) MarkClearPending(_ context.Context, externalRef string) error {
	f.mu.Lock()
	f.calls = append(f.calls, externalRef)
	f.mu.Unlock()
	return f.err
}

func (f *fakeClearMarker) called() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// slashFixture builds a controller whose inbox records what was accepted (so a
// "queued" assertion sees the row even when delivery consumes it) and whose
// clear marker is a recording fake.
func slashFixture(t *testing.T) (*Controller, *acceptRecorder, *fakeClearMarker) {
	t.Helper()
	ctrl := newTestController(t)
	rec := &acceptRecorder{Store: inbox.NewMemory()}
	ctrl.inbox = ctrl.newInboxQueue(rec)
	marker := &fakeClearMarker{}
	ctrl.clearMarker = marker
	return ctrl, rec, marker
}

func spawnFundiChild(t *testing.T, ctrl *Controller) string {
	t.Helper()
	// Keep the real in-process engine and latest-tier resolver, but supply
	// the same synthetic model as daemonFixtureEnv in the integration suite.
	ctrl.SetCatalog(seedTestCatalog(t, map[string]int{"anthropic/claude-sonnet-4.6": 200_000}))
	res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind:      protocol.KindFundi,
		Model:     "anthropic/sonnet-latest",
		Cwd:       t.TempDir(),
		NoSession: true,
	}, users.Identity{})
	ck := assert.NewAborting(t)
	ck.Require().NoError(err, "spawn fundi")
	ch, ok := ctrl.cm.Get(res.ChildID)
	ck.True(ok, "fundi child not registered after spawn")
	ck.Eq(protocol.StatusIdle, ch.Status(), "fundi engine must start before testing slash commands")
	return res.ChildID
}

// A /clear on a claude child marks the conversation, then queues the text like any other prompt.
func TestSlashClearOnClaudeMarksAndQueues(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, rec, marker := slashFixture(t)
	id := spawnTestChild(t, ctrl, nil)

	got, err := ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/clear"})
	ck.Require().NoError(err, "Accept(/clear)")
	ck.NotEq("", got, "a /clear queues a prompt, so its row id must come back")

	ck.EqDeep([]string{id}, marker.called(), "the clear marker must be called once with the child id")
	rows := rec.accepted()
	ck.False(len(rows) != 1 || rows[0].Mode != inbox.ModePrompt || rows[0].Text != "/clear",
		"queued rows = %+v; want one prompt carrying /clear", rows)
}

// A failed capture mark must queue no row.
func TestSlashClearMarkErrorQueuesNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, rec, marker := slashFixture(t)
	marker.err = errors.New("capture store down")
	id := spawnTestChild(t, ctrl, nil)

	_, err := ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/clear"})
	ck.Require().Error(err, "a failed mark must surface")
	ck.Empty(rec.accepted(), "a failed mark must queue nothing; store holds")
}

// A fundi engine clears its own history when the prompt reaches it, so the
// daemon queues /clear untouched: no capture mark, no session-id arm.
func TestSlashClearAndCompactOnFundiQueueUntouched(t *testing.T) {
	for _, text := range []string{"/clear", "/compact", "/compact keep the schema"} {
		t.Run(text, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl, rec, marker := slashFixture(t)
			ctrl.st.Insert(&childstore.Session{ChildID: "c_fundi", Kind: protocol.KindFundi, Status: protocol.StatusIdle})

			_, err := ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: "c_fundi", Mode: inbox.ModePrompt, Text: text})
			ck.Require().NoError(err, "Accept(%s) for a fundi child", text)
			rows := rec.accepted()
			ck.Require().Eq(1, len(rows), "queued rows = %+v; want one prompt", rows)
			ck.Eq(text, rows[0].Text, "the prompt must reach the engine verbatim")
			ck.Empty(marker.called(), "a fundi %s must not mark capture", text)
		})
	}
}

func TestSlashClearOnScriptRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, rec, marker := slashFixture(t)
	ctrl.st.Insert(&childstore.Session{ChildID: "c_script", Kind: protocol.KindScript, Status: protocol.StatusIdle})

	_, err := ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: "c_script", Mode: inbox.ModePrompt, Text: "/clear"})
	var ce *connectapi.ControllerError
	ck.False(!errors.As(err, &ce) || ce.Code != protocol.ErrInvalidArgs,
		"Accept(/clear) for a script child = %v; want a coded invalid_args error", err)
	ck.Empty(rec.accepted(), "a refused /clear must queue nothing")
	ck.Empty(marker.called(), "a refused /clear must not mark")
}

// /exit acts synchronously: it kills the child and returns an empty id, and
// nothing is queued.
func TestSlashExitKillsAndQueuesNothing(t *testing.T) {
	for _, kind := range []string{protocol.KindClaude, protocol.KindFundi} {
		t.Run(kind, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl, rec, _ := slashFixture(t)

			var id string
			if kind == protocol.KindClaude {
				id = spawnTestChild(t, ctrl, nil)
			} else {
				id = spawnFundiChild(t, ctrl)
			}

			ch, live := ctrl.cm.Get(id)
			ck.Require().True(live, "child must be live before /exit")
			ck.Eq(protocol.Status(""), ch.PreShutdownStatus(), "no operator shutdown before /exit")
			select {
			case <-ch.Done():
				t.Fatal("child terminated before /exit")
			default:
			}

			got, err := ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/exit"})
			ck.Require().NoError(err, "Accept(/exit)")
			ck.Eq("", got, "/exit acts synchronously and has no row id to quote back")
			ck.Empty(rec.accepted(), "a /exit must queue nothing; store holds")
			select {
			case <-ch.Done():
			default:
				t.Fatal("/exit returned before stopping the child")
			}
			// Only the controller's BeginShutdown stamps this transition. A
			// passive stdin pipe (including fundi's) cannot set ByShutdown on
			// clean EOF, so exit provenance alone cannot identify this Kill.
			ck.Eq(protocol.StatusIdle, ch.PreShutdownStatus(), "/exit must initiate shutdown of the live child")
			if kind == protocol.KindFundi {
				res := ch.ExitResult()
				ck.False(res.Escalated || res.Abandoned, "expected a graceful engine stop: %+v", res)
				ck.Eq(0, res.ExitCode)
				ck.Empty(res.Signal)
			}
			ck.Eq(protocol.StatusExited, mustSnapshot(t, ctrl, id).Status)
		})
	}
}

// Only a registered command name is interpreted, and only as a prompt: an
// unknown slash text is an ordinary prompt, and a steer never reaches the
// command layer at all.
func TestSlashUnknownAndSteerAreOrdinaryPrompts(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, rec, marker := slashFixture(t)
	id := spawnTestChild(t, ctrl, nil)

	_, err := ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/unknown"})
	ck.Require().NoError(err, "Accept(/unknown)")
	rows := rec.accepted()
	ck.False(len(rows) != 1 || rows[0].Mode != inbox.ModePrompt || rows[0].Text != "/unknown",
		"an unknown slash text must be queued as an ordinary prompt; got %+v", rows)

	_, err = ctrl.connectInbox().Accept(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModeSteer, Text: "/clear"})
	ck.Require().NoError(err, "Accept(steer /clear)")
	rows = rec.accepted()
	ck.False(len(rows) != 2 || rows[1].Mode != inbox.ModeSteer || rows[1].Text != "/clear",
		"a /clear sent as a steer must be queued as steer text; got %+v", rows)
	ck.Empty(marker.called(), "steer text must never be interpreted as a command")
}

// A stale caller snapshot cannot turn a duplicate init into a session change.
func TestClaudeClearDuplicateReportDoesNotKill(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)

	const orig, next = "7bd6b824-5b45-455f-95f7-36f7b34fc7aa", "ec3af0b5-dc54-49e9-8b61-addfeb680cbb"
	id := resumedClaudeChild(t, ctrl, orig)
	ck.False(ctrl.refuseClaudeSessionIDChange(id, orig, next, orig), "the first report must adopt, not refuse")
	ck.False(ctrl.refuseClaudeSessionIDChange(id, orig, next, ""), "the duplicate report, holding a stale id, must not end the child")

	time.Sleep(200 * time.Millisecond)
	snap := mustSnapshot(t, ctrl, id)
	ck.False(snap.Status == protocol.StatusExited, "the stale-held report ended the child")
	ck.Eq(next, snap.SessionID, "the adopted id was overwritten")
}

// The witness names the previous token: once B is adopted, evidence from A
// cannot authorize C. Refusal leaves B available for resume.
func TestClaudeClearWitnessCannotAuthorizeASecondChange(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)

	const orig, adopted, third = "7bd6b824-5b45-455f-95f7-36f7b34fc7aa", "ec3af0b5-dc54-49e9-8b61-addfeb680cbb", "11111111-2222-3333-4444-555555555555"
	id := resumedClaudeChild(t, ctrl, orig)
	ck.False(ctrl.refuseClaudeSessionIDChange(id, orig, adopted, orig), "the first report must adopt")
	ck.True(ctrl.refuseClaudeSessionIDChange(id, adopted, third, orig), "a later, unarmed change must be refused")

	waitForExited(t, ctrl.st, id, 10*time.Second)
	snap := mustSnapshot(t, ctrl, id)
	ck.Eq(adopted, snap.SessionID, "the row must keep the adopted id, not the refused one")
	ck.True(strings.Contains(snap.Labels["rafiki/session-error"], third),
		"the row must say why the child was ended: %q", snap.Labels["rafiki/session-error"])
}

// A slash command sent through the framed Controller.Send path is intercepted
// too, not only through the Connect accepter. Deleting the handleSlashCommand
// call from Controller.Send makes this queue a row and leave the child running.
func TestSendSlashExitViaFramedPathKillsAndQueuesNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl, rec, _ := slashFixture(t)
	id := spawnTestChild(t, ctrl, nil)

	ck.Require().NoError(ctrl.Send(id, json.RawMessage(`{"type":"prompt","message":"/exit"}`)), "Send(/exit)")
	ck.Empty(rec.accepted(), "a /exit via the framed path must queue nothing")
	waitForExited(t, ctrl.st, id, 10*time.Second)
}

// Concurrent duplicate guard calls are idempotent even when both callers
// started with the previous token.
func TestClaudeClearConcurrentReportsAdoptOnceAndDoNotKill(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)

	const orig, next = "7bd6b824-5b45-455f-95f7-36f7b34fc7aa", "ec3af0b5-dc54-49e9-8b61-addfeb680cbb"
	ctrl.st.Insert(&childstore.Session{ChildID: "c_clear", Kind: protocol.KindClaude, Status: protocol.StatusIdle, SessionID: orig})

	for i := 0; i < 200; i++ {
		ck.Require().NoError(ctrl.st.Update("c_clear", func(s *childstore.Session) { s.SessionID = orig }), "reset row")
		ctrl.sessionIDEnded.Delete("c_clear")

		var wg sync.WaitGroup
		var a, b bool
		wg.Add(2)
		go func() { defer wg.Done(); a = ctrl.refuseClaudeSessionIDChange("c_clear", orig, next, orig) }()
		go func() { defer wg.Done(); b = ctrl.refuseClaudeSessionIDChange("c_clear", orig, next, orig) }()
		wg.Wait()

		ck.False(a || b, "iteration %d: a concurrent duplicate report was treated as a change", i)
		snap, ok := ctrl.st.Get("c_clear")
		ck.Require().True(ok, "iteration %d: row vanished", i)
		ck.Eq(next, snap.SessionID, "iteration %d: the witnessed /clear must adopt the new id", i)
		ck.False(snap.Status == protocol.StatusExited, "iteration %d: a concurrent duplicate report killed the child", i)
	}
}

// The store-holds early return also holds without a reset witness: a report the
// store already carries is not a change and must not end the child.
func TestClaudeClearStoreAlreadyHoldsReportedIsNotAChange(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)

	const orig, next = "7bd6b824-5b45-455f-95f7-36f7b34fc7aa", "ec3af0b5-dc54-49e9-8b61-addfeb680cbb"
	ctrl.st.Insert(&childstore.Session{ChildID: "c_holds", Kind: protocol.KindClaude, Status: protocol.StatusIdle, SessionID: next})

	ck.False(ctrl.refuseClaudeSessionIDChange("c_holds", orig, next, ""), "a report the store already holds must not be a change")

	time.Sleep(100 * time.Millisecond)
	snap, ok := ctrl.st.Get("c_holds")
	ck.Require().True(ok, "row vanished")
	ck.Eq(next, snap.SessionID, "the store-held id was overwritten")
	ck.False(snap.Status == protocol.StatusExited, "the store-held report ended the child")
}
