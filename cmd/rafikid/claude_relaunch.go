// SPDX-License-Identifier: Apache-2.0

package main

// Restarting a claude child with a changed tool selection: the one relaunch
// path `/model` and a tool-selection edit share, the record of what each
// launch resolved from, and the idle check that starts a relaunch once the
// child is between turns.

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const (
	// claudeRelaunchTimeout bounds one background relaunch: a listing, the
	// stop and the resume share it.
	claudeRelaunchTimeout = 5 * time.Minute
	// claudeRelaunchFailedCode is the Error event code a relaunch that could
	// not restart the child publishes.
	claudeRelaunchFailedCode = "claude_relaunch_failed"
)

// claudeRelaunchOverrideKey carries the one resume a relaunch starts: the
// session the live process is on and, when a model changed, the model to run
// it on. It is scoped to that claimed resume, not an admission gate for an
// ordinary Resume.
type claudeRelaunchOverrideKey struct{}

// claudeRelaunchOverride is what a relaunch applies to its resume instead of
// the stored row.
type claudeRelaunchOverride struct {
	// model is the model to resume on; "" keeps the stored one.
	model string
	// session is the session id to resume. "" launches the child without
	// --resume, for a child that has taken no turn; a session is never
	// invented.
	session string
}

// claudeLaunchSelection is the tool selection a claude launch resolved from,
// the two lists exactly as the launch saw them. nil is absent (no choice) and
// a non-nil empty list is none, so a row written before this feature launches
// and compares as absent/absent.
type claudeLaunchSelection struct {
	servers []string
	tools   []string
}

// claudeSelectionOf reads the tri-state selection out of a spawn request.
func claudeSelectionOf(req *protocol.SpawnRequest) claudeLaunchSelection {
	return claudeLaunchSelection{
		servers: claudeOptionList(req.ClaudeMCPServers),
		tools:   claudeOptionList(req.ClaudeTools),
	}
}

// claudeSelectionOfSnapshot reads the stored selection off a child snapshot.
func claudeSelectionOfSnapshot(snap childstore.Snapshot) claudeLaunchSelection {
	return claudeLaunchSelection{
		servers: copyClaudeListValue(snap.ClaudeMCPServers),
		tools:   copyClaudeListValue(snap.ClaudeTools),
	}
}

// claudeOptionList keeps an optional list's tri-state: a nil pointer is absent,
// and a present pointer keeps a nil slice and an empty one distinct.
func claudeOptionList(p *[]string) []string {
	if p == nil {
		return nil
	}
	return copyClaudeListValue(*p)
}

// sameClaudeList reports whether a and b are the same tri-state list: both
// absent, or both present with the same entries in the same order.
func sameClaudeList(a, b []string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return slices.Equal(a, b)
}

// equal reports whether two selections name the same choice.
func (s claudeLaunchSelection) equal(t claudeLaunchSelection) bool {
	return sameClaudeList(s.servers, t.servers) && sameClaudeList(s.tools, t.tools)
}

// noteClaudeLaunch records what one successful claude launch ran with: the
// resolved flags an abort restart carries, and the two lists the launch was
// resolved from. Both records move together, so the abort path, the relaunch
// comparison and the overhead signature never disagree about one launch.
func (c *Controller) noteClaudeLaunch(childID string, req *protocol.SpawnRequest) {
	if c == nil || childID == "" {
		return
	}
	c.noteLaunchedClaudeTools(childID, req.ClaudeLaunch)
	c.noteLaunchedClaudeSelection(childID, claudeSelectionOf(req))
}

// noteLaunchedClaudeSelection records the selection childID's current launch
// resolved from, replacing any previous launch's.
func (c *Controller) noteLaunchedClaudeSelection(childID string, sel claudeLaunchSelection) {
	if c == nil || childID == "" {
		return
	}
	c.claudeLaunchMu.Lock()
	defer c.claudeLaunchMu.Unlock()
	if c.launchedClaudeSelections == nil {
		c.launchedClaudeSelections = make(map[string]claudeLaunchSelection)
	}
	c.launchedClaudeSelections[childID] = claudeLaunchSelection{
		servers: copyClaudeListValue(sel.servers),
		tools:   copyClaudeListValue(sel.tools),
	}
}

// launchedClaudeSelection returns the selection childID's current launch
// resolved from. A child with no record launched with no flags, which is the
// absent/absent selection.
func (c *Controller) launchedClaudeSelection(childID string) claudeLaunchSelection {
	if c == nil {
		return claudeLaunchSelection{}
	}
	c.claudeLaunchMu.Lock()
	defer c.claudeLaunchMu.Unlock()
	rec, ok := c.launchedClaudeSelections[childID]
	if !ok {
		return claudeLaunchSelection{}
	}
	return claudeLaunchSelection{
		servers: copyClaudeListValue(rec.servers),
		tools:   copyClaudeListValue(rec.tools),
	}
}

// claudeRelaunchBusyError wraps the lifecycle-busy refusal of a relaunch. The
// background check treats it as "another operation holds this child, try
// again on the next check" rather than a failed relaunch.
type claudeRelaunchBusyError struct{ err error }

func (e *claudeRelaunchBusyError) Error() string { return e.err.Error() }
func (e *claudeRelaunchBusyError) Unwrap() error { return e.err }

// claudeRelaunchResumeError wraps a resume failure so each caller can word it
// its own way: /model names itself, a tool relaunch names the tools.
type claudeRelaunchResumeError struct{ err error }

func (e *claudeRelaunchResumeError) Error() string { return e.err.Error() }
func (e *claudeRelaunchResumeError) Unwrap() error { return e.err }

// relaunchClaude stops a live claude child under one lifecycle claim and
// resumes it with change applied. It is the shared restart path for /model and
// for a tool-selection edit; each caller owns the refusals particular to its
// own command and reaches here only once those have passed.
//
// A stop that cannot be confirmed is returned as the exact-stop refusal /model
// reports, and the replacement is never started. A failed resume returns a
// claudeRelaunchResumeError: the child is then exited and resumable and the
// stored row is unchanged.
func (c *Controller) relaunchClaude(ctx context.Context, childID string, change claudeRelaunchOverride) error {
	if !c.spawnClaims.tryClaim(childID) {
		return &claudeRelaunchBusyError{err: closeLifecycleBusy(childID)}
	}
	defer func() {
		c.spawnClaims.release(childID)
		c.endVaultAsync(childID)
	}()
	if err := c.checkCompactionOpen(ctx, childID, false); err != nil {
		return err
	}
	if err := c.checkRelaunchOpen(ctx, childID); err != nil {
		return err
	}
	if _, blocked := c.budgetHalted(childID); blocked {
		return &connectapi.ControllerError{Code: protocol.ErrBudgetExhausted, Message: "child budget exhausted"}
	}
	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude || snap.Native || !c.ownsChildRow(snap) {
		return &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: "a relaunch needs a current owned Claude child"}
	}
	ch, _ := c.cm.Get(childID)
	b := bindingOf(snap)
	remote := childstore.IsDaraja(snap.Labels) || b.executor != ""
	if !remote && c.claudeExecutorRouted() {
		return errors.New("original local Claude execution mode is no longer available")
	}
	stopErr := c.stopClaudeExactClaimed(ctx, snap, ch)
	if errors.Is(stopErr, errClaudeStopNotAttempted) {
		return stopErr
	}
	if err := c.finishClaimedKill(ctx, childID, ch, protocol.KillResponseData{}, stopErr); err != nil {
		return err
	}
	if _, blocked := c.budgetHalted(childID); blocked {
		return &connectapi.ControllerError{Code: protocol.ErrBudgetExhausted, Message: "child budget exhausted"}
	}
	if remote {
		if !c.claudeExecutorRouted() {
			return exactStopUnknown(childID, b, errors.New("executor routing is unavailable"))
		}
		ctx = context.WithValue(ctx, exactClaudePredecessorKey{}, b)
	}
	ctx = context.WithValue(ctx, claudeRelaunchOverrideKey{}, change)
	if _, err := c.resumeClaimed(ctx, childID, "", false); err != nil {
		return &claudeRelaunchResumeError{err: err}
	}
	// A message accepted while the child was stopping stayed in the durable
	// inbox, because no live process could take it. Deliver it from that same
	// queue now the replacement runs, so it goes out once.
	c.drainInbox(c.inbox, childID)
	c.registerSchedules(ctx, childID, false)
	return nil
}

// claudeRelaunchState holds the one check goroutine per child that starts a
// relaunch. A check arriving while one runs marks it to look again when it
// finishes, so an edit that lands during a relaunch is never lost.
type claudeRelaunchState struct {
	mu       sync.Mutex
	children map[string]*claudeRelaunchChild
	// wg lets a test wait for the goroutines. Production never waits on it.
	wg sync.WaitGroup
}

type claudeRelaunchChild struct {
	running bool
	again   bool
}

// checkClaudeRelaunch hands one child's stored-selection comparison to its
// goroutine and returns at once. Its caller must hold no publishLocks,
// settingsMu or lifecycle claim: the goroutine takes the claim and publishes
// while it works.
func (c *Controller) checkClaudeRelaunch(childID string) {
	if c == nil || c.st == nil || childID == "" {
		return
	}
	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude || snap.Native || snap.Status == protocol.StatusExited {
		return
	}
	s := &c.claudeRelaunch
	s.mu.Lock()
	if s.children == nil {
		s.children = make(map[string]*claudeRelaunchChild)
	}
	ch := s.children[childID]
	if ch == nil {
		ch = &claudeRelaunchChild{}
		s.children[childID] = ch
	}
	if ch.running {
		ch.again = true
		s.mu.Unlock()
		return
	}
	ch.running = true
	s.mu.Unlock()
	s.wg.Add(1)
	go c.runClaudeRelaunch(childID)
}

// runClaudeRelaunch runs the comparisons for one child until neither this
// pass nor a check that arrived during it leaves work.
func (c *Controller) runClaudeRelaunch(childID string) {
	defer c.claudeRelaunch.wg.Done()
	for {
		more := c.relaunchClaudeOnce(childID)
		s := &c.claudeRelaunch
		s.mu.Lock()
		ch := s.children[childID]
		if ch == nil {
			s.mu.Unlock()
			return
		}
		if !more && !ch.again {
			ch.running = false
			s.mu.Unlock()
			return
		}
		ch.again = false
		s.mu.Unlock()
	}
}

// relaunchClaudeOnce compares childID's stored tool selection with the one
// its current launch resolved from, and relaunches the child when they differ
// and it can be stopped without losing work. It reports whether another pass
// is owed right away: a successful relaunch whose stored selection changed
// again while it ran.
func (c *Controller) relaunchClaudeOnce(childID string) bool {
	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude || snap.Native || snap.Status == protocol.StatusExited {
		return false
	}
	if claudeSelectionOfSnapshot(snap).equal(c.launchedClaudeSelection(childID)) {
		return false
	}
	ch, live := c.cm.Get(childID)
	if !live || !c.claudeIdleToRelaunch(childID, snap) {
		return false
	}
	// The session the live process is on; "" for a child that has taken no
	// turn, which launches again without --resume.
	sessionID := liveOrRecordedSessionID(ch, snap)
	ctx, cancel := context.WithTimeout(c.controlContext(), claudeRelaunchTimeout)
	defer cancel()
	if err := c.relaunchClaude(ctx, childID, claudeRelaunchOverride{session: sessionID}); err != nil {
		c.reportClaudeRelaunchFailure(childID, err)
		return false
	}
	snap, ok = c.st.Get(childID)
	if !ok {
		return false
	}
	return !claudeSelectionOfSnapshot(snap).equal(c.launchedClaudeSelection(childID))
}

// claudeIdleToRelaunch reports whether childID can be stopped now: it is idle,
// no accepted message is waiting for an answer, no compaction runs and no
// native Task subagent is working. Anything else ends the attempt, and the
// next TurnEnd checks again.
func (c *Controller) claudeIdleToRelaunch(childID string, snap childstore.Snapshot) bool {
	if snap.Status != protocol.StatusIdle {
		return false
	}
	if c.claudeDeliveries.awaitingAnswer(childID) {
		return false
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), 5*time.Second)
	defer cancel()
	if c.checkCompactionOpen(ctx, childID, false) != nil {
		return false
	}
	return !c.nativeSubagentRunning(childID)
}

// nativeSubagentRunning reports whether one of childID's native Task
// subagents has a request in flight. A Task subagent is a thread inside the
// parent's claude process and runs under the parent's session header, so its
// request is counted on the parent's capture flight; stopping that process
// would lose the work it is doing.
func (c *Controller) nativeSubagentRunning(childID string) bool {
	if len(c.nativeChildrenOf(childID)) == 0 {
		return false
	}
	return c.captureFlights.inFlight(childID)
}

// reportClaudeRelaunchFailure publishes the Error event a relaunch that could
// not restart the child owes its subscribers. A busy claim is not a failure:
// it ends the attempt quietly and the next check tries again.
func (c *Controller) reportClaudeRelaunchFailure(childID string, err error) {
	var busy *claudeRelaunchBusyError
	if errors.As(err, &busy) {
		return
	}
	if _, ok := c.st.Get(childID); !ok {
		return
	}
	slog.Warn("claude relaunch failed", "childId", childID, "error", err)
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_Error{Error: &rafikiv1.ErrorEvent{
			Code:    claudeRelaunchFailedCode,
			Message: "could not restart with the new tools: " + claudeRelaunchReason(err),
		}},
	})
}

// claudeRelaunchReason is the reason a relaunch failure reports: an authored
// ControllerError's message, because it already names the refusal, else the
// error text itself.
func claudeRelaunchReason(err error) string {
	var ce *connectapi.ControllerError
	if errors.As(err, &ce) && ce.Message != "" {
		return ce.Message
	}
	return err.Error()
}
