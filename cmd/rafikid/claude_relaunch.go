// SPDX-License-Identifier: Apache-2.0

package main

// Restarting a claude child with a changed tool selection: the one relaunch
// path `/model` and a tool-selection edit share, the record of what each
// launch resolved from, the set of claude tasks still running inside the
// process, and the idle check that starts a relaunch once the child is between
// turns.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/child"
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
	// claudeTaskEndFallback is how long after its last claude task finishes a
	// held relaunch goes ahead when no follow-up turn ends. A background task
	// ending normally wakes the parent into a follow-up turn whose end is the
	// trigger; a stopped task has none, and this is the backstop that keeps
	// the edit from waiting forever.
	claudeTaskEndFallback = 30 * time.Second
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
	// prepare, when set, runs under the lifecycle claim and the inbox hold,
	// before anything is stopped, and again after the listing warm-up (the
	// child stays live for that whole window). It re-reads the conditions that
	// made the caller ask for the relaunch and returns the session id to
	// resume. errClaudeRelaunchNotNeeded ends the attempt silently, with no
	// stop.
	prepare func(snap childstore.Snapshot) (string, error)
}

// claudeRelaunchStopKey marks the stop of a relaunch on its context: the stop
// is the first half of a restart, so it must leave the pending rate-limit
// auto-resume alone.
type claudeRelaunchStopKey struct{}

// errClaudeRelaunchNotNeeded is prepare's answer when the reason for a
// relaunch is gone: the edit was put back, a message or a task makes the child
// busy, or another check already applied it.
var errClaudeRelaunchNotNeeded = errors.New("claude relaunch not needed")

// claudeLaunchSelection is the tool selection a claude launch resolved from,
// the three lists exactly as the launch saw them. nil is absent (no choice)
// and a non-nil empty list is none, so a row written before a feature launches
// and compares as absent/absent. gateway is the row's mcp_servers list, the
// rafiki-provided servers the process reaches through the gateway; nil means
// never edited, so the row's stored chain applies.
type claudeLaunchSelection struct {
	servers []string
	tools   []string
	gateway []string
}

// claudeSelectionOf reads the tri-state selection out of a spawn request.
func claudeSelectionOf(req *protocol.SpawnRequest) claudeLaunchSelection {
	return claudeLaunchSelection{
		servers: claudeOptionList(req.ClaudeMCPServers),
		tools:   claudeOptionList(req.ClaudeTools),
		gateway: copySetList(req.MCPServerSet),
	}
}

// claudeSelectionOfSnapshot reads the stored selection off a child snapshot.
func claudeSelectionOfSnapshot(snap childstore.Snapshot) claudeLaunchSelection {
	return claudeLaunchSelection{
		servers: copyClaudeListValue(snap.ClaudeMCPServers),
		tools:   copyClaudeListValue(snap.ClaudeTools),
		gateway: copySetList(snap.MCPServerSet),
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
	return sameClaudeList(s.servers, t.servers) && sameClaudeList(s.tools, t.tools) &&
		sameClaudeList(s.gateway, t.gateway)
}

// noteClaudeLaunch records what one successful claude launch ran with: the
// resolved flags an abort restart carries, and the three lists the launch was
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
		gateway: copySetList(sel.gateway),
	}
}

// launchedClaudeSelection returns the selection childID's current launch
// resolved from and whether a launch recorded one at all. A live claude child
// on this daemon has a record, written by noteClaudeLaunch when it launched;
// the exit path clears it. A caller that must tell a launch recorded with no
// edited lists from no launch at all (the gateway's scope) reads the flag.
func (c *Controller) launchedClaudeSelection(childID string) (claudeLaunchSelection, bool) {
	if c == nil {
		return claudeLaunchSelection{}, false
	}
	c.claudeLaunchMu.Lock()
	defer c.claudeLaunchMu.Unlock()
	rec, ok := c.launchedClaudeSelections[childID]
	if !ok {
		return claudeLaunchSelection{}, false
	}
	return claudeLaunchSelection{
		servers: copyClaudeListValue(rec.servers),
		tools:   copyClaudeListValue(rec.tools),
		gateway: copySetList(rec.gateway),
	}, true
}

// holdClaudeRelaunch keeps claude messages for childID in the durable inbox
// while a relaunch runs: delivering one to the process about to be stopped
// would consume its row and lose it, and the relaunch's own drain delivers it
// once the replacement is live. The returned function releases the hold.
func (c *Controller) holdClaudeRelaunch(childID string) func() {
	c.claudeRelaunchHoldMu.Lock()
	if c.claudeRelaunchHolds == nil {
		c.claudeRelaunchHolds = make(map[string]int)
	}
	c.claudeRelaunchHolds[childID]++
	c.claudeRelaunchHoldMu.Unlock()
	return func() {
		c.claudeRelaunchHoldMu.Lock()
		if n := c.claudeRelaunchHolds[childID] - 1; n <= 0 {
			delete(c.claudeRelaunchHolds, childID)
		} else {
			c.claudeRelaunchHolds[childID] = n
		}
		c.claudeRelaunchHoldMu.Unlock()
	}
}

// claudeRelaunchHeld reports whether a relaunch holds childID's inbox.
func (c *Controller) claudeRelaunchHeld(childID string) bool {
	c.claudeRelaunchHoldMu.Lock()
	defer c.claudeRelaunchHoldMu.Unlock()
	return c.claudeRelaunchHolds[childID] > 0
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
func (c *Controller) relaunchClaude(ctx context.Context, childID string, change claudeRelaunchOverride) (relaunched bool, err error) {
	if !c.spawnClaims.tryClaim(childID) {
		// Nothing was stopped and nothing held; a rate-limit resume that fired
		// while another operation held the claim is still owed.
		c.maybeRateLimitResume(childID)
		return false, &claudeRelaunchBusyError{err: closeLifecycleBusy(childID)}
	}
	defer func() {
		c.spawnClaims.release(childID)
		c.endVaultAsync(childID)
	}()
	releaseHold := c.holdClaudeRelaunch(childID)
	// From here on the exit notice of a job waits for the replacement, which
	// can read the output only while the job's workspace exists.
	jobSpaces := c.jobWorkspacesOf(childID)
	holding := true
	defer func() {
		if holding {
			releaseHold()
			// No resume happened on this path (put back, refusal, failure): a
			// row the hold deferred must not wait for an unrelated later
			// delivery. Deliver it now when the child is still live; an exited
			// child's rows stay pending for a resume.
			if _, live := c.cm.Get(childID); live {
				go c.deliverClaudeInbox(childID)
			}
			c.maybeRateLimitResume(childID)
		}
	}()
	if err := c.checkCompactionOpen(ctx, childID, false); err != nil {
		return false, err
	}
	if err := c.checkRelaunchOpen(ctx, childID); err != nil {
		return false, err
	}
	if _, blocked := c.budgetHalted(childID); blocked {
		return false, &connectapi.ControllerError{Code: protocol.ErrBudgetExhausted, Message: "child budget exhausted"}
	}
	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude || snap.Native || !c.ownsChildRow(snap) {
		return false, &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: "a relaunch needs a current owned Claude child"}
	}
	if change.prepare != nil {
		// The conditions that made the caller ask are re-read HERE, under the
		// claim and the inbox hold: a message delivered or a turn started
		// since the caller's check would otherwise be lost to the stop.
		session, err := change.prepare(snap)
		if err != nil {
			if errors.Is(err, errClaudeRelaunchNotNeeded) {
				return false, nil
			}
			return false, err
		}
		change.session = session
	}
	// Warm the listing this launch will need before the stop, so a cold
	// listing does not hold the child down between the stop and the resume.
	c.warmClaudeToolListing(ctx, snap, change.model)
	// The child stayed live for the whole warm-up, which a cold listing can
	// hold for up to claudeToolListingTimeout: a follow-up turn may have
	// started, a task begun, or the edit been put back. Re-read the conditions
	// on a fresh snapshot so that window cannot cost a running turn its
	// process; anything no longer true ends the attempt without a stop.
	if change.prepare != nil {
		fresh, ok := c.st.Get(childID)
		if !ok {
			return false, nil
		}
		snap = fresh
		session, err := change.prepare(snap)
		if err != nil {
			if errors.Is(err, errClaudeRelaunchNotNeeded) {
				return false, nil
			}
			return false, err
		}
		change.session = session
	}
	ch, _ := c.cm.Get(childID)
	b := bindingOf(snap)
	remote := childstore.IsDaraja(snap.Labels) || b.executor != ""
	if !remote && c.claudeExecutorRouted() {
		return false, errors.New("original local Claude execution mode is no longer available")
	}
	// The stop is the first half of a restart: a pending rate-limit
	// auto-resume must survive it and fire against the resumed child.
	ctx = context.WithValue(ctx, claudeRelaunchStopKey{}, true)
	// A successful relaunch sends its parent no "exited" settle (the brief:
	// a successful relaunch publishes nothing new). The exit handler consumes
	// this mark; the branches below send the settle themselves when the child
	// really does stay exited.
	c.selfKilled.set(childID, killMark{parent: true, relaunch: true})
	c.keptWorkspaces.keep(childID, jobSpaces)
	// The exit keeps the workspaces of running jobs for the replacement. When
	// there is none, the child stays exited and they end like at any exit.
	defer func() {
		if cur, ok := c.st.Get(childID); !relaunched && (!ok || cur.Status == protocol.StatusExited) {
			c.releaseKeptWorkspaces(childID)
		}
	}()
	stopErr := c.stopClaudeExactClaimed(ctx, snap, ch)
	if errors.Is(stopErr, errClaudeStopNotAttempted) {
		c.selfKilled.take(childID)
		return false, stopErr
	}
	if err := c.finishClaimedKill(ctx, childID, ch, protocol.KillResponseData{}, stopErr); err != nil {
		if cur, ok := c.st.Get(childID); ok && cur.Status == protocol.StatusExited {
			c.notifySubagentSettled(childID, "exited", "", "")
		} else {
			c.selfKilled.take(childID)
		}
		return false, err
	}
	if _, blocked := c.budgetHalted(childID); blocked {
		c.notifySubagentSettled(childID, "exited", "", "")
		return false, &connectapi.ControllerError{Code: protocol.ErrBudgetExhausted, Message: "child budget exhausted"}
	}
	if remote {
		if !c.claudeExecutorRouted() {
			c.notifySubagentSettled(childID, "exited", "", "")
			return false, exactStopUnknown(childID, b, errors.New("executor routing is unavailable"))
		}
		ctx = context.WithValue(ctx, exactClaudePredecessorKey{}, b)
	}
	ctx = context.WithValue(ctx, claudeRelaunchOverrideKey{}, change)
	if _, err := c.resumeClaimed(ctx, childID, "", false); err != nil {
		// The child really is exited and resumable now; tell the parent the
		// exit the successful path suppressed.
		c.notifySubagentSettled(childID, "exited", "", "")
		return false, &claudeRelaunchResumeError{err: err}
	}
	// Rows accepted while the child was stopping stayed in the durable inbox,
	// because no live process could take them. Release the hold first, then
	// deliver every pending row (pushed rows too) now the replacement runs, so
	// each goes out once. A rate-limit resume whose timer fired while the
	// relaunch held the claim is re-armed against the resumed child (a no-op
	// when a timer is still pending).
	releaseHold()
	holding = false
	c.deliverClaudeInbox(childID)
	c.maybeRateLimitResume(childID)
	c.registerSchedules(ctx, childID, false)
	return true, nil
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
	// heldLogged records that this pending edit's wait on open claude tasks
	// has been logged, so a TurnEnd-per-turn check logs it once. Cleared when
	// the stored selection changes or the relaunch applies.
	heldLogged bool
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

// clearClaudeRelaunchHeldLog resets the once-per-pending-edit held log, when
// the stored selection changed or the relaunch applied.
func (c *Controller) clearClaudeRelaunchHeldLog(childID string) {
	s := &c.claudeRelaunch
	s.mu.Lock()
	if ch := s.children[childID]; ch != nil {
		ch.heldLogged = false
	}
	s.mu.Unlock()
}

// logClaudeRelaunchHeldOnce records, once per pending edit, that a relaunch is
// waiting on claude tasks still running inside the process.
func (c *Controller) logClaudeRelaunchHeldOnce(childID string) {
	s := &c.claudeRelaunch
	s.mu.Lock()
	ch := s.children[childID]
	if ch == nil {
		ch = &claudeRelaunchChild{}
		s.children[childID] = ch
	}
	if ch.heldLogged {
		s.mu.Unlock()
		return
	}
	ch.heldLogged = true
	s.mu.Unlock()
	commands, subagents := c.claudeTasks.openCounts(childID)
	slog.Info("claude tool edit pending; waiting for claude's running tasks to end",
		"childId", childID, "commands", commands, "subagents", subagents)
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
		c.clearClaudeRelaunchHeldLog(childID)
		return false
	}
	if sel, _ := c.launchedClaudeSelection(childID); claudeSelectionOfSnapshot(snap).equal(sel) {
		c.clearClaudeRelaunchHeldLog(childID)
		return false
	}
	if !c.claudeIdleToRelaunch(childID, snap) {
		if c.claudeTasks.open(childID) {
			c.logClaudeRelaunchHeldOnce(childID)
		}
		return false
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), claudeRelaunchTimeout)
	defer cancel()
	change := claudeRelaunchOverride{prepare: func(snap childstore.Snapshot) (string, error) {
		return c.prepareClaudeToolRelaunch(childID, snap)
	}}
	relaunched, err := c.relaunchClaude(ctx, childID, change)
	if err != nil {
		c.reportClaudeRelaunchFailure(childID, err)
		return false
	}
	if !relaunched {
		// The reason was gone under the claim (an edit put back, a message
		// delivered, a task started): nothing was stopped, and the next check
		// picks up whatever the store says then.
		return false
	}
	snap, ok = c.st.Get(childID)
	if !ok {
		return false
	}
	if sel, _ := c.launchedClaudeSelection(childID); claudeSelectionOfSnapshot(snap).equal(sel) {
		c.clearClaudeRelaunchHeldLog(childID)
		return false
	}
	return true
}

// prepareClaudeToolRelaunch re-reads, under the lifecycle claim and the inbox
// hold, everything that made a tool relaunch due, and returns the session id
// to resume: the live process's own id, so a first message delivered before
// the hold can never leave the relaunch resuming nothing.
func (c *Controller) prepareClaudeToolRelaunch(childID string, snap childstore.Snapshot) (string, error) {
	if sel, _ := c.launchedClaudeSelection(childID); claudeSelectionOfSnapshot(snap).equal(sel) {
		return "", errClaudeRelaunchNotNeeded
	}
	ch, live := c.cm.Get(childID)
	if !live {
		return "", errClaudeRelaunchNotNeeded
	}
	if !c.claudeIdleToRelaunch(childID, snap) {
		return "", errClaudeRelaunchNotNeeded
	}
	return liveOrRecordedSessionID(ch, snap), nil
}

// claudeIdleToRelaunch reports whether childID can be stopped now: it is idle,
// no accepted message waits for an answer, no claude task runs inside the
// process, and no compaction runs. Anything else ends the attempt, and the next
// check tries again.
func (c *Controller) claudeIdleToRelaunch(childID string, snap childstore.Snapshot) bool {
	if snap.Status != protocol.StatusIdle {
		return false
	}
	if c.claudeDeliveries.awaitingAnswer(childID) {
		return false
	}
	// A user frame just written (a direct message or a daemon-pushed row) whose
	// turn has produced no assistant frame or idle transition yet: claude is
	// about to work on it even though the status still reads idle.
	if c.claudeDeliveries.userFramePending(childID) {
		return false
	}
	// A capture in flight is claude working on a request whose status has not
	// flipped yet (a follow-up turn's first block, or a request after a task
	// ended): not idle.
	if c.captureFlights.inFlight(childID) {
		return false
	}
	// A Task subagent or a background Bash command runs inside the claude
	// process and dies with it. rafiki never kills claude's running work for a
	// settings edit, so it holds the relaunch with no time limit. A rafiki
	// workspace job runs outside the process and may never end; the relaunch
	// keeps its workspace instead (keptWorkspaces).
	if c.claudeTasks.open(childID) {
		return false
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), 5*time.Second)
	defer cancel()
	return c.checkCompactionOpen(ctx, childID, false) == nil
}

// claudeTasks holds, per live claude child, the tasks Claude Code has started
// in its CURRENT launch and not yet reported finished: a Task subagent or a
// background Bash command, both of which emit system/task_started and
// system/task_notification (claude 2.1.357). A relaunch stops the claude
// process and every task lives inside it, so a non-empty set holds the
// relaunch until the last one finishes.
//
// The set is in memory per launch. It is created empty when a launch begins
// (and reset by a daraja abort restart, which replaces the process under the
// same launch generation), cleared when the process exits, and is ignored
// whenever a frame names another generation.
type claudeTasks struct {
	mu      sync.Mutex
	byChild map[string]*claudeTaskSet
}

type claudeTaskSet struct {
	gen  uint64
	open map[string]string // task id -> task_type
}

// begin starts a fresh empty set for childID's new launch generation, so a
// task an earlier launch never reported its end for cannot hold this one.
func (t *claudeTasks) begin(childID string, gen uint64) {
	if t == nil || childID == "" || gen == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.byChild == nil {
		t.byChild = make(map[string]*claudeTaskSet)
	}
	t.byChild[childID] = &claudeTaskSet{gen: gen, open: make(map[string]string)}
}

// end clears childID's set when the launch gen that exited owns it, so a task
// whose end was never reported cannot hold the next launch's relaunch while a
// successor launch's set survives the old process's exit. gen 0 forgets
// whatever is there.
func (t *claudeTasks) end(childID string, gen uint64) {
	if t == nil || childID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.byChild[childID]
	if s == nil {
		return
	}
	if gen == 0 || s.gen == 0 || s.gen == gen {
		delete(t.byChild, childID)
	}
}

// note applies one task frame for childID's launch gen and reports whether the
// LAST open task finished, which is when a held relaunch is due once the
// follow-up turn ends (or the task-end fallback passes). A frame from a
// retired launch generation is ignored.
func (t *claudeTasks) note(childID string, gen uint64, obs child.TaskObservation) (emptied bool) {
	if t == nil || childID == "" || obs.TaskID == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.byChild == nil {
		t.byChild = make(map[string]*claudeTaskSet)
	}
	s := t.byChild[childID]
	switch {
	case s == nil:
		if !obs.Started {
			return false
		}
		s = &claudeTaskSet{gen: gen, open: make(map[string]string)}
		t.byChild[childID] = s
	case gen != 0 && s.gen != 0 && s.gen != gen:
		return false
	}
	if obs.Started {
		s.open[obs.TaskID] = obs.TaskType
		return false
	}
	delete(s.open, obs.TaskID)
	return len(s.open) == 0
}

// open reports whether childID's current launch has a claude task running.
func (t *claudeTasks) open(childID string) bool {
	commands, subagents := t.openCounts(childID)
	return commands+subagents > 0
}

// openCounts returns childID's open background Bash commands and its open
// subagents (a Task task), for the pending-edit notice.
func (t *claudeTasks) openCounts(childID string) (commands, subagents int) {
	if t == nil {
		return 0, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.byChild[childID]
	if s == nil {
		return 0, 0
	}
	for _, taskType := range s.open {
		if taskType == "local_bash" {
			commands++
		} else {
			subagents++
		}
	}
	return commands, subagents
}

// resetClaudeTasksForRestart clears childID's open task set for a restart that
// replaces the process in place under the same launch generation (the daraja
// abort restart): the killed process's tasks will never report an end.
func (c *Controller) resetClaudeTasksForRestart(childID string) {
	c.claudeTasks.end(childID, 0)
	c.cancelClaudeTaskEndFallback(childID)
}

// deliverClaudeInbox delivers every pending row for childID, whatever its
// source: the relaunch hold defers daemon-pushed rows (subagent reports, job
// notices, schedule fires) as well as direct messages, and drainInbox retries
// direct rows only.
func (c *Controller) deliverClaudeInbox(childID string) {
	if c.inbox == nil {
		return
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), 30*time.Second)
	defer cancel()
	if err := c.inbox.DeliverAll(ctx, childID); err != nil {
		slog.Warn("claude relaunch inbox drain failed; messages stay queued", "childId", childID, "error", err)
	}
	c.kickPeerInbox(childID)
}

// claudeTaskFallbackKey is the timer key of childID's task-end fallback.
func claudeTaskFallbackKey(childID string) string { return "claude-task-end:" + childID }

// armClaudeTaskEndFallback schedules the backstop check that runs when a
// claude task's end wakes no follow-up turn (a stopped task). Any new turn,
// new launch or exit cancels it first.
func (c *Controller) armClaudeTaskEndFallback(childID string) {
	delay := c.claudeTaskFallback
	if delay <= 0 {
		delay = claudeTaskEndFallback
	}
	c.at(claudeTaskFallbackKey(childID), c.now().Add(delay), func() { c.checkClaudeRelaunch(childID) })
}

// cancelClaudeTaskEndFallback drops childID's pending task-end fallback.
func (c *Controller) cancelClaudeTaskEndFallback(childID string) {
	c.cancelTimer(claudeTaskFallbackKey(childID))
}

// claudeTaskHook returns the OnTask callback for one claude launch.
func (c *Controller) claudeTaskHook(childID string, gen uint64) func(child.TaskObservation) {
	return func(obs child.TaskObservation) { c.handleClaudeTask(childID, gen, obs) }
}

// handleClaudeTask applies one task lifecycle frame of childID's launch gen.
// The last task ending does not relaunch at once: the task's completion wakes
// the parent into a follow-up turn that reports it, and stopping then would
// kill that turn. The follow-up turn's end triggers the check; the fallback
// covers a task that ends with no follow-up turn.
func (c *Controller) handleClaudeTask(childID string, gen uint64, obs child.TaskObservation) {
	if c.claudeTasks.note(childID, gen, obs) {
		c.armClaudeTaskEndFallback(childID)
	}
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

// claudeRelaunchPendingNotice is the warning SetSettings returns when the
// edit is stored while claude's own tasks are still running: the new tools
// apply when they end. A kind with no running task is left out.
func (c *Controller) claudeRelaunchPendingNotice(childID string) string {
	commands, subagents := c.claudeTasks.openCounts(childID)
	if commands+subagents == 0 {
		return ""
	}
	var kinds []string
	if commands > 0 {
		kinds = append(kinds, fmt.Sprintf("%d command(s)", commands))
	}
	if subagents > 0 {
		kinds = append(kinds, fmt.Sprintf("%d subagent(s)", subagents))
	}
	return fmt.Sprintf("the new tools apply when claude's background tasks end (%d running: %s); "+
		"to apply them now, kill the agent and resume it", commands+subagents, strings.Join(kinds, ", "))
}
