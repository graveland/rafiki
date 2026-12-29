package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// jobEventSource is the event-buffer source name for background-job news.
// One source per concern keeps a coordinator's injected frame readable: the
// buffer coalesces per (child, source), so job exits land in their own batch
// rather than interleaved with subagent settles or budget warnings.
const jobEventSource = string(inject.KindJob)

// jobAckTimeout bounds each durable accept and AckJobExits call. An ack is idempotent on the
// executor and an unacked exit is replayed on the next subscribe, so a lost
// ack costs a duplicate event, not a lost notification.
const (
	jobAckTimeout        = 5 * time.Second
	jobExitRetryInitial  = 250 * time.Millisecond
	jobExitRetryMaxDelay = 30 * time.Second
)

// jobRef is what the daemon remembers about a job it believes is running: who
// started it (to route the news), what command it ran (to name it in the gone
// fragment, since a handle alone reads as nothing), and the workspace it runs
// in (a workspace release kills its jobs without an exit event, so the daemon
// forgets them by workspace).
type jobRef struct {
	owner       string
	command     string
	workspaceID string
}

// jobAckSeam delivers a job-exit acknowledgement to the executor that emitted
// it. It is the narrow interface the daemon needs from the executor pool for
// the ack half of the push contract — *execpool.Pool satisfies it — kept
// separate from executorPool so the ack is testable with a recording stub and
// does not bloat every fake pool with a method only this path calls.
type jobAckSeam interface {
	AckJobExits(ctx context.Context, executorID string, handles []string) error
}

// handleJobEvent is the daemon's job-event handler, wired once at startup via
// execPool.SetJobEventHandler. It runs on the pool's per-connection goroutine,
// so events for one executor arrive in order and are processed synchronously.
//
// It replaces the poll loop wholesale: the executor PUSHES running/exited
// events and a ReplayComplete marker, and the daemon keeps just enough state —
// which handles it believes are running — to tell a job that finished from one
// an executor restart lost. A failed inbox write starts a retry off the watch
// goroutine; job status itself is never polled.
//
// Replay phase is tracked explicitly because the same Running/Exited kinds
// arrive BOTH during a subscription's replay and live afterwards. Only events
// seen while replaying belong in the replay's seen-set; a live event that leaked
// in would make its handle look "seen" at the NEXT replay, and a job the
// executor had since lost would never be reported gone.
func (c *Controller) handleJobEvent(ev execpool.JobEvent) {
	switch ev.Kind {
	case execpool.JobEventReplayStart:
		// A fresh subscription is open and the executor is about to replay what
		// it already holds. Enter the replay phase and clear the seen-set: from
		// here until ReplayComplete, Running/Exited are replayed, not live.
		c.jobRunningMu.Lock()
		c.setJobReplayingLocked(ev.ExecutorID, true)
		delete(c.jobReplay, ev.ExecutorID)
		c.jobRunningMu.Unlock()

	case execpool.JobEventRunning:
		// A running job is recorded, and — only while replaying — marked as seen
		// THIS replay, so the ReplayComplete that closes it cannot call it gone.
		// The command is scrubbed where it is RECORDED, not where it is rendered:
		// it reaches an inbox row through both the exit notice and the gone
		// notice, and the executor's own text must not be trusted either way.
		command := c.scrubChildOutput(ev.Owner)(ev.Command)
		c.jobRunningMu.Lock()
		c.jobRunningForLocked(ev.ExecutorID)[ev.Handle] = jobRef{owner: ev.Owner, command: command, workspaceID: ev.WorkspaceID}
		if c.isJobReplayingLocked(ev.ExecutorID) {
			c.jobReplayForLocked(ev.ExecutorID)[ev.Handle] = true
		}
		c.jobRunningMu.Unlock()
		// The running-job count feeds waiting_on: recompute the owner's display
		// state (and its ancestors') after the map is updated. Not while holding
		// jobRunningMu — refreshDisplayState's worker takes it itself.
		c.refreshDisplayState(ev.Owner)

	case execpool.JobEventExited:
		c.jobRunningMu.Lock()
		if running := c.jobRunning[ev.ExecutorID]; running != nil {
			delete(running, ev.Handle)
		}
		if c.isJobReplayingLocked(ev.ExecutorID) {
			c.jobReplayForLocked(ev.ExecutorID)[ev.Handle] = true
		}
		c.jobRunningMu.Unlock()
		// The job is no longer running for its owner: recompute after the unlock.
		c.refreshDisplayState(ev.Owner)

		// This was the child's last known job, so its Vault token may now be
		// revoked: maybeEndVault runs off this goroutine and re-reads the
		// running-job set, which is already updated.
		c.endVaultAsync(ev.Owner)

		// The exit notice names the command the executor ran, and that text goes
		// into the owner's inbox row: scrub it before it is rendered.
		ev.Command = c.scrubChildOutput(ev.Owner)(ev.Command)
		c.deliverJobExit(ev)

	case execpool.JobEventReplayComplete:
		// Every handle still believed running that was NOT seen during THIS
		// replay is gone: the executor that held it no longer knows it, and
		// neither its output nor its exit survives. The seen-set was filled only
		// by replayed events (see JobEventReplayStart), so a LIVE-started job
		// missing from this replay is correctly reported gone, while a handle
		// the executor just replayed is not. The first subscription after a
		// daemon start has an empty jobRunning, so nothing is reported gone.
		c.jobRunningMu.Lock()
		running := c.jobRunning[ev.ExecutorID]
		seen := c.jobReplay[ev.ExecutorID]
		var gone []goneJob
		for handle, ref := range running {
			if seen[handle] {
				continue
			}
			gone = append(gone, goneJob{handle: handle, ref: ref})
			delete(running, handle)
		}
		delete(c.jobReplay, ev.ExecutorID)
		c.setJobReplayingLocked(ev.ExecutorID, false)
		c.jobRunningMu.Unlock()

		for _, g := range gone {
			// A job gone from its executor is no longer running for its owner; its
			// waiting_on/job may clear. Refresh regardless of deliverability: the
			// running-job fact changed, whether or not the owner can be told.
			c.refreshDisplayState(g.ref.owner)
			// Its last known job is gone, so the owner's Vault token may now be
			// revoked; the running-job set is already updated.
			c.endVaultAsync(g.ref.owner)
			c.deliverJobGone(ev.ExecutorID, g)
		}
	}
}

type jobExitKey struct{ executorID, handle string }

// goneJob is a running handle the executor's ReplayComplete did not report:
// the executor no longer knows it, and neither its output nor its exit
// survived. handle is the lost job's handle; ref is what the daemon last
// recorded about it.
type goneJob struct {
	handle string
	ref    jobRef
}

type jobExitFlight struct {
	key      jobExitKey
	ev       execpool.JobEvent
	fragment string
	done     chan struct{}
	attempt  sync.Mutex // Serializes acceptance and ack, not the live fallback.
	failed   bool       // Guarded by Controller.jobExitMu.
	orphaned bool       // Guarded by Controller.jobExitMu.
	// gone marks a flight carrying a GONE notice rather than an exit notice.
	// The machinery is shared — retry until accepted, then the in-memory
	// fallback — but a gone flight is never acked: the executor has just
	// reported it does not know the handle, so there is no record to protect
	// and no replay to back the retry. The flight holds the only copy of the
	// fact, which is why the retry matters at all.
	gone bool
}

// hasJobExitRecipientLocked tests inbox eligibility, not frame readiness: a
// child between the stop and the resume of a relaunch reads exited, and its
// inbox accepts the notice for the replacement.
// jobExitMu excludes the delete/insert window when a resume replaces the owner.
func (c *Controller) hasJobExitRecipientLocked(owner string) bool {
	if owner == "" || c.st == nil {
		return false
	}
	snap, ok := c.st.Get(owner)
	return ok && (snap.Status != protocol.StatusExited || snap.RecoveryPlaceholder || c.spawnClaims.relaunching(owner))
}

func (c *Controller) deliverJobExit(ev execpool.JobEvent) {
	ctx := c.controlContext()
	if ctx.Err() != nil {
		return
	}
	key := jobExitKey{ev.ExecutorID, ev.Handle}
	c.jobExitMu.Lock()
	flight := c.jobExits[key]
	if flight != nil {
		c.jobExitMu.Unlock()
		// A replay can finish a sleeping retry, but need not wait behind an
		// attempt already accepting or acknowledging this exit.
		c.tryJobExit(ctx, flight)
		return
	}
	if !c.hasJobExitRecipientLocked(ev.Owner) {
		c.jobExitMu.Unlock()
		c.ackJobExit(ctx, ev)
		return
	}
	flight = &jobExitFlight{key: key, ev: ev, done: make(chan struct{})}
	flight.attempt.Lock()
	if c.jobExits == nil {
		c.jobExits = make(map[jobExitKey]*jobExitFlight)
	}
	c.jobExits[key] = flight
	c.jobExitMu.Unlock()

	flight.fragment = c.jobExitNotice(ev)
	if c.evbuf != nil && len(flight.fragment) > c.evbuf.MaxBytesPerFrag() {
		// Omit a long command rather than truncating the exit code or handle.
		short := ev
		short.Command = "..."
		flight.fragment = c.jobExitNotice(short)
	}
	err := c.attemptJobExit(ctx, flight)
	flight.attempt.Unlock()
	if err != nil {
		slog.Warn("job exit not accepted; retrying before acknowledgement",
			"executor", ev.ExecutorID, "handle", ev.Handle, "childId", ev.Owner, "error", err)
		go c.retryJobExit(ctx, flight)
	}
}

func (c *Controller) tryJobExit(ctx context.Context, flight *jobExitFlight) {
	if !flight.attempt.TryLock() {
		return
	}
	defer flight.attempt.Unlock()
	select {
	case <-flight.done:
	default:
		_ = c.attemptJobExit(ctx, flight)
	}
}

// attemptJobExit holds the flight's attempt lock through the ack. A failure
// leaves the flight registered for its single background retry worker.
func (c *Controller) attemptJobExit(ctx context.Context, flight *jobExitFlight) error {
	if ctx.Err() != nil {
		c.finishJobExit(flight)
		return nil
	}
	ev := flight.ev
	c.jobExitMu.Lock()
	hasRecipient := c.hasJobExitRecipientLocked(ev.Owner)
	c.jobExitMu.Unlock()
	if hasRecipient {
		if err := c.persistJobExit(ctx, ev, flight.fragment); err != nil {
			c.jobExitMu.Lock()
			flight.failed = true
			fallback := ctx.Err() == nil && c.claimJobExitFallbackLocked(flight)
			c.jobExitMu.Unlock()
			if fallback {
				c.pushJobExitFallback(flight)
			}
			return err
		}
	}
	// A gone notice is never acked: the executor has just reported it does
	// not know the handle, so there is no record to protect and an ack for an
	// unknown handle is noise. Only a real exit is acked, and only after its
	// acceptance.
	if !flight.gone {
		c.ackJobExit(ctx, ev)
	}
	c.finishJobExit(flight)
	return nil
}

// finishJobExit removes the flight from the map it was registered in —
// jobExits for an exit notice, jobGones for a gone notice — and closes done,
// which ends any retry worker. A finished gone flight drops the last in-memory
// copy of the fact with it: acceptance means the durable row holds it now.
func (c *Controller) finishJobExit(flight *jobExitFlight) {
	c.jobExitMu.Lock()
	defer c.jobExitMu.Unlock()
	flights := c.jobExits
	if flight.gone {
		flights = c.jobGones
	}
	if flights[flight.key] == flight {
		delete(flights, flight.key)
		close(flight.done)
	}
}

// claimJobExitFallbackLocked arms the in-memory fallback for a flight whose
// durable acceptance last failed, provided the owner can still be told. Caller
// holds c.jobExitMu.
func (c *Controller) claimJobExitFallbackLocked(flight *jobExitFlight) bool {
	if !flight.failed || flight.orphaned || !c.jobDeliverable(flight.ev.Owner) {
		return false
	}
	flight.orphaned = true
	return true
}

// claimJobNoticeFallbacksLocked claims every in-flight notice for childID —
// exit flights and gone flights alike — whose durable acceptance last failed,
// so the caller can push the orphan fallback the moment the child can receive
// notices again. A resume calls this as it replaces the row: the replacement
// can receive job notices now, and neither a blocked retry nor the resume's
// writes should delay the news. Caller holds c.jobExitMu.
func (c *Controller) claimJobNoticeFallbacksLocked(childID string) []*jobExitFlight {
	var fallbacks []*jobExitFlight
	for _, flights := range []map[jobExitKey]*jobExitFlight{c.jobExits, c.jobGones} {
		for _, flight := range flights {
			if flight.ev.Owner == childID && c.claimJobExitFallbackLocked(flight) {
				fallbacks = append(fallbacks, flight)
			}
		}
	}
	return fallbacks
}

func (c *Controller) pushJobExitFallback(flight *jobExitFlight) {
	// The orphan and the durable row can be delivered separately. A repeated
	// exit notice reports the same job result.
	c.evbuf.PushOrphan(flight.ev.Owner, jobEventSource, flight.ev.Handle, flight.fragment)
}

func (c *Controller) persistJobExit(ctx context.Context, ev execpool.JobEvent, fragment string) error {
	if c.evbuf == nil {
		return errors.New("no event buffer configured")
	}
	ctx, cancel := context.WithTimeout(ctx, jobAckTimeout)
	defer cancel()
	return c.evbuf.PushDurable(ctx, ev.Owner, jobEventSource, ev.Handle, fragment)
}

func (c *Controller) retryJobExit(ctx context.Context, flight *jobExitFlight) {
	defer c.finishJobExit(flight)
	for delay := jobExitRetryInitial; ; delay = min(delay*2, jobExitRetryMaxDelay) {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-flight.done:
			timer.Stop()
			return
		case <-timer.C:
			c.tryJobExit(ctx, flight)
		}
	}
}

// deliverJobGone delivers a gone notice with the same retry-until-accepted
// contract as an exit notice (deliverJobExit), minus the ack: the executor has
// just reported that it does not know the handle, so there is no record to
// protect, no replay to back the retry, and nothing to acknowledge. The flight
// now holds the only copy of the fact — which is why the retry matters: a
// job-waiting child's compensating settle (notifyTurnEnd) hangs on this notice
// reaching the child, and unlike an exit there is no second layer to catch a
// lost copy. The fact lives only in daemon memory, so the retry window is this
// process's lifetime, bounded by the control context.
func (c *Controller) deliverJobGone(executorID string, g goneJob) {
	ctx := c.controlContext()
	if ctx.Err() != nil {
		return
	}
	if !c.jobDeliverable(g.ref.owner) && (c.evbuf == nil || !c.spawnClaims.relaunching(g.ref.owner)) {
		// Also false when the event buffer is not configured: there is nothing
		// to persist into and nothing to fall back to.
		return
	}
	ev := execpool.JobEvent{ExecutorID: executorID, Handle: g.handle, Owner: g.ref.owner, Command: g.ref.command}
	key := jobExitKey{executorID, g.handle}
	c.jobExitMu.Lock()
	flight := c.jobGones[key]
	if flight != nil {
		// A handle the executor no longer knows cannot be reported gone twice,
		// so this only guards a re-entrant duplicate: nudge, never re-register.
		c.jobExitMu.Unlock()
		c.tryJobExit(ctx, flight)
		return
	}
	flight = &jobExitFlight{key: key, gone: true, ev: ev, done: make(chan struct{})}
	flight.attempt.Lock()
	if c.jobGones == nil {
		c.jobGones = make(map[jobExitKey]*jobExitFlight)
	}
	c.jobGones[key] = flight
	c.jobExitMu.Unlock()

	flight.fragment = c.jobGoneNotice(ev.Owner, ev.ExecutorID, ev.Handle, ev.Command)
	if len(flight.fragment) > c.evbuf.MaxBytesPerFrag() {
		// Omit a long command rather than losing the notice: PushDurable
		// REFUSES an oversize fragment where the Push this replaces truncated.
		flight.fragment = c.jobGoneNotice(ev.Owner, ev.ExecutorID, ev.Handle, "...")
	}
	err := c.attemptJobExit(ctx, flight)
	flight.attempt.Unlock()
	if err != nil {
		slog.Warn("job gone notice not accepted; retrying",
			"executor", ev.ExecutorID, "handle", ev.Handle, "childId", ev.Owner, "error", err)
		go c.retryJobExit(ctx, flight)
	}
}

// jobExitNotice is the fragment for a finished job.
//
// A child that can reach several executors must be told WHICH one ran the job:
// the follow-up bash_output has to name it, and a bare handle is ambiguous the
// moment two machines are in play. A single-executor child's notice is unchanged
// byte for byte — it has nothing to disambiguate.
func (c *Controller) jobExitNotice(ev execpool.JobEvent) string {
	// Multi() is a live Reachable read (a store query for a sandbox child) on
	// this per-connection handler goroutine. Accepted: no lock is held and
	// nothing recurses, and a store error degrades to the single-executor text
	// byte for byte, which is the documented form for a child that cannot say
	// which machine ran the job.
	if name := c.noticeExecutorName(ev.Owner, ev.ExecutorID); name != "" {
		return fmt.Sprintf(
			"background job %s (%s) on %s finished with exit code %d. Read what it printed with bash_output {\"handle\":%q,\"executor\":%q}.",
			ev.Handle, ev.Command, name, ev.ExitCode,
			ev.Handle, c.executorArgName(ev.ExecutorID))
	}
	return fmt.Sprintf(
		"background job %s (%s) finished with exit code %d. Read what it printed with bash_output {\"handle\":%q}.",
		ev.Handle, ev.Command, ev.ExitCode, ev.Handle)
}

// noticeExecutorName returns the display name of executorID when owner must name
// an executor in a call, else "". The binding knows what is reachable too, but
// the exit of a relaunch drops it, and a notice for the replacement then has
// only the declared set to go by.
func (c *Controller) noticeExecutorName(owner, executorID string) string {
	if be := c.boundExecutorFor(owner); be != nil {
		if be.Multi() {
			return be.binder.DisplayName(executorID)
		}
		return ""
	}
	if all, ids, _ := c.executorSetSpec(owner); all || len(ids) >= 2 {
		return (&controllerBinder{c: c}).DisplayName(executorID)
	}
	return ""
}

// jobGoneNotice is the fragment for a job an executor restart lost.
func (c *Controller) jobGoneNotice(owner, executorID, handle, command string) string {
	if name := c.noticeExecutorName(owner, executorID); name != "" {
		return fmt.Sprintf(
			"background job %s (%s) on %s is no longer on its executor: neither what it printed nor "+
				"how it ended can be recovered. Re-run the command if you still need the result.",
			handle, command, name)
	}
	return fmt.Sprintf(
		"background job %s (%s) is no longer on its executor: neither what it printed nor "+
			"how it ended can be recovered. Re-run the command if you still need the result.",
		handle, command)
}

// executorArgName names an executor the way a CALL can name it — its machine
// label when it has one, else its FULL id.
//
// DisplayName's short-id fallback is fine for reading ("on box-1"), but a value
// the model is told to pass as executor: must match exactly: matchExecutorRef
// knows machine labels and whole ids, never a truncated one.
func (c *Controller) executorArgName(executorID string) string {
	if row, ok := c.executorRow(executorID); ok {
		if machine := row.Labels["machine"]; machine != "" {
			return machine
		}
	}
	return executorID
}

// jobRunningForLocked returns the executor's running-jobs map, creating it if
// needed. Caller holds c.jobRunningMu.
func (c *Controller) jobRunningForLocked(executorID string) map[string]jobRef {
	if c.jobRunning == nil {
		c.jobRunning = make(map[string]map[string]jobRef)
	}
	m := c.jobRunning[executorID]
	if m == nil {
		m = make(map[string]jobRef)
		c.jobRunning[executorID] = m
	}
	return m
}

// jobReplayForLocked returns the executor's current-replay handle set,
// creating it if needed. Caller holds c.jobRunningMu.
func (c *Controller) jobReplayForLocked(executorID string) map[string]bool {
	if c.jobReplay == nil {
		c.jobReplay = make(map[string]map[string]bool)
	}
	s := c.jobReplay[executorID]
	if s == nil {
		s = make(map[string]bool)
		c.jobReplay[executorID] = s
	}
	return s
}

// isJobReplayingLocked reports whether executorID is currently inside a
// subscription replay (between a ReplayStart and its ReplayComplete). Caller
// holds c.jobRunningMu.
func (c *Controller) isJobReplayingLocked(executorID string) bool {
	return c.jobReplaying[executorID]
}

// setJobReplayingLocked enters or leaves the replay phase for executorID.
// Caller holds c.jobRunningMu.
func (c *Controller) setJobReplayingLocked(executorID string, on bool) {
	if c.jobReplaying == nil {
		c.jobReplaying = make(map[string]bool)
	}
	if on {
		c.jobReplaying[executorID] = true
		return
	}
	delete(c.jobReplaying, executorID)
}

// forgetRunningJob drops a handle from the running set for an executor. The
// agent's bash_kill resolved the job on purpose, so a later ReplayComplete must
// never report it gone — gone means "lost to an executor restart", not "you
// killed it". Nil-safe: a Controller with no executor plane has an empty map.
func (c *Controller) forgetRunningJob(executorID, handle string) {
	c.jobRunningMu.Lock()
	defer c.jobRunningMu.Unlock()
	if m := c.jobRunning[executorID]; m != nil {
		delete(m, handle)
	}
}

// forgetWorkspaceJobs drops every job the daemon believes is running in one
// workspace of an executor. A workspace release kills its jobs and the executor
// deliberately publishes no exit for them (the handles are gone with the
// workspace), so the daemon, which asked for the release, updates its own
// running set here, the same way forgetRunningJob does for bash_kill. Without
// it the owner keeps a phantom running job: its display state stays on job and
// its Vault token, which is revoked only once no job of the child is running,
// is renewed until a replay or a restart clears the entry. Nothing is reported
// gone: the release was intended.
func (c *Controller) forgetWorkspaceJobs(executorID, workspaceID string) {
	if workspaceID == "" {
		return
	}
	c.jobRunningMu.Lock()
	owners := map[string]bool{}
	if m := c.jobRunning[executorID]; m != nil {
		for handle, ref := range m {
			if ref.workspaceID != workspaceID {
				continue
			}
			delete(m, handle)
			if ref.owner != "" {
				owners[ref.owner] = true
			}
		}
	}
	c.jobRunningMu.Unlock()
	for owner := range owners {
		c.refreshDisplayState(owner)
		c.endVaultAsync(owner)
	}
}

// workspaceHasJob reports whether a job is believed to run in a workspace.
func (c *Controller) workspaceHasJob(executorID, workspaceID string) bool {
	c.jobRunningMu.Lock()
	defer c.jobRunningMu.Unlock()
	for _, ref := range c.jobRunning[executorID] {
		if ref.workspaceID == workspaceID {
			return true
		}
	}
	return false
}

type jobWorkspace struct{ executorID, workspaceID string }

// jobWorkspacesOf lists the workspaces in which jobs of owner run. After a
// daemon restart they are not all among the child's bindings: a job keeps the
// workspace it was started in, and the resumed child gets a new one.
func (c *Controller) jobWorkspacesOf(owner string) []jobWorkspace {
	c.jobRunningMu.Lock()
	defer c.jobRunningMu.Unlock()
	seen := map[jobWorkspace]bool{}
	var out []jobWorkspace
	for executorID, jobs := range c.jobRunning {
		for _, ref := range jobs {
			ws := jobWorkspace{executorID, ref.workspaceID}
			if ref.owner != owner || ref.workspaceID == "" || seen[ws] {
				continue
			}
			seen[ws] = true
			out = append(out, ws)
		}
	}
	return out
}

// jobDeliverable reports whether owner can still receive an injected frame:
// the same rule the settle path uses. A child that exited (its workspace — and
// its jobs — were released with it) or was closed ends its watches silently:
// there is nobody to tell.
func (c *Controller) jobDeliverable(owner string) bool {
	if c.evbuf == nil || c.st == nil || owner == "" {
		return false
	}
	snap, ok := c.st.Get(owner)
	return ok && snap.Status != protocol.StatusExited
}

// ackJobExit tells the executor a job exit is delivered, logging a failure at
// Warn. Never fatal: the next subscribe replays the unacked exit, and the
// duplicate collapses on the key while the first fragment is still pending.
func (c *Controller) ackJobExit(ctx context.Context, ev execpool.JobEvent) {
	if c.jobAcks == nil || ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, jobAckTimeout)
	defer cancel()
	if err := c.jobAcks.AckJobExits(ctx, ev.ExecutorID, []string{ev.Handle}); err != nil {
		slog.Warn("could not ack a job exit; the executor will replay it on the next subscribe",
			"executor", ev.ExecutorID, "handle", ev.Handle, "childId", ev.Owner, "error", err)
	}
}

// noteBoundExecutor retains the child's boundExecutor, so a per-call consumer
// (and the teardown that drops it) has a handle on the child's current binding.
// agentRuntimeOptionsFor creates it per child and otherwise hands it only to the
// fundi runtime; without this retention the binding would be unreachable. A
// resume replaces the entry (recovery rebuilds the binding).
func (c *Controller) noteBoundExecutor(childID string, be *boundExecutor) {
	c.boundMu.Lock()
	defer c.boundMu.Unlock()
	if c.bound == nil {
		c.bound = make(map[string]*boundExecutor)
	}
	c.bound[childID] = be
}

func (c *Controller) forgetBoundExecutor(childID string) {
	c.boundMu.Lock()
	defer c.boundMu.Unlock()
	delete(c.bound, childID)
}

func (c *Controller) boundExecutorFor(childID string) *boundExecutor {
	c.boundMu.Lock()
	defer c.boundMu.Unlock()
	return c.bound[childID]
}

// controlContext is the daemon's base context, or Background when a
// hand-built Controller left it nil.
func (c *Controller) controlContext() context.Context {
	if c.baseCtx != nil {
		return c.baseCtx
	}
	return context.Background()
}
