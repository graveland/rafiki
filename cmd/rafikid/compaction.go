// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tags"
	"go.graveland.dev/rafiki/pkg/tagsdb"
)

const maxHandover = 32 << 10
const compactionWindow = 5 * time.Minute
const withheldHandover = "[hand-over withheld: contains a secret]"

var errInboxCompactionHeld = errors.New("inbox: held, the child is compacting")

func compactBusy() error {
	return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "the child is compacting"}
}

type compactionRun struct {
	// runner, retry counters and deadlines are owned by the lifecycle claim.
	bootPreStop    *childstore.ChildRecord // set before the boot driver is kicked; guarded by compactMu
	runner         *child.Child
	claude         *claudeCompactionRun
	deadline, next time.Time
	attempts       int
	// stamp is immutable (including across Finalize transaction retries).
	stamp time.Time
	// installed is written by the runtime's synchronous native boundary event.
	installed          bool               // guarded by compactMu
	completed          int                // framed compaction_end count, guarded by compactMu
	killRequested      bool               // guarded by compactMu; an operator stop beats reattach
	attemptCancel      context.CancelFunc // guarded by compactMu; cancel the whole recovery driver attempt
	killResumeWaiting  bool               // guarded by compactMu; explicit Resume is taking over a Kill reconcile
	closeWaiting       bool               // guarded by compactMu; pause Claude recovery while Close takes the claim
	killNeedsExactStop bool               // guarded by compactMu; an exited Kill owes exact stop reconciliation
	leaseLost          bool               // guarded by compactMu; never reconcile on behalf of the new lease holder
	dispatched         int                // completed count at the last accepted write, plus one
	handoverRow        string             // sole Claude delivery, guarded by compactMu
}

func (c *Controller) holdCompaction(id, opID string) {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	c.holdCompactionLocked(id, opID)
}

func (c *Controller) holdCompactionLocked(id, opID string) {
	if c.compactHold == nil {
		c.compactHold = make(map[string]string)
		c.compactRuns = make(map[string]*compactionRun)
	}
	if c.compactHold[id] != opID {
		c.compactHold[id] = opID
		stamp := time.Now()
		c.compactRuns[id] = &compactionRun{stamp: stamp, deadline: c.now().Add(compactionWindow)}
	}
}

func (c *Controller) compactionHeld(id string) (string, bool) {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	op, ok := c.compactHold[id]
	return op, ok
}

// Mark only the existing hold, not the child ID forever: an explicit later
// Resume or a new op has its own lifecycle. This is safe without the claim so
// a stop can fence a driver currently waiting on the database or reaping.
func (c *Controller) markCompactionStop(id string, killed bool) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	run := c.compactRuns[id]
	if run == nil {
		return false
	}
	if killed {
		run.killRequested = true
	} else {
		run.leaseLost = true
	}
	if run.claude != nil && run.claude.cancel != nil {
		run.claude.cancel()
	}
	return true
}

func (c *Controller) compactionStop(run *compactionRun) (killed, leaseLost bool) {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	return run.killRequested, run.leaseLost
}

func (c *Controller) claudeKillNeedsExactStop(id string) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	run := c.compactRuns[id]
	return run != nil && run.killNeedsExactStop
}

func (c *Controller) compactionExemptRow(childID, rowID string) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	run := c.compactRuns[childID]
	return rowID != "" && run != nil && run.handoverRow == rowID && !run.killRequested && !run.leaseLost
}

func (c *Controller) releaseCompaction(id string) []inbox.Inbound {
	return c.retireCompaction(id, false)
}

// closedByUs is authority from the committed, ownership-fenced Close SQL.
func (c *Controller) retireCompaction(id string, closedByUs bool) []inbox.Inbound {
	c.compactMu.Lock()
	orphans := c.compactOrphans[id]
	op, held := c.compactHold[id]
	var teardown func()
	if run := c.compactRuns[id]; run != nil && run.claude != nil {
		if _, live := c.cm.Get(id); !live && !run.leaseLost {
			teardown = run.claude.deferredExit
		}
		run.claude.deferredExit = nil
	}
	delete(c.compactHold, id)
	delete(c.compactRuns, id)
	delete(c.compactOrphans, id)
	c.compactMu.Unlock()
	if held {
		c.cancelTimer("compact:" + op)
	}
	if teardown != nil {
		snap, _ := c.st.Get(id)
		if closedByUs {
			teardown()
		} else {
			c.finishDeferredClaudeExit(id, bindingOf(snap), teardown)
		}
	}
	if s, ok := c.st.Get(id); ok && held {
		c.publishCompactionStatus(id, s.Status)
		c.refreshDisplayState(id)
	}
	return orphans
}

// Initial call is under the lifecycle claim. A failed ownership read preserves
// the tail as an in-memory retry, never as authority to clean up a successor.
func (c *Controller) finishDeferredClaudeExit(id string, binding claudeLaunchBinding, teardown func()) {
	if c.baseCtx.Err() != nil || c.stopping.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
	owned, err := c.compactionOwned(ctx, id)
	cancel()
	if err == nil {
		if owned {
			teardown()
		}
		return
	}
	c.retryDeferredClaudeExit(id, binding, teardown)
}

func (c *Controller) retryDeferredClaudeExit(id string, binding claudeLaunchBinding, teardown func()) {
	c.at("compact-exit:"+id, c.now().Add(time.Second), func() {
		if !c.spawnClaims.tryClaimStopped(id) {
			c.retryDeferredClaudeExit(id, binding, teardown)
			return
		}
		defer c.spawnClaims.release(id)
		snap, known := c.st.Get(id)
		_, live := c.cm.Get(id)
		if known && !live && snap.Status == protocol.StatusExited && bindingOf(snap) == binding {
			c.finishDeferredClaudeExit(id, binding, teardown)
		}
	})
}

func (c *Controller) parkCompactionOrphans(id string, in []inbox.Inbound) bool {
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	if _, held := c.compactHold[id]; !held {
		return false
	}
	if c.compactOrphans == nil {
		c.compactOrphans = make(map[string][]inbox.Inbound)
	}
	const capOrphans = 256
	pending := c.compactOrphans[id]
	if len(pending)+len(in) > capOrphans {
		slog.Warn("oldest compaction orphans evicted", "childId", id)
	}
	if len(in) >= capOrphans {
		pending = append(pending[:0], in[len(in)-capOrphans:]...)
	} else {
		if excess := len(pending) + len(in) - capOrphans; excess > 0 {
			pending = append(pending[:0], pending[excess:]...)
		}
		pending = append(pending, in...)
	}
	c.compactOrphans[id] = pending
	return true
}

func (c *Controller) publishedChildStatus(id string, real protocol.Status) protocol.Status {
	if _, held := c.compactionHeld(id); held {
		return protocol.StatusCompacting
	}
	return real
}

func (c *Controller) publishCompactionStatus(id string, status protocol.Status) {
	c.publishEvent(id, &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_AgentStatus{
		AgentStatus: &rafikiv1.AgentStatus{State: string(status)},
	}})
}

type compactService struct {
	c       *Controller
	childID string
	// memoryRead and fileRead are asked at each use: they follow the agent's
	// current tool selection, so an operator's edit never leaves guidance
	// naming a capability the agent no longer has.
	memoryRead, fileRead func() bool
}

var _ tools.CompactService = compactService{}

// fixedCapability answers the same capability every time, for a service whose
// capability is fixed by the child's kind rather than by a fundi tool
// selection.
func fixedCapability(v bool) func() bool {
	return func() bool { return v }
}

// canMemoryRead reports whether the agent may read the owner's memory now.
func (s compactService) canMemoryRead() bool {
	return s.memoryRead != nil && s.memoryRead()
}

// canReadFiles reports whether the agent may read a file for a hand-over now.
func (s compactService) canReadFiles() bool {
	return s.fileRead != nil && s.fileRead()
}

// claudeCompactService is the compact tool the MCP face serves a Claude child.
// A fundi child's flags mirror its tool registry (agent_runtime.go); a Claude
// child has no such registry, and its capabilities are fixed: it always has the
// owner's memory tools (when recall is wired) and always reads files, since
// readCompactionFile serves a Claude workspace itself or through its bound
// executor. Leaving either false made `memory` and `file` unusable for
// every Claude child. resolve still refuses an ownerless child or a missing
// memory store.
func claudeCompactService(c *Controller, childID string) compactService {
	return compactService{c: c, childID: childID, memoryRead: fixedCapability(c.recall != nil), fileRead: fixedCapability(true)}
}

func (s compactService) Compact(ctx context.Context, handover, file, memory string) (string, bool, error) {
	c, id := s.c, s.childID
	if !c.spawnClaims.tryClaimStopped(id) {
		return "", false, errors.New("compact: child lifecycle operation in progress")
	}
	defer c.spawnClaims.release(id)
	snap, ok := c.st.Get(id)
	runner, live := c.cm.Get(id)
	if !ok || !live || !isPinAgent(snap) || snap.Status == protocol.StatusExited || snap.Status == protocol.StatusShuttingDown || c.stopping.Load() {
		return "", false, errors.New("compact: requires a live registered agent")
	}
	c.claudeDeliveries.mu.Lock()
	aborting := c.claudeDeliveries.aborting[id]
	c.claudeDeliveries.mu.Unlock()
	if aborting {
		return "", false, errors.New("compact: abort is in progress")
	}
	if snap.Kind == protocol.KindClaude {
		launch, _ := runner.ManagedLaunch()
		if !c.claudeExecutorRouted() || !c.claudeMCPEnabled(snap.Kind) || c.captureStore == nil || c.inboxStore == nil || !runner.IsManagedClaudeRunner() || launch == "" || launch != bindingOf(snap).launch || !server.ValidClaudeCaptureSession(snap.SessionID) {
			return "", false, errors.New("compact: requires an owned managed Claude launch with an established capture session")
		}
		if err := c.checkDarajaBinding(ctx, snap); err != nil {
			return "", false, err
		}
		owner := executorOwner{Name: snap.Labels["owner"], UserID: snap.OwnerUserID}
		if _, err := c.darajaLaunchExecutor(resumeRequestFromSnapshot(snap, ""), owner, &snap); err != nil {
			return "", false, err
		}
	}
	if c.compactions == nil {
		return "", false, errors.New("compact: operation storage unavailable")
	}
	if _, halted := c.budgetHalted(id); halted {
		return "", false, errors.New("compact: child is budget-halted")
	}
	if err := c.checkCompactionOpen(ctx, id, false); err != nil {
		return "", false, err
	}
	if err := c.refuseUselessCompaction(ctx, snap, id); err != nil {
		return "", false, err
	}
	text, source, ref, err := s.resolve(ctx, snap, handover, file, memory)
	if err != nil {
		return "", false, err
	}
	cid, ok := c.ConversationID(id)
	if !ok {
		return "", false, errors.New("compact: no conversation")
	}
	state, err := c.convs.Open(cid).State(ctx)
	head := state.HeadID
	if err != nil || head == "" {
		return "", false, errors.New("compact: no conversation head")
	}
	var section string
	var pinLaunch pins.Launch
	if c.pins != nil {
		launch, err := c.preparePinLaunch(ctx, id, snap.OwnerUserID, s.canMemoryRead() || snap.Kind == protocol.KindClaude)
		if err != nil {
			return "", false, err
		}
		pinLaunch = launch
		section = launch.Snapshot().Section()
	}
	if _, halted := c.budgetHalted(id); halted {
		return "", false, errors.New("compact: child is budget-halted")
	}
	// The hand-over opens the fresh context with its own clock line, carrying
	// the zone name as well as the offset. It is stored on the op so verify and
	// witness checks reproduce the exact delivered bytes.
	text = c.handoverClockLine(ctx, snap.OwnerUserID, c.now()) + "\n" + text
	input := compactops.Op{ID: "cop_" + uuid.NewString(), ChildID: id, OwnerUserID: snap.OwnerUserID, DaemonID: c.daemonID, ChildKind: snap.Kind, Handover: text, HandoverSource: source, HandoverRef: ref, PinsDigest: fmt.Sprintf("%x", sha256.Sum256([]byte(section))), HeadNodeID: head}
	op, err := c.compactions.Admit(ctx, input)
	if err != nil && !errors.Is(err, compactops.ErrBusy) && !errors.Is(err, compactops.ErrOwnership) && !errors.Is(err, compactops.ErrIDConflict) {
		// Retry the identical input on a fresh context to resolve a lost response.
		rctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
		op, err = c.compactions.Admit(rctx, input)
		cancel()
		if err != nil && !errors.Is(err, compactops.ErrBusy) && !errors.Is(err, compactops.ErrOwnership) && !errors.Is(err, compactops.ErrIDConflict) {
			// Do not return a nonterminal result to this runner while admission is uncertain.
			c.startCompactionHold(id, input.ID, runner)
			_ = runner.StopRunner()
			return "", false, errors.New("compact: admission could not be confirmed")
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, compactops.ErrBusy):
			return "", false, compactBusy()
		case errors.Is(err, compactops.ErrIDConflict):
			return "", false, errors.New("compact: operation ID conflicts")
		case errors.Is(err, compactops.ErrOwnership):
			return "", false, errors.New("compact: child ownership changed")
		default:
			return "", false, errors.New("compact: admission failed")
		}
	}
	if op.Phase != compactops.PhaseAdmitted {
		return "", false, errors.New("compact: operation is no longer admitted")
	}
	rctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
	defer cancel()
	if owned, err := c.compactionOwned(rctx, id); !owned || err != nil {
		_ = runner.StopRunner()
		return "", false, errors.New("compact: admission ownership could not be confirmed")
	}
	c.startCompactionHold(id, op.ID, runner)
	if snap.Kind == protocol.KindClaude {
		c.compactMu.Lock()
		c.compactRuns[id].claude = &claudeCompactionRun{pins: pinLaunch, pinsPrepared: true, invocation: compactops.Invocation(handover, file, memory)}
		c.compactMu.Unlock()
	}
	if err := c.ensureCompactionTag(rctx, op, cid); err != nil {
		// The admission is already durable. The frame driver will retry the tag;
		// a nonterminal tool reply here would let the old turn keep running.
		slog.Warn("compaction tag not confirmed", "childId", id)
	}
	return fmt.Sprintf("Compaction %s accepted; your context restarts from your pins and the hand-over.", op.ID), true, nil
}

func (s compactService) resolve(ctx context.Context, snap childstore.Snapshot, handover, file, memory string) (string, string, string, error) {
	count := 0
	for _, v := range []string{handover, file, memory} {
		if v != "" {
			count++
		}
	}
	if count != 1 {
		return "", "", "", errors.New("compact: select exactly one hand-over source")
	}
	text, source, ref := handover, "text", ""
	switch {
	case memory != "":
		if !s.canMemoryRead() || snap.OwnerUserID == "" || s.c.recall == nil || s.c.recall.st == nil {
			return "", "", "", errors.New("compact: memory read capability required")
		}
		b := newRecallBinding(s.c, recallOwner(&server.Identity{UserID: snap.OwnerUserID, Via: server.ProvenanceChildToken}), s.childID)
		m, err := b.MemoryGet(ctx, memory)
		if err != nil {
			return "", "", "", errors.New("compact: cannot resolve hand-over memory")
		}
		text, source = m.Body, "memory"
	case file != "":
		if !s.canReadFiles() {
			return "", "", "", errors.New("compact: file read capability required")
		}
		var err error
		text, ref, err = s.c.readCompactionFile(ctx, snap, file)
		if err != nil {
			return "", "", "", err
		}
		source = "file"
	}
	if len(text) > maxHandover || !utf8.ValidString(text) || strings.TrimSpace(text) == "" {
		return "", "", "", errors.New("compact: hand-over must be nonempty UTF-8 of at most 32 KiB")
	}
	if err := s.c.refuseSecretInput(snap.OwnerUserID, text); err != nil {
		return "", "", "", err
	}
	return text, source, ref, nil
}

func (c *Controller) startCompactionHold(id, opID string, runner *child.Child) {
	c.holdCompaction(id, opID)
	c.compactMu.Lock()
	c.compactRuns[id].runner = runner
	c.compactMu.Unlock()
	c.publishCompactionStatus(id, protocol.StatusCompacting)
	c.refreshDisplayState(id)
	c.kickCompaction(id)
}

func (c *Controller) ensureCompactionTag(ctx context.Context, op compactops.Op, cid string) error {
	if c.tagStore == nil {
		return errors.New("compaction tag store unavailable")
	}
	_, err := c.tagStore.Create(ctx, tags.Tag{OwnerUserID: op.OwnerUserID, Name: "compact-" + op.ID, Scope: tags.ScopeLineage, ScopeRoot: op.ChildID, SourceChildID: op.ChildID, ConversationID: cid, NodeID: op.HeadNodeID, CreatorChildID: op.ChildID}, false)
	if errors.Is(err, tagsdb.ErrNameTaken) {
		return nil
	}
	return err
}

func (c *Controller) compactionOwned(ctx context.Context, id string) (bool, error) {
	owned, closed, err := c.compactionRowState(ctx, id)
	return owned && !closed, err
}

func (c *Controller) compactionRowState(ctx context.Context, id string) (owned, closed bool, err error) {
	if c.pool == nil {
		return false, false, errors.New("compact: child ownership unavailable")
	}
	err = c.pool.QueryRow(ctx, `SELECT closed_at IS NOT NULL FROM conversations.child
 WHERE child_id=$1 AND coalesce(daemon_id,'')=$2`, id, c.daemonID).Scan(&closed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	return err == nil, closed, err
}

func (c *Controller) checkCompactionOpen(ctx context.Context, id string, resume bool) error {
	if claudeCompactionAvailable && c.claudeKillNeedsExactStop(id) {
		return compactBusy()
	}
	if c.compactions == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	op, open, err := c.compactions.Open(ctx, id)
	if err != nil {
		return errors.New("compact: cannot check operation state")
	}
	if !open {
		return nil
	}
	if op.Phase == compactops.PhaseFailed && resume {
		return c.cancelCompaction(ctx, id, "operator resumed")
	}
	return compactBusy()
}

// Under the lifecycle claim. A no-op is safe only after rechecking the open
// operation, not by treating a fenced CancelOpen as confirmation.
func (c *Controller) cancelCompaction(ctx context.Context, id, reason string) error {
	if c.compactions == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, open, err := c.compactions.Open(ctx, id)
	if err == nil && open {
		var cancelled bool
		_, cancelled, err = c.compactions.CancelOpen(ctx, id, c.daemonID, reason)
		if err == nil && !cancelled {
			if owned, e := c.compactionOwned(ctx, id); e != nil || !owned {
				return compactops.ErrOwnership
			}
			_, open, err = c.compactions.Open(ctx, id)
			if err == nil && open {
				return errors.New("compact: cancellation was not confirmed")
			}
		}
	}
	if err != nil {
		return errors.New("compact: cancellation was not confirmed")
	}
	return nil
}

func (c *Controller) seedCompactionHolds(ctx context.Context) error {
	if c.compactions == nil {
		return nil
	}
	ops, err := c.compactions.ForDaemon(ctx, c.daemonID)
	if err != nil {
		return err
	}
	for _, op := range ops {
		if op.Phase.Unfinished() {
			c.holdCompaction(op.ChildID, op.ID)
		}
	}
	return nil
}

// Recovery calls this with the lifecycle claim, after adoption and before
// it can build a runtime. Only the current child owner may recover an op.
func (c *Controller) checkRecoveryCompaction(ctx context.Context, id string) (bool, error) {
	if c.compactions == nil {
		return false, nil
	}
	op, open, err := c.compactions.Open(ctx, id)
	if err != nil || !open {
		return false, err
	}
	if owned, err := c.compactionOwned(ctx, id); err != nil || !owned {
		return false, compactops.ErrOwnership
	}
	if op.Phase == compactops.PhaseFailed {
		return false, errors.New("compaction failed; use Resume to retry the child")
	}
	if op.Phase.Unfinished() {
		c.holdCompaction(id, op.ID)
	}
	if op.Phase != compactops.PhaseAdmitted || op.ChildKind != protocol.KindFundi {
		return false, errors.New("compaction phase cannot be recovered by fundi")
	}
	return true, nil
}

func (c *Controller) commitCompaction(ctx context.Context, x conv.TxExec, opID, boundary, id string) error {
	c.compactMu.Lock()
	var stamp time.Time
	if c.compactHold[id] == opID && c.compactRuns[id] != nil {
		stamp = c.compactRuns[id].stamp
	}
	c.compactMu.Unlock()
	if stamp.IsZero() {
		return compactops.ErrPhase
	}
	return compactopsdb.AdvanceTx(ctx, x, opID, c.daemonID, compactops.PhaseAdmitted, compactops.PhaseDone, compactops.Fields{BoundaryNodeID: &boundary, UpdatedAt: &stamp})
}

func (c *Controller) observeCompactBoundary(id string, b *rafikiv1.CompactionBoundary) {
	if b.GetTrigger() != "compact" || b.GetOperationId() == "" {
		return
	}
	c.compactMu.Lock()
	if c.compactHold[id] == b.GetOperationId() {
		c.compactRuns[id].installed = true
	}
	c.compactMu.Unlock()
	c.kickCompaction(id)
}

// CompactionEnd is execution evidence (not commit evidence). A timer seeing
// the old idle snapshot before stdout reports CompactionStart cannot infer
// a lost acknowledgement or enqueue a retry behind an attempt still running.
func (c *Controller) noteCompactAttemptEnded(id string) {
	c.compactMu.Lock()
	if run := c.compactRuns[id]; run != nil {
		run.completed++
	}
	c.compactMu.Unlock()
}

func (c *Controller) kickCompaction(id string) {
	if op, held := c.compactionHeld(id); held {
		c.scheduleCompaction(id, op, 0)
	}
}

func (c *Controller) scheduleCompaction(id, op string, wait time.Duration) {
	c.at("compact:"+op, c.now().Add(wait), func() { c.driveCompaction(id, op) })
}

// One scheduler job per op plus the lifecycle claim serialize retry writes,
// Kill/Close, and replacement of a runner whose commit reply was lost.
func (c *Controller) driveCompaction(id, opID string) {
	if c.stopping.Load() {
		return
	}
	if !c.spawnClaims.tryClaimStopped(id) {
		if current, held := c.compactionHeld(id); held && current == opID {
			c.scheduleCompaction(id, opID, time.Second)
		}
		return
	}
	var bootPreStop bool
	defer func() {
		c.spawnClaims.release(id)
		if bootPreStop {
			// An executor might have connected while this claim prevented
			// its connect sweep from taking the newly pended ordinary resume.
			c.sweepPendingResumes()
		}
	}()
	attemptCtx, stopAttempt := context.WithCancel(c.baseCtx)
	defer stopAttempt()
	ctx, cancel := context.WithTimeout(attemptCtx, 10*time.Second)
	defer cancel()
	c.compactMu.Lock()
	run := c.compactRuns[id]
	if run == nil || c.compactHold[id] != opID || (run.closeWaiting || run.killResumeWaiting) {
		c.compactMu.Unlock()
		return
	}
	bootPreStop = run.bootPreStop != nil
	run.attemptCancel = stopAttempt
	c.compactMu.Unlock()
	defer func() {
		c.compactMu.Lock()
		run.attemptCancel = nil
		c.compactMu.Unlock()
	}()
	c.schedGate.mu.Lock()
	ready := c.schedGate.open
	c.schedGate.mu.Unlock()
	if !ready {
		c.scheduleCompaction(id, opID, time.Second)
		return
	}
	op, err := c.compactions.Get(ctx, opID)
	if attemptCtx.Err() != nil {
		return
	}
	if errors.Is(err, compactops.ErrNotFound) {
		c.releaseCompaction(id)
		return
	}
	if err != nil {
		c.retryCompaction(id, opID, run)
		return
	}
	owned, closed, err := c.compactionRowState(ctx, id)
	if attemptCtx.Err() != nil {
		return
	}
	if err != nil {
		c.retryCompaction(id, opID, run)
		return
	}
	if owned && closed && claudeCompactionAvailable && op.ChildKind == protocol.KindClaude && op.ChildID == id {
		// Close may have committed and lost its reply. This is not an
		// ownership transfer. Leave the hold and deferred tail for Close's
		// idempotent retry; no further driver attempt is owed.
		return
	}
	if !owned || closed || op.ChildID != id {
		if claudeCompactionAvailable && op.ChildKind == protocol.KindClaude {
			// A stale driver has no authority to shut down or finalize an
			// execution the current owner might have adopted. Locally keep
			// the capture fence closed and relinquish the operation.
			c.markCompactionStop(id, false)
			if run.claude != nil {
				c.sealPendingCaptureCut(run.claude.cut)
			}
			if snap, ok := c.st.Get(id); ok {
				c.installClaudeBootFence(childstore.RecordFromSnapshot(snap))
			}
			slog.Warn("Claude compaction ownership lost; leaving launch to current owner", "childId", id)
			c.releaseCompaction(id)
			return
		}
		if runner, live := c.cm.Get(id); live && runner == run.runner {
			_ = runner.StopRunner()
		}
		c.releaseCompaction(id)
		return
	}
	if killed, lost := c.compactionStop(run); killed || lost {
		// Do not send, replay or reattach a runner stopped by Kill or lease loss.
		// Only an operator Kill can cancel here, and only under the owner fence.
		if runner, live := c.cm.Get(id); live {
			_ = runner.StopRunner()
			if !waitForChildRemoval(c.cm, id, exitPersistDeadline) {
				c.retryCompaction(id, opID, run)
				return
			}
		}
		if killed && !lost && claudeCompactionAvailable && op.ChildKind == protocol.KindClaude {
			var stopErr error
			requireProof := c.claudeKillNeedsExactStop(id)
			if snap, ok := c.st.Get(id); ok && (requireProof || snap.Labels[claudeCutOpLabel] == op.ID) {
				if requireProof {
					stopErr = c.probeClaudeKillReaped(ctx, snap)
				} else {
					stopErr = c.stopClaudeExactClaimed(ctx, snap, nil)
				}
			} else if requireProof {
				stopErr = errDarajaBindingMismatch
			}
			if attemptCtx.Err() != nil {
				return // Close interrupted the attempt and will take the claim.
			}
			if err := c.finishKilledClaudeCut(ctx, id, stopErr, requireProof); err != nil || (requireProof && stopErr != nil) {
				c.retryCompaction(id, opID, run)
				return
			}
		}
		if killed && !lost && c.cancelCompaction(ctx, id, "killed") != nil {
			c.retryCompaction(id, opID, run)
			return
		}
		if killed && !lost && c.claudeKillNeedsExactStop(id) && c.settleClaudeKill(ctx, id) != nil {
			c.retryCompaction(id, opID, run)
			return
		}
		c.releaseCompaction(id)
		return
	}
	if claudeCompactionAvailable && op.ChildKind == protocol.KindClaude {
		c.driveClaudeCompaction(attemptCtx, op, run)
		return
	}
	runner, live := c.cm.Get(id)
	if run.runner == nil && live {
		run.runner = runner
	}
	if live && run.runner != runner {
		return
	}
	c.compactMu.Lock()
	installed, completed := run.installed, run.completed
	c.compactMu.Unlock()
	inFlight := run.dispatched > completed
	snap, known := c.st.Get(id)
	if !known {
		return
	}
	cid, _ := c.ConversationID(id)
	switch op.Phase {
	case compactops.PhaseDone:
		if !c.verifyCompaction(ctx, op, cid) {
			if !c.now().Before(run.deadline) {
				if live {
					_ = runner.StopRunner()
					if !waitForChildRemoval(c.cm, id, exitPersistDeadline) {
						c.retryCompaction(id, opID, run)
						return
					}
				}
				slog.Error("compaction durable boundary could not be verified; child left stopped", "childId", id, "operationId", opID)
				c.releaseCompaction(id)
				return
			}
			c.retryCompaction(id, opID, run)
			return
		}
		// A successful live frame emits the boundary before its final idle.
		if live && !installed && inFlight && c.now().Before(run.deadline) {
			c.scheduleCompaction(id, opID, time.Second)
			return
		}
		if !installed || !live {
			if live {
				_ = runner.StopRunner()
				if !waitForChildRemoval(c.cm, id, exitPersistDeadline) {
					c.retryCompaction(id, opID, run)
					return
				}
			}
			// Reopen from the durable working set, not Resume's provider continuation.
			if owned, err := c.compactionOwned(ctx, id); !owned || err != nil {
				return
			}
			if killed, lost := c.compactionStop(run); killed || lost {
				c.kickCompaction(id)
				return
			}
			relaunchCtx, stop := context.WithTimeout(c.baseCtx, 60*time.Second)
			_, err := c.resumeClaimed(relaunchCtx, id, "", false)
			stop()
			if err != nil {
				if !c.now().Before(run.deadline) {
					slog.Error("compaction committed but child could not reattach; use Resume", "childId", id, "operationId", opID)
					c.releaseCompaction(id)
					return
				}
				c.retryCompaction(id, opID, run)
				return
			}
			run.runner, _ = c.cm.Get(id)
			if killed, lost := c.compactionStop(run); killed || lost {
				if run.runner != nil {
					_ = run.runner.StopRunner()
				}
				c.kickCompaction(id)
				return
			}
			c.compactMu.Lock()
			run.installed = true
			c.compactMu.Unlock() // positive readiness of replacement on the verified durable root
		}
		replayCtx, stop := context.WithTimeout(c.baseCtx, 10*time.Second)
		defer stop()
		if owned, err := c.compactionOwned(replayCtx, id); err != nil || !owned {
			c.retryCompaction(id, opID, run)
			return
		}
		if killed, lost := c.compactionStop(run); killed || lost {
			c.kickCompaction(id)
			return
		}
		if op.ChildKind == protocol.KindFundi {
			if err := c.queueCompactionWake(replayCtx, op); err != nil {
				slog.Warn("compaction wake could not be queued; retrying", "childId", id, "operationId", opID, "error", err)
				c.retryCompaction(id, opID, run)
				return
			}
		}
		orphans := c.releaseCompaction(id)
		c.replayInbox(replayCtx, id)
		c.releaseVolatileSettles(id)
		c.kickPeerInbox(id)
		c.deliverOrphans(id, orphans)
	case compactops.PhaseAdmitted:
		if (!live && run.runner != nil) || !c.now().Before(run.deadline) {
			reason := "fundi compaction did not complete"
			if _, err := c.compactions.Advance(ctx, opID, c.daemonID, op.Phase, compactops.PhaseFailed, compactops.Fields{Error: &reason}); err != nil {
				c.retryCompaction(id, opID, run)
				return
			}
			if live {
				_ = runner.StopRunner()
				_ = waitForChildRemoval(c.cm, id, exitPersistDeadline)
			}
			c.releaseCompaction(id)
			return
		}
		if !live || snap.Status != protocol.StatusIdle || runner.Status() != protocol.StatusIdle || inFlight {
			c.scheduleCompaction(id, opID, time.Second)
			return
		}
		if wait := run.next.Sub(c.now()); wait > 0 {
			c.scheduleCompaction(id, opID, wait)
			return
		}
		if err := c.ensureCompactionTag(ctx, op, cid); err == nil {
			text := op.Handover
			if c.refuseSecretInput(op.OwnerUserID, text) != nil {
				text = withheldHandoverText(op)
			}
			message := compactionEnvelope(op, text)
			if c.refuseSecretInput(op.OwnerUserID, message) == nil {
				frame, _ := json.Marshal(map[string]any{"type": "compact", "id": opID, "operation_id": opID, "message": message, "handover_bytes": len(text), "handover_source": op.HandoverSource})
				if owns, err := c.compactionOwned(ctx, id); err == nil && owns {
					if killed, lost := c.compactionStop(run); killed || lost {
						c.kickCompaction(id)
						return
					}
					if err := c.sendChildFrame(id, frame); err == nil {
						run.dispatched = completed + 1
					}
				}
			}
		}
		c.retryCompaction(id, opID, run)
	case compactops.PhaseFailed, compactops.PhaseCancelled:
		if live {
			_ = runner.StopRunner()
			_ = waitForChildRemoval(c.cm, id, exitPersistDeadline)
		}
		c.releaseCompaction(id)
	}
}

func (c *Controller) retryCompaction(id, op string, run *compactionRun) {
	wait := 30 * time.Second
	if run.attempts < 4 {
		wait = time.Second << run.attempts
		run.attempts++
	}
	run.next = c.now().Add(wait)
	c.scheduleCompaction(id, op, wait)
}

const compactionWakeText = "Compaction is complete. Your hand-over above is your starting state; continue from it."

// queueCompactionWake persists the prompt that starts a fundi child's first
// turn on its new context. The compact commit makes no model call, so the
// child would otherwise stay idle until some unrelated message arrived. The
// row id derives from the operation, so a retry after a crash inserts nothing
// twice, and the insert is skipped when the child already has a pending prompt
// or steer, which starts that turn by itself. The row stays held with the rest
// of the inbox until the caller releases the compaction.
func (c *Controller) queueCompactionWake(ctx context.Context, op compactops.Op) error {
	_, err := c.pool.Exec(ctx, `INSERT INTO conversations.agent_inbox
 (id, child_id, mode, source, coalesce_key, body)
 SELECT $1, c.child_id, 'prompt', $4, $1, $5
 FROM conversations.child c
 WHERE c.child_id=$2 AND c.daemon_id=$3 AND c.closed_at IS NULL
   AND NOT EXISTS (SELECT 1 FROM conversations.agent_inbox i
    WHERE i.child_id=c.child_id AND i.state='pending' AND i.mode IN ('prompt','steer') AND i.id<>$1)
 ON CONFLICT (id) DO NOTHING`,
		"wake_"+op.ID, op.ChildID, c.daemonID, string(inject.KindCompacted), compactionWakeText)
	return err
}

// compactionEnvelope wraps text in the hand-over envelope. A leading clock
// line stays OUTSIDE the envelope, as on a wake frame, so the fresh context
// reads the hand-over as the injected message it is.
func compactionEnvelope(op compactops.Op, text string) string {
	clock, body, hasClock := inject.SplitClock(text)
	if hasClock {
		text = body
	}
	rendered, _ := inject.Render(inject.KindHandover, "compaction "+op.ID+" from "+op.HandoverSource+"\n\n"+text)
	if hasClock {
		return clock + "\n" + rendered
	}
	return rendered
}

// withheldHandoverText replaces a secret-bearing hand-over while keeping its
// clock line, so even a withheld hand-over still starts with the stamp.
func withheldHandoverText(op compactops.Op) string {
	clock, _, ok := inject.SplitClock(op.Handover)
	if ok {
		return clock + "\n" + withheldHandover
	}
	return withheldHandover
}

func (c *Controller) verifyCompaction(ctx context.Context, op compactops.Op, cid string) bool {
	if cid == "" || c.convs == nil {
		return false
	}
	boundary, err := c.compactions.DoneBoundary(ctx, op.ID, c.daemonID)
	if err != nil || boundary == "" {
		return false
	}
	root, err := c.convs.FetchNode(ctx, cid, boundary)
	if err != nil || !conv.IsClearBoundary(root) || root.ParentID != "" {
		return false
	}
	var id string
	err = c.pool.QueryRow(ctx, `SELECT id::text FROM conversations.conversation_message WHERE conversation_id=$1::uuid AND parent_id=$2::uuid AND ordinal=$3`, cid, boundary, root.Ordinal+1).Scan(&id)
	if err != nil {
		return false
	}
	n, err := c.convs.FetchNode(ctx, cid, id)
	if err != nil || n.Msg.Role != msg.User || len(n.Msg.Content) != 1 {
		return false
	}
	text, ok := n.Msg.Content[0].(msg.Text)
	return ok && (text.Text == compactionEnvelope(op, op.Handover) || text.Text == compactionEnvelope(op, withheldHandoverText(op)))
}
