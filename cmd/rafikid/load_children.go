// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"syscall"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// leaseTTL and leaseRenewInterval: five renewal attempts inside one TTL, so a
// single slow query never drops a healthy lease. The TTL is long because it
// only ever gates takeover by a DIFFERENT holder — a restarted daemon with an
// unchanged id reclaims its own leases instantly (see LeaseStore.Acquire).
const (
	leaseTTL           = 5 * time.Minute
	leaseRenewInterval = 60 * time.Second
)

// foreignFreshGrace is how recently a foreign row must have been written for
// another daemon to decline adopting it, lease or no lease.
//
// "No live lease" is not proof of a lapsed lease: a lease can be ABSENT
// because it was never yet acquired. The row is written at spawn, but the
// conversation lease is acquired inside the ASYNC engine build (Runner.Start
// returns before Build completes, and OnConversationResolved is the single
// acquisition site), so a boot-time recovery scan landing in that window reads
// a live foreign child as adoptable. Verified live: in the integration suite
// a parallel daemon adopted a child mid-spawn, won the lease race, and the
// original daemon's own resume was refused — its child died with
// "conversation ... is driven by another daemon".
//
// updated_at is maintained by the row's own upsert (DEFAULT now() on insert,
// updated_at = now() on every conflict), so a fresh row is proof its writer
// was alive when it wrote, not a claim the writer has to renew. The cost of
// the gate is bounded and conservative: a daemon that crashed within the
// grace of its last write is adopted on the next boot after the row ages out
// — and adoption already only happens at boot, so a lease that lapses after
// a boot's scan waits for the next boot anyway. One minute is ~100x the
// observed build-to-lease window and a fraction of leaseTTL.
const foreignFreshGrace = time.Minute

// recoveryPlan is what to do with one recovered child.
type recoveryPlan int

const (
	// planStayExited loads the child as exited and does not resume it.
	planStayExited recoveryPlan = iota
	// planResumeBound resumes the child with its executor identity intact.
	// The stale workspace id is stripped, but rafiki/executor is kept so
	// boundExecutor.doRecover can re-provision on the SAME executor when it
	// reconnects. Used for pinned children whose machine is restarting
	// alongside the daemon — they cannot change machines, but they CAN
	// re-provision on the one they were already on.
	planResumeBound
	// planRebindUnbound clears the dead executor binding and resumes the child
	// unbound, so it rebinds on first workspace-tool use.
	planRebindUnbound
)

// shouldAutoResume reports whether a recovered record is a child that was
// ALIVE when this daemon stopped writing to it.
//
// The row's status is the whole question. "exited" means the child ENDED while
// a daemon was alive to record it — an operator kill, a close, an engine
// fatal — and stays dead across restarts. Anything else means the daemon died
// first: a crash writes nothing, and the daemon's own graceful shutdown writes
// nothing either (see c.stopping), so the row still says idle/streaming and
// the child is picked up exactly where it stood. Idle resumes as idle.
//
// Both agent kinds take this: a fundi child's engine re-submits an incomplete
// cycle itself (AutoResume); a claude child re-attaches its session and gets
// the continuation prompt when the row says it was working (pending_resume.go).
// Script rows never take it — a script's exit is its result, and recovery
// settles them instead (scriptNeedsRestartSettle).
//
// "shutting_down" can still appear on rows written by an older daemon, which
// persisted it mid-shutdown; it reads as "the daemon died while stopping me",
// which is a resume, not a terminal state.
//
// last_status is observability only (what the child was doing when it ended);
// it lingers stale through a resume via the upsert's COALESCE and must never
// gate recovery — that was the bug that resurrected exited agents.
func shouldAutoResume(rec childstore.ChildRecord) bool {
	if rec.Kind != protocol.KindFundi && rec.Kind != protocol.KindClaude {
		return false
	}
	// An empty status is a degenerate row (spawn always writes one) and
	// resumes nothing.
	return rec.Status != "" && rec.Status != string(protocol.StatusExited)
}

// scriptNeedsRestartSettle reports whether a recovered row is a script
// child that was ALIVE when the daemon hosting it died, and whose death this
// daemon must therefore settle (loadChildren collects them and settles after
// the walk). A LOCALLY hosted script dies with its daemon — same as a local
// claude child — but unlike claude, its parent is told: the row's own
// non-terminal status is the proof the process is gone, and a foreign-LIVE
// row (another daemon hosts it right now) is none of this daemon's business.
// A terminal row settled when it exited and settles again never.
//
// A DARAJA-hosted script does not die with its daemon: daraja keeps the
// process on the executor, keeps re-dialing while the daemon is down, and the
// script's own SDK calls fail Unavailable during the gap. Its
// A daraja intent or legacy PGID label marks remote hosting;
// such a row is loaded as exited (the same posture a daraja-hosted claude
// gets), NOT settled — settling "failed (daemon restarted)" toward the parent
// would be a lie about a process that may still be running.
func scriptNeedsRestartSettle(rec childstore.ChildRecord, own ownership) bool {
	return rec.Kind == protocol.KindScript &&
		rec.Status != "" &&
		rec.Status != string(protocol.StatusExited) &&
		own != foreignLive &&
		!childstore.IsDaraja(rec.Labels)
}

// ownership is recovery's answer to "may this daemon run this child".
type ownership int

const (
	// ownedByMe: this daemon's own row. The k8s pod-restart path.
	// RAFIKI_DAEMON_ID is pinned across restarts precisely so a daemon
	// reclaims its own work immediately.
	ownedByMe ownership = iota
	// unclaimed: no daemon has ever stamped the row. Rows written before
	// 0021, or by a daemon with no identity.
	unclaimed
	// foreignLive: another daemon claims it and is still live on the
	// conversation. Do not touch — not the process, not the inbox.
	foreignLive
	// foreignLapsed: another daemon claims it but its lease has lapsed.
	// Adoptable; this is what keeps k8s failover and replicas>1 reachable.
	foreignLapsed
)

func (o ownership) String() string {
	switch o {
	case ownedByMe:
		return "ownedByMe"
	case unclaimed:
		return "unclaimed"
	case foreignLive:
		return "foreignLive"
	case foreignLapsed:
		return "foreignLapsed"
	}
	return "unknown"
}

// recoveryOwnership classifies one child row for recovery.
//
// Every daemon sharing a database sees every row — childstoredb's listSQL is
// `FROM conversations.child` with no WHERE clause — so this predicate, not the
// lease, is what stops a daemon from running someone else's child. The lease
// refusal is still there and still correct; it is simply not sufficient on its
// own, because activateLiveChild cannot distinguish "became idle" from "the
// engine build already failed, including on a refused lease", so
// resumeWithAutoRecovery returns success either way.
//
// It reads rec.DaemonID, the authoritative column, never the rafiki/daemon
// label. The label mirrors it for display under the same condition; a guard
// that reads a display field is a guard waiting to be broken by a cosmetic
// change.
//
// Evaluation order is load-bearing — see the test.
func recoveryOwnership(rec childstore.ChildRecord, me string, live map[string]bool) ownership {
	if rec.DaemonID == "" {
		return unclaimed
	}
	if rec.DaemonID == me {
		return ownedByMe
	}
	// A daemon with no identity cannot prove any claim is its own, so it
	// declines every claimed row. This also closes the hole where c.daemonID
	// == "" skipped the holdsLease gate entirely and replayed another
	// daemon's inbox.
	if me == "" {
		return foreignLive
	}
	if rec.ConversationID != "" && live[rec.ConversationID] {
		return foreignLive
	}
	// Freshness gate — see foreignFreshGrace. A record with no timestamp (a
	// hand-built test record, a store that does not carry the column) reads as
	// ancient and keeps the old behaviour, because a missing signal must not
	// silently widen adoption.
	if !rec.UpdatedAt.IsZero() && time.Since(rec.UpdatedAt) < foreignFreshGrace {
		return foreignLive
	}
	return foreignLapsed
}

// recoveryAction decides what to do with a resumable child whose executor
// binding is stale by construction — an executor's workspace registry is in
// memory, so a restart loses every workspace id.
//
// A PINNED child is never MOVED to a different machine: losing an executor
// never fails a child, it leaves it running and unbound, and a pinned one is
// only ever re-provisioned on its OWN executor. boundExecutor.recover refuses
// to re-select for one, and recovery must not become the single path that
// quietly migrates one. But a pinned child CAN resume when its machine restarts
// alongside the daemon — boundExecutor.doRecover already re-provisions on the
// same executor when IsLive returns true. An unknown mode is pinned, matching
// workspaceModeOrPinned.
func recoveryAction(rec childstore.ChildRecord) recoveryPlan {
	// The daemon may have died after sending Launch but before installing the
	// wrapper. Do not automatically start another process for this intent.
	if rec.Labels[childstore.DarajaIntentLabel] == "true" {
		return planStayExited
	}
	if !shouldAutoResume(rec) {
		return planStayExited
	}
	if rec.WorkspaceMode == "ephemeral" {
		return planRebindUnbound
	}
	return planResumeBound
}

// stripStaleBindings removes the dead executor binding from a recovered child's
// labels and marks it unbound, which is the state a parented spawn whose
// selector matched nothing already uses.
func stripStaleBindings(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels)+1)
	for k, v := range labels {
		if k == "rafiki/workspace" || k == "rafiki/executor" {
			continue
		}
		out[k] = v
	}
	out["rafiki/executor-state"] = "unbound"
	return out
}

// stripStaleWorkspace removes only the dead workspace id from a recovered
// child's labels, keeping the executor identity. Used for pinned children:
// the executor restarted alongside the daemon and will reconnect under the same
// id, so the label stays as a hint for boundExecutor.doRecover's same-executor
// re-provision path.
func stripStaleWorkspace(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels)+1)
	for k, v := range labels {
		if k == "rafiki/workspace" {
			continue
		}
		out[k] = v
	}
	out["rafiki/executor-state"] = "unbound"
	return out
}

// loadChildren rebuilds the in-memory store from the database and resumes the
// children this daemon wins a lease for.
//
// With no database pool, children live in memory only and do not survive a
// restart — the store starts empty.
func (c *Controller) loadChildren(ctx context.Context) {
	c.loadChildrenInventory(ctx, false)
}

func (c *Controller) loadChildrenInventory(ctx context.Context, retry bool) {
	// The deferred seed runs at function END — after the walk, by which point
	// launchRecoveryResume may already have launched a resumed child's first
	// turn. That residual lag is accepted by design: the steer for a tree
	// already over budget was delivered by the previous incarnation (it rides
	// the durable inbox), so nothing is owed, and a marked breach stops all
	// future tool work through the MCP gate and the fundi Halted hook. What
	// openScheduleGate guarantees is that every exit path leaves c.breaches
	// populated AND drains any catch-up schedule registrations queued while the
	// walk ran (the seed is its first step). It must stay the FIRST statement
	// so the defer covers every return below.
	defer c.openScheduleGate(ctx)
	if c.children == nil {
		c.claudeCaptureBoot.markDone()
		return
	}

	recs, err := c.children.List(ctx)
	if err != nil {
		slog.Error("load children from database failed", "error", err)
		// No inventory means we cannot distinguish an old suspect session
		// from an ordinary one. Retry the walk, without opening intake.
		if claudeCompactionAvailable && ctx.Err() == nil {
			c.at("claude:boot-inventory", c.now().Add(time.Second), func() { c.loadChildrenInventory(ctx, true) })
		}
		return
	}

	defer c.claudeCaptureBoot.markDone()
	if retry {
		// The API may already have accepted new spawns while intake was
		// closed. Do not recover over a child this incarnation registered.
		kept := recs[:0]
		for _, rec := range recs {
			if _, known := c.st.Get(rec.ChildID); !known {
				kept = append(kept, rec)
			}
		}
		recs = kept
	}
	if err := c.seedCompactionHolds(ctx); err != nil {
		slog.Error("load compaction holds failed; recovering no children this cycle")
		for _, rec := range recs {
			c.sealDegradedClaudeBoot(rec)
			sess := childstore.SessionFromRecord(rec)
			sess.Status = protocol.StatusExited
			c.st.Insert(sess)
		}
		return
	}
	// One query, not one per row. loadChildren walks the whole table — a
	// Valid() round trip per row would be ~100 of them before the daemon
	// serves anything.
	//
	// A failed read is NOT an empty set: empty reads as "no lease is live",
	// which would make every foreign row adoptable and turn a database blip
	// into a fleet-wide takeover. On error, load every row read-only and
	// resume nothing this cycle.
	var live map[string]bool
	if c.leases != nil {
		l, err := c.leases.LiveConversations(ctx)
		if err != nil {
			slog.Error("read live conversation leases; recovering no children this cycle",
				"error", err)
			for _, rec := range recs {
				if isNativeRecord(rec) {
					// A native row has no process and no resume, so the degraded
					// path loads it exactly as the walk would.
					c.st.Insert(nativeRecoverySession(rec))
					continue
				}
				c.sealDegradedClaudeBoot(rec)
				sess := childstore.SessionFromRecord(rec)
				sess.Status = protocol.StatusExited
				c.st.Insert(sess)
			}
			return
		}
		live = l
	}

	var skipped, adopted int
	var scriptSettles []childstore.ChildRecord
	// resuming is every child this boot hands to a resume (now, or when its
	// executor connects): the settled answer the native reconcile reads, which
	// the store's status cannot give once recoverOne has written every recovered
	// row as exited.
	resuming := make(map[string]struct{})
	for _, rec := range recs {
		own := recoveryOwnership(rec, c.daemonID, live)
		switch own {
		case foreignLive:
			skipped++
		case foreignLapsed:
			adopted++
		}
		if (own == ownedByMe || (own == unclaimed && c.daemonID == "")) && childstore.IsDaraja(rec.Labels) && rec.Labels[darajaExitConfirmedLabel] != "true" {
			c.tryDarajaNotice(rec.ChildID, rec.Labels[darajaNoticeLaunchLabel], "daemon restart left its remote launch state unverified", inbox.LifecycleBoot, 2)
		}
		if c.recoverOneWithStop(ctx, rec, live, func(stopped childstore.ChildRecord) {
			if scriptNeedsRestartSettle(rec, own) {
				// Wait for the parent's lineage to load. Keep the observed
				// revision, including any adoption done by recoverOneWithStop.
				scriptSettles = append(scriptSettles, stopped)
				return
			}
			c.markRecoveryStopped(stopped)
		}) {
			resuming[rec.ChildID] = struct{}{}
		}
	}
	if skipped > 0 || adopted > 0 {
		slog.Info("recovery scoped by daemon ownership",
			"skippedForeignLive", skipped, "adoptedForeignLapsed", adopted)
	}
	// The walk is what makes the parent question answerable, so the native
	// reconcile runs HERE and not inside recoverOne: a thread child whose parent
	// recovery leaves exited (a daemon that crashed never ran handleChildExit) has
	// to be ended, and the answer is only settled once the whole walk has run.
	// `resuming` is the half the in-memory status cannot carry — recoverOne loads
	// every non-native row as exited BEFORE its resume launch, so a parent being
	// resumed looks exactly like a dead one at this instant. Spawned children are
	// untouched — that is the scope boundary.
	c.reconcileNativeChildren(resuming)
	for _, rec := range scriptSettles {
		// The process is gone (local hosting: the script dies with whichever
		// daemon hosted it, and this one just classified the row as adoptable
		// or its own), so the honest settle is failed. The reason names why —
		// "daemon restarted" — and no stderr tail exists to attach: the
		// buffer died with the daemon. A stored result rides the fragment
		// anyway; the script may have SetResult'd before the daemon died.
		slog.Info("settling locally hosted script child whose daemon restarted",
			"childId", rec.ChildID, "previousDaemonId", rec.DaemonID)
		c.notifySubagentSettled(rec.ChildID, "failed (daemon restarted)", "", "")
		// Do not suppress the above recovery on a crash before settlement
		// was queued. Only now make the stopped script's tasks sweepable.
		c.markRecoveryStopped(rec)
	}

	// The walk is complete: unblock the executor-connect sweeps, then sweep
	// once here — an executor that reconnected DURING the walk (or was already
	// live) makes every pended resume fire now instead of waiting for a connect
	// that already happened.
	c.recoveryWalk.markDone()
	c.sweepPendingResumes()
	if n := c.pendingCount(); n > 0 {
		slog.Info("children waiting for their executor to auto-resume",
			"count", n, "note", "the sweep fires on every executor connection")
	}

	// And the pending rate-limit auto-resumes: their timers died with the
	// previous daemon, but the fire instant rides each child's row, so a child
	// parked on a 429 when the daemon restarted is re-armed — and its retry
	// notice re-published — instead of the promise silently evaporating.
	c.armRecoveredRateLimitResumes()

	// Question catch-up for every child this daemon now holds: a question the
	// operator answered while this daemon was down (or while another daemon
	// owned the asker) has no inbox row yet, so it is inserted here and
	// delivered by replayInbox when the child resumes. It runs after the walk
	// because the walk is what decided which rows this daemon owns.
	c.catchUpQuestions(ctx)

	// Vault tokens of children this boot did NOT resume are revoked after a
	// grace: an executor needs time to reconnect and replay its running jobs
	// into c.jobRunning, and a job that reappears there keeps its credential.
	// Resumed children keep their tokens (their resume reopened any revoke).
	// The renewer keeps every token alive during the grace.
	c.scheduleVaultRecoveryRevokes(ctx, resuming)
}

// isNativeRecord reports whether a recovered row is a native thread child — a
// Claude Code Task subagent recorded as a row of its own. The marker is the
// label the proxy writes and migration 0077 backfills; the record type carries
// no Native field, because a stored row's native-ness IS that label (both the
// upsert and the backfill write it, and nothing else does).
func isNativeRecord(rec childstore.ChildRecord) bool {
	return rec.Labels[labelNativeSubagent] != ""
}

// nativeRecoverySession builds a recovered native row's store entry: Native set
// so LiveDescendantCount keeps excluding it, and the status exactly as the row
// recorded it.
func nativeRecoverySession(rec childstore.ChildRecord) *childstore.Session {
	sess := childstore.SessionFromRecord(rec)
	sess.Native = true
	return sess
}

// recoverOne loads a single record into the store and decides whether to resume.
//
// It reports whether this boot KEEPS the child — it launched a resume, or pended
// one for the executor that will fire it. That is the only settled answer at this
// point: the store was just written with StatusExited for every row that is not
// native (the row is a placeholder until the resume takes over), so the
// reconcile that runs after the walk must be told which of those exits are real.
func (c *Controller) recoverOne(ctx context.Context, rec childstore.ChildRecord, live map[string]bool) bool {
	return c.recoverOneWithStop(ctx, rec, live, c.markRecoveryStopped)
}

func (c *Controller) recoverOneWithStop(ctx context.Context, rec childstore.ChildRecord, live map[string]bool, stopped func(childstore.ChildRecord)) (resuming bool) {
	// NATIVE FIRST, before any ownership, adoption, orphan-signal, lease or
	// executor logic: a native thread child is a Claude Code Task subagent that
	// runs inside its parent's process, so there is nothing here to run, resume,
	// adopt, lease or signal. Its row exists so the child survives a restart as a
	// row — the rail, rafiki list, spend and lineage all read it, and its
	// parent's exit and close reach it — so LOADING is the whole of recovery.
	//
	// Status comes from the row, unchanged: unlike every other recovered child
	// there is no in-memory process to reconcile against, and the row is what the
	// parent's own exit wrote (or, for a backfilled row, what migration 0077
	// derived from the parent's status). Native is set so LiveDescendantCount
	// keeps excluding it after a restart, exactly as it did before.
	if isNativeRecord(rec) {
		sess := nativeRecoverySession(rec)
		c.st.Insert(sess)
		slog.Debug("native subagent row loaded; it has no process to recover",
			"childId", rec.ChildID, "status", rec.Status)
		return false
	}

	// Signal a still-live orphan of THIS daemon's own past life: the row must
	// carry BOTH proofs. ns_token proves the recorded pid is in a namespace we
	// actually observe — without it, a stale row's pid number could name an
	// unrelated live process in our namespace and Kill(0) would bless the
	// wrong victim. daemon_id proves the child is OURS: daemon_id is pinned
	// across pod restarts, which is exactly why it works here — a restarted
	// daemon reclaims its own rows (see LeaseStore.Acquire's holder clause) and
	// a restarted pod's fresh namespace fails the ns_token half, so a pid
	// number that only coincidentally matches stays untouched. ns_token alone
	// cannot carry this: on darwin it is the machine's boot time (every daemon
	// on the machine agrees since boot) and in one Linux container every
	// daemon shares it, so without the daemon_id half every boot SIGTERMs
	// every other live daemon's children — a parallel-boot storm on a shared
	// database killed sibling daemons' live claude children mid-test, which is
	// what the child-token integration tests surfaced (their secret dies with
	// the child, by design, so the kill read as an authentication failure).
	// An unknown token never signals: a missed orphan is harmless, a wrong
	// signal kills a live process.
	if rec.PID > 0 && c.nsToken != "" && rec.NSToken == c.nsToken && rec.DaemonID == c.daemonID {
		if err := syscall.Kill(rec.PID, 0); err == nil {
			_ = syscall.Kill(rec.PID, syscall.SIGTERM)
			slog.Info("sigterm orphan", "childId", rec.ChildID, "pid", rec.PID)
		}
	}

	own := recoveryOwnership(rec, c.daemonID, live)
	if own == foreignLive {
		// Load it so `rafiki list` still shows it — we are declining to RUN
		// it, not hiding it. Then stop.
		//
		// What this saves is the ATTEMPT. Without it, every foreign live
		// child on every startup gets a full resumeWithAutoRecovery: an
		// engine build, a lease acquire, a goroutine holding a 60s context,
		// and a scary log line — all of it doomed. loadChildren lists the
		// WHOLE table (childstoredb's listSQL has no WHERE), so on a shared
		// database that is one doomed build per foreign child, every boot.
		//
		// Be precise about what it does NOT save, so nobody later "restores"
		// a protection that was never here. The inbox is already safe for a
		// foreign LIVE child by two independent mechanisms:
		// OnConversationResolved acquires the lease BEFORE calling
		// resetUnconfirmedOnOwnership, so a refused lease means the reset
		// never runs; and the holdsLease check further down gates
		// replayInbox. releaseInboxOnExit is likewise not a risk here — it
		// sits on the planStayExited branch, which a row reading as ALIVE
		// never reaches. This gate is defence in depth for the inbox, not
		// its primary guard.
		//
		// It IS a primary guard for the c.daemonID == "" case: there the
		// holdsLease gate is skipped entirely, and recoveryOwnership refuses
		// every claimed row instead.
		//
		// The pid was already left alone: the orphan signal above requires
		// ns_token AND rec.DaemonID == c.daemonID, and this row's daemon_id is
		// foreign — see the signal's comment for why ns_token alone cannot
		// carry that (on darwin it is the machine's boot time, so every
		// same-machine daemon matches).
		sess := childstore.SessionFromRecord(rec)
		sess.Status = protocol.StatusExited
		c.st.Insert(sess)
		slog.Debug("child owned by another live daemon; not recovering",
			"childId", rec.ChildID, "ownerDaemonId", rec.DaemonID)
		return false
	}
	// Adopting means the row becomes OURS on disk, not just in this scan —
	// see adoptOwnership for the close-gate bug this fixes.
	if own == foreignLapsed && c.children != nil && !c.adoptOwnership(&rec) {
		// A newer owner or lease won after List. Do not act on the stale row.
		sess := childstore.SessionFromRecord(rec)
		sess.Status = protocol.StatusExited
		c.st.Insert(sess)
		return false
	}
	if own == foreignLapsed && childstore.IsDaraja(rec.Labels) {
		c.tryDarajaNotice(rec.ChildID, rec.Labels[darajaNoticeLaunchLabel], "its remote launch is unverified after daemon ownership changed", inbox.LifecycleBoot, 2)
	}
	if claudeCompactionAvailable && rec.Kind == protocol.KindClaude && c.compactions != nil {
		if c.recoverClaudeCompaction(ctx, rec, own) {
			return true
		}
	}
	return c.recoverOrdinaryChild(ctx, rec, own, stopped)
}

// Ownership (including any adoption) is established before choosing this plan.
func (c *Controller) recoverOrdinaryChild(ctx context.Context, rec childstore.ChildRecord, own ownership, stopped func(childstore.ChildRecord)) bool {
	plan := recoveryAction(rec)
	switch plan {
	case planRebindUnbound:
		rec.Labels = stripStaleBindings(rec.Labels)
	case planResumeBound:
		rec.Labels = stripStaleWorkspace(rec.Labels)
	}

	sess := childstore.SessionFromRecord(rec)
	sess.Status = protocol.StatusExited
	sess.RecoveryPlaceholder = plan != planStayExited
	c.st.Insert(sess)

	if plan == planStayExited {
		// An admitted operation on a row the ordinary recovery policy won't
		// launch must still terminate; leave it failed for an explicit Resume.
		claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if c.spawnClaims.tryClaimStopped(rec.ChildID) {
			admitted, _ := c.checkRecoveryCompaction(claimCtx, rec.ChildID)
			if admitted {
				c.kickCompaction(rec.ChildID)
			}
			c.spawnClaims.release(rec.ChildID)
		}
		cancel()
		if own == foreignLapsed {
			// A terminal row from a dead daemon still classifies foreignLapsed —
			// that names who wrote the row, not what happens to it. It is loaded
			// as exited and never runs, so it must not log at Info: a closed
			// child's surviving row otherwise reads as "your agent restarted".
			// The observable resume is the Info pair below.
			slog.Debug("foreign lapsed row is terminal; loaded as exited, not resumed",
				"childId", rec.ChildID, "previousDaemonId", rec.DaemonID)
		}
		if shouldAutoResume(rec) {
			slog.Info("child not auto-resumed: pinned workspace cannot change machines",
				"childId", rec.ChildID, "workspaceMode", rec.WorkspaceMode)
		}
		// NOT a drop. Final review corrected this: the rationale that used to
		// justify one ("no turn to inject into and there will not be one")
		// described a branch recoveryAction no longer produces — a pinned
		// child whose executor comes back CAN be resumed later (manually,
		// via `rafiki resume`), and that resume's own idle transition drives
		// the ordinary idle drain. Recovery-stays-exited is just an exit that
		// already happened, on a daemon that never attempted to run it, and
		// this phase's rule is exit RESETS — the same treatment
		// handleChildExit gives a real exit. A `Drop` is terminal with no
		// repair; a later resume's idle drain can only ever redeliver rows
		// that are 'pending', not 'sent', so without this reset a manual
		// resume of a never-auto-resumed child would silently never see rows
		// left 'sent' by whichever daemon incarnation last wrote them. Forget
		// remains the only drop.
		//
		// No ownership gate needed here, unlike Forget's: shouldAutoResume
		// returning false for THIS row already means it reads as
		// exited/shutting_down (or non-fundi) — a currently-live child under
		// another daemon would read as non-terminal and take the resume path
		// instead, never this one. A Reset is also idempotent and merely
		// un-hides pending work; it cannot cause the duplicate-delivery
		// hazard a Reset that runs AFTER a resume's idle transition can (see
		// resetUnconfirmedOnOwnership's doc comment) because nothing here
		// delivers anything, and there is no engine running yet to race.
		c.releaseInboxOnExit(rec.ChildID)
		stopped(rec)
		return false
	}

	// The lease is acquired at engine build, not here. Two acquisition sites
	// would mint two tokens for one conversation and the second would silently
	// invalidate the first, leaving the tracked lease holding a token no write
	// carries. resumeWithAutoRecovery is SUPPOSED to surface the refusal when
	// another daemon holds it, but a success return here does not by itself
	// prove that happened — see the holdsLease check below.
	if own == foreignLapsed {
		slog.Info("adopting child from a daemon whose lease has lapsed",
			"childId", rec.ChildID, "previousDaemonId", rec.DaemonID)
	}
	// The resume launch — now, or pended for the executor-connect sweep — and
	// the per-kind resume shape live in pending_resume.go. Its answer is ours:
	// it declines a claude row it cannot prove is ours, and that row's threads
	// ended with it.
	if c.launchRecoveryResume(rec, own) {
		return true
	}
	c.clearRecoveryPlaceholder(rec.ChildID)
	stopped(rec)
	return false
}

// adoptOwnership transfers a foreign-lapsed row to this daemon.
//
// Classification alone changed nothing on disk, and that was the bug: the row
// kept its original daemon_id and rafiki/daemon label, so every later boot
// re-adopted it — and, the part that mattered, Close's ownsChildRow gate read
// the stale label and silently skipped every delete while still reporting
// success. A child closed on a daemon that never re-persisted it — any exited
// child after a redeploy — could never be closed away: close, restart, it
// shows up in the boot scan again, forever.
//
// The stamp moves BOTH fields the two ownership gates read — the daemon_id
// column (recoveryOwnership) and the rafiki/daemon label (ownsChildRow, via
// the local placeholder set below). Moving only one would leave the gates
// disagreeing, which is the failure this replaces. status and ns_token stay
// untouched — see the childstoredb adoptSQL comment for why.
//
// Best-effort by design: a failed stamp costs a warn and the row is
// re-adopted on the next boot. It must never block the resume that may
// follow, and it must never fail the boot.
func (c *Controller) adoptOwnership(rec *childstore.ChildRecord) bool {
	if c.daemonID == "" {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	if observed, ok := c.children.(interface {
		AdoptObservedOwnership(context.Context, childstore.ChildRecord, string) (time.Time, error)
	}); ok {
		var updated time.Time
		updated, err = observed.AdoptObservedOwnership(ctx, *rec, c.daemonID)
		if err == nil {
			if updated.IsZero() {
				return false
			}
			rec.UpdatedAt, rec.DaemonID = updated, c.daemonID
		}
	} else {
		err = c.children.AdoptOwnership(ctx, rec.ChildID, c.daemonID)
	}
	if err != nil {
		slog.Warn("adopt: stamp ownership on foreign-lapsed row",
			"childId", rec.ChildID, "previousDaemonId", rec.DaemonID, "error", err)
		return true // Preserve best-effort adoption; a stale exit write cannot win.
	}
	if rec.Labels == nil {
		rec.Labels = make(map[string]string, 1)
	}
	// The local placeholder must carry the new label too: Close reads the
	// local snapshot, not the row.
	rec.Labels["rafiki/daemon"] = c.daemonID
	return true
}
