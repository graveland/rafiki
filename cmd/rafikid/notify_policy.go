// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// wakesSpawner reports whether a TURN-END settle of a child should reach its
// spawner, on the notify policy alone. A child on the default policy always
// wakes it. A quiet child (protocol.NotifyResult) wakes it only when the turn
// left something the spawner must act on (actionableSettle): a recorded
// result, a question the child asked or revised since its last settle
// (newQuestion), a turn error, or the child's own budget cap being breached.
// Exit and failure settles do not go through this.
//
// newQuestion is a fact about the TURN, not about the row: an open question that
// is still open wakes nobody on the next settle, which is what keeps a quiet
// spawner asleep while it thinks (see Controller.askedSinceSettle).
//
// This function is the POLICY half only: notifyTurnEnd adds one more reason to
// drop a settle under either policy — a child waiting on its own background job
// or children has not settled — and reads those facts there, not through this
// signature.
func wakesSpawner(snap childstore.Snapshot, turnFailed, ownCapBreached, newQuestion bool) bool {
	if snap.NotifyPolicy != protocol.NotifyResult {
		return true
	}
	return actionableSettle(snap, turnFailed, ownCapBreached, newQuestion)
}

// actionableSettle reports whether a turn left something its spawner must act
// on: a recorded result, a new or revised question, a turn error, an unclean
// turn outcome, or a breach of the child's own budget cap. It is the one place
// that set is defined; wakesSpawner and notifyTurnEnd's waiting rule
// both read it, so they cannot drift.
func actionableSettle(snap childstore.Snapshot, turnFailed, ownCapBreached, newQuestion bool) bool {
	return snap.Result != "" || newQuestion || snap.LastTurnError != "" || turnFailed || ownCapBreached
}

// noteQuestionAsked records that childID asked or revised a question since its
// last turn-end settle, so the settle that follows can wake a quiet spawner.
// A named user's writes never reach here (requireAsker refuses them), and the
// caller passes the COMMITTED record's asker, never a request field.
func (c *Controller) noteQuestionAsked(childID string) {
	if childID == "" {
		return
	}
	c.questionAskedMu.Lock()
	defer c.questionAskedMu.Unlock()
	if c.askedSinceSettle == nil {
		c.askedSinceSettle = make(map[string]bool)
	}
	c.askedSinceSettle[childID] = true
}

// takeQuestionAsked consumes childID's pending entry: the settle that reports a
// question is the only one that should see it.
func (c *Controller) takeQuestionAsked(childID string) bool {
	c.questionAskedMu.Lock()
	defer c.questionAskedMu.Unlock()
	asked := c.askedSinceSettle[childID]
	delete(c.askedSinceSettle, childID)
	return asked
}

// uncleanPending reports whether childID's stored turn outcome is unclean,
// without consuming it: settleReason takes it afterwards.
func (s *turnOutcomeStore) uncleanPending(childID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.m[childID]
	return ok && !o.Clean
}

// maxWakeChain bounds awaitsChildWake's descent, so a cycle in parent labels
// terminates.
const maxWakeChain = 64

// awaitsChildWake reports whether a direct child of childID is certain to start
// another turn of childID. It must not count a child that can stop silently: the
// caller withholds childID's settle on the strength of this answer, and nobody
// would ever wake either of them.
//
// A script's exit always wakes its parent. A fundi or claude child wakes it on
// turn end only under the default notify policy, and will reach a turn end if it
// is working, or is idle and itself waiting on a job or a child. A native
// subagent has no settle of its own, and a budget-halted child runs no turn.
func (c *Controller) awaitsChildWake(childID string, depth int) bool {
	if depth == 0 {
		return false
	}
	for _, kid := range c.st.List() {
		if parent, _ := c.st.ParentOf(kid.ChildID); parent != childID {
			continue
		}
		if kid.Native || kid.Status == protocol.StatusExited {
			continue
		}
		if childstore.IsDaraja(kid.Labels) {
			if _, ok := c.lifecycleParent(kid); !ok {
				continue
			}
		}
		if kid.Kind == protocol.KindScript {
			return true
		}
		if kid.NotifyPolicy == protocol.NotifyResult {
			continue
		}
		if _, halted := c.budgetHalted(kid.ChildID); halted {
			continue
		}
		if kid.Status != protocol.StatusIdle || c.runningJobsFor(kid.ChildID) > 0 ||
			c.awaitsChildWake(kid.ChildID, depth-1) {
			return true
		}
	}
	return false
}

// notifyTurnEnd is the turn-end settle: the same fan-out as notifySubagentSettled,
// dropped for a quiet child that left nothing for its spawner, AND for any
// child (either policy) that ended its turn while a background job it started
// is still running or one of its children is going to wake it. That child is
// waiting, not settled: the job's exit notice or the child's settle starts its
// next turn, and THAT turn's settle is the one the spawner needs — notifying
// here wakes the spawner (steering it, if it is mid-turn) just to watch the
// child wait. A waiting child that left something actionable (actionableSettle)
// still wakes its spawner under either policy. An open schedule or queued
// events do not count.
//
// checkTaskResidue still runs on a dropped settle (it nudges the child itself).
func (c *Controller) notifyTurnEnd(childID string) {
	// Taken before the row read, so the mark belongs to THIS settle and can
	// never leak into a later one. A settle that carries it is never dropped
	// (wakesSpawner returns true on newQuestion), so the wake it was recorded
	// for is the wake it gets.
	newQuestion := c.takeQuestionAsked(childID)
	snap, ok := c.st.Get(childID)
	if ok {
		unclean := c.turnOutcomes.uncleanPending(childID)
		capped := c.breaches.has(childID)
		actionable := actionableSettle(snap, unclean, capped, newQuestion)
		wake := wakesSpawner(snap, unclean, capped, newQuestion)
		// Waiting on its own background job or children is not settled (see the
		// doc comment): treat it like a quiet turn end under either policy.
		waitingOnJob := c.runningJobsFor(childID) > 0
		waitingOnChildren := c.awaitsChildWake(childID, maxWakeChain)
		if (waitingOnJob || waitingOnChildren) && !actionable {
			wake = false
		}
		if !wake {
			// The spawner watches results, so this turn is invisible to it: to the
			// operator that looks exactly like work still in progress. Name the child
			// in the log so the silence has somewhere to show up.
			slog.Info("agent turn ended without a result; the spawner is not woken",
				"childId", childID, "name", snap.Name,
				"waitingOnJob", waitingOnJob, "waitingOnChildren", waitingOnChildren)
			c.turnOutcomes.take(childID)
			c.checkTaskResidue(childID)
			return
		}
	}
	c.notifySubagentSettled(childID, c.settleReason(childID), "", "")
}
