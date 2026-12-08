package main

import (
	"context"
	"fmt"
	"math"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// SetChildBudget applies a partial budget change to childID. It is the single
// authority point for this whole feature: every caller (controllerSpawner
// .SetBudget, which backs the agent_set_budget tool, and connectLifecycle
// .SetBudget for a per-child credential) goes through this method rather than
// writing childstore directly.
//
// callerChildID must be childID's DIRECT parent per stored lineage
// (childstore.Store.ParentOf) — never trusted from an argument, matching how
// every AgentSpawner-backed verb reads stored state for authority rather
// than an argument (see controllerSpawner in agent_spawner.go). This is
// STRICTER than that file's authorize() helper, which permits ANY
// descendant (used by View/Send/Kill): a coordinator may change the budget
// only of a child it spawned itself, never a grandchild — that must go
// through the intermediate agent instead. A child is never its own direct
// parent, so this same check also makes self-mutation impossible with no
// separate special case.
//
// A raise (newCap > oldCap, or newCap == 0 meaning "make unlimited" when
// oldCap was finite) is checked against the CALLER's own remaining budget —
// the same arithmetic checkBudget (limits.go) already applies to a fresh
// spawn's grant, since the caller cannot hand out more room than it itself
// has left. A lower has no check at all: a coordinator may always tighten
// its own grant, and if the new cap already sits below current spend, the
// next budget sweep (or the child's own live cost guardrail) breaches
// it normally, so no special case is needed here for that. Both checks apply
// only when the change carries a max_cost; a max_children-only change moves
// no money.
//
// There is no capacity check on max_children. A cap bounds the agent's OWN
// spawns: checkConcurrency consults the immediate spawner's stored cap and
// nothing else, and a spawn applies no ancestor-room clamp either
// (grantedChildren), so a raised child can grow its parent's subtree past the
// parent's cap. That is the same property a spawn-time grant already has.
//
// Authority is checked per call, not held as a lock: a parent agent can raise
// its DIRECT child's max_children back after an operator lowered it (for
// example from 0 to any value), with no bound.
func (c *Controller) SetChildBudget(ctx context.Context, callerChildID, childID string, change protocol.BudgetChange) error {
	if err := validateBudgetChange(change); err != nil {
		return err
	}

	parentOfTarget, ok := c.st.ParentOf(childID)
	if !ok || parentOfTarget != callerChildID {
		return fmt.Errorf(
			"agent %s is not a child you spawned directly; you may only change the budget of your own direct children, not a grandchild or another agent's child. Use agent_list to see your subtree",
			childID)
	}

	target, ok := c.st.Get(childID)
	if !ok {
		return fmt.Errorf("agent %s is not registered", childID)
	}

	if change.MaxCost != nil {
		if delta := budgetRaiseDelta(target.MaxCost, *change.MaxCost); delta > 0 {
			caller, ok := c.st.Get(callerChildID)
			if !ok {
				return fmt.Errorf("agent %s is not registered", callerChildID)
			}
			if caller.MaxCost > 0 {
				qctx, cancel := context.WithTimeout(ctx, budgetQueryTimeout)
				spent, err := c.subtreeSpend(qctx, callerChildID)
				cancel()
				if err != nil {
					return limitError(
						"set budget refused: you have a $%.2f budget and your own spend could not be read (%v). A budget that cannot be checked is not enforced, so this fails closed",
						caller.MaxCost, err)
				}
				remaining := caller.MaxCost - spent
				if delta > remaining {
					return limitError(
						"set budget refused: you asked to raise %s's budget by $%.2f but only $%.2f of your own $%.2f budget remains (already spent: $%.2f). Raise it by at most the remainder",
						childID, delta, remaining, caller.MaxCost, spent)
				}
			}
		}
	}

	return c.applyBudgetChange(childID, change)
}

// validateBudgetChange refuses a change that names no field and any value that
// cannot be stored. Both entry points call it FIRST, before any lookup or
// write, so a refused change never half-applies.
func validateBudgetChange(change protocol.BudgetChange) error {
	if change.MaxCost == nil && change.MaxChildren == nil {
		return limitError("set budget refused: pass max_cost, max_children or both")
	}
	if change.MaxCost != nil {
		maxCost := *change.MaxCost
		if maxCost < 0 || math.IsNaN(maxCost) || math.IsInf(maxCost, 0) {
			return limitError(
				"set budget refused: max-cost cannot be negative or non-finite (asked for %v). Pass 0 to make it unlimited, or a positive amount",
				maxCost)
		}
	}
	if change.MaxChildren != nil && *change.MaxChildren < 0 {
		return limitError(
			"set budget refused: max_children cannot be negative (asked for %d). Pass 0 to stop the agent spawning, or a positive count",
			*change.MaxChildren)
	}
	// The stored column is a 32-bit int, and the tool path decodes into a
	// plain int, so a value above MaxInt32 is refused here rather than
	// failing when the row is persisted.
	if change.MaxChildren != nil && *change.MaxChildren > math.MaxInt32 {
		return limitError(
			"set budget refused: max_children cannot exceed %d (asked for %d)",
			math.MaxInt32, *change.MaxChildren)
	}
	return nil
}

// applyBudgetChange performs the write side of a budget mutation, shared by
// SetChildBudget (agent-facing, lineage-gated) and SetChildBudgetAsOperator
// (operator-facing, no lineage/remaining-budget check). Both callers have
// already validated the change and resolved childID to exist by the time this
// runs.
//
// Every side effect below is about COST: the breach set, the display state's
// budget reason, the held wakes and the resume notice. A max_children-only
// change moves no money, so it writes the row and stops there.
func (c *Controller) applyBudgetChange(childID string, change protocol.BudgetChange) error {
	var wasBreached bool
	if change.MaxCost != nil {
		wasBreached = c.budgetBreached(childID)
	}
	if err := c.st.SetBudget(childID, change.MaxCost, change.MaxChildren); err != nil {
		return fmt.Errorf("set budget: %w", err)
	}
	if change.MaxCost == nil {
		return nil
	}
	c.breaches.clear(childID)
	// The node is no longer halted by its own cap: recompute its display state.
	c.refreshDisplayState(childID)

	if wasBreached {
		// Held wakes first, so the raise notice queues behind what the child
		// missed rather than ahead of it.
		c.releaseHeldInbox(childID)
		c.notifyBudgetRaised(childID, *change.MaxCost)
		// The tree is no longer halted: deliver the fires that were held while
		// it was over budget, one fragment per job.
		c.releaseHeldSchedules(childID)
	}
	return nil
}

// SetChildBudgetAsOperator applies a partial budget change to childID with
// OPERATOR authority: no lineage check (any child, at any depth, may be
// targeted, since this backs the Connect SetBudget RPC, a control-plane
// verb, not an agent-facing tool) and no remaining-budget check (an operator
// is not spending out of a parent's grant, so there is nothing to check the
// raise against). Only the shared change validation applies.
func (c *Controller) SetChildBudgetAsOperator(ctx context.Context, childID string, change protocol.BudgetChange) error {
	if err := validateBudgetChange(change); err != nil {
		return err
	}
	if _, ok := c.st.Get(childID); !ok {
		return &connectapi.ControllerError{
			Code:    protocol.ErrNotFound,
			Message: fmt.Sprintf("agent %s is not registered", childID),
		}
	}
	return c.applyBudgetChange(childID, change)
}

// budgetRaiseDelta returns how much MORE room newCap grants over oldCap.
// Zero or negative means newCap is a lower or a no-op, and callers must
// treat that as "no check needed." newCap == 0 (unlimited) when oldCap was
// finite is treated as an unbounded raise (+Inf) — granting no limit at all
// cannot be expressed as a finite delta, and it must never be free just
// because 0 is small as a number.
func budgetRaiseDelta(oldCap, newCap float64) float64 {
	if newCap == 0 && oldCap != 0 {
		return math.Inf(1)
	}
	return newCap - oldCap
}

// notifyBudgetRaised tells every live member of childID's OWN subtree
// (childID itself plus its descendants — exactly the set applyBudgetBreach
// steered when it blocked them, cmd/rafikid/budget_sweep.go) that the budget
// was raised and it may resume. Only ever called when childID was actually
// marked breached; a proactive raise on a child that was never stuck needs
// no such message and would just be noise.
func (c *Controller) notifyBudgetRaised(childID string, newCap float64) {
	if c.evbuf == nil {
		return
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return
	}
	capStr := "unlimited"
	if newCap > 0 {
		capStr = fmt.Sprintf("$%.2f", newCap)
	}
	msg := fmt.Sprintf(
		"Your budget was raised to %s by your coordinator. You may resume; unblock any tasks you need with task_update.",
		capStr)
	members := append([]childstore.Snapshot{snap}, c.st.Descendants(childID)...)
	for _, m := range members {
		if m.Status == protocol.StatusExited {
			continue
		}
		c.evbuf.PushSteer(m.ChildID, string(inject.KindBudget), msg)
	}
}
