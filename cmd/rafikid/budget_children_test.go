package main

import (
	"context"
	"errors"
	"testing"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// A max_children-only change is not a cost event: the stored cost stays, and a
// child already marked over budget stays marked, because nothing about its
// money moved.
func TestSetChildBudgetMaxChildrenOnlyKeepsCost(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3) // c_d0 -> c_d1
	_ = c.st.Update("c_d1", func(s *childstore.Session) {
		s.MaxCost = 10.00
		s.MaxChildren = 4
	})
	c.breaches.mark("c_d1")

	ck.NoError(c.SetChildBudget(context.Background(), "c_d0", "c_d1", maxChildrenChange(2)), "SetChildBudget(max_children only)")
	snap, _ := c.st.Get("c_d1")
	ck.Eq(10.00, snap.MaxCost, "MaxCost must survive a children-only change")
	ck.Eq(2, snap.MaxChildren, "MaxChildren")
	ck.True(c.breaches.has("c_d1"), "a children-only change must not clear a cost breach")
}

func TestSetChildBudgetCostOnlyKeepsMaxChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3)
	_ = c.st.Update("c_d1", func(s *childstore.Session) {
		s.MaxCost = 10.00
		s.MaxChildren = 7
	})

	ck.NoError(c.SetChildBudget(context.Background(), "c_d0", "c_d1", maxCostChange(3.00)), "SetChildBudget(max_cost only)")
	snap, _ := c.st.Get("c_d1")
	ck.Eq(3.00, snap.MaxCost, "MaxCost")
	ck.Eq(7, snap.MaxChildren, "MaxChildren must survive a cost-only change")
}

// Validation runs before any lookup or write, so a change that names one valid
// field and one invalid one applies NOTHING.
func TestSetChildBudgetRefusalAppliesNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3)
	_ = c.st.Update("c_d1", func(s *childstore.Session) {
		s.MaxCost = 10.00
		s.MaxChildren = 4
	})

	badCost, badChildren := 1.00, -2
	err := c.SetChildBudget(context.Background(), "c_d0", "c_d1",
		protocol.BudgetChange{MaxCost: &badCost, MaxChildren: &badChildren})
	ck.Require().Error(err, "a negative max_children must refuse the whole change")
	ck.StrContains(err.Error(), "max_children", "refusal must name the field: %v", err)

	snap, _ := c.st.Get("c_d1")
	ck.Eq(10.00, snap.MaxCost, "the valid half must NOT have been applied")
	ck.Eq(4, snap.MaxChildren, "the refused field must be untouched")
}

func TestSetChildBudgetEmptyChangeRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3)

	empty := protocol.BudgetChange{}
	for name, err := range map[string]error{
		"SetChildBudget":           c.SetChildBudget(context.Background(), "c_d0", "c_d1", empty),
		"SetChildBudgetAsOperator": c.SetChildBudgetAsOperator(context.Background(), "c_d1", empty),
	} {
		ck.Require().Error(err, "%s must refuse a change that names no field", name)
		ck.StrContains(err.Error(), "pass max_cost, max_children or both", "%s refusal: %v", name, err)
		var ce *connectapi.ControllerError
		ck.Require().True(errors.As(err, &ce), "%s refusal must be a *connectapi.ControllerError: %v", name, err)
		ck.Eq(protocol.ErrInvalidArgs, ce.Code, "%s refusal code", name)
	}
}

// The operator can stop a child spawning and later re-grant room; the spawn
// gate reads the stored row, so no cache needs refreshing.
func TestSetChildBudgetAsOperatorZeroChildrenBlocksSpawn(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3) // c_d0, MaxChildren 4
	ctx := context.Background()

	ck.NoError(c.SetChildBudgetAsOperator(ctx, "c_d0", maxChildrenChange(0)), "set max_children 0")
	ck.Require().Error(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"a zero cap must refuse the next spawn")

	ck.NoError(c.SetChildBudgetAsOperator(ctx, "c_d0", maxChildrenChange(3)), "raise max_children to 3")
	ck.NoError(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"one live descendant under a cap of 3 must be admitted")

	insertChild(c, "c_w1", "c_d0", "c_d0", protocol.StatusIdle)
	ck.NoError(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"a single live descendant is still under the cap of 3")
}

// Lowering the cap below the current live count kills nothing and refuses only
// the NEXT spawn, with the transient at_capacity code a client can retry on.
func TestSetChildBudgetLoweringBelowLiveCountOnlyRefusesNextSpawn(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3) // c_d0, MaxChildren 4
	insertChild(c, "c_w1", "c_d0", "c_d0", protocol.StatusIdle)
	insertChild(c, "c_w2", "c_d0", "c_d0", protocol.StatusIdle)

	ck.NoError(c.SetChildBudgetAsOperator(context.Background(), "c_d0", maxChildrenChange(1)), "lower to 1 with 2 live")

	ck.Eq(protocol.StatusIdle, func() protocol.Status {
		snap, _ := c.st.Get("c_w1")
		return snap.Status
	}(), "lowering the cap must not kill or stop c_w1")
	ck.Eq(protocol.StatusIdle, func() protocol.Status {
		snap, _ := c.st.Get("c_w2")
		return snap.Status
	}(), "lowering the cap must not kill or stop c_w2")

	err := c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"})
	ck.Require().Error(err, "the next spawn must be refused")
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "refusal must be a *connectapi.ControllerError: %v", err)
	ck.Eq(protocol.ErrAtCapacity, ce.Code, "a live-cap refusal is transient, so it must answer at_capacity")
}

// There is no capacity check on a child caller's max_children raise: the
// caller's own gate counts every live descendant of the caller, so the room a
// child gains is room the caller already accounts for.
func TestSetChildBudgetChildCallerMayRaiseChildrenWithoutCapacityCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3) // c_d0 -> c_d1
	_ = c.st.Update("c_d0", func(s *childstore.Session) { s.MaxChildren = 2 })

	ck.NoError(c.SetChildBudget(context.Background(), "c_d0", "c_d1", maxChildrenChange(50)),
		"a child caller may raise its own child's cap with no capacity check")

	snap, _ := c.st.Get("c_d1")
	ck.Eq(50, snap.MaxChildren, "c_d1.MaxChildren")

	// The caller's own cap is untouched: one live descendant is under 2.
	ck.NoError(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"the caller's own gate must still admit a spawn under its cap")
	insertChild(c, "c_w1", "c_d0", "c_d0", protocol.StatusIdle)
	ck.Require().Error(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"the caller's own cap of 2 must still refuse a third live descendant")
}
