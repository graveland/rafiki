package main

import (
	"context"
	"errors"
	"math"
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
// gate reads the stored row, so no cache needs refreshing. The raise is pinned
// in both directions: it admits a spawn a no-op raise would refuse, and it
// stops admitting at exactly 3, so it cannot be a silent "unlimited" either.
func TestSetChildBudgetAsOperatorZeroChildrenBlocksSpawn(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3) // c_d0, MaxChildren 4
	ctx := context.Background()

	ck.NoError(c.SetChildBudgetAsOperator(ctx, "c_d0", maxChildrenChange(0)), "set max_children 0")
	ck.Require().Error(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"a zero cap must refuse the next spawn")

	ck.NoError(c.SetChildBudgetAsOperator(ctx, "c_d0", maxChildrenChange(3)), "raise max_children to 3")
	ck.NoError(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"the raised cap must admit a spawn; a no-op raise would still refuse here")

	insertChild(c, "c_w1", "c_d0", "c_d0", protocol.StatusIdle)
	insertChild(c, "c_w2", "c_d0", "c_d0", protocol.StatusIdle)
	ck.NoError(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"}),
		"two live descendants are still under the cap of 3")

	insertChild(c, "c_w3", "c_d0", "c_d0", protocol.StatusIdle)
	err := c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"})
	ck.Require().Error(err, "the fourth spawn must be refused: the cap is 3, not unlimited")
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "refusal must be a *connectapi.ControllerError: %v", err)
	ck.Eq(protocol.ErrAtCapacity, ce.Code, "a live-cap refusal is transient, so it must answer at_capacity")
}

// A max_children above the int32 the column stores is refused before any
// lookup or write, from both entry points.
func TestSetChildBudgetRefusesMaxChildrenBeyondInt32(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3) // c_d0 -> c_d1
	_ = c.st.Update("c_d1", func(s *childstore.Session) { s.MaxChildren = 4 })
	tooMany := int(math.MaxInt32) + 1

	for name, err := range map[string]error{
		"SetChildBudget":           c.SetChildBudget(context.Background(), "c_d0", "c_d1", maxChildrenChange(tooMany)),
		"SetChildBudgetAsOperator": c.SetChildBudgetAsOperator(context.Background(), "c_d1", maxChildrenChange(tooMany)),
	} {
		ck.Require().Error(err, "%s must refuse a max_children above MaxInt32", name)
		ck.StrContains(err.Error(), "2147483647", "%s refusal must name the int32 limit: %v", name, err)
		var ce *connectapi.ControllerError
		ck.Require().True(errors.As(err, &ce), "%s refusal must be a *connectapi.ControllerError: %v", name, err)
		ck.Eq(protocol.ErrInvalidArgs, ce.Code, "%s refusal code", name)
	}

	snap, _ := c.st.Get("c_d1")
	ck.Eq(4, snap.MaxChildren, "a refused change must leave the stored row untouched")
}

// There is no capacity check on a child caller's max_children raise: a cap
// bounds the agent's OWN spawns, so the raised child may grow the caller's
// subtree past the caller's cap, while the caller's own gate still refuses.
func TestSetChildBudgetRaisedChildSpawnsPastTheCallersCap(t *testing.T) {
	ck := assert.NewAborting(t)
	c := limitsFixture(t, 3, 3) // c_d0 -> c_d1
	_ = c.st.Update("c_d0", func(s *childstore.Session) { s.MaxChildren = 2 })

	ck.NoError(c.SetChildBudget(context.Background(), "c_d0", "c_d1", maxChildrenChange(50)),
		"the caller may raise its own child's cap with no capacity check")

	// Three live workers under c_d1 put c_d0's own subtree at 4 live
	// descendants, well past its cap of 2.
	for _, id := range []string{"c_w1", "c_w2", "c_w3"} {
		insertChild(c, id, "c_d1", "c_d0", protocol.StatusIdle)
	}
	ck.Eq(4, c.st.LiveDescendantCount("c_d0"), "test setup: c_d0's subtree must exceed its cap")

	ck.NoError(c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d1"}),
		"c_d1's own cap of 50 admits another spawn, even though c_d0's subtree is over c_d0's cap")

	err := c.checkConcurrency(protocol.SpawnRequest{ParentChildID: "c_d0"})
	ck.Require().Error(err, "c_d0's own next spawn must still be refused at its cap")
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "refusal must be a *connectapi.ControllerError: %v", err)
	ck.Eq(protocol.ErrAtCapacity, ce.Code, "c_d0's own refusal is the transient live-cap code")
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

// There is no capacity check on a child caller's max_children raise: a cap
// bounds the agent's OWN spawns, so the caller's gate is about its own spawns
// and is untouched by the room its child gains. That child can then grow the
// caller's subtree past the caller's cap, which
// TestSetChildBudgetRaisedChildSpawnsPastTheCallersCap pins.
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
