// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"math"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// budgetRequest builds a SetBudgetRequest with the optional fields the caller
// names, since both are presence-tracked pointers on the wire.
func budgetRequest(childID string, maxCost *float64, maxChildren *int32) *rafikiv1.SetBudgetRequest {
	return &rafikiv1.SetBudgetRequest{ChildId: childID, MaxCost: maxCost, MaxChildren: maxChildren}
}

func i32p(v int32) *int32 { return &v }

func TestSetBudgetPassesFieldsThrough(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetBudget(context.Background(), connect.NewRequest(
		budgetRequest("c_target", f64p(12.50), nil)))
	assert.NewAborting(t).NoError(err, "SetBudget")
	if f.budgetChildID != "c_target" || f.budgetChange.MaxCost == nil || *f.budgetChange.MaxCost != 12.50 {
		t.Fatalf("lifecycle got childID=%q change=%+v, want c_target/max_cost 12.50", f.budgetChildID, f.budgetChange)
	}
	if f.budgetChange.MaxChildren != nil {
		t.Fatalf("an omitted max_children must stay nil, got %d", *f.budgetChange.MaxChildren)
	}
	if resp.Msg.GetChildId() != "c_target" || resp.Msg.GetMaxCost() != 12.50 {
		t.Fatalf("response = %+v, want echoed child_id/max_cost", resp.Msg)
	}
}

func TestSetBudgetZeroAccepted(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetBudget(context.Background(), connect.NewRequest(
		budgetRequest("c_target", f64p(0), nil)))
	assert.NewAborting(t).NoError(err, "SetBudget(0)")
	if f.budgetChildID != "c_target" || f.budgetChange.MaxCost == nil || *f.budgetChange.MaxCost != 0 {
		t.Fatalf("lifecycle got childID=%q change=%+v, want c_target/0", f.budgetChildID, f.budgetChange)
	}
	if resp.Msg.MaxCost == nil || resp.Msg.GetMaxCost() != 0 {
		t.Fatalf("response = %+v, want an echoed max_cost of 0", resp.Msg)
	}
}

// A request that carries neither field is a client bug, not a no-op: there is
// nothing to change, and answering OK would hide it.
func TestSetBudgetRequiresAChange(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("c_target", nil, nil)))
	assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	if f.budgetCalls != 0 {
		t.Fatalf("a request with no field reached the lifecycle %d time(s)", f.budgetCalls)
	}
}

func TestSetBudgetMaxChildrenOnlyLeavesCostNil(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetBudget(context.Background(), connect.NewRequest(
		budgetRequest("c_target", nil, i32p(3))))
	assert.NewAborting(t).NoError(err, "SetBudget")
	if f.budgetChange.MaxCost != nil {
		t.Fatalf("max_cost must stay nil on a children-only change, got %v", *f.budgetChange.MaxCost)
	}
	if f.budgetChange.MaxChildren == nil || *f.budgetChange.MaxChildren != 3 {
		t.Fatalf("lifecycle got max_children %v, want 3", f.budgetChange.MaxChildren)
	}
	if resp.Msg.MaxChildren == nil || resp.Msg.GetMaxChildren() != 3 {
		t.Fatalf("response = %+v, want an echoed max_children of 3", resp.Msg)
	}
	if resp.Msg.MaxCost != nil {
		t.Fatalf("response must not echo a max_cost the request never carried, got %v", *resp.Msg.MaxCost)
	}
}

// An explicit 0 max_cost means "unlimited", so presence must survive: the
// lifecycle has to see a non-nil pointer to 0, not nil.
func TestSetBudgetExplicitZeroCostIsForwarded(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(
		budgetRequest("c_target", f64p(0), nil)))
	assert.NewAborting(t).NoError(err, "SetBudget")
	if f.budgetChange.MaxCost == nil {
		t.Fatal("an explicit max_cost of 0 must reach the lifecycle as non-nil")
	}
	if *f.budgetChange.MaxCost != 0 {
		t.Fatalf("max_cost = %v, want 0", *f.budgetChange.MaxCost)
	}
}

func TestSetBudgetNegativeMaxChildrenIsInvalidArgument(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(
		budgetRequest("c_target", nil, i32p(-1))))
	assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	if f.budgetCalls != 0 {
		t.Fatalf("a negative max_children reached the lifecycle %d time(s)", f.budgetCalls)
	}
}

// The response echoes exactly the fields the request carried: a client that
// sent only max_cost must not be told max_children is now 0 (which would read
// as "may not spawn").
func TestSetBudgetResponseEchoesOnlyCarriedFields(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetBudget(context.Background(), connect.NewRequest(
		budgetRequest("c_target", f64p(7.5), nil)))
	assert.NewAborting(t).NoError(err, "SetBudget")
	if resp.Msg.MaxCost == nil || *resp.Msg.MaxCost != 7.5 {
		t.Fatalf("response max_cost = %v, want 7.5", resp.Msg.MaxCost)
	}
	if resp.Msg.MaxChildren != nil {
		t.Fatalf("response must not echo a max_children the request never carried, got %d", *resp.Msg.MaxChildren)
	}
}

func TestSetBudgetRequiresChildID(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("", f64p(5), nil)))
	assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
}

func TestSetBudgetWithoutLifecycleFailsClosed(t *testing.T) {
	s := connectapi.NewServer(nil)
	_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("c_x", f64p(5), nil)))
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
}

func TestSetBudgetNegativeBecomesInvalidArgument(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	for _, badCost := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("c_x", f64p(badCost), nil)))
		assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "badCost %v: code = %v, want InvalidArgument", badCost, connect.CodeOf(err))
	}
	if f.budgetCalls != 0 {
		t.Fatalf("a negative or non-finite max_cost reached the lifecycle %d time(s)", f.budgetCalls)
	}
}

func TestSetBudgetNotFoundBecomesNotFound(t *testing.T) {
	c := assert.NewAborting(t)
	authoredMsg := "agent c_x is not registered"
	f := &fakeLifecycle{budgetErr: &connectapi.ControllerError{Code: protocol.ErrNotFound, Message: authoredMsg}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("c_x", f64p(5), nil)))
	c.Eq(connect.CodeNotFound, connect.CodeOf(err), "code")
	c.StrContains(err.Error(), authoredMsg, "err.Error()")
}

func TestSetBudgetInvalidArgumentFromLifecycleBecomesInvalidArgument(t *testing.T) {
	c := assert.NewAborting(t)
	authoredMsg := "limit exceeded or invalid"
	f := &fakeLifecycle{budgetErr: &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: authoredMsg}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("c_x", f64p(5), nil)))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.StrContains(err.Error(), authoredMsg, "err.Error()")
}

func TestSetBudgetErrorBecomesInternal(t *testing.T) {
	f := &fakeLifecycle{budgetErr: &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "boom"}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetBudget(context.Background(), connect.NewRequest(budgetRequest("c_x", f64p(5), nil)))
	assert.NewAborting(t).Eq(connect.CodeInternal, connect.CodeOf(err), "code")
}
