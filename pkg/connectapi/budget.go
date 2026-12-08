// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"log/slog"
	"math"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// SetBudget applies a partial budget change to a child: max_cost, max_children
// or both. It runs with operator authority for a user credential, and with
// agent_set_budget's rule for a per-child credential. See SetBudgetRequest's
// comment in control.proto.
//
// Errors go through ConnectErr: the code the daemon attached at the source IS
// the classification, so the negative-cap rejection in cmd/rafikid/limits.go
// (ErrInvalidArgs) reads as InvalidArgument and the authored message rides
// along. An error that is NOT a ControllerError is infrastructure text and is
// redacted by ConnectErr; its cause is logged here so it is not lost.
func (s *Server) SetBudget(
	ctx context.Context,
	req *connect.Request[rafikiv1.SetBudgetRequest],
) (*connect.Response[rafikiv1.SetBudgetResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	var change protocol.BudgetChange
	if req.Msg.MaxCost != nil {
		maxCost := req.Msg.GetMaxCost()
		change.MaxCost = &maxCost
	}
	if req.Msg.MaxChildren != nil {
		maxChildren := int(req.Msg.GetMaxChildren())
		change.MaxChildren = &maxChildren
	}
	if change.MaxCost == nil && change.MaxChildren == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("set at least one of max_cost, max_children"))
	}
	if change.MaxCost != nil {
		maxCost := *change.MaxCost
		if maxCost < 0 || math.IsNaN(maxCost) || math.IsInf(maxCost, 0) {
			return nil, connect.NewError(connect.CodeInvalidArgument,
				errors.New("max_cost cannot be negative, NaN, or infinite"))
		}
	}
	if change.MaxChildren != nil && *change.MaxChildren < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("max_children cannot be negative; pass 0 to stop the child spawning"))
	}
	// childScoped: the subtree boundary runs first; the lifecycle then
	// applies the child rule (direct parentage, remaining grant).
	if sc := s.childScope(ctx); sc != nil {
		if err := sc.Authorize(childID); err != nil {
			return nil, err
		}
	}
	// ownerGuard: a non-admin user credential acts only on children it owns;
	// foreign, unknown and unowned ids refuse identically, before any side
	// effect.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	p := s.lifecycle.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lifecycle not yet wired"))
	}
	if err := (*p).SetBudget(ctx, childID, change); err != nil {
		var ce *ControllerError
		if !errors.As(err, &ce) {
			// ConnectErr redacts this below; log the cause here or lose it.
			slog.Error("connect: set_budget failed", "child_id", childID, "error", err)
		}
		return nil, ConnectErr(err)
	}
	// The response echoes only the fields the request carried.
	resp := &rafikiv1.SetBudgetResponse{ChildId: childID}
	if change.MaxCost != nil {
		maxCost := *change.MaxCost
		resp.MaxCost = &maxCost
	}
	if change.MaxChildren != nil {
		maxChildren := int32(*change.MaxChildren)
		resp.MaxChildren = &maxChildren
	}
	return connect.NewResponse(resp), nil
}
