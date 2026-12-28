// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// ContextBreakdowner measures an agent's last request.
type ContextBreakdowner interface {
	// ContextBreakdown returns nil and no error when the agent has not
	// completed a request yet.
	ContextBreakdown(ctx context.Context, childID string) (*rafikiv1.GetContextBreakdownResponse, error)
}

// SetContextBreakdowner attaches the breakdown source. Post-construction setter
// for the same reason as SetSkillManager: the Controller is built after this
// Server. A nil source is refused rather than stored, the same rule as
// SetSkillManager: storing &b for a nil interface would defeat
// contextBreakdowner's Unavailable path and nil-panic the first handler call.
func (s *Server) SetContextBreakdowner(b ContextBreakdowner) {
	if b == nil {
		return
	}
	s.breakdown.Store(&b)
}

func (s *Server) contextBreakdowner() (ContextBreakdowner, error) {
	p := s.breakdown.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("context breakdown not yet wired"))
	}
	return *p, nil
}

// GetContextBreakdown describes an agent's last completed request: what its
// prompt carried before any conversation, how the provider's reported total
// splits into groups, and the largest single blocks of the conversation. The
// numbers are estimates and none of them is a cap the daemon enforces.
func (s *Server) GetContextBreakdown(
	ctx context.Context,
	req *connect.Request[rafikiv1.GetContextBreakdownRequest],
) (*connect.Response[rafikiv1.GetContextBreakdownResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	// childScoped: the READ boundary runs before the source is consulted, so a
	// caller cannot even confirm an agent it may not read exists.
	// AuthorizeRead, not Authorize: reading another agent widens to the caller's
	// owner while acting on it stays on the spawn tree.
	if sc := s.childScope(ctx); sc != nil {
		if err := sc.AuthorizeRead(childID); err != nil {
			return nil, err
		}
	}

	// ownerGuard: a non-admin user credential reads only children it owns;
	// foreign, unknown and unowned ids refuse identically.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}

	src, err := s.contextBreakdowner()
	if err != nil {
		return nil, err
	}
	out, err := src.ContextBreakdown(ctx, childID)
	if err != nil {
		// A refusal the source coded deliberately keeps its Connect code; every
		// other failure is logged and redacted by unmappedErr.
		var ce *connect.Error
		if errors.As(err, &ce) {
			return nil, err
		}
		return nil, unmappedErr(err, "rpc", "GetContextBreakdown", "childId", childID)
	}
	if out == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition,
			errors.New("this agent has not completed a request yet"))
	}
	return connect.NewResponse(out), nil
}
