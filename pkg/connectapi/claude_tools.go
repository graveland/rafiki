// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// ClaudeToolLister lists what Claude Code would load for a claude child on
// the machine it runs on.
type ClaudeToolLister interface {
	// ListClaudeTools lists the MCP servers and built-in tools Claude Code
	// would load for childID. refresh asks the machine again instead of
	// answering from the last listing.
	ListClaudeTools(ctx context.Context, childID string, refresh bool) (*rafikiv1.ListClaudeToolsResponse, error)
}

// SetClaudeToolLister attaches the claude tool listing source. Post-construction
// setter for the same reason as SetSkillManager: the Controller is built after
// this Server. A nil source is refused rather than stored, the same rule as
// SetSkillManager: storing &l for a nil interface would defeat the handler's
// Unavailable path and nil-panic the first handler call.
func (s *Server) SetClaudeToolLister(l ClaudeToolLister) {
	if l == nil {
		return
	}
	s.claudeTools.Store(&l)
}

func (s *Server) claudeToolLister() (ClaudeToolLister, error) {
	p := s.claudeTools.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("claude tool listing not yet wired"))
	}
	return *p, nil
}

// ListClaudeTools lists what Claude Code would load for a claude child on the
// machine it runs on. No model is called. It is operator authority only: the
// policy gate admits only a user credential or the socket's nil identity.
func (s *Server) ListClaudeTools(
	ctx context.Context,
	req *connect.Request[rafikiv1.ListClaudeToolsRequest],
) (*connect.Response[rafikiv1.ListClaudeToolsResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	// ownerGuard: a non-admin user credential sees only children it owns;
	// foreign, unknown and unowned ids refuse identically, before any source
	// is consulted.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	src, err := s.claudeToolLister()
	if err != nil {
		return nil, err
	}
	out, err := src.ListClaudeTools(ctx, childID, req.Msg.GetRefresh())
	if err != nil {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return nil, err
		}
		return nil, unmappedErr(err, "rpc", "ListClaudeTools", "childId", childID)
	}
	if out == nil {
		return nil, connect.NewError(connect.CodeInternal,
			errors.New("claude tool listing returned no response"))
	}
	return connect.NewResponse(out), nil
}
