// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// AgentToolLister lists what a fundi child's tools could be: every built-in
// tool, the owner's MCP servers with their tools, and the skills the agent
// could have.
type AgentToolLister interface {
	// ListAgentTools lists ask's tools, servers and skills for childID.
	// refresh connects to each server instead of using its saved tool list.
	ListAgentTools(ctx context.Context, childID string, refresh bool) (*rafikiv1.ListAgentToolsResponse, error)
}

// SetAgentToolLister attaches the agent tool listing source. Post-construction
// setter for the same reason as SetClaudeToolLister: the Controller is built
// after this Server. A nil source is refused rather than stored, because
// storing &l for a nil interface would defeat the handler's Unavailable path
// and nil-panic the first handler call.
func (s *Server) SetAgentToolLister(l AgentToolLister) {
	if l == nil {
		return
	}
	s.agentTools.Store(&l)
}

func (s *Server) agentToolLister() (AgentToolLister, error) {
	p := s.agentTools.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("agent tool listing not yet wired"))
	}
	return *p, nil
}

// ListAgentTools lists what an agent's tools could be. No model is called. It
// is operator authority only: the policy gate admits only a user credential or
// the socket's nil identity.
func (s *Server) ListAgentTools(
	ctx context.Context,
	req *connect.Request[rafikiv1.ListAgentToolsRequest],
) (*connect.Response[rafikiv1.ListAgentToolsResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	// ownerGuard: a non-admin user credential sees only children it owns;
	// foreign, unknown and unowned ids refuse identically, before any source is
	// consulted.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	src, err := s.agentToolLister()
	if err != nil {
		return nil, err
	}
	out, err := src.ListAgentTools(ctx, childID, req.Msg.GetRefresh())
	if err != nil {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return nil, err
		}
		return nil, unmappedErr(err, "rpc", "ListAgentTools", "childId", childID)
	}
	if out == nil {
		return nil, connect.NewError(connect.CodeInternal,
			errors.New("agent tool listing returned no response"))
	}
	return connect.NewResponse(out), nil
}
