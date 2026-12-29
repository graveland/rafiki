// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// ClaudeToolListing is one ListClaudeTools question: an existing claude child,
// or a claude agent that does not exist yet. Exactly one of ChildID and Spawn
// is set.
type ClaudeToolListing struct {
	// ChildID names an existing claude child.
	ChildID string
	// Refresh asks the machine again instead of answering from the last
	// listing.
	Refresh bool
	// Spawn is the planned spawn when ChildID is empty: the answer is for the
	// machine, directory and preset this spawn would use. Nothing is started or
	// stored.
	Spawn *SpawnParams
	// ChoiceOnly answers what the agent would get without asking the machine:
	// servers, builtins and listed_at stay empty.
	ChoiceOnly bool
}

// ClaudeToolLister lists what Claude Code would load for a claude child on
// the machine it runs on.
type ClaudeToolLister interface {
	// ListClaudeTools lists the MCP servers and built-in tools Claude Code
	// would load for ask's child, or for the planned spawn it names. refresh
	// asks the machine again instead of answering from the last listing.
	ListClaudeTools(ctx context.Context, ask ClaudeToolListing) (*rafikiv1.ListClaudeToolsResponse, error)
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
// machine it runs on, or for a spawn that does not exist yet. No model is
// called. It is operator authority only: the policy gate admits only a user
// credential or the socket's nil identity.
func (s *Server) ListClaudeTools(
	ctx context.Context,
	req *connect.Request[rafikiv1.ListClaudeToolsRequest],
) (*connect.Response[rafikiv1.ListClaudeToolsResponse], error) {
	childID := req.Msg.GetChildId()
	spawn := req.Msg.GetSpawn()
	choiceOnly := req.Msg.GetChoiceOnly()
	if (childID == "") == (spawn == nil) {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("exactly one of child_id and spawn is required"))
	}
	if childID != "" && choiceOnly {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("choice_only applies only to a planned spawn"))
	}
	ask := ClaudeToolListing{ChildID: childID, Refresh: req.Msg.GetRefresh(), ChoiceOnly: choiceOnly}
	if spawn != nil {
		if !choiceOnly && spawn.GetCwd() == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument,
				errors.New("cwd is required"))
		}
		sp := connectapiSpawnParams(spawn)
		// ownerGuard: the fields a planned spawn names agents with are
		// owner-checked exactly as Spawn checks them: a non-admin user may name
		// only agents it owns, and foreign, unknown and unowned ids answer the
		// one identical refusal before any source is consulted. A fork source
		// is checked by the daemon on the stored row, as it is for a spawn.
		if g := s.ownerGuard(ctx); g != nil {
			if parent := sp.ParentChildID; parent != "" {
				if err := g.Authorize(parent); err != nil {
					return nil, err
				}
			}
			for _, source := range []string{sp.CarrySchedulesFrom, sp.AdoptChildrenFrom} {
				if source == "" {
					continue
				}
				if err := g.Authorize(source); err != nil {
					return nil, err
				}
			}
		}
		ask.Spawn = &sp
	} else if g := s.ownerGuard(ctx); g != nil {
		// ownerGuard: a non-admin user credential sees only children it owns;
		// foreign, unknown and unowned ids refuse identically, before any source
		// is consulted.
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	src, err := s.claudeToolLister()
	if err != nil {
		return nil, err
	}
	out, err := src.ListClaudeTools(ctx, ask)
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
