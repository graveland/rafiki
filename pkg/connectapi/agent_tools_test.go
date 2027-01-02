// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// agentToolSource records every listing request it is asked for, so a refusal
// can prove it never reached the source.
type agentToolSource struct {
	calls []agentToolCall
	resp  *rafikiv1.ListAgentToolsResponse
	err   error
}

type agentToolCall struct {
	childID string
	refresh bool
}

func (s *agentToolSource) ListAgentTools(_ context.Context, childID string, refresh bool) (*rafikiv1.ListAgentToolsResponse, error) {
	s.calls = append(s.calls, agentToolCall{childID: childID, refresh: refresh})
	return s.resp, s.err
}

func TestListAgentToolsRequiresChildID(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &agentToolSource{resp: &rafikiv1.ListAgentToolsResponse{}}
	s.SetAgentToolLister(src)

	_, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{}))
	c.Require().Error(err, "missing child_id")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("child_id is required", ce.Message(), "message")
	c.Len(src.calls, 0, "an empty request must not reach the source")
}

func TestListAgentToolsUnwired(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	resp, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_1"}))
	c.Require().Error(err, "unwired ListAgentTools must fail")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("agent tool listing not yet wired", ce.Message(), "message")
	c.Nil(resp, "unwired ListAgentTools answered")
}

// SetAgentToolLister(nil) is refused, not stored: a stored pointer to a nil
// interface would defeat the handler's Unavailable path and nil-panic the first
// call.
func TestSetAgentToolListerNilIsRefused(t *testing.T) {
	s := &connectapi.Server{}
	s.SetAgentToolLister(nil)
	_, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_1"}))
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err),
		"after SetAgentToolLister(nil): want CodeUnavailable, got %v", err)
}

// TestListAgentToolsOwnerGuardRefusesBeforeTheSource pins that the owner guard
// runs before the source is consulted and answers one refusal.
func TestListAgentToolsOwnerGuardRefusesBeforeTheSource(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &agentToolSource{resp: &rafikiv1.ListAgentToolsResponse{}}
	s.SetAgentToolLister(src)
	guard := &fakeOwnerGuard{owned: map[string]bool{}, convs: map[string]bool{}}
	s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard { return guard })

	_, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_foreign"}))
	c.Require().Error(err, "a refused listing")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.EqDeep([]string{"c_foreign"}, guard.calls, "Authorize must see the request's child_id")
	c.Len(src.calls, 0, "an owner-guard refusal must never reach the source")
}

func TestListAgentToolsPassesChildAndRefresh(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	want := &rafikiv1.ListAgentToolsResponse{
		Tools:        []*rafikiv1.AgentTool{{Name: "bash", Description: "run", Bytes: 42, Active: true}},
		Servers:      []*rafikiv1.AgentMcpServer{{Name: "linear", Listed: true, Active: true}},
		Skills:       []*rafikiv1.AgentSkill{{Name: "rafiki:writing-plans", Description: "plan", Active: true}},
		ChosenTools:  &rafikiv1.StringList{Items: []string{"bash"}},
		ChosenSkills: &rafikiv1.StringList{Items: []string{"all"}},
	}
	src := &agentToolSource{resp: want}
	s.SetAgentToolLister(src)

	got, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_1", Refresh: true}))
	c.Require().NoError(err, "ListAgentTools")
	c.EqDeep([]agentToolCall{{childID: "c_1", refresh: true}}, src.calls, "source call")
	c.Eq(want, got.Msg, "response passed through")
}

func TestListAgentToolsUncodedErrorIsRedacted(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &agentToolSource{err: errors.New("dial tcp 10.0.0.1:5432: refused")}
	s.SetAgentToolLister(src)

	_, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_1"}))
	c.Require().Error(err, "source failure")
	c.Eq(connect.CodeInternal, connect.CodeOf(err), "code")
	c.False(err != nil && errors.Is(err, src.err), "the raw cause must be redacted")
}

func TestListAgentToolsNilResponseIsInternal(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	s.SetAgentToolLister(&agentToolSource{})
	_, err := s.ListAgentTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_1"}))
	c.Require().Error(err, "a nil response")
	c.Eq(connect.CodeInternal, connect.CodeOf(err), "code")
}
