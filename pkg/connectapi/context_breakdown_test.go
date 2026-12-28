// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// breakdownSource records every request it is asked for, so a test can prove
// a refusal never reaches the measurement.
type breakdownSource struct {
	calls []string
	resp  *rafikiv1.GetContextBreakdownResponse
	err   error
}

func (s *breakdownSource) ContextBreakdown(_ context.Context, childID string) (*rafikiv1.GetContextBreakdownResponse, error) {
	s.calls = append(s.calls, childID)
	return s.resp, s.err
}

// breakdownScope is a ChildScope whose AuthorizeRead refuses with err and
// records the target it was asked about.
type breakdownScope struct {
	reads []string
	err   error
}

func (s *breakdownScope) ChildID() string { return "c_caller" }

func (s *breakdownScope) Authorize(target string) error {
	return connect.NewError(connect.CodePermissionDenied, errors.New("not a descendant of yours"))
}

func (s *breakdownScope) AuthorizeRead(target string) error {
	s.reads = append(s.reads, target)
	return s.err
}

func (s *breakdownScope) AuthorizeSend(string, inbox.Mode, []protocol.SendStep) (bool, error) {
	return false, connect.NewError(connect.CodePermissionDenied, errors.New("not a descendant of yours"))
}

func (s *breakdownScope) AgentMessage(text string) (string, error) { return text, nil }

func (s *breakdownScope) OwnedChildren([]string) []protocol.ChildSummary { return nil }

func (s *breakdownScope) Subtree([]string) []protocol.ChildSummary { return nil }

func (s *breakdownScope) ConversationInScope(string) bool { return false }

// breakdownGuard is an OwnerGuard that refuses every target and records it.
type breakdownGuard struct{ calls []string }

func (g *breakdownGuard) Authorize(childID string) error {
	g.calls = append(g.calls, childID)
	return connect.NewError(connect.CodePermissionDenied, errors.New("not owned"))
}

func (g *breakdownGuard) Owns(string) bool { return false }

func (g *breakdownGuard) OwnsConversation(string) bool { return false }

func TestContextBreakdownUnwired(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	resp, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_1"}))
	c.Require().Error(err, "unwired GetContextBreakdown must fail")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("context breakdown not yet wired", ce.Message(), "message")
	c.Nil(resp, "unwired GetContextBreakdown answered")
}

func TestContextBreakdownRequiresChildID(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	src := &breakdownSource{resp: &rafikiv1.GetContextBreakdownResponse{}}
	s.SetContextBreakdowner(src)
	_, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{}))
	c.Require().Error(err, "empty child_id")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("child_id is required", ce.Message(), "message")
	c.Len(src.calls, 0, "an empty child_id must not reach the source")
}

func TestContextBreakdownChildScopeRefusal(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	src := &breakdownSource{resp: &rafikiv1.GetContextBreakdownResponse{}}
	s.SetContextBreakdowner(src)
	scope := &breakdownScope{err: connect.NewError(connect.CodePermissionDenied,
		errors.New("agent c_foreign is not readable"))}
	s.SetChildScopeSource(func(context.Context) connectapi.ChildScope { return scope })

	_, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_foreign"}))
	c.Require().Error(err, "a refused read")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.EqDeep([]string{"c_foreign"}, scope.reads, "AuthorizeRead must see the request's child_id")
	c.Len(src.calls, 0, "a scope refusal must never reach the source")
}

func TestContextBreakdownOwnerGuardRefusal(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	src := &breakdownSource{resp: &rafikiv1.GetContextBreakdownResponse{}}
	s.SetContextBreakdowner(src)
	guard := &breakdownGuard{}
	s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard { return guard })

	_, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_foreign"}))
	c.Require().Error(err, "a refused read")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.EqDeep([]string{"c_foreign"}, guard.calls, "OwnerGuard.Authorize must see the request's child_id")
	c.Len(src.calls, 0, "an owner guard refusal must never reach the source")
}

func TestContextBreakdownNotMeasured(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	src := &breakdownSource{}
	s.SetContextBreakdowner(src)

	resp, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_1"}))
	c.Require().Error(err, "an agent with no completed request")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("this agent has not completed a request yet", ce.Message(), "message")
	c.Nil(resp, "an unmeasured agent answered a response")
	c.EqDeep([]string{"c_1"}, src.calls, "the source must be asked once")
}

func TestContextBreakdownForwardsTheResponse(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	src := &breakdownSource{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:   1200,
		OverheadTokens: 850,
		ContextWindow:  200000,
		Warning:        "overhead is 43% of the window",
	}}
	s.SetContextBreakdowner(src)

	resp, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_1"}))
	c.Require().NoError(err, "GetContextBreakdown")
	c.Require().NotNil(resp, "response")
	c.EqDeep([]string{"c_1"}, src.calls, "the source call")
	c.Eq(int64(1200), resp.Msg.GetPromptTokens(), "prompt_tokens")
	c.Eq(int64(850), resp.Msg.GetOverheadTokens(), "overhead_tokens")
	c.Eq(int32(200000), resp.Msg.GetContextWindow(), "context_window")
	c.Eq("overhead is 43% of the window", resp.Msg.GetWarning(), "warning")
}

func TestContextBreakdownErrorMapping(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	s.SetContextBreakdowner(&breakdownSource{err: errors.New("pgx: host=secret-host")})

	_, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_1"}))
	c.Require().Error(err, "a source error")
	c.Eq(connect.CodeInternal, connect.CodeOf(err), "an uncoded error is internal")
	c.False(strings.Contains(err.Error(), "secret-host"),
		"the raw cause must not reach the caller: %v", err)

	coded := connect.NewError(connect.CodePermissionDenied, errors.New("not yours"))
	s.SetContextBreakdowner(&breakdownSource{err: coded})
	_, err = s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_1"}))
	c.Require().Error(err, "a coded refusal")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a *connect.Error keeps its code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("not yours", ce.Message(), "a *connect.Error keeps its message")
}

// SetContextBreakdowner(nil) is refused, not stored, the same rule as
// SetSkillManager and SetPymoduleManager: a stored pointer to a nil interface
// would defeat the handler's Unavailable path and nil-panic the first call.
func TestSetContextBreakdownerNilIsRefused(t *testing.T) {
	s := &connectapi.Server{}
	s.SetContextBreakdowner(nil)
	_, err := s.GetContextBreakdown(context.Background(),
		connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_1"}))
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err),
		"after SetContextBreakdowner(nil): want CodeUnavailable, got %v", err)
}

// TestToProtoChildContextOverhead pins the presence rule on the two summary
// fields: an unmeasured agent leaves context_overhead_tokens absent, while a
// measured zero is sent as zero.
func TestToProtoChildContextOverhead(t *testing.T) {
	c := assert.NewCollecting(t)
	zero := int64(0)
	s := connectapi.NewServer(nil)
	s.SetChildLister(&fakeLister{all: []protocol.ChildSummary{
		{ChildID: "c_unmeasured"},
		{ChildID: "c_measured", ContextOverheadTokens: &zero, ContextOverheadWarning: "overhead is high"},
	}})

	resp, err := s.ListChildren(context.Background(),
		connect.NewRequest(&rafikiv1.ListChildrenRequest{}))
	c.Require().NoError(err, "ListChildren")
	byID := map[string]*rafikiv1.ChildSummary{}
	for _, row := range resp.Msg.GetChildren() {
		byID[row.GetChildId()] = row
	}

	unmeasured := byID["c_unmeasured"]
	c.Require().NotNil(unmeasured, "c_unmeasured row")
	c.Nil(unmeasured.ContextOverheadTokens, "a nil ContextOverheadTokens must leave the proto field absent")
	c.Eq("", unmeasured.GetContextOverheadWarning(), "an unset warning reads as the empty string")

	measured := byID["c_measured"]
	c.Require().NotNil(measured, "c_measured row")
	c.Require().NotNil(measured.ContextOverheadTokens, "a measured zero must be sent, not dropped")
	c.Eq(int64(0), *measured.ContextOverheadTokens, "context_overhead_tokens")
	c.Eq("overhead is high", measured.GetContextOverheadWarning(), "context_overhead_warning")
}
