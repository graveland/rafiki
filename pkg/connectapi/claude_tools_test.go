// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// claudeToolSource records every listing request it is asked for, so a refusal
// can prove it never reached the source.
type claudeToolSource struct {
	calls []claudeToolCall
	resp  *rafikiv1.ListClaudeToolsResponse
	err   error
}

type claudeToolCall struct {
	ask connectapi.ClaudeToolListing
}

func (s *claudeToolSource) ListClaudeTools(_ context.Context, ask connectapi.ClaudeToolListing) (*rafikiv1.ListClaudeToolsResponse, error) {
	s.calls = append(s.calls, claudeToolCall{ask: ask})
	return s.resp, s.err
}

func TestListClaudeToolsRequiresChildIDOrSpawn(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
	s.SetClaudeToolLister(src)

	_, err := s.ListClaudeTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{}))
	c.Require().Error(err, "neither child_id nor spawn")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("exactly one of child_id and spawn is required", ce.Message(), "message")
	c.Len(src.calls, 0, "an empty request must not reach the source")
}

func TestListClaudeToolsRefusesBothChildIDAndSpawn(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
	s.SetClaudeToolLister(src)

	_, err := s.ListClaudeTools(context.Background(), connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
		ChildId: "c_1",
		Spawn:   &rafikiv1.SpawnRequest{Cwd: "/tmp"},
	}))
	c.Require().Error(err, "both child_id and spawn")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.Len(src.calls, 0, "both set must not reach the source")
}

func TestListClaudeToolsChoiceOnlyRefusesChildID(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
	s.SetClaudeToolLister(src)

	_, err := s.ListClaudeTools(context.Background(), connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
		ChildId: "c_1", ChoiceOnly: true,
	}))
	c.Require().Error(err, "choice_only with child_id")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.Len(src.calls, 0, "a refused request must not reach the source")
}

// TestListClaudeToolsPlannedRequiresCwd pins that a planned listing needs a
// cwd unless it is choice_only, and that a choice_only answer never needs one.
func TestListClaudeToolsPlannedRequiresCwd(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
	s.SetClaudeToolLister(src)

	_, err := s.ListClaudeTools(context.Background(), connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
		Spawn: &rafikiv1.SpawnRequest{Kind: protocol.KindClaude},
	}))
	c.Require().Error(err, "planned listing without cwd")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("cwd is required", ce.Message(), "message")
	c.Len(src.calls, 0, "a refused request must not reach the source")

	_, err = s.ListClaudeTools(context.Background(), connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
		Spawn: &rafikiv1.SpawnRequest{Kind: protocol.KindClaude}, ChoiceOnly: true,
	}))
	c.Require().NoError(err, "choice_only needs no cwd")
	c.Len(src.calls, 1, "choice_only reached the source")
	c.True(src.calls[0].ask.ChoiceOnly, "choice_only carried")
	c.Require().NotNil(src.calls[0].ask.Spawn, "spawn carried")
	c.Eq("", src.calls[0].ask.ChildID, "child_id empty for a planned spawn")
}

// TestListClaudeToolsPlannedOwnerChecks pins that a non-admin user's planned
// spawn names agents only through the same owner guard Spawn uses:
// parent_child_id, carry_schedules_from and adopt_children_from are each
// authorized before the source is consulted, and the refusal answers one text.
func TestListClaudeToolsPlannedOwnerChecks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spawn *rafikiv1.SpawnRequest
	}{
		{"parent", &rafikiv1.SpawnRequest{Cwd: "/tmp", ParentChildId: "c_foreign"}},
		{"carry", &rafikiv1.SpawnRequest{Cwd: "/tmp", CarrySchedulesFrom: "c_foreign"}},
		{"adopt", &rafikiv1.SpawnRequest{Cwd: "/tmp", AdoptChildrenFrom: "c_foreign"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			s := connectapi.NewServer(nil)
			src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
			s.SetClaudeToolLister(src)
			guard := &fakeOwnerGuard{owned: map[string]bool{}, convs: map[string]bool{}}
			s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard { return guard })

			_, err := s.ListClaudeTools(context.Background(), connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{Spawn: tc.spawn}))
			c.Require().Error(err, "a foreign name is refused")
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
			c.EqDeep([]string{"c_foreign"}, guard.calls, "Authorize must see the named agent")
			c.Len(src.calls, 0, "an owner-guard refusal must never reach the source")
		})
	}

	t.Run("owned parent reaches the source", func(t *testing.T) {
		c := assert.NewAborting(t)
		s := connectapi.NewServer(nil)
		src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
		s.SetClaudeToolLister(src)
		guard := &fakeOwnerGuard{owned: map[string]bool{"c_mine": true}, convs: map[string]bool{}}
		s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard { return guard })

		_, err := s.ListClaudeTools(context.Background(), connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
			Spawn: &rafikiv1.SpawnRequest{Cwd: "/tmp", ParentChildId: "c_mine"},
		}))
		c.Require().NoError(err, "an owned parent is admitted")
		c.Require().Len(src.calls, 1, "the source answered")
		c.Require().NotNil(src.calls[0].ask.Spawn, "spawn carried")
		c.Eq("c_mine", src.calls[0].ask.Spawn.ParentChildID, "parent carried to the source")
	})
}

func TestListClaudeToolsUnwired(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	resp, err := s.ListClaudeTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: "c_1"}))
	c.Require().Error(err, "unwired ListClaudeTools must fail")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "want a *connect.Error, got %T", err)
	c.Eq("claude tool listing not yet wired", ce.Message(), "message")
	c.Nil(resp, "unwired ListClaudeTools answered")
}

// SetClaudeToolLister(nil) is refused, not stored, the same rule as
// SetSkillManager: a stored pointer to a nil interface would defeat the
// handler's Unavailable path and nil-panic the first call.
func TestSetClaudeToolListerNilIsRefused(t *testing.T) {
	s := &connectapi.Server{}
	s.SetClaudeToolLister(nil)
	_, err := s.ListClaudeTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: "c_1"}))
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err),
		"after SetClaudeToolLister(nil): want CodeUnavailable, got %v", err)
}

func TestListClaudeToolsOwnerGuardRefusesBeforeTheSource(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &claudeToolSource{resp: &rafikiv1.ListClaudeToolsResponse{}}
	s.SetClaudeToolLister(src)
	guard := &fakeOwnerGuard{owned: map[string]bool{}, convs: map[string]bool{}}
	s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard { return guard })

	_, err := s.ListClaudeTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: "c_foreign"}))
	c.Require().Error(err, "a refused listing")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.EqDeep([]string{"c_foreign"}, guard.calls, "Authorize must see the request's child_id")
	c.Len(src.calls, 0, "an owner-guard refusal must never reach the source")
}

func TestListClaudeToolsPassesChildAndRefresh(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	want := &rafikiv1.ListClaudeToolsResponse{
		Servers: []*rafikiv1.ClaudeMcpServer{{
			Name:      "linear",
			ShortName: "linear",
			Status:    "connected",
			Tools:     []*rafikiv1.ClaudeTool{{Name: "create_issue", Bytes: 42}},
		}},
		Builtins: []*rafikiv1.ClaudeTool{{Name: "Read", Bytes: 10}},
	}
	src := &claudeToolSource{resp: want}
	s.SetClaudeToolLister(src)

	got, err := s.ListClaudeTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: "c_1", Refresh: true}))
	c.Require().NoError(err, "ListClaudeTools")
	c.EqDeep([]claudeToolCall{{ask: connectapi.ClaudeToolListing{ChildID: "c_1", Refresh: true}}}, src.calls, "source call")
	c.Eq(want, got.Msg, "response passed through")
}

func TestListClaudeToolsUncodedErrorIsRedacted(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	src := &claudeToolSource{err: errors.New("dial tcp 10.0.0.1:5432: refused")}
	s.SetClaudeToolLister(src)

	_, err := s.ListClaudeTools(context.Background(),
		connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: "c_1"}))
	c.Require().Error(err, "source failure")
	c.Eq(connect.CodeInternal, connect.CodeOf(err), "code")
	c.False(err != nil && errors.Is(err, src.err), "the raw cause must be redacted")
}

// TestSpawnClaudeToolFieldsTriState pins the wire fields' tri-state at the
// handler for both claude_mcp_servers and claude_tools: absent leaves the
// SpawnParams field nil, a present empty StringList is a non-nil empty slice,
// and items are carried in order.
func TestSpawnClaudeToolFieldsTriState(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire *rafikiv1.StringList
	}{
		{"absent", nil},
		{"present empty", &rafikiv1.StringList{}},
		{"items", &rafikiv1.StringList{Items: []string{"all", "linear/tool"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &fakeLifecycle{}
			s := connectapi.NewServer(nil)
			s.SetChildLifecycle(f)
			req := &rafikiv1.SpawnRequest{
				Cwd:              "/tmp",
				ClaudeMcpServers: tc.wire,
				ClaudeTools:      tc.wire,
			}
			_, err := s.Spawn(context.Background(), connect.NewRequest(req))
			c.Require().NoError(err, "Spawn")
			for field, list := range map[string]*[]string{
				"claude_mcp_servers": f.got.ClaudeMCPServers,
				"claude_tools":       f.got.ClaudeTools,
			} {
				switch tc.name {
				case "absent":
					c.Nil(list, "%s: an absent set must stay nil", field)
				case "present empty":
					c.Require().NotNil(list, "%s: a present empty set must stay non-nil", field)
					c.Eq(0, len(*list), "%s: a present empty set means none", field)
				default:
					c.Require().NotNil(list, "%s: a list must arrive non-nil", field)
					c.EqDeep([]string{"all", "linear/tool"}, *list, "%s: items arrive in order", field)
				}
			}
		})
	}
}

// TestSpawnClaudeToolFieldsChildAllowed pins fields 45 and 46 as child-allowed:
// a child caller may set only these fields and they reach SpawnParams.
func TestSpawnClaudeToolFieldsChildAllowed(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}
	s := childScopedServer(f)
	req := &rafikiv1.SpawnRequest{
		Cwd:              "/tmp",
		ClaudeMcpServers: &rafikiv1.StringList{Items: []string{"linear"}},
		ClaudeTools:      &rafikiv1.StringList{Items: []string{"Read"}},
	}
	_, err := s.Spawn(context.Background(), connect.NewRequest(req))
	c.Require().NoError(err, "child Spawn with claude tool fields refused")
	c.Require().NotNil(f.got.ClaudeMCPServers, "claude_mcp_servers reached SpawnParams")
	c.EqDeep([]string{"linear"}, *f.got.ClaudeMCPServers, "claude_mcp_servers")
	c.Require().NotNil(f.got.ClaudeTools, "claude_tools reached SpawnParams")
	c.EqDeep([]string{"Read"}, *f.got.ClaudeTools, "claude_tools")
}

// TestSetSettingsClaudeToolsTriState pins the SetSettings handler's mapping of
// claude_mcp_servers and claude_tools onto SettingsChange, and that a request
// carrying only these fields is accepted.
func TestSetSettingsClaudeToolsTriState(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire *rafikiv1.StringList
	}{
		{"absent", nil},
		{"present empty", &rafikiv1.StringList{}},
		{"items", &rafikiv1.StringList{Items: []string{"all", "linear/tool"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &fakeLifecycle{}
			s := connectapi.NewServer(nil)
			s.SetChildLifecycle(f)
			req := &rafikiv1.SetSettingsRequest{
				ChildId:          "c_target",
				ClaudeMcpServers: tc.wire,
				ClaudeTools:      tc.wire,
			}
			if tc.name == "absent" {
				// A request with no field at all must stay InvalidArgument.
				_, err := s.SetSettings(context.Background(), connect.NewRequest(req))
				c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
				c.Eq(0, f.settingsCalls, "an empty request reached the lifecycle")
				return
			}
			_, err := s.SetSettings(context.Background(), connect.NewRequest(req))
			c.Require().NoError(err, "SetSettings")
			for field, list := range map[string]*[]string{
				"claude_mcp_servers": f.settingsChange.ClaudeMCPServers,
				"claude_tools":       f.settingsChange.ClaudeTools,
			} {
				c.Require().NotNil(list, "%s: must reach the lifecycle", field)
				if tc.name == "present empty" {
					c.Eq(0, len(*list), "%s: a present empty set means none", field)
				} else {
					c.EqDeep([]string{"all", "linear/tool"}, *list, "%s: items arrive in order", field)
				}
			}
		})
	}
}

// TestSetSettingsEchoesClaudeTools pins the response half: only the fields the
// request carried are echoed, each holding the value now stored, with the
// tri-state preserved.
func TestSetSettingsEchoesClaudeTools(t *testing.T) {
	c := assert.NewAborting(t)
	servers := []string{"linear"}
	none := []string{}
	f := &fakeLifecycle{settingsResult: protocol.SettingsResult{
		ClaudeMCPServers: &servers,
		ClaudeTools:      &none,
	}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:          "c_target",
		ClaudeMcpServers: settingsStringList("linear"),
		ClaudeTools:      settingsStringList(),
	}))
	c.Require().NoError(err, "SetSettings")
	c.Require().NotNil(resp.Msg.ClaudeMcpServers, "claude_mcp_servers echo")
	c.EqDeep([]string{"linear"}, resp.Msg.GetClaudeMcpServers().GetItems(), "claude_mcp_servers echo")
	c.Require().NotNil(resp.Msg.ClaudeTools, "claude_tools echo")
	c.Len(resp.Msg.GetClaudeTools().GetItems(), 0, "claude_tools echo")

	// A field the request did not carry is not echoed.
	s2 := connectapi.NewServer(nil)
	s2.SetChildLifecycle(&fakeLifecycle{settingsResult: protocol.SettingsResult{
		Notify: strp("result"),
	}})
	r2, err := s2.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target", Notify: strp("result"),
	}))
	c.Require().NoError(err, "SetSettings")
	c.Nil(r2.Msg.ClaudeMcpServers, "claude_mcp_servers was not carried, so it must not be echoed")
	c.Nil(r2.Msg.ClaudeTools, "claude_tools was not carried, so it must not be echoed")
}
