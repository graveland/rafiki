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

func settingsStringList(items ...string) *rafikiv1.StringList {
	return &rafikiv1.StringList{Items: items}
}

func strp(s string) *string { return &s }

func TestSetSettingsRequiresChildID(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "", Notify: strp("result"),
	}))
	assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	if f.settingsCalls != 0 || f.settingsChildID != "" {
		t.Fatalf("an empty child_id reached the lifecycle %d time(s), childID=%q", f.settingsCalls, f.settingsChildID)
	}
}

func TestSetSettingsRequiresAField(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target",
	}))
	assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	if f.settingsCalls != 0 {
		t.Fatalf("a request with no field reached the lifecycle %d time(s)", f.settingsCalls)
	}
}

func TestSetSettingsSecretsPresentEmptyIsNotAbsent(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target", Secrets: settingsStringList(),
	}))
	assert.NewAborting(t).NoError(err, "SetSettings")
	if f.settingsChange.Secrets == nil {
		t.Fatal("present-empty secrets must reach the lifecycle as a non-nil empty slice")
	}
	if len(*f.settingsChange.Secrets) != 0 {
		t.Fatalf("secrets = %v, want empty", *f.settingsChange.Secrets)
	}
	if f.settingsChange.Executors != nil {
		t.Fatalf("absent executors must stay nil, got %v", *f.settingsChange.Executors)
	}
	if f.settingsChange.Notify != nil {
		t.Fatalf("absent notify must stay nil, got %q", *f.settingsChange.Notify)
	}
	if f.settingsChange.ContextWarning != nil {
		t.Fatalf("absent context_warning must stay nil, got %q", *f.settingsChange.ContextWarning)
	}
}

func TestSetSettingsAbsentFieldsStayNil(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target", Notify: strp("result"),
	}))
	assert.NewAborting(t).NoError(err, "SetSettings")
	if f.settingsChange.Executors != nil {
		t.Fatalf("absent executors must stay nil, got %v", *f.settingsChange.Executors)
	}
	if f.settingsChange.Secrets != nil {
		t.Fatalf("absent secrets must stay nil, got %v", *f.settingsChange.Secrets)
	}
	if f.settingsChange.Notify == nil || *f.settingsChange.Notify != "result" {
		t.Fatalf("notify = %v, want result", f.settingsChange.Notify)
	}
	if f.settingsChange.ContextWarning != nil {
		t.Fatalf("absent context_warning must stay nil, got %q", *f.settingsChange.ContextWarning)
	}
}

func TestSetSettingsResponseEchoesOnlyCarriedFields(t *testing.T) {
	executors := []string{"e1"}
	notify := "result"
	f := &fakeLifecycle{settingsResult: protocol.SettingsResult{
		Executors: &executors,
		Notify:    &notify,
	}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:   "c_target",
		Executors: settingsStringList("requested"),
		Notify:    strp("all"),
	}))
	c := assert.NewAborting(t)
	c.NoError(err, "SetSettings")
	c.Eq("c_target", resp.Msg.GetChildId(), "child_id")
	c.NotNil(resp.Msg.Executors, "executors echo")
	c.EqDeep([]string{"e1"}, resp.Msg.GetExecutors().GetItems(), "executors echo must hold the stored ids")
	c.Nil(resp.Msg.Secrets, "secrets was not carried, so it must not be echoed")
	c.NotNil(resp.Msg.Notify, "notify echo")
	c.Eq("result", resp.Msg.GetNotify(), "notify echo must hold the stored value")
	c.Nil(resp.Msg.ContextWarning, "context_warning was not carried, so it must not be echoed")
}

func TestSetSettingsContextWarningPassesThrough(t *testing.T) {
	warning := "0.6"
	echoed := "0.6"
	f := &fakeLifecycle{settingsResult: protocol.SettingsResult{ContextWarning: &echoed}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:        "c_target",
		ContextWarning: &warning,
	}))
	c := assert.NewAborting(t)
	c.NoError(err, "SetSettings")
	c.Require().NotNil(f.settingsChange.ContextWarning, "context_warning must reach the lifecycle")
	c.Eq("0.6", *f.settingsChange.ContextWarning, "context_warning passed to the lifecycle")
	c.NotNil(resp.Msg.ContextWarning, "context_warning echo")
	c.Eq("0.6", resp.Msg.GetContextWarning(), "context_warning echo must hold the stored value")
}

func TestSetSettingsOwnerGuardRefusesBeforeTheLifecycle(t *testing.T) {
	f := &fakeLifecycle{}
	guard := &fakeOwnerGuard{owned: map[string]bool{}, convs: map[string]bool{}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)
	s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard { return guard })

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_foreign", Notify: strp("result"),
	}))
	assert.NewAborting(t).Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	if f.settingsCalls != 0 || f.settingsChildID != "" {
		t.Fatalf("a refused SetSettings reached the lifecycle %d time(s), childID=%q", f.settingsCalls, f.settingsChildID)
	}
}

func TestSetSettingsWithoutLifecycleFailsClosed(t *testing.T) {
	s := connectapi.NewServer(nil)

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_x", Notify: strp("result"),
	}))
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
}

func TestSetSettingsErrorBecomesInternal(t *testing.T) {
	f := &fakeLifecycle{settingsErr: errors.New("boom")}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_x", Notify: strp("result"),
	}))
	assert.NewAborting(t).Eq(connect.CodeInternal, connect.CodeOf(err), "code")
}

// TestSetSettingsToolSelectionTriState pins the handler's mapping of tools,
// mcp_servers and skills onto SettingsChange and the response echo: absent
// stays nil, present-empty means none, a list arrives in order.
func TestSetSettingsToolSelectionTriState(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire *rafikiv1.StringList
	}{
		{"present empty", settingsStringList()},
		{"items", settingsStringList("bash", "read", "linear/get_issue", "all")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &fakeLifecycle{}
			s := connectapi.NewServer(nil)
			s.SetChildLifecycle(f)
			_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
				ChildId:    "c_target",
				Tools:      tc.wire,
				McpServers: tc.wire,
				Skills:     tc.wire,
			}))
			c.Require().NoError(err, "SetSettings")
			for field, list := range map[string]*[]string{
				"tools":       f.settingsChange.ToolSet,
				"mcp_servers": f.settingsChange.MCPServerSet,
				"skills":      f.settingsChange.SkillSet,
			} {
				c.Require().NotNil(list, "%s: must reach the lifecycle", field)
				if tc.name == "present empty" {
					c.Eq(0, len(*list), "%s: a present empty set means none", field)
				} else {
					c.EqDeep([]string{"bash", "read", "linear/get_issue", "all"}, *list, "%s: items arrive in order", field)
				}
			}
		})
	}

	t.Run("absent stays nil", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := &fakeLifecycle{}
		s := connectapi.NewServer(nil)
		s.SetChildLifecycle(f)
		_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
			ChildId: "c_target", Tools: settingsStringList("bash"),
		}))
		c.Require().NoError(err, "SetSettings")
		c.Nil(f.settingsChange.MCPServerSet, "absent mcp_servers must stay nil")
		c.Nil(f.settingsChange.SkillSet, "absent skills must stay nil")
	})

	t.Run("a request with only these fields is accepted", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := &fakeLifecycle{}
		s := connectapi.NewServer(nil)
		s.SetChildLifecycle(f)
		_, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
			ChildId: "c_target", Skills: settingsStringList("rafiki:writing-plans"),
		}))
		c.Require().NoError(err, "SetSettings")
		c.Eq(1, f.settingsCalls, "reached the lifecycle")
	})
}

// TestSetSettingsEchoesToolSelection pins the response half: only carried
// fields are echoed, each holding the value stored, tri-state preserved.
func TestSetSettingsEchoesToolSelection(t *testing.T) {
	c := assert.NewAborting(t)
	tools := []string{"bash"}
	none := []string{}
	all := []string{"all"}
	f := &fakeLifecycle{settingsResult: protocol.SettingsResult{
		ToolSet:      &tools,
		MCPServerSet: &none,
		SkillSet:     &all,
	}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	resp, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:    "c_target",
		Tools:      settingsStringList("bash"),
		McpServers: settingsStringList(),
		Skills:     settingsStringList("all"),
	}))
	c.Require().NoError(err, "SetSettings")
	c.Require().NotNil(resp.Msg.Tools, "tools echo")
	c.EqDeep([]string{"bash"}, resp.Msg.GetTools().GetItems(), "tools echo")
	c.Require().NotNil(resp.Msg.McpServers, "mcp_servers echo")
	c.Len(resp.Msg.GetMcpServers().GetItems(), 0, "mcp_servers echo")
	c.Require().NotNil(resp.Msg.Skills, "skills echo")
	c.EqDeep([]string{"all"}, resp.Msg.GetSkills().GetItems(), "skills echo")

	s2 := connectapi.NewServer(nil)
	s2.SetChildLifecycle(&fakeLifecycle{settingsResult: protocol.SettingsResult{Notify: strp("result")}})
	r2, err := s2.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target", Notify: strp("result"),
	}))
	c.Require().NoError(err, "SetSettings")
	c.Nil(r2.Msg.Tools, "tools was not carried, so it must not be echoed")
	c.Nil(r2.Msg.McpServers, "mcp_servers was not carried, so it must not be echoed")
	c.Nil(r2.Msg.Skills, "skills was not carried, so it must not be echoed")
}
