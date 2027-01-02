// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui/rail"

	"github.com/multigres/testkit/assert"
)

// agentToolsClient is the ControlClient the agent tool checklist reaches:
// ListAgentTools for the listing and SetSettings for a save. Every call is
// recorded.
type agentToolsClient struct {
	rafikiv1connect.ControlClient

	mu           sync.Mutex
	listResp     *rafikiv1.ListAgentToolsResponse
	listErr      error
	listBlock    bool
	refreshFlags []bool
	listCalls    []string
	settingsReq  []*rafikiv1.SetSettingsRequest
	settingsErr  error
	warnings     []string
}

func (f *agentToolsClient) ListAgentTools(ctx context.Context, req *connect.Request[rafikiv1.ListAgentToolsRequest]) (*connect.Response[rafikiv1.ListAgentToolsResponse], error) {
	f.mu.Lock()
	f.refreshFlags = append(f.refreshFlags, req.Msg.GetRefresh())
	f.listCalls = append(f.listCalls, req.Msg.GetChildId())
	block, resp, err := f.listBlock, f.listResp, f.listErr
	f.mu.Unlock()
	if block {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (f *agentToolsClient) SetSettings(_ context.Context, req *connect.Request[rafikiv1.SetSettingsRequest]) (*connect.Response[rafikiv1.SetSettingsResponse], error) {
	f.mu.Lock()
	f.settingsReq = append(f.settingsReq, req.Msg)
	err := f.settingsErr
	warnings := append([]string{}, f.warnings...)
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	out := &rafikiv1.SetSettingsResponse{ChildId: req.Msg.GetChildId(), Warnings: warnings}
	if req.Msg.Tools != nil {
		out.Tools = &rafikiv1.StringList{Items: append([]string{}, req.Msg.Tools.GetItems()...)}
	}
	if req.Msg.McpServers != nil {
		out.McpServers = &rafikiv1.StringList{Items: append([]string{}, req.Msg.McpServers.GetItems()...)}
	}
	if req.Msg.Skills != nil {
		out.Skills = &rafikiv1.StringList{Items: append([]string{}, req.Msg.Skills.GetItems()...)}
	}
	return connect.NewResponse(out), nil
}

func (f *agentToolsClient) listings() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.listCalls...)
}

func (f *agentToolsClient) refreshes() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool{}, f.refreshFlags...)
}

func (f *agentToolsClient) settings() []*rafikiv1.SetSettingsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*rafikiv1.SetSettingsRequest{}, f.settingsReq...)
}

// agentToolsListing is a fundi agent's listing: a server with two tools, a
// small server, a server whose tools are not known, three built-in tools and
// two skills.
func agentToolsListing() *rafikiv1.ListAgentToolsResponse {
	return &rafikiv1.ListAgentToolsResponse{
		Servers: []*rafikiv1.AgentMcpServer{
			{
				Name: "alpha", Listed: true,
				ListedAt: timestamppb.New(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)),
				Tools: []*rafikiv1.AgentTool{
					{Name: "get_issue", Bytes: 100_000},
					{Name: "list_issues", Bytes: 100_000},
				},
			},
			{
				Name: "beta", Listed: true,
				Tools: []*rafikiv1.AgentTool{{Name: "search", Bytes: 4_000}},
			},
			{Name: "slack", Listed: false},
		},
		Tools: []*rafikiv1.AgentTool{
			{Name: "bash", Bytes: 4_000},
			{Name: "read", Bytes: 8_000},
			{Name: "write", Bytes: 8_000},
		},
		Skills: []*rafikiv1.AgentSkill{
			{Name: "probe", Description: "a skill the fixture planted"},
			{Name: "rafiki:writing-plans", Description: "Use when turning a design into a plan"},
		},
		ChosenMcpServers: &rafikiv1.StringList{Items: []string{"all"}},
		ChosenTools:      &rafikiv1.StringList{Items: []string{"all"}},
		ChosenSkills:     &rafikiv1.StringList{Items: []string{"all"}},
	}
}

// agentToolsListingWith is the fixture listing with explicit chosen lists.
func agentToolsListingWith(chosenServers, chosenTools, chosenSkills []string) *rafikiv1.ListAgentToolsResponse {
	resp := agentToolsListing()
	resp.ChosenMcpServers = &rafikiv1.StringList{Items: append([]string{}, chosenServers...)}
	if chosenTools == nil {
		resp.ChosenTools = nil
	} else {
		resp.ChosenTools = &rafikiv1.StringList{Items: append([]string{}, chosenTools...)}
	}
	if chosenSkills == nil {
		resp.ChosenSkills = nil
	} else {
		resp.ChosenSkills = &rafikiv1.StringList{Items: append([]string{}, chosenSkills...)}
	}
	return resp
}

// agentToolsClaudeListing is the same listing as a claude agent's: rafiki MCP
// servers alone, with no built-in tools or skills to choose.
func agentToolsClaudeListing(chosen []string) *rafikiv1.ListAgentToolsResponse {
	resp := agentToolsListingWith(chosen, nil, nil)
	return resp
}

// agentToolsPaneWith opens a checklist over a listing whose chosen lists are
// the given entries. All three arguments are explicit: "all" is the sentinel.
func agentToolsPaneWith(chosenServers, chosenTools, chosenSkills []string) *agentToolsPane {
	p := newAgentToolsPane("c_1", "alpha", false)
	p.installFirstListing(agentToolsListingWith(chosenServers, chosenTools, chosenSkills))
	return p
}

func agentToolsClaudePaneWith(chosen []string) *agentToolsPane {
	p := newAgentToolsPane("c_1", "alpha", true)
	p.installFirstListing(agentToolsClaudeListing(chosen))
	return p
}

func agentToolsCockpit(t *testing.T, client *agentToolsClient, kind string) *Cockpit {
	t.Helper()
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	sum := summaryFor("c_1", "alpha", 0)
	sum.Kind = kind
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.focus = focusRail
	c.selected = "c_1"
	c.client = client
	return c
}

// ── rendering: sections, the three box states, sizes and totals ─────────────

func TestAgentToolsChecklistShowsSectionsStatesCountsSizesAndTotals(t *testing.T) {
	ck := assert.NewCollecting(t)
	p := agentToolsPaneWith(
		[]string{"alpha/get_issue", "beta"},
		[]string{"bash"},
		[]string{"probe"})
	out := ansi.Strip(p.view(140, 40))
	for _, want := range []string{
		"Tools  alpha",
		"MCP servers",
		"[-] alpha",
		"1/2 tools",
		"[x] beta",
		"1/1 tools",
		"[ ] slack",
		"size not known",
		"Built-in tools",
		"[x] bash",
		"[ ] read",
		"Skills",
		"[x] probe",
		"a skill the fixture planted",
		"[ ] rafiki:writing-plans",
		"3 of 6 tools chosen",
		"~27k tokens estimated",
		"1 of 2 skills chosen",
		"ctrl+s save",
	} {
		ck.StrContains(out, want, "the checklist is missing %q", want)
	}
}

// A server with listed false shows size not known, can be chosen whole, and
// shows the error a listing reported.
func TestAgentToolsChecklistUnlistedServerIsChosenWholeAndShowsItsError(t *testing.T) {
	ck := assert.NewCollecting(t)
	listing := agentToolsListingWith([]string{"slack"}, []string{"all"}, []string{"all"})
	listing.Servers[2].Error = "connect slack: no answer within 10s"
	p := newAgentToolsPane("c_1", "alpha", false)
	p.installFirstListing(listing)

	slack := p.resp.GetServers()[2]
	ck.Eq(boxOn, p.sel.serverState(slack), "an unlisted server is chosen whole")
	out := ansi.Strip(p.view(160, 40))
	ck.StrContains(out, "size not known", "an unlisted server's size is unknown")
	ck.StrContains(out, "no answer within 10s", "the listing error is shown")

	c := agentToolsCockpit(t, &agentToolsClient{listResp: listing}, protocol.KindFundi)
	c.agentTools = p
	for i, r := range p.rows() {
		if r.kind == agentRowServer && r.server.GetName() == "slack" {
			p.cur = i
		}
	}
	row, ok := p.currentRow()
	ck.Require().True(ok, "a row is selected")
	ck.Eq("slack", row.server.GetName(), "the cursor is on the slack row")
	c.handleKey(keyMsg("space"))
	ck.Eq(boxOff, p.sel.serverState(slack), "space switches it off")
	ck.EqDeep([]string{}, p.sel.serverEntries(), "choosing it off leaves no server entries")
}

// ── entries: whole, partial, pattern, not here ──────────────────────────────

func TestAgentToolsChecklistEntriesWholePartialPatternAndNotHere(t *testing.T) {
	ck := assert.NewCollecting(t)
	listing := agentToolsListing()

	// Absent, ["all"] and a missing list are the everything sentinel.
	absent := agentToolsPaneWith([]string{"all"}, nil, nil)
	ck.EqDeep([]string{"all"}, absent.origServers, "absent servers")
	p := newAgentToolsPane("c_1", "alpha", false)
	p.installFirstListing(&rafikiv1.ListAgentToolsResponse{
		Servers: listing.GetServers(),
		Tools:   listing.GetTools(),
		Skills:  listing.GetSkills(),
	})
	ck.EqDeep([]string{"all"}, p.sel.serverEntries(), "missing chosen lists are everything")
	ck.EqDeep([]string{"all"}, p.sel.toolEntries(), "missing chosen tools are everything")
	ck.EqDeep([]string{"all"}, p.sel.skillEntries(), "missing chosen skills are everything")

	// Known empty is none.
	none := agentToolsPaneWith([]string{}, []string{}, []string{})
	ck.EqDeep([]string{}, none.sel.serverEntries(), "none servers")
	ck.EqDeep([]string{}, none.sel.toolEntries(), "none tools")
	ck.EqDeep([]string{}, none.sel.skillEntries(), "none skills")

	// A whole server is its name.
	whole := agentToolsPaneWith([]string{"beta"}, []string{"all"}, []string{"all"})
	ck.EqDeep([]string{"beta"}, whole.sel.serverEntries(), "whole server entry")

	// A partial server is one entry per chosen tool.
	partial := agentToolsPaneWith([]string{"alpha/get_issue"}, []string{"all"}, []string{"all"})
	ck.EqDeep([]string{"alpha/get_issue"}, partial.sel.serverEntries(), "partial server entry")
	alpha := partial.resp.GetServers()[0]
	ck.Eq(boxSome, partial.sel.serverState(alpha), "a partial server shows a partial box")
	ck.Eq(boxOn, partial.sel.toolState(alpha, "get_issue"), "the chosen tool is ticked")
	ck.Eq(boxOff, partial.sel.toolState(alpha, "list_issues"), "the other tool is not")
	// A partial entry set covering every tool of its server stays partial: an
	// untouched selection must not widen to the whole server. Editing the
	// server's tools canonicalises, so a tool toggled off and back on leaves the
	// server chosen whole.
	both := agentToolsPaneWith([]string{"alpha/get_issue", "alpha/list_issues"}, []string{"all"}, []string{"all"})
	ck.EqDeep([]string{"alpha/get_issue", "alpha/list_issues"}, both.sel.serverEntries(),
		"every tool of a server is not widened to the whole server")
	both.sel.toggleTool(alpha, "list_issues")
	both.sel.toggleTool(alpha, "list_issues")
	ck.EqDeep([]string{"alpha"}, both.sel.serverEntries(), "an edited partial that covers every tool is the whole server")

	// A stored pattern is shown by what it matches and canonicalises to those
	// servers; its section is untouched, so nothing is sent.
	pattern := agentToolsPaneWith([]string{"al*"}, []string{"all"}, []string{"all"})
	ck.Eq(boxOn, pattern.sel.serverState(pattern.resp.GetServers()[0]), "alpha matches al*")
	ck.Eq(boxOff, pattern.sel.serverState(pattern.resp.GetServers()[1]), "beta does not match al*")
	ck.EqDeep([]string{"alpha"}, pattern.sel.serverEntries(), "the pattern resolves to what it matches")
	ck.True(pattern.resp.GetServers()[0].GetName() == "alpha", "the matched server is alpha")

	// A pattern in a tool half selects exactly the tools it matches.
	toolPattern := agentToolsPaneWith([]string{"alpha/list*"}, []string{"all"}, []string{"all"})
	ck.EqDeep([]string{"alpha/list_issues"}, toolPattern.sel.serverEntries(), "a tool pattern selects its tool")
	ck.Eq(boxSome, toolPattern.sel.serverState(toolPattern.resp.GetServers()[0]), "the server is partial")

	// A pattern that matches nothing stays as a not-here row.
	missedPattern := agentToolsPaneWith([]string{"zzz*"}, []string{"all"}, []string{"all"})
	ck.EqDeep([]string{"zzz*"}, missedPattern.sel.serverEntries(), "a pattern matching nothing is kept")
	ck.EqDeep([]string{"zzz*"}, missedPattern.sel.notHereServers, "it is a not-here entry")

	// Names the listing does not have stay verbatim, marked not here.
	notHere := agentToolsPaneWith(
		[]string{"ghost", "alpha/nope"},
		[]string{"NoSuchTool"},
		[]string{"rafiki:ghost"})
	ck.EqDeep([]string{"ghost", "alpha/nope"}, notHere.sel.serverEntries(), "not-here servers are kept")
	ck.EqDeep([]string{"NoSuchTool"}, notHere.sel.toolEntries(), "not-here tools are kept")
	ck.EqDeep([]string{"rafiki:ghost"}, notHere.sel.skillEntries(), "not-here skills are kept")
	out := ansi.Strip(notHere.view(160, 40))
	for _, want := range []string{"ghost", "alpha/nope", "NoSuchTool", "rafiki:ghost", "not here"} {
		ck.StrContains(out, want, "the not-here row %q is drawn", want)
	}

	// Every section is unchanged by opening alone, pattern sections included.
	servers, tools, skills := pattern.changes()
	ck.Nil(servers, "an untouched pattern section is not a change")
	ck.Nil(tools, "tools unchanged")
	ck.Nil(skills, "skills unchanged")
}

// ── saving: confirmation, only changed sections, nothing when unchanged ─────

func TestAgentToolsChecklistAllLeftAloneSendsNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	c.agentTools = agentToolsPaneWith([]string{"all"}, []string{"all"}, []string{"all"})

	c.handleKey(ctrlKey('s'))
	ck.Nil(c.agentTools, "an unchanged save closes the checklist")
	ck.Len(client.settings(), 0, "an unchanged save must send nothing")
	ck.StrContains(c.notice, "no tool change for alpha", "notice")
}

func TestAgentToolsChecklistSaveAsksFirstAndSendsOnlyTheChangedSection(t *testing.T) {
	selectRow := func(p *agentToolsPane, kind agentToolsRowKind, name string) {
		for i, r := range p.rows() {
			switch {
			case r.kind == kind && r.server != nil && r.server.GetName() == name:
				p.cur = i
			case r.kind == kind && r.builtin == name:
				p.cur = i
			case r.kind == kind && r.skill == name:
				p.cur = i
			}
		}
	}
	for _, tc := range []struct {
		name       string
		chosen     []string
		selectKind agentToolsRowKind
		selectName string
		wantServer []string
		wantTools  []string
		wantSkills []string
	}{
		{
			name:       "servers alone",
			chosen:     []string{"alpha", "beta"},
			selectKind: agentRowServer,
			selectName: "slack",
			wantServer: []string{"alpha", "beta", "slack"},
		},
		{
			name:       "built-in tools alone",
			chosen:     []string{"all"},
			selectKind: agentRowBuiltin,
			selectName: "read",
			wantTools:  []string{"bash", "write"},
		},
		{
			name:       "skills alone",
			chosen:     []string{"all"},
			selectKind: agentRowSkill,
			selectName: "probe",
			wantSkills: []string{"rafiki:writing-plans"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			client := &agentToolsClient{listResp: agentToolsListing()}
			c := agentToolsCockpit(t, client, protocol.KindFundi)
			p := agentToolsPaneWith(tc.chosen, []string{"all"}, []string{"all"})
			c.agentTools = p
			selectRow(p, tc.selectKind, tc.selectName)
			c.handleKey(keyMsg("space"))

			_, cmd := c.handleKey(ctrlKey('s'))
			ck.Nil(cmd, "ctrl+s only raises the confirmation first")
			ck.Len(client.settings(), 0, "nothing is sent before the confirmation")
			screen := paneScreen(c)
			ck.StrContains(strings.Join(strings.Fields(screen), " "), agentToolsApplyLine,
				"the fundi confirmation line is shown")

			_, cmd = c.handleKey(keyMsg("y"))
			ck.Require().NotNil(cmd, "confirming returns the save command")
			delivered(t, c, cmd)

			reqs := client.settings()
			ck.Require().Len(reqs, 1, "one SetSettings call")
			if tc.wantServer == nil {
				ck.Nil(reqs[0].McpServers, "the unchanged servers list is not sent")
			} else {
				ck.EqDeep(tc.wantServer, reqs[0].GetMcpServers().GetItems(), "servers sent")
			}
			if tc.wantTools == nil {
				ck.Nil(reqs[0].Tools, "the unchanged tools list is not sent")
			} else {
				ck.EqDeep(tc.wantTools, reqs[0].GetTools().GetItems(), "tools sent")
			}
			if tc.wantSkills == nil {
				ck.Nil(reqs[0].Skills, "the unchanged skills list is not sent")
			} else {
				ck.EqDeep(tc.wantSkills, reqs[0].GetSkills().GetItems(), "skills sent")
			}
			ck.Nil(c.agentTools, "a saved checklist closes")
			ck.StrContains(c.notice, "settings updated for alpha", "notice")
		})
	}
}

// A claude agent's checklist has the MCP servers section alone, shows the
// claude restart line, and saves only mcp_servers.
func TestAgentToolsChecklistClaudeAgentHasOnlyMCPServers(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsClaudeListing([]string{"alpha"})}
	c := agentToolsCockpit(t, client, protocol.KindClaude)
	p := agentToolsClaudePaneWith([]string{"alpha"})
	c.agentTools = p

	out := ansi.Strip(p.view(140, 40))
	ck.StrContains(out, "Rafiki MCP servers  alpha", "the claude title names the servers")
	ck.StrContains(out, "MCP servers", "the servers section is drawn")
	ck.NotStrContains(out, "Built-in tools", "a claude agent has no built-in tools section")
	ck.NotStrContains(out, "Skills", "a claude agent has no skills section")
	ck.NotStrContains(out, agentToolsApplyLine, "a claude agent shows the restart line, not the fundi one")

	// Choose beta whole.
	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("space"))
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "ctrl+s only confirms")
	ck.StrContains(strings.Join(strings.Fields(paneScreen(c)), " "), claudeToolsRestartLine,
		"the claude confirmation names the restart")
	_, cmd = c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm returns the save command")
	delivered(t, c, cmd)

	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.EqDeep([]string{"alpha", "beta"}, reqs[0].GetMcpServers().GetItems(), "servers changed list")
	ck.Nil(reqs[0].Tools, "a claude agent sends no tools")
	ck.Nil(reqs[0].Skills, "a claude agent sends no skills")
	ck.Nil(c.agentTools, "a saved checklist closes")
}

// A failed save keeps the checklist open with the error, and a warning the
// response carries lands in the notice.
func TestAgentToolsChecklistSaveFailureAndWarnings(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{
		listResp:    agentToolsListing(),
		settingsErr: connect.NewError(connect.CodeInvalidArgument, errors.New("no tool is named \"ghost\"")),
	}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"ghost"}, []string{"all"}, []string{"all"})
	c.agentTools = p
	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm")
	delivered(t, c, cmd)

	ck.NotNil(c.agentTools, "a failed save keeps the checklist open")
	ck.StrContains(paneScreen(c), `no tool is named "ghost"`, "the error is shown")
	ck.False(p.busy, "busy clears for a retry")

	client.settingsErr = nil
	client.warnings = []string{"the change is stored and applies when the agent is next resumed"}
	c.handleKey(ctrlKey('s'))
	_, cmd = c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "retry confirm")
	delivered(t, c, cmd)
	ck.StrContains(c.notice, "the change is stored and applies when the agent is next resumed",
		"the daemon's warning is shown in the notice")
}

// ── refresh, filter, section switch, fencing, errors ────────────────────────

func TestAgentToolsChecklistRefreshAsksAgainAndKeepsTheChoice(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"beta"}, []string{"bash"}, []string{"probe"})
	c.agentTools = p

	fresh := agentToolsListingWith([]string{"all"}, []string{"all"}, []string{"all"})
	fresh.Servers = append(fresh.Servers, &rafikiv1.AgentMcpServer{
		Name: "github", Listed: true,
		Tools: []*rafikiv1.AgentTool{{Name: "open_pr", Bytes: 8_000}},
	})
	fresh.Servers[2].Error = "connect slack: dial tcp: refused"
	client.listResp = fresh

	_, cmd := c.handleKey(keyMsg("r"))
	ck.Require().NotNil(cmd, "r lists again")
	ck.StrContains(paneScreen(c), "what this agent could have", "a refresh shows the asking line")
	delivered(t, c, cmd)

	ck.EqDeep([]bool{true}, client.refreshes(), "r asks with refresh set")
	out := paneScreen(c)
	ck.StrContains(out, "github", "the new listing is drawn")
	ck.StrContains(out, "[x] beta", "the choice survives the refresh")
	ck.StrContains(out, "refused", "the refresh error is shown")
	servers, tools, skills := p.changes()
	ck.Nil(servers, "a refresh does not change the selection")
	ck.Nil(tools, "tools unchanged")
	ck.Nil(skills, "skills unchanged")
}

// A filter narrows servers and tools by name, and esc clears it before closing.
func TestAgentToolsChecklistFiltersByName(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"all"}, []string{"all"}, []string{"all"})
	c.agentTools = p

	c.handleKey(keyMsg("/"))
	typeText(c, "write")
	out := paneScreen(c)
	ck.StrContains(out, "Filter: write", "the filter line")
	ck.StrContains(out, "write", "the matching built-in stays")
	ck.NotStrContains(out, "beta", "a non-matching server is hidden")
	ck.NotStrContains(out, "probe", "a non-matching skill is hidden")

	c.handleKey(keyMsg("esc"))
	ck.NotNil(c.agentTools, "esc clears a filter before closing")
	ck.StrContains(paneScreen(c), "alpha", "the full list is back")
	c.handleKey(keyMsg("esc"))
	ck.Nil(c.agentTools, "a second esc closes")
}

// a and n choose all or none of the section the cursor is in.
func TestAgentToolsChecklistSectionSwitchSelectsAllOrNone(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{}, []string{}, []string{})
	c.agentTools = p

	// The cursor starts on the servers section.
	c.handleKey(keyMsg("a"))
	ck.EqDeep([]string{"alpha", "beta", "slack"}, p.sel.serverEntries(), "a chooses every listed server")
	c.handleKey(keyMsg("n"))
	ck.EqDeep([]string{}, p.sel.serverEntries(), "n chooses none of the servers")

	// On the built-in section, n and a act there only.
	setCursorKind := func(kind agentToolsRowKind) {
		for i, r := range p.rows() {
			if r.kind == kind {
				p.cur = i
				return
			}
		}
	}
	setCursorKind(agentRowBuiltin)
	c.handleKey(keyMsg("a"))
	ck.EqDeep([]string{"bash", "read", "write"}, p.sel.toolEntries(), "a restores all built-ins")
	ck.EqDeep([]string{}, p.sel.serverEntries(), "the server section is left alone")
	c.handleKey(keyMsg("n"))
	ck.EqDeep([]string{}, p.sel.toolEntries(), "n clears the built-in section")

	// On the skills section.
	setCursorKind(agentRowSkill)
	c.handleKey(keyMsg("a"))
	ck.EqDeep([]string{"probe", "rafiki:writing-plans"}, p.sel.skillEntries(), "a restores all skills")
	ck.EqDeep([]string{}, p.sel.toolEntries(), "the built-in section is left alone")
	c.handleKey(keyMsg("n"))
	ck.EqDeep([]string{}, p.sel.skillEntries(), "n clears the skills section")
}

// An answer for another agent, a stale pane or a superseded sequence is ignored.
func TestAgentToolsChecklistIgnoresAForeignAnswer(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := newAgentToolsPane("c_1", "alpha", false)
	p.loading = true
	p.seq = 2
	c.agentTools = p

	c.Update(agentToolsListMsg{origin: p, childID: "c_2", seq: 2, resp: client.listResp})
	ck.Nil(p.resp, "another agent's answer is ignored")
	c.Update(agentToolsListMsg{origin: p, childID: "c_1", seq: 1, resp: client.listResp})
	ck.Nil(p.resp, "a superseded sequence is ignored")
	other := newAgentToolsPane("c_1", "alpha", false)
	c.Update(agentToolsListMsg{origin: other, childID: "c_1", seq: 2, resp: client.listResp})
	ck.Nil(p.resp, "a closed pane's answer is ignored")
	ck.True(p.loading, "the pane is still waiting")

	c.Update(agentToolsListMsg{origin: p, childID: "c_1", seq: 2, resp: client.listResp})
	ck.NotNil(p.resp, "the right answer lands")
}

// Esc closes while the listing is still being asked for; the late answer lands
// nowhere.
func TestAgentToolsChecklistEscWhileWaitingCloses(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing(), listBlock: true}
	c := agentToolsCockpit(t, client, protocol.KindFundi)

	node := rail.Node{ChildID: "c_1", Name: "alpha", Kind: protocol.KindFundi,
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	c.settingsForm = f
	cmd := c.openAgentToolsFromSettings(f)
	p := c.agentTools
	ck.Require().NotNil(p, "the checklist opened")
	ck.True(p.loading, "it opens loading")
	ck.StrContains(paneScreen(c), "Asking what this agent could have…", "the asking line")

	c.handleKey(keyMsg("esc"))
	ck.Nil(c.agentTools, "esc closes while waiting")
	c.Update(agentToolsListMsg{origin: p, childID: "c_1", seq: p.seq, resp: client.listResp})
	ck.Nil(c.agentTools, "the late answer does not reopen the checklist")

	delivered(t, c, cmd)
	ck.Nil(c.agentTools, "the delivered answer opens nothing")
	ck.Require().Len(client.listings(), 1, "the listing named the child")
	ck.Eq("c_1", client.listings()[0], "the listing names the child")
}

func TestAgentToolsChecklistErrors(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := newAgentToolsPane("c_1", "alpha", false)
	p.loading = true
	p.seq = 1
	c.agentTools = p

	c.Update(agentToolsListMsg{origin: p, childID: "c_1", seq: 1,
		err: connect.NewError(connect.CodeUnimplemented, errors.New("unknown method"))})
	ck.StrContains(paneScreen(c), "This daemon cannot list an agent's tools; upgrade it.", "unimplemented message")
	ck.False(p.loading, "an error ends the wait")

	p2 := newAgentToolsPane("c_1", "alpha", false)
	p2.loading = true
	p2.seq = 1
	c.agentTools = p2
	c.Update(agentToolsListMsg{origin: p2, childID: "c_1", seq: 1,
		err: connect.NewError(connect.CodeInternal, errors.New("listing exploded"))})
	ck.StrContains(paneScreen(c), "listing exploded", "other errors carry the daemon's text")

	p3 := newAgentToolsPane("c_1", "alpha", false)
	p3.loading = true
	p3.seq = 1
	c.agentTools = p3
	c.Update(agentToolsListMsg{origin: p3, childID: "c_1", seq: 1,
		err: connect.NewError(connect.CodeUnavailable, errors.New("definitions store unavailable"))})
	ck.StrContains(paneScreen(c), "definitions store unavailable", "an outage carries the daemon's text")
}

// ── the settings form's rows and the checklist they open ────────────────────

func TestSettingsFormAgentToolsRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	fundi := newSettingsForm("c_1", "alpha", rail.Node{ChildID: "c_1", Name: "alpha",
		Kind: protocol.KindFundi, ExecutorSetKnown: true}, nil, nil)
	ck.StrContains(ansi.Strip(fundi.view(120, 40)), "Tools", "a fundi agent's form has a Tools row")
	out := ansi.Strip(fundi.view(120, 40))
	ck.StrContains(out, "⏎ to choose", "the Tools row names the key that opens the checklist")
	ck.NotStrContains(out, "Claude's own tools", "a fundi agent has no Claude row")

	claude := newSettingsForm("c_1", "alpha", rail.Node{ChildID: "c_1", Name: "alpha",
		Kind: protocol.KindClaude, ExecutorSetKnown: true}, nil, nil)
	out = ansi.Strip(claude.view(120, 40))
	ck.StrContains(out, "Rafiki MCP servers", "a claude agent's form has a Rafiki MCP servers row")
	ck.StrContains(out, "Claude's own tools", "beside its existing Claude own tools row")
	ck.NotStrContains(out, "\nTools\n", "a claude agent has no rafiki Tools row")

	// A script agent has no rafiki tools to choose.
	script := newSettingsForm("c_1", "alpha", rail.Node{ChildID: "c_1", Name: "alpha",
		Kind: protocol.KindScript, ExecutorSetKnown: true}, nil, nil)
	ck.NotStrContains(ansi.Strip(script.view(120, 40)), "Tools", "a script row has no Tools row")

	// The focus ring reaches both new rows and stops on each.
	for _, kind := range []string{protocol.KindFundi, protocol.KindClaude} {
		f := newSettingsForm("c_1", "alpha", rail.Node{ChildID: "c_1", Name: "alpha",
			Kind: kind, ExecutorSetKnown: true}, nil, nil)
		f.focus = settingsFieldExecutors
		seen := map[int]bool{}
		for range settingsFieldCount {
			f.moveFocus(+1)
			seen[f.focus] = true
		}
		if kind == protocol.KindFundi {
			ck.True(seen[settingsFieldAgentTools], "a fundi form's ring reaches Tools")
			ck.False(seen[settingsFieldAgentMCPServers], "a fundi form has no Rafiki MCP servers row")
			ck.False(seen[settingsFieldClaudeTools], "a fundi form has no Claude row")
		} else {
			ck.True(seen[settingsFieldAgentMCPServers], "a claude form's ring reaches Rafiki MCP servers")
			ck.True(seen[settingsFieldClaudeTools], "a claude form's ring reaches Claude's own tools")
			ck.False(seen[settingsFieldAgentTools], "a claude form has no rafiki Tools row")
		}
	}
}

func TestSettingsFormEnterOnAgentToolsRowOpensTheChecklist(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	node := rail.Node{ChildID: "c_1", Name: "alpha", Kind: protocol.KindFundi,
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	c.settingsForm = f

	for f.focus != settingsFieldAgentTools {
		f.moveFocus(+1)
	}
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter on the Tools row opens the checklist")
	ck.Require().NotNil(c.agentTools, "checklist open")
	ck.Eq(f, c.settingsForm, "the form stays behind the checklist")
	ck.True(c.agentTools.fundi(), "a fundi agent's checklist lists every section")

	delivered(t, c, cmd)
	ck.EqDeep([]string{"c_1"}, client.listings(), "the listing names the child")
	ck.NotNil(c.agentTools.resp, "the listing landed")
	row, ok := c.agentTools.currentRow()
	ck.Require().True(ok, "a row is selected")
	ck.Eq(agentToolsSectionServers, row.section, "the row opens at the top")
}

func TestSettingsFormEnterOnRafikiMCPServersRowOpensTheClaudeChecklist(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsClaudeListing([]string{"all"})}
	c := agentToolsCockpit(t, client, protocol.KindClaude)
	node := rail.Node{ChildID: "c_1", Name: "alpha", Kind: protocol.KindClaude,
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	c.settingsForm = f

	for f.focus != settingsFieldAgentMCPServers {
		f.moveFocus(+1)
	}
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter on the Rafiki MCP servers row opens the checklist")
	ck.Require().NotNil(c.agentTools, "checklist open")
	ck.True(c.agentTools.claude, "the checklist lists the MCP servers section alone")

	delivered(t, c, cmd)
	ck.NotNil(c.agentTools.resp, "the listing landed")
	_, order := c.agentTools.sections()
	ck.EqDeep([]int{agentToolsSectionServers}, order, "only the MCP servers section is drawn")
}

// A stored pattern in an untouched section is sent unchanged because the
// section is not sent at all: changing only the skills leaves mcp_servers out.
func TestAgentToolsChecklistUntouchedPatternSectionIsNotSent(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListing()}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"al*"}, []string{"all"}, []string{"all"})
	c.agentTools = p

	for i, r := range p.rows() {
		if r.kind == agentRowSkill && r.skill == "probe" {
			p.cur = i
		}
	}
	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm")
	delivered(t, c, cmd)

	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.Nil(reqs[0].McpServers, "the untouched pattern section is not sent")
	ck.Nil(reqs[0].Tools, "the untouched tools section is not sent")
	ck.EqDeep([]string{"rafiki:writing-plans"}, reqs[0].GetSkills().GetItems(), "only the changed skills are sent")
}

// ── refresh and widening rules ──────────────────────────────────────────────

// An edit made before a refresh survives it: the originals come from the new
// listing's chosen lists, so the edited section is still a change and ctrl+s
// sends it.
func TestAgentToolsChecklistRefreshKeepsAnEditMadeBeforeIt(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListingWith([]string{"alpha"}, []string{"all"}, []string{"all"})}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"alpha"}, []string{"all"}, []string{"all"})
	c.agentTools = p

	// Toggle beta on, then refresh. The daemon's baseline is still ["alpha"].
	for i, r := range p.rows() {
		if r.kind == agentRowServer && r.server.GetName() == "beta" {
			p.cur = i
		}
	}
	c.handleKey(keyMsg("space"))
	delivered(t, c, c.handleKeyAndCmd(keyMsg("r")))

	servers, tools, skills := p.changes()
	ck.Require().NotNil(servers, "the edit made before the refresh is still a change")
	ck.EqDeep([]string{"alpha", "beta"}, *servers, "the edit survives the refresh")
	ck.Nil(tools, "tools unchanged")
	ck.Nil(skills, "skills unchanged")

	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm")
	delivered(t, c, cmd)
	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.EqDeep([]string{"alpha", "beta"}, reqs[0].GetMcpServers().GetItems(),
		"a refresh does not drop the edit")
}

// An untouched pattern section takes the new listing's baseline on a refresh:
// a server the pattern now matches does not turn the section into a change.
func TestAgentToolsChecklistRefreshKeepsAnUntouchedPatternUnchanged(t *testing.T) {
	ck := assert.NewCollecting(t)
	grown := agentToolsListingWith([]string{"al*"}, []string{"all"}, []string{"all"})
	grown.Servers = append(grown.Servers, &rafikiv1.AgentMcpServer{
		Name: "alpine", Listed: true,
		Tools: []*rafikiv1.AgentTool{{Name: "ping", Bytes: 4_000}},
	})
	client := &agentToolsClient{listResp: grown}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"al*"}, []string{"all"}, []string{"all"})
	c.agentTools = p
	ck.EqDeep([]string{"alpha"}, p.sel.serverEntries(), "the pattern matches alpha in the first listing")

	delivered(t, c, c.handleKeyAndCmd(keyMsg("r")))
	servers, tools, skills := p.changes()
	ck.Nil(servers, "a newly matched server does not make an untouched pattern a change")
	ck.Nil(tools, "tools unchanged")
	ck.Nil(skills, "skills unchanged")
	ck.EqDeep([]string{"alpha", "alpine"}, p.sel.serverEntries(), "the pattern now matches both servers")

	c.handleKey(ctrlKey('s'))
	ck.Nil(c.agentTools, "an unchanged save closes")
	ck.Len(client.settings(), 0, "an untouched pattern section sends nothing")
}

// An untouched partial server is not widened to the whole server when the
// operator edits another server: its stored <server>/<tool> entries are kept.
func TestAgentToolsChecklistDoesNotWidenAnUntouchedPartialServer(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &agentToolsClient{listResp: agentToolsListingWith(
		[]string{"alpha/get_issue", "alpha/list_issues"}, []string{"all"}, []string{"all"})}
	c := agentToolsCockpit(t, client, protocol.KindFundi)
	p := agentToolsPaneWith([]string{"alpha/get_issue", "alpha/list_issues"}, []string{"all"}, []string{"all"})
	c.agentTools = p

	for i, r := range p.rows() {
		if r.kind == agentRowServer && r.server.GetName() == "beta" {
			p.cur = i
		}
	}
	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm")
	delivered(t, c, cmd)

	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.EqDeep([]string{"alpha/get_issue", "alpha/list_issues", "beta"}, reqs[0].GetMcpServers().GetItems(),
		"alpha keeps its partial entries; beta is added whole")
	ck.Nil(reqs[0].Tools, "tools unchanged")
	ck.Nil(reqs[0].Skills, "skills unchanged")
}

// A claude form's focus ring follows the order the rows are drawn in:
// Rafiki MCP servers above Claude's own tools.
func TestSettingsFormClaudeRowOrderMatchesFocusOrder(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newSettingsForm("c_1", "alpha", rail.Node{ChildID: "c_1", Name: "alpha",
		Kind: protocol.KindClaude, ExecutorSetKnown: true}, nil, nil)
	out := ansi.Strip(f.view(120, 40))
	serversAt := strings.Index(out, "Rafiki MCP servers")
	ownAt := strings.Index(out, "Claude's own tools")
	ck.Require().True(serversAt >= 0 && ownAt >= 0, "both checklist rows are drawn")
	ck.True(serversAt < ownAt, "Rafiki MCP servers is drawn above Claude's own tools")

	f.focus = settingsFieldProviderKeys
	f.moveFocus(+1)
	ck.Eq(settingsFieldAgentMCPServers, f.focus, "after provider keys comes Rafiki MCP servers")
	f.moveFocus(+1)
	ck.Eq(settingsFieldClaudeTools, f.focus, "then Claude's own tools")
	f.moveFocus(+1)
	ck.Eq(settingsFieldExecutors, f.focus, "wrapping past the hidden Tools row to the top")
	f.moveFocus(-1)
	ck.Eq(settingsFieldClaudeTools, f.focus, "and back up to Claude's own tools")

	fundi := newSettingsForm("c_1", "alpha", rail.Node{ChildID: "c_1", Name: "alpha",
		Kind: protocol.KindFundi, ExecutorSetKnown: true}, nil, nil)
	fundi.focus = settingsFieldProviderKeys
	fundi.moveFocus(+1)
	ck.Eq(settingsFieldAgentTools, fundi.focus, "a fundi form goes from provider keys to Tools")
}
