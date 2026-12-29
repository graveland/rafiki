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

// claudeToolsClient is the ControlClient the checklist reaches: ListClaudeTools
// for the listing and SetSettings for a save. Every call is recorded.
type claudeToolsClient struct {
	rafikiv1connect.ControlClient

	mu           sync.Mutex
	listResp     *rafikiv1.ListClaudeToolsResponse
	listErr      error
	listBlock    bool
	refreshFlags []bool
	settingsReq  []*rafikiv1.SetSettingsRequest
	settingsErr  error
	warnings     []string
	listCalls    []string
	// planResp and planErr answer a ListClaudeTools call that names a planned
	// spawn instead of a child; plans records those calls. planChoiceErr fails
	// only the choice_only ask, so a listing can succeed while the ask fails.
	planResp      *rafikiv1.ListClaudeToolsResponse
	planErr       error
	planChoiceErr error
	plans         []*rafikiv1.ListClaudeToolsRequest
}

func (f *claudeToolsClient) ListClaudeTools(ctx context.Context, req *connect.Request[rafikiv1.ListClaudeToolsRequest]) (*connect.Response[rafikiv1.ListClaudeToolsResponse], error) {
	f.mu.Lock()
	f.refreshFlags = append(f.refreshFlags, req.Msg.GetRefresh())
	f.listCalls = append(f.listCalls, req.Msg.GetChildId())
	block, resp, err := f.listBlock, f.listResp, f.listErr
	if req.Msg.GetSpawn() != nil {
		f.plans = append(f.plans, req.Msg)
		resp, err = f.planResp, f.planErr
		if req.Msg.GetChoiceOnly() && f.planChoiceErr != nil {
			err = f.planChoiceErr
		}
	}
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

// planRequests is every ListClaudeTools call that named a planned spawn.
func (f *claudeToolsClient) planRequests() []*rafikiv1.ListClaudeToolsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*rafikiv1.ListClaudeToolsRequest{}, f.plans...)
}

// answerPlan sets the answer for a planned-spawn call.
func (f *claudeToolsClient) answerPlan(resp *rafikiv1.ListClaudeToolsResponse, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.planResp, f.planErr = resp, err
}

// answerChoiceErr sets the failure of the choice_only ask alone.
func (f *claudeToolsClient) answerChoiceErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.planChoiceErr = err
}

func (f *claudeToolsClient) SetSettings(_ context.Context, req *connect.Request[rafikiv1.SetSettingsRequest]) (*connect.Response[rafikiv1.SetSettingsResponse], error) {
	f.mu.Lock()
	f.settingsReq = append(f.settingsReq, req.Msg)
	err := f.settingsErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	warnings := append([]string{}, f.warnings...)
	f.mu.Unlock()
	out := &rafikiv1.SetSettingsResponse{ChildId: req.Msg.GetChildId(), Warnings: warnings}
	if req.Msg.ClaudeMcpServers != nil {
		out.ClaudeMcpServers = &rafikiv1.StringList{Items: append([]string{}, req.Msg.ClaudeMcpServers.GetItems()...)}
	}
	if req.Msg.ClaudeTools != nil {
		out.ClaudeTools = &rafikiv1.StringList{Items: append([]string{}, req.Msg.ClaudeTools.GetItems()...)}
	}
	return connect.NewResponse(out), nil
}

func (f *claudeToolsClient) listings() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.listCalls...)
}

func (f *claudeToolsClient) refreshes() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool{}, f.refreshFlags...)
}

func (f *claudeToolsClient) settings() []*rafikiv1.SetSettingsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*rafikiv1.SetSettingsRequest{}, f.settingsReq...)
}

// claudeToolsListing is a listing with every shape the checklist draws: a small
// whole server, a partial server large enough for the token estimate, a server
// with no tools, and three built-in tools.
func claudeToolsListing(listedAt time.Time) *rafikiv1.ListClaudeToolsResponse {
	return &rafikiv1.ListClaudeToolsResponse{
		ListedAt: timestamppb.New(listedAt),
		Servers: []*rafikiv1.ClaudeMcpServer{
			{
				Name: "claude_docs", ShortName: "claude_docs", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{{Name: "search_docs", Bytes: 4_000}},
			},
			{
				Name: "claude_ai_Linear", ShortName: "linear", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{
					{Name: "create_issue", Bytes: 100_000},
					{Name: "list_issues", Bytes: 100_000},
					{Name: "get_issue", Bytes: 100_000},
					{Name: "update_issue", Bytes: 100_000},
					{Name: "comment_issue", Bytes: 90_000},
					{Name: "close_issue", Bytes: 90_000},
				},
			},
			{Name: "slack", ShortName: "slack", Status: "needs-auth"},
		},
		Builtins: []*rafikiv1.ClaudeTool{
			{Name: "Skill", Bytes: 4_000},
			{Name: "WebSearch", Bytes: 4_000},
			{Name: "TaskStop", Bytes: 4_000},
		},
	}
}

// sharedShortListing has two listed servers sharing one short name, the
// connector and its plugin twin.
func sharedShortListing() *rafikiv1.ListClaudeToolsResponse {
	return &rafikiv1.ListClaudeToolsResponse{
		Servers: []*rafikiv1.ClaudeMcpServer{
			{Name: "claude_ai_Linear", ShortName: "linear", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{{Name: "a", Bytes: 4}, {Name: "b", Bytes: 4}}},
			{Name: "plugin_linear_linear", ShortName: "linear", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{{Name: "a", Bytes: 4}, {Name: "b", Bytes: 4}}},
		},
	}
}

// shortNameClashListing is a config server named exactly like the connectors'
// short name, beside the connector and its plugin twin.
func shortNameClashListing() *rafikiv1.ListClaudeToolsResponse {
	return &rafikiv1.ListClaudeToolsResponse{
		Servers: []*rafikiv1.ClaudeMcpServer{
			{Name: "claude_ai_Linear", ShortName: "linear", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{{Name: "a", Bytes: 4}, {Name: "b", Bytes: 4}}},
			{Name: "plugin_linear_linear", ShortName: "linear", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{{Name: "a", Bytes: 4}, {Name: "b", Bytes: 4}}},
			{Name: "linear", ShortName: "linear", Status: "connected",
				Tools: []*rafikiv1.ClaudeTool{{Name: "a", Bytes: 4}, {Name: "b", Bytes: 4}}},
		},
	}
}

func claudeToolsCockpit(t *testing.T, client *claudeToolsClient) *Cockpit {
	t.Helper()
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	sum := summaryFor("c_1", "alpha", 0)
	sum.Kind = protocol.KindClaude
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.focus = focusRail
	c.selected = "c_1"
	c.client = client
	return c
}

func claudeChoiceFor(resp *rafikiv1.ListClaudeToolsResponse, servers []string, serversKnown bool, tools []string, toolsKnown bool) claudeToolsChoice {
	ch := newClaudeToolsChoice(resp)
	ch.reset(claudeEntriesFromStored(servers, serversKnown), claudeEntriesFromStored(tools, toolsKnown))
	return ch
}

// ── rendering: the three box states, their counts and sizes ─────────────────

func TestClaudeToolsChecklistShowsStatesCountsSizesAndAge(t *testing.T) {
	ck := assert.NewCollecting(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift",
		[]string{"claude_docs", "linear/create_issue", "linear/list_issues", "linear/get_issue", "linear/update_issue"}, true,
		nil, false)
	p.now = func() time.Time { return now }
	p.installFirstListing(claudeToolsListing(now.Add(-3 * time.Minute)))

	out := ansi.Strip(p.view(140, 40))
	for _, want := range []string{
		"Claude tools  alpha",
		"[x] claude_docs",
		"1/1 tools",
		"[-] linear",
		"4/6 tools",
		"~145k",
		"[ ] slack",
		"needs-auth",
		"Built-in tools",
		"[x] Skill",
		"8 of 10 tools chosen, ~104k tokens estimated",
		"listed 3m ago",
		"ctrl+s save",
	} {
		ck.StrContains(out, want, "the checklist is missing %q", want)
	}
}

// A server with no tools still shows a box and can be chosen.
func TestClaudeToolsChecklistChoosesAServerWithoutTools(t *testing.T) {
	ck := assert.NewCollecting(t)
	resp := claudeToolsListing(time.Now())
	ch := claudeChoiceFor(resp, []string{"slack"}, true, nil, false)
	ck.Eq(boxOn, ch.serverState(resp.GetServers()[2]), "a server with no tools is chosen whole")
	ch.toggleServer(resp.GetServers()[2])
	ck.Eq(boxOff, ch.serverState(resp.GetServers()[2]), "space switches it off")
	ck.EqDeep([]string{}, ch.serverEntries(), "choosing it off leaves no server entries")
}

// ── entries: whole, partial, shared short name, not here ───────────────────

func TestClaudeToolsChecklistEntries(t *testing.T) {
	ck := assert.NewCollecting(t)
	resp := claudeToolsListing(time.Now())

	// Absent and ["all"] are the everything sentinel while untouched.
	absent := claudeChoiceFor(resp, nil, false, nil, false)
	ck.EqDeep([]string{"all"}, absent.serverEntries(), "absent servers")
	ck.EqDeep([]string{"all"}, absent.toolEntries(), "absent tools")
	all := claudeChoiceFor(resp, []string{"all"}, true, []string{"all"}, true)
	ck.EqDeep([]string{"all"}, all.serverEntries(), "all servers")
	ck.EqDeep([]string{"all"}, all.toolEntries(), "all tools")

	// Known empty is none.
	none := claudeChoiceFor(resp, []string{}, true, []string{}, true)
	ck.EqDeep([]string{}, none.serverEntries(), "none servers")
	ck.EqDeep([]string{}, none.toolEntries(), "none tools")

	// A whole server is its short name; a partial server is one entry per tool.
	whole := claudeChoiceFor(resp, []string{"claude_docs"}, true, nil, false)
	ck.EqDeep([]string{"claude_docs"}, whole.serverEntries(), "whole server entry")
	partial := claudeChoiceFor(resp, []string{"linear/create_issue", "linear/list_issues"}, true, nil, false)
	ck.EqDeep([]string{"linear/create_issue", "linear/list_issues"}, partial.serverEntries(), "partial server entries")

	// Shared short name: one chosen uses the full name, both chosen the short one.
	shared := sharedShortListing()
	onlyFirst := claudeChoiceFor(shared, []string{"claude_ai_Linear"}, true, nil, false)
	ck.EqDeep([]string{"claude_ai_Linear"}, onlyFirst.serverEntries(), "only one sharing the short name needs the full name")
	both := claudeChoiceFor(shared, []string{"claude_ai_Linear", "plugin_linear_linear"}, true, nil, false)
	ck.EqDeep([]string{"linear"}, both.serverEntries(), "both chosen share one short entry")
	shortBoth := claudeChoiceFor(shared, []string{"linear"}, true, nil, false)
	ck.EqDeep([]string{"linear"}, shortBoth.serverEntries(), "a short entry chooses every server that shares it")

	// A partial server sharing its short name with an unchosen twin writes the
	// full name, because a short tool entry would also select the twin.
	partialOnlyOne := claudeChoiceFor(shared, []string{"claude_ai_Linear/a"}, true, nil, false)
	ck.EqDeep([]string{"claude_ai_Linear/a"}, partialOnlyOne.serverEntries(),
		"a partial server whose twin is not chosen writes the full name")
	bothPartial := claudeChoiceFor(shared, []string{"claude_ai_Linear/a", "plugin_linear_linear/a"}, true, nil, false)
	ck.EqDeep([]string{"claude_ai_Linear/a", "plugin_linear_linear/a"}, bothPartial.serverEntries(),
		"two partial twins each write their full name")
	// When the twin is wholly chosen, a short tool entry adds nothing to it.
	mixed := claudeChoiceFor(shared, []string{"claude_ai_Linear", "plugin_linear_linear/a"}, true, nil, false)
	ck.EqDeep([]string{"claude_ai_Linear", "linear/a"}, mixed.serverEntries(),
		"a partial server whose twin is wholly chosen keeps the short name")

	// Names the listing does not have stay verbatim, marked not here.
	notHere := claudeChoiceFor(resp, []string{"ghost", "linear/nope"}, true, []string{"NoSuchTool"}, true)
	ck.EqDeep([]string{"ghost", "linear/nope"}, notHere.serverEntries(), "not-here servers are kept")
	ck.EqDeep([]string{"NoSuchTool"}, notHere.toolEntries(), "not-here tools are kept")
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", []string{"ghost", "linear/nope"}, true, []string{"NoSuchTool"}, true)
	p.installFirstListing(resp)
	out := ansi.Strip(p.view(140, 40))
	ck.StrContains(out, "ghost", "a missing server row is drawn")
	ck.StrContains(out, "linear/nope", "a missing tool row is drawn")
	ck.StrContains(out, "NoSuchTool", "a missing built-in is drawn")
	ck.StrContains(out, "not here", "missing rows say not here")
}

// An exact server name wins over a short name in the listing too: a config
// server named "linear" beside the connector twins is chosen alone by `linear`,
// and a short tool entry resolves to it alone.
func TestClaudeToolsChecklistExactNameWinsOverShortName(t *testing.T) {
	ck := assert.NewCollecting(t)
	resp := shortNameClashListing()
	connector, plugin, config := resp.GetServers()[0], resp.GetServers()[1], resp.GetServers()[2]

	// `linear` names the exact-named config server and nothing else.
	exact := claudeChoiceFor(resp, []string{"linear"}, true, nil, false)
	ck.Eq(boxOn, exact.serverState(config), "the exact-named server is chosen")
	ck.Eq(boxOff, exact.serverState(connector), "the connector is off")
	ck.Eq(boxOff, exact.serverState(plugin), "the plugin twin is off")
	ck.EqDeep([]string{"linear"}, exact.serverEntries(), "the config server's own name is its entry")
	ck.True(claudeServerMatches(resp, "linear", config), "exact name matches the config server")
	ck.False(claudeServerMatches(resp, "linear", connector), "exact name does not match the connector")

	// Choosing the connector whole still writes its full name, and the config
	// server is left out.
	wholeConnector := claudeChoiceFor(resp, []string{"claude_ai_Linear"}, true, nil, false)
	ck.Eq(boxOn, wholeConnector.serverState(connector), "connector chosen")
	ck.Eq(boxOff, wholeConnector.serverState(config), "config server not chosen")
	ck.EqDeep([]string{"claude_ai_Linear"}, wholeConnector.serverEntries(), "connector full name")

	// Both twins chosen must write both full names: the short name would pick
	// the exact-named server alone.
	bothTwins := claudeChoiceFor(resp, []string{"claude_ai_Linear", "plugin_linear_linear"}, true, nil, false)
	ck.Eq(boxOn, bothTwins.serverState(connector), "connector chosen")
	ck.Eq(boxOn, bothTwins.serverState(plugin), "plugin chosen")
	ck.Eq(boxOff, bothTwins.serverState(config), "config server off")
	ck.EqDeep([]string{"claude_ai_Linear", "plugin_linear_linear"}, bothTwins.serverEntries(),
		"both twins write both full names")

	// All three chosen still writes every full name, because a short entry
	// would select only the exact-named server.
	allThree := claudeChoiceFor(resp, []string{"claude_ai_Linear", "plugin_linear_linear", "linear"}, true, nil, false)
	ck.EqDeep([]string{"claude_ai_Linear", "plugin_linear_linear", "linear"}, allThree.serverEntries(),
		"all three chosen writes every full name")

	// A partial connector needs its full name even when the exact-named server
	// is wholly chosen, or the short tool entry would select only that server.
	mixed := claudeChoiceFor(resp, []string{"linear", "claude_ai_Linear/a"}, true, nil, false)
	ck.Eq(boxOn, mixed.serverState(config), "config whole")
	ck.Eq(boxSome, mixed.serverState(connector), "connector partial")
	ck.EqDeep([]string{"claude_ai_Linear/a", "linear"}, mixed.serverEntries(),
		"the partial connector writes its full name")

	// A partial config server resolves to itself alone via its own name.
	partialConfig := claudeChoiceFor(resp, []string{"linear/a"}, true, nil, false)
	ck.Eq(boxSome, partialConfig.serverState(config), "config partial")
	ck.Eq(boxOff, partialConfig.serverState(connector), "connector off")
	ck.Eq(boxOff, partialConfig.serverState(plugin), "plugin off")
	ck.EqDeep([]string{"linear/a"}, partialConfig.serverEntries(), "the partial config server's entry")
}

// The footer and the restart confirmation wrap at a narrow terminal instead of
// clipping away the save key or the cost sentence.
func TestClaudeToolsChecklistWrapsItsFooterAndConfirmation(t *testing.T) {
	ck := assert.NewCollecting(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.now = func() time.Time { return now }
	p.installFirstListing(claudeToolsListing(now.Add(-3 * time.Minute)))

	for _, width := range []int{80, 100} {
		out := ansi.Strip(p.view(width, 40))
		for _, line := range strings.Split(out, "\n") {
			ck.LessOrEqual(width, ansi.StringWidth(line), "row wider than %d: %q", width, line)
		}
		joined := strings.Join(strings.Fields(out), " ")
		ck.StrContains(joined, "ctrl+s save", "save key visible at %d columns", width)
		ck.StrContains(joined, "esc close", "close key visible at %d columns", width)
		ck.StrContains(joined, "10 of 10 tools chosen, ~149k tokens estimated", "status visible at %d columns", width)
	}

	p.confirm = true
	confirm := ansi.Strip(p.view(80, 40))
	for _, line := range strings.Split(confirm, "\n") {
		ck.LessOrEqual(80, ansi.StringWidth(line), "confirmation row wider than 80: %q", line)
	}
	ck.StrContains(strings.Join(strings.Fields(confirm), " "), claudeToolsRestartLine,
		"the whole confirmation is readable at 80 columns")
}

// ── saving: confirmation, only changed lists, nothing when unchanged ───────

func TestClaudeToolsChecklistUnchangedSaveSendsNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	c.handleKey(ctrlKey('s'))
	ck.Nil(c.claudeTools, "an unchanged save closes the checklist")
	ck.Len(client.settings(), 0, "an unchanged save must send nothing")
	ck.StrContains(c.notice, "no Claude tool change for alpha", "notice")
}

func TestClaudeToolsChecklistSaveAsksFirstAndSendsOnlyChangedLists(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", []string{"claude_docs"}, true, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	// Move to slack and switch it on; the built-in list stays untouched.
	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("space"))
	ck.Eq(boxOn, p.sel.serverState(client.listResp.GetServers()[2]), "slack is chosen")

	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "ctrl+s only raises the confirmation first")
	ck.Len(client.settings(), 0, "nothing is sent before the confirmation")
	screen := paneScreen(c)
	ck.StrContains(screen, claudeToolsRestartLine, "the confirmation line is shown")
	ck.StrContains(screen, "y or ctrl+s saves", "the confirmation names the accepting key")

	_, cmd = c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirming returns the save command")
	delivered(t, c, cmd)

	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.EqDeep([]string{"claude_docs", "slack"}, reqs[0].GetClaudeMcpServers().GetItems(), "servers changed list")
	ck.Nil(reqs[0].ClaudeTools, "the unchanged tools list is not sent")
	ck.Nil(c.claudeTools, "a saved checklist closes")
	ck.StrContains(c.notice, "settings updated for alpha", "notice")

	node, ok := c.rail.Get("c_1")
	ck.Require().True(ok, "rail row")
	ck.True(node.ClaudeMCPServersKnown, "rail knows the stored server list")
	ck.EqDeep([]string{"claude_docs", "slack"}, node.ClaudeMCPServers, "rail takes the response's stored servers")
}

// A save that changes only the built-in tools sends only claude_tools.
func TestClaudeToolsChecklistSaveSendsOnlyChangedTools(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", []string{"claude_docs"}, true, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	// Section `n` on the built-in half clears it while servers stay.
	rows := p.rows()
	for i, r := range rows {
		if r.section == claudeToolsSectionBuiltins {
			p.cur = i
			break
		}
	}
	c.handleKey(keyMsg("n"))
	_, cmd := c.handleKey(ctrlKey('s'))
	// The first ctrl+s raises the confirmation and returns no command.
	ck.Nil(cmd, "first ctrl+s only confirms")
	ck.StrContains(paneScreen(c), claudeToolsRestartLine, "the confirmation line is shown")

	_, cmd = c.handleKey(ctrlKey('s'))
	ck.Require().NotNil(cmd, "second ctrl+s confirms")
	delivered(t, c, cmd)

	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.Nil(reqs[0].ClaudeMcpServers, "the unchanged servers list is not sent")
	ck.Require().NotNil(reqs[0].ClaudeTools, "tools changed")
	ck.EqDeep([]string{}, reqs[0].GetClaudeTools().GetItems(), "none is the present empty list")
}

// Esc closes without saving, from the list or the confirmation.
func TestClaudeToolsChecklistEscClosesWithoutSaving(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	ck.True(p.confirm, "confirmation pending")
	c.handleKey(keyMsg("esc"))
	ck.Nil(c.claudeTools, "esc closes the checklist")
	ck.Len(client.settings(), 0, "esc saves nothing")

	p = newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p
	c.handleKey(keyMsg("space"))
	c.handleKey(keyMsg("esc"))
	ck.Nil(c.claudeTools, "esc closes without asking")
	ck.Len(client.settings(), 0, "esc saves nothing")
}

// A failed save keeps the checklist open with the error.
func TestClaudeToolsChecklistSaveFailureKeepsModalOpen(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{
		listResp:    claudeToolsListing(time.Now()),
		settingsErr: connect.NewError(connect.CodeInvalidArgument, errors.New("bad tool selection")),
	}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p
	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm")
	delivered(t, c, cmd)

	ck.NotNil(c.claudeTools, "a failed save keeps the checklist open")
	ck.StrContains(paneScreen(c), "bad tool selection", "the error is shown")
	ck.False(p.busy, "busy clears for a retry")
}

// Enter or right opens a server to its tools and left closes it; a and n
// choose all or none of the section the cursor is in.
func TestClaudeToolsChecklistOpensServersAndChoosesASection(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", []string{}, true, []string{}, true)
	p.installFirstListing(client.listResp)
	c.claudeTools = p
	ck.Eq(0, p.cur, "the cursor starts on the first server")

	ck.NotStrContains(paneScreen(c), "search_docs", "a server starts closed")
	c.handleKey(keyMsg("enter"))
	ck.StrContains(paneScreen(c), "search_docs", "enter opens the server's tools")
	c.handleKey(keyMsg("left"))
	ck.NotStrContains(paneScreen(c), "search_docs", "left closes it")
	c.handleKey(keyMsg("right"))
	ck.StrContains(paneScreen(c), "search_docs", "right opens it again")
	c.handleKey(keyMsg("left"))

	// The cursor is on a server, so `a` chooses every server and `n` none.
	ck.EqDeep([]string{}, p.sel.serverEntries(), "stored none")
	c.handleKey(keyMsg("a"))
	ck.EqDeep([]string{"claude_docs", "linear", "slack"}, p.sel.serverEntries(), "a chooses all listed servers")
	ck.Eq(boxOn, p.sel.serverState(client.listResp.GetServers()[0]), "the first server is chosen")
	c.handleKey(keyMsg("n"))
	ck.EqDeep([]string{}, p.sel.serverEntries(), "n chooses none of the servers")

	// On the built-in section, n clears only the tools and a restores them.
	rows := p.rows()
	for i, r := range rows {
		if r.section == claudeToolsSectionBuiltins {
			p.cur = i
			break
		}
	}
	c.handleKey(keyMsg("n"))
	ck.EqDeep([]string{}, p.sel.toolEntries(), "n clears the built-in section")
	c.handleKey(keyMsg("a"))
	ck.EqDeep([]string{"Skill", "WebSearch", "TaskStop"}, p.sel.toolEntries(), "a restores all built-ins")
	ck.EqDeep([]string{}, p.sel.serverEntries(), "the server section is left alone")
}

// ── filter, refresh, fencing, errors ────────────────────────────────────────

func TestClaudeToolsChecklistFiltersByName(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	c.handleKey(keyMsg("/"))
	typeText(c, "lin")
	out := paneScreen(c)
	ck.StrContains(out, "Filter: lin", "the filter line")
	ck.StrContains(out, "linear", "the matching server stays")
	ck.NotStrContains(out, "claude_docs", "a non-matching server is hidden")
	ck.NotStrContains(out, "WebSearch", "a non-matching built-in is hidden")

	c.handleKey(keyMsg("esc"))
	ck.NotNil(c.claudeTools, "esc clears a filter before closing")
	ck.StrContains(paneScreen(c), "claude_docs", "the full list is back")
	c.handleKey(keyMsg("esc"))
	ck.Nil(c.claudeTools, "a second esc closes")
}

func TestClaudeToolsChecklistRefreshAsksAgainAndKeepsTheChoice(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", []string{"claude_docs"}, true, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	fresh := claudeToolsListing(time.Now())
	fresh.Servers = append(fresh.Servers, &rafikiv1.ClaudeMcpServer{
		Name: "github", ShortName: "github", Status: "connected",
		Tools: []*rafikiv1.ClaudeTool{{Name: "open_pr", Bytes: 8_000}},
	})
	client.listResp = fresh

	_, cmd := c.handleKey(keyMsg("r"))
	ck.Require().NotNil(cmd, "r lists again")
	ck.StrContains(paneScreen(c), "what Claude Code has", "a refresh shows the asking line")
	delivered(t, c, cmd)

	ck.EqDeep([]bool{true}, client.refreshes(), "r asks with refresh set")
	out := paneScreen(c)
	ck.StrContains(out, "github", "the new listing is drawn")
	ck.StrContains(out, "[x] claude_docs", "the choice survives the refresh")
}

// A refresh that reorders the listing (or drops a server the stored selection
// names as not here) must not turn an untouched selection into a change: the
// originals are rebuilt against the new listing too.
func TestClaudeToolsChecklistRefreshKeepsAnUnchangedSelectionUnchanged(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift",
		[]string{"claude_docs", "claude_ai_Linear"}, true, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p
	ck.EqDeep([]string{"claude_docs", "linear"}, p.sel.serverEntries(), "canonical stored entries")

	// Same servers, another order.
	fresh := claudeToolsListing(time.Now())
	servers := fresh.GetServers()
	fresh.Servers = []*rafikiv1.ClaudeMcpServer{servers[2], servers[1], servers[0]}
	client.listResp = fresh
	delivered(t, c, c.handleKeyAndCmd(keyMsg("r")))
	serversChange, toolsChange := p.changes()
	ck.Nil(serversChange, "a reordered listing is not a change")
	ck.Nil(toolsChange, "tools unchanged")

	// The stored server is gone: its entry becomes not here on both sides.
	shrunk := claudeToolsListing(time.Now())
	shrunk.Servers = []*rafikiv1.ClaudeMcpServer{servers[1], servers[2]}
	client.listResp = shrunk
	delivered(t, c, c.handleKeyAndCmd(keyMsg("r")))
	serversChange, toolsChange = p.changes()
	ck.Nil(serversChange, "a dropped server is not a change")
	ck.Nil(toolsChange, "tools still unchanged")

	c.handleKey(ctrlKey('s'))
	ck.Nil(c.claudeTools, "an unchanged save closes")
	ck.Len(client.settings(), 0, "no SetSettings for an untouched selection")
}

// A switch made while a save is in flight is refused rather than silently
// discarded by the close that follows the success.
func TestClaudeToolsChecklistBlocksSwitchesWhileSaving(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("space")) // slack chosen
	before := p.sel.serverEntries()
	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm returns the save command")
	ck.True(p.busy, "a save is in flight")

	c.handleKey(keyMsg("space"))
	c.handleKey(keyMsg("n"))
	c.handleKey(keyMsg("a"))
	ck.EqDeep(before, p.sel.serverEntries(), "no switch lands during the save")

	delivered(t, c, cmd)
	reqs := client.settings()
	ck.Require().Len(reqs, 1, "one SetSettings call")
	ck.EqDeep(before, reqs[0].GetClaudeMcpServers().GetItems(), "the save carries the pre-busy choice")
}

// Esc and ctrl+c still close the checklist while a save is in flight, so a hung
// SetSettings cannot trap the operator behind the modal.
func TestClaudeToolsChecklistClosesWhileASaveIsBusy(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  func() tea.KeyPressMsg
	}{
		{"esc", func() tea.KeyPressMsg { return keyMsg("esc") }},
		{"ctrl+c", func() tea.KeyPressMsg { return ctrlKey('c') }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
			c := claudeToolsCockpit(t, client)
			p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
			p.installFirstListing(client.listResp)
			c.claudeTools = p

			c.handleKey(keyMsg("space"))
			c.handleKey(ctrlKey('s'))
			_, cmd := c.handleKey(keyMsg("y"))
			ck.Require().NotNil(cmd, "confirm returns the save command")
			ck.True(p.busy, "a save is in flight")

			c.Update(tc.key())
			ck.Nil(c.claudeTools, "%s closes the pane while busy", tc.name)

			// The answer still lands and is reported, with no pane to close.
			delivered(t, c, cmd)
			ck.Require().Len(client.settings(), 1, "the save was sent")
			ck.StrContains(c.notice, "settings updated for alpha", "the outcome is still reported")
		})
	}
}

// An answer for another agent, a stale pane or a superseded sequence is ignored.
func TestClaudeToolsChecklistIgnoresAForeignAnswer(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.loading = true
	p.seq = 2
	c.claudeTools = p

	c.Update(claudeToolsListMsg{origin: p, childID: "c_2", seq: 2, resp: client.listResp})
	ck.Nil(p.resp, "another agent's answer is ignored")
	c.Update(claudeToolsListMsg{origin: p, childID: "c_1", seq: 1, resp: client.listResp})
	ck.Nil(p.resp, "a superseded sequence is ignored")
	other := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	c.Update(claudeToolsListMsg{origin: other, childID: "c_1", seq: 2, resp: client.listResp})
	ck.Nil(p.resp, "a closed pane's answer is ignored")
	ck.True(p.loading, "the pane is still waiting")

	c.Update(claudeToolsListMsg{origin: p, childID: "c_1", seq: 2, resp: client.listResp})
	ck.NotNil(p.resp, "the right answer lands")
}

// Esc closes while the listing is still being asked for; the late answer lands nowhere.
func TestClaudeToolsChecklistEscWhileWaitingCloses(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now()), listBlock: true}
	c := claudeToolsCockpit(t, client)

	node := rail.Node{ChildID: "c_1", Name: "alpha", Kind: protocol.KindClaude,
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	c.settingsForm = f
	cmd := c.openClaudeToolsFromSettings(f)
	p := c.claudeTools
	ck.Require().NotNil(p, "the checklist opened")
	ck.True(p.loading, "it opens loading")
	ck.StrContains(paneScreen(c), "Asking greyshift what Claude Code has…", "the asking line names the machine")

	c.handleKey(keyMsg("esc"))
	ck.Nil(c.claudeTools, "esc closes while waiting")
	c.Update(claudeToolsListMsg{origin: p, childID: "c_1", seq: p.seq, resp: client.listResp})
	ck.Nil(c.claudeTools, "the late answer does not reopen the checklist")

	// The command still cancels cleanly rather than leaking a message into a
	// checklist that is gone.
	delivered(t, c, cmd)
	ck.Nil(c.claudeTools, "the delivered answer opens nothing")
}

func TestClaudeToolsChecklistErrors(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p.loading = true
	p.seq = 1
	c.claudeTools = p

	c.Update(claudeToolsListMsg{origin: p, childID: "c_1", seq: 1,
		err: connect.NewError(connect.CodeUnimplemented, errors.New("unknown method"))})
	ck.StrContains(paneScreen(c), "This daemon cannot list Claude's tools; upgrade it.", "unimplemented message")
	ck.False(p.loading, "an error ends the wait")

	p2 := newClaudeToolsPane("c_1", "alpha", "greyshift", nil, false, nil, false)
	p2.loading = true
	p2.seq = 1
	c.claudeTools = p2
	c.Update(claudeToolsListMsg{origin: p2, childID: "c_1", seq: 1,
		err: connect.NewError(connect.CodeInternal, errors.New("listing exploded"))})
	ck.StrContains(paneScreen(c), "listing exploded", "other errors carry the daemon's text")
}

// ── the settings form's one row and the checklist it opens ──────────────────

func TestSettingsFormClaudeRowAndSummaries(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ChildID: "c_1", Name: "alpha", Kind: protocol.KindClaude,
		ClaudeMCPServers:      []string{"claude_docs", "linear/a", "linear/b", "linear/c", "linear/d"},
		ClaudeMCPServersKnown: true,
		ClaudeTools:           []string{"Skill", "WebSearch", "WebFetch", "TaskStop"},
		ClaudeToolsKnown:      true,
		ExecutorSet:           []string{"ex_1"}, ExecutorSetKnown: true,
	}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	out := ansi.Strip(f.view(120, 30))
	ck.StrContains(out, "Claude's own tools", "the single row")
	ck.StrContains(out, "claude_docs, linear (4 tools); built-in: 4 tools", "the one summary of both lists")
	ck.NotStrContains(out, "Claude servers", "the old two rows are gone")
	ck.Eq("claude_docs, linear (4 tools); built-in: 4 tools", f.claudeToolsSummary(), "the row's summary")
	ck.Eq("greyshift", f.machine, "the machine comes from the single executor name")

	fundi := newSettingsForm("c_1", "alpha", rail.Node{Kind: protocol.KindFundi}, nil, nil)
	ck.NotStrContains(ansi.Strip(fundi.view(120, 30)), "Claude's own tools", "a fundi child has no Claude row")
}

// Every shape of claudeToolsSettingsSummary: both all, both none, both parts,
// a part left out when it is all, and an empty part spelled out so "none"
// always means both lists are empty.
func TestSettingsFormClaudeToolsSummaryForms(t *testing.T) {
	ck := assert.NewCollecting(t)
	four := []string{"Skill", "WebSearch", "WebFetch", "TaskStop"}
	for _, tc := range []struct {
		name         string
		servers      []string
		serversKnown bool
		tools        []string
		toolsKnown   bool
		want         string
	}{
		{"absent both is all", nil, false, nil, false, "all"},
		{"all sentinel both is all", []string{"all"}, true, []string{"all"}, true, "all"},
		{"empty both is none", []string{}, true, []string{}, true, "none"},
		{"both parts", []string{"claude_docs", "linear/a", "linear/b", "linear/c", "linear/d"}, true, four, true,
			"claude_docs, linear (4 tools); built-in: 4 tools"},
		{"one built-in tool", []string{"claude_docs"}, true, []string{"Skill"}, true, "claude_docs; built-in: 1 tool"},
		{"servers only", []string{"claude_docs", "linear"}, true, []string{"all"}, true, "claude_docs, linear"},
		{"tools only", []string{"all"}, true, four, true, "built-in: 4 tools"},
		{"no servers with tools", []string{}, true, four, true, "no Claude servers; built-in: 4 tools"},
		{"servers with no tools", []string{"claude_docs"}, true, []string{}, true, "claude_docs; no built-in tools"},
		{"no servers with tools all", []string{}, true, []string{"all"}, true, "no Claude servers"},
		{"no servers with tools absent", []string{}, true, nil, false, "no Claude servers"},
		{"servers all with no tools", []string{"all"}, true, []string{}, true, "no built-in tools"},
		{"servers absent with no tools", nil, false, []string{}, true, "no built-in tools"},
	} {
		got := claudeToolsSettingsSummary(tc.servers, tc.serversKnown, tc.tools, tc.toolsKnown)
		ck.Eq(tc.want, got, "%s", tc.name)
	}
}

func TestSettingsFormEnterOnClaudeRowOpensTheChecklist(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	node := rail.Node{
		ChildID: "c_1", Name: "alpha", Kind: protocol.KindClaude,
		ClaudeMCPServersKnown: false, ClaudeToolsKnown: false,
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
	}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	c.settingsForm = f

	for f.focus != settingsFieldClaudeTools {
		f.moveFocus(+1)
	}
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter on the Claude row opens the checklist")
	ck.Require().NotNil(c.claudeTools, "checklist open")
	ck.Eq(f, c.settingsForm, "the form stays behind the checklist")

	delivered(t, c, cmd)
	ck.EqDeep([]string{"c_1"}, client.listings(), "the listing names the child")
	ck.NotNil(c.claudeTools.resp, "the listing landed")

	// One row opens the checklist at its top: the cursor rests on the first
	// row, never on the built-in section.
	row, ok := c.claudeTools.currentRow()
	ck.Require().True(ok, "a row is selected")
	ck.Eq(claudeToolsSectionServers, row.section, "the row opens at the top")
	ck.Eq(0, c.claudeTools.cur, "the cursor starts on the first row")
}

// A checklist save over the settings form adopts the stored lists into the
// form, so its summaries change and the next open starts from the new choice.
func TestClaudeToolsChecklistSaveUpdatesTheSettingsFormSummary(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	c := claudeToolsCockpit(t, client)
	node := rail.Node{
		ChildID: "c_1", Name: "alpha", Kind: protocol.KindClaude,
		ClaudeMCPServers: []string{}, ClaudeMCPServersKnown: true,
		ClaudeToolsKnown: false,
		ExecutorSet:      []string{"ex_1"}, ExecutorSetKnown: true,
	}
	f := newSettingsForm("c_1", "alpha", node, map[string]string{"ex_1": "greyshift"}, nil)
	c.settingsForm = f

	for f.focus != settingsFieldClaudeTools {
		f.moveFocus(+1)
	}
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter opens the checklist")
	delivered(t, c, cmd)

	// The stored servers were none, so every server starts unchecked; choose
	// claude_docs whole.
	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	_, cmd = c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirm")
	delivered(t, c, cmd)

	ck.Require().NotNil(c.settingsForm, "the settings form stays open behind the save")
	ck.Eq("claude_docs", c.settingsForm.claudeToolsSummary(), "the form summary took the stored servers")
}

// A save the daemon held back (claude's background tasks still running) shows
// the warning the response carries, in the checklist's notice.
func TestClaudeToolsChecklistSaveShowsThePendingWarning(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{listResp: claudeToolsListing(time.Now())}
	client.warnings = []string{"the new tools apply when claude's background tasks end (1 running: 1 command); to apply them now, kill the agent and resume it"}
	c := claudeToolsCockpit(t, client)
	p := newClaudeToolsPane("c_1", "alpha", "greyshift", []string{"claude_docs"}, true, nil, false)
	p.installFirstListing(client.listResp)
	c.claudeTools = p

	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("space"))
	c.handleKey(ctrlKey('s'))
	_, cmd := c.handleKey(keyMsg("y"))
	ck.Require().NotNil(cmd, "confirming returns the save command")
	delivered(t, c, cmd)
	ck.StrContains(c.notice, "the new tools apply when claude's background tasks end", "the notice carries the daemon's warning")
}

// ── the preset form's checklist owner ───────────────────────────────────────

// A preset's checklist starts from the preset's stored list and from the
// daemon's default for an unset one, is titled "preset X" with the machine from
// the answer, shows no restart line, and compares changes against its start
// rather than the daemon's default.
func TestClaudeToolsPresetPaneStartsFromStoredOrDefaultAndTitledPreset(t *testing.T) {
	ck := assert.NewAborting(t)
	base := &rafikiv1.ListClaudeToolsResponse{
		ChosenMcpServers: &rafikiv1.StringList{Items: []string{"claude_docs"}},
		ChosenTools:      &rafikiv1.StringList{Items: []string{"Skill"}},
		Machine:          "greyshift",
	}
	req := &rafikiv1.SpawnRequest{Kind: protocol.KindClaude, Cwd: "/tmp/work"}
	p := newPresetClaudeToolsPane("alpha", nil, req,
		&rafikiv1.StringList{Items: []string{"linear"}}, nil, base)
	listing := claudeToolsListing(time.Now())
	listing.Machine = "greyshift"
	p.installFirstListing(listing)

	linear := claudeListingServer(p.resp, "claude_ai_Linear")
	docs := claudeListingServer(p.resp, "claude_docs")
	ck.Require().True(linear != nil && docs != nil, "the listing has both servers")
	ck.Eq(boxOn, p.sel.serverState(linear), "the stored server is ticked")
	ck.Eq(boxOff, p.sel.serverState(docs), "the default server does not overwrite the stored list")
	ck.Eq(boxOn, p.sel.builtinState("Skill"), "an unset list starts from the default")
	ck.Eq(boxOff, p.sel.builtinState("WebSearch"), "an unchosen default built-in is not ticked")

	out := ansi.Strip(p.view(140, 40))
	ck.StrContains(out, "Claude tools  preset alpha", "the title names the preset")
	ck.StrContains(out, "greyshift", "the title names the machine from the answer")
	ck.NotStrContains(out, claudeToolsRestartLine, "a preset checklist shows no restart line")

	if servers, tools := p.changes(); servers != nil || tools != nil {
		t.Fatalf("an untouched preset checklist reported changes: servers=%v tools=%v", servers, tools)
	}
}
