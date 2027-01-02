// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/profile"

	"github.com/multigres/testkit/assert"
)

// settingsStubControl serves the two RPCs `rafiki settings` reaches (GetChild
// for the id pre-flight, SetSettings for the change) and records every request
// verbatim, so a test can assert on what reached the wire. Its response echoes
// the requested fields, matching the daemon's contract that a field is present
// only when the request carried it.
type settingsStubControl struct {
	rafikiv1connect.UnimplementedControlHandler

	mu       sync.Mutex
	requests []*rafikiv1.SetSettingsRequest
	gets     int
	warnings []string

	// childKind and childStatus shape the GetChild answer the liveness note
	// reads; an empty childStatus is a live idle child.
	childKind   string
	childStatus string

	listResp  *rafikiv1.ListAgentToolsResponse
	listErr   error
	listCalls []*rafikiv1.ListAgentToolsRequest

	// omitListEcho makes SetSettings answer like a daemon older than fields
	// 9-11: it ignores tools, mcp_servers and skills and returns none of them.
	omitListEcho bool
}

func (s *settingsStubControl) GetChild(
	_ context.Context,
	req *connect.Request[rafikiv1.GetChildRequest],
) (*connect.Response[rafikiv1.GetChildResponse], error) {
	s.mu.Lock()
	s.gets++
	kind, status := s.childKind, s.childStatus
	s.mu.Unlock()
	if status == "" {
		status = "idle"
	}
	return connect.NewResponse(&rafikiv1.GetChildResponse{
		Child: &rafikiv1.ChildSummary{ChildId: req.Msg.GetChildId(), Kind: kind, Status: status},
	}), nil
}

func (s *settingsStubControl) ListAgentTools(
	_ context.Context,
	req *connect.Request[rafikiv1.ListAgentToolsRequest],
) (*connect.Response[rafikiv1.ListAgentToolsResponse], error) {
	s.mu.Lock()
	s.listCalls = append(s.listCalls, req.Msg)
	resp, err := s.listResp, s.listErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = &rafikiv1.ListAgentToolsResponse{}
	}
	return connect.NewResponse(resp), nil
}

func (s *settingsStubControl) listRequests() []*rafikiv1.ListAgentToolsRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*rafikiv1.ListAgentToolsRequest(nil), s.listCalls...)
}

func (s *settingsStubControl) SetSettings(
	_ context.Context,
	req *connect.Request[rafikiv1.SetSettingsRequest],
) (*connect.Response[rafikiv1.SetSettingsResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req.Msg)
	res := &rafikiv1.SetSettingsResponse{
		ChildId:          req.Msg.GetChildId(),
		Executors:        req.Msg.Executors,
		Secrets:          req.Msg.Secrets,
		Notify:           req.Msg.Notify,
		ContextWarning:   req.Msg.ContextWarning,
		ProviderKeys:     req.Msg.ProviderKeys,
		ClaudeMcpServers: req.Msg.ClaudeMcpServers,
		ClaudeTools:      req.Msg.ClaudeTools,
		Tools:            req.Msg.Tools,
		McpServers:       req.Msg.McpServers,
		Skills:           req.Msg.Skills,
		Warnings:         append([]string{}, s.warnings...),
	}
	if s.omitListEcho {
		res.Tools, res.McpServers, res.Skills = nil, nil, nil
	}
	return connect.NewResponse(res), nil
}

func (s *settingsStubControl) setSettingsRequests() []*rafikiv1.SetSettingsRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*rafikiv1.SetSettingsRequest(nil), s.requests...)
}

func (s *settingsStubControl) wireCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests) + s.gets
}

// newSettingsHarness wires an isolated profile at a Connect stub served on the
// profile's own socket, the one path `rafiki settings` dials.
func newSettingsHarness(t *testing.T) *settingsStubControl {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()

	// A short directory, not t.TempDir(): a unix socket path is capped near 104
	// bytes and t.TempDir() nests under the full test name.
	dir, err := os.MkdirTemp("", "set")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")

	stub := &settingsStubControl{}
	routePath, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, routePath, handler)

	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
	return stub
}

// runSettingsCmd executes `settings <args...>` against the harness's stub.
func runSettingsCmd(t *testing.T, args ...string) error {
	t.Helper()
	cmd := newSettingsCmd()
	cmd.SetArgs(args)
	return cmd.Execute()
}

// A notify-only change omits executors and secrets entirely: sending an empty
// list there would rewrite the child's sets instead of leaving them untouched.
func TestSettingsSendsOnlyChangedFlags(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--notify", "result"), "settings --notify result")
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.Nil(reqs[0].Executors, "executors must stay unset when the flag is absent")
	c.Nil(reqs[0].Secrets, "secrets must stay unset when the flag is absent")
	c.NotNil(reqs[0].Notify, "notify")
	c.Eq("result", reqs[0].GetNotify(), "notify")
	c.Eq("c_kid", reqs[0].GetChildId(), "child_id")
}

// `--secrets none` must send a PRESENT empty list, not an absent field: absent
// means unchanged and empty means the empty set.
func TestSettingsNoneSendsPresentEmptySecrets(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--secrets", "none"), "settings --secrets none")
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.NotNil(reqs[0].Secrets, "secrets must be present for none")
	c.Eq(0, len(reqs[0].GetSecrets().GetItems()), "secrets items")
	c.Nil(reqs[0].Executors, "executors")
	c.Nil(reqs[0].Notify, "notify")
}

// A comma list is split on commas and each entry trimmed; blanks are dropped.
func TestSettingsSecretsListSplitsAndTrims(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--secrets", " alpha , beta* ,, "), "settings --secrets list")
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.Require().NotNil(reqs[0].Secrets, "secrets")
	c.EqDiff([]string{"alpha", "beta*"}, reqs[0].GetSecrets().GetItems(), "secrets items")
}

// An executor list is split on commas and each entry trimmed; blanks are dropped.
func TestSettingsExecutorsListSplitsAndTrims(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--executors", " greyshift , blake ,, "), "settings --executors list")
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.Require().NotNil(reqs[0].Executors, "executors")
	c.EqDiff([]string{"greyshift", "blake"}, reqs[0].GetExecutors().GetItems(), "executors items")
	c.Nil(reqs[0].Secrets, "secrets")
}

// Nothing to change is refused before any network call.
func TestSettingsRequiresAFlag(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	err := runSettingsCmd(t, "c_kid")
	c.Error(err, "settings with no flags")
	c.StrContains(err.Error(), "pass at least one of --executors, --secrets, --key, --notify, --context-warning, --claude-mcp-servers, --claude-tools, --tools, --mcp-servers, --skills, --list-tools", "error")
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// The context-warning flag sends the normalized level and "default" for the
// adaptive default; every invalid value is refused before any request.
func TestSettingsContextWarningFlag(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--context-warning", " 0.6 "), "settings --context-warning 0.6")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--context-warning", "default"), "settings --context-warning default")
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 2, "SetSettings requests")
	c.Require().NotNil(reqs[0].ContextWarning, "context_warning for 0.6")
	c.Eq("0.6", reqs[0].GetContextWarning(), "0.6 normalized")
	c.Nil(reqs[0].Notify, "notify must stay unset when only context-warning is passed")
	c.Require().NotNil(reqs[1].ContextWarning, "context_warning for default")
	c.Eq("default", reqs[1].GetContextWarning(), "default")

	for _, raw := range []string{"0", "0.2", "0.95", "abc", ""} {
		err := runSettingsCmd(t, "c_kid", "--context-warning", raw)
		c.Error(err, "settings --context-warning %q", raw)
		if err != nil {
			c.StrContains(err.Error(), fmt.Sprintf("context-warning %q is not \"default\" or a number from 0.3 to 0.9", raw), "error for %q", raw)
		}
	}
	c.Len(stub.setSettingsRequests(), 2, "refused values must not reach the daemon")
}

// An unknown notify value is refused locally, before any network call.
func TestSettingsRejectsBadNotifyBeforeTheRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	err := runSettingsCmd(t, "c_kid", "--notify", "sometimes")
	c.Error(err, "settings --notify sometimes")
	c.StrContains(err.Error(), `notify "sometimes" is not one of "all", "result"`, "error")
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// An empty executor list is a mistake, not "all": refuse it before the wire.
func TestSettingsEmptyExecutorsValueRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	err := runSettingsCmd(t, "c_kid", "--executors", " , ")
	c.Error(err, "settings --executors with blanks only")
	c.StrContains(err.Error(), "--executors needs at least one executor or all", "error")
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// TestSettingsJSONOutputIsProtojson pins the -j/-J contract: the canonical
// protojson of SetSettingsResponse, with no client-side output struct between.
func TestSettingsJSONOutputIsProtojson(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--notify", "result", "-j")
	c.NoError(root.Execute(), "settings -j failed: %v\n%s", out.String())
	var pretty map[string]any
	c.NoError(json.Unmarshal(out.Bytes(), &pretty), "settings -j printed non-JSON:\n%s", out.String())
	c.Eq("c_kid", pretty["childId"], "protojson childId")
	c.Eq("result", pretty["notify"], "protojson notify")
	c.NotStrContains(out.String(), "\"child_id\"", "protojson used the snake_case field name:\n%s", out.String())
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
}

// The hidden helper is exercised by the harness itself: a malformed secrets
// value is refused before the round trip too.
func TestSettingsEmptySecretsValueRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	err := runSettingsCmd(t, "c_kid", "--secrets", "   ")
	c.Error(err, "settings --secrets blank")
	c.StrContains(err.Error(), "--secrets needs patterns or none", "error")
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// Plain output is one line per returned field, naming the child id.
func TestSettingsPlainOutputLines(t *testing.T) {
	c := assert.NewAborting(t)
	newSettingsHarness(t)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--executors", "all", "--secrets", "none", "--notify", "result", "--context-warning", "0.6")
	c.NoError(root.Execute(), "settings failed: %v\n%s", out.String())
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	c.Require().Len(lines, 4, "output lines: %q", out.String())
	c.Eq("c_kid: executors set to all", lines[0], "executors line")
	c.Eq("c_kid: secrets set to none", lines[1], "secrets line")
	c.Eq("c_kid: notify set to result", lines[2], "notify line")
	c.Eq("c_kid: context warning set to 0.6", lines[3], "context warning line")
}

// --key sets one provider's selection, accepts <provider>/central, and refuses
// a repeated provider before any request.
func TestSettingsKeyFlag(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--key", "openrouter/acme", "--key", "anthropic/central"),
		"settings --key")
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.Require().NotNil(reqs[0].ProviderKeys, "provider keys")
	c.EqDiff(map[string]string{"openrouter": "acme", "anthropic": "central"}, reqs[0].GetProviderKeys().GetKeys(), "provider keys")
	c.Nil(reqs[0].Executors, "executors")
	c.Nil(reqs[0].Secrets, "secrets")
	c.Nil(reqs[0].Notify, "notify")

	err := runSettingsCmd(t, "c_kid", "--key", "openrouter/acme", "--key", "openrouter/personal")
	c.Error(err, "duplicate provider")
	c.StrContains(err.Error(), "provider \"openrouter\" is listed twice", "duplicate error")
	c.Len(stub.setSettingsRequests(), 1, "a refused value must not reach the daemon")
}

// TestSettingsClaudeToolFlags pins both claude tool selection flags: an absent
// flag leaves its field unset (unchanged), "none" is a present empty list,
// "all" is the sentinel entry, and a comma list is those entries. Absent and
// empty must stay distinct, since absent means unchanged and empty means none.
func TestSettingsClaudeToolFlags(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--claude-mcp-servers", "none"), "settings --claude-mcp-servers none")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--claude-mcp-servers", "all"), "settings --claude-mcp-servers all")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--claude-mcp-servers", " claude_docs , linear/docs "), "settings --claude-mcp-servers list")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--claude-tools", "none"), "settings --claude-tools none")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--claude-tools", "all"), "settings --claude-tools all")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--claude-tools", " Read , Bash "), "settings --claude-tools list")

	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 6, "SetSettings requests")

	c.Require().NotNil(reqs[0].ClaudeMcpServers, "none must send a present list")
	c.Empty(reqs[0].GetClaudeMcpServers().GetItems(), "none carries no items")
	c.Nil(reqs[0].ClaudeTools, "an absent --claude-tools must stay unset")
	c.Nil(reqs[0].Secrets, "an absent --secrets must stay unset")

	c.Require().NotNil(reqs[1].ClaudeMcpServers, "all must send a present list")
	c.EqDeep([]string{"all"}, reqs[1].GetClaudeMcpServers().GetItems(), "all is the sentinel entry")

	c.Require().NotNil(reqs[2].ClaudeMcpServers, "list")
	c.EqDeep([]string{"claude_docs", "linear/docs"}, reqs[2].GetClaudeMcpServers().GetItems(), "list items")

	c.Require().NotNil(reqs[3].ClaudeTools, "none must send a present list")
	c.Empty(reqs[3].GetClaudeTools().GetItems(), "none carries no items")
	c.Nil(reqs[3].ClaudeMcpServers, "an absent --claude-mcp-servers must stay unset")

	c.Require().NotNil(reqs[4].ClaudeTools, "all")
	c.EqDeep([]string{"all"}, reqs[4].GetClaudeTools().GetItems(), "all is the sentinel entry")

	c.Require().NotNil(reqs[5].ClaudeTools, "list")
	c.EqDeep([]string{"Read", "Bash"}, reqs[5].GetClaudeTools().GetItems(), "list items")
}

// A bad claude tool selection is refused locally, before any network call.
func TestSettingsRejectsBadClaudeToolFlagsBeforeTheRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	for _, tc := range []struct {
		flag, value string
	}{
		{"claude-mcp-servers", ""},
		{"claude-mcp-servers", "all,github"},
		{"claude-mcp-servers", "bad name"},
		{"claude-tools", "   "},
		{"claude-tools", "all,Read"},
		{"claude-tools", "Read Bash"},
	} {
		err := runSettingsCmd(t, "c_kid", "--"+tc.flag, tc.value)
		c.Error(err, "settings --%s %q", tc.flag, tc.value)
		if err != nil {
			c.StrContains(err.Error(), "--"+tc.flag, "error names the flag: %v", err)
		}
	}
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// The plain output reports both claude tool selections in the same shape as
// the other fields: none, all, or the items joined.
func TestSettingsPlainOutputClaudeToolLines(t *testing.T) {
	c := assert.NewAborting(t)
	newSettingsHarness(t)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid",
		"--claude-mcp-servers", "claude_docs,linear", "--claude-tools", "none")
	c.NoError(root.Execute(), "settings failed: %v\n%s", out.String())
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	c.Require().Len(lines, 2, "output lines: %q", out.String())
	c.Eq("c_kid: claude mcp servers set to claude_docs, linear", lines[0], "claude mcp servers line")
	c.Eq("c_kid: claude tools set to none", lines[1], "claude tools line")
}

// A warning the daemon returns about the stored change goes to stderr, leaving
// the change itself on stdout; JSON output carries it in the response.
func TestSettingsWarningsGoToStderr(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.warnings = []string{"the new tools apply when claude's background tasks end (1 running: 1 command); to apply them now, kill the agent and resume it"}

	root := &cobra.Command{Use: "rafiki"}
	root.PersistentFlags().StringP("output", "o", "auto", "")
	root.PersistentFlags().BoolP("json", "j", false, "")
	root.PersistentFlags().BoolP("jsonl", "J", false, "")
	root.PersistentFlags().StringP("color", "c", "auto", "")
	root.PersistentFlags().StringP("profile", "P", "", "")
	root.AddCommand(newSettingsCmd())
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs([]string{"settings", "c_kid", "--claude-tools", "Skill,WebSearch"})
	c.NoError(root.Execute(), "settings failed")

	c.Eq("c_kid: claude tools set to Skill, WebSearch\n", stdout.String(), "stdout is the change only")
	c.StrContains(stderr.String(), "the new tools apply when claude's background tasks end", "stderr carries the daemon's warning")

	root2, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--claude-tools", "Skill", "-j")
	c.NoError(root2.Execute(), "settings -j failed")
	var pretty map[string]any
	c.NoError(json.Unmarshal(out.Bytes(), &pretty), "settings -j printed non-JSON:\n%s", out.String())
	ws, ok := pretty["warnings"].([]any)
	c.Require().True(ok && len(ws) == 1, "protojson warnings: %v", pretty["warnings"])
}

// settingsTestListing is a listing covering every shape the list arithmetic
// has to handle: built-in tools, two listed MCP servers, one unlisted server
// whose tools are not known, and skills.
func settingsTestListing(chosenTools, chosenMCP, chosenSkills []string) *rafikiv1.ListAgentToolsResponse {
	return &rafikiv1.ListAgentToolsResponse{
		Tools: []*rafikiv1.AgentTool{
			{Name: "read", Description: "read a file", Bytes: 400, Active: true},
			{Name: "bash", Description: "run a command", Bytes: 120},
			{Name: "Glob", Description: "list files", Bytes: 40},
		},
		Servers: []*rafikiv1.AgentMcpServer{
			{Name: "linear", Listed: true, Active: true, Tools: []*rafikiv1.AgentTool{
				{Name: "get_issue", Bytes: 200, Active: true},
				{Name: "list_issues", Bytes: 80},
				{Name: "create_issue", Bytes: 120, Active: true},
			}},
			{Name: "notion", Listed: true, Tools: []*rafikiv1.AgentTool{
				{Name: "search", Bytes: 400},
				{Name: "query", Bytes: 100},
			}},
			{Name: "ghost"},
		},
		Skills: []*rafikiv1.AgentSkill{
			{Name: "rafiki:companion"},
			{Name: "rafiki:writing-plans", Active: true},
		},
		ChosenTools:      &rafikiv1.StringList{Items: chosenTools},
		ChosenMcpServers: &rafikiv1.StringList{Items: chosenMCP},
		ChosenSkills:     &rafikiv1.StringList{Items: chosenSkills},
	}
}

// TestSettingsListArithmetic pins every rule of the +name/-name list editing as
// a table: no daemon, no dial, just the function.
func TestSettingsListArithmetic(t *testing.T) {
	c := assert.NewCollecting(t)
	listing := settingsTestListing(nil, nil, nil)
	toolsUniverse, _ := settingsUniverseFor(listing, settingsToolsKind)
	mcpUniverse, _ := settingsUniverseFor(listing, settingsMCPKind)
	skillsUniverse, _ := settingsUniverseFor(listing, settingsSkillsKind)

	type tc struct {
		name    string
		kind    settingsListKind
		avail   settingsToolUniverse
		current []string
		ops     []settingsListOp
		want    []string
		wantErr string
	}
	add := func(e string) settingsListOp { return settingsListOp{add: true, entry: e} }
	del := func(e string) settingsListOp { return settingsListOp{add: false, entry: e} }
	cases := []tc{
		// Built-in tools and skills: names and globs.
		{name: "all plus is unchanged", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"all"}, ops: []settingsListOp{add("read")}, want: []string{"all"}},
		{name: "all minus removes one", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"all"}, ops: []settingsListOp{del("bash")}, want: []string{"read", "Glob"}},
		{name: "plus adds to an empty list", kind: settingsToolsKind, avail: toolsUniverse, current: nil, ops: []settingsListOp{add("read")}, want: []string{"read"}},
		{name: "plus appends", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash"}, ops: []settingsListOp{add("read")}, want: []string{"bash", "read"}},
		{name: "plus an entry already there changes nothing", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash"}, ops: []settingsListOp{add("bash")}, want: []string{"bash"}},
		{name: "minus removes it", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash", "read"}, ops: []settingsListOp{del("read")}, want: []string{"bash"}},
		{name: "minus a name not there is an error", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash"}, ops: []settingsListOp{del("nope")}, wantErr: "--tools: nope is not in the list"},
		{name: "minus from a star glob is replaced by available names", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"*"}, ops: []settingsListOp{del("bash")}, want: []string{"read", "Glob"}},
		{name: "minus from a glob is replaced by the matches left", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"re*"}, ops: []settingsListOp{del("read")}, want: []string{}},
		{name: "minus a name a glob does not cover is an error", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash"}, ops: []settingsListOp{del("re*")}, wantErr: "--tools: re* is not in the list"},
		{name: "plus a glob the list already allows changes nothing", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash", "read"}, ops: []settingsListOp{add("re*")}, want: []string{"bash", "read"}},
		{name: "plus a glob not yet allowed is added", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash"}, ops: []settingsListOp{add("re*")}, want: []string{"bash", "re*"}},
		{name: "minus a glob removes the names it matches", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"read", "bash"}, ops: []settingsListOp{del("re*")}, want: []string{"bash"}},
		{name: "plus and minus apply in order", kind: settingsToolsKind, avail: toolsUniverse, current: []string{"bash", "read"}, ops: []settingsListOp{del("bash"), add("Glob")}, want: []string{"read", "Glob"}},

		// MCP servers: whole servers, patterns and server/tool entries.
		{name: "mcp all plus is unchanged", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"all"}, ops: []settingsListOp{add("linear")}, want: []string{"all"}},
		{name: "mcp all minus leaves every other server", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"all"}, ops: []settingsListOp{del("linear")}, want: []string{"notion", "ghost"}},
		{name: "mcp plus a whole server", kind: settingsMCPKind, avail: mcpUniverse, current: nil, ops: []settingsListOp{add("linear")}, want: []string{"linear"}},
		{name: "mcp plus a whole server replaces its partial entries", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/get_issue"}, ops: []settingsListOp{add("linear")}, want: []string{"linear"}},
		{name: "mcp minus whole server removes its partial entries", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/get_issue", "notion"}, ops: []settingsListOp{del("linear")}, want: []string{"notion"}},
		{name: "mcp plus a tool a whole server already covers changes nothing", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear"}, ops: []settingsListOp{add("linear/get_issue")}, want: []string{"linear"}},
		{name: "mcp plus a tool beside another tool", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/list_issues"}, ops: []settingsListOp{add("linear/get_issue")}, want: []string{"linear/list_issues", "linear/get_issue"}},
		{name: "mcp plus a whole server a glob already covers changes nothing", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"lin*"}, ops: []settingsListOp{add("linear")}, want: []string{"lin*"}},
		{name: "mcp minus a tool from a whole server leaves the other tools", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear"}, ops: []settingsListOp{del("linear/get_issue")}, want: []string{"linear/list_issues", "linear/create_issue"}},
		{name: "mcp minus a tool from an unknown server needs a listing", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"ghost"}, ops: []settingsListOp{del("ghost/get_issue")}, wantErr: "ghost's tools are not known yet; run: rafiki settings worker --list-tools --refresh"},
		{name: "mcp minus a whole server that is the only entry", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear"}, ops: []settingsListOp{del("linear")}, want: []string{}},
		{name: "mcp minus a tool beside a whole server", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/get_issue", "notion"}, ops: []settingsListOp{del("linear/get_issue")}, want: []string{"notion"}},
		{name: "mcp minus a tool not there is an error", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/get_issue"}, ops: []settingsListOp{del("linear/get_comments")}, wantErr: "--mcp-servers: linear/get_comments is not in the list"},
		{name: "mcp minus a server not there is an error", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"notion"}, ops: []settingsListOp{del("linear")}, wantErr: "--mcp-servers: linear is not in the list"},
		{name: "mcp minus a server from a star glob is replaced", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"*"}, ops: []settingsListOp{del("linear")}, want: []string{"notion", "ghost"}},
		{name: "mcp minus a server from a server glob leaves the others", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"lin*"}, ops: []settingsListOp{del("linear")}, want: []string{}},
		{name: "mcp minus a tool from a tool glob leaves the other matches", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/*_issue"}, ops: []settingsListOp{del("linear/get_issue")}, want: []string{"linear/create_issue"}},
		{name: "mcp minus a tool from a server glob tool entry", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"lin*/get_issue"}, ops: []settingsListOp{del("linear/get_issue")}, want: []string{}},
		{name: "mcp plus a whole server subsumes a covered tool beside other servers", kind: settingsMCPKind, avail: mcpUniverse, current: []string{"linear/get_issue", "notion"}, ops: []settingsListOp{add("linear")}, want: []string{"notion", "linear"}},

		// Skills.
		{name: "skill all minus removes one", kind: settingsSkillsKind, avail: skillsUniverse, current: []string{"all"}, ops: []settingsListOp{del("rafiki:companion")}, want: []string{"rafiki:writing-plans"}},
		{name: "skill plus adds", kind: settingsSkillsKind, avail: skillsUniverse, current: []string{"rafiki:companion"}, ops: []settingsListOp{add("rafiki:writing-plans")}, want: []string{"rafiki:companion", "rafiki:writing-plans"}},
		{name: "skill minus a name not there is an error", kind: settingsSkillsKind, avail: skillsUniverse, current: nil, ops: []settingsListOp{del("nope")}, wantErr: "--skills: nope is not in the list"},
		{name: "skill minus from a star glob is replaced", kind: settingsSkillsKind, avail: skillsUniverse, current: []string{"*"}, ops: []settingsListOp{del("rafiki:companion")}, want: []string{"rafiki:writing-plans"}},
	}
	for _, tcase := range cases {
		got, err := editSettingsList(tcase.kind, tcase.current, tcase.ops, tcase.avail, "worker")
		if tcase.wantErr != "" {
			c.Error(err, "%s: expected error", tcase.name)
			if err != nil {
				c.Eq(tcase.wantErr, err.Error(), "%s: error text", tcase.name)
			}
			continue
		}
		c.NoError(err, "%s: unexpected error", tcase.name)
		c.EqDeep(tcase.want, got, "%s: result", tcase.name)
	}
}

// The replacement form of each flag: none is a present empty list, all is the
// sentinel entry, a comma list is those entries, and an absent flag sends
// nothing for its field.
func TestSettingsToolListFlags(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	c.Require().NoError(runSettingsCmd(t, "c_kid", "--tools", "none"), "tools none")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--tools", "all"), "tools all")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--tools", " read , bash "), "tools list")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--mcp-servers", "none"), "mcp none")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--mcp-servers", "linear,linear/get_issue"), "mcp list")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--skills", "all"), "skills all")
	c.Require().NoError(runSettingsCmd(t, "c_kid", "--skills", "rafiki:writing-plans"), "skills list")

	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 7, "SetSettings requests")
	c.Require().NotNil(reqs[0].Tools, "tools none must be present")
	c.Empty(reqs[0].GetTools().GetItems(), "none is empty")
	c.Nil(reqs[0].McpServers, "absent --mcp-servers stays unset")
	c.Nil(reqs[0].Skills, "absent --skills stays unset")
	c.Require().NotNil(reqs[1].Tools, "tools all")
	c.EqDeep([]string{"all"}, reqs[1].GetTools().GetItems(), "all is the sentinel")
	c.Require().NotNil(reqs[2].Tools, "tools list")
	c.EqDeep([]string{"read", "bash"}, reqs[2].GetTools().GetItems(), "tools list items")
	c.Require().NotNil(reqs[3].McpServers, "mcp none")
	c.Empty(reqs[3].GetMcpServers().GetItems(), "mcp none is empty")
	c.Require().NotNil(reqs[4].McpServers, "mcp list")
	c.EqDeep([]string{"linear", "linear/get_issue"}, reqs[4].GetMcpServers().GetItems(), "mcp list items")
	c.Require().NotNil(reqs[5].Skills, "skills all")
	c.EqDeep([]string{"all"}, reqs[5].GetSkills().GetItems(), "skills all sentinel")
	c.Require().NotNil(reqs[6].Skills, "skills list")
	c.EqDeep([]string{"rafiki:writing-plans"}, reqs[6].GetSkills().GetItems(), "skills list items")
	c.Len(stub.listRequests(), 0, "the replacement form needs no listing")
}

// A malformed list value is refused locally: blank, "all" beside other names,
// and the two forms mixed.
func TestSettingsRejectsBadToolListFlagsBeforeTheRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	for _, tc := range []struct {
		flag, value, want string
	}{
		{"tools", "", `--tools needs a value: pass a name, "all", or "none" for the empty set`},
		{"tools", "   ", `--tools needs a value: pass a name, "all", or "none" for the empty set`},
		{"tools", "all,read", `--tools: "all" cannot be combined with other names`},
		{"tools", "+read,bash", "--tools: start every entry with + or -, or none of them"},
		{"mcp-servers", "linear,-notion", "--mcp-servers: start every entry with + or -, or none of them"},
		{"skills", "+", `--skills: "+" names nothing`},
	} {
		err := runSettingsCmd(t, "c_kid", "--"+tc.flag, tc.value)
		c.Error(err, "settings --%s %q", tc.flag, tc.value)
		if err != nil {
			c.Eq(tc.want, err.Error(), "settings --%s %q error", tc.flag, tc.value)
		}
	}
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// Additive values are resolved against one listing: each list becomes the
// current choice with its edits applied, and all three ride one SetSettings.
func TestSettingsAdditiveListsResolveAgainstTheListing(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.listResp = settingsTestListing(
		[]string{"read"}, []string{"all"}, []string{"rafiki:writing-plans"})

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid",
		"--tools", "+bash", "--mcp-servers", "-linear", "--skills", "+rafiki:companion")
	c.NoError(root.Execute(), "settings failed: %s", out.String())

	lists := stub.listRequests()
	c.Require().Len(lists, 1, "one listing for all three lists")
	c.Eq("c_kid", lists[0].GetChildId(), "listing child")
	c.False(lists[0].GetRefresh(), "outside --list-tools the listing is cached")

	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.EqDeep([]string{"read", "bash"}, reqs[0].GetTools().GetItems(), "tools")
	c.EqDeep([]string{"notion", "ghost"}, reqs[0].GetMcpServers().GetItems(), "mcp servers")
	c.EqDeep([]string{"rafiki:writing-plans", "rafiki:companion"}, reqs[0].GetSkills().GetItems(), "skills")

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	c.Require().Len(lines, 4, "output lines: %q", out.String())
	c.Eq("c_kid: tools set to read, bash", lines[0], "tools line")
	c.Eq("c_kid: mcp servers set to notion, ghost", lines[1], "mcp servers line")
	c.Eq("c_kid: skills set to rafiki:writing-plans, rafiki:companion", lines[2], "skills line")
	c.Eq("c_kid: applies when its turn ends", lines[3], "the live fundi note")
}

// An additive result equal to the current list sends nothing for that list and
// says it is unchanged; with nothing left to send no SetSettings is made.
func TestSettingsUnchangedListIsNotSent(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.listResp = settingsTestListing([]string{"read"}, []string{"linear"}, nil)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--tools", "+read")
	c.NoError(root.Execute(), "settings failed: %s", out.String())
	c.Eq("c_kid: tools unchanged\n", out.String(), "output")
	c.Len(stub.setSettingsRequests(), 0, "an unchanged list sends no SetSettings")
	c.Len(stub.listRequests(), 1, "the listing was read")

	root2, out2 := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--tools", "+read", "--notify", "result")
	c.NoError(root2.Execute(), "settings failed: %s", out2.String())
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "the notify change is sent alone")
	c.Nil(reqs[0].Tools, "the unchanged list is absent")
	c.Require().NotNil(reqs[0].Notify, "notify")
	lines := strings.Split(strings.TrimSpace(out2.String()), "\n")
	c.Require().Len(lines, 2, "output lines: %q", out2.String())
	c.Eq("c_kid: notify set to result", lines[0], "notify line")
	c.Eq("c_kid: tools unchanged", lines[1], "tools unchanged line")
}

// Under -j/-J an all-unchanged additive edit still prints one JSON record: the
// empty response object. The plain unchanged lines are the table mode's.
func TestSettingsUnchangedListJSONOutput(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.listResp = settingsTestListing([]string{"read"}, []string{"linear"}, nil)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--tools", "+read", "-j")
	c.NoError(root.Execute(), "settings -j failed: %s", out.String())
	c.Eq("{}\n", out.String(), "pretty JSON of an unchanged edit")
	var pretty map[string]any
	c.NoError(json.Unmarshal(out.Bytes(), &pretty), "settings -j printed non-JSON:\n%s", out.String())
	c.Empty(pretty, "an empty response object")

	root2, out2 := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--mcp-servers", "+linear", "-J")
	c.NoError(root2.Execute(), "settings -J failed: %s", out2.String())
	c.Eq("{}\n", out2.String(), "one compact JSON record for an unchanged edit")
	c.Len(stub.setSettingsRequests(), 0, "an unchanged list sends no SetSettings")
}

// settingsSplitRoot builds the CLI root with stdout and stderr kept apart and
// cobra's own error printing off, the way the real root runs (main prints the
// returned error and exits non-zero).
func settingsSplitRoot(sub *cobra.Command, args ...string) (*cobra.Command, *bytes.Buffer, *bytes.Buffer) {
	root := &cobra.Command{Use: "rafiki", SilenceUsage: true, SilenceErrors: true}
	root.PersistentFlags().StringP("output", "o", "auto", "")
	root.PersistentFlags().BoolP("json", "j", false, "")
	root.PersistentFlags().BoolP("jsonl", "J", false, "")
	root.PersistentFlags().StringP("color", "c", "auto", "")
	root.PersistentFlags().StringP("profile", "P", "", "")
	root.AddCommand(sub)
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(args)
	return root, &stdout, &stderr
}

// A daemon older than the three fields ignores them; the CLI must not render
// the absent echo as "none". The requested list did not change, so the
// not-applied line goes to stderr, the applied settings stay on stdout, and
// the command fails.
func TestSettingsListNotAppliedWhenTheDaemonDoesNotEchoIt(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.omitListEcho = true

	root, stdout, stderr := settingsSplitRoot(newSettingsCmd(),
		"settings", "c_kid", "--notify", "result", "--tools", "read")
	err := root.Execute()
	c.Error(err, "a list the daemon did not apply must fail")
	c.Eq(settingsNotAppliedMessage, err.Error(), "the returned error")
	c.Eq("c_kid: notify set to result\n", stdout.String(), "stdout carries only the applied setting")
	c.NotStrContains(stdout.String(), "tools", "nothing about the unapplied list on stdout")
	c.StrContains(stderr.String(), "c_kid: tools not applied: this daemon cannot change an agent's tools; upgrade it", "the not-applied report on stderr")
	c.NotStrContains(stderr.String(), "tools set to none", "an absent echo must not read as none")
	c.NotStrContains(stdout.String(), "applies when its turn ends", "nothing was applied")

	// JSON mode keeps stdout JSON and still fails, with the report on stderr.
	stub2 := newSettingsHarness(t)
	stub2.omitListEcho = true
	root2, stdout2, stderr2 := settingsSplitRoot(newSettingsCmd(),
		"settings", "c_kid", "--notify", "result", "--tools", "read", "-j")
	err2 := root2.Execute()
	c.Error(err2, "an unapplied list must fail in JSON mode too")
	c.Eq(settingsNotAppliedMessage, err2.Error(), "the returned error in JSON mode")
	var pretty map[string]any
	c.NoError(json.Unmarshal(stdout2.Bytes(), &pretty), "settings -j printed non-JSON:\n%s", stdout2.String())
	c.Eq("result", pretty["notify"], "the applied setting in the JSON response")
	c.StrContains(stderr2.String(), "c_kid: tools not applied: this daemon cannot change an agent's tools; upgrade it", "the not-applied report on stderr in JSON mode")
}

// --tools and --skills are fundi-only, refused locally in the daemon's words
// before any listing or list arithmetic, for additions, removals and
// replacements alike. mcp_servers is refused for a script agent.
func TestSettingsToolFlagsRefuseUnsupportedKindsLocally(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, tc := range []struct {
		kind, args, want string
	}{
		{"claude", "--tools -read", "tools applies only to fundi agents"},
		{"claude", "--tools +read", "tools applies only to fundi agents"},
		{"claude", "--tools read", "tools applies only to fundi agents"},
		{"claude", "--skills -rafiki:companion", "skills applies only to fundi agents"},
		{"claude", "--skills +rafiki:companion", "skills applies only to fundi agents"},
		{"claude", "--skills all", "skills applies only to fundi agents"},
		{"script", "--tools -read", "tools applies only to fundi agents"},
		{"script", "--mcp-servers -linear", "mcp_servers applies only to fundi and claude agents"},
	} {
		stub := newSettingsHarness(t)
		stub.childKind = tc.kind
		stub.listResp = settingsTestListing([]string{"read"}, []string{"linear"}, []string{"rafiki:companion"})
		args := append([]string{"c_kid"}, strings.Split(tc.args, " ")...)
		err := runSettingsCmd(t, args...)
		c.Error(err, "kind %s with %s", tc.kind, tc.args)
		if err != nil {
			c.Eq(tc.want, err.Error(), "kind %s with %s", tc.kind, tc.args)
		}
		c.Len(stub.listRequests(), 0, "kind %s with %s: no listing before the refusal", tc.kind, tc.args)
		c.Len(stub.setSettingsRequests(), 0, "kind %s with %s: no change sent", tc.kind, tc.args)
	}

	// A claude agent still accepts mcp_servers, which is its gateway list.
	stub := newSettingsHarness(t)
	stub.childKind = "claude"
	c.NoError(runSettingsCmd(t, "c_kid", "--mcp-servers", "linear"), "claude mcp_servers")
	c.Len(stub.setSettingsRequests(), 1, "the claude mcp_servers change reached the daemon")
}

// `--mcp-servers -linear` is a value, not an unknown flag: a leading minus is
// how a removal is written.
func TestSettingsMcpServersMinusParsesAsAValue(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.listResp = settingsTestListing(nil, []string{"linear", "notion"}, nil)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--mcp-servers", "-linear")
	c.NoError(root.Execute(), "settings failed: %s", out.String())
	reqs := stub.setSettingsRequests()
	c.Require().Len(reqs, 1, "SetSettings requests")
	c.Require().NotNil(reqs[0].McpServers, "mcp servers")
	c.EqDeep([]string{"notion"}, reqs[0].GetMcpServers().GetItems(), "linear removed")
	c.StrContains(out.String(), "c_kid: mcp servers set to notion", "output")
}

// --list-tools prints a table of what the agent could have, with what is on and
// the estimated token size of each definition.
func TestSettingsListToolsTable(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.listResp = settingsTestListing(
		[]string{"read"}, []string{"linear"}, []string{"rafiki:writing-plans"})
	stub.listResp.Tools[0].Active = true

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--list-tools", "--refresh")
	c.NoError(root.Execute(), "settings --list-tools failed: %s", out.String())
	text := out.String()
	for _, want := range []string{
		"KIND", "NAME", "ON", "TOKENS",
		"tool", "read", "~100",
		"bash", "~30",
		"mcp", "linear", "linear/get_issue", "linear/list_issues", "~100",
		"notion", "?",
		"ghost", "skill", "rafiki:writing-plans",
	} {
		c.StrContains(text, want, "table output")
	}
	c.StrContains(text, "yes", "an active row")
	c.StrContains(text, "no", "an inactive row")
	lists := stub.listRequests()
	c.Require().Len(lists, 1, "listing calls")
	c.True(lists[0].GetRefresh(), "refresh is passed through")
	c.Len(stub.setSettingsRequests(), 0, "no change was made")
}

// -j and -J print the listing response through emitProto: pretty protojson and
// one compact line.
func TestSettingsListToolsJSONOutput(t *testing.T) {
	c := assert.NewAborting(t)
	stub := newSettingsHarness(t)
	stub.listResp = settingsTestListing([]string{"read"}, []string{"linear"}, nil)

	root, out := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--list-tools", "-j")
	c.NoError(root.Execute(), "settings --list-tools -j failed: %s", out.String())
	var pretty map[string]any
	c.NoError(json.Unmarshal(out.Bytes(), &pretty), "settings -j printed non-JSON:\n%s", out.String())
	c.NotNil(pretty["tools"], "protojson tools")
	c.NotNil(pretty["servers"], "protojson servers")
	c.NotNil(pretty["chosenTools"], "protojson chosenTools")
	c.NotStrContains(out.String(), "\"chosen_tools\"", "protojson must use camelCase")

	root2, out2 := userTestRoot(t, newSettingsCmd(), "settings", "c_kid", "--list-tools", "-J")
	c.NoError(root2.Execute(), "settings --list-tools -J failed: %s", out2.String())
	line := strings.TrimSpace(out2.String())
	c.NotStrContains(line, "\n", "jsonl is one compact line")
	var one map[string]any
	c.NoError(json.Unmarshal([]byte(line), &one), "settings -J printed non-JSON:\n%s", out2.String())
	c.NotNil(one["chosenMcpServers"], "protojson chosenMcpServers")
}

// --list-tools cannot be combined with a change, and --refresh needs it.
func TestSettingsListToolsFlagCombinations(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)

	err := runSettingsCmd(t, "c_kid", "--list-tools", "--notify", "result")
	c.Error(err, "list-tools with a change")
	if err != nil {
		c.StrContains(err.Error(), "--list-tools cannot be combined with a change", "error")
	}
	err = runSettingsCmd(t, "c_kid", "--list-tools", "--tools", "read")
	c.Error(err, "list-tools with --tools")
	err = runSettingsCmd(t, "c_kid", "--refresh")
	c.Error(err, "--refresh alone")
	if err != nil {
		c.StrContains(err.Error(), "--refresh needs --list-tools", "error")
	}
	c.Eq(0, stub.wireCalls(), "requests reached the daemon")
}

// An older daemon answers Unimplemented, which the verb turns into an upgrade
// hint rather than the generic predates-the-control-plane message.
func TestSettingsListToolsOldDaemon(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newSettingsHarness(t)
	stub.listErr = connect.NewError(connect.CodeUnimplemented, errors.New("unimplemented"))

	err := runSettingsCmd(t, "c_kid", "--list-tools")
	c.Error(err, "--list-tools against an old daemon")
	if err != nil {
		c.Eq("this daemon cannot list an agent's tools; upgrade it", err.Error(), "error")
	}
	err = runSettingsCmd(t, "c_kid", "--tools", "+read")
	c.Error(err, "an additive edit against an old daemon")
	if err != nil {
		c.Eq("this daemon cannot list an agent's tools; upgrade it", err.Error(), "additive error")
	}
}

// The turn-ends note is for a live fundi agent alone: an exited child applies
// the edit on resume, and a claude agent relaunches.
func TestSettingsTurnEndsNoteOnlyForALiveFundiAgent(t *testing.T) {
	c := assert.NewAborting(t)

	note := func(t *testing.T, kind, status string, args ...string) string {
		t.Helper()
		stub := newSettingsHarness(t)
		stub.childKind, stub.childStatus = kind, status
		root, out := userTestRoot(t, newSettingsCmd(), append([]string{"settings", "c_kid"}, args...)...)
		c.NoError(root.Execute(), "settings failed: %s", out.String())
		return out.String()
	}

	cases := []struct {
		name         string
		kind, status string
		args         []string
		wantNote     bool
	}{
		{"live fundi", "fundi", "idle", []string{"--tools", "read"}, true},
		{"live legacy fundi", "", "working", []string{"--tools", "read"}, true},
		{"exited fundi", "fundi", "exited", []string{"--tools", "read"}, false},
		{"claude mcp servers", "claude", "idle", []string{"--mcp-servers", "linear"}, false},
		{"live fundi untouched lists", "fundi", "idle", []string{"--notify", "result"}, false},
	}
	for _, tc := range cases {
		got := note(t, tc.kind, tc.status, tc.args...)
		if tc.wantNote {
			c.StrContains(got, "c_kid: applies when its turn ends", "%s", tc.name)
		} else {
			c.NotStrContains(got, "applies when its turn ends", "%s", tc.name)
		}
	}
}
