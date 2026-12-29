// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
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
}

func (s *settingsStubControl) GetChild(
	_ context.Context,
	req *connect.Request[rafikiv1.GetChildRequest],
) (*connect.Response[rafikiv1.GetChildResponse], error) {
	s.mu.Lock()
	s.gets++
	s.mu.Unlock()
	return connect.NewResponse(&rafikiv1.GetChildResponse{
		Child: &rafikiv1.ChildSummary{ChildId: req.Msg.GetChildId(), Status: "idle"},
	}), nil
}

func (s *settingsStubControl) SetSettings(
	_ context.Context,
	req *connect.Request[rafikiv1.SetSettingsRequest],
) (*connect.Response[rafikiv1.SetSettingsResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req.Msg)
	return connect.NewResponse(&rafikiv1.SetSettingsResponse{
		ChildId:          req.Msg.GetChildId(),
		Executors:        req.Msg.Executors,
		Secrets:          req.Msg.Secrets,
		Notify:           req.Msg.Notify,
		ContextWarning:   req.Msg.ContextWarning,
		ProviderKeys:     req.Msg.ProviderKeys,
		ClaudeMcpServers: req.Msg.ClaudeMcpServers,
		ClaudeTools:      req.Msg.ClaudeTools,
		Warnings:         append([]string{}, s.warnings...),
	}), nil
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
	c.StrContains(err.Error(), "pass at least one of --executors, --secrets, --key, --notify, --context-warning, --claude-mcp-servers, --claude-tools", "error")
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
