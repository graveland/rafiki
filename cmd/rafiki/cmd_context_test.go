// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/profile"

	"github.com/multigres/testkit/assert"
)

// contextStubControl serves the two RPCs `rafiki context` reaches: ListChildren
// for target resolution and GetContextBreakdown for the breakdown itself. Every
// breakdown request is recorded so a test can assert the resolved child id
// reached the wire.
type contextStubControl struct {
	rafikiv1connect.UnimplementedControlHandler

	mu       sync.Mutex
	children []*rafikiv1.ChildSummary
	resp     *rafikiv1.GetContextBreakdownResponse
	err      error
	reqs     []*rafikiv1.GetContextBreakdownRequest
}

func (s *contextStubControl) ListChildren(
	_ context.Context,
	_ *connect.Request[rafikiv1.ListChildrenRequest],
) (*connect.Response[rafikiv1.ListChildrenResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return connect.NewResponse(&rafikiv1.ListChildrenResponse{
		Children: append([]*rafikiv1.ChildSummary(nil), s.children...),
	}), nil
}

func (s *contextStubControl) GetContextBreakdown(
	_ context.Context,
	req *connect.Request[rafikiv1.GetContextBreakdownRequest],
) (*connect.Response[rafikiv1.GetContextBreakdownResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqs = append(s.reqs, req.Msg)
	if s.err != nil {
		return nil, s.err
	}
	if s.resp == nil {
		return connect.NewResponse(&rafikiv1.GetContextBreakdownResponse{}), nil
	}
	return connect.NewResponse(s.resp), nil
}

func (s *contextStubControl) requests() []*rafikiv1.GetContextBreakdownRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*rafikiv1.GetContextBreakdownRequest(nil), s.reqs...)
}

// newContextHarness wires an isolated profile at a Connect stub served on the
// profile's own socket, the one path `rafiki context` dials.
func newContextHarness(t *testing.T, stub *contextStubControl) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()

	// A short directory, not t.TempDir(): a unix socket path is capped near 104
	// bytes and t.TempDir() nests under the full test name.
	dir, err := os.MkdirTemp("", "ctx")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")

	routePath, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, routePath, handler)

	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
}

// runContextCLI executes `rafiki context <args...>` through the real root so
// the inherited -j/-J/-o flags behave as they do in the binary.
func runContextCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := newRootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs(append([]string{"context"}, args...))
	err := root.Execute()
	return out.String(), err
}

// contextSampleResponse is the breakdown the table tests render: groups add up
// to 310k prompt tokens over a 1M window, with a warning present and the
// context-filling threshold at half the window.
func contextSampleResponse() *rafikiv1.GetContextBreakdownResponse {
	return &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         310000,
		OverheadTokens:       172000,
		ContextWindow:        1000000,
		ContextWarningTokens: 500000,
		Groups: []*rafikiv1.ContextGroup{
			{
				Section: "overhead", Kind: "tools", Name: "built-in",
				Count: 120, Bytes: 400000, Tokens: 145000,
				Items: []*rafikiv1.ContextItem{
					{Name: "grep", Count: 1, Bytes: 14000, Tokens: 5000},
					{Name: "bash", Count: 1, Bytes: 12000, Tokens: 4000},
				},
			},
			{Section: "overhead", Kind: "system", Count: 1, Bytes: 70000, Tokens: 27000},
			{Section: "conversation", Kind: "user", Count: 3, Bytes: 240000, Tokens: 138000},
		},
		Warning: "overhead is 17% of the context window (172k tokens)",
	}
}

// contextLargestSampleResponse is the breakdown the largest-items tests render:
// the sample's group table plus the conversation blocks the daemon ranked
// largest, keyed by the ordinals GetHistory numbers them by.
func contextLargestSampleResponse() *rafikiv1.GetContextBreakdownResponse {
	resp := contextSampleResponse()
	resp.Largest = []*rafikiv1.ContextLargest{
		{Ordinal: 392, Label: "WebFetch", Bytes: 400000, Tokens: 145000},
		{Ordinal: 401, Label: "thinking", Bytes: 12000, Tokens: 4000},
	}
	return resp
}

func contextLineContaining(out, needle string) string {
	for _, ln := range strings.Split(out, "\n") {
		if strings.Contains(ln, needle) {
			return ln
		}
	}
	return ""
}

func TestContextTokenFormatting(t *testing.T) {
	c := assert.NewCollecting(t)

	cases := []struct {
		tokens int64
		want   string
	}{
		{0, "0"},
		{999, "999"},
		{1000, "1k"},
		{145000, "145k"},
		{145600, "145k"},
		{310000, "310k"},
		{1000000, "1000k"},
	}
	for _, tc := range cases {
		c.Eq(tc.want, formatTokenK(tc.tokens), "formatTokenK(%d)", tc.tokens)
	}

	c.Eq(int64(31), contextShare(310000, 1000000), "share of a known window")
	c.Eq(int64(47), contextShare(145000, 310000), "share of the prompt")
	c.Eq(int64(0), contextShare(0, 1000000), "zero part")
	c.Eq(int64(0), contextShare(5000, 0), "unknown total has no share")
}

func TestContextCommandShape(t *testing.T) {
	c := assert.NewCollecting(t)
	cmd, _, err := newRootCmd().Find([]string{"context"})
	c.Require().NoError(err, "context registered on the root")
	c.Eq("context", cmd.Name(), "command name")
	c.Eq("Show what fills an agent's context", cmd.Short, "short help")
	c.Error(cmd.Args(cmd, nil), "no target must be refused")
	c.NoError(cmd.Args(cmd, []string{"c_1"}), "one target")
	c.Error(cmd.Args(cmd, []string{"c_1", "c_2"}), "two targets must be refused")
}

func TestContextTable(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{
		children: []*rafikiv1.ChildSummary{{ChildId: "c_worker", Name: "worker"}},
		resp:     contextSampleResponse(),
	}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "worker")
	c.Require().NoError(err, "rafiki context worker")

	reqs := stub.requests()
	c.Require().Len(reqs, 1, "GetContextBreakdown requests")
	c.Eq("c_worker", reqs[0].GetChildId(), "name resolved to the child id")

	c.StrContains(out, "Context: 310k of 1000k tokens (31%)\n", "headline")
	for _, header := range []string{"SECTION", "GROUP", "COUNT", "TOKENS", "SHARE"} {
		c.StrContains(out, header, "table header")
	}

	toolsLine := contextLineContaining(out, "built-in")
	c.StrContains(toolsLine, "overhead", "tools row section")
	c.StrContains(toolsLine, "120", "tools row count")
	c.StrContains(toolsLine, "~145k", "tools row tokens")
	c.StrContains(toolsLine, "47%", "tools row share")

	systemLine := contextLineContaining(out, "system")
	c.StrContains(systemLine, "overhead", "system row section")
	c.StrContains(systemLine, "~27k", "system row tokens")
	c.StrContains(systemLine, "9%", "system row share")

	userLine := contextLineContaining(out, "user")
	c.StrContains(userLine, "conversation", "user row section")
	c.StrContains(userLine, "3", "user row count")
	c.StrContains(userLine, "~138k", "user row tokens")
	c.StrContains(userLine, "45%", "user row share")

	c.NotStrContains(out, "grep", "items stay out of the table without --items")

	c.StrContains(out, "Free  ~690k\n", "free space line")
	c.StrContains(out, "Warning at 500k (50%)\n", "context warning threshold line")
	headlineAt := strings.Index(out, "Context: 310k of 1000k tokens (31%)")
	freeAt := strings.Index(out, "Free  ~690k")
	thresholdAt := strings.Index(out, "Warning at 500k (50%)")
	sectionAt := strings.Index(out, "SECTION")
	c.True(headlineAt >= 0 && freeAt > headlineAt && thresholdAt > freeAt && sectionAt > thresholdAt,
		"summary lines must sit above the table in headline, free, warning-at order:\n%s", out)

	warnAt := strings.Index(out, "overhead is 17% of the context window (172k tokens)")
	noteAt := strings.Index(out, contextEstimateNote)
	c.True(warnAt >= 0, "warning line is missing:\n%s", out)
	c.True(noteAt > warnAt, "the estimate note must follow the warning:\n%s", out)
}

func TestContextSummaryClampsFreeAndRoundsWarning(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         1200000,
		ContextWindow:        1000000,
		ContextWarningTokens: 145600,
	}}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.Eq("Context: 1200k of 1000k tokens (120%)", contextLineContaining(out, "Context:"), "headline")
	c.Eq("Free  ~0", contextLineContaining(out, "Free  "), "free space clamps at zero")
	c.Eq("Warning at 145k (15%)", contextLineContaining(out, "Warning at"), "warning threshold rounds its percent")
}

func TestContextSummaryOmitsFreeWhenPromptUnknown(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         0,
		ContextWindow:        1000000,
		ContextWarningTokens: 500000,
	}}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.NotStrContains(out, "Free  ", "free space is omitted without a prompt total")
	c.Eq("Warning at 500k (50%)", contextLineContaining(out, "Warning at"), "warning threshold stays")
}

func TestContextSummaryOmitsWarningWhenOff(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         42000,
		ContextWindow:        100000,
		ContextWarningTokens: 0,
	}}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.Eq("Free  ~58k", contextLineContaining(out, "Free  "), "free space line")
	c.NotStrContains(out, "Warning at", "warning threshold is omitted when off")
}

// Token counts truncate to whole thousands so the table matches the cockpit
// and the daemon's warning text: 145,600 is ~145k everywhere, never ~146k.
func TestContextTableTruncatesTokens(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:   145600,
		OverheadTokens: 145600,
		ContextWindow:  1000000,
		Groups: []*rafikiv1.ContextGroup{
			{Section: "overhead", Kind: "tools", Name: "built-in", Count: 120, Bytes: 400000, Tokens: 145600},
		},
		Warning: "overhead is 15% of the context window (145k tokens)",
	}}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.StrContains(out, "Context: 145k of 1000k tokens (15%)\n", "headline truncates")
	toolsLine := contextLineContaining(out, "built-in")
	c.StrContains(toolsLine, "~145k", "table tokens truncate")
	c.NotStrContains(toolsLine, "~146k", "table tokens must not round up")
	c.StrContains(out, "overhead is 15% of the context window (145k tokens)", "warning line")
}

func TestContextItems(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: contextSampleResponse()}
	newContextHarness(t, stub)

	plain, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.NotStrContains(plain, "grep", "no items without --items")

	expanded, err := runContextCLI(t, "c_worker", "--items")
	c.Require().NoError(err, "rafiki context c_worker --items")
	grepLine := contextLineContaining(expanded, "grep")
	c.StrContains(grepLine, "  grep", "the item name is indented under its group")
	c.NotStrContains(grepLine, "overhead", "an item row leaves the section empty")
	c.StrContains(grepLine, "~5k", "item tokens")
	c.StrContains(grepLine, "2%", "item share")
	bashLine := contextLineContaining(expanded, "bash")
	c.StrContains(bashLine, "  bash", "the item name is indented under its group")
	c.StrContains(bashLine, "~4k", "item tokens")
	c.StrContains(bashLine, "1%", "item share")
}

func TestContextLargestItems(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: contextLargestSampleResponse()}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")

	c.StrContains(out, "Largest items", "largest items section heading")
	first := contextLineContaining(out, "#392")
	c.StrContains(first, "WebFetch", "largest row label")
	c.StrContains(first, "~145k", "largest row tokens")
	c.StrContains(first, "400000", "largest row bytes")
	second := contextLineContaining(out, "#401")
	c.StrContains(second, "thinking", "largest row label")
	c.StrContains(second, "~4k", "largest row tokens")

	// The section sits after the group table and before the warning and the
	// estimate note, like the groups it follows.
	groupAt := strings.Index(out, "built-in")
	headingAt := strings.Index(out, "Largest items")
	warnAt := strings.Index(out, "overhead is 17% of the context window")
	noteAt := strings.Index(out, contextEstimateNote)
	c.True(groupAt >= 0 && headingAt > groupAt && warnAt > headingAt && noteAt > warnAt,
		"the largest-items section must follow the group table and precede the warning and note:\n%s", out)

	// JSON and JSONL stay the response itself: no rendered section, and the
	// entries keep the daemon's labels verbatim.
	pretty, err := runContextCLI(t, "c_worker", "-j")
	c.Require().NoError(err, "rafiki context c_worker -j")
	c.NotStrContains(pretty, "Largest items", "JSON output carries no rendered section")
	var got struct {
		Largest []struct {
			Ordinal int32  `json:"ordinal"`
			Label   string `json:"label"`
			Bytes   string `json:"bytes"`
			Tokens  string `json:"tokens"`
		} `json:"largest"`
	}
	c.Require().NoError(json.Unmarshal([]byte(pretty), &got), "decode JSON output:\n%s", pretty)
	c.Require().Len(got.Largest, 2, "largest entries in JSON")
	c.Eq(int32(392), got.Largest[0].Ordinal, "JSON ordinal")
	c.Eq("WebFetch", got.Largest[0].Label, "JSON label")
	c.Eq("145000", got.Largest[0].Tokens, "JSON tokens")
	c.Eq("400000", got.Largest[0].Bytes, "JSON bytes")
}

// TestContextLargestOmittedWhenEmpty pins the section out of the table when
// the daemon reports no largest entries: no heading, no table, no gap.
func TestContextLargestOmittedWhenEmpty(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: contextSampleResponse()}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.NotStrContains(out, "Largest items", "no largest section without entries")
	c.NotStrContains(out, "ORDINAL", "no largest table header without entries")
}

// TestContextLargestLabelIsSanitized pins a label to one clean table cell: the
// escape sequences and control characters a tool name may carry are dropped,
// line breaks become spaces, and an empty label reads "(unnamed)".
func TestContextLargestLabelIsSanitized(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:  310000,
		ContextWindow: 1000000,
		Largest: []*rafikiv1.ContextLargest{
			{Ordinal: 7, Label: "tool\x1b[2K\nsecond\tline", Bytes: 14000, Tokens: 5000},
			{Ordinal: 8, Label: "\x1b[2K", Bytes: 14000, Tokens: 5000},
		},
	}}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context c_worker")
	c.NotStrContains(out, "\x1b", "no escape from a label survives in plain output")
	c.StrContains(contextLineContaining(out, "#7"), "tool second line", "line breaks and escapes flatten")
	c.StrContains(contextLineContaining(out, "#8"), "(unnamed)", "an empty label is named")
}

func TestContextJSON(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: contextSampleResponse()}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker", "-j")
	c.Require().NoError(err, "rafiki context c_worker -j")
	var got map[string]any
	c.Require().NoError(json.Unmarshal([]byte(out), &got), "decode JSON output:\n%s", out)
	c.Eq("310000", got["promptTokens"], "promptTokens is protojson's string int64")
	c.Eq("172000", got["overheadTokens"], "overheadTokens")
	window, ok := got["contextWindow"].(float64)
	c.Require().True(ok, "contextWindow is a number")
	c.Eq(float64(1000000), window, "contextWindow")
	c.Eq("overhead is 17% of the context window (172k tokens)", got["warning"], "warning")
	c.Eq("500000", got["contextWarningTokens"], "contextWarningTokens")
	c.NotStrContains(out, "Free  ", "JSON output carries no computed free-space line")
	c.NotStrContains(out, "Warning at", "JSON output carries no computed warning-at line")
	groups, ok := got["groups"].([]any)
	c.Require().True(ok, "groups is an array")
	c.Require().Len(groups, 3, "groups")
	first, ok := groups[0].(map[string]any)
	c.Require().True(ok, "group is an object")
	c.Eq("built-in", first["name"], "group name")
	c.Eq("145000", first["tokens"], "group tokens")
	items, ok := first["items"].([]any)
	c.Require().True(ok, "items is an array")
	c.Require().Len(items, 2, "items")
	item, ok := items[0].(map[string]any)
	c.Require().True(ok, "item is an object")
	c.Eq("grep", item["name"], "item name")

	line, err := runContextCLI(t, "c_worker", "-J")
	c.Require().NoError(err, "rafiki context c_worker -J")
	c.Eq(1, strings.Count(line, "\n"), "JSONL is one record and one newline:\n%s", line)
	var one map[string]any
	c.Require().NoError(json.Unmarshal([]byte(strings.TrimSpace(line)), &one), "decode JSONL output:\n%s", line)
	c.Eq("310000", one["promptTokens"], "JSONL promptTokens")
	c.Eq("500000", one["contextWarningTokens"], "JSONL contextWarningTokens")
	c.NotStrContains(line, "Free  ", "JSONL output carries no computed free-space line")
	c.NotStrContains(line, "Warning at", "JSONL output carries no computed warning-at line")
}

func TestContextUnknownWindow(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         42000,
		ContextWindow:        0,
		ContextWarningTokens: 500000,
		Groups: []*rafikiv1.ContextGroup{
			{Section: "overhead", Kind: "tools", Name: "built-in", Count: 4, Bytes: 100000, Tokens: 42000},
		},
	}}
	newContextHarness(t, stub)

	out, err := runContextCLI(t, "c_worker")
	c.Require().NoError(err, "rafiki context with an unknown window")
	headline := contextLineContaining(out, "Context:")
	c.Eq("Context: 42k tokens", headline, "headline drops the window and its percent")
	toolsLine := contextLineContaining(out, "built-in")
	c.StrContains(toolsLine, "~42k", "tool tokens")
	c.StrContains(toolsLine, "100%", "share is still of the prompt")
	c.NotStrContains(out, "Free  ", "free space is omitted without a window")
	c.NotStrContains(out, "Warning at", "warning threshold is omitted without a window")
	c.StrContains(out, contextEstimateNote, "estimate note")
}

func TestContextUnimplemented(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{
		err: connect.NewError(connect.CodeUnimplemented,
			errors.New("procedure rafiki.v1.Control/GetContextBreakdown is not implemented")),
	}
	newContextHarness(t, stub)

	_, err := runContextCLI(t, "c_worker")
	c.Require().Error(err, "an old daemon must fail")
	c.Eq("this daemon does not report context details; upgrade it", err.Error(), "unimplemented text")
}

func TestContextConnectErrorUsesTheSharedFormatter(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := &contextStubControl{
		err: connect.NewError(connect.CodeFailedPrecondition,
			errors.New("this agent has not completed a request yet")),
	}
	newContextHarness(t, stub)

	_, err := runContextCLI(t, "c_worker")
	c.Require().Error(err, "a failed precondition must fail the command")
	c.Eq("failed_precondition: this agent has not completed a request yet", err.Error(), "error text")
}
