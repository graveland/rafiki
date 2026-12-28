// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"

	"github.com/multigres/testkit/assert"
)

// ── the context pane ────────────────────────────────────────────────────────

type fakeContext struct {
	rafikiv1connect.UnimplementedControlHandler

	mu   sync.Mutex
	resp *rafikiv1.GetContextBreakdownResponse
	err  error
	asks []string
}

func (f *fakeContext) GetContextBreakdown(_ context.Context, req *connect.Request[rafikiv1.GetContextBreakdownRequest]) (*connect.Response[rafikiv1.GetContextBreakdownResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asks = append(f.asks, req.Msg.GetChildId())
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(f.resp), nil
}

func (f *fakeContext) asked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.asks...)
}

func ptr64(v int64) *int64 { return &v }

func contextCockpit(t *testing.T, f *fakeContext) *Cockpit {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(rafikiv1connect.NewControlHandler(f))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c := NewCockpit(Options{BaseURL: srv.URL, ChildID: "c_1"})
	t.Cleanup(c.shutdown)
	c.Update(tea.WindowSizeMsg{Width: 170, Height: 40})
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)})
	return c
}

func sampleContextBreakdown() *rafikiv1.GetContextBreakdownResponse {
	return &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:   310_000,
		OverheadTokens: 270_000,
		ContextWindow:  1_000_000,
		Groups: []*rafikiv1.ContextGroup{
			{
				Section: "overhead", Kind: "tools", Name: "built-in",
				Count: 12, Bytes: 48_000, Tokens: 145_000,
				Items: []*rafikiv1.ContextItem{
					{Name: "read_file", Count: 1, Bytes: 1_000, Tokens: 3_200},
				},
			},
			{Section: "overhead", Kind: "system", Count: 1, Bytes: 8_000, Tokens: 24_000},
			{Section: "conversation", Kind: "user", Count: 5, Bytes: 20_000, Tokens: 60_000},
		},
		Largest: []*rafikiv1.ContextLargest{
			{Ordinal: 392, Label: "src/main.go", Bytes: 4_000, Tokens: 1_200},
		},
		Warning: "overhead is 60% of the window",
	}
}

// openTheContextPane opens the pane through the rail key without delivering
// the fetch, so a test can inspect the loading state first.
func openTheContextPane(t *testing.T, c *Cockpit) tea.Cmd {
	t.Helper()
	ck := assert.NewAborting(t)
	c.focus = focusRail
	c.selected = "c_1"
	cmd := press(c, "c")
	ck.Require().NotNil(c.context, "c did not open the context pane")
	ck.NotNil(cmd, "opening the pane did not issue a fetch")
	return cmd
}

func TestContextPaneOpensFromTheRailAndIsOnTheHelpPage(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)

	cmd := openTheContextPane(t, c)
	ck.StrContains(paneScreen(c), "Loading…", "the pane opens with a loading line before the answer lands")
	ck.Eq(0, c.railCols(), "a modal hides the rail")
	ck.NotNil(c.context, "pane open")

	delivered(t, c, cmd)
	ck.StrContains(paneScreen(c), "System prompt", "the breakdown landed")

	help := strings.Join(c.helpLines(160), "\n")
	ck.StrContains(help, "Show what fills the agent's context.", "the help page names the pane")
	k := defaultKeyMap()
	ck.EqDeep([]string{"c"}, k.ContextPane.Keys(), "ContextPane binding")
	ck.Eq("context", k.ContextPane.Help().Desc, "ContextPane help label")
}

func TestContextPaneRendersBreakdown(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)
	delivered(t, c, openTheContextPane(t, c))

	out := paneScreen(c)
	for _, want := range []string{
		"Context  310k / 1000k",
		"overhead is 60% of the window",
		"Overhead", "Conversation", "Largest items",
		"built-in", "System prompt", "Your messages",
		"12", "~145k", "24k", "60k",
		"47%", "8%", "19%",
		"#392", "src/main.go", "~1k", "4000 bytes",
		"Sizes are estimates, as of the last request.",
	} {
		ck.StrContains(out, want, "the breakdown is missing")
	}
}

func TestContextPaneHeaderOmitsUnknownWindow(t *testing.T) {
	ck := assert.NewCollecting(t)
	resp := &rafikiv1.GetContextBreakdownResponse{PromptTokens: 310_000}
	c := contextCockpit(t, &fakeContext{resp: resp})
	delivered(t, c, openTheContextPane(t, c))

	out := paneScreen(c)
	ck.StrContains(out, "Context  310k", "a response without a window names the prompt alone")
	ck.NotStrContains(out, " / ", "no window must not render a denominator")
}

// The pane's title map for every kind the daemon sends, and an unknown kind
// shown as it is.
func TestContextPaneGroupTitles(t *testing.T) {
	ck := assert.NewCollecting(t)
	for kind, want := range map[string]string{
		"system":           "System prompt",
		"skills":           "Skills listing",
		"instructions":     "Instruction files",
		"agent-types":      "Agent types",
		"mcp-instructions": "MCP instructions",
		"hooks":            "Hooks",
		"user":             "Your messages",
		"agent":            "Agent text",
		"thinking":         "Thinking",
		"tool-calls":       "Tool calls",
		"tool-results":     "Tool results",
		"images":           "Images",
		"summary":          "Compaction summary",
		"notices":          "Notices",
		"other":            "Other",
	} {
		ck.Eq(want, contextGroupTitle(&rafikiv1.ContextGroup{Kind: kind}), "title for %s", kind)
	}
	ck.Eq("built-in", contextGroupTitle(&rafikiv1.ContextGroup{Kind: "tools", Name: "built-in"}),
		"a tools group shows its name")
	ck.Eq("tools", contextGroupTitle(&rafikiv1.ContextGroup{Kind: "tools"}),
		"a tools group with no name falls back to tools")
	ck.Eq("something-new", contextGroupTitle(&rafikiv1.ContextGroup{Kind: "something-new"}),
		"an unknown kind shows as it is")
}

func TestContextPaneRendersUnknownKindAsIs(t *testing.T) {
	ck := assert.NewCollecting(t)
	resp := &rafikiv1.GetContextBreakdownResponse{
		PromptTokens: 1_000,
		Groups: []*rafikiv1.ContextGroup{
			{Section: "conversation", Kind: "something-new", Count: 1, Tokens: 400},
		},
	}
	c := contextCockpit(t, &fakeContext{resp: resp})
	delivered(t, c, openTheContextPane(t, c))
	ck.StrContains(paneScreen(c), "something-new", "an unknown kind keeps its own name")
}

// An answer for a different child is dropped, and the pane still accepts the
// answer for the child it was opened for.
func TestContextPaneIgnoresAnAnswerForAnotherChild(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)

	cmd := openTheContextPane(t, c)
	other := &rafikiv1.GetContextBreakdownResponse{
		PromptTokens: 999,
		Largest:      []*rafikiv1.ContextLargest{{Ordinal: 7, Label: "WRONG-CHILD"}},
	}
	c.Update(contextBreakdownMsg{childID: "c_2", resp: other})
	ck.Nil(c.context.data, "an answer for another child must be ignored")
	ck.StrContains(paneScreen(c), "Loading…", "the pane is still waiting for its own answer")
	ck.NotStrContains(paneScreen(c), "WRONG-CHILD", "the other child's answer must not be drawn")

	delivered(t, c, cmd)
	ck.Require().NotNil(c.context.data, "the pane's own answer landed")
	ck.StrContains(paneScreen(c), "src/main.go", "the opened child's breakdown is drawn")
	ck.NotStrContains(paneScreen(c), "WRONG-CHILD", "the other child's answer never appears")

	// A closed pane ignores a late answer too.
	c.context = nil
	c.Update(contextBreakdownMsg{childID: "c_1", resp: sampleContextBreakdown()})
	ck.Nil(c.context, "a closed pane stays closed")
}

func TestContextPaneExpandsAndCollapsesItems(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)
	delivered(t, c, openTheContextPane(t, c))
	ck.NotStrContains(paneScreen(c), "read_file", "items start collapsed")

	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	ck.StrContains(paneScreen(c), "read_file", "enter opens the group's items")

	c.Update(tea.KeyPressMsg{Code: tea.KeySpace, Text: " "})
	ck.NotStrContains(paneScreen(c), "read_file", "space closes the group's items")

	c.Update(tea.KeyPressMsg{Code: tea.KeySpace, Text: " "})
	ck.StrContains(paneScreen(c), "read_file", "space opens the group's items again")
}

func TestContextPaneMovesReloadsAndCloses(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)
	delivered(t, c, openTheContextPane(t, c))
	ck.Eq(0, c.context.cur, "cursor starts on the first group")

	c.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	ck.Eq(1, c.context.cur, "down moves the cursor")
	c.Update(tea.KeyPressMsg{Code: tea.KeyUp})
	ck.Eq(0, c.context.cur, "up moves the cursor back")
	c.Update(tea.KeyPressMsg{Code: 'j', Text: "j"})
	ck.Eq(1, c.context.cur, "j moves down")
	c.Update(tea.KeyPressMsg{Code: 'k', Text: "k"})
	ck.Eq(0, c.context.cur, "k moves up")

	reload := c.handleKeyAndCmd(tea.KeyPressMsg{Code: 'r', Text: "r"})
	ck.StrContains(paneScreen(c), "Loading…", "reload shows the loading line")
	delivered(t, c, reload)
	ck.EqDeep([]string{"c_1", "c_1"}, f.asked(), "reload asks the daemon again for the same child")
	ck.StrContains(paneScreen(c), "System prompt", "the reloaded breakdown is drawn")

	c.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	ck.Nil(c.context, "esc closes the pane")

	delivered(t, c, openTheContextPane(t, c))
	c.Update(tea.KeyPressMsg{Code: 'q', Text: "q"})
	ck.Nil(c.context, "q closes the pane")
}

// handleKeyAndCmd runs the real key path and returns the command it issued.
func (c *Cockpit) handleKeyAndCmd(msg tea.KeyPressMsg) tea.Cmd {
	_, cmd := c.Update(msg)
	return cmd
}

func TestContextPaneScrollsWhenTallerThanTheScreen(t *testing.T) {
	ck := assert.NewCollecting(t)
	var groups []*rafikiv1.ContextGroup
	for i := 0; i < 20; i++ {
		groups = append(groups, &rafikiv1.ContextGroup{
			Section: "conversation", Kind: "tools", Name: "srv" + itoa(int64(i)),
			Count: 1, Tokens: 100,
		})
	}
	f := &fakeContext{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens: 10_000,
		Groups:       groups,
	}}
	c := contextCockpit(t, f)
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 12})
	delivered(t, c, openTheContextPane(t, c))

	top := paneScreen(c)
	ck.StrContains(top, "srv0", "the first group is visible at the top")
	ck.NotStrContains(top, "srv19", "a group below the screen is not drawn yet")
	ck.StrContains(top, "more", "a taller list says there is more below")

	for i := 0; i < len(groups); i++ {
		c.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	}
	bottom := paneScreen(c)
	ck.StrContains(bottom, "srv19", "moving to the last group scrolls it into view")
	ck.NotStrContains(bottom, "srv0", "the first group scrolled off the top")
	ck.StrContains(bottom, "↑", "the scroll marker says rows are above")
}

func TestContextPanePasteIsSwallowedAndModalOwnsKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)
	delivered(t, c, openTheContextPane(t, c))

	handled := false
	_, handled = c.pasteToModal("typed into the modal")
	ck.True(handled, "the modal swallows a paste")
	ck.NotNil(c.context, "the pane stays open")
	ck.Eq("", c.ta.Value(), "a paste must not fall through to the input behind the modal")

	c.Update(tea.KeyPressMsg{Code: 'x', Text: "x"})
	ck.NotNil(c.context, "a modal key must not reach the rail behind the modal")
}

func TestContextPaneErrorTexts(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{
			name: "unimplemented",
			err:  connect.NewError(connect.CodeUnimplemented, errors.New("no such method")),
			want: "This daemon does not report context details; upgrade it.",
		},
		{
			name: "failed precondition",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("this agent has not completed a request yet")),
			want: "this agent has not completed a request yet",
		},
		{
			name: "other",
			err:  connect.NewError(connect.CodeInternal, errors.New("internal details")),
			want: "internal details",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c := contextCockpit(t, &fakeContext{err: tc.err})
			delivered(t, c, openTheContextPane(t, c))
			ck.StrContains(paneScreen(c), tc.want, "the pane shows the mapped error")
		})
	}
}
