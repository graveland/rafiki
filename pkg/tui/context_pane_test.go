// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// ── the context pane ────────────────────────────────────────────────────────

type fakeContext struct {
	rafikiv1connect.UnimplementedControlHandler

	mu    sync.Mutex
	resp  *rafikiv1.GetContextBreakdownResponse
	err   error
	block bool
	asks  []string

	claudeListing *rafikiv1.ListClaudeToolsResponse
	claudeErr     error
	claudeAsks    []string
}

func (f *fakeContext) ListClaudeTools(_ context.Context, req *connect.Request[rafikiv1.ListClaudeToolsRequest]) (*connect.Response[rafikiv1.ListClaudeToolsResponse], error) {
	f.mu.Lock()
	f.claudeAsks = append(f.claudeAsks, req.Msg.GetChildId())
	listing, err := f.claudeListing, f.claudeErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(listing), nil
}

func (f *fakeContext) claudeListAsked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.claudeAsks...)
}

func (f *fakeContext) GetContextBreakdown(ctx context.Context, req *connect.Request[rafikiv1.GetContextBreakdownRequest]) (*connect.Response[rafikiv1.GetContextBreakdownResponse], error) {
	f.mu.Lock()
	f.asks = append(f.asks, req.Msg.GetChildId())
	block, resp, err := f.block, f.resp, f.err
	f.mu.Unlock()
	if block {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
			return connect.NewResponse(resp), nil
		}
	}
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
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
		PromptTokens:         310_000,
		OverheadTokens:       270_000,
		ContextWindow:        1_000_000,
		ContextWarningTokens: 500_000,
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
		"Free  ~690k",
		"Warning at 500k (50%)",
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

// The summary lines: free space is computed in the client and clamped at 0,
// and the warning threshold names the token count and whole-number percent.
// Each line is omitted when its own inputs are missing.
func TestContextPaneFreeSpaceAndWarningThreshold(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prompt   int64
		window   int32
		warnTok  int64
		want     []string
		dontWant []string
	}{
		{
			name: "both lines", prompt: 310_000, window: 1_000_000, warnTok: 500_000,
			want: []string{"Free  ~690k", "Warning at 500k (50%)"},
		},
		{
			name:   "prompt exceeds the window clamps free space to zero",
			prompt: 1_200_000, window: 1_000_000, warnTok: 500_000,
			want: []string{"Free  ~0", "Warning at 500k (50%)"},
		},
		{
			name:   "threshold percent rounds",
			prompt: 310_000, window: 1_000_000, warnTok: 666_000,
			want: []string{"Warning at 666k (67%)"},
		},
		{
			name:   "warning threshold zero omits the warning line",
			prompt: 310_000, window: 1_000_000, warnTok: 0,
			want:     []string{"Free  ~690k"},
			dontWant: []string{"Warning at"},
		},
		{
			name:   "unknown window omits both lines",
			prompt: 310_000, window: 0, warnTok: 500_000,
			dontWant: []string{"Free", "Warning at"},
		},
		{
			name:   "zero prompt omits the free line only",
			prompt: 0, window: 1_000_000, warnTok: 500_000,
			want:     []string{"Warning at 500k (50%)"},
			dontWant: []string{"Free"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			resp := &rafikiv1.GetContextBreakdownResponse{
				PromptTokens:         tc.prompt,
				ContextWindow:        tc.window,
				ContextWarningTokens: tc.warnTok,
			}
			c := contextCockpit(t, &fakeContext{resp: resp})
			delivered(t, c, openTheContextPane(t, c))
			out := paneScreen(c)
			for _, want := range tc.want {
				ck.StrContains(out, want, "the summary line is missing")
			}
			for _, dontWant := range tc.dontWant {
				ck.NotStrContains(out, dontWant, "the summary line must be omitted")
			}
		})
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
	ck.NotStrContains(out, "Free", "no window must not render free space")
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

// Scrolling down and back up restores the summary lines above the first group,
// and landing on the last group reveals the trailing Largest items lines.
func TestContextPaneScrollsBackToTopAndBottom(t *testing.T) {
	ck := assert.NewCollecting(t)
	groups := make([]*rafikiv1.ContextGroup, 0, 14)
	for i := 0; i < 14; i++ {
		groups = append(groups, &rafikiv1.ContextGroup{
			Section: "conversation", Kind: "tools", Name: fmt.Sprintf("grp%02d", i),
			Count: 1, Tokens: 100,
		})
	}
	f := &fakeContext{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         310_000,
		ContextWindow:        1_000_000,
		ContextWarningTokens: 500_000,
		Warning:              "overhead is high",
		Groups:               groups,
	}}
	c := contextCockpit(t, f)
	c.Update(tea.WindowSizeMsg{Width: 80, Height: 16})
	delivered(t, c, openTheContextPane(t, c))

	topLines := []string{"Free  ~690k", "Warning at 500k (50%)", "overhead is high", "Overhead"}
	top := paneScreen(c)
	for _, want := range topLines {
		ck.StrContains(top, want, "the top lines are visible at open")
	}

	for i := 0; i < 30; i++ {
		c.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	}
	bottom := paneScreen(c)
	ck.StrContains(bottom, "grp13", "the last group is at the bottom")
	ck.StrContains(bottom, "Largest items", "the trailing Largest items heading is reached at the bottom")

	for i := 0; i < 30; i++ {
		c.Update(tea.KeyPressMsg{Code: tea.KeyUp})
	}
	back := paneScreen(c)
	for _, want := range topLines {
		ck.StrContains(back, want, "scrolling back up restores the top lines")
	}
	ck.NotStrContains(back, "↑ ", "at the top there is nothing above to scroll to")
}

// The reviewer's case: a short screen, one long expanded group, a second
// expandable group last, and largest blocks below them. Walking the cursor
// through every stop must show every item and every largest row.
func TestContextPaneScrollsThroughExpandedItemsAndLargest(t *testing.T) {
	ck := assert.NewCollecting(t)
	items := make([]*rafikiv1.ContextItem, 0, 40)
	for i := 0; i < 40; i++ {
		items = append(items, &rafikiv1.ContextItem{
			Name: fmt.Sprintf("item%02d", i), Count: 1, Bytes: 100, Tokens: 10,
		})
	}
	secondItems := []*rafikiv1.ContextItem{
		{Name: "second-item0", Count: 1, Tokens: 10},
		{Name: "second-item1", Count: 1, Tokens: 10},
	}
	largest := make([]*rafikiv1.ContextLargest, 0, 12)
	for i := 0; i < 12; i++ {
		largest = append(largest, &rafikiv1.ContextLargest{
			Ordinal: int32(100 + i),
			Label:   fmt.Sprintf("largest%02d", i),
			Bytes:   1_000, Tokens: 100,
		})
	}
	f := &fakeContext{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens: 10_000,
		Groups: []*rafikiv1.ContextGroup{
			{Section: "conversation", Kind: "tools", Name: "alpha", Count: 40, Tokens: 4_000, Items: items},
			{Section: "conversation", Kind: "tools", Name: "beta", Count: 2, Tokens: 20, Items: secondItems},
		},
		Largest: largest,
	}}
	c := contextCockpit(t, f)
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 16})
	delivered(t, c, openTheContextPane(t, c))
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter}) // expand alpha

	targets := []string{"alpha", "beta", "Largest items"}
	for i := 0; i < 40; i++ {
		targets = append(targets, fmt.Sprintf("item%02d", i))
	}
	targets = append(targets, "second-item0", "second-item1")
	for i := 0; i < 12; i++ {
		targets = append(targets, fmt.Sprintf("largest%02d", i))
	}
	seen := map[string]bool{}
	collect := func() {
		out := paneScreen(c)
		for _, want := range targets {
			if strings.Contains(out, want) {
				seen[want] = true
			}
		}
	}
	for step := 0; step < 200; step++ {
		_, stops := c.context.layout(120)
		if c.context.cur >= 0 && c.context.cur < len(stops) {
			if g := stops[c.context.cur].group; g != nil && g.GetName() == "beta" &&
				!c.context.expanded[contextGroupKey(g)] {
				c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
			}
		}
		collect()
		before := c.context.cur
		c.Update(tea.KeyPressMsg{Code: tea.KeyDown})
		if c.context.cur == before {
			collect()
			break
		}
	}
	for _, want := range targets {
		ck.True(seen[want], "the cursor never scrolled %q into view", want)
	}
}

// The daemon joins the overhead and growth sentences into one warning. At an
// ordinary width the pane wraps it instead of clipping the second half away.
func TestContextPaneWrapsTheWarning(t *testing.T) {
	ck := assert.NewCollecting(t)
	warning := "overhead is 27% of the context window (270k tokens); linear grew from 40k to 145k tokens (+120 tools)"
	f := &fakeContext{resp: &rafikiv1.GetContextBreakdownResponse{
		PromptTokens: 1_000_000,
		Warning:      warning,
	}}
	c := contextCockpit(t, f)
	c.Update(tea.WindowSizeMsg{Width: 60, Height: 30})
	delivered(t, c, openTheContextPane(t, c))

	out := paneScreen(c)
	norm := strings.Join(strings.Fields(out), " ")
	ck.StrContains(norm, "overhead is 27% of the context window", "the first half of the warning is drawn")
	ck.StrContains(norm, "linear grew from 40k to 145k tokens (+120 tools)", "the wrapped second half is drawn")
}

// The fetch deadline is ten seconds and the RPC uses it.
func TestContextPaneFetchTimeoutIsPinned(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.Eq(10*time.Second, contextPaneTimeout, "contextPaneTimeout")
	old := contextPaneTimeout
	contextPaneTimeout = 25 * time.Millisecond
	t.Cleanup(func() { contextPaneTimeout = old })

	f := &fakeContext{block: true, resp: sampleContextBreakdown()}
	c := contextCockpit(t, f)
	start := time.Now()
	delivered(t, c, openTheContextPane(t, c))
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("fetch took %v; the context timeout did not fire", d)
	}
	ck.EqDeep([]string{"c_1"}, f.asked(), "the fetch was attempted")
	ck.StrContains(paneScreen(c), "deadline", "the timeout failure is shown")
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
			name: "failed precondition keeps a colon in the server message",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("cannot read this agent: not ready yet")),
			want: "cannot read this agent: not ready yet",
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

// ── t: choose Claude's own tools from the context view ──────────────────────

// `t` on a tools group that is one of Claude's own servers asks the listing,
// then opens the checklist with the cursor on that server and it expanded. A
// gateway or rafiki group is not in the listing, so nothing opens for it.
func TestContextPaneTOpensTheClaudeChecklistAtItsServer(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{
		resp: &rafikiv1.GetContextBreakdownResponse{
			PromptTokens: 100_000,
			Groups: []*rafikiv1.ContextGroup{
				{Section: "overhead", Kind: "tools", Name: "claude_ai_Linear", Count: 2, Tokens: 20_000, Bytes: 80_000},
				{Section: "overhead", Kind: "tools", Name: "rafiki", Count: 3, Tokens: 30_000, Bytes: 120_000},
			},
		},
		claudeListing: claudeToolsListing(time.Now()),
	}
	c := contextCockpit(t, f)
	sum := summaryFor("c_1", "one", 0)
	sum.Kind = protocol.KindClaude
	sum.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_ai_Linear"}}
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	delivered(t, c, openTheContextPane(t, c))

	_, cmd := c.handleKey(keyMsg("t"))
	ck.Require().NotNil(cmd, "t asks what Claude Code has")
	delivered(t, c, cmd)
	ck.EqDeep([]string{"c_1"}, f.claudeListAsked(), "the listing names the child")
	ck.Require().NotNil(c.claudeTools, "the checklist opened at Claude's own server")
	ck.True(c.claudeTools.expanded["claude_ai_Linear"], "the server is opened")
	ck.EqDeep([]string{"linear"}, c.claudeTools.sel.serverEntries(), "the stored full name canonicalizes to its short name")

	// Back to the context pane, move to the rafiki gateway group: it is not
	// one of Claude's own servers, so t opens nothing.
	c.handleKey(keyMsg("esc"))
	ck.Nil(c.claudeTools, "esc returns to the context view")
	ck.NotNil(c.context, "the context view is still open")
	c.handleKey(keyMsg("down"))
	ck.Eq("rafiki", c.context.currentGroup(max(1, c.width)).GetName(), "cursor on the gateway group")
	_, cmd = c.handleKey(keyMsg("t"))
	ck.Nil(cmd, "a cached listing answers without another call")
	ck.Nil(c.claudeTools, "a gateway group opens nothing")
}

// A gateway group alone: t asks the listing once (it cannot know before that),
// the name is not in it, and no checklist opens.
func TestContextPaneTRafikiGroupShowsNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{
		resp: &rafikiv1.GetContextBreakdownResponse{
			PromptTokens: 100_000,
			Groups: []*rafikiv1.ContextGroup{
				{Section: "overhead", Kind: "tools", Name: "rafiki", Count: 3, Tokens: 30_000, Bytes: 120_000},
			},
		},
		claudeListing: claudeToolsListing(time.Now()),
	}
	c := contextCockpit(t, f)
	sum := summaryFor("c_1", "one", 0)
	sum.Kind = protocol.KindClaude
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	delivered(t, c, openTheContextPane(t, c))

	_, cmd := c.handleKey(keyMsg("t"))
	ck.Require().NotNil(cmd, "the first t asks what Claude Code has")
	delivered(t, c, cmd)
	ck.EqDeep([]string{"c_1"}, f.claudeListAsked(), "the listing names the child")
	ck.Nil(c.claudeTools, "a gateway group opens nothing")

	// A second t answers from the cached listing without another call.
	_, cmd = c.handleKey(keyMsg("t"))
	ck.Nil(cmd, "the cached listing needs no call")
	ck.Nil(c.claudeTools, "a gateway group still opens nothing")
}

// The listing call is bounded by the brief's 60 second timeout.
func TestClaudeToolsListTimeoutIsSixtySeconds(t *testing.T) {
	assert.NewCollecting(t).Eq(60*time.Second, claudeToolsListTimeout, "claudeToolsListTimeout")
}

// While the listing runs the pane says so, a second t sends nothing, and a
// failed listing is shown in the pane with the checklist's own sentence.
func TestContextPaneTShowsAskingAndTheListingError(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{
		resp: &rafikiv1.GetContextBreakdownResponse{
			PromptTokens: 100_000,
			Groups: []*rafikiv1.ContextGroup{
				{Section: "overhead", Kind: "tools", Name: "claude_ai_Linear", Count: 2, Tokens: 20_000, Bytes: 80_000},
			},
		},
		claudeErr: connect.NewError(connect.CodeUnimplemented, errors.New("unknown method")),
	}
	c := contextCockpit(t, f)
	sum := summaryFor("c_1", "one", 0)
	sum.Kind = protocol.KindClaude
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	delivered(t, c, openTheContextPane(t, c))

	_, cmd := c.handleKey(keyMsg("t"))
	ck.Require().NotNil(cmd, "t asks what Claude Code has")
	screen := paneScreen(c)
	ck.StrContains(screen, "Asking ", "the asking line is shown while the listing runs")
	ck.StrContains(screen, "what Claude Code has…", "the asking line is shown while the listing runs")

	_, second := c.handleKey(keyMsg("t"))
	ck.Nil(second, "a second t while the listing runs sends nothing")

	delivered(t, c, cmd)
	ck.EqDeep([]string{"c_1"}, f.claudeListAsked(), "still one listing call")
	ck.StrContains(paneScreen(c), "This daemon cannot list Claude's tools; upgrade it.",
		"the failed listing is shown in the pane")
	ck.Nil(c.claudeTools, "no checklist opened on an error")
}

// A non-claude child gets no t offer and no listing call.
func TestContextPaneTIsNotOfferedForAnotherKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{
		resp: &rafikiv1.GetContextBreakdownResponse{
			PromptTokens: 1_000,
			Groups: []*rafikiv1.ContextGroup{
				{Section: "overhead", Kind: "tools", Name: "claude_ai_Linear", Count: 2, Tokens: 20_000},
			},
		},
		claudeListing: claudeToolsListing(time.Now()),
	}
	c := contextCockpit(t, f)
	sum := summaryFor("c_1", "one", 0)
	sum.Kind = protocol.KindFundi
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	delivered(t, c, openTheContextPane(t, c))

	ck.NotStrContains(paneScreen(c), "t choose tools", "a fundi child's footer does not offer t")
	_, cmd := c.handleKey(keyMsg("t"))
	ck.Nil(cmd, "t does nothing for a fundi child")
	ck.Len(f.claudeListAsked(), 0, "no listing is asked for a fundi child")
	ck.Nil(c.claudeTools, "no checklist opens")
}

// A listing answer landing after the cursor moved on caches the listing but
// does not open a modal unprompted.
func TestContextPaneTDoesNotOpenAfterTheCursorMoved(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeContext{
		resp: &rafikiv1.GetContextBreakdownResponse{
			PromptTokens: 100_000,
			Groups: []*rafikiv1.ContextGroup{
				{Section: "overhead", Kind: "tools", Name: "claude_ai_Linear", Count: 2, Tokens: 20_000},
				{Section: "overhead", Kind: "tools", Name: "rafiki", Count: 3, Tokens: 30_000},
			},
		},
		claudeListing: claudeToolsListing(time.Now()),
	}
	c := contextCockpit(t, f)
	sum := summaryFor("c_1", "one", 0)
	sum.Kind = protocol.KindClaude
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	delivered(t, c, openTheContextPane(t, c))

	_, cmd := c.handleKey(keyMsg("t"))
	ck.Require().NotNil(cmd, "t asks")
	c.handleKey(keyMsg("down")) // cursor moves to the rafiki group
	delivered(t, c, cmd)
	ck.Nil(c.claudeTools, "the answer does not open over the group the cursor moved to")

	c.handleKey(keyMsg("up"))
	_, cmd = c.handleKey(keyMsg("t"))
	ck.Nil(cmd, "the cached listing answers without another call")
	ck.NotNil(c.claudeTools, "t now opens at the group under the cursor")
	ck.EqDeep([]string{"c_1"}, f.claudeListAsked(), "one listing call in total")
}
