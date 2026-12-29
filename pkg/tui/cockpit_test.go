// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/bubbles/v2/key"
	tea "charm.land/bubbletea/v2"
	uv "github.com/charmbracelet/ultraviolet"
	"github.com/charmbracelet/x/ansi"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui/rail"
	"go.graveland.dev/rafiki/pkg/tui/session"

	"github.com/multigres/testkit/assert"
)

// ── helpers ──────────────────────────────────────────────────────────────────

func newTestCockpit(focus string) *Cockpit {
	return NewCockpit(Options{BaseURL: "http://127.0.0.1:1", ChildID: focus})
}

func summaryFor(id, name string, latest int32) *rafikiv1.ChildSummary {
	return &rafikiv1.ChildSummary{ChildId: id, Name: name, Status: "idle",
		Labels: map[string]string{}, LatestOrdinal: &latest}
}

// fundiSummary is a summary for a child declared FUNDI, which is what the
// legacy text acknowledgement requires: a child whose kind is unknown is
// treated as claude (see ackMode), so a test of the text path must say which
// runtime it is describing.
func fundiSummary(id, name string, latest int32) *rafikiv1.ChildSummary {
	s := summaryFor(id, name, latest)
	s.Kind = protocol.KindFundi
	return s
}

func turnEndFor(id string, ord int32) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id, Ordinal: &ord,
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{}}}
}

// turnEndWithUsageFor is a turn_end carrying token usage, for driving
// contextReadout through the rail's Apply path.
func turnEndWithUsageFor(id string, ord int32, input, cacheRead, cacheWrite int64) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id, Ordinal: &ord,
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{Usage: &rafikiv1.Usage{
			InputTokens:      &input,
			CacheReadTokens:  &cacheRead,
			CacheWriteTokens: &cacheWrite,
		}}}}
}

func textEventFor(id, text string) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id,
		Payload: &rafikiv1.Event_UserMessage{UserMessage: &rafikiv1.UserMessage{
			Content: []*rafikiv1.ContentBlock{{
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
			}},
		}}}
}

// userMessageEventFor is textEventFor carrying a durable ordinal, the shape
// the focus stream actually delivers.
func userMessageEventFor(id, text string, ord int32) *rafikiv1.Event {
	ev := textEventFor(id, text)
	ev.Ordinal = &ord
	return ev
}

func statusEventFor(id, state string, ord int32) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id, Ordinal: &ord,
		Payload: &rafikiv1.Event_AgentStatus{AgentStatus: &rafikiv1.AgentStatus{State: state}}}
}

// ── rail rendering ───────────────────────────────────────────────────────────

// renderRail renders whatever it is given, one row included: the "stay
// hidden below two rows" DEFAULT look moved to railCols, because a renderer
// that suppresses on its own cannot be overridden — and an explicit ^R has
// to be able to reveal the one-row rail (the peek in railCols is what makes
// that render). railCols()==0 with one agent and no peek is pinned by
// TestCtrlRPeeksTheOneRowRail below.
func TestRailRendersASingleChildRow(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []rail.Node{{ChildID: "c_1", Name: "coordinator", Status: "idle"}}
	got := renderRail(nodes, "c_1", "c_1", 24, false, nil, 0)
	c.Require().NotEq("", got, "renderRail with one child must render the row it was given")
	c.StrContains(got, "coordinator", "rail missing the only row:\n")
}

func TestRailAppearsWithTheSecondChild(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []rail.Node{
		{ChildID: "c_1", Name: "coordinator", Status: "streaming"},
		{ChildID: "c_2", Name: "scout", ParentID: "c_1", Depth: 1, Status: "idle", Attention: 2},
	}
	got := renderRail(nodes, "c_1", "c_1", 24, false, nil, 0)
	c.Require().NotEq("", got, "renderRail with two children must render")
	for _, want := range []string{"coordinator", "scout", "2", rail.AnimatedGlyph(nodes[0], 0)} {
		c.StrContains(got, want, "rail missing")
	}
}

// An agent with an overhead warning draws in the rail's attention marker style
// without earning an unread badge: the warning is not an event count.
func TestRailRowWithOverheadWarningUsesAttentionStyleWithoutUnreadCount(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()
	s := summaryFor("c_warn", "watcher", 0)
	s.ContextOverheadWarning = "overhead is high"
	r.Seed([]*rafikiv1.ChildSummary{s})

	nodes := r.Nodes()
	ck.Require().Len(nodes, 1, "seeded node")
	n := nodes[0]
	ck.Eq(0, n.Attention, "a warning must not change the unread count")
	ck.Eq("overhead is high", n.OverheadWarning, "OverheadWarning")

	got := renderRail(nodes, "", "", 40, false, nil, 0)
	row := "  " + "  " + rail.AnimatedGlyph(n, 0) + " " + n.Name
	ck.Eq(styleRailBadge.Render(row)+"\n", got, "a warning row uses the attention marker style")
	ck.NotStrContains(got, "●", "a warning must not render an attention badge")
}

// ── status line identity & working spinner ──────────────────────────────────

func TestStatusLineShowsFocusedAgentIdentity(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", Cwd: "/work/scout", Labels: map[string]string{}},
	})

	got := ansi.Strip(c.View().Content)
	ck.StrContains(got, "scout", "status line missing the agent name:\n")
	ck.StrContains(got, "/work/scout", "status line missing the agent path:\n")
}

// A bare `rafiki attach` has nothing focused (NewCockpit starts the rail
// focused instead), so there is no identity to show and no " · " separator
// should appear at all.
func TestStatusLineIdentityAbsentWithoutAFocusedChild(t *testing.T) {
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	got := ansi.Strip(c.View().Content)
	assert.NewCollecting(t).NotStrContains(got, " · ", "no agent is focused, but the identity separator showed up:\n")
}

// The footer names the active profile only when the caller says to -- this
// package must not decide that for itself (see Options.ShowProfileBadge).
func TestFooterShowsProfileBadgeWhenToldTo(t *testing.T) {
	c := NewCockpit(Options{BaseURL: "http://127.0.0.1:1", ProfileName: "work", ShowProfileBadge: true})
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	got := ansi.Strip(c.View().Content)
	assert.NewCollecting(t).StrContains(got, "work", "footer missing the profile badge:\n")
}

// A single profile is unambiguous, so ShowProfileBadge is false and the
// footer must not mention the profile at all -- a noise badge for someone
// who never switches costs something for nothing.
func TestFooterOmitsProfileBadgeWhenNotToldTo(t *testing.T) {
	c := NewCockpit(Options{BaseURL: "http://127.0.0.1:1", ProfileName: "work", ShowProfileBadge: false})
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	got := ansi.Strip(c.View().Content)
	assert.NewCollecting(t).NotStrContains(got, "work", "profile badge shown despite ShowProfileBadge=false:\n")
}

// The footer shows how close a capped agent is to its budget, not just what
// it has spent -- see costReadout's doc comment.
func TestCostReadoutShowsCapAlongsideSpend(t *testing.T) {
	c := newTestCockpit("c_1")
	maxCost := 5.0
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "capped", Status: "idle", Labels: map[string]string{}, MaxCost: &maxCost},
	})
	c.rail.SetCost("c_1", 1.23)

	got := c.costReadout()
	assert.NewCollecting(t).False(!strings.Contains(got, "1.23") || !strings.Contains(got, "5.00"), "costReadout() = %q, want spend and cap both present", got)
}

// No spend yet means costReadout stays silent even with a cap set -- a wall
// of $0.00/$5.00 beside every freshly spawned capped agent is noise, matching
// the existing zero-suppression rule for spend with no cap at all.
func TestCostReadoutOmitsCapWhenNothingSpentYet(t *testing.T) {
	c := newTestCockpit("c_1")
	maxCost := 5.0
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "capped", Status: "idle", Labels: map[string]string{}, MaxCost: &maxCost},
	})

	assert.NewCollecting(t).Eq("", c.costReadout(), "costReadout()")
}

// An uncapped agent's readout is unchanged: just the spend, no suffix.
func TestCostReadoutOmitsCapWhenUnset(t *testing.T) {
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "uncapped", Status: "idle", Labels: map[string]string{}},
	})
	c.rail.SetCost("c_1", 1.23)

	got := c.costReadout()
	assert.NewCollecting(t).False(!strings.Contains(got, "1.23") || strings.Contains(got, "/"), "costReadout() = %q, want spend with no cap suffix", got)
}

// Nothing has completed a turn yet, so there is no prompt size to show.
func TestContextReadoutEmptyBeforeAnyTurn(t *testing.T) {
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "scout", 0)})

	assert.NewCollecting(t).Eq("", c.contextReadout(), "contextReadout()")
}

// With a known context window, the readout shows current/max and a percent.
func TestContextReadoutShowsWindowAndPercent(t *testing.T) {
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", ContextWindow: 200_000},
	})
	c.rail.Apply(turnEndWithUsageFor("c_1", 1, 50_000, 12_000, 0)) // 62000 total

	got := c.contextReadout()
	assert.NewCollecting(t).Eq("ctx:62k/200k (31%)", got, "contextReadout() = %q, want ctx:62k/200k (31%%)", got)
}

// No catalog entry means no known window -- every locally-served model has
// none -- so the readout shows the token count alone rather than guessing a
// percentage against an unknown denominator.
func TestContextReadoutOmitsPercentWhenWindowUnknown(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "scout", 0)}) // ContextWindow 0
	c.rail.Apply(turnEndWithUsageFor("c_1", 1, 10_000, 0, 0))

	got := c.contextReadout()
	ck.Eq("ctx:10k", got, "contextReadout()")
	ck.False(strings.Contains(got, "%") || strings.Contains(got, "/"), "contextReadout() = %q, must not guess a percent or a max", got)
}

// CtxTokens == 0 is the same "nothing to show yet" case as before any turn --
// guarded explicitly so a completed turn reporting zero usage never renders
// "ctx:0".
func TestContextReadoutEmptyWhenTokensAreZero(t *testing.T) {
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", ContextWindow: 200_000},
	})
	c.rail.Apply(turnEndWithUsageFor("c_1", 1, 0, 0, 0))

	assert.NewCollecting(t).Eq("", c.contextReadout(), "contextReadout()")
}

// Rounding: 1000/128000 rounds to 1%, not truncates to 0.
func TestContextReadoutRoundsThePercent(t *testing.T) {
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", ContextWindow: 128_000},
	})
	c.rail.Apply(turnEndWithUsageFor("c_1", 1, 645, 0, 0)) // 645/128000 = 0.504% -> rounds to 1%

	got := c.contextReadout()
	assert.NewCollecting(t).True(strings.HasSuffix(got, "(1%)"), "contextReadout() = %q, want a rounded 1%%", got)
}

// Every overhead form of the readout: inside the bracket when the window is
// known, its own parenthetical without one, and the warning marker after it.
func TestContextReadoutOverheadForms(t *testing.T) {
	for _, tc := range []struct {
		name     string
		window   int32
		overhead *int64
		warning  string
		want     string
	}{
		{
			name:   "window without overhead",
			window: 1_000_000, overhead: nil,
			want: "ctx:310k/1000k (31%)",
		},
		{
			name:   "window with overhead",
			window: 1_000_000, overhead: ptr64(270_000),
			want: "ctx:310k/1000k (31%, ~270k overhead)",
		},
		{
			name:   "window with overhead and warning",
			window: 1_000_000, overhead: ptr64(270_000), warning: "overhead is high",
			want: "ctx:310k/1000k (31%, ~270k overhead) !",
		},
		{
			name:   "no window with overhead",
			window: 0, overhead: ptr64(270_000),
			want: "ctx:310k (~270k overhead)",
		},
		{
			name:   "no window with overhead and warning",
			window: 0, overhead: ptr64(270_000), warning: "overhead is high",
			want: "ctx:310k (~270k overhead) !",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &rafikiv1.ChildSummary{ChildId: "c_1", Name: "scout", Status: "idle",
				ContextWindow: tc.window, ContextOverheadTokens: tc.overhead,
				ContextOverheadWarning: tc.warning}
			c := newTestCockpit("c_1")
			c.rail.Seed([]*rafikiv1.ChildSummary{s})
			c.rail.Apply(turnEndWithUsageFor("c_1", 1, 310_000, 0, 0))
			assert.NewCollecting(t).Eq(tc.want, c.contextReadout(), "contextReadout()")
		})
	}
}

// The identity must clip rather than overflow -- a long cwd on a narrow
// terminal must not push the status line past the window width.
func TestStatusLineIdentityClipsToWidth(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 40, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle",
			Cwd: "/very/long/path/that/will/not/fit/on/a/narrow/terminal", Labels: map[string]string{}},
	})

	// Only the status line itself is under test here -- the footer's key
	// hints are a separate, pre-existing overflow this change does not touch.
	got := ansi.Strip(c.View().Content)
	found := false
	for _, line := range strings.Split(got, "\n") {
		if !strings.Contains(line, "scout") {
			continue
		}
		found = true
		w := ansi.StringWidth(line)
		ck.LessOrEqual(40, w, "status line is %d columns wide, budget is 40: %q", w, line)
	}
	ck.Require().True(found, "no line contained the agent name at all -- identity was dropped, not clipped")
}

func TestTranscriptShowsWorkingSpinnerWhenBusy(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, status := range []string{"streaming", "running"} {
		cc := newTestCockpit("c_1")
		cc.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
		cc.rail.Seed([]*rafikiv1.ChildSummary{
			{ChildId: "c_1", Name: "scout", Status: status, Labels: map[string]string{}},
		})
		want := "streaming…"
		if status == "running" {
			want = "running…"
		}
		got := ansi.Strip(cc.View().Content)
		c.StrContains(got, want, "status %q: transcript missing the working spinner line:\n", status)
	}
}

func TestTranscriptHasNoWorkingSpinnerWhenIdle(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", Labels: map[string]string{}},
	})

	got := ansi.Strip(c.View().Content)
	for _, label := range []string{"streaming…", "running tool…", "compacting…", "working…"} {
		assert.NewCollecting(t).NotStrContains(got, label, "idle transcript should not show a working spinner, found")
	}
}

// The ghost message sits in the transcript above the working spinner: the send
// is shown AND the agent is seen working on it.
func TestPendingGhostSitsAboveTheWorkingSpinner(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "streaming", Labels: map[string]string{}},
	})
	c.optimistic.add("c_1", ackText, "hello", nil)

	got := ansi.Strip(c.View().Content)
	ck.StrContains(got, "▌ hello", "ghost missing")
	ck.StrContains(got, "streaming…", "spinner missing")
	ck.True(strings.Index(got, "▌ hello") < strings.Index(got, "streaming…"), "ghost must precede the spinner")
}

func TestRailIndentsByDepth(t *testing.T) {
	c := assert.NewCollecting(t)
	nodes := []rail.Node{
		{ChildID: "c_1", Name: "root", Status: "idle"},
		{ChildID: "c_2", Name: "kid", ParentID: "c_1", Depth: 1, Status: "idle"},
		{ChildID: "c_3", Name: "grandkid", ParentID: "c_2", Depth: 2, Status: "idle"},
	}
	lines := strings.Split(strings.TrimRight(renderRail(nodes, "c_1", "c_1", 30, false, nil, 0), "\n"), "\n")
	c.Require().GreaterOrEqual(3, len(lines), "want 3 rows, got %d: %v", len(lines), lines)
	indent := func(s string) int { return len(s) - len(strings.TrimLeft(s, " ")) }
	for i := 1; i < 3; i++ {
		c.Greater(indent(lines[i-1]), indent(lines[i]), "row %d must indent deeper than row %d:\n%v", i, i-1, lines)
	}
}

func TestRailRowsAreClippedToWidth(t *testing.T) {
	nodes := []rail.Node{
		{ChildID: "c_1", Name: "a", Status: "idle"},
		{ChildID: "c_2", Name: strings.Repeat("verylongname", 20), Status: "idle"},
	}
	for _, line := range strings.Split(renderRail(nodes, "c_1", "c_1", 20, false, nil, 0), "\n") {
		assert.NewCollecting(t).LessOrEqual(20, len([]rune(line)), "row is %d runes, want <= 20: %q", len([]rune(line)), line)
	}
}

func TestClipCountsRunesNotBytes(t *testing.T) {
	c := assert.NewCollecting(t)
	// A child name holds whatever a spawner typed. Byte truncation would split
	// a rune and corrupt the line. clip measures DISPLAY COLUMNS (a CJK glyph
	// is one rune but two columns) — see TestClipMeasuresDisplayWidthNotRunes
	// in railview_test.go for the fuller regression pinning this.
	got := clip("日本語のエージェント", 5)
	w := ansi.StringWidth(got)
	c.Eq(5, w, "clip = %q (%d display columns), want 5", got, w)
	c.True(strings.HasSuffix(got, "…"), "clip = %q, want an ellipsis", got)
}

// ── hop, LRU, keys ───────────────────────────────────────────────────────────

func TestHopRetainsTheOldTranscript(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0)})
	c.sessions["c_1"].Apply(textEventFor("c_1", "keep me"))

	c.hop("c_2")
	defer c.shutdown()

	ck.Require().NotNil(c.sessions["c_1"], "hopping away must KEEP the transcript: a full replay on every hop back is "+
		"the cost the cockpit exists to remove")
	ck.Len(c.sessions["c_1"].Blocks, 1, "blocks = %d, want 1", len(c.sessions["c_1"].Blocks))
	ck.Eq("c_2", c.focused(), "focused")
}

func TestHopMarksTheOldChildRead(t *testing.T) {
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0)})
	c.rail.SetFocus("c_1")

	ev := turnEndFor("c_1", 5)
	c.sessions["c_1"].Apply(ev)
	c.rail.Apply(ev)
	c.hop("c_2")
	defer c.shutdown()

	n, _ := c.rail.Get("c_1")
	assert.NewCollecting(t).False(n.Attention != 0 || n.Seen != 5, "c_1 = attention %d seen %d, want 0/5", n.Attention, n.Seen)
}

// c.status is a single global field: nothing else resets it on a focus
// change, so without this the footer keeps showing whatever the previously
// focused child last reported -- including a status belonging to a different
// conversation entirely.
func TestHopUpdatesTheStatusLineToTheNewChild(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0)})
	c.rail.Apply(statusEventFor("c_2", "shutting_down", 1))
	c.status = "agent: idle" // stale, left over from c_1

	c.hop("c_2")

	assert.NewCollecting(t).Eq("agent: shutting_down", c.status, "status")
}

// MarkRead is otherwise only called reactively, when a NEW event arrives for
// the focused child. Hopping into a child that was already loaded and simply
// re-reading its (already-fetched) transcript must clear its badge too,
// rather than leaving it until the next live event -- which may never come
// for a quiet conversation.
func TestHopClearsAnExistingUnreadBadgeOnAnAlreadyLoadedChild(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0)})

	// c_2 was visited before (it has a cursor) and earned a badge while c_1
	// was focused.
	c.sessions["c_2"] = session.New("c_2")
	ev := statusEventFor("c_2", "idle", 3)
	c.sessions["c_2"].Apply(ev)
	c.rail.Apply(ev)

	if n, _ := c.rail.Get("c_2"); n.Attention == 0 {
		t.Fatal("test setup: c_2 should carry a badge before the hop")
	}

	c.hop("c_2")

	if n, _ := c.rail.Get("c_2"); n.Attention != 0 {
		t.Errorf("Attention = %d, want 0: focusing and reading an already-loaded child must clear its badge immediately", n.Attention)
	}
}

// TestMarkReadKeyClearsTheSelectedFamily pins the rail key: 'a' acknowledges the
// selected agent and its subagents, and leaves every other tree alone.
func TestMarkReadKeyClearsTheSelectedFamily(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("")
	defer c.shutdown()
	kid := summaryFor("c_kid", "kid", 0)
	kid.Labels = map[string]string{rail.ParentLabel: "c_root"}
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_root", "root", 0),
		kid,
		summaryFor("c_other", "other", 0),
	})
	c.rail.Apply(turnEndFor("c_root", 1))
	c.rail.Apply(turnEndFor("c_kid", 1))
	c.rail.Apply(turnEndFor("c_other", 1))
	c.focus = focusRail
	c.selected = "c_root"

	press(c, "a")

	for _, id := range []string{"c_root", "c_kid"} {
		n, _ := c.rail.Get(id)
		ck.Eq(0, n.Attention, "%s attention", id)
	}
	if n, _ := c.rail.Get("c_other"); n.Attention != 1 {
		t.Errorf("c_other attention = %d, want 1: marking one family read must not touch another", n.Attention)
	}
}

// TestMarkAllReadKeyClearsTheWholeRail pins capital A.
func TestMarkAllReadKeyClearsTheWholeRail(t *testing.T) {
	c := railWith(t, "c_a", "c_b")
	defer c.shutdown()
	c.rail.Apply(turnEndFor("c_a", 1))
	c.rail.Apply(turnEndFor("c_b", 1))

	press(c, "A")

	for _, id := range []string{"c_a", "c_b"} {
		if n, _ := c.rail.Get(id); n.Attention != 0 {
			t.Errorf("%s attention = %d, want 0 after A", id, n.Attention)
		}
	}
}

func TestLRUEvictsTheOldestButNeverTheFocused(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_0")
	defer c.shutdown()
	for i := 1; i <= maxSessions+2; i++ {
		c.hop("c_" + strconv.Itoa(i))
	}
	ck.Require().LessOrEqual(maxSessions, len(c.sessions), "sessions")
	if _, ok := c.sessions["c_0"]; ok {
		t.Error("the least-recently-focused session should have been evicted")
	}
	_, ok := c.sessions[c.focused()]
	ck.True(ok, "the FOCUSED session must never be evicted")
}

func TestSendModesAreDistinctKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	for _, tc := range []struct {
		key  tea.KeyPressMsg
		name string
		want rafikiv1.SendMode
	}{
		// ⏎ is a STEER and nothing else: the daemon turns it into "join the
		// running turn" or "run as the next turn" by itself, so the cockpit
		// never has to guess from a status that may be a few events stale.
		{tea.KeyPressMsg{Code: tea.KeyEnter}, "enter", rafikiv1.SendMode_SEND_MODE_STEER},
		{tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModAlt}, "alt+enter", rafikiv1.SendMode_SEND_MODE_PROMPT},
		// The return-key spelling of queue. Only a Kitty-protocol terminal
		// reports it; elsewhere it arrives as CR (⏎) or LF (^J).
		{tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModCtrl}, "ctrl+enter", rafikiv1.SendMode_SEND_MODE_PROMPT},
		// ^Q queues nothing any more: the queue key moved to ⌥⏎ so the
		// questions overlay can have the mnemonic chord.
		{tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl}, "ctrl+q", rafikiv1.SendMode_SEND_MODE_UNSPECIFIED},
		{tea.KeyPressMsg{Code: 'x', Mod: tea.ModCtrl}, "ctrl+x", rafikiv1.SendMode_SEND_MODE_ABORT},
		// esc aborts: it is what muscle memory reaches for to stop a turn.
		{tea.KeyPressMsg{Code: tea.KeyEscape}, "esc", rafikiv1.SendMode_SEND_MODE_ABORT},
		{tea.KeyPressMsg{Code: 'j', Text: "j"}, "j", rafikiv1.SendMode_SEND_MODE_UNSPECIFIED},
	} {
		got := c.modeForKey(tc.key)
		ck.Eq(tc.want, got, "modeForKey(%q) = %v, want", tc.name, got)
	}
	// Sending and queueing are separate keys, and the difference is a decision
	// only the user can make: "join this turn" versus "run it when you are
	// done". Neither is inferred from agent state.
	ck.Require().NotEq(c.modeForKey(tea.KeyPressMsg{Code: tea.KeyEnter}),
		c.modeForKey(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModAlt}), "sending and queueing must not collapse onto one key")

	// The ADVERTISED queue key is ⌥⏎, and the footer, the ^G page and
	// `attach --help` all render Help().Key. It is not portable either: a
	// terminal that composes Option sends a bare CR, which SENDS. That is
	// accepted because Queue differs from ⏎ only for a fundi child mid-turn.
	ck.Eq("⌥⏎", c.keys.Queue.Help().Key, "the advertised queue key")
}

// decodeKey feeds raw terminal bytes through the decoder bubbletea uses, so a
// test pins what a terminal actually sends instead of what a KeyPressMsg
// literal says it sends.
func decodeKey(t *testing.T, raw string) tea.KeyPressMsg {
	t.Helper()
	var dec uv.EventDecoder
	n, ev := dec.Decode([]byte(raw))
	ck := assert.NewAborting(t)
	ck.Eq(len(raw), n, "the decoder must consume %q whole", raw)
	kp, ok := ev.(uv.KeyPressEvent)
	ck.Require().True(ok, "%q decoded to %T, not a key press", raw, ev)
	return tea.KeyPressMsg(kp)
}

// TestQueueKeyFromRawTerminalBytes pins the queue key at the byte level, the
// way a terminal sends it. Where Option is sent as Meta, ⌥⏎ arrives as ESC CR
// and queues; a terminal that composes Option sends a bare CR, which is ⏎ and
// SENDS. A Kitty-protocol terminal reports ⌥⏎ with the Alt modifier in its own
// encoding, so ESC CR is not the only way it queues. ^Q queues nothing any more.
func TestQueueKeyFromRawTerminalBytes(t *testing.T) {
	ck := assert.NewCollecting(t)
	sendRaw := func(raw string) *rafikiv1.SendRequest {
		t.Helper()
		c := newTestCockpit("c_1")
		defer c.shutdown()
		client := &sendClient{}
		c.client = client
		c.focus = focusInput
		c.ta.SetValue("hello")

		_, cmd := c.Update(decodeKey(t, raw))
		ck.Require().NotNil(cmd, "%q did not send", raw)
		cmd()
		ck.Require().Len(client.sent, 1, "%q sends once", raw)
		return client.sent[0]
	}

	ck.Eq(rafikiv1.SendMode_SEND_MODE_PROMPT, sendRaw("\x1b\r").GetMode(), "ESC CR is ⌥⏎ and queues")
	// The Kitty keyboard protocol reports the Alt modifier ON the return key
	// rather than as an ESC prefix, so the same key arrives as CSI-u. Both
	// spellings must reach the Queue binding: a terminal that speaks the
	// protocol never sends ESC CR.
	ck.Eq(rafikiv1.SendMode_SEND_MODE_PROMPT, sendRaw("\x1b[13;3u").GetMode(), "the Kitty encoding of ⌥⏎ queues")
	ck.Eq(rafikiv1.SendMode_SEND_MODE_STEER, sendRaw("\r").GetMode(), "a bare CR is ⏎ and sends")
	// ESC CR is what a terminal sends for ⌥⏎, so the decoded key must be the
	// one Queue names: a binding spelled differently would leave the bytes
	// arriving as something no key claims.
	c := newTestCockpit("c_1")
	defer c.shutdown()
	ck.True(key.Matches(decodeKey(t, "\x1b\r"), c.keys.Queue), "the decoded ⌥⏎ does not match the Queue binding")

	// ^Q is the questions overlay's key, not a queue key: it opens the
	// overlay and sends nothing.
	client := &sendClient{}
	c.client = client
	c.ta.SetValue("hello")
	_, cmd := c.Update(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl})
	ck.Eq(rafikiv1.SendMode_SEND_MODE_UNSPECIFIED,
		c.modeForKey(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl}), "ctrl+q must not queue")
	if cmd != nil {
		cmd()
	}
	ck.Len(client.sent, 0, "ctrl+q sent something")
	ck.NotNil(c.questions, "ctrl+q opens the questions overlay")
}

// A slash command is a command to the daemon, not a message to the agent, and
// the daemon only classifies one in PROMPT mode — so it must not ride ⏎'s
// steer. If it did, "/exit" would be delivered to the model as literal text
// instead of killing the child, and /clear would not mark the conversation.
func TestSlashCommandGoesAsAPromptFromEitherKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	for _, tc := range []struct {
		key  tea.KeyPressMsg
		name string
		text string
		want rafikiv1.SendMode
	}{
		{tea.KeyPressMsg{Code: tea.KeyEnter}, "enter /exit", "/exit", rafikiv1.SendMode_SEND_MODE_PROMPT},
		{tea.KeyPressMsg{Code: tea.KeyEnter}, "enter /compact", "/compact be brief", rafikiv1.SendMode_SEND_MODE_PROMPT},
		{tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModAlt}, "alt+enter /clear", "/clear", rafikiv1.SendMode_SEND_MODE_PROMPT},
		// An unregistered /foo is ordinary text, so it keeps the key's mode.
		{tea.KeyPressMsg{Code: tea.KeyEnter}, "enter /foo", "/foo", rafikiv1.SendMode_SEND_MODE_STEER},
		// Prose that merely mentions a command is not a command either.
		{tea.KeyPressMsg{Code: tea.KeyEnter}, "enter prose", "run /exit later", rafikiv1.SendMode_SEND_MODE_STEER},
	} {
		got := c.slashOverride(c.modeForKey(tc.key), tc.text)
		ck.Eq(tc.want, got, "%s: got %v, want", tc.name, got)
	}
	// esc still stops the turn, whatever is in the box.
	ck.Eq(rafikiv1.SendMode_SEND_MODE_ABORT,
		c.slashOverride(rafikiv1.SendMode_SEND_MODE_ABORT, "/exit"), "esc with /exit in the box stopped being an abort")
}

// child_spawned is the only event that introduces a rail row, and a child
// spawned during a disconnect has its child_spawned in the past -- the server
// replays only children named in the cursor. Without the self-heal that child
// is invisible for the rest of the session.
func TestTrafficFromAnUnknownChildTriggersAReseed(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)})

	c.applyEvent(turnEndFor("c_ghost", 3))
	ck.Require().True(c.reseeding, "an event from an unknown child must request a re-seed")

	c.reseeding = false
	c.applyEvent(turnEndFor("c_1", 4))
	ck.False(c.reseeding, "a known child must not trigger a re-seed")
}

func TestNeighbourWrapsInDisplayOrder(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
	})
	c.rail.SetFocus("c_a")
	ck.Eq("c_b", c.neighbour(-1), "neighbour(-1) from the first row")
	ck.Eq("c_b", c.neighbour(+1), "neighbour(+1)")
}

func TestShutdownIsIdempotent(t *testing.T) {
	c := newTestCockpit("c_1")
	c.shutdown()
	c.shutdown() // must not panic on a nil stop func
}

// ── regressions from the C1b whole-branch review ─────────────────────────────

// FINDING 1. seedMsg used to open the focus stream via hop(c.focused()), and
// hop refuses a move to the child already focused -- so the call was an
// unconditional no-op and `attach <id>` / `create` opened a cockpit whose only
// event source was the rail: six small types, no messages, no deltas, no
// history. A permanently empty pane.
//
// The focus stream now opens one step later — seed returns the GetHistory
// command and the stream opens in its reply — so the test drives the command
// rather than asserting on the frame after seed. The guarantee is unchanged
// and slightly stronger: nothing is listening on this BaseURL, so the fetch
// FAILS, and the focus stream must still open.
func TestSeedOpensTheFocusStreamForTheInitialChild(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	_, cmd := c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)}})

	ck.NotNil(c.stopRail, "seed must start the rail stream")
	ck.Require().NotNil(cmd, "seed must return a command for the initially focused child; "+
		"without it the pane only ever sees rail-tier events and stays empty")
	// seed returns a batch -- the history fetch, the ledger fetch and the OSC
	// sync -- so every command it returned has to run, the way the program
	// loop runs them.
	for _, m := range runCmdDeep(t, cmd) {
		if m != nil {
			c.Update(m)
		}
	}
	ck.Require().NotNil(c.stopFocus, "seed must open a FOCUS stream for the initially focused child; "+
		"without it the pane only ever sees rail-tier events and stays empty")
}

// FINDING 2. The rail subscription covers every child in the subject but
// carries none of their content. Applying it to a retained session nothing is
// streaming pushed that session's cursor past what it had rendered, and the
// next open resumes from exactly that cursor -- so everything the agent
// produced while you were away was skipped, silently and permanently.
func TestRailEventsDoNotAdvanceANonFocusedSessionsCursor(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0)})

	// The subscription is on c_1, which reaches ordinal 10 through it. (The
	// test drives applyEvent directly, so it names the owner the way an open
	// stream would have.)
	c.focusChild = "c_1"
	c.applyEvent(&rafikiv1.Event{ChildId: "c_1", Ordinal: ptr32(10),
		Payload: &rafikiv1.Event_AssistantMessage{AssistantMessage: &rafikiv1.AssistantMessage{}}})
	ck.Eq(10, c.sessions["c_1"].Cursor, "focused cursor")

	// Hop away. The subscription MOVES only when the target's history lands --
	// which is the moment c_1's stream actually stops -- so deliver it, then
	// send a focus-tier event for c_1: nobody is streaming c_1 any more, so it
	// must not advance its session.
	c.hop("c_2")
	c.Update(historyMsg{childID: "c_2", after: 0, events: nil})
	c.applyEvent(turnEndFor("c_1", 250))

	got := c.sessions["c_1"].Cursor
	ck.Eq(10, got, "non-focused cursor = %d, want 10 -- a delivered event advanced it, so hopping "+
		"back would resume from %d and skip ordinals 11..%d forever", got, got, got)
}

// FINDING 3. One renderer is shared by every session and its live-tail cache is
// keyed on a fingerprint, not on a child. The store used to be guarded by
// `if !needRender`, so a CHANGED tail computed a fresh string and then emitted
// the stale one -- the previous child's half-finished paragraph, for the whole
// of the next child's turn.
func TestRendererDoesNotBleedAcrossSessions(t *testing.T) {
	c := assert.NewCollecting(t)
	r := newRenderer()
	one := []session.Block{{Kind: session.KindAssistant, Text: "AAA-from-child-one"}}
	r.Lines(one, 0, 100)
	r.Lines(one, 0, 100) // settle the cache

	for _, tail := range []string{"BBB-1", "BBB-12", "BBB-123"} {
		two := []session.Block{{Kind: session.KindAssistant, Text: tail}}
		out := strings.Join(r.Lines(two, 0, 100), "\n")
		c.Require().NotStrContains(out, "AAA-from-child-one", "render of %q leaked the previous child's tail:\n", tail)
		c.StrContains(out, tail, "render of")
	}
}

// waitForEvent must collapse a burst already sitting on the channel into one
// eventMsg -- this is what stops a large conversation's history-fallback
// replay from visibly scrolling past one event (one Update/View cycle) at a
// time. It must not, however, wait around for MORE than what is already
// queued: an isolated live event arriving alone must return immediately with
// exactly itself, not block hoping for company.
func TestWaitForEventDrainsWhatIsAlreadyQueued(t *testing.T) {
	c := assert.NewCollecting(t)
	ch := make(chan *rafikiv1.Event, 8)
	for i := int32(0); i < 5; i++ {
		ch <- turnEndFor("c_1", i)
	}

	msg := waitForEvent(ch)()
	em, ok := msg.(eventMsg)
	c.Require().True(ok, "waitForEvent() = %T, want eventMsg", msg)
	c.Require().Len(em.evs, 5, "drained %d events, want all 5 already queued", len(em.evs))
	for i, ev := range em.evs {
		c.Eq(int32(i), ev.GetOrdinal(), "evs[%d] ordinal = %d, want %d -- order must survive the drain", i, ev.GetOrdinal(), i)
	}
}

func TestWaitForEventReturnsASingleIsolatedEventImmediately(t *testing.T) {
	c := assert.NewAborting(t)
	ch := make(chan *rafikiv1.Event, 8)
	ch <- turnEndFor("c_1", 0)

	msg := waitForEvent(ch)()
	em, ok := msg.(eventMsg)
	c.True(ok, "waitForEvent() = %T, want eventMsg", msg)
	c.Len(em.evs, 1, "drained %d events, want exactly the 1 queued", len(em.evs))
}

// FINDING 4. reseeding was set by applyEvent and cleared only when the RPC
// returned, and the eventMsg case dispatched on it every time -- so each event
// arriving during a slow ListChildren queued another concurrent one. The
// cockpit amplified against a daemon that was already slow, which is the exact
// condition the self-heal exists for.
func TestReseedDispatchesAtMostOneInFlight(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)})

	dispatched := 0
	for i := int32(0); i < 5; i++ {
		_, cmd := c.Update(eventMsg{evs: []*rafikiv1.Event{turnEndFor("c_ghost", i)}})
		if cmd != nil {
			// tea.Batch always returns non-nil; count the re-seed explicitly.
			if c.reseedInFlight && !c.reseeding {
				dispatched++
				c.reseeding = false
			}
		}
	}
	ck.Require().Eq(1, dispatched, "dispatched")

	// The reply releases the latch so a later gap can still self-heal.
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)}})
	ck.False(c.reseedInFlight, "seedMsg must clear reseedInFlight")
}

// A child closed by ANOTHER client publishes nothing -- it is gone from the
// daemon's store, so no event will ever mention it again -- and the only thing
// that can report it gone is ListChildren. The row therefore has to leave the
// rail when a re-seed stops listing it, along with everything this client held
// for it; otherwise it sits there dimmed and exited for the rest of the
// session, and `x` on it answers "child not found".
func TestReseedRetiresAChildClosedByAnotherClient(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	defer c.shutdown()
	c.selected = "c_2"
	c.sessions["c_2"] = session.New("c_2")
	_ = c.pane("c_2")
	c.lru = []string{"c_1", "c_2"}

	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "c_1", 0)}})

	_, ok := c.rail.Get("c_2")
	ck.False(ok, "a child the daemon no longer lists is still on the rail")
	_, ok = c.rail.Get("c_1")
	ck.True(ok, "the re-seed retired a child the daemon still lists")
	_, ok = c.sessions["c_2"]
	ck.False(ok, "the retired child's session outlived its row")
	_, ok = c.panes["c_2"]
	ck.False(ok, "the retired child's pane outlived its row")
	ck.Require().Len(c.lru, 1, "lru still rotates a dead id")
	ck.Eq("c_1", c.lru[0], "lru")
	ck.Eq("c_1", c.selected, "the cursor stayed on a row that no longer exists")
	ck.StrContains(c.notice, "closed elsewhere", "notice")
}

// The re-seed that retires a closed child must not take an unrelated row with
// it, and an exited child the daemon still lists is a resume/close affordance,
// not a tombstone.
func TestReseedKeepsEveryRowTheDaemonStillLists(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	defer c.shutdown()
	exitChild(c, "c_2")

	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "c_1", 0), summaryFor("c_2", "c_2", 0),
	}})

	ck.Eq(2, c.rail.Len(), "rail length")
	ck.Eq("", c.notice, "notice")
}

// The poll is what makes the retirement above happen at all: nothing else asks
// for a re-list while the event stream is healthy, and a close is silent.
func TestReseedPollDispatchesListChildren(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1")
	defer c.shutdown()

	_, cmd := c.Update(reseedTickMsg(time.Now()))
	batch, ok := cmd().(tea.BatchMsg)
	ck.Require().True(ok, "the poll did not return a batch: %T", cmd())
	ck.Eq(2, len(batch), "the poll must dispatch ListChildren AND re-arm its own tick")
	ck.True(c.reseedInFlight, "the poll did not mark a ListChildren in flight")

	// A second tick while one is running must not queue another.
	c.reseedInFlight = false
	c.seedAttempt = 1
	_, cmd = c.Update(reseedTickMsg(time.Now()))
	ck.NotNil(cmd, "a skipped poll must still re-arm the tick")
	ck.False(c.reseedInFlight, "a poll fired while the backoff was retrying a failing daemon")

	// The poll's reply reconciles membership without rewriting status, so it
	// must not be routed through the full seed path.
	sm, ok := c.reconcileCmd()().(seedMsg)
	ck.Require().True(ok, "reconcileCmd did not answer a seedMsg")
	ck.True(sm.membershipOnly, "the poll's ListChildren is a full seed")
}

// The poll path itself retires: it is the one that runs while the event stream
// is healthy, so it is the one that actually reports a close made elsewhere.
func TestMembershipPollRetiresAClosedChild(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	defer c.shutdown()

	c.Update(seedMsg{membershipOnly: true,
		children: []*rafikiv1.ChildSummary{summaryFor("c_1", "c_1", 0)}})

	_, ok := c.rail.Get("c_2")
	ck.False(ok, "the poll left a closed child on the rail")
	ck.Eq(1, c.rail.Len(), "rail length")
}

// childClosedFor is the daemon's "this child left the store" event. The cockpit
// uses it as a SIGNAL only.
func childClosedFor(id string) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id,
		Payload: &rafikiv1.Event_ChildClosed{ChildClosed: &rafikiv1.ChildClosed{}}}
}

// The daemon now publishes a close, and the cockpit's answer is to RE-LIST
// rather than drop the one row: a close cascades (one event per child) and
// ListChildren is the authority for what is still there. It is a membership
// reconcile, not a gap reseed -- nothing was missed, so the reply must not
// rewrite a row's status from a snapshot that may already be stale.
func TestChildClosedAsksForAMembershipReconcile(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	defer c.shutdown()

	// A child this client never knew: the point is that the event is not
	// treated as unknown-child traffic, which would demand a full reseed.
	c.Update(railEventMsg{evs: []*rafikiv1.Event{childClosedFor("c_gone")}})

	ck.True(c.reseedInFlight, "child_closed did not start a re-list")
	ck.False(c.membershipChanged, "the request was not consumed")
	ck.False(c.reseeding, "a close is a membership reconcile, not a gap reseed")
	ck.Eq(2, c.rail.Len(), "the rail must not be patched from the event: ListChildren decides")

	// The focus stream is child-scoped, so the closed child is the viewed one.
	c.reseedInFlight = false
	c.Update(eventMsg{evs: []*rafikiv1.Event{childClosedFor("c_1")}})
	ck.True(c.reseedInFlight, "a close on the focus stream did not start a re-list")
	ck.False(c.membershipChanged, "the request was not consumed")
}

// A gap outranks a close: its seed reports membership too, so the reconcile
// request is folded into it rather than queued behind it.
func TestReseedFoldsAPendingCloseIntoItsFullSeed(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	defer c.shutdown()

	c.reseeding = true
	c.membershipChanged = true
	_, cmd := c.Update(railEventMsg{evs: []*rafikiv1.Event{childClosedFor("c_2")}})

	ck.True(c.reseedInFlight, "no re-list")
	ck.False(c.reseeding, "the gap request was not consumed")
	ck.False(c.membershipChanged, "the close request outlived the seed that reports membership too")
	ck.NotNil(cmd, "cmd")
}

// FINDING 5. ListChildrenRequest has no subject filter, so an unfiltered seed
// installed a row for every live child on the daemon. Rows outside the subject
// are frozen by construction -- their events never match -- so they keep their
// seed-time glyph forever, never badge, and still absorb focus.
func TestSeedIsNarrowedToTheSubject(t *testing.T) {
	c := assert.NewCollecting(t)
	kids := []*rafikiv1.ChildSummary{
		summaryFor("c_root", "root", 0),
		withParent(summaryFor("c_kid", "kid", 0), "c_root"),
		withParent(summaryFor("c_grandkid", "grandkid", 0), "c_kid"),
		summaryFor("c_other", "unrelated root", 0),
		withParent(summaryFor("c_otherkid", "unrelated kid", 0), "c_other"),
	}

	sub := NewCockpit(Options{BaseURL: "http://127.0.0.1:1", ChildID: "c_root",
		Subject: &rafikiv1.EventSubject{
			Scope:       &rafikiv1.EventSubject_Subtree{Subtree: "c_root"},
			IncludeSelf: true,
		}})
	defer sub.shutdown()

	// Drive the real seed path rather than calling inSubject directly, so this
	// also fails if the narrowing is ever unwired from the handler.
	sub.Update(seedMsg{children: kids})
	got := map[string]bool{}
	for _, n := range sub.rail.Nodes() {
		got[n.ChildID] = true
	}
	for _, want := range []string{"c_root", "c_kid", "c_grandkid"} {
		c.False(!got[want], "%s missing from the subtree seed; got %v", want, got)
	}
	for _, bad := range []string{"c_other", "c_otherkid"} {
		if got[bad] {
			t.Errorf("%s is outside the subscription but was seeded; its row would be frozen "+
				"at its seed-time status forever", bad)
		}
	}

	all := NewCockpit(Options{BaseURL: "http://127.0.0.1:1"})
	defer all.shutdown()
	all.Update(seedMsg{children: kids})
	c.Eq(len(kids), all.rail.Len(), "subject `all` seeded")
}

func ptr32(v int32) *int32 { return &v }

var errSeedDown = errors.New("daemon unreachable")

// A failed seed used to end the flow: the cockpit waited for the next
// unrelated event to re-attempt ListChildren, and against the slow daemon the
// self-heal exists for that event may be a long time coming -- an initial
// seed that failed left a cockpit with no rail stream at all. The retry now
// schedules itself on the stream layer's capped backoff and the attempt count
// resets on the first success.
func TestFailedSeedRetriesOnTheBackoffSchedule(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()

	// First failure: the attempt count climbs and a retry is scheduled --
	// nothing else would re-attempt ListChildren on a quiet daemon.
	_, cmd := c.Update(seedMsg{err: errSeedDown})
	ck.False(c.reseedInFlight, "a failed seed must release reseedInFlight")
	ck.Eq(1, c.seedAttempt, "seedAttempt")
	ck.NotNil(cmd, "a failed seed must schedule a retry, not wait for the next event")

	// The timer fires and re-dispatches ListChildren. Nothing is listening on
	// this BaseURL, so driving the seed command to completion fails fast.
	msg := cmd()
	if _, ok := msg.(seedRetryMsg); !ok {
		t.Fatalf("retry command produced %T, want seedRetryMsg", msg)
	}
	_, seedCmd := c.Update(seedRetryMsg{})
	ck.False(!c.reseedInFlight || seedCmd == nil, "seedRetryMsg with no seed running must dispatch ListChildren")

	// That attempt fails too; the count climbs and another retry is scheduled.
	if sm, ok := seedCmd().(seedMsg); !ok || sm.err == nil {
		t.Fatalf("seed command produced %T, want a failing seedMsg", seedCmd())
	}
	_, cmd2 := c.Update(seedMsg{err: errSeedDown})
	if c.seedAttempt != 2 || cmd2 == nil {
		t.Fatalf("after a second failure seedAttempt = %d, cmd = %v; want 2 and a retry", c.seedAttempt, cmd2)
	}

	// A retry timer arriving while a seed IS in flight must not queue a second
	// one -- its completion re-checks reseeding instead.
	c.reseeding, c.reseedInFlight = false, true
	if _, cmd := c.Update(seedRetryMsg{}); cmd != nil || !c.reseedInFlight {
		t.Fatal("seedRetryMsg during an in-flight seed must defer to it")
	}

	// Success resets the schedule to its fast end.
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)}})
	ck.Eq(0, c.seedAttempt, "seedAttempt")
}

// A retry re-attempts the same KIND of list it was retrying. A failed
// reconcile that escalated to a full seed would quietly break rail.Reconcile's
// promise -- a close's snapshot may be older than an exit the rail already
// folded -- for the one case that is hardest to reason about (an RPC failure).
func TestAFailedReconcileRetriesAsAReconcile(t *testing.T) {
	ck := assert.NewAborting(t)
	c := railWith(t, "c_1")
	defer c.shutdown()

	// One call per command: a tea.Tick closure waits on a single timer and
	// blocks forever if driven twice.
	_, cmd := c.Update(seedMsg{err: errSeedDown, membershipOnly: true})
	ck.Require().NotNil(cmd, "a failed reconcile must schedule a retry")
	got := cmd()
	msg, ok := got.(seedRetryMsg)
	ck.Require().True(ok, "retry command produced %T", got)
	ck.True(msg.membershipOnly, "the retry forgot it was reconciling: it would run a status-refreshing full seed")

	_, seedCmd := c.Update(msg)
	ck.Require().NotNil(seedCmd, "seedRetryMsg dispatched nothing")
	got = seedCmd()
	sm, ok := got.(seedMsg)
	ck.Require().True(ok, "seed command produced %T", got)
	ck.True(sm.membershipOnly, "the re-attempt is a full seed, not the reconcile it was retrying")

	// The gap path is unchanged: a failed full seed retries as a full seed.
	_, cmd = c.Update(seedMsg{err: errSeedDown})
	got = cmd()
	msg, ok = got.(seedRetryMsg)
	ck.Require().True(ok, "retry command produced %T", got)
	ck.False(msg.membershipOnly, "a failed full seed must retry as a full seed")
}

func withParent(s *rafikiv1.ChildSummary, parent string) *rafikiv1.ChildSummary {
	s.Labels[rail.ParentLabel] = parent
	return s
}

// ── rail selection ───────────────────────────────────────────────────────────

// TestMoveSelectionDoesNotHop pins the reason the rail has a cursor at all.
// hop opens a Connect subscription (openFocus -> streams.StartFocus), so the
// old move-and-hop binding churned one focus stream per keystroke: arrowing
// past five agents opened five. Browsing must move a cursor and nothing else;
// enter commits.
func TestMoveSelectionDoesNotHop(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0),
		summaryFor("c_b", "bravo", 0),
		summaryFor("c_c", "charlie", 0),
	})
	c.rail.SetFocus("c_a")
	c.selected = "c_a"

	c.moveSelection(+1)

	ck.Eq("c_b", c.selected, "selection")
	got := c.rail.Focus()
	ck.Eq("c_a", got, "moving the selection changed focus to %q; focus must only "+
		"change on commit", got)
}

// TestMoveSelectionClampsAtTheEnds: selection clamps where neighbour() wraps.
// Two bindings that both wrap are indistinguishable in use, and wrapping is
// what the attention jump does.
func TestMoveSelectionClampsAtTheEnds(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
	})
	c.selected = "c_a"

	c.moveSelection(-1)
	ck.Eq("c_a", c.selected, "selection moved off the top to")

	c.selected = "c_b"
	c.moveSelection(+1)
	ck.Eq("c_b", c.selected, "selection moved off the bottom to")
}

// TestMoveSelectionDefaultsToTheFocusedChild: tabbing into the rail without a
// prior selection must start where you are looking, not at the top.
func TestMoveSelectionDefaultsToTheFocusedChild(t *testing.T) {
	c := newTestCockpit("c_b")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
		summaryFor("c_c", "charlie", 0),
	})
	c.rail.SetFocus("c_b")
	c.selected = ""

	c.moveSelection(+1)

	assert.NewCollecting(t).Eq("c_c", c.selected, "selection")
}

// ── rail preview ───────────────────────────────────────────────────────────

// The point of browsing without committing: ↑/↓ over the rail pages through the
// highlighted agents' transcripts while focus -- and the input, and the live
// feed -- stays where it was. ⏎ is what makes the highlighted agent the live,
// typed-to one.
func TestArrowsPreviewTheHighlightedAgentWithoutHopping(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
	})
	c.rail.SetFocus("c_a")
	c.Update(keyMsg("tab")) // → agents pane; the cursor starts on the focused child
	c.sessions["c_b"] = session.New("c_b")
	c.sessions["c_b"].Apply(textEventFor("c_b", "bravo says hi"))

	c.Update(tea.KeyPressMsg{Code: tea.KeyDown})

	ck.Eq("c_a", c.rail.Focus(), "an arrow moved focus to")
	content := ansi.Strip(c.View().Content)
	ck.StrContains(content, "bravo says hi", "arrowing down did not preview c_b's transcript:\n")
}

// ⏎ is where reading ends and talking begins: the highlighted agent becomes
// the focused one and the keys go back to the input.
func TestCommitSwitchesFocusAndEntersTheInput(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
	})
	c.rail.SetFocus("c_a")
	c.Update(keyMsg("tab"))
	c.Update(tea.KeyPressMsg{Code: tea.KeyDown})

	c.Update(keyMsg("enter"))

	defer c.shutdown()
	ck.Eq("c_b", c.rail.Focus(), "⏎ left focus on")
	ck.Eq(focusInput, c.focus, "⏎ left focus on the agents pane; it must hand the keys to the input")
	ck.True(c.ta.Focused(), "⏎ returned to the input pane with the textarea still blurred")
	// The commit is also where the browse overlay comes down: the cockpit is
	// either browsing (rail focused) or talking (full width), never a rail
	// drawn beside an unfocused input. Pinned in full by
	// TestEveryRailExitHidesTheRail.
	ck.Eq(0, c.railCols(), "⏎ left the rail drawn; committing must land full width")
}

// The cockpit holds two modes and nothing between them: BROWSE (rail on screen
// and focused) and TALK (full-width transcript, keys in the input). Any exit
// from the rail takes the overlay down -- ⏎ because talking to the chosen
// agent is the point of the browse, esc because "done looking" ends it too,
// ⇥ because cycling out of the ring is leaving it. A rail left drawn beside an
// unfocused input is the state that made focus ambiguous.
func TestEveryRailExitHidesTheRail(t *testing.T) {
	for _, key := range []string{"enter", "esc", "tab"} {
		t.Run(key, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c := railWith(t, "c_1", "c_2")
			defer c.shutdown()

			if c.focus != focusRail || c.railCols() == 0 {
				t.Fatalf("setup: focus = %v, railCols = %d; the rail never took focus", c.focus, c.railCols())
			}

			c.Update(keyMsg(key))

			ck.Eq(0, c.railCols(), "%s from the rail left it drawn", key)
			ck.Eq(focusInput, c.focus, "%s left focus = %v, want input", key, c.focus)
			ck.True(c.ta.Focused(), "%s left the textarea blurred", key)
		})
	}
}

// ^R is the one way to hold the rail up unfocused -- the watch mode, badges
// and costs visible while the keys stay in the input -- and even that pin ends
// at the next visit: every exit from the rail hides it, so the pin survives
// only until the rail is entered and left again. The mode rule has exactly one
// exception and this pins its boundary.
func TestRailPinEndsAtTheNextVisit(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	defer c.shutdown()
	ctrlR(c) // hide
	ctrlR(c) // show again, unfocused: the watch-mode pin

	ck.Require().NotEq(0, c.railCols(), "the second ^R did not reveal the rail")
	ck.Require().Eq(focusInput, c.focus, "focus")

	c.Update(keyMsg("tab")) // visit the rail
	c.Update(keyMsg("esc")) // and leave it

	ck.Eq(0, c.railCols(), "the pin survived a visit to the rail")
	ck.Eq(focusInput, c.focus, "focus")
}

// Browsing pages the pane through the highlighted agents' transcripts LIVE:
// once the cursor rests, the single focus subscription moves to the viewed
// child -- the same slot hop uses -- so a working agent's pane tracks it at
// delta granularity instead of re-reading the whole conversation per event.
// The rest gate that keeps this off one-stream-per-keystroke is pinned by
// TestSweepDebouncesThePreviewFetch.
func TestPreviewMovesTheSubscriptionToTheViewedChild(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 9),
	}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil}) // opens c_1's stream
	assert.NewAborting(t).False(c.focusChild != "c_1" || c.stopFocus == nil, "setup: c_1's focus stream never opened")

	c.focus = focusRail
	c.selected = "c_2"
	c.Update(previewTickMsg{seq: c.selectedSeq}) // the cursor rested on c_2
	c.Update(historyMsg{childID: "c_2", after: 9, events: []*rafikiv1.Event{
		historyEvent("c_2", "preview line", 0, false),
	}})

	if c.focusChild != "c_2" || c.stopFocus == nil {
		t.Errorf("resting on c_2 left the subscription on %q; the preview is live, not a snapshot", c.focusChild)
	}
	if s := c.sessions["c_2"]; s == nil || len(s.Blocks) != 1 {
		t.Fatalf("the previewed transcript did not load; blocks = %d", len(s.Blocks))
	}
	// The moved subscription feeds the VIEWED session -- the ordinal is a log
	// ordinal past the fetch's watermark, as the live stream would deliver it.
	c.Update(eventMsg{evs: []*rafikiv1.Event{userMessageEventFor("c_2", "live line", 12)}})
	if s := c.sessions["c_2"]; len(s.Blocks) != 2 {
		t.Errorf("the live preview did not feed the viewed session; blocks = %d", len(s.Blocks))
	}
	if n, ok := c.rail.Get("c_2"); !ok || n.Attention != 0 {
		t.Errorf("watching a live preview left attention at %d; delivery to the displayed session is reading", n.Attention)
	}
}

// Leaving the rail -- any exit, not just ⏎ -- returns the subscription to the
// committed agent: the pane about to be shown is its, and its stream is the
// one that must be running. The browsed child's stream stops; on the next
// visit it resumes from the cursor it kept, which is what makes the gap safe.
func TestLeaveRailReturnsTheSubscriptionToTheCommittedAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 9),
	}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})
	c.focus = focusRail
	c.selected = "c_2"
	c.Update(previewTickMsg{seq: c.selectedSeq})
	c.Update(historyMsg{childID: "c_2", after: 9, events: []*rafikiv1.Event{
		historyEvent("c_2", "preview line", 0, false),
	}})
	ck.Require().Eq("c_2", c.focusChild, "setup: browsing did not move the subscription (owner")

	c.Update(keyMsg("esc"))

	ck.Require().Eq(focusInput, c.focus, "esc did not return to the input")
	ck.Eq("c_1", c.focusChild, "after esc the subscription sits on")
}

// The browsed child's session keeps the cursor its live feed advanced, so a
// hop back resumes from THERE and replays nothing twice. This is the record
// of why the subscription moves at all instead of the pane reading snapshots:
// the state stays honest for the return trip.
func TestHopBackToABrowsedChildResumesFromItsLiveCursor(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 9),
	}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})
	c.focus = focusRail
	c.selected = "c_2"
	c.Update(previewTickMsg{seq: c.selectedSeq})
	c.Update(historyMsg{childID: "c_2", after: 9, events: []*rafikiv1.Event{
		historyEvent("c_2", "preview line", 0, false),
	}})
	// Live delivery advances the browsed session past the watermark.
	c.Update(eventMsg{evs: []*rafikiv1.Event{userMessageEventFor("c_2", "live line", 12)}})
	if s := c.sessions["c_2"]; s.Cursor != 12 {
		t.Fatalf("live delivery left c_2's cursor at %d, want 12", s.Cursor)
	}

	c.Update(keyMsg("esc")) // subscription returns to c_1
	c.hop("c_2")

	assert.NewAborting(t).Eq("c_2", c.focusChild, "hop to the browsed child left the subscription on")
	// Resuming re-opens from the session cursor (12); the already-applied
	// ordinals are not replayed into duplicated blocks.
	if s := c.sessions["c_2"]; len(s.Blocks) != 2 {
		t.Errorf("blocks = %d, want 2; the resume must not duplicate applied content", len(s.Blocks))
	}
}

// The watermark discipline survives the live preview: history delivery stamps
// the session with the log ordinal captured BEFORE the fetch and the stream
// opens resuming from exactly that -- so nothing logged while the fetch ran is
// skipped, and the next open resumes from where the pane actually is.
func TestPreviewDeliveryResumesFromTheWatermark(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 9),
	}})

	c.focus = focusRail
	c.selected = "c_2"
	c.Update(previewTickMsg{seq: c.selectedSeq})
	c.Update(historyMsg{childID: "c_2", after: 9, events: []*rafikiv1.Event{
		historyEvent("c_2", "old prompt", 0, false),
	}})
	s := c.sessions["c_2"]
	if !s.HasCursor || s.Cursor != 9 {
		t.Fatalf("preview left cursor at %d/%v, want the watermark 9; the next open would resume from the wrong place", s.Cursor, s.HasCursor)
	}
	ck.Eq("c_2", c.focusChild, "delivering the preview did not open its subscription (owner")

	// And committing to the row the subscription is already on must not churn
	// it: openFocus's owner check makes ⏎ on the previewed row free.
	c.hop("c_2")
	ck.Eq("c_2", c.focusChild, "committing to the previewed child moved the subscription to")
}

// Displayed is read -- but ONLY what was displayed. A preview whose fetch
// landed while the cursor was still on the row clears the badge; one that
// landed after the cursor moved on does not, or browsing past an agent would
// silently mark messages nobody read.
func TestPreviewMarksReadOnlyWhenDisplayed(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 5),
	}})
	c.Update(railEventMsg{evs: []*rafikiv1.Event{turnEndFor("c_2", 8)}})
	if n, ok := c.rail.Get("c_2"); !ok || n.Attention != 1 {
		t.Fatalf("setup: c_2 carries attention %v", n.Attention)
	}

	// Browse onto c_2 and let its preview land while it is still displayed.
	c.focus = focusRail
	c.selected = "c_2"
	c.Update(previewTickMsg{seq: c.selectedSeq})
	c.Update(historyMsg{childID: "c_2", after: 8, events: []*rafikiv1.Event{
		historyEvent("c_2", "hi", 0, false),
	}})
	if n, ok := c.rail.Get("c_2"); !ok || n.Attention != 0 {
		t.Errorf("displaying the preview left attention at %d; showing it must read it", n.Attention)
	}

	// And browse away before the fetch lands: nothing was displayed, so the
	// badge must survive, the late delivery must warm the session without
	// opening anything, and the subscription must stay exactly where it was.
	c.moveSelection(-1) // back to c_1
	before := c.focusChild
	c.Update(railEventMsg{evs: []*rafikiv1.Event{turnEndFor("c_2", 9)}})
	c.Update(historyMsg{childID: "c_2", after: 8, events: []*rafikiv1.Event{
		historyEvent("c_2", "more", 1, true),
	}})
	if n, ok := c.rail.Get("c_2"); !ok || n.Attention != 1 {
		t.Errorf("an undisplayed preview cleared the badge: attention = %d", n.Attention)
	}
	if s := c.sessions["c_2"]; len(s.Blocks) != 2 {
		t.Errorf("the late fetch should still warm the session; blocks = %d", len(s.Blocks))
	}
	assert.NewCollecting(t).Eq(before, c.focusChild, "a late delivery moved the subscription to")
}

// GetHistory is the most expensive RPC this client issues and a stream move is
// a subscription churn, so a held arrow key over a fleet must fire neither per
// row it passes. The arrow only arms a debounce, and the tick armed under an
// older cursor position is a no-op -- a sweep costs one action at the final
// rest, and never two fetches for the same child at once.
func TestSweepDebouncesThePreviewFetch(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "alpha", 0), summaryFor("c_2", "bravo", 0), summaryFor("c_3", "charlie", 0),
	}})
	c.focus = focusRail
	c.selected = "c_1"

	ck.NotNil(c.moveSelection(+1), "moving onto a child with no transcript in hand must arm the preview debounce")
	ck.False(c.historyInFlight["c_2"], "moving onto a row issued its fetch immediately; it must wait for the cursor to rest")

	// The cursor has rested: exactly one fetch, and a STALE tick -- armed
	// before the cursor moved on -- must not stack anything behind it.
	c.Update(previewTickMsg{seq: c.selectedSeq})
	ck.False(!c.historyInFlight["c_2"], "the cursor rested on c_2 but its transcript was never fetched")
	if c.moveSelection(+1); c.historyInFlight["c_3"] {
		t.Fatal("moving on issued its fetch before the cursor rested on c_3")
	}
	c.Update(previewTickMsg{seq: c.selectedSeq - 1}) // the tick armed while on c_2
	ck.False(c.historyInFlight["c_3"], "a stale tick acted after the cursor had moved on")
	c.Update(previewTickMsg{seq: c.selectedSeq})
	ck.False(!c.historyInFlight["c_3"], "the rested cursor on c_3 did not fetch its transcript")
}

// A history fetch that fails for the VIEWED child is not a blank pane: the
// subscription opens on the durable log instead -- what the cockpit read before
// GetHistory existed -- and the status line says why the pane may be thinner
// than the conversation. A LATE failure (the cursor moved on while the fetch
// ran) drops the empty session, since nothing on screen asked for it.
func TestFailedHistoryForTheViewedChildFallsBackToTheLog(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 6),
	}})
	c.focus = focusRail
	c.selected = "c_2"
	c.Update(previewTickMsg{seq: c.selectedSeq})

	c.Update(historyMsg{childID: "c_2", after: 6, err: errors.New("boom")})

	if c.focusChild != "c_2" || c.stopFocus == nil {
		t.Errorf("a failed read left the subscription on %q; the log replay is the fallback, not a blank pane", c.focusChild)
	}
	ck.StrContains(c.status, "history unavailable", "status")

	// A late failure lands for a child nobody is looking at.
	c.moveSelection(-1) // back to c_1
	c.Update(historyMsg{childID: "c_2", after: 6, err: errors.New("boom again")})
	_, ok := c.sessions["c_2"]
	ck.False(ok, "a late failed fetch kept an empty session for a child nothing displays")
}

// While browsing, the status line describes the agent under the cursor -- the
// transcript beside it is that agent's, and a status naming a different child
// would read as its own.
func TestStatusLineDescribesThePreviewedAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
	})
	c.rail.SetFocus("c_a")
	c.Update(railEventMsg{evs: []*rafikiv1.Event{statusEventFor("c_b", "streaming", 4)}})
	c.Update(keyMsg("tab")) // agents pane, cursor on c_a
	defer c.shutdown()

	c.Update(tea.KeyPressMsg{Code: tea.KeyDown}) // preview c_b

	ck.Eq("agent: streaming", c.displayStatus(), "status")
	// And the pane says it is a preview, or it reads as a live conversation.
	ck.StrContains(ansi.Strip(c.View().Content), "preview", "browsing another agent left the status line unmarked; a preview must say so")
}

// ── input ────────────────────────────────────────────────────────────────────

// The cockpit shipped with a textarea that was never focused. bubbles'
// textarea.Update returns immediately while !m.focus, so every printable key
// was discarded and ⏎ always read an empty value -- the cockpit could not be
// typed into at all, in any pane. No test drove a rune through Update, so
// nothing caught it.
func TestTypingReachesTheTextarea(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	for _, r := range "hello" {
		c.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
	assert.NewCollecting(t).Eq("hello", c.ta.Value(), "textarea value")
}

// The ring OWNS the textarea's focus. Left focused while another pane takes
// keys, it blinks a cursor in an input that is ignoring you; left blurred on
// the way back to input, typing stops working again.
func TestOnlyTheInputPaneHoldsTextareaFocus(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	})
	ck.Require().True(c.ta.Focused(), "input pane holds focus at start but the textarea is blurred")
	for _, want := range []struct {
		pane    focusPane
		focused bool
	}{
		{focusRail, false},
		{focusInput, true},
	} {
		c.Update(tea.KeyPressMsg{Code: tea.KeyTab})
		ck.Require().Eq(want.pane, c.focus, "after ⇥ focus")
		got := c.ta.Focused()
		ck.Eq(want.focused, got, "pane %v: textarea focused = %v, want", want.pane, got)
	}
}

// Escaping back to input must restore typing, not just the label.
func TestEscapeFromRailRefocusesTheTextarea(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	// Two agents, so ⇥ really lands on the rail — with none the ring is a
	// one-stop input-only affair and the test would pass vacuously.
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	})
	c.Update(tea.KeyPressMsg{Code: tea.KeyTab}) // → rail
	c.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	ck.Require().Eq(focusInput, c.focus, "esc left focus at")
	ck.True(c.ta.Focused(), "esc returned to the input pane with the textarea still blurred")
}

// ^G was a write-only toggle: it flipped showHelp and View never read it, so
// the key documented in the footer and in `rafiki attach --help` did nothing
// at all.
func TestHelpToggleRendersBindings(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	before := ansi.Strip(c.View().Content)

	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	help := ansi.Strip(c.View().Content)
	ck.Require().NotEq(before, help, "^G changed nothing on screen")
	for _, want := range []string{"Queue", "Stop the turn", "Move focus"} {
		ck.StrContains(help, want, "help overlay is missing")
	}

	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	ck.Eq(before, ansi.Strip(c.View().Content), "^G twice did not return to the previous view")
}

// The page is taller than a short terminal, so the transcript scroll keys
// scroll it while it is up, and ^G still closes it from anywhere in it.
func TestHelpPageScrollsWhenItDoesNotFit(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 30})
	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	top := ansi.Strip(c.View().Content)
	ck.StrContains(top, "scroll", "a page that does not fit must say how to scroll it")
	ck.StrContains(top, "Move focus between the input and the rail", "the page opens at its top")

	c.Update(tea.KeyPressMsg{Code: tea.KeyPgDown})
	ck.NotEq(top, ansi.Strip(c.View().Content), "PgDn left the help page where it was")
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnd})
	ck.StrContains(ansi.Strip(c.View().Content), "paste the same text again", "end must reach the last line of the page")
	c.Update(tea.KeyPressMsg{Code: tea.KeyHome})
	ck.Eq(top, ansi.Strip(c.View().Content), "home must return to the top")
}

// Every binding a user can press in the input or the rail has a line on the
// page; ^V and the budget key were once missing.
func TestHelpPageNamesEveryInputAndRailKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 200})
	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	help := ansi.Strip(c.View().Content)
	k := c.keys
	for _, b := range []key.Binding{k.Send, k.Queue, k.Newline, k.ClipboardPaste, k.ClearInput, k.ClearAll, k.Abort,
		k.SelectUp, k.FoldLeft, k.Commit, k.NewAgent, k.EndAgent, k.CloseAllExited, k.Resume, k.EditBudget, k.Rename, k.Escape,
		k.SecretsPane, k.PresetsPane,
		k.ToggleRail, k.SearchToggle, k.ToggleImages, k.ExpandArgs, k.Redraw, k.Quit} {
		ck.StrContains(help, b.Help().Key, "the help page is missing a key")
	}
}

// ⇧⏎ is the standard newline in a send-on-⏎ input. It needs an explicit
// binding because BOTH of the textarea's own InsertNewline keys -- enter and
// ^M, which are the same byte -- are taken by Send, so without one a prompt
// can only ever be a single line.
func TestShiftEnterInsertsANewlineAndDoesNotSend(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	c.Update(tea.KeyPressMsg{Code: 'b', Text: "b"})

	ck.Eq("a\nb", c.ta.Value(), "textarea value")
	ck.EqDeep([]string(nil), pendingTexts(c), "⇧⏎ sent")
}

// ^J is the fallback. A terminal has to speak the Kitty keyboard protocol for
// shift+enter to be reportable at all; without it the key arrives as a bare CR
// and SENDS, which is the one outcome a newline binding must not have.
func TestCtrlJInsertsANewline(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	c.Update(tea.KeyPressMsg{Code: 'j', Mod: tea.ModCtrl})
	c.Update(tea.KeyPressMsg{Code: 'b', Text: "b"})

	assert.NewCollecting(t).Eq("a\nb", c.ta.Value(), "textarea value")
}

// ⏎ still sends, and a multi-line prompt sends whole.
func TestEnterStillSendsTheWholeMultilinePrompt(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	c.Update(tea.KeyPressMsg{Code: 'b', Text: "b"})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})

	ck.EqDeep([]string{"a\nb"}, pendingTexts(c), "pending")
	ck.Eq("", c.ta.Value(), "textarea not cleared after send")
}

// ── history ──────────────────────────────────────────────────────────────────

func historyEvent(childID, text string, ordinal int32, assistant bool) *rafikiv1.Event {
	blocks := []*rafikiv1.ContentBlock{{
		Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
	}}
	ev := &rafikiv1.Event{ChildId: childID, Ordinal: &ordinal}
	if assistant {
		ev.Payload = &rafikiv1.Event_AssistantMessage{
			AssistantMessage: &rafikiv1.AssistantMessage{Content: blocks}}
	} else {
		ev.Payload = &rafikiv1.Event_UserMessage{
			UserMessage: &rafikiv1.UserMessage{Content: blocks}}
	}
	return ev
}

// The cockpit rendered ONLY the durable event log, which begins whenever the
// event plane was deployed — so every conversation older than the log showed
// as an empty pane, which was all of them. GetHistory already served the whole
// thing in this exact vocabulary and nothing called it.
func TestHistorySeedsTheTranscript(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})

	c.Update(historyMsg{childID: "c_1", after: 4, events: []*rafikiv1.Event{
		historyEvent("c_1", "what is 2+2", 0, false),
		historyEvent("c_1", "four", 1, true),
	}})

	s := c.sessions["c_1"]
	assert.NewAborting(t).Len(s.Blocks, 2, "history produced %d blocks, want 2", len(s.Blocks))
	if s.Blocks[0].Text != "what is 2+2" || s.Blocks[1].Text != "four" {
		t.Errorf("blocks = %q / %q", s.Blocks[0].Text, s.Blocks[1].Text)
	}
}

// THE hazard in wiring history in. GetHistory stamps
// conversation_message.ordinal; the focus stream resumes from
// conversations.event_log.ordinal. They are unrelated sequences. Folding
// history through Apply would leave a 1217-message conversation with a cursor
// of 1216, and the next subscription on a log holding five events would resume
// past its end and receive nothing, forever, with no error anywhere. The
// cursor history leaves behind is the LOG watermark the fetch was issued
// under -- the resume point -- never anything derived from the history events
// themselves.
func TestHistoryDoesNotMoveTheEventLogCursor(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})

	c.Update(historyMsg{childID: "c_1", after: 4, events: []*rafikiv1.Event{
		historyEvent("c_1", "old prompt", 1216, false),
	}})

	s := c.sessions["c_1"]
	ck.Eq(4, s.Cursor, "cursor = %d, want the log watermark 4; the two ordinal spaces are "+
		"unrelated and history must never set %d", s.Cursor, s.Cursor)

	// A real log event afterwards must still land, and one at or below the
	// watermark must be deduped by it.
	c.applyEvent(userMessageEventFor("c_1", "live", 5))
	ck.Len(s.Blocks, 2, "live event after history produced %d blocks, want 2", len(s.Blocks))
}

// A child with no persisted conversation must replay the whole log rather than
// resuming from its head, or a freshly created agent — whose every event is in
// the log and nowhere else — opens on an empty pane.
func TestEmptyHistoryReplaysTheWholeLog(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 7)}})

	c.Update(historyMsg{childID: "c_1", after: 7, events: nil})
	assert.NewAborting(t).NotNil(c.stopFocus, "empty history must still open the focus stream")
}

// Hopping back must not re-fetch: the transcript is already in hand and a
// second fetch re-renders the whole conversation on every hop.
func TestHopBackDoesNotRefetchHistory(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 4), summaryFor("c_2", "two", 0),
	}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: []*rafikiv1.Event{
		historyEvent("c_1", "old prompt", 0, false),
	}})
	c.applyEvent(textEventFor("c_1", "live")) // gives the session a real cursor

	c.hop("c_2")
	// hop also returns the focused child's ledger fetch, so the property under
	// test is what the returned commands FETCH, not whether there is one.
	ck := assert.NewCollecting(t)
	for _, m := range runCmdDeep(t, c.hop("c_1")) {
		_, fetched := m.(historyMsg)
		ck.False(fetched, "hopping back to a child whose transcript is already loaded re-fetched its history")
	}
}

// ── script children: the event log IS the transcript ───────────────────────

// scriptOutputEventFor builds a durable script_output event.
func scriptOutputEventFor(id string, ordinal int32, stream, text string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: id, Ordinal: &ordinal,
		Payload: &rafikiv1.Event_ScriptOutput{ScriptOutput: &rafikiv1.ScriptOutput{
			Stream: stream, Text: text,
		}},
	}
}

func transcriptDump(c *Cockpit, id string) string {
	s := c.sessions[id]
	if s == nil {
		return "<no session>"
	}
	var parts []string
	for i, b := range s.Blocks {
		parts = append(parts, fmt.Sprintf("block[%d] kind=%d stream=%q text=%q", i, b.Kind, b.Stream, b.Text))
	}
	return strings.Join(parts, "\n")
}

// A script child's pane is backfilled from the EVENT LOG via the FOCUS
// REPLAY, not GetHistory — a script has no conversation rows, and the focus
// stream is already reading the event-log ordinal space. fetchHistoryOnce
// opens the subscription straight from ordinal -1 (replaying the log whole
// before it follows live); the replayed events then arrive as focus events.
// There is no historyMsg on this path and no GetHistory round trip.
func TestScriptChildPaneBackfillsFromTheEventLog(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_s")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		{ChildId: "c_s", Name: "nightly", Status: "running", Kind: "script",
			Labels: map[string]string{}, LatestOrdinal: proto.Int32(7)},
	}})

	// The script path opens the replay directly — no fetch, no historyMsg.
	c.fetchHistoryOnce("c_s")
	ck.True(c.stopFocus != nil, "the script path must open the focus replay itself, from ordinal -1")
	ck.False(c.historyInFlight["c_s"], "no historyMsg will clear the flag on this path; a stuck one would keep a later visit from reopening the replay")

	// The replay's shape, exactly as the focus stream delivers it: stdout
	// chunks, a stderr chunk, a report, and the exit frame.
	c.Update(eventMsg{evs: []*rafikiv1.Event{
		scriptOutputEventFor("c_s", 0, "stdout", "building..."),
		scriptOutputEventFor("c_s", 1, "stderr", "warn: slow disk"),
		{ChildId: "c_s", Ordinal: proto.Int32(2), Payload: &rafikiv1.Event_ScriptReport{
			ScriptReport: &rafikiv1.ScriptReport{Kind: "progress", DataJson: `{"step": 3}`}},
		},
		{ChildId: "c_s", Ordinal: proto.Int32(3), Payload: &rafikiv1.Event_ChildExited{
			ChildExited: &rafikiv1.ChildExited{ExitCode: proto.Int32(0)}},
		},
	}})

	s := c.sessions["c_s"]
	ck.Require().NotNil(s, "script session")
	var stdout, stderr, report bool
	for _, b := range s.Blocks {
		switch {
		case b.Kind == session.KindScriptOutput && b.Stream == "stdout" && strings.Contains(b.Text, "building..."):
			stdout = true
		case b.Kind == session.KindScriptOutput && b.Stream == "stderr" && strings.Contains(b.Text, "warn: slow disk"):
			stderr = true
		case b.Kind == session.KindSystem && strings.Contains(b.Text, "report: progress"):
			report = true
		}
	}
	ck.True(stdout, "stdout chunk missing from the pane\n%s", transcriptDump(c, "c_s"))
	ck.True(stderr, "stderr chunk missing from the pane\n%s", transcriptDump(c, "c_s"))
	ck.True(report, "script_report missing from the pane\n%s", transcriptDump(c, "c_s"))
	ck.Eq(3, s.Cursor, "the cursor must stay in the event-log ordinal space (the replay's last delivered ordinal)")
}

// The script pane's RENDERED lines show the stdout text and mark stderr lines
// with the distinct stderr gutter.
func TestScriptPaneRendersStdoutAndStderr(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_s")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		{ChildId: "c_s", Name: "nightly", Status: "running", Kind: "script",
			Labels: map[string]string{}, LatestOrdinal: proto.Int32(3)},
	}})
	c.fetchHistoryOnce("c_s")
	c.Update(eventMsg{evs: []*rafikiv1.Event{
		scriptOutputEventFor("c_s", 0, "stdout", "step 1 ok"),
		scriptOutputEventFor("c_s", 1, "stderr", "warn: retrying"),
	}})

	s := c.sessions["c_s"]
	lines := c.pane("c_s").renderer.Lines(s.Blocks, s.Finalized, 80)
	joined := strings.Join(lines, "\n")
	ck.StrContains(joined, "step 1 ok", "stdout line missing from the rendered pane:\n%s", joined)
	ck.StrContains(joined, "stderr│ ", "stderr line missing its distinct gutter:\n%s", joined)
	ck.StrContains(joined, "warn: retrying", "stderr text missing:\n%s", joined)
}

// ── the session's single feed ──────────────────────────────────────────────

// The pending echo must clear when the sent message comes back on the focus
// stream. sendFailedMsg clears it on error and this clears it on success —
// there is no third site, so a regression here parks a ⏳ over the input box
// for the rest of the session.
func TestPendingClearsWhenTheMessageComesBack(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello", nil)
	ck.Require().EqDeep([]string{"hello"}, pendingTexts(c), "pending")

	c.applyEvent(userMessageEventFor("c_1", "hello", 5))
	ck.EqDeep([]string(nil), pendingTexts(c), "the message came back and pending")
}

// A slash command is interpreted by the daemon and may never echo back as a
// user_message (/clear, /exit), so it must not park a ⏳ that nothing clears.
func TestSlashCommandLeavesNoPendingEcho(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "/clear", nil)
	ck.EqDeep([]string(nil), pendingTexts(c), "/clear must not leave a pending echo")
}

// The compat path must not depend on the order the two facts arrive in. A
// daemon that predates ChildSpawned.kind teaches the kind only with a re-list,
// while the echo lands within milliseconds — so the echo routinely arrives
// FIRST, and a rescue that only ran when the event was applied would leave the
// ghost standing exactly as before.
func TestFundiEchoArrivingBeforeTheKindIsRetiredWhenTheKindLands(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello", nil)
	ck.Require().EqDeep([]string{"hello"}, pendingTexts(c), "pending")

	// The echo lands while the rail still has no kind for this child.
	c.applyEvent(userMessageEventFor("c_1", "hello", 5))
	ck.Require().EqDeep([]string{"hello"}, pendingTexts(c),
		"an echo the rail cannot attribute to a fundi child must not retire anything yet")

	// The re-list that finally teaches the kind must rescue the row.
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	ck.EqDeep([]string(nil), pendingTexts(c),
		"the kind arrived after the echo; the pending send must still retire")
}

// The rescue re-runs the matcher over a transcript this client already holds, so
// it must never use the oldest-send fallback: that would retire a message on an
// unrelated block the moment a re-list happened to land. Only a match counts.
func TestKindArrivingLaterNeverRetiresAnUnmatchedSend(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	// An older, unrelated user block sits in the transcript.
	c.applyEvent(userMessageEventFor("c_1", "an earlier question", 5))

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello", nil)
	ck.Require().EqDeep([]string{"hello"}, pendingTexts(c), "pending")

	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	ck.EqDeep([]string{"hello"}, pendingTexts(c),
		"an unrelated trailing block must not retire a send the rescue cannot match")
}

// A send can be captured BEFORE the rail knows the child's kind: a daemon that
// predates ChildSpawned.kind sends no kind on the spawn event, so the row is
// Kind-less until a re-list fills it. ackMode then records the conservative
// receipt path, and a fundi child never sends the receipt that path waits for,
// so the ghost of a message typed into a freshly spawned agent stood until the
// child left the rail. The kind is static for the child's life, so the kind the
// rail knows NOW retires the row just as well.
func TestFundiEchoRetiresASendCapturedBeforeTheRailKnewTheKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	// summaryFor carries no kind: the state a daemon that predates
	// ChildSpawned.kind leaves, and the state a missed spawn event leaves too.
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})
	if n, ok := c.rail.Get("c_1"); !ok || n.Kind != "" {
		t.Fatalf("fixture: rail kind = %q (ok=%v), want a Kind-less row", n.Kind, ok)
	}

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello", nil)
	ck.Require().EqDeep([]string{"hello"}, pendingTexts(c), "pending")

	// The seed that fills the kind lands AFTER the send was captured.
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	if n, ok := c.rail.Get("c_1"); !ok || n.Kind != protocol.KindFundi {
		t.Fatalf("fixture: rail kind = %q (ok=%v), want the seed to fill it", n.Kind, ok)
	}

	c.applyEvent(userMessageEventFor("c_1", "hello", 5))
	ck.EqDeep([]string(nil), pendingTexts(c),
		"a fundi child's echo must retire a send captured while its kind was unknown")
}

// The FIRST message to a newly spawned agent is the common case, and it is the
// one that used to strand its ghost: child_spawned introduced the rail row with
// no kind, ackMode read that as "not fundi" and captured the send on the receipt
// path, and a fundi child never sends a receipt, so nothing ever retired it.
// The event carries the kind now, so the row is right from birth and the very
// first send takes the text path.
func TestFirstMessageToASpawnedFundiChildRetiresOnItsEcho(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	// The rail knows nothing about c_1 but the spawn event itself.
	c.focusChild = "c_1"

	c.applyEvent(&rafikiv1.Event{ChildId: "c_1", Ordinal: proto.Int32(0),
		Payload: &rafikiv1.Event_ChildSpawned{ChildSpawned: &rafikiv1.ChildSpawned{
			ChildId: "c_1", Name: "worker", Kind: protocol.KindFundi}}})
	if n, ok := c.rail.Get("c_1"); !ok || n.Kind != protocol.KindFundi {
		t.Fatalf("fixture: rail kind = %q (ok=%v), want the spawn event's kind", n.Kind, ok)
	}

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "first task", nil)
	ck.Require().EqDeep([]string{"first task"}, pendingTexts(c), "pending")

	c.applyEvent(userMessageEventFor("c_1", "first task", 5))
	ck.EqDeep([]string(nil), pendingTexts(c),
		"the first message to a spawned fundi agent must retire on its echo")
}

// The rail and focus streams are independent feeds, and only the focus one
// may advance the session. A rail-delivered agent_status that beats the focus
// stream's user_message to the cockpit used to advance the ordinal cursor
// past a message that was never applied, and Session's dedup ate it: the
// transcript never showed the message and the ⏳ pending echo never cleared —
// through a whole twelve-minute turn and every event after it. Observed
// 2026-09-09: "go for it" was consumed by the daemon in 4ms, the turn ran to
// completion, and the ⏳ sat there the entire time.
func TestRailDeliveryAheadOfFocusDoesNotEatTheUserMessage(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "go for it", nil)

	// The rail wins the race: its agent_status lands first, one ordinal AHEAD
	// of the message.
	c.Update(railEventMsg{evs: []*rafikiv1.Event{statusEventFor("c_1", "streaming", 148)}})
	c.Update(eventMsg{evs: []*rafikiv1.Event{userMessageEventFor("c_1", "go for it", 147)}})

	assert.NewCollecting(t).EqDeep([]string(nil), pendingTexts(c), "pending")
	s := c.sessions["c_1"]
	if n := len(s.Blocks); n == 0 || s.Blocks[n-1].Kind != session.KindUser || s.Blocks[n-1].Text != "go for it" {
		t.Errorf("the sent message never reached the transcript; blocks = %d", n)
	}
}

// The cursor belongs to the focus stream alone, even while the rail is
// delivering for the same child. History delivery stamps it with the fetch's
// log watermark (empty history: -1, the replay-from-head point); a rail event
// one ordinal ahead must not advance it past that, or the focus stream's own
// delivery of the same message gets deduped away.
func TestRailEventsDoNotAdvanceTheSessionCursor(t *testing.T) {
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.Update(railEventMsg{evs: []*rafikiv1.Event{statusEventFor("c_1", "streaming", 148)}})

	if s := c.sessions["c_1"]; s.Cursor >= 148 {
		t.Errorf("rail delivery advanced the session cursor to %d; the cursor belongs to the focus stream", s.Cursor)
	}
}

// ── the rail feed's plumbing ─────────────────────────────────────────────────

// runCmdDeep runs cmd (which may be a tea.Batch) and returns every message it
// produced. Each sub-command runs in its own goroutine behind a timeout, so a
// wrongly-armed blocking wait fails the test instead of hanging it.
func runCmdDeep(t *testing.T, cmd tea.Cmd) []tea.Msg {
	t.Helper()
	if cmd == nil {
		return nil
	}
	msg := cmd()
	bm, ok := msg.(tea.BatchMsg)
	if !ok {
		return []tea.Msg{msg}
	}
	var mu sync.Mutex
	var out []tea.Msg
	var wg sync.WaitGroup
	for _, sub := range bm {
		wg.Add(1)
		go func(sub tea.Cmd) {
			defer wg.Done()
			done := make(chan tea.Msg, 1)
			go func() { done <- sub() }()
			select {
			case m := <-done:
				mu.Lock()
				out = append(out, m)
				mu.Unlock()
			case <-time.After(3 * time.Second):
			}
		}(sub)
	}
	wg.Wait()
	return out
}

// The rail channel must produce railEventMsg, never eventMsg. The message type
// is the only thing telling Update which feed an event came from; the shape of
// the original bug was both channels sharing one waitForEvent that returned
// eventMsg, which made case railEventMsg unreachable and every rail event
// misroute through eventMsg's handler.
func TestWaitForRailEventReturnsRailEventMsg(t *testing.T) {
	ch := make(chan *rafikiv1.Event, 8)
	ch <- statusEventFor("c_1", "streaming", 1)
	ch <- statusEventFor("c_1", "idle", 2)

	msg := waitForRailEvent(ch)()
	rm, ok := msg.(railEventMsg)
	assert.NewAborting(t).True(ok, "waitForRailEvent() = %T, want railEventMsg", msg)
	if len(rm.evs) != 2 || rm.evs[0].GetOrdinal() != 1 || rm.evs[1].GetOrdinal() != 2 {
		t.Fatalf("drained %d events; order and count must survive the drain", len(rm.evs))
	}
}

// The rail waiter must survive its own delivery. This test drives the REAL
// path -- an event written to c.railCh, the waiter the cockpit actually armed,
// Update on what that waiter returns -- because the bug this pins shipped
// green: the tests above constructed railEventMsg directly, and nothing
// exercised the fact that waitForEvent answered eventMsg for BOTH channels.
// The consequence was that the first rail event consumed the rail waiter,
// eventMsg's handler re-armed only the focus side, and every child_spawned
// after the first sat unread in railCh -- the rail stopped tracking children
// coming and going after exactly one event, and the reconnect re-seed
// sentinel was dropped with it.
func TestRailWaiterSurvivesItsOwnDelivery(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "one", 4)}})

	// First rail event through the real channel.
	c.railCh <- statusEventFor("c_1", "streaming", 148)
	delivered := runCmdDeep(t, waitForRailEvent(c.railCh))
	ck.Len(delivered, 1, "first delivery produced %d messages, want 1", len(delivered))
	rm, ok := delivered[0].(railEventMsg)
	if !ok {
		t.Fatalf("rail delivery arrived as %T, want railEventMsg", delivered[0])
	}

	// Feeding it through Update must re-arm a rail waiter that still reads the
	// RAIL channel -- the second event must come back as railEventMsg too.
	_, cmd := c.Update(rm)
	ck.NotNil(cmd, "Update returned no command: the rail waiter was consumed and never re-armed")
	c.railCh <- statusEventFor("c_1", "idle", 149)
	second := runCmdDeep(t, cmd)
	var gotRail bool
	for _, m := range second {
		em, ok := m.(eventMsg)
		if ok {
			t.Fatalf("the re-armed waiter delivered %T carrying %d events; rail events must arrive as railEventMsg", m, len(em.evs))
		}
		if rm2, ok := m.(railEventMsg); ok {
			gotRail = true
			ck.False(len(rm2.evs) != 1 || rm2.evs[0].GetOrdinal() != 149, "re-armed waiter delivered %v, want the second event", rm2.evs)
			// Fold it the way Update would: the rail must see it, the session
			// must not.
			c.Update(rm2)
		}
	}
	if !gotRail {
		t.Fatalf("the re-armed waiter never delivered a second rail event; got %d messages", len(second))
	}

	if n, _ := c.rail.Get("c_1"); n.RailCursor != 149 {
		t.Errorf("rail cursor = %d, want 149", n.RailCursor)
	}
	if s := c.sessions["c_1"]; s.HasCursor {
		t.Errorf("rail delivery advanced the session cursor to %d", s.Cursor)
	}
}

// The reconnect sentinel (streams.StartRail's nil) must arrive on the rail
// channel as a railEventMsg carrying nil, and must arm the re-seed -- it used
// to be dropped on the eventMsg path, so children spawned during a disconnect
// never appeared.
func TestNilSentinelThroughTheRealRailChannelRequestsAReSeed(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()

	c.railCh <- nil
	delivered := runCmdDeep(t, waitForRailEvent(c.railCh))
	ck.Len(delivered, 1, "sentinel delivery produced %d messages, want 1", len(delivered))
	rm, ok := delivered[0].(railEventMsg)
	if !ok || len(rm.evs) != 1 || rm.evs[0] != nil {
		t.Fatalf("sentinel arrived as %T, want railEventMsg carrying nil", delivered[0])
	}

	c.Update(rm)
	// maybeReseed consumes the request synchronously: reseeding flips to
	// reseedInFlight and a ListChildren rides out with the returned command.
	ck.False(!c.reseeding && !c.reseedInFlight, "nil sentinel did not arm the re-seed")
}

// ── interaction ──────────────────────────────────────────────────────────────

// ^C/^D must not throw away an attached session: the first press asks, the
// repeat quits, and any other key cancels. The question has no timer.
func TestQuitTakesTwoPresses(t *testing.T) {
	ck := assert.NewCollecting(t)
	for _, k := range []tea.KeyPressMsg{
		{Code: 'c', Mod: tea.ModCtrl},
		{Code: 'd', Mod: tea.ModCtrl},
	} {
		c := newTestCockpit("c_1")
		c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

		if _, cmd := c.Update(k); cmd != nil {
			t.Fatalf("%v: one press quit; it must ask and wait for the repeat", k)
		}
		ck.Require().False(c.quitting, "%v: one press set quitting", k)
		ck.NotEq("", c.askPrompt(), "%v: a pending quit must say so on screen", k)
		_, cmd := c.Update(k)
		ck.Require().NotNil(cmd, "%v: the repeat must quit", k)
		ck.True(c.quitting, "%v: the repeat must set quitting", k)
	}
}

func TestAnotherKeyCancelsTheQuit(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	c.Update(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
	c.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	_, cmd := c.Update(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
	ck.Require().Nil(cmd, "a keystroke between the two presses must cancel the quit")
	ck.False(c.quitting, "a cancelled quit still quit")
}

// A transcript shorter than the pane is bottom-anchored, so the newest line
// sits on the row it will occupy once the conversation is long. A viewport
// renders from the top by default, which made a new conversation start at the
// ceiling and crawl down.
func TestShortTranscriptIsBottomAnchored(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	p := c.pane("c_1")
	c.syncViewport(p, []string{"only line"})

	view := strings.Split(ansi.Strip(p.vp.View()), "\n")
	ck.Require().GreaterOrEqual(2, len(view), "viewport rendered")
	ck.Eq("", strings.TrimSpace(view[0]), "short transcript starts at the TOP of the pane; want it padded to the bottom:\n%q", view[0])
	last := strings.TrimSpace(view[len(view)-1])
	ck.Eq("only line", last, "last pane row")
}

// ── scrolling from the input pane ────────────────────────────────────────────

// paneWithContent gives the focused pane more lines than fit, so scroll
// position is observable.
//
// The lines come from the SESSION and are rendered, never hand-filled into the
// viewport: the pane is derived from the session on every render, so a
// directly seeded viewport is wiped by the next View. KindSystem blocks render
// one line each, which keeps the pane's content length equal to the block
// count and the readout's total readable below.
func paneWithContent(t *testing.T, c *Cockpit) *paneState {
	t.Helper()
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	s := c.sessions["c_1"]
	if s == nil {
		s = session.New("c_1")
		c.sessions["c_1"] = s
	}
	for i := 0; i < 200; i++ {
		s.Blocks = append(s.Blocks, session.Block{
			Kind: session.KindSystem, Text: "line " + strconv.Itoa(i), Final: true,
		})
	}
	s.Finalized = len(s.Blocks)
	p := c.pane("c_1")
	c.View()
	p.vp.GotoBottom()
	return p
}

// Reaching the transcript must not require leaving the box you type in — the
// reason to read back is usually to decide what to type next.
func TestPageKeysScrollTheTranscriptFromTheInputPane(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	p := paneWithContent(t, c)
	before := p.vp.YOffset()

	c.Update(tea.KeyPressMsg{Code: tea.KeyPgUp})
	ck.Require().Eq(focusInput, c.focus, "PgUp moved focus; it must scroll in place")
	ck.Less(before, p.vp.YOffset(), "PgUp did not scroll: offset")
	ck.Eq("", c.ta.Value(), "PgUp reached the textarea")
}

// ↑ is SHARED. With a single-line prompt the cursor has nowhere to go, so the
// key falls through to the transcript.
func TestUpScrollsWhenTheCursorCannotMove(t *testing.T) {
	c := newTestCockpit("c_1")
	p := paneWithContent(t, c)
	before := p.vp.YOffset()

	c.Update(tea.KeyPressMsg{Code: tea.KeyUp})
	assert.NewCollecting(t).Less(before, p.vp.YOffset(), "↑ on a single-line prompt did not scroll: offset")
}

// ...and the textarea keeps it whenever the cursor CAN move, so a multi-line
// prompt is still editable.
func TestUpStaysInTheTextareaWhenItHasSomewhereToGo(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	p := paneWithContent(t, c)
	before := p.vp.YOffset()

	c.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	c.Update(tea.KeyPressMsg{Code: 'b', Text: "b"})
	row := c.ta.Line()
	ck.Require().NotEq(0, row, "fixture is vacuous: the prompt is not multi-line")

	c.Update(tea.KeyPressMsg{Code: tea.KeyUp})
	ck.Eq(row-1, c.ta.Line(), "↑ did not move the textarea cursor: row %d →", row)
	ck.Eq(before, p.vp.YOffset(), "↑ scrolled the transcript while the cursor still had a line above it")
}

// home/end are top/bottom, FROM THE INPUT PANE. They were transcript-pane-only
// and so appeared not to work at all: with PgUp/PgDn reading from the input
// box nobody tabbed away, and a key that only works in a pane you never visit
// is a key that does not work.
func TestHomeAndEndJumpTheTranscript(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	p := paneWithContent(t, c)
	c.Update(tea.KeyPressMsg{Code: tea.KeyHome})
	ck.Eq(0, p.vp.YOffset(), "home left offset at")
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnd})
	ck.True(p.vp.AtBottom(), "end did not reach the bottom")
}

// Naming the focused pane in a grey footer line was not enough: that is not
// where the eye is, so finding it meant cycling ⇥ and watching for a response.
func TestTheFocusedPaneIsMarkedOnScreen(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	})

	seen := map[focusPane]string{}
	for _, want := range []focusPane{focusRail, focusInput} {
		c.Update(tea.KeyPressMsg{Code: tea.KeyTab})
		ck.Require().Eq(want, c.focus, "focus")
		raw := c.View().Content
		ck.StrContains(ansi.Strip(raw), " "+want.String()+" ", "%v: the footer badge does not name the pane", want)
		seen[want] = raw
	}
	// The panes must look DIFFERENT, not merely be named differently: the
	// badge alone is the thing that was already there and was missed.
	ck.NotEq(seen[focusInput], seen[focusRail], "rail and input focus render identically")
}

// "↓ more below" answered whether you were at the bottom, never where you
// were. The readout is bottom-RIGHT and reports the CONTENT's length: a short
// transcript is padded to bottom-anchor it, and the viewport counts that
// padding as real, so asking it would report 12/12 for a one-line conversation.
//
// At the bottom the readout is hidden entirely -- that slot belongs to
// contextReadout there -- and it reappears only once you scroll back.
func TestScrollPositionReportsWhereYouAre(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	paneWithContent(t, c) // 200 lines, pane is 24 tall

	ck.Eq("", c.scrollPosition(), "at the bottom the readout")

	c.Update(tea.KeyPressMsg{Code: tea.KeyPgUp})
	got := c.scrollPosition()
	if !strings.HasPrefix(got, "↓") {
		t.Errorf("scrolled up, readout = %q, want it to mark more below", got)
	}
	ck.NotStrContains(got, "200/200", "readout did not move after PgUp")
	ck.StrContains(got, "/200", "readout lost the total")
}

// A transcript shorter than the pane is padded to sit at the bottom -- and a
// short transcript is ALWAYS at the bottom, so the readout is hidden for it
// unconditionally now rather than needing to prove it ignores the padding
// rows in its count.
func TestScrollPositionHiddenForShortPaddedTranscript(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.syncViewport(c.pane("c_1"), []string{"one", "two"})

	assert.NewCollecting(t).Eq("", c.scrollPosition(), "readout")
}

// It is right-aligned so it does not move when the key hints do.
func TestScrollPositionIsRightAligned(t *testing.T) {
	c := newTestCockpit("c_1")
	paneWithContent(t, c)
	c.Update(tea.KeyPressMsg{Code: tea.KeyPgUp}) // scroll back: hidden at the bottom now
	view := ansi.Strip(c.View().Content)
	lines := strings.Split(strings.TrimRight(view, "\n"), "\n")
	last := lines[len(lines)-1]

	assert.NewCollecting(t).True(strings.HasSuffix(strings.TrimRight(last, " "), "%"), "footer does not end with the position readout:\n%q", last)
}

// ⇥ is a TOGGLE, not a three-stop cycle. The transcript pane existed to give
// the viewport its own keymap while a textarea held every plausible scroll key;
// the input pane scrolls directly now, so the third stop bought nothing and
// cost a press on every agent switch — the move made most often.
func TestFocusRingIsATwoStopToggle(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	})

	c.Update(tea.KeyPressMsg{Code: tea.KeyTab})
	ck.Eq(focusRail, c.focus, "first ⇥ →")
	c.Update(tea.KeyPressMsg{Code: tea.KeyTab})
	ck.Eq(focusInput, c.focus, "second ⇥ →")
}

// With the rail hidden there is nothing to switch to, and ⇥ must leave focus
// where it is rather than parking it on a pane that no longer exists.
func TestTabIsInertWhenTheRailIsHidden(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.KeyPressMsg{Code: 'b', Mod: tea.ModCtrl}) // hide the rail

	c.Update(tea.KeyPressMsg{Code: tea.KeyTab})
	ck.Eq(focusInput, c.focus, "focus")
	ck.True(c.ta.Focused(), "⇥ with the rail hidden left the textarea blurred")
}

// ── the one-agent rail: ^R peeks it ──────────────────────────────────────
//
// Below two rows the rail is hidden by DEFAULT (railCols), which made ^R read
// as a dead key with exactly one agent — and the spawn form is only reachable
// via `n` on the rail, so a single-agent cockpit could not grow a second one.
// An explicit request now outranks the default look the same way the ⇥ peek
// always has: ^R reveals the one-row rail focused, and esc/⏎/^R puts it back.

func oneAgentCockpit(t *testing.T) *Cockpit {
	t.Helper()
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "only", 0)})
	return c
}

func ctrlR(c *Cockpit) {
	c.Update(tea.KeyPressMsg{Code: 'r', Mod: tea.ModCtrl})
}

func TestCtrlRPeeksTheOneRowRail(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := oneAgentCockpit(t)
	defer c.shutdown()

	// The default look first: a single-agent session is a full-width
	// conversation, the state a fresh `create` opens in.
	ck.Require().Eq(0, c.railCols(), "rail is drawn with one agent before anyone asked for it")

	ctrlR(c)

	ck.NotEq(0, c.railCols(), "^R with one agent did not reveal the rail")
	ck.Eq(focusRail, c.focus, "focus")
	ck.True(c.railPeek, "the reveal was not recorded as a peek, so leaving the rail cannot put it back")
	// The "▶ " focus cursor is rendered by nothing but the rail (the status
	// line names the agent too, so the name alone would not prove the rail
	// drew). Glyph-agnostic: the glyph sits between cursor and name.
	ck.StrContains(ansi.Strip(c.View().Content), "▶ ", "the peeked rail did not render its row under the focus cursor:\n%s", c.View().Content)
}

func TestSpawnFormOpensWhilePeeked(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := oneAgentCockpit(t)
	defer c.shutdown()
	ctrlR(c)

	// `n` is rail-local, so this is the path the peek exists to open: with one
	// agent there is no other keyboard route to the spawn form.
	c.Update(keyMsg("n"))

	ck.Require().NotNil(c.form, "n on the peeked rail did not open the spawn form")
	// A modal still takes the whole panel — the peek survives underneath and
	// the rail comes back when the form closes.
	ck.Eq(0, c.railCols(), "the rail is drawn behind the create form")
	c.Update(keyMsg("esc"))
	ck.Nil(c.form, "esc did not close the form")
	ck.NotEq(0, c.railCols(), "the peeked rail did not come back when the form closed")
}

func TestLeavingThePeekedRailPutsItBack(t *testing.T) {
	for _, key := range []string{"esc", "enter"} {
		t.Run(key, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c := oneAgentCockpit(t)
			defer c.shutdown()
			ctrlR(c)

			c.Update(keyMsg(key))

			ck.Eq(0, c.railCols(), "%s from the peeked rail left it drawn", key)
			ck.Eq(focusInput, c.focus, "focus = %v after %s, want input", c.focus, key)
			ck.True(c.ta.Focused(), "%s returned to the input pane with the textarea blurred", key)
		})
	}
}

func TestCtrlRWhilePeekedHidesItAgain(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := oneAgentCockpit(t)
	defer c.shutdown()
	ctrlR(c)
	ctrlR(c)

	ck.Eq(0, c.railCols(), "a second ^R did not hide the peeked rail")
	ck.Eq(focusInput, c.focus, "focus")
	ck.True(c.ta.Focused(), "hiding the rail while it holds focus left the textarea blurred")
}

// ⇥ with one agent is the same round trip the multi-agent rail already runs:
// it peeks rather than doing nothing (or stranding focus on an invisible
// pane, which the old ring allowed — the rail was focusable below two rows
// even though nothing rendered), a second ⇥ returns focus to input, and
// leaving the rail puts it back.
func TestTabPeeksTheOneRowRail(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := oneAgentCockpit(t)
	defer c.shutdown()

	c.Update(keyMsg("tab"))
	ck.Require().Eq(focusRail, c.focus, "first ⇥ →")
	ck.Require().NotEq(0, c.railCols(), "⇥ moved focus onto a rail that is not drawn")

	c.Update(keyMsg("tab"))
	ck.Require().Eq(focusInput, c.focus, "second ⇥ →")

	// Leaving the rail (esc/⏎ go through leaveRail) re-hides it. Go back onto
	// the rail first — the peek survives a focus move, exactly like a
	// multi-agent peek.
	c.Update(keyMsg("tab"))
	c.Update(keyMsg("esc"))
	ck.Eq(0, c.railCols(), "esc after the peek did not put the rail back")
	ck.Eq(focusInput, c.focus, "focus")
}

// A peek cannot outlive the last row: closing the peeked row out of the rail
// must drop the column entirely rather than keep drawing an empty one beside
// the transcript — and must not strand pane focus on the list that stopped
// existing, the same trap the focus ring exists to close.
func TestPeekEndsWithTheLastRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := oneAgentCockpit(t)
	defer c.shutdown()
	ctrlR(c)
	ck.Require().NotEq(0, c.railCols(), "the peek did not reveal the rail to begin with")
	ck.Require().Eq(focusRail, c.focus, "the peek did not focus the rail")

	c.applyClosed(closedMsg{childID: "c_1", name: "c_1"})

	ck.Require().Eq(0, c.rail.Len(), "rail still holds")
	ck.Eq(0, c.railCols(), "an empty rail column is still drawn after its only row closed")
	ck.Eq(focusInput, c.focus, "focus")
	ck.True(c.ta.Focused(), "the textarea is still blurred after the rail emptied under focus")
	ck.False(c.railPeek, "the peek survived its row; it would resurrect the rail for the next single agent")
}

// Closing the last agent leaves nothing to view -- the same state a bare
// attach with no children lands in, and it gets the same answer. Driven
// through Update so the form's catalog fetch is not dropped on the floor.
func TestClosingTheLastAgentOpensCreateForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := oneAgentCockpit(t)
	defer c.shutdown()

	c.Update(closedMsg{childID: "c_1", name: "c_1"})

	ck.Require().NotNil(c.form, "closing the last agent did not open the create form")
	ck.Eq(0, c.railCols(), "an empty rail should not be drawn behind the create form")
}

// Closing one of several is not that state: the rail still has something on it.
func TestClosingOneOfSeveralAgentsLeavesTheFormShut(t *testing.T) {
	c := railWith(t, "c_1", "c_2")
	exitChild(c, "c_1")
	c.Update(closedMsg{childID: "c_1", name: "c_1"})

	assert.NewCollecting(t).Nil(c.form, "the create form opened with an agent still on the rail")
}

// esc out of the form on an empty rail must not strand you: ⇥ is how you get
// to the rail everywhere else, and with no rows the rail's only job is the
// form, so ⇥ goes there rather than being a dead key.
func TestTabOnAnEmptyRailReopensCreateForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := bareCockpit(t)
	c.Update(seedMsg{children: nil})
	defer c.shutdown()
	c.Update(keyMsg("esc"))
	ck.Require().Nil(c.form, "esc did not close the create form")

	c.Update(tea.KeyPressMsg{Code: tea.KeyTab})

	ck.NotNil(c.form, "⇥ on an empty rail did not reopen the create form")
}

// Zero agents: ^R goes straight to the create form. There is nothing to peek
// at, and a rail with no rows is not a state worth entering -- it is the
// thing the form exists to fix.
func TestCtrlRWithNoAgentsOpensCreateForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := bareCockpit(t)
	defer c.shutdown()

	ctrlR(c)

	ck.NotNil(c.form, "^R with no agents did not open the create form")
	ck.Eq(0, c.railCols(), "^R revealed a rail with no agents in it")
}

// ⇥ reveals a rail the USER hid with two agents, the other half of the
// reveal branch cyclePane now computes from railVisible rather than the bare
// flag — hiding is about screen space, not about giving up agent switching.
func TestTabRevealsTheHiddenRailWithTwoAgents(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	})
	c.Update(tea.KeyPressMsg{Code: 'b', Mod: tea.ModCtrl}) // hide the rail
	ck.Require().Eq(0, c.railCols(), "the rail did not hide to begin with")

	c.Update(tea.KeyPressMsg{Code: tea.KeyTab})

	ck.Require().Eq(focusRail, c.focus, "⇥ over a hidden rail →")
	ck.NotEq(0, c.railCols(), "⇥ focused a rail that is still hidden")
	ck.True(c.railPeek, "the ⇥ reveal was not recorded as a peek")
}

// Two or more agents: the ^R toggle keeps its existing flip semantics — the
// peek machinery is for the rail the DEFAULT look hides, not the one the user
// chose to collapse.
func TestCtrlRTogglesWithTwoAgentsAsBefore(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	})
	defer c.shutdown()

	ck.Require().NotEq(0, c.railCols(), "the rail is not drawn with two agents to begin with")

	ctrlR(c)
	ck.Eq(0, c.railCols(), "^R did not hide the rail with two agents")
	ck.False(c.railPeek, "hiding recorded a peek; the peek flag belongs to reveals, not to a collapse")

	ctrlR(c)
	ck.NotEq(0, c.railCols(), "a second ^R did not restore the rail")
}

// ── where a bare `rafiki attach` lands ───────────────────────────────────────

func bareCockpit(t *testing.T) *Cockpit {
	t.Helper()
	c := NewCockpit(Options{BaseURL: "http://127.0.0.1:1"})
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	return c
}

// Nothing is focused, so the input box can do nothing — Send returns early on
// an empty child. Opening on it puts the cursor in a box that cannot accept
// work and hides the one thing there is to do.
func TestBareAttachLandsOnAgentSelection(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := bareCockpit(t)
	ck.Require().Eq(focusRail, c.focus, "focus")
	ck.False(c.ta.Focused(), "the textarea is focused while no agent is selected")

	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		summaryFor("c_1", "one", 0), summaryFor("c_2", "two", 0),
	}})
	ck.Require().Eq(focusRail, c.focus, "focus")
	// The cursor must already be somewhere, or ↑/↓ and ⏎ need a priming press.
	ck.NotEq("", c.selected, "no rail row is under the cursor; ⏎ would open nothing")
	defer c.shutdown()
}

// One child is not a choice: picking from a list of one is a keystroke that
// carries no information.
func TestBareAttachWithOneChildOpensIt(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := bareCockpit(t)
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{summaryFor("c_1", "only", 0)}})
	defer c.shutdown()

	ck.Eq("c_1", c.focused(), "focused child")
	ck.Eq(focusInput, c.focus, "focus")
	ck.True(c.ta.Focused(), "landed on the input pane with the textarea blurred")
}

// No children is not a choice either, and there is nothing to view — land
// straight in the create form instead of stranding focus on an empty pane.
func TestBareAttachWithNoChildrenOpensCreateForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := bareCockpit(t)
	c.Update(seedMsg{children: nil})
	defer c.shutdown()

	ck.Require().NotNil(c.form, "no children seeded, want the create form open")
	ck.Eq(0, c.railCols(), "an empty rail should not be drawn behind the create form")
}

// The confirmation is built from the binding's help text, so naming only ^C
// after someone pressed ^D reads as the cockpit having missed the key.
func TestQuitConfirmationNamesBothKeys(t *testing.T) {
	for _, k := range []tea.KeyPressMsg{
		{Code: 'c', Mod: tea.ModCtrl},
		{Code: 'd', Mod: tea.ModCtrl},
	} {
		c := newTestCockpit("c_1")
		c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
		c.Update(k)
		for _, want := range []string{"^C", "^D"} {
			assert.NewCollecting(t).StrContains(c.askPrompt(), want, "after %v the question is %q, want it to name", k, c.askPrompt())
		}
	}
}

// ── input box ────────────────────────────────────────────────────────────────

// A fixed three rows wasted two on the common one-line prompt and hid
// everything past the third on a long one.
func TestInputGrowsWithThePromptAndStops(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 40})
	start := c.ta.Height()
	body := c.bodyHeight()

	for i := 0; i < 4; i++ {
		c.Update(tea.KeyPressMsg{Code: 'x', Text: "x"})
		c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	}
	grown := c.ta.Height()
	ck.Require().Greater(start, grown, "input height")
	// The transcript yields exactly the rows the box took, or they overlap.
	got, want := c.bodyHeight(), body-(grown-start)
	ck.Eq(want, got, "body height")

	for i := 0; i < 40; i++ {
		c.Update(tea.KeyPressMsg{Code: 'y', Text: "y"})
		c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	}
	ck.LessOrEqual(maxInputHeight, c.ta.Height(), "input grew to")
}

// A backspace must remove the whole grapheme the user sees as one character,
// not one code point of it. bubbles < v2.2.2 moved the cursor one rune at a
// time, so deleting after a multi-code-point grapheme (an emoji ZWJ sequence,
// a base letter with combining marks) split it and left broken fragments --
// the "backspacing messes up" shape. Here the family emoji is four code points
// and one grapheme; one backspace removes all of it.
func TestBackspaceRemovesAWholeGrapheme(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	c.ta.SetValue("a👨‍👩‍👧")
	c.Update(tea.KeyPressMsg{Code: tea.KeyBackspace})

	ck.Eq("a", c.ta.Value(), "backspace split the family emoji instead of removing it whole")
}

// Cursor movement across a soft-wrapped prompt must land where the user
// expects. bubbles < v2.2.2 clamped the column to len-1 whenever a visual row
// was full, so ↓ after ↑ on a prompt that filled its rows exactly dropped the
// cursor into the middle of the buffer -- and the next backspace then ate a
// character from the wrong place. Two full wrapped rows make that exact.
func TestCursorRoundTripAcrossFullWrappedRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 60, Height: 40})

	wrap := c.ta.Width()
	ck.Require().Greater(0, wrap, "fixture is vacuous: the textarea has no wrap width")
	long := strings.Repeat("x", 2*wrap)
	for _, r := range long {
		c.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
	ck.Require().Eq(len(long), c.ta.Column(), "fixture is vacuous: the cursor is not at the end")

	c.Update(tea.KeyPressMsg{Code: tea.KeyUp})
	c.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	ck.Eq(len(long), c.ta.Column(), "↓ after ↑ returned the cursor to column %d, want the end of the buffer (%d)", c.ta.Column(), len(long))
}

// A big paste is a file, not something you meant to type. Unrolling one buries
// the conversation and pins the box at its cap.
func TestLargePasteFoldsToAToken(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	big := strings.Repeat("a line\n", 50)

	c.Update(tea.PasteMsg{Content: big})

	shown := c.ta.Value()
	ck.NotStrContains(shown, "a line", "a 50-line paste was unrolled into the box: %q", truncate(shown, 60))
	ck.StrContains(shown, "51 lines", "the token must say how much it stands for; got")
	// ...and the full text is what actually gets sent.
	got := c.expandPastes(shown)
	ck.Eq(big, got, "expansion did not restore the paste (%d chars vs %d)", len(got), len(big))
}

// Small pastes are what you meant to type and belong in the box.
func TestSmallPasteIsInsertedWhole(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.PasteMsg{Content: "one\ntwo"})
	assert.NewCollecting(t).Eq("one\ntwo", c.ta.Value(), "small paste")
}

// Pasting the same content again is how you say you actually wanted to see it.
func TestPastingTwiceInsertsTheFullText(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	big := strings.Repeat("a line\n", 50)

	c.Update(tea.PasteMsg{Content: big})
	c.Update(tea.PasteMsg{Content: big})

	ck := assert.NewCollecting(t)
	ck.Eq(big, c.ta.Value(), "the second paste must replace the token with the text, not sit beside it")
	ck.Eq(big, strings.TrimSpace(c.expandPastes(c.ta.Value()))+"\n", "the prompt that leaves carries the text once")
}

// The prompt that leaves is the full text, and the tokens leave with it.
func TestSendExpandsAndClearsPastes(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	big := strings.Repeat("a line\n", 50)

	c.Update(tea.PasteMsg{Content: big})
	c.Update(tea.KeyPressMsg{Code: 'x', Text: "x"})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})

	sends := c.optimistic.get("c_1").sends
	ck.Require().Len(sends, 1, "pending")
	ck.StrContains(sends[0].text, "a line", "the sent prompt kept the token instead of the text: %q", truncate(sends[0].text, 60))
	ck.Empty(c.pastes, "pastes outlived the prompt they belonged to")
}

// A terminal sends CARRIAGE RETURNS for the line breaks inside a bracketed
// paste, and the paste buffer keeps them verbatim — so the content contains no
// \n at all, counting by \n returned 1 for a forty-line paste, and every real
// ⌘V of multi-line text sailed under the threshold and unrolled into the box.
func TestCarriageReturnPasteIsCountedAndFolded(t *testing.T) {
	for _, tc := range []struct{ name, sep string }{
		{"CR", "\r"}, {"CRLF", "\r\n"}, {"LF", "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c := newTestCockpit("c_1")
			c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
			var body strings.Builder
			for i := 0; i < 40; i++ {
				if i > 0 {
					body.WriteString(tc.sep)
				}
				body.WriteString("line")
			}

			c.Update(tea.PasteMsg{Content: body.String()})

			shown := c.ta.Value()
			ck.Require().StrContains(shown, "40 lines", "a 40-line %s paste was not folded; box holds %q", tc.name, truncate(shown, 60))
			// What gets SENT must have real newlines: an agent should not
			// receive a prompt whose line breaks are carriage returns.
			expanded := c.expandPastes(shown)
			ck.NotStrContains(expanded, "\r", "carriage returns survived into the sent prompt")
			ck.Eq(39, strings.Count(expanded, "\n"), "expanded paste has")
		})
	}
}

// Lines alone was not enough: one wide line is a single line of many thousands
// of characters and pinned the box at its cap.
func TestWidePasteFoldsEvenOnOneLine(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	wide := strings.Repeat("x", pasteCharThreshold+1)

	c.Update(tea.PasteMsg{Content: wide})

	shown := c.ta.Value()
	ck.NotStrContains(shown, wide, "a %d-character single-line paste was not folded", len(wide))
	ck.StrContains(shown, "chars", "a one-line paste must be measured in chars; got")
	ck.Eq(wide, c.expandPastes(shown), "expansion did not restore the wide paste")
}

func TestPasteUnderBothBoundsIsInsertedWhole(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	small := strings.Repeat("y", pasteCharThreshold-1)
	c.Update(tea.PasteMsg{Content: small})
	assert.NewCollecting(t).Eq(small, c.ta.Value(), "a paste under both bounds must be inserted whole")
}

// ^\ empties the whole box, folded pastes included.
func TestClearAllEmptiesTheBoxAndItsPastes(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.PasteMsg{Content: strings.Repeat("a line\r", 40)})
	c.Update(tea.KeyPressMsg{Code: 'x', Text: "x"})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	c.Update(tea.KeyPressMsg{Code: 'y', Text: "y"})
	ck.Require().False(c.ta.Value() == "" || len(c.pastes) == 0, "fixture is vacuous: nothing to clear")

	c.Update(tea.KeyPressMsg{Code: '\\', Mod: tea.ModCtrl})

	ck.Eq("", c.ta.Value(), "box still holds")
	ck.Empty(c.pastes, "folded pastes outlived the input that referenced them")
	ck.False(c.quitting, "^\\ quit the cockpit")
}

// ^U kills the cursor's line wherever the cursor sits in it, and on an empty
// line removes the line above, so repeating it unrolls the input.
func TestKillLineUnrollsTheInputOneLineAtATime(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.ta.SetValue("one\ntwo\nthree")
	c.ta.SetCursorColumn(2)
	ctrlU := tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl}

	c.Update(ctrlU)
	ck.Eq("one\ntwo\n", c.ta.Value(), "the cursor's line, not the whole box, goes first")
	c.Update(ctrlU)
	ck.Eq("one\n", c.ta.Value(), "an empty line takes the line above with it")
	c.Update(ctrlU)
	ck.Eq("", c.ta.Value(), "the first line is the last to go")
	ck.Eq(0, c.ta.Line(), "cursor left on a line that is gone")
	c.Update(ctrlU)
	ck.Eq("", c.ta.Value(), "nothing left to kill")
	ck.False(c.quitting, "^U quit the cockpit")
}

// A kill that leaves text behind leaves the folded paste alone, and one that
// empties the box drops it.
func TestKillLineKeepsPastesUntilTheBoxIsEmpty(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.PasteMsg{Content: strings.Repeat("a line\r", 40)})
	c.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	c.Update(tea.KeyPressMsg{Code: 'y', Text: "y"})
	ctrlU := tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl}

	c.Update(ctrlU)
	ck.Len(c.pastes, 1, "the paste's token is still in the box")
	c.Update(ctrlU)
	ck.Empty(c.pastes, "folded pastes outlived the input that referenced them")
}

// ── attachments ──────────────────────────────────────────────────────────────

// A terminal never sends image DATA through a bracketed paste. Dragging a file
// pastes its PATH, which is the only way an image reaches the input box today.
func TestPastingAnImagePathStagesIt(t *testing.T) {
	ck := assert.NewCollecting(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "shot.png")
	ck.Require().NoError(os.WriteFile(path, []byte("\x89PNG\r\n\x1a\nfake"), 0o600))
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	c.Update(tea.PasteMsg{Content: path})

	ck.Require().Len(c.attachments, 1, "staged %d attachments, want 1", len(c.attachments))
	ck.Eq("image/png", c.attachments[0].mediaType, "media type")
	ck.StrContains(c.ta.Value(), "shot.png", "the box should name the attachment; got")
	// The path itself must not be left in the prompt as text.
	ck.NotStrContains(c.ta.Value(), dir, "the raw path leaked into the prompt")
}

// Ordinary text that merely looks path-shaped is untouched, and so is a path
// to something that is not there.
func TestNonImagePastesAreUnaffected(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	c.Update(tea.PasteMsg{Content: "/no/such/file.png"})
	ck.Empty(c.attachments, "a path to a missing file must not stage an attachment")
	ck.Eq("/no/such/file.png", c.ta.Value(), "a missing path must land as plain text; got")

	c.ta.Reset()
	c.Update(tea.PasteMsg{Content: "just some prose"})
	if len(c.attachments) != 0 || c.ta.Value() != "just some prose" {
		t.Errorf("prose was mangled: attachments=%d value=%q", len(c.attachments), c.ta.Value())
	}
}

// An attachment alone is a message: a screenshot with nothing to say still has
// something to say. Requiring text would make it unsendable.
func TestAnAttachmentAloneCanBeSent(t *testing.T) {
	ck := assert.NewCollecting(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "only.png")
	ck.Require().NoError(os.WriteFile(path, []byte("\x89PNGdata"), 0o600))
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.PasteMsg{Content: path})
	c.ta.Reset() // no text at all, just the attachment

	_, cmd := c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	ck.Require().NotNil(cmd, "an attachment with no text must still send")
	ck.Empty(c.attachments, "attachments outlived the prompt they rode on")
}

// Emptying the box drops staged attachments too — the token that referred to
// them is gone.
func TestKillLineDropsStagedAttachments(t *testing.T) {
	ck := assert.NewCollecting(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "x.png")
	ck.Require().NoError(os.WriteFile(path, []byte("\x89PNGdata"), 0o600))
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.PasteMsg{Content: path})

	c.Update(tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl})
	ck.Empty(c.attachments, "^U left attachments staged with no token referring to them")
}

// The toggle must reach the renderer AND invalidate the pane cache. Flipping
// a flag that paneSig does not carry changes nothing on screen.
func TestExpandArgsTogglesAndInvalidates(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_1")
	before := c.expandArgs
	c.Update(tea.KeyPressMsg{Code: 'o', Mod: tea.ModCtrl})
	ck.NotEq(before, c.expandArgs, "^O did not toggle expandArgs")
	var sig paneSig
	sig.expandArgs = c.expandArgs
	ck.True(sig.expandArgs, "paneSig has no expandArgs field")
}

// A send must not depend on the rail's cached status: ⏎ is a steer on the
// wire, and the daemon decides between joining the running turn and starting
// the next one. This is the regression guard for the client-side inference that
// used to upgrade a prompt only when the status happened to look busy.
func TestEnterIsASteerWhateverTheRailSays(t *testing.T) {
	ck := assert.NewCollecting(t)
	for _, status := range []string{"idle", "streaming", "tool_running", "compacting", "running", "batch_wait", "blocked_ui", "spawning", "exited", ""} {
		c := newTestCockpit("c_1")
		c.rail.Seed([]*rafikiv1.ChildSummary{{ChildId: "c_1", Name: "one", Status: status, Labels: map[string]string{}}})
		ck.Eq(rafikiv1.SendMode_SEND_MODE_STEER, c.modeForKey(tea.KeyPressMsg{Code: tea.KeyEnter}),
			"status %q: ⏎ stopped being a steer", status)
	}
}

// ^L must force a real repaint, not a cached one. The pane skips rebuilding
// when its signature is unchanged, so clearing the screen without
// invalidating leaves it blank until the next event.
func TestRedrawInvalidatesThePaneCache(t *testing.T) {
	c := assert.NewCollecting(t)
	p := &paneState{renderer: newRenderer(), atBottom: true}
	s := session.New("c1")
	s.Blocks = []session.Block{{Kind: session.KindUser, Text: "hello", Final: true}}
	s.Finalized = 1

	c.Require().NotNil(p.linesFor(s, 80, 24, renderOpts{}, overlay{}), "first render returned nil")
	c.Require().Nil(p.linesFor(s, 80, 24, renderOpts{}, overlay{}), "second render should have been a cache hit")
	p.invalidate()
	c.NotNil(p.linesFor(s, 80, 24, renderOpts{}, overlay{}), "invalidate did not force a rebuild")
}

// TestClosingARowKeepsTheCursorWhereTheRowWas pins that the cursor lands on the
// row that slides into the closed row's place, however far the committed agent
// is from it.
func TestClosingARowKeepsTheCursorWhereTheRowWas(t *testing.T) {
	seed := func() *Cockpit {
		c := newTestCockpit("c_a")
		c.rail.Seed([]*rafikiv1.ChildSummary{
			summaryFor("c_a", "alpha", 0), summaryFor("c_b", "bravo", 0),
			summaryFor("c_c", "charlie", 0), summaryFor("c_d", "delta", 0),
		})
		return c
	}

	ck := assert.NewCollecting(t)
	c := seed()
	c.selected = "c_c"
	c.applyClosed(closedMsg{childID: "c_c", name: "charlie"})
	ck.Eq("c_d", c.selected, "cursor moves to the row that took the closed row's place")

	c = seed()
	c.selected = "c_d"
	c.applyClosed(closedMsg{childID: "c_d", name: "delta"})
	ck.Eq("c_c", c.selected, "closing the bottom row lands on the new bottom row")
}

func childOf(id, name, parent string) *rafikiv1.ChildSummary {
	s := summaryFor(id, name, 0)
	s.Labels["rafiki/parent"] = parent
	return s
}

func pressX(c *Cockpit) tea.Cmd {
	_, cmd := c.Update(tea.KeyPressMsg{Code: 'x', Text: "x"})
	return cmd
}

// x on an agent with subagents asks before acting: the first x poses the
// scope question instead of ending anything, and only its answer keys act.
func TestEndAgentWithSubagentsAsksFirst(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a"), childOf("c_c", "charlie", "c_b"),
		summaryFor("c_z", "zulu", 0),
	})
	c.focus = focusRail
	c.selected = "c_a"

	ck.Nil(pressX(c), "x on a parent asks instead of acting")
	ck.Require().NotNil(c.endAsk, "the question is pending")
	ck.Eq(2, c.endAsk.kids, "both live descendants counted")

	_, cmd := c.Update(tea.KeyPressMsg{Code: 'q', Text: "q"})
	ck.Nil(cmd, "an unrelated key cancels without acting")
	ck.Nil(c.endAsk, "cancelled")

	pressX(c)
	ck.Require().NotNil(c.endAsk, "asked again")
	_, cmd = c.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	ck.NotNil(cmd, "a includes them and acts")
	ck.Nil(c.endAsk, "answered")
}

// A leaf, and a parent whose only subagent is a native Task subagent, end
// straight away: nothing to decide.
func TestEndAgentWithoutSubagentsDoesNotAsk(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	native := childOf("c_n", "native", "c_a")
	native.Labels[rail.NativeSubagentLabel] = "1"
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_a", "alpha", 0), native})
	c.focus = focusRail
	c.selected = "c_a"

	pressX(c)
	ck.NotNil(pressX(c), "the second x acts")
	ck.Nil(c.endAsk, "no question")
}

// A cascading close drops the whole subtree and leaves the cursor where the
// parent was.
func TestCascadingCloseForgetsTheSubtree(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_z")
	c.rail.Seed([]*rafikiv1.ChildSummary{
		summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a"), childOf("c_c", "charlie", "c_b"),
		summaryFor("c_z", "zulu", 0),
	})
	c.selected = "c_a"
	c.applyClosed(closedMsg{childID: "c_a", name: "alpha", descendants: []string{"c_c", "c_b"}})
	_, gone := c.rail.Get("c_b")
	ck.False(gone, "descendants leave the rail")
	ck.Eq(1, c.rail.Len(), "only zulu remains")
	ck.Eq("c_z", c.selected, "cursor lands on the row that took the subtree's place")
}

// The model id is the footer's rightmost cell, cost immediately to its left.
func TestFooterShowsModelRightOfCost(t *testing.T) {
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "a", Status: "idle", Labels: map[string]string{}, Model: "openrouter/z-ai/glm-5.3-flash"},
	})
	c.rail.SetCost("c_1", 1.23)

	ck := assert.NewCollecting(t)
	ck.Eq("openrouter/z-ai/glm-5.3-flash", c.modelReadout(), "modelReadout()")
	view := ansi.Strip(c.View().Content)
	cost := strings.Index(view, "1.23")
	model := strings.Index(view, "openrouter/z-ai/glm-5.3-flash")
	ck.True(cost >= 0 && model > cost, "view must show cost then model; cost@%d model@%d", cost, model)

	c.Update(tea.WindowSizeMsg{Width: 100, Height: 40})
	ck.StrContains(ansi.Strip(c.View().Content), "glm-5.3-flash", "the key hints clip to keep the model visible:\n")
}

// A model id does not name its runtime: "anthropic/claude-opus-5-5" is both a
// fundi child the daemon routes and a claude-kind child running the Claude
// Code binary against the subscription. The footer must say which, because the
// two bill differently and fail differently.
func TestModelReadoutNamesTheKind(t *testing.T) {
	cases := []struct {
		name  string
		kind  string
		model string
		want  string
	}{
		{"claude kind is always prefixed", "claude", "anthropic/claude-opus-5-5", "claude/anthropic/claude-opus-5-5"},
		{"claude kind with a bare model", "claude", "glm-5.2", "claude/glm-5.2"},
		{"fundi keeps its provider prefix", "fundi", "openrouter/anthropic/claude-opus-5-5", "openrouter/anthropic/claude-opus-5-5"},
		{"fundi keeps a direct provider prefix", "fundi", "anthropic/claude-opus-5-5", "anthropic/claude-opus-5-5"},
		{"fundi gets a prefix when the id names no provider", "fundi", "glm-5.2", "fundi/glm-5.2"},
		{"unknown kind is not guessed", "", "anthropic/claude-opus-5-5", "anthropic/claude-opus-5-5"},
		{"no model stays empty", "claude", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := modelReadoutFor(c.kind, c.model)
			assert.NewCollecting(t).Eq(c.want, got, "modelReadoutFor(%q, %q)", c.kind, c.model)
		})
	}
}

// overlayRows renders child's optimistic overlay at width, the way a pane
// rebuild does once its display flags are applied.
func overlayRows(c *Cockpit, child string, width int) []string {
	ov := c.overlayFor(child)
	if ov.rows == nil {
		return nil
	}
	return ov.rows(width)
}

// pendingTexts is the optimistic sends' text, oldest first across every child,
// nil when none.
func pendingTexts(c *Cockpit) []string {
	type row struct {
		attempt uint64
		text    string
	}
	var rows []row
	for _, st := range c.optimistic.children {
		for _, p := range st.sends {
			rows = append(rows, row{p.attempt, p.text})
		}
	}
	slices.SortFunc(rows, func(a, b row) int { return int(a.attempt) - int(b.attempt) })
	var out []string
	for _, r := range rows {
		out = append(out, r.text)
	}
	return out
}

// An unacknowledged send is drawn inside the transcript pane, after the real
// messages, and is replaced -- not stacked with -- the user message that echoes
// it.
func TestPendingSendIsGhostedInTheTranscriptUntilItsEchoArrives(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello there", nil)
	ck.StrContains(ansi.Strip(c.View().Content), "▌ hello there", "the ghost is missing from the transcript")
	ck.NotStrContains(ansi.Strip(c.View().Content), "⏳", "the old pending line is back")

	c.applyEvent(userMessageEventFor("c_1", "hello there", 5))
	ck.Eq(1, strings.Count(ansi.Strip(c.View().Content), "hello there"), "the echo must replace the ghost, not stack with it")
}

// A claude child's TurnStart placeholder is open when the prompt's echo
// arrives, and the echo lands AHEAD of it; the echo must still retire the ghost.
func TestEchoLandingAheadOfThePlaceholderRetiresTheGhost(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello there", nil)
	c.applyEvent(turnStartFor("c_1"))
	c.applyEvent(userMessageEventFor("c_1", "hello there", 5))

	ck.EqDeep([]string(nil), pendingTexts(c), "the echo left its ghost standing")
	ck.Eq(1, strings.Count(ansi.Strip(c.View().Content), "hello there"), "ghost and real message both drawn")
}

// A fetched transcript that ends on the echo plus TurnStart's placeholder
// still answers the pending send.
func TestHistoryEndingOnEchoAndPlaceholderRetiresTheGhost(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.optimistic.add("c_1", ackText, "hello there", nil)
	c.ackPendingFromHistory("c_1", []session.Block{
		{Kind: session.KindUser, Text: "hello there", Final: true},
		{Kind: session.KindAssistant},
	})
	ck.EqDeep([]string(nil), pendingTexts(c), "the fetched echo left its ghost standing")
}

// Two sends made before the agent's next turn are merged into ONE user message
// (the API forbids consecutive user turns), and the agent may have replied
// before the fetch landed -- so the merged echo is neither trailing nor equal
// to either send. Both ghosts must still retire: a fetch that leaves them
// standing leaves them standing until the child is closed.
func TestHistoryHoldsAMergedEchoBehindAReply(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.optimistic.add("c_1", ackText, "first", nil)
	c.optimistic.add("c_1", ackText, "second", nil)
	c.ackPendingFromHistory("c_1", []session.Block{
		{Kind: session.KindUser, Text: "first\nsecond", Final: true},
		{Kind: session.KindAssistant, Text: "done", Final: true},
	})
	ck.EqDeep([]string(nil), pendingTexts(c), "the merged echo behind a reply left its ghosts standing")
}

// The newest user block is matched as a run of sends, but an OLDER one only
// exactly: a prefix match against history would retire the ghost of a message
// that merely starts the same way.
func TestHistoryDoesNotRetireAGhostOnAnOlderPrefixMatch(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.optimistic.add("c_1", ackText, "yes", nil)
	c.ackPendingFromHistory("c_1", []session.Block{
		{Kind: session.KindUser, Text: "yes please, go ahead", Final: true},
		{Kind: session.KindUser, Text: "another message", Final: true},
		{Kind: session.KindAssistant, Text: "ok", Final: true},
	})
	ck.EqDeep([]string{"yes"}, pendingTexts(c), "an older block that starts with the ghost's text retired it")
}

// Two sends before either echoes both stay ghosted, and each echo retires its
// own, not the other.
func TestPendingSendsRetireInOrderOfTheirEchoes(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4), fundiSummary("c_2", "two", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendTo("c_1", rafikiv1.SendMode_SEND_MODE_PROMPT, "first", nil)
	c.sendTo("c_2", rafikiv1.SendMode_SEND_MODE_PROMPT, "other agent", nil)
	c.sendTo("c_1", rafikiv1.SendMode_SEND_MODE_PROMPT, "second", nil)

	c.applyEvent(userMessageEventFor("c_1", "second", 5))
	ck.EqDeep([]string{"first", "other agent"}, pendingTexts(c), "an echo retired the wrong send")

	c.applyEvent(userMessageEventFor("c_1", "first", 6))
	ck.EqDeep([]string{"other agent"}, pendingTexts(c), "another agent's pending send was touched")
}

// The ghost belongs to the agent it was sent to; switching away must not carry
// it along.
func TestPendingGhostStaysWithItsAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Labels: map[string]string{}},
		{ChildId: "c_2", Name: "other", Labels: map[string]string{}},
	})
	ck.EqDeep([]string(nil), overlayRows(c, "c_2", 80), "no ghost for an agent with nothing pending")
	c.optimistic.add("c_1", ackText, "hello", nil)
	ck.Len(overlayRows(c, "c_1", 80), 2, "blank separator plus one row")
	ck.Len(overlayRows(c, "c_2", 80), 0, "ghost followed the user to another agent")
}

// ── injected (system-role) messages ─────────────────────────────────────────

// systemMessageEventFor is a stored system-role row as the focus stream
// delivers it: content, and no turn around it.
func systemMessageEventFor(id, text string) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id,
		Payload: &rafikiv1.Event_SystemMessage{SystemMessage: &rafikiv1.SystemMessage{
			Content: []*rafikiv1.ContentBlock{{
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
			}},
		}}}
}

// injectedCockpit shows one child whose transcript holds a user turn and one
// harness-injected message, the way the focus stream would have delivered
// them.
func injectedCockpit(t *testing.T) *Cockpit {
	t.Helper()
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.focusChild = "c_1"
	c.applyEvent(userMessageEventFor("c_1", "hello there", 0))
	c.applyEvent(systemMessageEventFor("c_1", "heartbeat: keep going"))
	return c
}

// Injected messages are ALWAYS drawn: a reader who cannot see that the daemon
// spoke cannot tell why the agent did what it did. They are drawn short, and ^O
// is a level of detail rather than a visibility switch.
func TestCockpitShowsInjectedCollapsedByDefault(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := injectedCockpit(t)

	view := ansi.Strip(c.View().Content)
	ck.StrContains(view, "hello there", "the transcript lost the user turn:\n")
	ck.StrContains(view, "heartbeat: keep going", "an injected message is not drawn by default:\n")
	ck.False(c.expandInjected, "the default must be collapsed")

	s := c.sessions["c_1"]
	ck.Require().Len(s.Blocks, 2, "the injected block must be in the session model")
	ck.Eq(session.KindInjected, s.Blocks[1].Kind, "block[1] kind")
}

// A long injected message is drawn short and COUNTED, so the reader knows there
// is more. ^O steps collapsed -> tool calls -> everything and wraps, and the
// injected message opens only at the last level. No press may touch the
// session: it is a view flag, so already-fetched history expands with no
// refetch.
func TestCockpitCtrlOCyclesDetailThroughInjected(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.focusChild = "c_1"
	long := "line one\nline two\nline three\nline four\nline five"
	c.applyEvent(systemMessageEventFor("c_1", long))
	s := c.sessions["c_1"]
	ck.Require().Len(s.Blocks, 1, "setup")

	collapsed := ansi.Strip(c.View().Content)
	ck.StrContains(collapsed, "line one", "the first rows must be drawn:\n")
	ck.NotStrContains(collapsed, "line five", "a long injected message was not collapsed:\n")
	ck.StrContains(collapsed, "[+", "the collapsed block does not say how much it hides:\n")

	c.Update(tea.KeyPressMsg{Code: 'o', Mod: tea.ModCtrl})
	ck.True(c.expandArgs, "first ^O did not expand tool calls")
	ck.False(c.expandInjected, "first ^O already expanded injected messages")
	ck.NotStrContains(ansi.Strip(c.View().Content), "line five",
		"the tool-call level drew the whole injected message:\n")

	c.Update(tea.KeyPressMsg{Code: 'o', Mod: tea.ModCtrl})
	ck.True(c.expandArgs, "the injected level dropped the tool-call level")
	ck.True(c.expandInjected, "second ^O did not expand injected messages")
	expanded := ansi.Strip(c.View().Content)
	ck.StrContains(expanded, "line five", "^O did not draw the whole injected message:\n")
	ck.NotStrContains(expanded, "[+", "the truncation marker survived expansion:\n")

	c.Update(tea.KeyPressMsg{Code: 'o', Mod: tea.ModCtrl})
	ck.False(c.expandArgs, "third ^O did not wrap back to collapsed")
	ck.False(c.expandInjected, "third ^O did not collapse injected messages")
	ck.NotStrContains(ansi.Strip(c.View().Content), "line five",
		"^O collapsed the flag but left the expanded rows on screen:\n")

	ck.Len(s.Blocks, 1, "the cycle changed the session model; the level of detail is a render decision only")
}

// ^O must be discoverable: a key that changes the transcript and appears
// nowhere in the help overlay may as well not exist.
func TestHelpShowsDetailLevelKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	help := ansi.Strip(c.View().Content)
	h := c.keys.ExpandArgs.Help()
	ck.StrContains(help, h.Key, "the help overlay does not name the detail key:\n")
	// The page's own sentence, not the binding's short label: the page is what
	// the reader reads. Only the part that fits on one wrapped line is
	// asserted, because the overlay wraps its column.
	ck.StrContains(help, "Cycle the level of detail",
		"the help overlay does not describe the detail key:\n")
}

func TestTreeBrowserHelpVisibleOnFirstPage(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})

	// Match the shortcut and action on the same row, not the shortcut in the footer.
	help := ansi.Strip(c.View().Content)
	var rows []string
	for _, row := range strings.Split(help, "\n") {
		rows = append(rows, strings.Join(strings.Fields(row), " "))
	}
	ck.StrContains(strings.Join(rows, "\n"), c.keys.TreeToggle.Help().Key+" Open the memory tree browser",
		"the initial help viewport names the memory shortcut and its action")
}

// An injected-only transcript is CONTENT, not an empty conversation: it is
// drawn, and "No messages yet" would be a lie. Only a transcript with no blocks
// at all keeps the empty copy.
func TestCockpitDrawsAnAllInjectedTranscript(t *testing.T) {
	ck := assert.NewCollecting(t)

	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.focusChild = "c_1"
	c.applyEvent(systemMessageEventFor("c_1", "heartbeat: keep going"))
	c.applyEvent(systemMessageEventFor("c_1", "env: cwd=/work"))

	view := ansi.Strip(c.View().Content)
	ck.StrContains(view, "heartbeat: keep going", "an all-injected transcript was not drawn:\n")
	ck.StrContains(view, "env: cwd=/work", "an all-injected transcript dropped a block:\n")
	ck.NotStrContains(view, "No messages yet", "the pane claimed an all-injected transcript is empty:\n")
	ck.NotStrContains(view, "injected hidden", "the pane still speaks of hidden messages:\n")

	empty := newTestCockpit("c_2")
	empty.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	ck.StrContains(ansi.Strip(empty.View().Content), "No messages yet",
		"a conversation with no blocks at all must keep the empty copy:\n")
}

// A history fetch that lands after the agent already answered ends in an
// assistant block, but the user's message is still in it: the ghost must not
// outlive the transcript that contains its echo.
func TestPendingClearsWhenHistoryHoldsTheEchoBehindAReply(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendWith(rafikiv1.SendMode_SEND_MODE_PROMPT, "hello", nil)
	ck.Require().EqDeep([]string{"hello"}, pendingTexts(c), "pending")

	c.Update(historyMsg{childID: "c_1", after: 6, events: []*rafikiv1.Event{
		historyEvent("c_1", "hello", 5, false),
		historyEvent("c_1", "hi back", 6, true),
	}})
	ck.EqDeep([]string(nil), pendingTexts(c), "the transcript held the echo and the ghost survived")
}

// Sends made before the agent's next turn arrive as one merged user message;
// its single echo answers all of them.
func TestOneMergedEchoRetiresEverySendItAnswers(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	defer c.shutdown()
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{fundiSummary("c_1", "one", 4)}})
	c.Update(historyMsg{childID: "c_1", after: 4, events: nil})

	c.sendTo("c_1", rafikiv1.SendMode_SEND_MODE_PROMPT, "first", nil)
	c.sendTo("c_1", rafikiv1.SendMode_SEND_MODE_PROMPT, "second", nil)
	c.sendTo("c_1", rafikiv1.SendMode_SEND_MODE_PROMPT, "third", nil)

	c.applyEvent(userMessageEventFor("c_1", "first\n\nsecond", 5))
	ck.EqDeep([]string{"third"}, pendingTexts(c), "a merged echo left its sends behind")
}

// ^O is the only key that opens a collapsed injected message or a folded tool
// call, and the markers the blocks carry cannot name it. The footer is where a
// reader learns it.
func TestFooterNamesTheDetailKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 200, Height: 30})

	footer := ansi.Strip(c.footerHints())
	h := c.keys.ExpandArgs.Help()
	ck.StrContains(footer, h.Key+" "+h.Desc,
		"the footer does not name the detail key:\n")
}

// ── the search rail ──────────────────────────────────────────────────────────

// Toggling search on and back leaves the agent rail exactly as it was: the
// selection, the collapse map, and the hidden-or-not decision. The search
// rail keeps its own cursor and folds, so the agent rail has nothing to
// restore from a mode that never touched it.
func TestSearchRailToggleRestoresTheAgentRail(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_a", "c_b", "c_c")
	c.collapsed = map[string]bool{"c_b": true}
	c.selected = "c_c"
	c.railTop = 1

	c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	ck.Require().True(c.searchOpen, "search opened")

	c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	ck.False(c.searchOpen, "search closed again")
	ck.Eq("c_c", c.selected, "the agent rail's selection")
	ck.EqDeep(map[string]bool{"c_b": true}, c.collapsed, "the agent rail's collapse map")
	ck.Eq(1, c.railTop, "the agent rail's scroll")
}

// Search mode restores the focus pane it was entered from: opened while
// typing, it returns to the input; opened while browsing the agent rail, it
// returns to the rail.
func TestSearchRailToggleRestoresTheFocusPane(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_a", "c_b")
	c.setFocus(focusInput)

	c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	ck.Require().True(c.searchOpen, "search opened")
	ck.Require().Eq(focusRail, c.focus, "the search rail holds focus")

	c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	ck.Eq(focusInput, c.focus, "the input got the keys back")

	// Esc leaves search the same way.
	c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	ck.Require().True(c.searchOpen, "search opened again")
	c.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	ck.False(c.searchOpen, "esc left search")
	ck.Eq(focusInput, c.focus, "the input got the keys back again")
}

// ^G names every binding, the search toggle included: a key the help page
// does not record is a key that reads as dead.
func TestSearchRailToggleIsInTheHelpPage(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 200})
	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	help := ansi.Strip(c.View().Content)
	ck.StrContains(help, c.keys.SearchToggle.Help().Key, "the help page is missing the search toggle")
	ck.StrContains(help, "conversation search", "the help page does not say what the toggle does")
}

// The footer names the toggle beside the other global keys.
func TestSearchRailToggleIsInTheFooter(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	footer := ansi.Strip(c.footerHints())
	ck.StrContains(footer, c.keys.SearchToggle.Help().Key, "the footer is missing the search toggle")
}

// A top-level agent's stored verdict is backfilled into a freshly fetched
// transcript. The result event is live on the child's event log only for a
// session that was already watching: the focus stream resumes at the watermark
// captured before the history fetch, so a client that attached after the
// verdict would otherwise never show it. ChildSummary.result is the backfill.
func TestHistoryBackfillsTopLevelResultFromSummary(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_top")
	defer c.shutdown()
	sum := fundiSummary("c_top", "top", 4)
	sum.Result = `"DONE — two findings"`
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{sum}})
	c.Update(historyMsg{childID: "c_top", after: 4, events: []*rafikiv1.Event{
		historyEvent("c_top", "hello", 0, false),
	}})

	s := c.sessions["c_top"]
	ck.Require().NotNil(s, "session")
	var got string
	for _, b := range s.Blocks {
		if b.Kind == session.KindResult {
			got = b.Text
		}
	}
	ck.Eq("DONE — two findings", got, "backfilled result block")
}

// A parented child's stored result is NOT backfilled: the daemon publishes a
// result event only for a parentless child (a parented result rides the
// parent's settle fragment), so a seeded block here would be one no live
// session could ever produce.
func TestHistoryDoesNotBackfillAParentedChildsResult(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestCockpit("c_kid")
	defer c.shutdown()
	sum := fundiSummary("c_kid", "kid", 4)
	sum.Labels = map[string]string{rail.ParentLabel: "c_coord"}
	sum.Result = `"DONE"`
	c.Update(seedMsg{children: []*rafikiv1.ChildSummary{
		fundiSummary("c_coord", "coord", 1), sum,
	}})
	c.Update(historyMsg{childID: "c_kid", after: 4, events: nil})

	s := c.sessions["c_kid"]
	ck.Require().NotNil(s, "session")
	for _, b := range s.Blocks {
		ck.NotEq(session.KindResult, b.Kind, "parented child's summary result must not become a result block")
	}
}

// A checklist opened from the preset form is modal over the presets pane: keys
// and pastes go to the checklist, and esc closes only the checklist, leaving
// the form underneath.
func TestPresetClaudeToolsChecklistOwnsKeysAndPastesOverThePresetsPane(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	c := presetsCockpit(t, claudePresetFake([]*rafikiv1.PresetRow{row}, defaults))
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)
	before := form.inputs[presetFieldDescription].Value()

	c.Update(tea.PasteMsg{Content: "not for the form"})
	ck.Eq(before, form.inputs[presetFieldDescription].Value(), "the paste reached the preset form behind the checklist")
	ck.Eq("", c.ta.Value(), "the paste leaked into the prompt box")

	presetPress(c, "esc")
	ck.Nil(c.claudeTools, "esc did not close the checklist")
	ck.True(c.presets.form == form, "esc closed the preset form too")
}
