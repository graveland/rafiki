// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"reflect"
	"strings"
	"testing"

	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// TestNoGlobalBindingStealsATextareaKey is this chunk's most important test.
//
// handleKey ends by forwarding unmatched keys to the textarea, so any key bound
// GLOBALLY is a key you can no longer type. bubbles/v2/textarea's DefaultKeyMap
// is emacs-heavy and claims pgup, pgdown, shift+up, shift+down, ctrl+n, ctrl+p,
// ctrl+f, ctrl+u, ctrl+k, ctrl+a, ctrl+e and more. Every scroll key the first
// design proposed collided with one, which is why the focus ring exists.
//
// ctrl+b, ctrl+g and ctrl+d are grandfathered: the cockpit already took them
// before this chunk and the design accepts the loss.
func TestNoGlobalBindingStealsATextareaKey(t *testing.T) {
	got := defaultKeyMap().globalConflicts()
	assert.NewCollecting(t).LessOrEqual(0, len(got), "global bindings steal textarea keys: %s", strings.Join(got, ", "))
}

// TestCtrlAReachesTheTextarea pins that ToggleRail moved off ctrl+a: it used
// to be the rail toggle, which stole the textarea's line-start binding —
// ctrl+a is now unclaimed by any global, so it reaches the textarea like any
// other unbound emacs key.
func TestCtrlAReachesTheTextarea(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, s := range defaultKeyMap().ToggleRail.Keys() {
		c.Require().NotEq("ctrl+a", s, "ToggleRail must not bind ctrl+a — it belongs to the textarea's line-start")
	}
	c.False(grandfathered["ctrl+a"], "ctrl+a should not be grandfathered: nothing global claims it anymore")
}

// TestDefaultKeyMapBindsWhatTheFooterClaims keeps the advertised keys and the
// real ones from drifting — they are separate hand-maintained strings today.
func TestDefaultKeyMapBindsWhatTheFooterClaims(t *testing.T) {
	k := defaultKeyMap()
	for _, tc := range []struct {
		name string
		want string
		b    interface{ Keys() []string }
	}{
		{"quit", "ctrl+c", k.Quit},
		{"nextPane", "tab", k.NextPane},
		{"prevPane", "shift+tab", k.PrevPane},
		{"nextAttention", "ctrl+n", k.NextAttention},
		{"prevAttention", "ctrl+p", k.PrevAttention},
		{"clearAll", "ctrl+\\", k.ClearAll},
		{"expandArgs", "ctrl+o", k.ExpandArgs},
		{"toggleRail", "ctrl+r", k.ToggleRail},
		{"toggleRail", "ctrl+b", k.ToggleRail},
		{"help", "ctrl+g", k.Help},
		{"send", "enter", k.Send},
		{"queue", "alt+enter", k.Queue},
		{"questions", "ctrl+q", k.QuestionsToggle},
		{"abort", "ctrl+x", k.Abort},
		{"markRead", "a", k.MarkRead},
		{"markAllRead", "A", k.MarkAllRead},
		{"endAgent", "x", k.EndAgent},
		{"closeAllExited", "X", k.CloseAllExited},
	} {
		found := false
		for _, key := range tc.b.Keys() {
			if key == tc.want {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: %q not among %v", tc.name, tc.want, tc.b.Keys())
		}
	}
}

// TestCtrlQBelongsToTheQuestionsOverlay pins the whole key's ownership: the
// cockpit claims it exactly once, on the questions toggle, and nothing else
// does. Queue moved to ⌥⏎ to free it, so a leftover queue binding, or any other
// global, would swallow the key before the overlay sees it.
//
// It walks every surface a keystroke can be claimed by: the cockpit keymap, the
// live input textarea's keymap (so a per-mode override is caught too) and
// bubbles' default textarea keymap, which every other textarea in this package
// installs. A future mode that grows its own binding struct is not covered, so
// add it to this walk with the mode.
func TestCtrlQBelongsToTheQuestionsOverlay(t *testing.T) {
	c := newTestCockpit("c_a")
	ck := assert.NewCollecting(t)

	k := defaultKeyMap()
	ck.EqDeep([]string{"ctrl+q"}, k.QuestionsToggle.Keys(), "the questions overlay is ^Q")
	for name, b := range map[string]key.Binding{
		"Queue": k.Queue, "Send": k.Send, "Help": k.Help,
		"TreeToggle": k.TreeToggle, "SearchToggle": k.SearchToggle,
	} {
		for _, s := range b.Keys() {
			ck.NotEq("ctrl+q", s, "%s must not claim the questions key", name)
		}
	}
	claims := 0
	for i := 0; i < reflect.ValueOf(k).NumField(); i++ {
		for _, s := range reflect.ValueOf(k).Field(i).Interface().(key.Binding).Keys() {
			if s == "ctrl+q" {
				claims++
			}
		}
	}
	ck.Eq(1, claims, "exactly one cockpit binding claims ctrl+q")

	// A textarea that claimed it would make ^Q a character you cannot type in
	// the prompt, and the cockpit global could not save it.
	for _, surface := range []struct {
		name string
		v    reflect.Value
	}{
		{"input textarea keymap", reflect.ValueOf(c.ta.KeyMap)},
		{"default textarea keymap", reflect.ValueOf(textarea.DefaultKeyMap())},
	} {
		assertNoCtrlQ(t, surface.name, surface.v)
	}
}

// assertNoCtrlQ walks every key.Binding field of a keymap struct and fails if
// any of them claims ctrl+q.
func assertNoCtrlQ(t *testing.T, surface string, v reflect.Value) {
	t.Helper()
	ck := assert.NewCollecting(t)
	for i := 0; i < v.NumField(); i++ {
		b, ok := v.Field(i).Interface().(key.Binding)
		ck.Require().True(ok, "%s: %s is not a key.Binding", surface, v.Type().Field(i).Name)
		for _, s := range b.Keys() {
			ck.NotEq("ctrl+q", s, "%s: %s claims ctrl+q", surface, v.Type().Field(i).Name)
		}
	}
}

// ── focus ring ───────────────────────────────────────────────────────────────

// TestCyclePaneSkipsHiddenRail: the ring must never focus something invisible.
// ctrl+b hides the rail, and a focus you cannot see is a cockpit you appear to
// be stuck in — keys stop doing what you expect and nothing on screen says why.
// With the rail hidden the ring has one stop, so ⇥ leaves focus alone.
func TestCyclePaneSkipsHiddenRail(t *testing.T) {
	c := newTestCockpit("c_a")
	c.focus = focusInput
	c.railHidden = true

	c.cyclePane(+1)

	assert.NewCollecting(t).Eq(focusInput, c.focus, "focus")
}

// The ring is a two-stop toggle: the transcript pane is gone, because the input
// pane scrolls directly and the third stop cost a press on every agent switch.
//
// Seeded with TWO agents on purpose: the rail is in the ring only while it is
// drawn (railVisible), and below two rows that takes a peek — the old test
// cycled onto an empty rail nobody could see, the exact trap railVisible
// exists to close.
func TestCyclePaneTogglesInputAndRail(t *testing.T) {
	ck := assert.NewAborting(t)
	c := railWith(t, "c_a", "c_b")
	c.focus = focusInput

	c.cyclePane(+1)
	ck.Eq(focusRail, c.focus, "after one tab: focus")
	c.cyclePane(+1)
	ck.Eq(focusInput, c.focus, "after two tabs: focus")
}

func TestCyclePaneBackwards(t *testing.T) {
	c := railWith(t, "c_a", "c_b")
	c.focus = focusInput

	c.cyclePane(-1)

	assert.NewCollecting(t).Eq(focusRail, c.focus, "shift+tab from input: focus")
}

// TestHidingTheRailWhileItHasFocusReleasesIt: ctrl+b is global, so it can fire
// while the rail holds focus. Leaving focus on a hidden pane is the trap.
func TestHidingTheRailWhileItHasFocusReleasesIt(t *testing.T) {
	c := newTestCockpit("c_a")
	c.focus = focusRail
	c.railHidden = true

	c.cyclePane(0)

	assert.NewCollecting(t).NotEq(focusRail, c.focus, "focus stayed on the hidden rail")
}

// ^E is the obvious mnemonic for expand and is NOT available: bubbles'
// textarea binds it to end-of-line. ^O is free and matches other agent TUIs.
func TestExpandArgsBindingIsFree(t *testing.T) {
	for _, k := range defaultKeyMap().ExpandArgs.Keys() {
		assert.NewCollecting(t).False(textareaKeys[k] && !grandfathered[k], "ExpandArgs binds %q, which the textarea already owns", k)
	}
}

// The lifecycle keys are BARE LETTERS, which is only safe because they live in
// the agents pane — the rail swallows every unmatched key, so nothing there is
// being typed into. Promoting either to a global would make it a character you
// can no longer type in the prompt, which is the exact failure globalConflicts
// exists to catch and would not catch here: the conflict is with ordinary text,
// not with a textarea binding.
func TestLifecycleKeysStayRailLocal(t *testing.T) {
	k := defaultKeyMap()
	globals := map[string]key.Binding{
		"Quit": k.Quit, "NextPane": k.NextPane, "PrevPane": k.PrevPane,
		"NextAttention": k.NextAttention, "PrevAttention": k.PrevAttention,
		"HopPrev": k.HopPrev, "HopNext": k.HopNext,
		"ToggleRail": k.ToggleRail, "Help": k.Help,
		"ExpandArgs": k.ExpandArgs, "ToggleImages": k.ToggleImages,
		"SearchToggle": k.SearchToggle,
		"TreeToggle":   k.TreeToggle,
		"Redraw":       k.Redraw, "Abort": k.Abort,
	}
	rail := map[string]bool{}
	for _, s := range k.NewAgent.Keys() {
		rail[s] = true
	}
	for _, s := range k.EndAgent.Keys() {
		rail[s] = true
	}
	for name, b := range globals {
		for _, s := range b.Keys() {
			assert.NewCollecting(t).False(rail[s], "global %s binds %q, which is a rail lifecycle key", name, s)
		}
	}
}

// `p` is a bare rail letter like `s`, which costs the prompt nothing: the rail
// swallows every unmatched key while it holds focus.
func TestPresetsPaneKeyIsABareRailLetter(t *testing.T) {
	ck := assert.NewCollecting(t)
	k := defaultKeyMap()
	ck.EqDeep([]string{"p"}, k.PresetsPane.Keys(), "the presets pane key")
	ck.Eq("p", k.PresetsPane.Help().Key, "the footer label")
	ck.Eq("presets", k.PresetsPane.Help().Desc, "the footer word")
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)})
	c.focus = focusRail
	c.handleKey(keyMsg("p"))
	ck.NotNil(c.presets, "p on the rail did not open the presets pane")
}

func TestTreeBrowserKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	k := defaultKeyMap()
	ck.EqDeep([]string{"ctrl+z"}, k.TreeToggle.Keys(), "memory toggle uses a free chord")
	ck.EqDeep([]string{"ctrl+t"}, k.ToggleTime.Keys(), "transcript timing keeps its chord")
	ck.Eq(0, len(k.globalConflicts()), "global bindings do not steal textarea keys")
	c := newTestCockpit("")
	ck.StrContains(strings.Join(c.helpLines(120), "\n"), "Open the memory tree browser", "help advertises the browser")
	ck.StrContains(strings.Join(c.helpLines(120), "\n"), "Open the questions", "help advertises the questions overlay")
}
