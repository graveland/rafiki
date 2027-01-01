// SPDX-License-Identifier: Apache-2.0

package tui

import "charm.land/bubbles/v2/key"

// focusPane names the cockpit's three focusable regions. Which one holds focus
// decides what a keystroke means, which is the whole reason bindings are data
// rather than a switch on msg.String().
type focusPane int

// The ring is TWO stops, not three. A separate transcript pane existed to give
// the viewport its own keymap while a textarea held every plausible scroll key
// — but the input pane scrolls directly now (PgUp/PgDn/home/end outright, ↑/↓
// when the cursor cannot move), so the third stop bought nothing and cost a
// press on every agent switch, which is the move people make most.
const (
	focusInput focusPane = iota
	focusRail
)

func (p focusPane) String() string {
	switch p {
	case focusInput:
		return "input"
	case focusRail:
		return "agents"
	}
	return "?"
}

// keyMap holds every binding the cockpit owns.
//
// Bindings listed as GLOBAL are matched before the focused pane gets the key,
// so each one is a key the textarea can never receive. Keep that list short and
// keep globalConflicts passing.
type keyMap struct {
	// Global.
	Quit          key.Binding
	NextPane      key.Binding
	PrevPane      key.Binding
	NextAttention key.Binding
	PrevAttention key.Binding
	HopPrev       key.Binding
	HopNext       key.Binding
	ToggleRail    key.Binding
	Help          key.Binding
	ExpandArgs    key.Binding
	Redraw        key.Binding
	// ^Y is free: not in textareaKeys, and bound nowhere else in the cockpit.
	ToggleImages key.Binding
	// ToggleTime cycles how much timing the transcript shows (timeMode). ^T is
	// a textarea key (transpose), so like ^B/^G/^D it is grandfathered: you
	// cannot transpose a character while typing in the prompt.
	ToggleTime key.Binding
	Abort      key.Binding

	// SearchToggle switches the rail column between the agent list and the
	// conversation search. ^S is free: not in textareaKeys (the textarea has
	// no save binding), bound by no global, and the modals that use ^S for
	// their own filter panels own every key while they are up, so the two
	// never meet, the same coexistence ^R already has with the form.
	SearchToggle key.Binding
	TreeToggle   key.Binding
	// QuestionsToggle opens the operator's question inbox. ^Q is the mnemonic
	// ("questions") and it is free: not in textareaKeys, bound by nothing else
	// in the cockpit, and freed by moving Queue to ⌥⏎.
	QuestionsToggle key.Binding

	// Input pane.
	Send           key.Binding
	Queue          key.Binding
	Newline        key.Binding
	ClipboardPaste key.Binding

	// Input pane.
	ClearInput key.Binding
	ClearAll   key.Binding

	// Input pane: scroll the transcript without leaving the input.
	ScrollPageUp   key.Binding
	ScrollPageDown key.Binding
	ScrollLineUp   key.Binding
	ScrollLineDown key.Binding

	// Transcript pane.
	ScrollTop    key.Binding
	ScrollBottom key.Binding

	// Rail pane.
	SelectUp   key.Binding
	SelectDown key.Binding
	FoldLeft   key.Binding
	FoldRight  key.Binding
	Commit     key.Binding
	NewAgent   key.Binding
	EndAgent   key.Binding
	// CloseAllExited is the fleet-wide form of EndAgent's close outcome: it
	// finalizes every exited child in the daemon, not just one subtree.
	CloseAllExited key.Binding
	// Protect toggles the selected agent's protection from close.
	Protect    key.Binding
	Resume     key.Binding
	EditBudget key.Binding
	// EditSettings opens the settings modal for the selected agent. Like
	// EditBudget it is a bare rail letter: the rail swallows every unmatched
	// key while it has focus, so this costs the textarea nothing and needs no
	// textareaKeys collision check.
	EditSettings key.Binding
	// ContextPane opens the context breakdown for the selected agent. A
	// rail-local bare letter like EditSettings: the rail swallows every
	// unmatched key while it has focus, so this costs the textarea nothing.
	ContextPane key.Binding
	Rename      key.Binding
	Fork        key.Binding
	Tag         key.Binding
	// SecretsPane opens the secret-definitions pane. A rail-local bare letter
	// like the other management verbs: a global ctrl chord would be a
	// character you can no longer type in the prompt.
	SecretsPane key.Binding
	// PresetsPane opens the preset list. Same bare rail letter as SecretsPane:
	// the rail is where the cockpit keeps its verbs, and every free ctrl chord
	// is a character the prompt loses.
	PresetsPane key.Binding
	SwitchModel key.Binding
	MarkRead    key.Binding
	MarkAllRead key.Binding

	// Any pane: return to input.
	Escape key.Binding
}

func defaultKeyMap() keyMap {
	return keyMap{
		// Both spellings in the help text: the confirmation notice is built
		// from it, and naming only ^C after someone pressed ^D reads as the
		// cockpit having missed the key.
		Quit:     key.NewBinding(key.WithKeys("ctrl+c", "ctrl+d"), key.WithHelp("^C/^D", "quit")),
		NextPane: key.NewBinding(key.WithKeys("tab"), key.WithHelp("⇥", "next pane")),
		PrevPane: key.NewBinding(key.WithKeys("shift+tab"), key.WithHelp("⇧⇥", "prev pane")),
		// ^N/^P are textarea keys (cursor down/up) and are grandfathered:
		// ↑/↓ cover that movement, and the alt chords this replaced are not
		// delivered reliably (a macOS terminal sends Option+letter as a
		// composed character unless it is set to send Meta).
		NextAttention: key.NewBinding(key.WithKeys("ctrl+n", "ctrl+pgdown"), key.WithHelp("^N", "next needing you")),
		PrevAttention: key.NewBinding(key.WithKeys("ctrl+p", "ctrl+pgup"), key.WithHelp("^P", "prev needing you")),
		HopPrev:       key.NewBinding(key.WithKeys("ctrl+up"), key.WithHelp("^↑", "hop up")),
		HopNext:       key.NewBinding(key.WithKeys("ctrl+down"), key.WithHelp("^↓", "hop down")),
		// ^R for "rail". Used to be ^A ("agents"), which cost the textarea its
		// line-start key — home was already a scroll key, so ^A/^E were the
		// only way left to reach line-start/line-end while typing, and giving
		// up the more-used of the two turned out to cost more than expected.
		// ^R is free and reads fine once you know it's short for "rail". ^B
		// stays as an alias for muscle memory from the earlier binding;
		// alt+< and ctrl+home still reach the start of the input.
		ToggleRail: key.NewBinding(key.WithKeys("ctrl+r", "ctrl+b"), key.WithHelp("^R", "rail")),
		Help:       key.NewBinding(key.WithKeys("ctrl+g"), key.WithHelp("^G", "help")),
		// ^E would be the mnemonic and is taken: the textarea binds it to
		// end-of-line. ^O is free and is what other agent TUIs use.
		// ^O CYCLES the detail level: collapsed, then tool arguments in full,
		// then injected messages in full as well.
		ExpandArgs: key.NewBinding(key.WithKeys("ctrl+o"), key.WithHelp("^O", "detail level")),
		// ^L repaints. It is a safety net for output that bypasses slog and
		// lands on the alt screen, not the primary defence -- see the ring
		// handler in cmd/rafiki.
		Redraw: key.NewBinding(key.WithKeys("ctrl+l"), key.WithHelp("^L", "redraw")),
		// ^Y hides and shows image thumbnails; nothing on a terminal without
		// Kitty graphics support. ^Y is free: not in textareaKeys, and bound
		// nowhere else in the cockpit.
		ToggleImages: key.NewBinding(key.WithKeys("ctrl+y"), key.WithHelp("^Y", "images")),
		ToggleTime:   key.NewBinding(key.WithKeys("ctrl+t"), key.WithHelp("^T", "times")),
		// esc first: it is what muscle memory reaches for to stop a running
		// turn, and it is free in the input pane (the textarea ignores it,
		// and the other two panes match their own Escape before this).
		Abort: key.NewBinding(key.WithKeys("esc", "ctrl+x"), key.WithHelp("esc", "abort turn")),

		// ^S opens the conversation search over ListConversations; pressed
		// again (or esc) returns the agent rail exactly as it was. ^F would be
		// the mnemonic and is a textarea key (forward-char): a global there
		// would be one more character you can no longer type, which is the
		// trade the grandfathered keys already made and not one to repeat.
		SearchToggle: key.NewBinding(key.WithKeys("ctrl+s"), key.WithHelp("^S", "search")),
		TreeToggle:   key.NewBinding(key.WithKeys("ctrl+z"), key.WithHelp("^Z", "memory")),
		// ^Q for questions. Queue used to live here and moved to ⌥⏎ so the
		// mnemonic chord could come back: the operator answers questions far
		// more often than they queue, and Queue differs from ⏎ only for a fundi
		// child mid-turn.
		QuestionsToggle: key.NewBinding(key.WithKeys("ctrl+q"), key.WithHelp("^Q", "questions")),

		// ⏎ is a STEER, always: the daemon injects it into a turn that is
		// running and enqueues it as the next turn when none is
		// (fundi.HandleSteerWithAttachments), which is exactly "send, or steer
		// if busy". It used to send a PROMPT that sendModeFor upgraded from
		// the rail's cached status — a client-side guess with a window where a
		// stale "idle" parked the message until the turn ended. There is no
		// separate steer key for the same reason: the mode is chosen by the
		// key now, not inferred from state.
		Send: key.NewBinding(key.WithKeys("enter"), key.WithHelp("⏎", "send · steers if busy")),
		// ⌥⏎ queues instead: the message becomes the NEXT turn rather than
		// joining this one. Against an idle agent it is the same as ⏎, and
		// against a claude child it is the same too — a claude prompt and a
		// claude steer encode to one stdin user message
		// (ClaudeProvider.EncodeOutbound), so the distinction only exists for
		// a fundi child mid-turn.
		//
		// A terminal sends ⌥⏎ as ESC CR, which decodes as alt+enter when it
		// sends Option as Meta: iTerm2 does it with Profiles > Keys >
		// "Left Option key: Esc+", Terminal.app with "Use Option as Meta
		// key". Where Option is composed instead, ⌥⏎ arrives as a bare CR,
		// which is ⏎, and it SENDS -- unless the terminal speaks the Kitty
		// keyboard protocol, which reports the alt modifier on ⏎ whatever the
		// Option setting is.
		//
		// ⌃⏎ is the return-key spelling, and it is an ALIAS for the same
		// reason ⇧⏎ is only half a binding: a terminal must speak the Kitty
		// keyboard protocol (or xterm's modifyOtherKeys) before ⌃⏎ is
		// reportable at all, and where it is not, ⌃⏎ arrives as a bare CR
		// (SENDS) or an LF (which decodes as ^J, i.e. NEWLINE). Either key
		// queues where its terminal reports it; neither is portable, and that
		// is accepted: Queue differs from ⏎ only for a fundi child mid-turn.
		//
		// ^Q is not a queue key any more: it opens the questions overlay
		// (QuestionsToggle), which is why Queue had to move here.
		Queue: key.NewBinding(key.WithKeys("alt+enter", "ctrl+enter"), key.WithHelp("⌥⏎", "queue")),
		// The textarea's own InsertNewline is bound to enter and ctrl+m --
		// the SAME BYTE, and Send takes it -- so a send-on-⏎ input has no
		// newline key at all unless one is given to it explicitly.
		//
		// ^J is not a nicety. A terminal must speak the Kitty keyboard
		// protocol (bubbletea requests it, but plenty of terminals answer
		// nothing) before shift+enter is even reportable; where it is not,
		// the key arrives as a bare CR and SENDS -- the one outcome a newline
		// binding must never have. ^J is LF, distinct from ^M everywhere, and
		// is claimed by neither the textarea's keymap nor any cockpit global.
		Newline: key.NewBinding(key.WithKeys("shift+enter", "ctrl+j"), key.WithHelp("⇧⏎", "newline")),

		// ^V reads the system clipboard: image bytes stage as an attachment,
		// text falls through to the ordinary paste path. The reflex Claude
		// Code taught everyone, and the only way a clipboard IMAGE can reach
		// the box — a terminal's Cmd+V transmits text only, which is why
		// iTerm2 interposes its save-to-file dialog. Scoped to the input
		// pane: the spawn form's ^V (vision filter) keeps its own meaning,
		// the way ⏎ already means commit on the rail and send in the input.
		ClipboardPaste: key.NewBinding(key.WithKeys("ctrl+v"), key.WithHelp("^V", "paste image")),

		// ^U is the shell reflex for "kill the line", and the textarea binds it
		// to DeleteBeforeCursor already; this widens it to the whole line
		// whatever the column, and to the line above once the line is empty,
		// so repeating it unrolls the box. ^Z carries two conflicting reflexes
		// and both are wrong here: it is SUSPEND in a terminal, and UNDO in
		// every GUI editor — binding it to a destructive clear is precisely
		// backwards.
		ClearInput: key.NewBinding(key.WithKeys("ctrl+u"), key.WithHelp("^U", "kill line")),

		// Clearing everything in one stroke is the rarer wish, so it takes a
		// key off the letter row. ^\ is byte 0x1c: the terminal is in raw mode
		// while the cockpit runs, so it is delivered as a key rather than
		// raising SIGQUIT, and nothing in the textarea keymap claims it.
		ClearAll: key.NewBinding(key.WithKeys("ctrl+\\"), key.WithHelp("^\\", "clear all")),

		// Scrolling from the INPUT pane. Reaching the transcript should not
		// require leaving the box you type in: the whole point of reading back
		// is usually to decide what to type next.
		//
		// pgup/pgdown are taken outright. They are textarea keys, but a
		// three-line box has no pages, so paging it is meaningless and the
		// transcript is what the user meant. ↑/↓ are shared instead: the
		// textarea gets them first and only an ↑ the cursor CANNOT use — no
		// line above it — falls through to the transcript, which is how a
		// shell's history key behaves and costs a multi-line prompt nothing.
		ScrollPageUp:   key.NewBinding(key.WithKeys("pgup"), key.WithHelp("PgUp", "scroll")),
		ScrollPageDown: key.NewBinding(key.WithKeys("pgdown"), key.WithHelp("PgDn", "scroll")),
		ScrollLineUp:   key.NewBinding(key.WithKeys("up"), key.WithHelp("↑", "scroll")),
		ScrollLineDown: key.NewBinding(key.WithKeys("down"), key.WithHelp("↓", "scroll")),

		ScrollTop:    key.NewBinding(key.WithKeys("home"), key.WithHelp("home", "top")),
		ScrollBottom: key.NewBinding(key.WithKeys("end"), key.WithHelp("end", "bottom")),

		SelectUp:   key.NewBinding(key.WithKeys("up"), key.WithHelp("↑", "up")),
		SelectDown: key.NewBinding(key.WithKeys("down"), key.WithHelp("↓", "down")),
		FoldLeft:   key.NewBinding(key.WithKeys("left"), key.WithHelp("←", "fold/parent")),
		FoldRight:  key.NewBinding(key.WithKeys("right"), key.WithHelp("→", "unfold")),
		Commit:     key.NewBinding(key.WithKeys("enter"), key.WithHelp("⏎", "open")),
		// Bare letters, and they cost the textarea NOTHING: the rail swallows
		// every unmatched key, so these live entirely inside a pane where no
		// text is being entered. That is the whole reason agent-level verbs
		// belong here rather than on a global chord -- ctrl+n is a textarea key
		// (cursor down), and every other free ctrl key would have to be
		// grandfathered into a key you can no longer type.
		NewAgent: key.NewBinding(key.WithKeys("n"), key.WithHelp("n", "new")),
		// One key for three outcomes, because they are the same intent at
		// different stages: stop a live child, force one that will not stop,
		// close one that already exited. Each is confirmed by a repeat.
		EndAgent: key.NewBinding(key.WithKeys("x"), key.WithHelp("x", "stop/close")),
		// Capital X is the fleet-wide sweep, the same lowercase-for-one,
		// capital-for-the-heavier-action shape as A (mark all read), R
		// (rename) and M (switch model): close every exited child, whichever
		// subtree it hangs under. Confirmed like x, because it is bulk and
		// irreversible.
		CloseAllExited: key.NewBinding(key.WithKeys("X"), key.WithHelp("X", "close all exited")),
		// l for lock. One key both ways, because the row shows the state.
		Protect: key.NewBinding(key.WithKeys("l"), key.WithHelp("l", "protect")),
		// Resume restarts an exited row; on a live one it only says so.
		Resume: key.NewBinding(key.WithKeys("r"), key.WithHelp("r", "resume")),
		// Bare letter, exactly like NewAgent/EndAgent: the rail swallows
		// every unmatched key while it has focus, so this costs the textarea
		// nothing and needs no textareaKeys collision check.
		EditBudget: key.NewBinding(key.WithKeys("b"), key.WithHelp("b", "budget")),
		// Bare rail letter, same reason as EditBudget: the rail swallows every
		// unmatched key while it holds focus, so this costs the textarea
		// nothing and needs no textareaKeys collision check.
		EditSettings: key.NewBinding(key.WithKeys("e"), key.WithHelp("e", "settings")),
		// c for context: the rail swallows every unmatched key while it holds
		// focus, so this costs the textarea nothing and needs no textareaKeys
		// collision check.
		ContextPane: key.NewBinding(key.WithKeys("c"), key.WithHelp("c", "context")),

		// Capital R: lowercase r is Resume.
		Rename: key.NewBinding(key.WithKeys("R"), key.WithHelp("R", "rename")),
		// Fork opens the create form pointed at the selected child's history:
		// the new conversation borrows everything up to the fork point, and
		// both conversations keep running. A borrowed history that will not fit
		// the destination model's window is not forked until the question it
		// raises is answered — compacting on the source's model first, or not.
		Fork: key.NewBinding(key.WithKeys("f"), key.WithHelp("f", "fork")),
		// Tag pins a named, forkable handle to the child's last completed
		// turn (`rafiki create --from-tag` resolves it later).
		Tag: key.NewBinding(key.WithKeys("t"), key.WithHelp("t", "tag")),
		// s for secrets: the definitions list is owner-wide rather than
		// per-agent, but the rail is the only pane where a bare letter costs
		// nothing, and every free ctrl chord is a character the prompt loses.
		SecretsPane: key.NewBinding(key.WithKeys("s"), key.WithHelp("s", "secrets")),
		// p for presets: like s, an owner-wide list rather than a per-agent
		// verb, and free on the rail today.
		PresetsPane: key.NewBinding(key.WithKeys("p"), key.WithHelp("p", "presets")),
		// Capital M, like capital R: the switch CLOSES the old conversation
		// once the fork lands, so it carries the heavier capitals. Lowercase
		// letters are the read-only rail actions. Like f, an over-window
		// history asks before it compacts.
		SwitchModel: key.NewBinding(key.WithKeys("M"), key.WithHelp("M", "switch model")),
		// a acknowledges: it clears the selected agent's badge and every
		// descendant's without opening anything. Lowercase like the other rail
		// verbs, and it costs the textarea nothing because the rail swallows
		// every unmatched key while it holds focus.
		MarkRead: key.NewBinding(key.WithKeys("a"), key.WithHelp("a", "mark read")),
		// Capital A is the whole fleet, the bulk form of the same verb -- the
		// same lowercase-for-one, capital-for-the-heavier-action shape as R
		// (rename) and M (switch model).
		MarkAllRead: key.NewBinding(key.WithKeys("A"), key.WithHelp("A", "mark all read")),

		Escape: key.NewBinding(key.WithKeys("esc"), key.WithHelp("esc", "back to input")),
	}
}

// textareaKeys is bubbles/v2/textarea's DefaultKeyMap, flattened. Duplicated
// here on purpose: nothing in either library exports it as a set, and a global
// binding that collides with one of these silently stops you typing that
// character. Re-check this list when bubbles is upgraded.
var textareaKeys = map[string]bool{
	"right": true, "ctrl+f": true, "left": true, "ctrl+b": true,
	"alt+right": true, "ctrl+right": true, "alt+f": true,
	"alt+left": true, "ctrl+left": true, "alt+b": true,
	"down": true, "ctrl+n": true, "up": true, "ctrl+p": true,
	"alt+backspace": true, "ctrl+w": true, "ctrl+backspace": true,
	"alt+delete": true, "alt+d": true, "ctrl+delete": true,
	"ctrl+k": true, "ctrl+u": true, "enter": true, "ctrl+m": true,
	"backspace": true, "ctrl+h": true, "delete": true, "ctrl+d": true,
	"home": true, "ctrl+a": true, "end": true, "ctrl+e": true,
	"pgup": true, "pgdown": true, "ctrl+v": true,
	"alt+<": true, "ctrl+home": true, "alt+>": true, "ctrl+end": true,
	"alt+c": true, "alt+l": true, "alt+u": true, "ctrl+t": true,
	"shift+right": true, "shift+left": true,
	"ctrl+shift+right": true, "alt+shift+right": true, "alt+shift+f": true,
	"ctrl+shift+left": true, "alt+shift+left": true, "alt+shift+b": true,
	"shift+up": true, "shift+down": true, "ctrl+g": true, "ctrl+shift+c": true,
}

// grandfathered are textarea keys the cockpit takes anyway. ctrl+b (rail) and
// ctrl+g (help) must stay reachable from every pane, ctrl+d quits, and
// ctrl+n/ctrl+p hop between agents needing you. The design accepts that you
// cannot use them while typing.
// ctrl+a is deliberately NOT here: it used to be ToggleRail's primary
// binding, and now that ToggleRail moved to ctrl+r, ctrl+a reaches the
// textarea's line-start like every other unclaimed emacs key should.
var grandfathered = map[string]bool{
	"ctrl+b": true, "ctrl+g": true, "ctrl+d": true,
	// ^N/^P are cursor down/up in the textarea; ↑/↓ do the same job, and a
	// hop to the next agent needing you must work from the input pane.
	"ctrl+n": true, "ctrl+p": true,
	// ^T cycles the transcript's timing display. It IS a textarea key
	// (transpose-character-backward); transposing mid-prompt is the rarer
	// need. Same trade as ^B/^G/^D.
	"ctrl+t": true,
	// Scroll keys the input pane claims outright. pgup/pgdown page a
	// three-line box, which is meaningless; home/end are line-start/line-end,
	// which ^A gave up anyway and alt+</ctrl+home still provide.
	"home": true, "end": true, "pgup": true, "pgdown": true,
}

// globalConflicts returns the names of global bindings that steal a textarea
// key, ignoring the grandfathered ones. It must return empty.
func (k keyMap) globalConflicts() []string {
	globals := map[string]key.Binding{
		"Quit": k.Quit, "NextPane": k.NextPane, "PrevPane": k.PrevPane,
		"NextAttention": k.NextAttention, "PrevAttention": k.PrevAttention,
		"HopPrev": k.HopPrev, "HopNext": k.HopNext,
		"ToggleRail": k.ToggleRail, "Help": k.Help,
		"ExpandArgs": k.ExpandArgs, "ToggleImages": k.ToggleImages,
		"ToggleTime":      k.ToggleTime,
		"SearchToggle":    k.SearchToggle,
		"TreeToggle":      k.TreeToggle,
		"QuestionsToggle": k.QuestionsToggle,
		"Redraw":          k.Redraw, "Abort": k.Abort,
	}
	var out []string
	for name, b := range globals {
		for _, s := range b.Keys() {
			if textareaKeys[s] && !grandfathered[s] {
				out = append(out, name+" ("+s+")")
			}
		}
	}
	return out
}
