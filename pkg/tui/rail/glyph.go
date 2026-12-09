// SPDX-License-Identifier: Apache-2.0

package rail

// spinnerFrames is the shared "something is happening" animation -- one
// braille-dot cycle used for every working status. The rail's AnimatedGlyph
// and the transcript's tail indicator (pkg/tui) both index into it with the
// same tick counter, so the two spinners move in lock-step.
var spinnerFrames = [...]string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

// SpinnerFrame returns the animation frame for tick.
func SpinnerFrame(tick int) string {
	return spinnerFrames[tick%len(spinnerFrames)]
}

// AnimatedGlyph is Glyph, except a working row (Working(n.Status)) cycles
// through SpinnerFrame instead of sitting on its static icon. Exited and
// retrying rows never spin -- Glyph's own precedence (exit beats status, retry
// beats a live status) already decided those are not "making progress" glyphs.
//
// This is deliberately a SEPARATE function from Glyph: Glyph stays exactly
// what railWidthFor measures, so the glyph column's width is fixed regardless
// of animation state and never triggers a rail-width recalculation.
func AnimatedGlyph(n Node, tick int) string {
	if !n.Exited && !n.Retrying && Working(n.Status) {
		return SpinnerFrame(tick)
	}
	return Glyph(n)
}

// Glyph is the activity indicator for one row: what this agent is doing right
// now. It is NOT attention -- a working agent shows a glyph and no badge.
//
// Exit wins over status, and retry wins over both live statuses, because an
// agent stuck retrying sits at "streaming" and is otherwise indistinguishable
// from one making progress.
func Glyph(n Node) string {
	if n.Exited {
		if n.ExitCode != nil && *n.ExitCode == 0 {
			return "✓"
		}
		// Absent is not success: a signalled child has no exit code at all,
		// which is why ChildExited.exit_code is optional.
		return "✗"
	}
	if n.Retrying {
		return "⟳"
	}
	switch n.Status {
	case "spawning":
		return "◌"
	case "idle":
		// An idle row's glyph follows the DISPLAY state, not just the machine
		// status: "idle" is the machine's "not mid-turn", while the display
		// state says whether that idleness is worth a human's attention.
		switch {
		case n.DisplayState == "failed":
			// The same error mark the rail uses for a nonzero exit -- a failed
			// turn and a failed process are both "something went wrong".
			return "✗"
		case n.DisplayState == "waiting" && n.WaitingOn == "operator":
			// A child blocked on the operator reuses blocked_ui's glyph: it is
			// the same fact (a human must act) under the display vocabulary.
			return "‼"
		case n.DisplayState == "waiting":
			// Waiting on a job, a schedule, children or queued events: a
			// static "w", distinct from spawning's ◌ and never animated.
			return "ω"
		}
		return "○"
	case "streaming":
		return "◐"
	case "tool_running":
		return "⚒"
	case "compacting":
		return "⊛"
	case "maintenance":
		return "⊖"
	case "batch_wait":
		// U+29D6, single column. Not ⏳/⌛: those are double-width, and ⏳
		// already means "message pending delivery".
		return "⧖"
	case "blocked_ui":
		return "‼"
	case "shutting_down":
		return "◇"
	case "running":
		// A script child's steady state: the process is alive and (probably)
		// producing output. U+25B6, single column, distinct from every other
		// arm; AnimatedGlyph spins it anyway because Working("running") is
		// true — a run IS progress, and a static arrow cannot say "still
		// going".
		return "▶"
	case "exited":
		return "✗"
	default:
		// protocol.Status is a closed set of ten, but it is a STRING on the
		// wire so a newer daemon can add one without every client being
		// regenerated. An unknown value must render something rather than
		// leaving a hole in the rail.
		return "·"
	}
}
