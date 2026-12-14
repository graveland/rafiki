package main

import (
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/protocol"
)

// displayFacts is the one derived-value input set for a child's operator
// display state. Every field is either the child's own status or a fact about
// outstanding work; computeDisplayState folds them into a single
// (DisplayState, WaitingOn) pair.
type displayFacts struct {
	Status   protocol.Status
	TopLevel bool // no parent
	// OpenQuestion reports that the child has at least one OPEN question
	// waiting on the operator, and QuestionTitle is the newest such question's
	// title. Both come from the question record (questions.Store.
	// HasOpenOperatorTurn), never from a per-child string: a question is a
	// record the operator opens, and an edit or an answer is visible here the
	// moment it commits.
	OpenQuestion    bool
	QuestionTitle   string
	LastTurnError   string
	CompactionError string
	// RateLimitResumeAt is the fire instant of an armed claude rate-limit
	// auto-resume (the child row's rateLimitResumeLabel); zero when none is
	// owed. It outranks LastTurnError: the 429 that set the error is the very
	// thing the resume will retry, so the child is waiting, not failed.
	RateLimitResumeAt time.Time
	BudgetHalted      bool
	PendingEvents     bool // news queued in the event buffer, not yet delivered
	OpenSchedules     int
	RunningJobs       int
	LiveDescendants   int
}

// computeDisplayState folds a child's facts into one display value. The rules
// are applied IN ORDER; the first match returns:
//
//  1. exited: the process is gone.
//  2. not idle: every other status means the child is doing something. This
//     covers every working status, spawning, shutting_down, and any
//     unrecognised or empty status; the test is "not idle and not exited",
//     not a membership check, so a new status never silently reads as idle.
//  3. idle: the child is settled, and what (if anything) it waits on is
//     decided by precedence operator > question > rate-limit resume (schedule)
//     > failed > children > events > job > schedule > idle.
//
// A budget halt stays waiting_on=operator and never becomes a question: the
// halt is the reason no further work happens, so it outranks a question the
// child asked before it.
//
// It always returns a non-empty DisplayState; DisplayState("") is never
// returned. WaitingOn is non-empty exactly when the state is DisplayWaiting.
func computeDisplayState(f displayFacts) (protocol.DisplayState, protocol.WaitingOn) {
	if f.CompactionError != "" {
		return protocol.DisplayFailed, ""
	}
	if f.Status == protocol.StatusExited {
		return protocol.DisplayExited, ""
	}
	if f.Status != protocol.StatusIdle {
		return protocol.DisplayWorking, ""
	}
	if f.TopLevel && f.BudgetHalted {
		return protocol.DisplayWaiting, protocol.WaitingOnOperator
	}
	if f.TopLevel && f.OpenQuestion {
		return protocol.DisplayWaiting, protocol.WaitingOnQuestion
	}
	if !f.RateLimitResumeAt.IsZero() {
		return protocol.DisplayWaiting, protocol.WaitingOnSchedule
	}
	if f.LastTurnError != "" {
		return protocol.DisplayFailed, ""
	}
	if f.LiveDescendants > 0 {
		return protocol.DisplayWaiting, protocol.WaitingOnChildren
	}
	if f.PendingEvents {
		return protocol.DisplayWaiting, protocol.WaitingOnEvents
	}
	if f.RunningJobs > 0 {
		return protocol.DisplayWaiting, protocol.WaitingOnJob
	}
	if f.OpenSchedules > 0 {
		return protocol.DisplayWaiting, protocol.WaitingOnSchedule
	}
	return protocol.DisplayIdle, ""
}

// displayMessage is the human-facing one-liner for a computed display state,
// or "" when there is nothing useful to say (idle, working, exited).
//
// A question shows the newest open question's title; a budget halt shows the
// fixed sentence and nothing else (the halt is why the child is not working, so
// a question title there would read as the reason). A rate-limit resume names
// its fire instant (UTC, because the daemon's zone is arbitrary); a failure
// message is the last turn's error. Every message is one line: the first line is
// taken, trimmed, and truncated to 200 runes.
func displayMessage(f displayFacts, ds protocol.DisplayState, on protocol.WaitingOn) string {
	if f.CompactionError != "" {
		return "compaction failed: " + f.CompactionError
	}
	switch ds {
	case protocol.DisplayWaiting:
		if on == protocol.WaitingOnOperator && f.BudgetHalted {
			return "over budget: raise the cap to continue"
		}
		if on == protocol.WaitingOnQuestion {
			return firstLineTruncated(f.QuestionTitle)
		}
		if on == protocol.WaitingOnSchedule && !f.RateLimitResumeAt.IsZero() {
			return "rate limited (HTTP 429); auto-resume at " + f.RateLimitResumeAt.UTC().Format(time.RFC3339)
		}
	case protocol.DisplayFailed:
		if f.LastTurnError != "" {
			return firstLineTruncated(f.LastTurnError)
		}
	}
	return ""
}

// firstLineTruncated returns s up to its first newline, trimmed of surrounding
// whitespace and truncated to 200 runes.
func firstLineTruncated(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	s = strings.TrimSpace(s)
	const max = 200
	if runes := []rune(s); len(runes) > max {
		return string(runes[:max])
	}
	return s
}
