package tui

import (
	"strconv"
	"strings"

	"charm.land/bubbles/v2/key"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
)

// styleAskBanner is the standing question's look: reversed warning colours, so a
// pending question is the loudest thing on screen and cannot be mistaken for the
// grey status line it used to share with transient notices.
var styleAskBanner = lipgloss.NewStyle().
	Foreground(lipgloss.Color("0")).
	Background(lipgloss.Color("3")).
	Bold(true)

// askPrompt is the text of the question that currently owns the keyboard, or ""
// when none does. The resume, end and compact questions each own the next key
// outright, so while one is pending the screen must say so: a question shown
// only through setNotice vanished after quitConfirmWindow while its handler kept
// swallowing keys.
func (c *Cockpit) askPrompt() string {
	switch {
	case c.questionsAsk != nil:
		return questionsSwitchAskPrompt(c.questionsAsk)
	case c.compactAsk != nil:
		return compactAskPrompt(c.compactAsk)
	case c.endAsk != nil:
		return endAskPrompt(c.endAsk)
	case c.resumeAsk != nil:
		return resumeAskPrompt(c.resumeAsk)
	case c.confirmAsk != nil:
		return c.confirmAsk.promptText()
	}
	return ""
}

// resumeAskPrompt words the question for ask. It names the held message so it is
// plain that nothing was lost.
func resumeAskPrompt(ask *resumeAsk) string {
	held := "your message"
	if n := len([]rune(ask.text)); n > 0 {
		held += " (" + strconv.Itoa(n) + " characters)"
	}
	return ask.name + " has exited and " + held + " is held, not sent: " +
		resumeAskKey + " = resume it and send, any other key puts the message back in the input"
}

// askBannerLines is the question as full-width rows ready to draw above the
// input, wrapped rather than clipped because the answer keys sit at the end of
// the sentence. Nil when no question is pending.
func (c *Cockpit) askBannerLines() []string {
	p := c.askPrompt()
	if p == "" || c.width < 1 {
		return nil
	}
	rows := strings.Split(ansi.Wordwrap(" ? "+p, c.width-1, ""), "\n")
	out := make([]string, len(rows))
	for i, r := range rows {
		pad := max(c.width-ansi.StringWidth(r), 0)
		out[i] = styleAskBanner.Render(r + strings.Repeat(" ", pad))
	}
	return out
}

// questionBadge is the status line's question chip, "" when no question is
// the operator's to answer. It carries styleAskBanner -- the same reversed
// warning look as a standing question -- so "a decision is waiting on you"
// reads the same whether that question owns the keyboard or waits in the
// inbox.
func (c *Cockpit) questionBadge() string {
	label := c.questionStatus()
	if label == "" {
		return ""
	}
	return styleAskBanner.Render(" ‼ " + label + " ")
}

// confirmAsk is a yes/no question: the binding that raised it (or y) confirms,
// any other key cancels. It replaces a press-twice-within-a-window arm, whose
// prompt vanished with the window while the arm stayed live.
type confirmAsk struct {
	prompt  string
	confirm key.Binding
	run     func() tea.Cmd
}

func (a *confirmAsk) promptText() string {
	return a.prompt + ": " + a.confirm.Help().Key + " or y = yes, any other key cancels"
}

// answerConfirmAsk consumes the key that answers the pending confirmAsk.
func (c *Cockpit) answerConfirmAsk(msg tea.KeyPressMsg) tea.Cmd {
	ask := c.confirmAsk
	c.confirmAsk = nil
	if key.Matches(msg, ask.confirm) || msg.String() == "y" {
		return ask.run()
	}
	c.setNotice("cancelled")
	return nil
}

// statusStyle is the status line's colour: red while it holds a failure.
func (c *Cockpit) statusStyle() lipgloss.Style {
	if c.notice != "" && c.noticeAlert {
		return styleError.Bold(true)
	}
	return styleMeta
}
