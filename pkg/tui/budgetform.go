// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"fmt"
	"strconv"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"

	"go.graveland.dev/rafiki/pkg/clientstate"
	"go.graveland.dev/rafiki/pkg/costfmt"
)

// budgetForm is the modal shown by `b` on the agents pane: two fields setting
// one child's max-cost cap and live-agent cap with operator authority.
//
// Unlike spawnForm's max-cost field, 0 is an ACCEPTED, intentional value in
// both fields -- 0 cost means "clear the cap" and 0 agents means "may not
// spawn" -- so neither reuses spawnForm's params() rejection of a typed "0".

// budgetChange is a partial budget update: a nil field was not changed and is
// omitted from the request, so the daemon leaves it as stored.
type budgetChange struct {
	maxCost     *float64
	maxChildren *int32
}

const (
	budgetFieldCost = iota
	budgetFieldChildren
	budgetFieldCount
)

type budgetForm struct {
	childID   string
	childName string
	// input is the max-cost field, in the profile's display currency.
	input textinput.Model
	// children is the max-live-agents field, in whole agents.
	children textinput.Model
	// origCost is the stored USD cap and origChildren the stored live-agent
	// cap, so params can send only what the operator changed.
	origCost     float64
	origChildren int
	// focus is the field that receives keys and pastes.
	focus int
	err   string
	busy  bool
}

// newBudgetForm opens the modal for one child, prefilling the current cost cap
// (blank when currently unlimited, matching spawnForm's own "blank means no
// cap" convention) and the current live-agent cap as a base-10 integer. The
// agents field is ALWAYS prefilled, including 0, because 0 is a real cap
// rather than the blank that means "unset".
func newBudgetForm(childID, childName string, currentMaxCost float64, currentMaxChildren int, cur *clientstate.Currency) *budgetForm {
	cost := textinput.New()
	cost.Prompt = ""
	cost.CharLimit = 0
	cost.Placeholder = "(unlimited)"
	cost.SetWidth(40)
	if currentMaxCost > 0 {
		cost.SetValue(strconv.FormatFloat(costfmt.ToDisplay(currentMaxCost, cur), 'f', -1, 64))
	}
	cost.Focus()

	children := textinput.New()
	children.Prompt = ""
	children.CharLimit = 0
	children.Placeholder = "(unchanged)"
	children.SetWidth(40)
	children.SetValue(strconv.Itoa(currentMaxChildren))

	return &budgetForm{
		childID:      childID,
		childName:    childName,
		input:        cost,
		children:     children,
		origCost:     currentMaxCost,
		origChildren: currentMaxChildren,
	}
}

// focused is the field that receives keys and pastes.
func (f *budgetForm) focused() *textinput.Model {
	if f.focus == budgetFieldChildren {
		return &f.children
	}
	return &f.input
}

// focusField moves the text cursor between the two fields.
func (f *budgetForm) focusField(i int) tea.Cmd {
	f.focus = i
	f.input.Blur()
	f.children.Blur()
	return f.focused().Focus()
}

// paste delivers a bracketed paste to the focused field. A paste is not a
// keystroke, so it never reaches handleBudgetFormKey.
func (f *budgetForm) paste(content string) tea.Cmd {
	var cmd tea.Cmd
	in := f.focused()
	*in, cmd = in.Update(tea.PasteMsg{Content: content})
	return cmd
}

// params validates both fields and returns the fields the operator changed, or
// an error message.
//
// A blank cost field means 0 (unlimited) unless the stored cap is already 0,
// in which case it means unchanged -- there is no rejection of an explicit
// "0" the way spawnForm's create-time field has, because clearing a cap is
// exactly what this modal exists to let an operator do. A blank agents field
// always means unchanged; type 0 to set a cap that allows no spawns.
func (f *budgetForm) params(cur *clientstate.Currency) (change budgetChange, problem string) {
	raw := strings.TrimSpace(f.input.Value())
	display := 0.0
	if raw != "" {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || v < 0 {
			return budgetChange{}, fmt.Sprintf("budget: %q is not a non-negative number", raw)
		}
		display = v
	}
	// Compare in the DISPLAY currency the operator typed in, then convert:
	// comparing the converted USD value against the stored one would report a
	// change for an untouched field whenever the currency conversion does not
	// round-trip exactly.
	if display != costfmt.ToDisplay(f.origCost, cur) {
		usd := costfmt.ToUSD(display, cur)
		change.maxCost = &usd
	}

	rawAgents := strings.TrimSpace(f.children.Value())
	if rawAgents != "" {
		n, err := strconv.ParseInt(rawAgents, 10, 32)
		if err != nil || n < 0 {
			return budgetChange{}, fmt.Sprintf("max live agents: %q is not a non-negative whole number", rawAgents)
		}
		children := int32(n)
		if children != int32(f.origChildren) {
			change.maxChildren = &children
		}
	}
	return change, ""
}

func (f *budgetForm) view(width, height int, cur *clientstate.Currency) string {
	f.input.SetWidth(max(20, min(width-2, 60)))
	f.children.SetWidth(max(20, min(width-2, 60)))
	title := fmt.Sprintf("Set budget for %s", f.childName)
	body := styleMeta.Render("max cost") + "\n" + f.input.View()
	body += "\n" + styleMeta.Render("max live agents") + "\n" + f.children.View()
	if f.err != "" {
		body += "\n" + styleMeta.Render(f.err)
	}
	body += "\n" + styleMeta.Render("⏎ save · tab switch field · esc cancel · blank cost = unlimited · blank agents = unchanged")
	return title + "\n\n" + body
}

// handleBudgetFormKey routes a keystroke while the budget modal is up.
func (c *Cockpit) handleBudgetFormKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	f := c.budgetForm
	switch msg.String() {
	case "esc", "ctrl+c":
		c.budgetForm = nil
		return c, nil
	case "tab":
		return c, f.focusField((f.focus + 1) % budgetFieldCount)
	case "shift+tab":
		return c, f.focusField((f.focus + budgetFieldCount - 1) % budgetFieldCount)
	case "enter":
		if f.busy {
			return c, nil
		}
		change, problem := f.params(c.currency)
		if problem != "" {
			f.err = problem
			return c, nil
		}
		if change.maxCost == nil && change.maxChildren == nil {
			c.budgetForm = nil
			c.setNotice("no budget change for " + f.childName)
			return c, nil
		}
		f.busy = true
		return c, c.setBudgetCmd(f, f.childID, f.childName, change)
	}
	var cmd tea.Cmd
	in := f.focused()
	*in, cmd = in.Update(msg)
	return c, cmd
}
