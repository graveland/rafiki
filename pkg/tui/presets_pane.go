// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/presets"
)

// The presets pane: the operator's own named agent configurations, listed and
// edited from the cockpit.
//
// A preset is read and written WHOLE: PutPreset stores a new version of the row
// it is given, so the form edits a clone of what the daemon answered and the
// save is a whole row. The one thing the client refuses to do is overwrite a
// change it has not seen: the save reads the live row first and compares its
// version with the one the form opened with.

// presetsTimeout bounds one preset RPC. The pane issues the save as one command
// carrying two calls (the read that fences it and the write), so both share
// the deadline.
const presetsTimeout = 10 * time.Second

// presetsPane is the modal shown by `p` on the agents pane.
type presetsPane struct {
	// rows is every preset the daemon listed, in display order: the operator's
	// own first, then the worker seats under their group.
	rows []*rafikiv1.PresetRow
	// cur is the highlighted row's index in the FILTERED list, -1 when empty.
	cur int

	filter    textinput.Model
	filtering bool

	// form is the open make/edit form, nil while the list is drawn.
	form *presetForm
	// confirm is the name a delete is waiting for a yes on, "" when none.
	confirm string

	notice string
	err    string
	busy   bool
}

func newPresetsPane() *presetsPane {
	filter := textinput.New()
	filter.Prompt = ""
	filter.CharLimit = 0
	filter.Placeholder = "filter by name or model"
	filter.SetWidth(40)
	return &presetsPane{cur: -1, filter: filter}
}

// shown is the list the screen draws: rows narrowed by the filter, in the same
// order. A blank filter shows everything.
func (p *presetsPane) shown() []*rafikiv1.PresetRow {
	q := strings.ToLower(strings.TrimSpace(p.filter.Value()))
	if q == "" {
		return p.rows
	}
	out := make([]*rafikiv1.PresetRow, 0, len(p.rows))
	for _, r := range p.rows {
		if strings.Contains(strings.ToLower(r.GetName()), q) ||
			strings.Contains(strings.ToLower(r.GetModel()), q) {
			out = append(out, r)
		}
	}
	return out
}

// current is the highlighted preset, nil when the list is empty.
func (p *presetsPane) current() *rafikiv1.PresetRow {
	shown := p.shown()
	if p.cur < 0 || p.cur >= len(shown) {
		return nil
	}
	return shown[p.cur]
}

func (p *presetsPane) move(delta int) {
	shown := p.shown()
	if len(shown) == 0 {
		p.cur = -1
		return
	}
	if p.cur < 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur+delta, 0), len(shown)-1)
}

// sortPresets puts the operator's own presets first, by name, and then the
// worker seats under their group. A seat is a name with a colon; it reads as
// one member of a delivered group, so the list draws it under that group.
func sortPresets(rows []*rafikiv1.PresetRow) {
	slices.SortFunc(rows, func(a, b *rafikiv1.PresetRow) int {
		ga, gb := presets.Group(a.GetName()), presets.Group(b.GetName())
		if (ga == "") != (gb == "") {
			if ga == "" {
				return -1
			}
			return 1
		}
		if ga != gb {
			return strings.Compare(ga, gb)
		}
		return strings.Compare(a.GetName(), b.GetName())
	})
}

// applyRows installs a listing and keeps the cursor on the SAME preset: a
// save re-lists, and a cursor that jumped back to row 0 after every save would
// make two edits in a row a hunt.
func (p *presetsPane) applyRows(rows []*rafikiv1.PresetRow) {
	name := ""
	if cur := p.current(); cur != nil {
		name = cur.GetName()
	}
	p.rows = append([]*rafikiv1.PresetRow{}, rows...)
	sortPresets(p.rows)
	p.busy, p.err = false, ""
	shown := p.shown()
	if len(shown) == 0 {
		p.cur = -1
		return
	}
	p.cur = 0
	for i, r := range shown {
		if r.GetName() == name {
			p.cur = i
			break
		}
	}
}

// ── rendering ───────────────────────────────────────────────────────────────

func (p *presetsPane) view(width, height int) string {
	if p.form != nil {
		return p.form.view(width)
	}
	header := fmt.Sprintf("Presets | %d", len(p.rows))
	if p.confirm != "" {
		header += " | delete " + p.confirm + "? y/n"
		if presets.Group(p.confirm) != "" {
			header += " - agents that dispatch workers to this seat will be refused"
		}
	}
	lines := []string{styleFocusBadge.Render(clip(sanitizeControlChars(header), width))}
	footer := []string{dim("n new · ⏎/e edit · D duplicate · d delete · / filter · r reload · esc close")}
	if p.filtering || p.filter.Value() != "" {
		p.filter.SetWidth(max(20, width-4))
		footer = append([]string{styleMeta.Render("/ ") + p.filter.View()}, footer...)
	}
	status := ""
	switch {
	case p.err != "":
		status = styleError.Render("✗ " + sanitizeControlChars(p.err))
	case p.notice != "":
		status = styleMeta.Render(sanitizeControlChars(p.notice))
	}
	if status != "" {
		footer = append(footer, status)
	}
	if p.busy {
		footer = append(footer, dim("…"))
	}
	body := max(0, height-len(footer))
	if body > 0 {
		lines = append(lines, p.listView(width, body)...)
	}
	for len(lines) < height-len(footer) {
		lines = append(lines, "")
	}
	for _, line := range footer[:min(len(footer), max(0, height-1))] {
		lines = append(lines, clip(line, width))
	}
	return strings.Join(lines, "\n")
}

// listView draws the presets, one row each, with a heading per worker seat
// group. Everything a preset contributes goes through sanitizeControlChars:
// agents can write presets, so a name or description is untrusted text.
func (p *presetsPane) listView(width, body int) []string {
	shown := p.shown()
	start, end := p.scroll(len(shown), body-2)
	out := []string{dim(padTo("  NAME", 24) + padTo("KIND", 8) + padTo("MODEL", 30) + "DESCRIPTION")}
	group := ""
	for i := start; i < end; i++ {
		r := shown[i]
		if g := presets.Group(r.GetName()); g != "" && g != group {
			out = append(out, styleMeta.Render("  "+sanitizeControlChars(g)))
		}
		group = presets.Group(r.GetName())
		lead := "  "
		name := sanitizeControlChars(r.GetName())
		if i == p.cur {
			lead = styleFocusEdge.Render("▌ ")
			name = styleRailFocused.Render(name)
		}
		row := lead + padTo(name, 24) + padTo(sanitizeControlChars(r.GetKind()), 8) +
			padTo(sanitizeControlChars(r.GetModel()), 30) + sanitizeControlChars(r.GetDescription())
		out = append(out, clip(row, width))
	}
	if len(shown) == 0 {
		out = append(out, dim("No presets yet. Press n to make one."))
	}
	return out
}

// scroll is the window of rows to draw, kept around the cursor.
func (p *presetsPane) scroll(rows, height int) (int, int) {
	if rows == 0 || height <= 0 {
		return 0, 0
	}
	start := 0
	if p.cur >= height {
		start = p.cur - height + 1
	}
	return start, min(rows, start+height)
}

// ── keys ────────────────────────────────────────────────────────────────────

// openPresetsPane opens the pane and lists the operator's presets.
func (c *Cockpit) openPresetsPane() tea.Cmd {
	c.presets = newPresetsPane()
	return c.fetchPresetsCmd(c.presets)
}

// handlePresetsKey routes a keystroke while the presets pane owns the screen.
// The pane is a full-screen modal like the secrets pane: every key is claimed
// here, and the cockpit's globals are only reached by closing it.
func (c *Cockpit) handlePresetsKey(msg tea.KeyPressMsg) tea.Cmd {
	p := c.presets
	if p.busy {
		// An answer is on its way for a row already sent: only closing the
		// pane is honoured, so nothing typed can edit the form it belongs to.
		if msg.String() == "ctrl+c" || msg.String() == "ctrl+d" {
			c.presets = nil
		}
		return nil
	}
	switch {
	case p.form != nil:
		return c.handlePresetFormKey(msg)
	case p.confirm != "":
		return c.answerPresetDelete(msg.String())
	}
	key := msg.String()
	if p.filtering {
		switch key {
		case "esc", "ctrl+c":
			p.filtering = false
			p.filter.SetValue("")
			p.filter.Blur()
			p.cur = 0
			return nil
		case "enter":
			p.filtering = false
			p.filter.Blur()
			return nil
		case "up":
			p.move(-1)
			return nil
		case "down":
			p.move(+1)
			return nil
		}
		before := p.filter.Value()
		var cmd tea.Cmd
		p.filter, cmd = p.filter.Update(msg)
		if p.filter.Value() != before {
			p.cur = 0
		}
		return cmd
	}
	switch key {
	case "esc", "ctrl+c", "q":
		if p.filter.Value() != "" {
			// The filter clears first; a second esc closes the pane.
			p.filter.SetValue("")
			p.cur = 0
			return nil
		}
		c.presets = nil
		return nil
	case "up", "k":
		p.move(-1)
	case "down", "j":
		p.move(+1)
	case "/":
		p.filtering = true
		p.filter.Focus()
		return textinput.Blink
	case "r":
		p.busy, p.err = true, ""
		return c.fetchPresetsCmd(p)
	case "n":
		p.form = newPresetForm(nil)
		p.notice, p.err = "", ""
		return tea.Batch(textinput.Blink, c.presetClaudeToolsPlanAsk(p.form, true))
	case "e", "enter":
		if cur := p.current(); cur != nil {
			p.form = newPresetForm(cur)
			p.notice, p.err = "", ""
			return tea.Batch(textinput.Blink, c.presetClaudeToolsPlanAsk(p.form, true))
		}
	case "D":
		if cur := p.current(); cur != nil {
			p.form = duplicatePresetForm(cur)
			p.notice, p.err = "", ""
			return tea.Batch(textinput.Blink, c.presetClaudeToolsPlanAsk(p.form, true))
		}
	case "d":
		if cur := p.current(); cur != nil {
			p.confirm = cur.GetName()
		}
	}
	return nil
}

// handlePresetFormKey routes a keystroke while the form is up.
func (c *Cockpit) handlePresetFormKey(msg tea.KeyPressMsg) tea.Cmd {
	f := c.presets.form
	key := msg.String()
	if f.discard {
		f.discard = false
		if key == "y" {
			c.presets.form = nil
		}
		return nil
	}
	// D duplicates the draft into a new preset, but ONLY on the gone refusal
	// the save raised: on every other form a capital D is a character the
	// operator is typing into a text row, and swallowing it would make it
	// untypeable in every field of the form.
	if key == "D" && f.gone {
		f.becomeDuplicate()
		return textinput.Blink
	}
	// Space on the Claude's-own-tools row opens its checklist, as ⏎ does; on
	// every other row it is a character typed into a text row or swallowed.
	if key == "space" && f.focusRow() == presetFieldClaudeTools {
		return c.activatePresetRow(f)
	}
	switch key {
	case "esc":
		if f.hasChanges() {
			f.discard = true
			return nil
		}
		c.presets.form = nil
		return nil
	case "ctrl+c":
		c.presets.form = nil
		return nil
	case "enter":
		if f.focusRow().actionRow() {
			return c.activatePresetRow(f)
		}
		// ⏎ walks the rows rather than saving: a preset has many fields, and
		// a save on ⏎ would submit a form barely started.
		f.moveFocus(+1)
		return nil
	case "tab", "down":
		f.moveFocus(+1)
		return nil
	case "shift+tab", "up":
		f.moveFocus(-1)
		return nil
	case "left":
		f.cycleChoice(-1)
		return c.presetClaudeToolsPlanAsk(f, false)
	case "right":
		f.cycleChoice(+1)
		return c.presetClaudeToolsPlanAsk(f, false)
	case "ctrl+s":
		if f.busy {
			return nil
		}
		row, problem := f.row()
		if problem != "" {
			switch {
			case f.labelsErr != "" && problem == f.labelsErr:
				f.setErrFor(presetFieldLabels, problem)
			case f.pinsErr != "" && problem == f.pinsErr:
				f.setErrFor(presetFieldPins, problem)
			default:
				f.setErr(problem)
			}
			return nil
		}
		if err := presets.Validate(presets.FromProto(row)); err != nil {
			f.setErr(err.Error())
			return nil
		}
		f.busy = true
		f.clearErr()
		c.presets.busy = true
		return c.savePresetCmd(c.presets, f, row)
	case "ctrl+f":
		if f.skipped(presetFieldModel) {
			return nil
		}
		rows, loaded := c.modelsFor(f.kind())
		c.picker = newModelPicker(f.kind(), strings.TrimSpace(f.inputs[presetFieldModel].Value()),
			rows, loaded, c.modelsErr[f.kind()], c.modelView, pickerPresetForm)
		return tea.Batch(c.fetchModelsCmd(f.kind()), textinput.Blink)
	}
	row := f.focusRow()
	if row.choiceRow() || row.actionRow() || f.locked(row) {
		// A choice row, an action row and the fixed name take no text: a
		// printable key there must not vanish into an input nobody can see.
		return nil
	}
	before := f.inputs[presetFieldModel].Value()
	var cmd tea.Cmd
	f.inputs[row], cmd = f.inputs[row].Update(msg)
	if row == presetFieldModel && f.inputs[presetFieldModel].Value() != before {
		f.inputs[presetFieldProvider].SetValue("")
	}
	if row == presetFieldExecutor || row == presetFieldClaudeToolsDir {
		cmd = tea.Batch(cmd, c.presetClaudeToolsPlanAsk(f, false))
	}
	return cmd
}

// answerPresetDelete answers the confirmation. Only an explicit y acts: the
// raising key already said "delete this one", and a delete is final for the
// live preset.
func (c *Cockpit) answerPresetDelete(answer string) tea.Cmd {
	p := c.presets
	name := p.confirm
	p.confirm = ""
	if answer != "y" {
		p.notice = "delete cancelled"
		return nil
	}
	p.busy = true
	return c.deletePresetCmd(p, name)
}

// paste delivers a bracketed paste to whichever field the pane has focus on.
// A paste is not a keystroke, so it never reaches handlePresetsKey; the list,
// a choice row and the delete confirmation swallow it rather than let it land
// in the prompt box behind the pane.
func (p *presetsPane) paste(content string) tea.Cmd {
	if p.busy {
		// A save is in flight: its answer belongs to the row already sent, so
		// a paste into the form behind it is dropped exactly as a keystroke is.
		return nil
	}
	switch {
	case p.form != nil:
		return p.form.paste(content)
	case p.filtering:
		before := p.filter.Value()
		var cmd tea.Cmd
		p.filter, cmd = p.filter.Update(tea.PasteMsg{Content: content})
		if p.filter.Value() != before {
			p.cur = 0
		}
		return cmd
	}
	return nil
}

// ── requests ────────────────────────────────────────────────────────────────

// presetsListMsg is a listing answer, fenced by the pane that asked: an answer
// for a closed pane, or one replaced by a fresh open, paints nothing.
type presetsListMsg struct {
	pane *presetsPane
	rows []*rafikiv1.PresetRow
	err  error
}

// presetsSaveMsg reports one save. It carries the pane and the form that asked
// so a refusal lands on the form the operator is looking at, and an answer for
// a form closed meanwhile only re-lists an open pane.
type presetsSaveMsg struct {
	pane  *presetsPane
	form  *presetForm
	saved *rafikiv1.PresetRow
	gone  bool
	// refusal is the client's own answer to a save it decided not to send, in
	// the words the operator reads; err is the daemon's.
	refusal string
	err     error
}

// presetsDeleteMsg reports one delete, fenced by the pane.
type presetsDeleteMsg struct {
	pane *presetsPane
	name string
	err  error
}

func (c *Cockpit) fetchPresetsCmd(pane *presetsPane) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), presetsTimeout)
		defer cancel()
		resp, err := c.client.ListPresets(ctx, connect.NewRequest(&rafikiv1.ListPresetsRequest{}))
		if err != nil {
			return presetsListMsg{pane: pane, err: err}
		}
		return presetsListMsg{pane: pane, rows: resp.Msg.GetRows()}
	}
}

// savePresetCmd reads the live preset and writes the form's row, in one
// command under one deadline.
//
// The read is what makes the write safe to offer: a NEW preset whose name is
// already taken is refused rather than silently adding a version, and an EDIT
// whose live version is not the one the form read is refused rather than
// overwriting a change made elsewhere. PutPreset itself takes no expected
// version, so two saves at the same moment can both succeed; the older row
// stays in the preset's history.
func (c *Cockpit) savePresetCmd(pane *presetsPane, form *presetForm, row *rafikiv1.PresetRow) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), presetsTimeout)
		defer cancel()
		name := row.GetName()
		resp, err := c.client.GetPreset(ctx, connect.NewRequest(&rafikiv1.GetPresetRequest{Name: name}))
		switch {
		case err != nil:
			if connect.CodeOf(err) != connect.CodeNotFound {
				return presetsSaveMsg{pane: pane, form: form, err: err}
			}
			if form.original != nil {
				return presetsSaveMsg{pane: pane, form: form, gone: true,
					refusal: "This preset was deleted. Duplicate it to keep your changes."}
			}
		default:
			if form.original == nil {
				return presetsSaveMsg{pane: pane, form: form,
					refusal: "There is already a preset named " + name + "."}
			}
			live := int64(0)
			if rows := resp.Msg.GetRows(); len(rows) > 0 {
				live = rows[0].GetVersion()
			}
			if live != form.original.GetVersion() {
				return presetsSaveMsg{pane: pane, form: form,
					refusal: "This preset was changed somewhere else. Close it and open it again."}
			}
		}
		put, err := c.client.PutPreset(ctx, connect.NewRequest(&rafikiv1.PutPresetRequest{Preset: row}))
		if err != nil {
			return presetsSaveMsg{pane: pane, form: form, err: err}
		}
		return presetsSaveMsg{pane: pane, form: form, saved: put.Msg.GetPreset()}
	}
}

func (c *Cockpit) deletePresetCmd(pane *presetsPane, name string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), presetsTimeout)
		defer cancel()
		_, err := c.client.DeletePreset(ctx, connect.NewRequest(&rafikiv1.DeletePresetRequest{Name: name}))
		return presetsDeleteMsg{pane: pane, name: name, err: err}
	}
}

// ── replies ─────────────────────────────────────────────────────────────────

// applyPresetsList installs a listing into the pane that asked for it.
func (c *Cockpit) applyPresetsList(m presetsListMsg) tea.Cmd {
	p := c.presets
	if p == nil || p != m.pane {
		return nil
	}
	if m.err != nil {
		p.busy = false
		p.err = trimRPCError(m.err)
		return nil
	}
	p.applyRows(m.rows)
	return nil
}

// applyPresetsSave closes the issuing form on success and re-lists: the stored
// row is a new version, and the listing is the one answer that cannot drift
// from what the daemon holds. An answer for a form that is no longer open
// closes nothing and only re-lists, so a save that landed after the operator
// moved on still refreshes the list.
func (c *Cockpit) applyPresetsSave(m presetsSaveMsg) tea.Cmd {
	p := c.presets
	if p == nil || p != m.pane {
		return nil
	}
	p.busy = false
	open := p.form != nil && p.form == m.form
	if m.err != nil || m.refusal != "" {
		// A refusal for a form the operator has closed has nobody to tell, and
		// nothing was written, so there is no list to refresh either.
		if open {
			text := m.refusal
			if text == "" {
				text = trimRPCError(m.err)
			}
			m.form.busy = false
			m.form.setErr(text)
			m.form.gone = m.gone
		}
		return nil
	}
	p.err = ""
	if open {
		p.form = nil
		name := m.saved.GetName()
		if name == "" {
			name = m.form.draft.GetName()
		}
		p.notice = fmt.Sprintf("saved %s as version %d; it applies to the next agent",
			name, m.saved.GetVersion())
	}
	p.busy = true
	return c.fetchPresetsCmd(p)
}

// applyPresetsDelete folds one delete: success notices, failure explains, and
// either way the list is asked again so it shows what the daemon holds.
func (c *Cockpit) applyPresetsDelete(m presetsDeleteMsg) tea.Cmd {
	p := c.presets
	if p == nil || p != m.pane {
		return nil
	}
	p.busy = false
	if m.err != nil {
		p.err = trimRPCError(m.err)
		return nil
	}
	p.err = ""
	p.notice = "deleted " + m.name
	p.busy = true
	return c.fetchPresetsCmd(p)
}

// ── the operator's editors ──────────────────────────────────────────────────

// presetEditorKind names which field an editor run belongs to.
type presetEditorKind int

const (
	presetEditorSystemPrompt presetEditorKind = iota
	presetEditorAppendPrompt
	presetEditorLabels
	presetEditorPins
)

// field is the preset form row an editor run edits.
func (k presetEditorKind) field() presetField {
	switch k {
	case presetEditorSystemPrompt:
		return presetFieldSystemPrompt
	case presetEditorAppendPrompt:
		return presetFieldAppendPrompt
	case presetEditorLabels:
		return presetFieldLabels
	case presetEditorPins:
		return presetFieldPins
	}
	return presetFieldName
}

// presetEditorResult is one editor run for the preset form, fenced by the form
// that opened it and the text handed to the editor (an unchanged file is a
// no-op, not a re-parse).
type presetEditorResult struct {
	form     *presetForm
	kind     presetEditorKind
	original string
	body     string
	err      error
}

// preparePresetEditor writes text to a private .md file and prepares the
// editor command. Its callback reports the text read back with the form and
// kind that asked.
func preparePresetEditor(form *presetForm, kind presetEditorKind, text string) (*exec.Cmd, tea.ExecCallback, error) {
	cmd, done, err := prepareTextEditor("rafiki-preset-*", text)
	if err != nil {
		return nil, nil, err
	}
	return cmd, func(runErr error) tea.Msg {
		res := done(runErr).(textEditorResult)
		return presetEditorResult{form: form, kind: kind, original: text, body: res.body, err: res.err}
	}, nil
}

// openPresetEditor launches the operator's editor on a preset field's text. A
// prepare failure changes nothing and says so on the form.
func (c *Cockpit) openPresetEditor(f *presetForm, kind presetEditorKind, text string) tea.Cmd {
	cmd, done, err := preparePresetEditor(f, kind, text)
	if err != nil {
		f.setEditorErr("editor: " + err.Error())
		return nil
	}
	return func() tea.Msg { return textEditorLaunch{cmd: cmd, done: done} }
}

// activatePresetRow runs the focused action row's verb: opening the tool
// checklist or the operator's editor on a prompt, labels or pins.
func (c *Cockpit) activatePresetRow(f *presetForm) tea.Cmd {
	switch f.focusRow() {
	case presetFieldClaudeTools:
		return c.openClaudeToolsFromPreset(f)
	case presetFieldSystemPrompt:
		return c.openPresetEditor(f, presetEditorSystemPrompt, f.systemPrompt)
	case presetFieldAppendPrompt:
		return c.openPresetEditor(f, presetEditorAppendPrompt, f.appendPrompt)
	case presetFieldLabels:
		if f.labelsErr != "" {
			return c.openPresetEditor(f, presetEditorLabels, f.labelsRaw)
		}
		if err := presetLabelsEditorRefusal(f.labels); err != nil {
			f.setErrFor(presetFieldLabels, err.Error())
			return nil
		}
		return c.openPresetEditor(f, presetEditorLabels, formatPresetLabels(f.labels))
	case presetFieldPins:
		if f.pinsErr != "" {
			return c.openPresetEditor(f, presetEditorPins, f.pinsRaw)
		}
		if err := presetPinsEditorRefusal(f.pins); err != nil {
			f.setErrFor(presetFieldPins, err.Error())
			return nil
		}
		return c.openPresetEditor(f, presetEditorPins, formatPresetPins(f.pins))
	}
	return nil
}

// applyPresetEditor folds one editor run into the form that opened it. An
// answer for a closed form is dropped; an editor that ended with an error
// changes nothing and says so; an unchanged file leaves the field byte for
// byte as it was, not re-parsed; a refused labels or pins text is kept with its
// error so Enter opens it again and a save is refused until it parses.
func (c *Cockpit) applyPresetEditor(m presetEditorResult) tea.Cmd {
	if c.presets == nil || c.presets.form == nil || c.presets.form != m.form {
		return nil
	}
	f := c.presets.form
	if m.err != nil {
		f.setEditorErr("editor: " + m.err.Error())
		return nil
	}
	if m.body == m.original {
		return nil
	}
	// A successful editor run clears only its own field's error (or an earlier
	// editor failure): another row's refusal must stay visible until that row
	// is re-triggered.
	f.clearEditorErr()
	f.clearErrFor(m.kind.field())
	switch m.kind {
	case presetEditorSystemPrompt:
		f.systemPrompt = m.body
	case presetEditorAppendPrompt:
		f.appendPrompt = m.body
	case presetEditorLabels:
		labels, err := parsePresetLabels(m.body)
		if err != nil {
			f.labelsRaw, f.labelsErr = m.body, err.Error()
			return nil
		}
		f.labels, f.labelsRaw, f.labelsErr = labels, "", ""
	case presetEditorPins:
		pins, err := parsePresetPins(m.body)
		if err != nil {
			f.pinsRaw, f.pinsErr = m.body, err.Error()
			return nil
		}
		f.pins, f.pinsRaw, f.pinsErr = pins, "", ""
	}
	return nil
}
