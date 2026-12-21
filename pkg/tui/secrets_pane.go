// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// The secret-definitions pane: the client half of a write-only API.
//
// A definition is a per-owner name for a credential source, and a value is
// sealed inside the daemon. NOTHING here can read one back: ListSecretDefinitions
// answers has_value (the FIELD KEYS that hold a value), never the value. So the
// pane can create a definition, edit it, set a field's value once and delete it,
// and the masked input is the only place a value ever appears on screen. It is
// wiped the moment the write is issued, which is why the field is a prompt and
// not a form row: there is nothing to come back to and correct after a failure.

// secretDefTimeout bounds one definition RPC. The daemon answers from a single
// table, so a slow answer is a broken daemon rather than a slow one.
const secretDefTimeout = 10 * time.Second

// secretsPane is the modal shown by `s` on the agents pane.
type secretsPane struct {
	rows []*rafikiv1.SecretDefinition
	// cur is the highlighted row, -1 when the list is empty.
	cur int

	// form is the open add/edit form, nil while the list is drawn.
	form *secretForm
	// value is the open set-value prompt, nil while the list is drawn.
	value *secretValuePrompt
	// confirm is the name a delete is waiting for a yes on, "" when none.
	confirm string

	// notice and err describe the last write; both survive the re-list because
	// a success is a new has_value the reader should be told about.
	notice string
	err    string
	busy   bool
}

func newSecretsPane() *secretsPane { return &secretsPane{cur: -1} }

// current is the highlighted definition, nil when the list is empty.
func (p *secretsPane) current() *rafikiv1.SecretDefinition {
	if p.cur < 0 || p.cur >= len(p.rows) {
		return nil
	}
	return p.rows[p.cur]
}

func (p *secretsPane) move(delta int) {
	if len(p.rows) == 0 {
		p.cur = -1
		return
	}
	if p.cur < 0 {
		p.cur = 0
		return
	}
	p.cur = min(max(p.cur+delta, 0), len(p.rows)-1)
}

// applyRows installs a listing and keeps the cursor on the SAME definition:
// values are written one field at a time, and a cursor that jumped to row 0
// after every write would make setting two values in a row a hunt.
func (p *secretsPane) applyRows(rows []*rafikiv1.SecretDefinition) {
	name := ""
	if cur := p.current(); cur != nil {
		name = cur.GetName()
	}
	p.rows = append([]*rafikiv1.SecretDefinition{}, rows...)
	slices.SortFunc(p.rows, func(a, b *rafikiv1.SecretDefinition) int {
		return strings.Compare(a.GetName(), b.GetName())
	})
	p.busy, p.err = false, ""
	if len(p.rows) == 0 {
		p.cur = -1
		return
	}
	p.cur = 0
	for i, r := range p.rows {
		if r.GetName() == name {
			p.cur = i
			break
		}
	}
	// An open value prompt shows the listed state (has_value, scrub flags), so it
	// follows the fresh row.
	if p.value != nil {
		for _, r := range p.rows {
			if r.GetName() == p.value.def.GetName() {
				p.value.def = r
			}
		}
	}
}

// ── rendering ───────────────────────────────────────────────────────────────

func (p *secretsPane) view(width, height int, viewErr string) string {
	switch {
	case p.form != nil:
		return p.form.view(width, height)
	case p.value != nil:
		return p.value.view(width, height)
	}
	header := fmt.Sprintf("Secret definitions | %d", len(p.rows))
	if p.confirm != "" {
		header += " | delete " + p.confirm + "? y/n"
	}
	lines := []string{styleFocusBadge.Render(clip(sanitizeControlChars(header), width))}
	footer := []string{
		dim("a add · e edit · v set value · d delete · r refresh · esc close"),
		dim("Values are never shown: a definition's value can only be written."),
	}
	status := ""
	if p.err != "" {
		status = styleError.Render("✗ " + p.err)
	} else if p.notice != "" {
		status = styleMeta.Render(p.notice)
	} else if viewErr != "" {
		status = styleMeta.Render(viewErr)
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

// dim is a meta-styled line. Kept local because this pane draws its own screen
// and every line of chrome is the same dim colour.
func dim(s string) string { return styleMeta.Render(s) }

// listView draws the definitions, one row each, with a header row naming the
// columns. Values are named by KEY and never by value.
func (p *secretsPane) listView(width, body int) []string {
	start, end := p.scroll(body - 2)
	out := []string{dim(padTo("  NAME", 24) + padTo("SOURCE", 8) + padTo("FIELDS", 40) + padTo("VALUES SET", 20) + "DESCRIPTION")}
	for i := start; i < end; i++ {
		d := p.rows[i]
		lead := "  "
		name := d.GetName()
		if i == p.cur {
			lead = styleFocusEdge.Render("▌ ")
			name = styleRailFocused.Render(name)
		}
		fields := make([]string, 0, len(d.GetFields()))
		for _, f := range d.GetFields() {
			fields = append(fields, secretFieldCell(f))
		}
		values := strings.Join(d.GetHasValue(), ",")
		if values == "" {
			values = "-"
		}
		row := lead + padTo(name, 24) + padTo(d.GetSource(), 8) + padTo(strings.Join(fields, ","), 40) +
			padTo(values, 20) + d.GetDescription()
		out = append(out, clip(sanitizeControlChars(row), width))
	}
	if len(p.rows) == 0 {
		out = append(out, dim("No secret definitions. Press a to add one."))
	}
	return out
}

// secretFieldCell is one field as the columns show it: key=ENV, with a trailing
// ! marking a value that is NOT scrubbed (the wire's no_scrub).
func secretFieldCell(f *rafikiv1.SecretField) string {
	cell := f.GetKey() + "=" + f.GetEnv()
	if f.GetNoScrub() {
		cell += "!"
	}
	return cell
}

// scroll is the window of rows to draw, kept around the cursor.
func (p *secretsPane) scroll(rows int) (int, int) {
	if len(p.rows) == 0 || rows <= 0 {
		return 0, 0
	}
	start := 0
	if p.cur >= rows {
		start = p.cur - rows + 1
	}
	return start, min(len(p.rows), start+rows)
}

// ── the add/edit form ───────────────────────────────────────────────────────

const (
	secretFieldName = iota
	secretFieldDescription
	secretFieldSource
	secretFieldPath
	secretFieldKV
	secretFieldFields
	secretFormFieldCount
)

// secretSources are the closed set of definition sources, in cycle order.
var secretSources = []string{string(secrets.SourceRafiki), string(secrets.SourceVault)}

// secretForm edits one definition. The NAME is fixed while editing: it is the
// definition's key, so renaming would leave the old row behind and create a
// second definition under the new name, which is a different operation from an
// edit and has no delete to pair with it.
type secretForm struct {
	// editing is the name of the definition this form replaces, "" when adding.
	editing  string
	inputs   [secretFormFieldCount]textinput.Model
	sourceIx int
	focus    int
	err      string
	busy     bool
}

func newSecretForm(existing *rafikiv1.SecretDefinition) *secretForm {
	f := &secretForm{}
	for i := range f.inputs {
		in := textinput.New()
		in.Prompt = ""
		in.CharLimit = 0
		in.SetWidth(40)
		f.inputs[i] = in
	}
	f.inputs[secretFieldPath].Placeholder = "(vault path)"
	f.inputs[secretFieldKV].Placeholder = "(latest)"
	f.inputs[secretFieldFields].Placeholder = "token=GH_TOKEN"
	if existing != nil {
		f.editing = existing.GetName()
		f.inputs[secretFieldName].SetValue(existing.GetName())
		f.inputs[secretFieldDescription].SetValue(existing.GetDescription())
		f.inputs[secretFieldPath].SetValue(existing.GetPath())
		if v := existing.GetKvVersion(); v > 0 {
			f.inputs[secretFieldKV].SetValue(strconv.FormatInt(v, 10))
		}
		parts := make([]string, 0, len(existing.GetFields()))
		for _, fld := range existing.GetFields() {
			parts = append(parts, secretFieldCell(fld))
		}
		f.inputs[secretFieldFields].SetValue(strings.Join(parts, ", "))
		for i, s := range secretSources {
			if s == existing.GetSource() {
				f.sourceIx = i
			}
		}
	}
	f.syncFocus()
	return f
}

func (f *secretForm) source() string { return secretSources[f.sourceIx] }

// isVault reports whether the vault-only rows are on screen.
func (f *secretForm) isVault() bool { return f.source() == string(secrets.SourceVault) }

// skipped reports rows that are not on screen, so the tab ring never parks on
// one: the path and KV version exist only for a vault source.
func (f *secretForm) skipped(row int) bool {
	if row == secretFieldName && f.editing != "" {
		return true
	}
	return (row == secretFieldPath || row == secretFieldKV) && !f.isVault()
}

// onLastRow reports whether no visible row follows the focused one.
func (f *secretForm) onLastRow() bool {
	for i := f.focus + 1; i < secretFormFieldCount; i++ {
		if !f.skipped(i) {
			return false
		}
	}
	return true
}

// syncFocus puts the textinput focus and the ring on the same row.
func (f *secretForm) syncFocus() {
	for i := range f.inputs {
		f.inputs[i].Blur()
	}
	if f.focus != secretFieldSource && !f.skipped(f.focus) {
		f.inputs[f.focus].Focus()
	}
}

func (f *secretForm) moveFocus(delta int) {
	f.syncFocus()
	for i := 0; i < secretFormFieldCount; i++ {
		f.focus = (f.focus + delta + secretFormFieldCount) % secretFormFieldCount
		if !f.skipped(f.focus) {
			f.syncFocus()
			return
		}
	}
}

// params validates locally and returns the definition to send. The rules are
// pkg/secrets's, not a copy: the daemon refuses with the same text, and a typo
// is cheaper to answer here than with a round trip that keeps the form open.
func (f *secretForm) params() (*rafikiv1.SecretDefinition, string) {
	d := secrets.Definition{
		Name:        strings.TrimSpace(f.inputs[secretFieldName].Value()),
		Description: strings.TrimSpace(f.inputs[secretFieldDescription].Value()),
		Source:      secrets.SourceKind(f.source()),
	}
	if f.isVault() {
		d.Path = strings.TrimSpace(f.inputs[secretFieldPath].Value())
		if raw := strings.TrimSpace(f.inputs[secretFieldKV].Value()); raw != "" {
			v, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || v < 0 {
				return nil, fmt.Sprintf("kv version: %q is not a non-negative whole number", raw)
			}
			d.KVVersion = v
		}
	}
	fields, problem := parseSecretFields(f.inputs[secretFieldFields].Value())
	if problem != "" {
		return nil, problem
	}
	d.Fields = fields
	if err := d.Validate(); err != nil {
		return nil, err.Error()
	}
	out := &rafikiv1.SecretDefinition{
		Name:        d.Name,
		Description: d.Description,
		Source:      string(d.Source),
		Path:        d.Path,
		KvVersion:   d.KVVersion,
		// An omitted field list on a Vault definition exposes every key the
		// response returns; the rafiki source always lists its fields.
		AllFields: f.isVault() && len(fields) == 0,
	}
	for _, fld := range fields {
		out.Fields = append(out.Fields, &rafikiv1.SecretField{
			Key:     fld.Key,
			Env:     fld.Env,
			NoScrub: !fld.Scrub,
		})
	}
	return out, ""
}

// parseSecretFields reads the fields row: comma-separated key=ENV pairs, a
// trailing ! on a pair meaning the value is not scrubbed (the wire's no_scrub).
// A trailing ! is unambiguous because it is not a legal env-name character.
func parseSecretFields(raw string) ([]secrets.Field, string) {
	var out []secrets.Field
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		field := secrets.Field{Scrub: true}
		if strings.HasSuffix(part, "!") {
			field.Scrub = false
			part = strings.TrimSuffix(part, "!")
		}
		key, env, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Sprintf("field %q is not key=ENV", part)
		}
		field.Key = strings.TrimSpace(key)
		field.Env = strings.TrimSpace(env)
		out = append(out, field)
	}
	return out, ""
}

func (f *secretForm) view(width, _ int) string {
	title := "New secret"
	if f.editing != "" {
		title = "Edit secret " + f.editing
	}
	inputW := max(20, width-2)
	for i := range f.inputs {
		f.inputs[i].SetWidth(inputW)
	}
	var b strings.Builder
	b.WriteString(styleFocusBadge.Render(clip(title, width)))
	b.WriteString("\n\n")
	row := func(i int, label string, body string) {
		marker := "  "
		if i == f.focus {
			marker = styleFocusEdge.Render("▌ ")
		}
		b.WriteString(marker)
		b.WriteString(padTo(styleMeta.Render(label), 14))
		b.WriteString(body)
		b.WriteString("\n")
	}
	for i := 0; i < secretFormFieldCount; i++ {
		if f.skipped(i) {
			continue
		}
		switch i {
		case secretFieldSource:
			labels := make([]string, len(secretSources))
			copy(labels, secretSources)
			row(i, "source", cycleView(labels, f.sourceIx))
		case secretFieldDescription:
			row(i, "description", f.inputs[i].View())
			// The description is not secret and it reaches the model: it is a
			// prompt-injection channel for whoever can write one, which is why
			// the form says so where it is typed.
			b.WriteString(dim("                shown to agents; not secret"))
			b.WriteString("\n")
		case secretFieldFields:
			row(i, "fields", f.inputs[i].View())
			b.WriteString(dim("                key=ENV pairs, comma separated. Append ! to a pair to NOT scrub it"))
			b.WriteString("\n")
			b.WriteString(dim("                (token=GH_TOKEN scrubbed; username=PGUSER! not scrubbed)"))
			b.WriteString("\n")
			if parsed, problem := parseSecretFields(f.inputs[i].Value()); problem == "" {
				for _, fld := range parsed {
					state := "scrubbed (8+ bytes)"
					if !fld.Scrub {
						state = "NOT scrubbed"
					}
					b.WriteString(dim("                  " + fld.Key + " → " + fld.Env + ": " + state))
					b.WriteString("\n")
				}
			}
		case secretFieldName:
			row(i, "name", f.inputs[i].View())
			b.WriteString(dim("                [a-z0-9][a-z0-9._-]{0,63}"))
			b.WriteString("\n")
		default:
			row(i, map[int]string{secretFieldPath: "vault path", secretFieldKV: "kv version"}[i], f.inputs[i].View())
		}
	}
	if f.err != "" {
		b.WriteString("\n")
		b.WriteString(styleError.Render("✗ " + f.err))
		b.WriteString("\n")
	}
	if f.busy {
		b.WriteString("\n")
		b.WriteString(stylePending.Render("⏳ saving…"))
		b.WriteString("\n")
	}
	hint := "⏎ next field (saves on the last) · ctrl+s save now · ⇥ next field · ←/→ source · esc cancel"
	if f.editing != "" {
		hint = "⏎ next field (saves on the last) · ctrl+s save now · ⇥ next field · esc cancel · the name is fixed"
	}
	b.WriteString("\n")
	b.WriteString(styleMeta.Render(hint))
	return clipBody(width, b.String())
}

// lipglossMax clips the pane's own body to the terminal width.
func clipBody(width int, body string) string {
	lines := strings.Split(body, "\n")
	for i, l := range lines {
		lines[i] = clip(l, width)
	}
	return strings.Join(lines, "\n")
}

// ── the set-value prompt ────────────────────────────────────────────────────

// secretValuePrompt writes ONE field's value. The input is masked and is
// EMPTIED the moment the write is issued: a value that stays in the model is a
// value that can be redrawn, dumped by a renderer bug or left behind in a
// recovered session, which is exactly what this feature exists to prevent.
type secretValuePrompt struct {
	def   *rafikiv1.SecretDefinition
	field int
	input textinput.Model
	err   string
	busy  bool
}

func newSecretValuePrompt(def *rafikiv1.SecretDefinition) *secretValuePrompt {
	in := textinput.New()
	in.Prompt = ""
	in.CharLimit = 0
	in.SetWidth(40)
	in.Placeholder = "(value)"
	in.EchoMode = textinput.EchoPassword
	in.Focus()
	return &secretValuePrompt{def: def, input: in}
}

func (v *secretValuePrompt) selectedField() *rafikiv1.SecretField {
	if v.field < 0 || v.field >= len(v.def.GetFields()) {
		return nil
	}
	return v.def.GetFields()[v.field]
}

func (v *secretValuePrompt) moveField(delta int) {
	n := len(v.def.GetFields())
	if n == 0 {
		v.field = 0
		return
	}
	v.field = (v.field + delta + n) % n
}

// submit validates and returns the value to send, and wipes the input whether
// or not it validates: nothing in the model may outlive the attempt to send it.
func (v *secretValuePrompt) submit() (field string, value []byte, problem string) {
	raw := v.input.Value()
	v.input.SetValue("")
	v.input.CursorEnd()
	f := v.selectedField()
	if f == nil {
		return "", nil, "this definition lists no fields to set"
	}
	if problem := secrets.CheckValue(secrets.Field{
		Key: f.GetKey(), Env: f.GetEnv(), Scrub: !f.GetNoScrub(),
	}, []byte(raw)); problem != nil {
		return "", nil, problem.Error()
	}
	if raw == "" {
		return "", nil, "the value is empty"
	}
	return f.GetKey(), []byte(raw), ""
}

// scrubLabel names a field's scrub state in words: the bare ! marker in the
// list column is terse, but the prompt is where the operator decides it.
func scrubLabel(f *rafikiv1.SecretField) string {
	if f.GetNoScrub() {
		return "not scrubbed"
	}
	return "scrubbed"
}

// toggledScrub is the definition with the selected field's scrub flag flipped.
// The input is wiped: a half-typed value was meant for the old setting.
func (v *secretValuePrompt) toggledScrub() (*rafikiv1.SecretDefinition, string) {
	f := v.selectedField()
	if f == nil {
		return nil, "this definition lists no fields"
	}
	v.input.SetValue("")
	def := proto.Clone(v.def).(*rafikiv1.SecretDefinition)
	def.Fields[v.field].NoScrub = !f.GetNoScrub()
	return def, ""
}

// syncEcho shows the typed text for a field declared not secret (a username)
// and masks it for every other: the operator is checking a spelling, not
// hiding a credential.
func (v *secretValuePrompt) syncEcho() {
	if f := v.selectedField(); f != nil && f.GetNoScrub() {
		v.input.EchoMode = textinput.EchoNormal
		return
	}
	v.input.EchoMode = textinput.EchoPassword
}

func (v *secretValuePrompt) view(width, _ int) string {
	v.syncEcho()
	v.input.SetWidth(max(12, width-62))
	var b strings.Builder
	b.WriteString(styleFocusBadge.Render(clip("Set value for "+v.def.GetName(), width)))
	b.WriteString("\n\n")
	b.WriteString(dim("The value is sealed by the daemon and never shown again."))
	b.WriteString("\n\n")
	for i, f := range v.def.GetFields() {
		marker := "  "
		key := f.GetKey() + " → " + f.GetEnv()
		if i == v.field {
			marker = styleFocusEdge.Render("▌ ")
			key = styleRailFocused.Render(key)
		}
		state := "not set"
		if slices.Contains(v.def.GetHasValue(), f.GetKey()) {
			state = "set"
		}
		line := marker + padTo(key, 30) + padTo(dim(state), 9) + padTo(dim(scrubLabel(f)), 14)
		if i == v.field {
			line += v.input.View()
		}
		b.WriteString(clip(sanitizeControlChars(line), width))
		b.WriteString("\n")
	}
	if len(v.def.GetFields()) == 0 {
		b.WriteString(dim("  this definition lists no fields"))
		b.WriteString("\n")
	}
	b.WriteString("\n")
	if v.err != "" {
		b.WriteString(styleError.Render("✗ " + v.err))
		b.WriteString("\n")
	}
	if v.busy {
		b.WriteString(stylePending.Render("⏳ saving…"))
		b.WriteString("\n")
	}
	b.WriteString(styleMeta.Render("↑/↓ field · ⏎ write this field · ctrl+t toggle scrub · esc cancel"))
	b.WriteString("\n")
	b.WriteString(dim("scrubbed values are redacted from output and need 8+ bytes; turn it off for usernames and other non-secrets"))
	return clipBody(width, b.String())
}

// ── keys ────────────────────────────────────────────────────────────────────

// openSecretsPane opens the panes and lists the owner's definitions.
func (c *Cockpit) openSecretsPane() tea.Cmd {
	c.secrets = newSecretsPane()
	return c.fetchSecretDefsCmd()
}

// handleSecretsKey routes a keystroke while the definitions pane owns the
// screen. The pane is a full-screen modal like the memory browser: every key
// is claimed here, and the cockpit's globals are only reached by closing it.
func (c *Cockpit) handleSecretsKey(msg tea.KeyPressMsg) tea.Cmd {
	p := c.secrets
	switch {
	case p.form != nil:
		return c.handleSecretFormKey(msg)
	case p.value != nil:
		return c.handleSecretValueKey(msg)
	case p.confirm != "":
		return c.answerSecretDelete(msg.String())
	}
	switch msg.String() {
	case "esc", "ctrl+c", "q":
		c.secrets = nil
		return nil
	case "up", "k":
		p.move(-1)
	case "down", "j":
		p.move(+1)
	case "a":
		p.form = newSecretForm(nil)
		p.notice, p.err = "", ""
		return textinput.Blink
	case "e":
		if cur := p.current(); cur != nil {
			p.form = newSecretForm(cur)
			p.notice, p.err = "", ""
			return textinput.Blink
		}
	case "v":
		if cur := p.current(); cur != nil {
			p.value = newSecretValuePrompt(cur)
			p.notice, p.err = "", ""
			return textinput.Blink
		}
	case "d":
		if cur := p.current(); cur != nil {
			p.confirm = cur.GetName()
		}
	case "r":
		p.busy, p.err = true, ""
		return c.fetchSecretDefsCmd()
	}
	return nil
}

func (c *Cockpit) handleSecretFormKey(msg tea.KeyPressMsg) tea.Cmd {
	f := c.secrets.form
	switch msg.String() {
	case "esc", "ctrl+c":
		c.secrets.form = nil
		return nil
	case "tab":
		f.moveFocus(+1)
		return nil
	case "shift+tab":
		f.moveFocus(-1)
		return nil
	case "left":
		if f.focus == secretFieldSource {
			f.sourceIx = (f.sourceIx - 1 + len(secretSources)) % len(secretSources)
			f.syncFocus()
		}
		return nil
	case "right":
		if f.focus == secretFieldSource {
			f.sourceIx = (f.sourceIx + 1) % len(secretSources)
			f.syncFocus()
		}
		return nil
	case "space":
		if f.focus == secretFieldSource {
			f.sourceIx = (f.sourceIx + 1) % len(secretSources)
			f.syncFocus()
			return nil
		}
	case "enter", "ctrl+s":
		if f.busy {
			return nil
		}
		// Enter walks the rows and saves on the last one; ctrl+s saves from
		// any row. A save on the first Enter would submit a form the operator
		// has barely started.
		if msg.String() == "enter" && !f.onLastRow() {
			f.moveFocus(+1)
			return nil
		}
		def, problem := f.params()
		if problem != "" {
			f.err = problem
			return nil
		}
		f.busy, f.err = true, ""
		c.secrets.busy = true
		return c.putSecretDefinitionCmd(f, def)
	}
	if f.focus == secretFieldSource {
		// A choice row takes no text: a stray letter must not vanish into an
		// input nobody can see the cursor of.
		return nil
	}
	var cmd tea.Cmd
	f.inputs[f.focus], cmd = f.inputs[f.focus].Update(msg)
	return cmd
}

func (c *Cockpit) handleSecretValueKey(msg tea.KeyPressMsg) tea.Cmd {
	v := c.secrets.value
	switch msg.String() {
	case "esc", "ctrl+c":
		// The input is wiped on the way out too: an abandoned value is still a
		// value in the model.
		v.input.SetValue("")
		c.secrets.value = nil
		return nil
	case "up":
		v.moveField(-1)
		return nil
	case "down", "tab":
		v.moveField(+1)
		return nil
	case "ctrl+t":
		if v.busy {
			return nil
		}
		def, problem := v.toggledScrub()
		if problem != "" {
			v.err = problem
			return nil
		}
		v.busy, v.err = true, ""
		c.secrets.busy = true
		return c.putSecretDefinitionKeepingPromptCmd(v, def)
	case "enter":
		if v.busy {
			return nil
		}
		field, value, problem := v.submit()
		if problem != "" {
			v.err = problem
			return nil
		}
		v.busy, v.err = true, ""
		c.secrets.busy = true
		return c.putSecretValueCmd(v, v.def.GetName(), field, value)
	}
	var cmd tea.Cmd
	v.input, cmd = v.input.Update(msg)
	return cmd
}

// answerSecretDelete answers the confirmation. Only an explicit y acts: the
// raising key already said "delete this one", and a delete is not undoable.
func (c *Cockpit) answerSecretDelete(answer string) tea.Cmd {
	p := c.secrets
	name := p.confirm
	p.confirm = ""
	if answer != "y" {
		p.notice = "delete cancelled"
		return nil
	}
	p.busy = true
	return c.deleteSecretDefinitionCmd(name)
}

// paste delivers a bracketed paste to whichever text field the pane has focus
// on. A paste is not a keystroke, so it never reaches handleSecretsKey; the
// list, the source choice row and the delete confirmation swallow it rather
// than let it land in an input nobody can see.
func (p *secretsPane) paste(content string) tea.Cmd {
	switch {
	case p.form != nil:
		if p.form.focus == secretFieldSource {
			return nil
		}
		var cmd tea.Cmd
		p.form.inputs[p.form.focus], cmd = p.form.inputs[p.form.focus].Update(tea.PasteMsg{Content: content})
		return cmd
	case p.value != nil:
		var cmd tea.Cmd
		p.value.input, cmd = p.value.input.Update(tea.PasteMsg{Content: content})
		return cmd
	}
	return nil
}

// ── requests ────────────────────────────────────────────────────────────────

// secretDefsMsg is a listing answer. It serves BOTH consumers: the pane draws
// it and the spawn form tab-completes against the names.
type secretDefsMsg struct {
	rows []*rafikiv1.SecretDefinition
	err  error
}

// secretMutationMsg reports one definition or value write. origin is the modal
// that issued it, so a refusal lands on the form the operator is looking at and
// a success closes it; both are nil for a delete.
type secretMutationMsg struct {
	origin *secretForm
	value  *secretValuePrompt
	// keepPrompt leaves the value prompt open on success (a scrub toggle).
	keepPrompt bool
	notice     string
	err        error
}

func (c *Cockpit) fetchSecretDefsCmd() tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), secretDefTimeout)
		defer cancel()
		resp, err := c.client.ListSecretDefinitions(ctx,
			connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
		if err != nil {
			return secretDefsMsg{err: err}
		}
		return secretDefsMsg{rows: resp.Msg.GetRows()}
	}
}

func (c *Cockpit) putSecretDefinitionCmd(origin *secretForm, def *rafikiv1.SecretDefinition) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), secretDefTimeout)
		defer cancel()
		_, err := c.client.PutSecretDefinition(ctx,
			connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{Definition: def}))
		return secretMutationMsg{origin: origin, notice: "saved " + def.GetName(), err: err}
	}
}

// putSecretDefinitionKeepingPromptCmd saves a definition from the value prompt
// (a scrub toggle) without closing the prompt, so the next field can be set.
func (c *Cockpit) putSecretDefinitionKeepingPromptCmd(origin *secretValuePrompt, def *rafikiv1.SecretDefinition) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), secretDefTimeout)
		defer cancel()
		_, err := c.client.PutSecretDefinition(ctx,
			connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{Definition: def}))
		return secretMutationMsg{value: origin, keepPrompt: true, notice: "saved " + def.GetName(), err: err}
	}
}

func (c *Cockpit) putSecretValueCmd(origin *secretValuePrompt, name, field string, value []byte) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), secretDefTimeout)
		defer cancel()
		_, err := c.client.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
			Name: name, Field: field, Value: value,
		}))
		return secretMutationMsg{origin: nil, value: origin, notice: "set " + name + "." + field, err: err}
	}
}

func (c *Cockpit) deleteSecretDefinitionCmd(name string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), secretDefTimeout)
		defer cancel()
		_, err := c.client.DeleteSecretDefinition(ctx,
			connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: name}))
		return secretMutationMsg{notice: "deleted " + name, err: err}
	}
}

// ── replies ────────────────────────────────────────────────────────────────

// applySecretDefs installs a listing. A failure while the spawn form is open is
// remembered ONLY for the pane: completion still offers all/none, so a daemon
// that refuses the listing (a credential that is not a user) costs names, not
// the row.
func (c *Cockpit) applySecretDefs(m secretDefsMsg) tea.Cmd {
	if m.err != nil {
		c.secretDefsErr = trimRPCError(m.err)
	} else {
		c.secretDefs, c.secretDefsErr = m.rows, ""
	}
	if c.secrets != nil {
		if m.err != nil {
			c.secrets.busy = false
			c.secrets.err = c.secretDefsErr
		} else {
			c.secrets.applyRows(m.rows)
		}
	}
	return nil
}

// applySecretMutation closes the issuing modal on success and re-lists: a
// value write bumps has_value and a definition write replaces the row, so the
// listing is the one answer that cannot drift from what the daemon stored.
func (c *Cockpit) applySecretMutation(m secretMutationMsg) tea.Cmd {
	p := c.secrets
	if p == nil {
		return nil
	}
	p.busy = false
	if m.err != nil {
		text := trimRPCError(m.err)
		p.err = text
		switch {
		case m.origin != nil && p.form == m.origin:
			m.origin.busy = false
			m.origin.err = text
		case m.value != nil && p.value == m.value:
			m.value.busy = false
			m.value.err = text
		}
		return nil
	}
	p.err = ""
	switch {
	case m.origin != nil && p.form == m.origin:
		p.form = nil
	case m.value != nil && p.value == m.value:
		if m.keepPrompt {
			m.value.busy = false
		} else {
			p.value = nil
		}
	}
	p.notice = m.notice
	p.busy = true
	return c.fetchSecretDefsCmd()
}

// secretCandidates is what ⇥ completes the spawn form's secrets row against:
// every definition name the daemon listed, plus the two literals. all is first
// and none is last, so a blank row completes to "all" and a repeated press
// walks the names on its way to "none". A definition named all or none is
// skipped: the literals win at the daemon too, so offering the duplicate would
// complete to the same word twice.
func (c *Cockpit) secretCandidates() []string {
	names := make([]string, 0, len(c.secretDefs)+2)
	push := func(n string) {
		if n == "" || n == "all" || n == secretNone || slices.Contains(names, n) {
			return
		}
		names = append(names, n)
	}
	for _, d := range c.secretDefs {
		push(d.GetName())
	}
	slices.Sort(names)
	return append(append([]string{"all"}, names...), secretNone)
}
