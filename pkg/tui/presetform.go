// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"fmt"
	"strconv"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// The preset form: one row per field a preset has, built from a CLONE of the
// row the daemon answered.
//
// The clone is the rule that keeps a field this form does not know, or does not
// show for the current kind, from being lost by a save: PutPreset writes the
// whole preset, and a row rebuilt from scratch would send every field it did
// not model as unset. So the draft is never edited in place; row() clones it
// again and writes only the fields the operator can change from where the
// kind's table says they apply. A field the operator did not touch is returned
// as the draft held it, unchanged by the text round trip.

// presetField indexes the form's rows in tab order.
type presetField int

const (
	presetFieldName presetField = iota
	presetFieldDescription
	presetFieldKind
	presetFieldModel
	presetFieldProvider
	presetFieldThinking
	presetFieldWorkspaceTools
	presetFieldInstructionFiles
	presetFieldExecutor
	presetFieldBudget
	presetFieldMaxDepth
	presetFieldMaxChildren
	presetFieldSecrets
	presetFieldTools
	presetFieldSkills
	presetFieldMCPServers
	presetFieldProviderKeys
	presetFieldCount
)

func (f presetField) label() string {
	switch f {
	case presetFieldName:
		return "name"
	case presetFieldDescription:
		return "description"
	case presetFieldKind:
		return "kind"
	case presetFieldModel:
		return "model"
	case presetFieldProvider:
		return "provider"
	case presetFieldThinking:
		return "thinking"
	case presetFieldWorkspaceTools:
		return "workspace tools"
	case presetFieldInstructionFiles:
		return "instruction files"
	case presetFieldExecutor:
		return "executor rule"
	case presetFieldBudget:
		return "budget"
	case presetFieldMaxDepth:
		return "subagent levels"
	case presetFieldMaxChildren:
		return "subagents at once"
	case presetFieldSecrets:
		return "secrets"
	case presetFieldTools:
		return "tools"
	case presetFieldSkills:
		return "skills"
	case presetFieldMCPServers:
		return "MCP servers"
	case presetFieldProviderKeys:
		return "provider keys"
	}
	return "?"
}

// choiceRow reports whether the row is a fixed-option cycle rather than text:
// a printable key pressed on one is swallowed, and ←/→ is what changes it.
func (f presetField) choiceRow() bool {
	switch f {
	case presetFieldKind, presetFieldThinking, presetFieldWorkspaceTools, presetFieldInstructionFiles:
		return true
	}
	return false
}

// presetKinds is the closed set of preset kinds, in cycle order.
var presetKinds = []string{presets.KindFundi, presets.KindClaude, presets.KindScript}

// presetThinkingLevels is the cycle order of the thinking row: the default
// (unset) first, then the levels pkg/presets accepts.
var presetThinkingLevels = []string{"", "off", "low", "medium", "high", "xhigh"}

func presetThinkingLabels() []string {
	out := make([]string, len(presetThinkingLevels))
	for i, l := range presetThinkingLevels {
		if l == "" {
			out[i] = "default"
			continue
		}
		out[i] = l
	}
	return out
}

// presetWorkspaceOptions is the workspace tools cycle: the default (unset)
// first, then the two pins the wire carries verbatim.
var presetWorkspaceOptions = []string{"", protocol.WorkspaceToolsRafiki, protocol.WorkspaceToolsNative}

func presetWorkspaceLabels() []string {
	out := make([]string, len(presetWorkspaceOptions))
	for i, v := range presetWorkspaceOptions {
		if v == "" {
			out[i] = "default"
			continue
		}
		out[i] = v
	}
	return out
}

// presetInstructionOptions is the instruction files cycle: default (unset),
// on, off.
var presetInstructionLabels = []string{"default", "on", "off"}

// presetForm edits one preset. original is the row it replaces, nil for a new
// one (or a duplicate, which is new with everything copied but the identity).
type presetForm struct {
	original *rafikiv1.PresetRow
	draft    *rafikiv1.PresetRow
	// initial is the row the form opened with, which hasChanges compares
	// against; it is a clone so an edit to the inputs cannot move it.
	initial *rafikiv1.PresetRow

	inputs [presetFieldCount]textinput.Model
	// opened is the text each input held at open. A row still holding it was
	// not edited, so its value comes from the draft untouched: re-parsing the
	// text could not know a name the operator never typed.
	opened [presetFieldCount]string

	kindIx        int
	thinkingIx    int
	workspaceIx   int
	instructionIx int

	focus presetField
	err   string
	busy  bool
	// gone marks a preset the daemon no longer has: the save said so, and D
	// duplicates the draft into a new name so the typed values still land.
	gone bool
	// discard is the standing "discard the changes? y/n" question esc raises
	// on a changed form.
	discard bool
}

// newPresetForm opens the form on a preset; a nil existing is a new preset,
// whose draft is empty apart from the default kind.
func newPresetForm(existing *rafikiv1.PresetRow) *presetForm {
	draft := &rafikiv1.PresetRow{Kind: presets.KindFundi}
	if existing != nil {
		draft = proto.Clone(existing).(*rafikiv1.PresetRow)
		if draft.GetKind() == "" {
			draft.Kind = presets.KindFundi
		}
	}
	return presetFormFor(existing, draft)
}

// duplicatePresetForm opens the form as a NEW preset carrying everything the
// source has but its identity: the name, version, timestamps and the child that
// wrote it are cleared, so saving writes a second preset rather than a version
// of the first.
func duplicatePresetForm(src *rafikiv1.PresetRow) *presetForm {
	draft := proto.Clone(src).(*rafikiv1.PresetRow)
	clearPresetIdentity(draft)
	return presetFormFor(nil, draft)
}

// clearPresetIdentity drops the fields that name a ROW rather than describe a
// preset.
func clearPresetIdentity(row *rafikiv1.PresetRow) {
	row.Name = ""
	row.Version = 0
	row.CreatedAt = nil
	row.DeletedAt = nil
	row.WrittenByChild = ""
}

func presetFormFor(original, draft *rafikiv1.PresetRow) *presetForm {
	f := &presetForm{
		original: original,
		draft:    draft,
		initial:  proto.Clone(draft).(*rafikiv1.PresetRow),
	}
	for i := range f.inputs {
		in := textinput.New()
		in.Prompt = ""
		in.CharLimit = 0
		in.SetWidth(40)
		f.inputs[i] = in
	}
	f.inputs[presetFieldName].SetValue(sanitizeControlChars(draft.GetName()))
	f.inputs[presetFieldDescription].SetValue(sanitizeControlChars(draft.GetDescription()))
	f.inputs[presetFieldModel].SetValue(sanitizeControlChars(draft.GetModel()))
	f.inputs[presetFieldProvider].SetValue(sanitizeControlChars(draft.GetProvider()))
	f.inputs[presetFieldExecutor].SetValue(sanitizeControlChars(draft.GetExecutor()))
	if v := draft.MaxCost; v != nil {
		f.inputs[presetFieldBudget].SetValue(strconv.FormatFloat(*v, 'f', -1, 64))
	}
	if v := draft.MaxDepth; v != nil {
		f.inputs[presetFieldMaxDepth].SetValue(strconv.FormatInt(int64(*v), 10))
	}
	if v := draft.MaxChildren; v != nil {
		f.inputs[presetFieldMaxChildren].SetValue(strconv.FormatInt(int64(*v), 10))
	}
	f.inputs[presetFieldSecrets].SetValue(presetListText(draft.GetSecrets()))
	f.inputs[presetFieldTools].SetValue(presetListText(draft.GetTools()))
	f.inputs[presetFieldSkills].SetValue(presetListText(draft.GetSkills()))
	f.inputs[presetFieldMCPServers].SetValue(presetListText(draft.GetMcpServers()))
	f.inputs[presetFieldProviderKeys].SetValue(presetProviderKeysText(draft.GetProviderKeys()))

	f.kindIx = indexOfString(presetKinds, draft.GetKind())
	f.thinkingIx = indexOfString(presetThinkingLevels, draft.GetThinking())
	f.workspaceIx = indexOfString(presetWorkspaceOptions, draft.GetWorkspaceTools())
	switch {
	case draft.ContextFiles == nil:
		f.instructionIx = 0
	case draft.GetContextFiles():
		f.instructionIx = 1
	default:
		f.instructionIx = 2
	}
	for i := range f.inputs {
		f.opened[i] = f.inputs[i].Value()
	}
	f.focus = presetFieldName
	if f.original != nil {
		// Editing: the name is fixed, so the form opens where there is
		// something to change.
		f.focus = presetFieldDescription
	}
	f.syncFocus()
	return f
}

func indexOfString(list []string, want string) int {
	for i, v := range list {
		if v == want {
			return i
		}
	}
	return 0
}

// presetListText renders a tri-state list for its row: blank is unset, "none"
// is an explicit empty list, a comma list is those names.
func presetListText(list *rafikiv1.StringList) string {
	if list == nil {
		return ""
	}
	if len(list.GetItems()) == 0 {
		return secretNone
	}
	return strings.Join(list.GetItems(), ", ")
}

// presetListFromText is presetListText's inverse. It returns a nil StringList
// for a blank row (unset), an EMPTY non-nil one for "none", and the names
// otherwise.
func presetListFromText(raw string) *rafikiv1.StringList {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if trimmed == secretNone {
		return &rafikiv1.StringList{}
	}
	items := make([]string, 0, 4)
	for _, part := range strings.Split(trimmed, ",") {
		if p := strings.TrimSpace(part); p != "" {
			items = append(items, p)
		}
	}
	return &rafikiv1.StringList{Items: items}
}

// presetProviderKeysText renders a selection for its row. The settings form's
// renderer maps both an unset and an explicitly empty selection to a blank row;
// a preset must keep them apart, so the explicit empty one reads "none".
func presetProviderKeysText(keys *rafikiv1.ProviderKeys) string {
	if keys == nil {
		return ""
	}
	if len(keys.GetKeys()) == 0 {
		return secretNone
	}
	return providerKeyFieldValue(keys.GetKeys())
}

// presetProviderKeysFromText is presetProviderKeysText's inverse: blank is
// unset (nil), "none" is an explicit empty selection, and anything else is the
// settings form's provider/name list.
func presetProviderKeysFromText(raw string) (*rafikiv1.ProviderKeys, string) {
	trimmed := strings.TrimSpace(raw)
	switch trimmed {
	case "":
		return nil, ""
	case secretNone:
		return &rafikiv1.ProviderKeys{Keys: map[string]string{}}, ""
	}
	parsed, err := parseProviderKeyField(trimmed)
	if err != nil {
		return nil, err.Error()
	}
	return &rafikiv1.ProviderKeys{Keys: parsed}, ""
}

func (f *presetForm) kind() string { return presetKinds[f.kindIx] }

// skipped reports the rows the current kind does not take, so the ring steps
// over them rather than parking on a row that would save nothing.
func (f *presetForm) skipped(row presetField) bool {
	kind := f.kind()
	switch row {
	case presetFieldModel, presetFieldProvider:
		return kind == presets.KindScript
	case presetFieldThinking, presetFieldInstructionFiles, presetFieldTools, presetFieldSkills:
		return kind != presets.KindFundi
	case presetFieldWorkspaceTools:
		return kind != presets.KindClaude
	case presetFieldMCPServers:
		return kind == presets.KindScript
	}
	return false
}

// locked reports a row that is shown but takes no text: the name while editing,
// because a rename would leave the old preset behind.
func (f *presetForm) locked(row presetField) bool {
	return row == presetFieldName && f.original != nil
}

// choiceRow reports whether the FOCUSED row is a fixed-option cycle.
func (f *presetForm) choiceRow() bool { return f.focusRow().choiceRow() }

func (f *presetForm) focusRow() presetField { return f.focus }

// syncFocus puts the textinput focus and the ring on the same row. A choice
// row and a locked row keep the textinput blurred: a cursor there would invite
// typing that the save would silently ignore.
func (f *presetForm) syncFocus() {
	for i := range f.inputs {
		f.inputs[i].Blur()
	}
	row := f.focusRow()
	if !row.choiceRow() && !f.locked(row) {
		f.inputs[row].Focus()
	}
}

func (f *presetForm) moveFocus(delta int) {
	next := int(f.focus)
	for range presetFieldCount {
		next = (next + delta + int(presetFieldCount)) % int(presetFieldCount)
		if !f.skipped(presetField(next)) {
			break
		}
	}
	f.focus = presetField(next)
	f.syncFocus()
}

// ensureVisible moves the ring off a row the kind has just hidden.
func (f *presetForm) ensureVisible() {
	if !f.skipped(f.focusRow()) {
		f.syncFocus()
		return
	}
	for i := int(f.focus); i < int(presetFieldCount); i++ {
		if !f.skipped(presetField(i)) {
			f.focus = presetField(i)
			f.syncFocus()
			return
		}
	}
	f.focus = presetFieldKind
	f.syncFocus()
}

// cycleChoice changes the focused choice row by delta, wrapping.
func (f *presetForm) cycleChoice(delta int) {
	switch f.focusRow() {
	case presetFieldKind:
		f.kindIx = (f.kindIx + delta + len(presetKinds)) % len(presetKinds)
		f.ensureVisible()
	case presetFieldThinking:
		f.thinkingIx = (f.thinkingIx + delta + len(presetThinkingLevels)) % len(presetThinkingLevels)
	case presetFieldWorkspaceTools:
		f.workspaceIx = (f.workspaceIx + delta + len(presetWorkspaceOptions)) % len(presetWorkspaceOptions)
	case presetFieldInstructionFiles:
		f.instructionIx = (f.instructionIx + delta + len(presetInstructionLabels)) % len(presetInstructionLabels)
	}
}

// edited reports whether the row's text differs from what it opened with.
func (f *presetForm) edited(row presetField) bool {
	return f.inputs[row].Value() != f.opened[row]
}

// setModel writes a picked model. The provider is cleared with it: a provider
// name belongs to the model the operator just replaced.
func (f *presetForm) setModel(id string) {
	f.inputs[presetFieldModel].SetValue(sanitizeControlChars(id))
	f.inputs[presetFieldModel].CursorEnd()
	f.inputs[presetFieldProvider].SetValue("")
}

// becomeDuplicate turns an editing form into a NEW one carrying what is typed:
// the identity goes and the name becomes editable, so a preset deleted while it
// was open can still be saved under a name of the operator's choosing.
func (f *presetForm) becomeDuplicate() {
	f.original = nil
	f.draft = proto.Clone(f.draft).(*rafikiv1.PresetRow)
	clearPresetIdentity(f.draft)
	f.inputs[presetFieldName].SetValue("")
	f.opened[presetFieldName] = ""
	f.focus = presetFieldName
	f.gone = false
	f.err = ""
	f.syncFocus()
}

// row builds the preset to save from the draft and the inputs, or returns why
// it cannot be built. It never mutates the draft, so a field hidden by the kind
// comes back when the kind is changed back before saving.
func (f *presetForm) row() (*rafikiv1.PresetRow, string) {
	row := proto.Clone(f.draft).(*rafikiv1.PresetRow)
	kind := f.kind()
	row.Kind = kind

	if f.original == nil {
		row.Name = strings.TrimSpace(f.inputs[presetFieldName].Value())
	}
	if f.edited(presetFieldDescription) {
		row.Description = strings.TrimSpace(f.inputs[presetFieldDescription].Value())
	}
	if f.edited(presetFieldModel) {
		row.Model = strings.TrimSpace(f.inputs[presetFieldModel].Value())
	}
	if f.edited(presetFieldProvider) {
		row.Provider = strings.TrimSpace(f.inputs[presetFieldProvider].Value())
	}
	if f.edited(presetFieldExecutor) {
		row.Executor = strings.TrimSpace(f.inputs[presetFieldExecutor].Value())
	}
	if f.edited(presetFieldBudget) {
		raw := strings.TrimSpace(f.inputs[presetFieldBudget].Value())
		if raw == "" {
			row.MaxCost = nil
		} else {
			v, err := strconv.ParseFloat(raw, 64)
			if err != nil {
				return nil, fmt.Sprintf("budget: %q is not a number", raw)
			}
			row.MaxCost = &v
		}
	}
	if f.edited(presetFieldMaxDepth) {
		v, problem := presetWholeNumber(f.inputs[presetFieldMaxDepth].Value(), "subagent levels")
		if problem != "" {
			return nil, problem
		}
		row.MaxDepth = v
	}
	if f.edited(presetFieldMaxChildren) {
		v, problem := presetWholeNumber(f.inputs[presetFieldMaxChildren].Value(), "subagents at once")
		if problem != "" {
			return nil, problem
		}
		row.MaxChildren = v
	}

	if f.edited(presetFieldProviderKeys) {
		keys, problem := presetProviderKeysFromText(f.inputs[presetFieldProviderKeys].Value())
		if problem != "" {
			return nil, problem
		}
		row.ProviderKeys = keys
	}
	if f.edited(presetFieldSecrets) {
		row.Secrets = presetListFromText(f.inputs[presetFieldSecrets].Value())
	}
	if f.edited(presetFieldTools) {
		row.Tools = presetListFromText(f.inputs[presetFieldTools].Value())
	}
	if f.edited(presetFieldSkills) {
		row.Skills = presetListFromText(f.inputs[presetFieldSkills].Value())
	}
	if f.edited(presetFieldMCPServers) {
		row.McpServers = presetListFromText(f.inputs[presetFieldMCPServers].Value())
	}

	// The rows this kind does not take are cleared HERE and nowhere else: the
	// inputs keep what was typed, so changing the kind and changing it back
	// before saving brings every hidden value back. The list is the table's
	// plus what presets.Validate refuses for the kind, so a save from this form
	// is never a preset the daemon would reject for the kind alone.
	switch kind {
	case presets.KindFundi:
		row.Thinking = presetThinkingLevels[f.thinkingIx]
		row.WorkspaceTools = ""
		row.ClaudeMcpServers, row.ClaudeTools = nil, nil
		row.ContextFiles = presetContextFiles(f.instructionIx)
	case presets.KindClaude:
		row.Thinking = ""
		row.WorkspaceTools = presetWorkspaceOptions[f.workspaceIx]
		row.Tools, row.Skills = nil, nil
		row.ContextFiles = nil
		row.SystemPrompt = ""
	case presets.KindScript:
		row.Thinking = ""
		row.WorkspaceTools = ""
		row.Model = ""
		row.Provider = ""
		row.Tools, row.Skills, row.McpServers = nil, nil, nil
		row.ClaudeMcpServers, row.ClaudeTools = nil, nil
		row.ContextFiles = nil
		row.SystemPrompt = ""
	}
	return row, ""
}

// presetContextFiles maps the instruction files choice onto the tri-state
// pointer: default is unset (nil), on is true, off is false.
func presetContextFiles(ix int) *bool {
	switch ix {
	case 1:
		v := true
		return &v
	case 2:
		v := false
		return &v
	}
	return nil
}

// presetWholeNumber parses a blank-or-whole-number row: blank is unset, and
// anything else must be a whole number from 0.
func presetWholeNumber(raw, label string) (*int32, string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, ""
	}
	v, err := strconv.ParseInt(trimmed, 10, 32)
	if err != nil || v < 0 {
		return nil, fmt.Sprintf("%s: %q is not a whole number from 0", label, trimmed)
	}
	out := int32(v)
	return &out, ""
}

// hasChanges reports whether row() differs from the row the form opened with.
// A row that cannot be built at all counts as changed: the operator has typed
// something that would be lost.
func (f *presetForm) hasChanges() bool {
	row, problem := f.row()
	if problem != "" {
		return true
	}
	return !proto.Equal(row, f.initial)
}

// keptLine counts what the form carries through untouched, so the operator
// knows the save keeps them rather than dropping them.
func (f *presetForm) keptLine() string {
	var parts []string
	if n := len(f.draft.GetLabels()); n > 0 {
		parts = append(parts, pluralCount(n, "label"))
	}
	if n := len(f.draft.GetPins()); n > 0 {
		parts = append(parts, pluralCount(n, "pin"))
	}
	// row() clears the system prompt for the kinds that cannot carry one, so
	// the line must not promise to keep it there. The appended prompt survives
	// every kind.
	if f.draft.GetSystemPrompt() != "" && f.kind() == presets.KindFundi {
		parts = append(parts, "a system prompt")
	}
	if f.draft.GetAppendSystemPrompt() != "" {
		parts = append(parts, "an appended prompt")
	}
	if f.kind() == presets.KindClaude {
		if n := len(f.draft.GetClaudeMcpServers().GetItems()); n > 0 {
			parts = append(parts, pluralCount(n, "Claude MCP server"))
		}
		if n := len(f.draft.GetClaudeTools().GetItems()); n > 0 {
			parts = append(parts, pluralCount(n, "Claude tool"))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return "kept: " + strings.Join(parts, ", ")
}

func pluralCount(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// rowHint names what the focused row's blank state means, where blank and the
// word "none" are different answers.
func (f *presetForm) rowHint() string {
	switch f.focusRow() {
	case presetFieldName:
		if f.original != nil {
			return "the name is fixed while editing"
		}
	case presetFieldSecrets:
		return "blank: not set · none: no secrets · a comma list: those patterns"
	case presetFieldTools, presetFieldSkills, presetFieldMCPServers:
		return "blank: all · none: no names · a comma list: those names"
	case presetFieldProviderKeys:
		return "blank: not set · none: no provider key · provider/name pairs"
	case presetFieldBudget:
		return "blank: unset · 0: no limit"
	case presetFieldMaxDepth, presetFieldMaxChildren:
		return "blank: not set"
	case presetFieldExecutor:
		return "a label selector such as os=linux"
	case presetFieldWorkspaceTools:
		if f.workspaceIx == 0 {
			return "the spawn's own choice stands"
		}
	case presetFieldInstructionFiles:
		if f.instructionIx == 0 {
			return "the kind's default"
		}
	case presetFieldModel:
		return "ctrl+f picks from the catalog"
	}
	return ""
}

// paste inserts clipboard text into the focused row. A choice row, the locked
// name row and a pending discard question take no text: a paste there is
// dropped rather than vanishing into an input nobody can see.
func (f *presetForm) paste(content string) tea.Cmd {
	row := f.focusRow()
	if f.discard || row.choiceRow() || f.locked(row) {
		return nil
	}
	before := f.inputs[presetFieldModel].Value()
	var cmd tea.Cmd
	f.inputs[row], cmd = f.inputs[row].Update(tea.PasteMsg{Content: content})
	if row == presetFieldModel && f.inputs[presetFieldModel].Value() != before {
		f.inputs[presetFieldProvider].SetValue("")
	}
	return cmd
}

// view renders the form. width is the terminal's width.
func (f *presetForm) view(width int) string {
	title := "New preset"
	if f.original != nil {
		title = "Edit preset " + f.original.GetName()
	}
	if f.discard {
		title += "  discard the changes? y/n"
	}
	inputW := max(20, width-26)
	for i := range f.inputs {
		f.inputs[i].SetWidth(inputW)
	}
	var b strings.Builder
	b.WriteString(styleFocusBadge.Render(clip(sanitizeControlChars(title), width)))
	b.WriteString("\n\n")
	row := func(i presetField, body string) {
		marker := "  "
		if i == f.focus {
			marker = styleFocusEdge.Render("▌ ")
		}
		b.WriteString(marker)
		b.WriteString(padTo(styleMeta.Render(i.label()), 22))
		b.WriteString(body)
		b.WriteString("\n")
	}
	for i := presetField(0); i < presetFieldCount; i++ {
		if f.skipped(i) {
			continue
		}
		switch i {
		case presetFieldKind:
			row(i, cycleView(presetKinds, f.kindIx))
		case presetFieldThinking:
			row(i, cycleView(presetThinkingLabels(), f.thinkingIx))
		case presetFieldWorkspaceTools:
			row(i, cycleView(presetWorkspaceLabels(), f.workspaceIx))
		case presetFieldInstructionFiles:
			row(i, cycleView(presetInstructionLabels, f.instructionIx))
		default:
			row(i, f.inputs[i].View())
		}
	}
	if hint := f.rowHint(); hint != "" {
		b.WriteString(dim("  " + hint))
		b.WriteString("\n")
	}
	if kept := f.keptLine(); kept != "" {
		b.WriteString("\n")
		b.WriteString(dim("  " + kept))
		b.WriteString("\n")
	}
	if f.err != "" {
		b.WriteString("\n")
		b.WriteString(styleError.Render(clip("✗ "+sanitizeControlChars(f.err), width)))
		b.WriteString("\n")
	}
	if f.busy {
		b.WriteString("\n")
		b.WriteString(stylePending.Render("⏳ saving…"))
		b.WriteString("\n")
	}
	hint := "⏎ next row · ctrl+s save · ⇥ next row · ←/→ change a choice · ctrl+f pick a model · esc cancel"
	if f.gone {
		hint += " · D duplicate"
	}
	b.WriteString("\n")
	b.WriteString(styleMeta.Render(hint))
	return clipBody(width, b.String())
}
