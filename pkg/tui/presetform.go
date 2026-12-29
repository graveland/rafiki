// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"fmt"
	"os"
	"slices"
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
// not model as unset. So the draft is never edited in place; the one exception
// is resetClaudeTools, which nils the draft's two Claude lists because a nil
// kept list means "use the draft". row() clones the draft again and writes
// only the fields the operator can change from where the kind's table says
// they apply. A field the operator did not touch is returned as the draft
// held it, unchanged by the text round trip.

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
	presetFieldClaudeTools
	presetFieldClaudeToolsDir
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
	presetFieldSystemPrompt
	presetFieldAppendPrompt
	presetFieldLabels
	presetFieldPins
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
	case presetFieldClaudeTools:
		return "Claude's own tools"
	case presetFieldClaudeToolsDir:
		return "list tools in"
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
	case presetFieldSystemPrompt:
		return "system prompt"
	case presetFieldAppendPrompt:
		return "extra instructions"
	case presetFieldLabels:
		return "labels"
	case presetFieldPins:
		return "pins"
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

// actionRow reports whether the row takes no text but a key opens something:
// the tool checklist on ⏎ or space, and the operator's editor on ⏎.
func (f presetField) actionRow() bool {
	switch f {
	case presetFieldClaudeTools, presetFieldSystemPrompt, presetFieldAppendPrompt, presetFieldLabels, presetFieldPins:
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

	// systemPrompt and appendPrompt are the prompt values the form edits. They
	// are seeded from the draft and only written to row() for the kinds that
	// can carry them, so changing the kind and changing it back keeps them.
	systemPrompt string
	appendPrompt string
	// labels and pins are the parsed values a save writes. A text whose parse
	// was refused is kept in labelsRaw/pinsRaw with labelsErr/pinsErr: the row
	// still shows it, Enter opens it again, and a save is refused until it
	// parses.
	labels    map[string]string
	labelsRaw string
	labelsErr string
	pins      []protocol.PinSpec
	pinsRaw   string
	pinsErr   string

	// claudeTools is the Claude's-own-tools row's state: the lists the
	// operator kept in the checklist and the daemon's choice_only answer for
	// the planned spawn's values. Unlike the new-agent form, a kept list is
	// never normalized against the answer: in a preset a chosen list is a
	// decision that survives the default changing.
	claudeTools spawnClaudeTools

	focus presetField
	// err is the form-level error line. errField/errFieldSet and
	// errFromEditor say which row it belongs to, so a successful edit of
	// another field cannot wipe a refusal the operator still needs to see.
	err           string
	errField      presetField
	errFieldSet   bool
	errFromEditor bool
	busy          bool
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
	// The tool checklist asks about a directory: it is not part of the preset,
	// so it starts where the create form's cwd row starts.
	if wd, err := os.Getwd(); err == nil {
		f.inputs[presetFieldClaudeToolsDir].SetValue(wd)
	}
	f.systemPrompt = draft.GetSystemPrompt()
	f.appendPrompt = draft.GetAppendSystemPrompt()
	f.labels = cloneStringMap(draft.GetLabels())
	f.pins = presets.PinsFromProto(draft.GetPins())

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

// setErr sets a form-level error that belongs to no single row.
func (f *presetForm) setErr(message string) {
	f.err, f.errFieldSet, f.errFromEditor = message, false, false
}

// setErrFor sets a form-level error that belongs to one row.
func (f *presetForm) setErrFor(field presetField, message string) {
	f.err, f.errField, f.errFieldSet, f.errFromEditor = message, field, true, false
}

// setEditorErr sets the operator's editor's failure, which any later
// successful editor run clears.
func (f *presetForm) setEditorErr(message string) {
	f.err, f.errFieldSet, f.errFromEditor = message, false, true
}

func (f *presetForm) clearErr() {
	f.err, f.errFieldSet, f.errFromEditor = "", false, false
}

// clearErrFor clears the form-level error when it belongs to field.
func (f *presetForm) clearErrFor(field presetField) {
	if f.errFieldSet && f.errField == field {
		f.clearErr()
	}
}

// clearEditorErr clears an editor failure after a successful editor run.
func (f *presetForm) clearEditorErr() {
	if f.errFromEditor {
		f.clearErr()
	}
}

func (f *presetForm) kind() string { return presetKinds[f.kindIx] }

// skipped reports the rows the current kind does not take, so the ring steps
// over them rather than parking on a row that would save nothing.
func (f *presetForm) skipped(row presetField) bool {
	kind := f.kind()
	switch row {
	case presetFieldModel, presetFieldProvider:
		return kind == presets.KindScript
	case presetFieldThinking, presetFieldInstructionFiles, presetFieldTools, presetFieldSkills, presetFieldSystemPrompt:
		return kind != presets.KindFundi
	case presetFieldWorkspaceTools, presetFieldClaudeTools, presetFieldClaudeToolsDir:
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
	if !row.choiceRow() && !row.actionRow() && !f.locked(row) {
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
	f.clearErr()
	f.syncFocus()
}

// row builds the preset to save from the draft and the inputs, or returns why
// it cannot be built. It never mutates the draft, so a field hidden by the kind
// comes back when the kind is changed back before saving.
func (f *presetForm) row() (*rafikiv1.PresetRow, string) {
	if f.labelsErr != "" {
		return nil, f.labelsErr
	}
	if f.pinsErr != "" {
		return nil, f.pinsErr
	}
	row := proto.Clone(f.draft).(*rafikiv1.PresetRow)
	kind := f.kind()
	row.Kind = kind
	row.SystemPrompt = f.systemPrompt
	row.AppendSystemPrompt = f.appendPrompt
	row.Labels = cloneStringMap(f.labels)
	row.Pins = presets.PinsToProto(f.pins)
	if kind == presets.KindClaude {
		if f.claudeTools.servers != nil {
			row.ClaudeMcpServers = &rafikiv1.StringList{Items: append([]string{}, (*f.claudeTools.servers)...)}
		}
		if f.claudeTools.tools != nil {
			row.ClaudeTools = &rafikiv1.StringList{Items: append([]string{}, (*f.claudeTools.tools)...)}
		}
	}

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
	case presetFieldClaudeTools:
		return "⏎ or space opens the checklist; d there makes both lists unset"
	case presetFieldClaudeToolsDir:
		return "the directory the checklist asks about; not part of the preset"
	case presetFieldSystemPrompt, presetFieldAppendPrompt:
		return "⏎ edits in your editor"
	case presetFieldLabels:
		return "⏎ edits one name=value per line"
	case presetFieldPins:
		return "⏎ edits why:, then memory: or the text, blocks split by ---"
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
	if f.discard || row.choiceRow() || row.actionRow() || f.locked(row) {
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
		case presetFieldClaudeTools:
			row(i, f.actionValue(i, f.claudeToolsSummary()))
		case presetFieldSystemPrompt:
			row(i, f.actionValue(i, presetPromptSummary(f.systemPrompt)))
		case presetFieldAppendPrompt:
			row(i, f.actionValue(i, presetPromptSummary(f.appendPrompt)))
		case presetFieldLabels:
			row(i, f.labelsRowValue())
		case presetFieldPins:
			row(i, f.pinsRowValue())
		default:
			row(i, f.inputs[i].View())
		}
	}
	if hint := f.rowHint(); hint != "" {
		b.WriteString(dim("  " + hint))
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

// actionValue renders a row that takes no text, focused or in the meta style.
func (f *presetForm) actionValue(i presetField, text string) string {
	text = sanitizeControlChars(text)
	if i == f.focus {
		return styleRailFocused.Render(text)
	}
	return styleMeta.Render(text)
}

// labelsRowValue draws the labels row: its count, or the refused text's error.
func (f *presetForm) labelsRowValue() string {
	if f.labelsErr != "" {
		return styleError.Render(sanitizeControlChars(f.labelsErr))
	}
	return f.actionValue(presetFieldLabels, pluralCount(len(f.labels), "label"))
}

// pinsRowValue draws the pins row: its count, or the refused text's error.
func (f *presetForm) pinsRowValue() string {
	if f.pinsErr != "" {
		return styleError.Render(sanitizeControlChars(f.pinsErr))
	}
	return f.actionValue(presetFieldPins, pluralCount(len(f.pins), "pin"))
}

// presetPromptSummary is a prompt row's one line: the text's first line and
// how many lines it has, or "not set".
func presetPromptSummary(text string) string {
	if text == "" {
		return "not set"
	}
	body := strings.TrimSuffix(text, "\n")
	first, rest, found := strings.Cut(body, "\n")
	lines := 1
	if found {
		lines += strings.Count(rest, "\n") + 1
	}
	return first + " · " + pluralCount(lines, "line")
}

// claudeToolsSummary is the Claude's-own-tools row's one line: "needs a newer
// daemon", the daemon's refusal, "default" when neither list is set, or both
// parts with an unset part reading "default servers" or "default built-in".
func (f *presetForm) claudeToolsSummary() string {
	if f.claudeTools.unimplemented {
		return "needs a newer daemon"
	}
	if f.claudeTools.errText != "" {
		return f.claudeTools.errText
	}
	servers, tools := f.effectiveClaudeLists()
	if servers == nil && tools == nil {
		return "default"
	}
	serversText := "default servers"
	if servers != nil {
		serversText = claudeServersSummary(servers.GetItems(), true)
	}
	toolsText := "default built-in"
	if tools != nil {
		toolsText = claudeBuiltinRowPart(tools.GetItems(), true)
	}
	return serversText + ", " + toolsText
}

// effectiveClaudeLists is what a save would write for the two claude lists: a
// list kept in the checklist when there is one, else the draft's stored value.
func (f *presetForm) effectiveClaudeLists() (servers, tools *rafikiv1.StringList) {
	servers = f.draft.GetClaudeMcpServers()
	if f.claudeTools.servers != nil {
		servers = &rafikiv1.StringList{Items: append([]string{}, (*f.claudeTools.servers)...)}
	}
	tools = f.draft.GetClaudeTools()
	if f.claudeTools.tools != nil {
		tools = &rafikiv1.StringList{Items: append([]string{}, (*f.claudeTools.tools)...)}
	}
	return servers, tools
}

// claudeToolsPlannedSpawn is the SpawnRequest the preset form's checklist asks
// about: a claude child in the "list tools in" directory, with the executor
// rule and workspace tools rows as the spawn would carry them. It never names
// the preset, because the row being edited is not the stored one.
func (f *presetForm) claudeToolsPlannedSpawn() *rafikiv1.SpawnRequest {
	return &rafikiv1.SpawnRequest{
		Kind:             protocol.KindClaude,
		Cwd:              strings.TrimSpace(f.inputs[presetFieldClaudeToolsDir].Value()),
		ExecutorSelector: strings.TrimSpace(f.inputs[presetFieldExecutor].Value()),
		WorkspaceTools:   presetWorkspaceOptions[f.workspaceIx],
	}
}

// claudeToolsDisplayName names the preset in the checklist's title.
func (f *presetForm) claudeToolsDisplayName() string {
	if f.original != nil && f.original.GetName() != "" {
		return f.original.GetName()
	}
	if name := strings.TrimSpace(f.inputs[presetFieldName].Value()); name != "" {
		return name
	}
	return "new preset"
}

// keepClaudeTools stores the lists ctrl+s kept in the checklist and returns to
// the form. A nil list was not changed in the pane and stays as the draft has
// it; a changed list is kept even when it equals the daemon's default.
func (f *presetForm) keepClaudeTools(c *Cockpit, servers, tools *[]string) tea.Cmd {
	c.claudeTools = nil
	if c.presets == nil || c.presets.form != f {
		return nil
	}
	f.claudeTools.servers = servers
	f.claudeTools.tools = tools
	// A baseline that failed before is retried now.
	return c.presetClaudeToolsPlanAsk(f, true)
}

// resetClaudeTools makes both lists unset (d) and returns to the form.
func (f *presetForm) resetClaudeTools(c *Cockpit) tea.Cmd {
	c.claudeTools = nil
	if c.presets == nil || c.presets.form != f {
		return nil
	}
	f.claudeTools.servers, f.claudeTools.tools = nil, nil
	f.draft.ClaudeMcpServers, f.draft.ClaudeTools = nil, nil
	// A baseline that failed before is retried now.
	return c.presetClaudeToolsPlanAsk(f, true)
}

func (f *presetForm) claudeToolsClosed(c *Cockpit) { c.claudeTools = nil }

func cloneStringMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// formatPresetLabels renders labels as one name=value per line, sorted by name
// so the same map always opens the same text.
func formatPresetLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	slices.Sort(names)
	var b strings.Builder
	for _, name := range names {
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(labels[name])
		b.WriteByte('\n')
	}
	return b.String()
}

// presetLabelsEditorRefusal reports a stored label that cannot round-trip
// through the plain text form: a name or value with a newline either splits
// into extra labels on re-parse or is refused as a line the operator never
// touched. It names the CLI commands that edit such a label instead.
func presetLabelsEditorRefusal(labels map[string]string) error {
	const wayOut = "; edit labels with rafiki preset get and rafiki preset put"
	for name, value := range labels {
		if strings.ContainsAny(name, "\r\n") {
			return fmt.Errorf("a label's name contains a newline, which this form cannot show%s", wayOut)
		}
		if strings.ContainsAny(value, "\r\n") {
			return fmt.Errorf("a label's value contains a newline, which this form cannot show%s", wayOut)
		}
	}
	return nil
}

// parsePresetLabels parses one name=value per line. A line without =, an empty
// name and a name twice are refused; blank lines carry no label and are
// ignored.
func parsePresetLabels(text string) (map[string]string, error) {
	labels := map[string]string{}
	for i, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("labels: line %d has no =", i+1)
		}
		name = strings.TrimSpace(name)
		if name == "" {
			return nil, fmt.Errorf("labels: line %d has an empty name", i+1)
		}
		if _, dup := labels[name]; dup {
			return nil, fmt.Errorf("labels: %q appears twice", name)
		}
		labels[name] = strings.TrimSpace(value)
	}
	return labels, nil
}

// presetPinsHeader explains the pins text format on top of the file. Only
// comment lines before the first block are ignored, because a pinned text may
// start with #.
const presetPinsHeader = `# One pin per block; blocks are separated by a line ---.
# Each block starts with why: <reason>, then either memory: <path> alone or the text to pin.
`

// formatPresetPins renders pins in the plain text form the editor shows.
func formatPresetPins(pins []protocol.PinSpec) string {
	var b strings.Builder
	b.WriteString(presetPinsHeader)
	for i, spec := range pins {
		if i > 0 {
			b.WriteString("---\n")
		}
		b.WriteString("why: " + spec.Why + "\n")
		if spec.MemoryPath != "" {
			b.WriteString("memory: " + spec.MemoryPath + "\n")
			continue
		}
		b.WriteString(spec.Text)
		if !strings.HasSuffix(spec.Text, "\n") {
			b.WriteString("\n")
		}
	}
	return b.String()
}

// parsePresetPins parses the plain text form into pins and checks them with
// presets.ValidatePinSpecs. A block starts with why: <reason>, then either
// memory: <path> alone or the text to pin; blocks are split by a line ---.
// Leading comment lines are ignored; a # line inside a block is text.
func parsePresetPins(text string) ([]protocol.PinSpec, error) {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	if n := len(lines); n > 0 && lines[n-1] == "" {
		lines = lines[:n-1]
	}
	// Comment lines on top of the file explain the format. Only those before
	// the first block are ignored: a pinned text may start with #.
	i := 0
	for i < len(lines) {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			i++
			continue
		}
		break
	}
	lines = lines[i:]
	if len(lines) == 0 {
		return nil, nil
	}
	var blocks [][]string
	var cur []string
	for _, line := range lines {
		if strings.TrimSpace(line) == "---" {
			if len(cur) == 0 {
				return nil, fmt.Errorf("pins: empty block before a --- line")
			}
			blocks = append(blocks, cur)
			cur = nil
			continue
		}
		cur = append(cur, line)
	}
	if len(cur) == 0 && len(blocks) > 0 {
		return nil, fmt.Errorf("pins: a --- line ends the file with no pin after it")
	}
	if len(cur) > 0 {
		blocks = append(blocks, cur)
	}
	var specs []protocol.PinSpec
	for bi, block := range blocks {
		for len(block) > 0 && strings.TrimSpace(block[len(block)-1]) == "" {
			block = block[:len(block)-1]
		}
		first := ""
		if len(block) > 0 {
			first = block[0]
		}
		if !strings.HasPrefix(strings.TrimSpace(first), "why:") {
			return nil, fmt.Errorf("pins: block %d must start with why: <reason>", bi+1)
		}
		spec := protocol.PinSpec{Why: strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(first), "why:"))}
		rest := block[1:]
		if len(rest) == 1 && strings.HasPrefix(strings.TrimSpace(rest[0]), "memory:") {
			spec.MemoryPath = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(rest[0]), "memory:"))
		} else if len(rest) > 0 {
			spec.Text = strings.Join(rest, "\n")
		}
		specs = append(specs, spec)
	}
	if err := presets.ValidatePinSpecs(specs); err != nil {
		return nil, err
	}
	return specs, nil
}

// presetPinsEditorRefusal reports a stored pin that cannot round-trip through
// the plain text form: a line --- is its block separator, a one-line text
// starting with memory: formats identically to a memory pin, and a why with a
// newline folds its remaining lines into the text on re-parse. Each names the
// CLI commands that edit such a pin instead.
func presetPinsEditorRefusal(pins []protocol.PinSpec) error {
	const wayOut = "; edit pins with rafiki preset get and rafiki preset put"
	for _, spec := range pins {
		if strings.ContainsAny(spec.Why, "\r\n") {
			return fmt.Errorf("a pin's why contains a newline, which this form cannot show%s", wayOut)
		}
		for _, line := range strings.Split(spec.Text, "\n") {
			if strings.TrimSpace(line) == "---" {
				return fmt.Errorf("a pinned text contains a line ---%s", wayOut)
			}
		}
		if spec.Text != "" {
			lines := strings.Split(spec.Text, "\n")
			for len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "" {
				lines = lines[:len(lines)-1]
			}
			if len(lines) == 1 && strings.HasPrefix(strings.TrimSpace(lines[0]), "memory:") {
				return fmt.Errorf("a one-line pinned text starting with memory: reads back as a memory pin%s", wayOut)
			}
		}
	}
	return nil
}
