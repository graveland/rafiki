// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// ── the preset form ─────────────────────────────────────────────────────────
//
// The form rebuilds a preset from text inputs, so the fields it cannot edit
// must come back exactly as the draft held them. These tests drive row() and
// hasChanges directly; the pane's save path is in presets_pane_test.go.

// filledPresetRow builds a preset with EVERY field of PresetRow set, by
// reflection over the message's own descriptor: a field added to the proto
// later is filled here without anybody remembering to add it, and the form's
// round trip is then tested against it.
func filledPresetRow(t *testing.T, kind string) *rafikiv1.PresetRow {
	t.Helper()
	row := &rafikiv1.PresetRow{}
	m := row.ProtoReflect()
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		switch {
		case fd.IsList():
			list := m.Mutable(fd).List()
			if fd.Name() == "pins" {
				pin := list.NewElement().Message()
				pf := pin.Descriptor().Fields()
				pin.Set(pf.ByName("text"), protoreflect.ValueOfString("always review before merge"))
				pin.Set(pf.ByName("why"), protoreflect.ValueOfString("the operator asked for it"))
				list.Append(protoreflect.ValueOfMessage(pin))
				continue
			}
			list.Append(protoreflect.ValueOfString("item-1"))
			list.Append(protoreflect.ValueOfString("item-2"))
		case fd.IsMap():
			key := "k1"
			if fd.Name() == "labels" {
				key = "team"
			}
			m.Mutable(fd).Map().Set(protoreflect.ValueOfString(key).MapKey(), protoreflect.ValueOfString("value-1"))
		case fd.Kind() == protoreflect.MessageKind:
			switch fd.Message().FullName() {
			case "rafiki.v1.StringList":
				inner := m.Mutable(fd).Message()
				items := inner.Mutable(inner.Descriptor().Fields().ByName("items")).List()
				items.Append(protoreflect.ValueOfString("item-1"))
				items.Append(protoreflect.ValueOfString("item-2"))
			case "rafiki.v1.ProviderKeys":
				inner := m.Mutable(fd).Message()
				inner.Mutable(inner.Descriptor().Fields().ByName("keys")).Map().
					Set(protoreflect.ValueOfString("openrouter").MapKey(), protoreflect.ValueOfString("work"))
			case "google.protobuf.Timestamp":
				m.Set(fd, protoreflect.ValueOfMessage(timestamppb.New(time.Unix(1700000000, 0).UTC()).ProtoReflect()))
			default:
				t.Fatalf("filledPresetRow: unhandled message field %s", fd.FullName())
			}
		case fd.Kind() == protoreflect.StringKind:
			m.Set(fd, protoreflect.ValueOfString("text-1"))
		case fd.Kind() == protoreflect.BoolKind:
			m.Set(fd, protoreflect.ValueOfBool(true))
		case fd.Kind() == protoreflect.Int64Kind:
			m.Set(fd, protoreflect.ValueOfInt64(7))
		case fd.Kind() == protoreflect.Int32Kind:
			m.Set(fd, protoreflect.ValueOfInt32(3))
		case fd.Kind() == protoreflect.DoubleKind:
			m.Set(fd, protoreflect.ValueOfFloat64(12.5))
		default:
			t.Fatalf("filledPresetRow: unhandled field kind %s for %s", fd.Kind(), fd.FullName())
		}
	}
	row.Name = "p-" + kind
	row.Kind = kind
	row.Thinking = "high"
	row.WorkspaceTools = protocol.WorkspaceToolsNative
	row.Secrets = &rafikiv1.StringList{Items: []string{"secret-a", "secret-b"}}
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"docs", "linear"}}
	row.ClaudeTools = &rafikiv1.StringList{Items: []string{"read", "write"}}
	// Only the fields pkg/presets allows for the kind stay set, so the row is
	// one the daemon would accept.
	switch kind {
	case presets.KindFundi:
		row.WorkspaceTools = ""
		row.ClaudeMcpServers, row.ClaudeTools = nil, nil
	case presets.KindClaude:
		row.Thinking = ""
		row.Tools, row.Skills = nil, nil
		row.ContextFiles = nil
		row.SystemPrompt = ""
	case presets.KindScript:
		row.Thinking, row.WorkspaceTools = "", ""
		row.Model, row.Provider = "", ""
		row.Tools, row.Skills, row.McpServers = nil, nil, nil
		row.ClaudeMcpServers, row.ClaudeTools = nil, nil
		row.ContextFiles = nil
		row.SystemPrompt = ""
	}
	return row
}

func presetFormKinds() []string {
	return []string{presets.KindFundi, presets.KindClaude, presets.KindScript}
}

// Every field of a full preset comes back out of the form unchanged when the
// operator edits nothing: the draft is cloned, and a field the form does not
// show is still the draft's.
func TestPresetFormKeepsEveryFieldNoEdit(t *testing.T) {
	for _, kind := range presetFormKinds() {
		t.Run(kind, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := filledPresetRow(t, kind)
			ck.Eq(nil, presets.Validate(presets.FromProto(row)), "the fixture is not a preset the daemon accepts")

			f := newPresetForm(row)
			got, problem := f.row()
			ck.Eq("", problem, "row() refused an untouched form")
			ck.True(proto.Equal(row, got), "row() changed a field nobody edited:\n got: %v\nwant: %v", got, row)
			ck.False(f.hasChanges(), "an untouched form reports changes")
		})
	}
}

// Editing one row changes that field and nothing else: a form that cleared its
// neighbour would lose a field on every save.
func TestPresetFormEditedRowChangesOnlyThatField(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	f := newPresetForm(row)
	f.inputs[presetFieldDescription].SetValue("a new description")

	got, problem := f.row()
	ck.Eq("", problem, "row() refused the edited form")
	ck.Eq("a new description", got.GetDescription(), "the edited description")
	want := proto.Clone(row).(*rafikiv1.PresetRow)
	want.Description = "a new description"
	ck.True(proto.Equal(want, got), "the edit touched another field:\n got: %v\nwant: %v", got, want)
	ck.True(f.hasChanges(), "an edited form reports no changes")
}

// A list row has three states, and blank, none and a list map to three
// different wire values: nil (unset), present-and-empty, and the names.
func TestPresetFormListRowsHaveThreeStates(t *testing.T) {
	ck := assert.NewAborting(t)
	fields := []struct {
		field presetField
		get   func(*rafikiv1.PresetRow) *rafikiv1.StringList
	}{
		{presetFieldSecrets, func(r *rafikiv1.PresetRow) *rafikiv1.StringList { return r.Secrets }},
		{presetFieldTools, func(r *rafikiv1.PresetRow) *rafikiv1.StringList { return r.Tools }},
		{presetFieldSkills, func(r *rafikiv1.PresetRow) *rafikiv1.StringList { return r.Skills }},
		{presetFieldMCPServers, func(r *rafikiv1.PresetRow) *rafikiv1.StringList { return r.McpServers }},
	}
	for _, tc := range fields {
		for _, state := range []struct {
			text string
			nil  bool
			len  int
		}{
			{"", true, 0},
			{"none", false, 0},
			{"alpha, beta", false, 2},
		} {
			row := filledPresetRow(t, presets.KindFundi)
			f := newPresetForm(row)
			f.inputs[tc.field].SetValue(state.text)
			got, problem := f.row()
			ck.Eq("", problem, "row() refused %q", state.text)
			list := tc.get(got)
			if state.nil {
				ck.True(list == nil, "%s %q: want unset, got %v", tc.field.label(), state.text, list)
				continue
			}
			ck.True(list != nil, "%s %q: want a list, got nil", tc.field.label(), state.text)
			ck.Len(list.GetItems(), state.len, "%s %q items", tc.field.label(), state.text)
		}
	}
}

// A list the operator did not touch is the draft's, never a re-parse of the
// text the row drew: a name the text round trip would trim or split must
// survive untouched.
func TestPresetFormUntouchedListKeepsOddSpacing(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	row.Tools = &rafikiv1.StringList{Items: []string{"  spaced  name ", "a,b-joined"}}

	f := newPresetForm(row)
	got, problem := f.row()
	ck.Eq("", problem, "row() refused the untouched form")
	ck.True(proto.Equal(row.GetTools(), got.GetTools()),
		"the untouched list was re-parsed: got %v, want %v", got.GetTools().GetItems(), row.GetTools().GetItems())
}

// The kind rows hide what a kind does not take, and ONLY row() clears them:
// changing the kind and changing it back keeps every hidden value.
func TestPresetFormKindChangedAndBackKeepsHiddenValues(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	f := newPresetForm(row)

	f.kindIx = indexOfString(presetKinds, presets.KindClaude)
	hidden, problem := f.row()
	ck.Eq("", problem, "row() refused the claude kind")
	ck.True(hidden.Tools == nil, "claude kept the fundi tools: %v", hidden.GetTools())
	ck.True(hidden.Thinking == "", "claude kept the fundi thinking: %q", hidden.GetThinking())

	f.kindIx = indexOfString(presetKinds, presets.KindFundi)
	back, problem := f.row()
	ck.Eq("", problem, "row() refused the fundi kind again")
	ck.True(proto.Equal(row, back), "changing the kind back lost what it hid:\n got: %v\nwant: %v", back, row)
}

// Saving under another kind clears what that kind cannot carry, and the result
// is a preset pkg/presets accepts.
func TestPresetFormKindChangedAndSavedClearsWhatValidateRefuses(t *testing.T) {
	for _, kind := range presetFormKinds() {
		t.Run(kind, func(t *testing.T) {
			ck := assert.NewAborting(t)
			// A fundi preset with everything the other kinds refuse.
			row := filledPresetRow(t, presets.KindFundi)
			row.SystemPrompt = "be brief"
			f := newPresetForm(row)
			f.kindIx = indexOfString(presetKinds, kind)

			got, problem := f.row()
			ck.Eq("", problem, "row() refused the kind")
			ck.Eq(nil, presets.Validate(presets.FromProto(got)),
				"a preset saved from the %s kind is not one the daemon accepts: %v", kind, got)
		})
	}
}

// claude_mcp_servers and claude_tools belong to claude alone: another kind
// clears them, and a claude preset keeps them untouched.
func TestPresetFormClaudeListsAreClearedForOtherKindsAndKeptForClaude(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindClaude)
	f := newPresetForm(row)
	kept, problem := f.row()
	ck.Eq("", problem, "row() refused the claude form")
	ck.True(proto.Equal(row.GetClaudeMcpServers(), kept.GetClaudeMcpServers()), "claude lost its MCP servers")
	ck.True(proto.Equal(row.GetClaudeTools(), kept.GetClaudeTools()), "claude lost its tools")

	for _, kind := range []string{presets.KindFundi, presets.KindScript} {
		f := newPresetForm(filledPresetRow(t, presets.KindClaude))
		f.kindIx = indexOfString(presetKinds, kind)
		got, problem := f.row()
		ck.Eq("", problem, "row() refused the %s kind", kind)
		ck.True(got.ClaudeMcpServers == nil, "%s kept claude_mcp_servers", kind)
		ck.True(got.ClaudeTools == nil, "%s kept claude_tools", kind)
	}
}

// Provider keys keep their tri-state: blank is unset, "none" is an explicit
// empty selection, and a list is the settings form's provider/name pairs.
func TestPresetFormProviderKeysKeepTheirThreeStates(t *testing.T) {
	ck := assert.NewAborting(t)
	base := filledPresetRow(t, presets.KindFundi)

	for _, tc := range []struct {
		text string
		want *rafikiv1.ProviderKeys
	}{
		{"", nil},
		{"none", &rafikiv1.ProviderKeys{Keys: map[string]string{}}},
		{"openrouter/work", &rafikiv1.ProviderKeys{Keys: map[string]string{"openrouter": "work"}}},
	} {
		f := newPresetForm(base)
		f.inputs[presetFieldProviderKeys].SetValue(tc.text)
		got, problem := f.row()
		ck.Eq("", problem, "row() refused %q", tc.text)
		ck.True(proto.Equal(tc.want, got.GetProviderKeys()),
			"provider keys %q: got %v, want %v", tc.text, got.GetProviderKeys(), tc.want)
	}

	// A row opened on an explicit empty selection reads "none", not blank, or
	// an untouched save would turn "no keys" back into "not set".
	row := proto.Clone(base).(*rafikiv1.PresetRow)
	row.ProviderKeys = &rafikiv1.ProviderKeys{Keys: map[string]string{}}
	f := newPresetForm(row)
	ck.Eq("none", f.inputs[presetFieldProviderKeys].Value(), "an explicit empty selection drew as blank")
	got, _ := f.row()
	ck.True(got.GetProviderKeys() != nil, "an explicit empty selection saved as unset")
}

// The budget row: blank is unset, 0 is no limit, and a non-number is refused
// before anything is sent.
func TestPresetFormBudgetBlankZeroAndRefusal(t *testing.T) {
	ck := assert.NewAborting(t)
	base := filledPresetRow(t, presets.KindFundi)

	f := newPresetForm(base)
	f.inputs[presetFieldBudget].SetValue("")
	got, problem := f.row()
	ck.Eq("", problem, "row() refused a blank budget")
	ck.True(got.MaxCost == nil, "a blank budget is not unset")

	f = newPresetForm(base)
	f.inputs[presetFieldBudget].SetValue("0")
	got, problem = f.row()
	ck.Eq("", problem, "row() refused a zero budget")
	ck.True(got.MaxCost != nil && *got.MaxCost == 0, "0 did not survive as no limit: %v", got.MaxCost)

	f.inputs[presetFieldBudget].SetValue("lots")
	_, problem = f.row()
	ck.StrContains(problem, "budget", "a non-numeric budget was not refused")
}

// The budget hint keeps the three states apart: blank is unset, 0 is no limit.
func TestPresetFormNamesWhatBlankMeansForTheBudgetRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newPresetForm(filledPresetRow(t, presets.KindFundi))
	f.focus = presetFieldBudget
	hint := f.rowHint()
	ck.StrContains(hint, "blank: unset", "the budget hint does not say blank is unset: %q", hint)
	ck.StrContains(hint, "0: no limit", "the budget hint does not say 0 is no limit: %q", hint)
}

// A whole-number row takes a blank (unset) or a number from 0, and refuses
// anything else rather than letting the RPC.
func TestPresetFormWholeNumberRowsRefuseNegativesAndFractions(t *testing.T) {
	ck := assert.NewAborting(t)
	base := filledPresetRow(t, presets.KindFundi)
	for _, bad := range []string{"-1", "2.5", "three"} {
		f := newPresetForm(base)
		f.inputs[presetFieldMaxDepth].SetValue(bad)
		if _, problem := f.row(); problem == "" {
			t.Errorf("subagent levels %q was accepted", bad)
		}
	}
	f := newPresetForm(base)
	f.inputs[presetFieldMaxChildren].SetValue("0")
	got, problem := f.row()
	ck.Eq("", problem, "row() refused a zero cap")
	ck.True(got.MaxChildren != nil && got.GetMaxChildren() == 0, "0 did not survive as a cap")
}

// The provider belongs to the model chosen for it: a new model clears it.
func TestPresetFormModelChangeClearsTheProvider(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	ck.Eq("text-1", row.GetProvider(), "fixture provider")
	f := newPresetForm(row)
	f.setModel("deepseek/chat")
	got, problem := f.row()
	ck.Eq("", problem, "row() refused the form")
	ck.Eq("deepseek/chat", got.GetModel(), "the picked model")
	ck.Eq("", got.GetProvider(), "the old provider outlived the model it belonged to")
}

// A new form opens with no changes, so esc closes it without asking; a form
// opened on a preset has none either until something is typed.
func TestPresetFormHasNoChangesUntilEdited(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.False(newPresetForm(nil).hasChanges(), "a fresh new-preset form reports changes")
	ck.False(newPresetForm(filledPresetRow(t, presets.KindFundi)).hasChanges(),
		"a form opened on a preset reports changes before any edit")

	f := newPresetForm(nil)
	f.inputs[presetFieldName].SetValue("mine")
	ck.True(f.hasChanges(), "typing a name is not a change")
}

// A duplicate carries everything but the identity: no name, no version, no
// timestamps and no author, so saving writes a second preset.
func TestPresetFormDuplicateClearsTheIdentity(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	ck.True(row.GetVersion() != 0 && row.GetCreatedAt() != nil && row.GetWrittenByChild() != "",
		"fixture has no identity to clear")

	f := duplicatePresetForm(row)
	ck.True(f.original == nil, "a duplicate is not a new preset")
	got, problem := f.row()
	ck.Eq("", problem, "row() refused the duplicate")
	ck.Eq("", got.GetName(), "the duplicate kept the name")
	ck.Eq(int64(0), got.GetVersion(), "the duplicate kept the version")
	ck.True(got.GetCreatedAt() == nil, "the duplicate kept created_at")
	ck.True(got.GetDeletedAt() == nil, "the duplicate kept deleted_at")
	ck.Eq("", got.GetWrittenByChild(), "the duplicate kept the author")
	ck.Eq(row.GetDescription(), got.GetDescription(), "the duplicate lost the description")
	ck.Eq(row.GetModel(), got.GetModel(), "the duplicate lost the model")
	ck.True(proto.Equal(row.GetTools(), got.GetTools()), "the duplicate lost its tools")
}

// The kept line counts what the form carries through untouched, so an operator
// knows a save keeps them rather than dropping them.
func TestPresetFormKeptLineCountsUntouchedFields(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	f := newPresetForm(row)
	line := f.keptLine()
	ck.StrContains(line, "1 label", "kept line does not count labels: %q", line)
	ck.StrContains(line, "1 pin", "kept line does not count pins: %q", line)
	ck.StrContains(line, "system prompt", "kept line does not name the system prompt: %q", line)
	ck.StrContains(line, "appended prompt", "kept line does not name the appended prompt: %q", line)
	ck.Eq("", newPresetForm(nil).keptLine(), "a fresh form claims it keeps something")
}

// The kept line names only what the save really keeps: row() clears the system
// prompt for the kinds that cannot carry one, so the line must not promise it
// there.
func TestPresetFormKeptLineFollowsTheKindsClearingOfTheSystemPrompt(t *testing.T) {
	ck := assert.NewAborting(t)
	row := filledPresetRow(t, presets.KindFundi)
	row.SystemPrompt = "be brief"
	f := newPresetForm(row)
	ck.StrContains(f.keptLine(), "a system prompt", "the fundi form hides the prompt it keeps")

	for _, kind := range []string{presets.KindClaude, presets.KindScript} {
		f.kindIx = indexOfString(presetKinds, kind)
		line := f.keptLine()
		ck.NotStrContains(line, "system prompt",
			"the %s form promises a system prompt its save clears: %q", kind, line)
		ck.StrContains(line, "appended prompt",
			"the %s form lost the appended prompt, which every kind keeps: %q", kind, line)
	}

	f.kindIx = indexOfString(presetKinds, presets.KindFundi)
	ck.StrContains(f.keptLine(), "a system prompt", "changing the kind back did not restore the kept system prompt")
}

// A kind's hidden rows are not drawn, and the ring steps over them.
func TestPresetFormSkipsRowsTheKindDoesNotTake(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newPresetForm(&rafikiv1.PresetRow{Kind: presets.KindScript})
	ck.True(f.skipped(presetFieldModel), "a script form drew a model row")
	ck.True(f.skipped(presetFieldThinking), "a script form drew a thinking row")
	ck.True(f.skipped(presetFieldTools), "a script form drew a tools row")
	ck.False(f.skipped(presetFieldSecrets), "a script form hid its secrets row")
	ck.True(f.skipped(presetFieldMCPServers), "a script form drew an MCP servers row")

	for range presetFieldCount {
		f.moveFocus(+1)
		ck.False(f.skipped(f.focus), "the ring parked on a row the kind does not take: %s", f.focus.label())
	}
}

// The blank state of a list row is named in the form, because "blank" and
// "none" are different answers.
func TestPresetFormNamesWhatBlankMeansForTheFocusedListRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newPresetForm(filledPresetRow(t, presets.KindFundi))
	for _, tc := range []struct {
		row  presetField
		want string
	}{
		{presetFieldTools, "blank: all"},
		{presetFieldSkills, "blank: all"},
		{presetFieldMCPServers, "blank: all"},
		{presetFieldSecrets, "blank: not set"},
	} {
		f.focus = tc.row
		ck.StrContains(f.rowHint(), tc.want, "%s does not name what blank means", tc.row.label())
	}
}
