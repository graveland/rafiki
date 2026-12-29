// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/presets"

	"github.com/multigres/testkit/assert"
)

// ── the presets pane ────────────────────────────────────────────────────────
//
// The pane lists the operator's presets and saves one whole row per edit. The
// save reads the live preset first, so these tests drive the real Update path
// against a Connect server and assert on what PutPreset was handed.

// fakePresets is the control server the pane talks to.
type fakePresets struct {
	rafikiv1connect.UnimplementedControlHandler

	mu      sync.Mutex
	rows    []*rafikiv1.PresetRow
	puts    []*rafikiv1.PresetRow
	deletes []string
	nextVer int64

	listErr error
	getErr  error
	putErr  error
	delErr  error
}

func (f *fakePresets) ListPresets(context.Context, *connect.Request[rafikiv1.ListPresetsRequest]) (*connect.Response[rafikiv1.ListPresetsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	rows := make([]*rafikiv1.PresetRow, 0, len(f.rows))
	for _, r := range f.rows {
		rows = append(rows, proto.Clone(r).(*rafikiv1.PresetRow))
	}
	return connect.NewResponse(&rafikiv1.ListPresetsResponse{Rows: rows}), nil
}

func (f *fakePresets) GetPreset(_ context.Context, req *connect.Request[rafikiv1.GetPresetRequest]) (*connect.Response[rafikiv1.GetPresetResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	for _, r := range f.rows {
		if r.GetName() == req.Msg.GetName() {
			return connect.NewResponse(&rafikiv1.GetPresetResponse{
				Rows: []*rafikiv1.PresetRow{proto.Clone(r).(*rafikiv1.PresetRow)},
			}), nil
		}
	}
	return nil, connect.NewError(connect.CodeNotFound, errors.New("preset not found"))
}

func (f *fakePresets) PutPreset(_ context.Context, req *connect.Request[rafikiv1.PutPresetRequest]) (*connect.Response[rafikiv1.PutPresetResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return nil, f.putErr
	}
	f.puts = append(f.puts, proto.Clone(req.Msg.GetPreset()).(*rafikiv1.PresetRow))
	f.nextVer++
	stored := proto.Clone(req.Msg.GetPreset()).(*rafikiv1.PresetRow)
	stored.Version = f.nextVer
	replaced := false
	for i, r := range f.rows {
		if r.GetName() == stored.GetName() {
			f.rows[i] = stored
			replaced = true
			break
		}
	}
	if !replaced {
		f.rows = append(f.rows, stored)
	}
	return connect.NewResponse(&rafikiv1.PutPresetResponse{Preset: stored}), nil
}

func (f *fakePresets) DeletePreset(_ context.Context, req *connect.Request[rafikiv1.DeletePresetRequest]) (*connect.Response[rafikiv1.DeletePresetResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.delErr != nil {
		return nil, f.delErr
	}
	f.deletes = append(f.deletes, req.Msg.GetName())
	kept := f.rows[:0]
	for _, r := range f.rows {
		if r.GetName() != req.Msg.GetName() {
			kept = append(kept, r)
		}
	}
	f.rows = kept
	return connect.NewResponse(&rafikiv1.DeletePresetResponse{}), nil
}

func presetRowFixture() []*rafikiv1.PresetRow {
	return []*rafikiv1.PresetRow{
		{Name: "zeta", Kind: "fundi", Version: 1, Model: "openai/gpt-4o", Description: "the last one by name"},
		{Name: "local:reviewer", Kind: "fundi", Version: 1, Model: "deepseek/chat", Description: "reviews diffs"},
		{Name: "alpha", Kind: "fundi", Version: 1, Model: "deepseek/chat", Description: "first by name"},
		{Name: "ops:worker", Kind: "claude", Version: 1, Model: "anthropic/sonnet", Description: "does the work"},
		{Name: "local:builder", Kind: "claude", Version: 1, Description: "builds"},
	}
}

func presetsCockpit(t *testing.T, f *fakePresets) *Cockpit {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(rafikiv1connect.NewControlHandler(f))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c := NewCockpit(Options{BaseURL: srv.URL, ChildID: "c_1"})
	t.Cleanup(c.shutdown)
	c.Update(tea.WindowSizeMsg{Width: 170, Height: 40})
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)})
	return c
}

// openPresets opens the pane the way `p` does and lets the listing land.
func openPresets(t *testing.T, c *Cockpit) {
	t.Helper()
	delivered(t, c, c.openPresetsPane())
	assert.NewAborting(t).NotNil(c.presets, "the pane did not open")
}

// selectPreset parks the cursor on a named row.
func selectPreset(t *testing.T, c *Cockpit, name string) {
	t.Helper()
	for i, r := range c.presets.shown() {
		if r.GetName() == name {
			c.presets.cur = i
			return
		}
	}
	t.Fatalf("preset %q is not in the list", name)
}

func presetNames(c *Cockpit) []string {
	out := make([]string, 0, len(c.presets.shown()))
	for _, r := range c.presets.shown() {
		out = append(out, r.GetName())
	}
	return out
}

// The list shows the operator's own presets first, then the worker seats under
// their group, and each row carries name, kind, model and description.
func TestPresetsPaneListsOwnPresetsThenSeatsUnderTheirGroup(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)

	ck.EqDeep([]string{"alpha", "zeta", "local:builder", "local:reviewer", "ops:worker"}, presetNames(c),
		"the order: own presets by name, then seats under their group")

	out := paneScreen(c)
	for _, want := range []string{"alpha", "first by name", "fundi", "deepseek/chat",
		"local:", "ops:", "reviews diffs", "claude"} {
		ck.StrContains(out, want, "the list is missing")
	}
}

func TestPresetsPaneEmptyListSaysHowToMakeOne(t *testing.T) {
	c := presetsCockpit(t, &fakePresets{})
	openPresets(t, c)
	assert.NewCollecting(t).StrContains(paneScreen(c), "No presets yet. Press n to make one.",
		"the empty list does not say what to do")
}

// A reload keeps the cursor on the SAME preset: a save re-lists, and a cursor
// that jumped to row 0 would make two edits in a row a hunt.
func TestPresetsPaneReloadKeepsTheCursorOnTheSameName(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "zeta")

	delivered(t, c, presetPress(c, "r"))

	ck.Require().NotNil(c.presets.current(), "the list emptied")
	ck.Eq("zeta", c.presets.current().GetName(), "the cursor moved off the reloaded preset")
}

// `/` filters by name or model, and esc clears the filter before it closes the
// pane.
func TestPresetsPaneSlashFiltersAndEscClearsThenCloses(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)

	presetPress(c, "/")
	typeText(c, "anthropic/sonnet")
	ck.EqDeep([]string{"ops:worker"}, presetNames(c), "the filter by MODEL did not narrow the list")

	presetPress(c, "esc")
	ck.Require().NotNil(c.presets, "esc closed the pane while a filter was set")
	ck.Len(c.presets.shown(), 5, "esc did not clear the filter")

	presetPress(c, "esc")
	ck.Nil(c.presets, "a second esc did not close the empty pane")
}

// `d` asks first, in the header, and a seat's question says what refusing it
// would cost. Only an explicit y deletes.
func TestPresetsPaneDeleteNeedsTheYAndSaysWhatASeatCosts(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "local:reviewer")

	// Anything but y cancels, and the seat's question says why it matters.
	for _, answer := range []string{"esc", "n"} {
		presetPress(c, "d")
		ck.StrContains(paneScreen(c), "delete local:reviewer? y/n", "the header does not ask")
		ck.StrContains(paneScreen(c), "agents that dispatch workers to this seat will be refused",
			"a seat's delete question does not name the cost")
		presetPress(c, answer)
		ck.Len(f.deletes, 0, "%q deleted the preset", answer)
		ck.StrContains(paneScreen(c), "delete cancelled", "the cancel is not reported")
	}

	presetPress(c, "d")
	delivered(t, c, presetPress(c, "y"))
	ck.Require().Len(f.deletes, 1, "y did not delete")
	ck.Eq("local:reviewer", f.deletes[0], "the deleted preset")
	ck.StrContains(paneScreen(c), "deleted local:reviewer", "the delete is not reported")
}

// Every field of a full preset survives open and save with no edit: PutPreset
// receives the row it was opened with, byte for byte.
func TestPresetsPaneSaveKeepsEveryFieldOfAFullPreset(t *testing.T) {
	for _, kind := range presetFormKinds() {
		t.Run(kind, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := filledPresetRow(t, kind)
			f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
			c := presetsCockpit(t, f)
			openPresets(t, c)
			selectPreset(t, c, row.GetName())

			presetPress(c, "e")
			ck.Require().NotNil(c.presets.form, "e did not open the form")

			delivered(t, c, presetCtrl(c, 's'))

			ck.Require().Len(f.puts, 1, "the save did not reach PutPreset")
			ck.True(proto.Equal(row, f.puts[0]), "the saved preset differs:\n got: %v\nwant: %v", f.puts[0], row)
			ck.Nil(c.presets.form, "a successful save left the form open")
			ck.StrContains(paneScreen(c), "saved "+row.GetName()+" as version 1; it applies to the next agent",
				"the save is not confirmed with the version and the next-agent rule")
		})
	}
}

// A new preset whose name is taken is refused by the client's own read, so
// nothing is written: PutPreset would otherwise add a version of the existing
// preset instead of creating one.
func TestPresetsPaneSaveRefusesANewPresetWhoseNameExists(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)

	presetPress(c, "n")
	ck.Require().NotNil(c.presets.form, "n did not open the form")
	typeText(c, "alpha")
	delivered(t, c, presetCtrl(c, 's'))

	ck.Len(f.puts, 0, "PutPreset was called for a name that already exists")
	ck.Require().NotNil(c.presets.form, "the refusal closed the form")
	ck.StrContains(c.presets.form.err, "There is already a preset named alpha.", "the refusal text")
	ck.Eq("alpha", c.presets.form.inputs[presetFieldName].Value(), "the refusal lost what was typed")
}

// An edit whose live version is not the one the form read is refused rather
// than overwriting a change made elsewhere.
func TestPresetsPaneSaveRefusesWhenThePresetChangedElsewhere(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")
	presetPress(c, "e")

	// Another writer stores a new version while the form is open.
	f.mu.Lock()
	for _, r := range f.rows {
		if r.GetName() == "alpha" {
			r.Version = 2
		}
	}
	f.mu.Unlock()

	delivered(t, c, presetCtrl(c, 's'))

	ck.Len(f.puts, 0, "PutPreset overwrote a change made somewhere else")
	ck.Require().NotNil(c.presets.form, "the refusal closed the form")
	ck.StrContains(c.presets.form.err, "This preset was changed somewhere else. Close it and open it again.",
		"the refusal text")
}

// A preset deleted while its form was open says so and offers D, which turns
// the typed values into a new preset.
func TestPresetsPaneSaveSaysGoneAndOffersDuplicate(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")
	presetPress(c, "e")

	f.mu.Lock()
	kept := f.rows[:0]
	for _, r := range f.rows {
		if r.GetName() != "alpha" {
			kept = append(kept, r)
		}
	}
	f.rows = kept
	f.mu.Unlock()

	delivered(t, c, presetCtrl(c, 's'))

	ck.Len(f.puts, 0, "PutPreset was called for a deleted preset")
	ck.Require().NotNil(c.presets.form, "the gone refusal closed the form")
	ck.StrContains(c.presets.form.err, "This preset was deleted. Duplicate it to keep your changes.",
		"the gone refusal does not say what to do")
	ck.True(c.presets.form.gone, "the form is not marked gone")
	ck.StrContains(paneScreen(c), "D duplicate", "the gone refusal does not offer D")

	presetPress(c, "D")
	ck.Eq("", c.presets.form.inputs[presetFieldName].Value(), "D did not clear the name")
	typeText(c, "alpha-2")
	delivered(t, c, presetCtrl(c, 's'))

	ck.Require().Len(f.puts, 1, "the duplicate did not save")
	ck.Eq("alpha-2", f.puts[0].GetName(), "the duplicate saved under the wrong name")
	ck.Eq("first by name", f.puts[0].GetDescription(), "the duplicate lost what the form was editing")
}

// Another failure keeps the form open with everything typed, and shows the
// daemon's own message.
func TestPresetsPaneFailedSaveKeepsTheInput(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture(), putErr: connect.NewError(connect.CodeInternal, errors.New("disk is full"))}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")
	presetPress(c, "e")
	c.presets.form.inputs[presetFieldDescription].SetValue("typed but not saved")

	delivered(t, c, presetCtrl(c, 's'))

	ck.Require().NotNil(c.presets.form, "a failed save closed the form")
	ck.StrContains(c.presets.form.err, "disk is full", "the daemon's message is not shown")
	ck.Eq("typed but not saved", c.presets.form.inputs[presetFieldDescription].Value(),
		"the failed save lost what was typed")
}

// An answer for a pane that has been closed and reopened paints nothing: the
// listing it carries belongs to the pane it was asked by.
func TestPresetsPaneDropsAStaleListAnswer(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	old := c.presets
	presetPress(c, "esc")
	ck.Nil(c.presets, "the pane did not close")
	openPresets(t, c)
	fresh := c.presets

	// The first pane's answer arrives after the second pane opened.
	c.Update(presetsListMsg{pane: old, rows: []*rafikiv1.PresetRow{{Name: "stale", Kind: "fundi"}}})

	ck.True(c.presets == fresh, "the reopened pane was replaced")
	ck.EqDeep([]string{"alpha", "zeta", "local:builder", "local:reviewer", "ops:worker"}, presetNames(c),
		"a stale listing painted into the reopened pane")
}

// A save answer for a form that was closed meanwhile closes nothing and says
// nothing: it only re-lists the open pane, so a save that landed after the
// operator moved on still refreshes the list.
func TestPresetsPaneStaleSaveAnswerOnlyRelists(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	pane := c.presets

	// A save issued from a first form, which the operator then left for
	// another one.
	selectPreset(t, c, "alpha")
	presetPress(c, "e")
	abandoned := c.presets.form
	ck.Require().NotNil(abandoned, "e did not open the form")
	presetPress(c, "esc")
	selectPreset(t, c, "zeta")
	presetPress(c, "e")
	other := c.presets.form
	ck.Require().True(other != nil && other != abandoned, "the second form did not open")

	// The first form's answer lands now.
	c.Update(presetsSaveMsg{pane: pane, form: abandoned,
		saved: &rafikiv1.PresetRow{Name: "alpha", Version: 9}})

	ck.True(c.presets.form == other, "the stale answer closed or replaced the open form")
	ck.NotStrContains(paneScreen(c), "saved alpha", "a closed form's save was announced")
	ck.True(c.presets.notice == "", "a closed form's save set a notice")
	ck.EqDeep([]string{"alpha", "zeta", "local:builder", "local:reviewer", "ops:worker"}, presetNames(c),
		"the open list was not reloaded")
}

// D duplicates the selected preset: the form opens as new, with an empty name
// and everything else copied, and saving writes a second preset.
func TestPresetsPaneDuplicateClearsTheNameAndSavesAsNew(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")

	presetPress(c, "D")
	ck.Require().NotNil(c.presets.form, "D did not open the form")
	ck.True(c.presets.form.original == nil, "the duplicate is not a new preset")
	ck.Eq("", c.presets.form.inputs[presetFieldName].Value(), "the duplicate kept the name")
	ck.Eq("first by name", c.presets.form.inputs[presetFieldDescription].Value(), "the duplicate lost the description")

	typeText(c, "alpha-copy")
	delivered(t, c, presetCtrl(c, 's'))

	ck.Require().Len(f.puts, 1, "the duplicate did not save")
	ck.Eq("alpha-copy", f.puts[0].GetName(), "the duplicate saved under the wrong name")
	ck.Eq(int64(0), f.puts[0].GetVersion(), "the duplicate carried the source's version")
	ck.Eq("first by name", f.puts[0].GetDescription(), "the duplicate lost the description")
}

// esc closes an untouched form straight away and asks on a changed one.
func TestPresetsPaneEscAsksOnlyWhenThereAreChanges(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")

	presetPress(c, "e")
	presetPress(c, "esc")
	ck.Nil(c.presets.form, "esc closed nothing on an untouched form")

	presetPress(c, "e")
	c.presets.form.inputs[presetFieldDescription].SetValue("edited")
	presetPress(c, "esc")
	ck.Require().NotNil(c.presets.form, "esc with changes closed the form without asking")
	ck.StrContains(paneScreen(c), "discard the changes? y/n", "esc with changes did not ask")

	presetPress(c, "n")
	ck.Require().NotNil(c.presets.form, "n discarded the changes")
	ck.Eq("edited", c.presets.form.inputs[presetFieldDescription].Value(), "the cancelled ask lost the edit")

	presetPress(c, "esc")
	presetPress(c, "y")
	ck.Nil(c.presets.form, "y did not discard the form")
}

// A paste lands in the focused text row and not in the prompt box behind the
// pane, and a paste on a row that takes no text is swallowed.
func TestPresetsPanePasteLandsInTheFocusedRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)

	presetPress(c, "n")
	ck.Require().NotNil(c.presets.form, "n did not open the form")
	ck.Eq(presetFieldName, c.presets.form.focus, "a new form does not start on the name row")

	c.Update(tea.PasteMsg{Content: "gamma"})
	ck.Eq("gamma", c.presets.form.inputs[presetFieldName].Value(), "the paste did not reach the name row")
	ck.Eq("", c.ta.Value(), "the paste leaked into the prompt box behind the pane")

	// The kind row takes no text: a paste there is dropped.
	for c.presets.form.focus != presetFieldKind {
		presetPress(c, "tab")
	}
	c.Update(tea.PasteMsg{Content: "claude"})
	ck.Eq(presets.KindFundi, c.presets.form.kind(), "a paste changed the kind row")
	ck.Eq("", c.ta.Value(), "the paste leaked into the prompt box behind the pane")
}

// Control characters in a preset's name, description and model are never drawn
// raw: agents can write presets, so the list and the form treat them as
// untrusted text.
func TestPresetsPaneDoesNotDrawControlCharactersRaw(t *testing.T) {
	ck := assert.NewCollecting(t)
	row := &rafikiv1.PresetRow{
		Name:        "alpha",
		Kind:        "fundi",
		Version:     1,
		Model:       "evil\x1b[2Jmodel",
		Description: "desc\x1b[31mred\x07bell",
	}
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)

	list := paneScreen(c)
	ck.NotStrContains(list, "\x1b[2J", "the model's escape sequence reached the screen")
	ck.NotStrContains(list, "\x07", "the description's bell reached the screen")

	presetPress(c, "e")
	form := paneScreen(c)
	ck.NotStrContains(form, "\x1b[2J", "the model's escape sequence reached the form")
	ck.NotStrContains(form, "\x1b[31m", "the description's colour escape reached the form")
	ck.NotStrContains(form, "\x07", "the description's bell reached the form")
}

// The model picker is shared by two forms: a chosen model goes to the form
// that opened it, and closing it returns there.
func TestPresetsPaneModelPickerReturnsToThePresetForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	seedModels(c, presets.KindFundi, modelRows())
	openPresets(t, c)
	selectPreset(t, c, "alpha")
	presetPress(c, "e")

	form := c.presets.form
	presetCtrl(c, 'f')
	ck.Require().NotNil(c.picker, "ctrl+f on the preset form did not open the picker")
	ck.Eq(pickerPresetForm, c.picker.target, "the picker does not name the preset form as its target")

	// The picker answers with its highlighted model.
	picked := c.picker.selected()
	ck.True(picked != "", "the picker highlighted nothing")
	presetPress(c, "enter")

	ck.Nil(c.picker, "enter did not close the picker")
	ck.True(c.presets.form == form, "closing the picker did not return to the preset form")
	ck.Eq(picked, form.inputs[presetFieldModel].Value(), "the picked model did not land in the preset form's model row")
	ck.Eq("", form.inputs[presetFieldProvider].Value(), "the picked model did not clear the provider")

	// And the next key goes to the form, not to the cockpit behind it.
	before := form.inputs[form.focusRow()].Value()
	presetPress(c, "x")
	if form.choiceRow() {
		ck.Eq(before, form.inputs[form.focusRow()].Value(), "a key changed a text row")
	} else {
		ck.Eq(before+"x", form.inputs[form.focusRow()].Value(), "the key did not reach the preset form")
	}
}

// The create form's own picker is unchanged: the chosen model lands in its
// model row and the form advances to the next row.
func TestPresetsPaneModelPickerStillReturnsToTheCreateForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	seedModels(c, c.form.kind(), modelRows())
	focusModelRow(c)

	presetCtrl(c, 'f')
	ck.Require().NotNil(c.picker, "^F on the model row did not open the picker")
	ck.Eq(pickerSpawnForm, c.picker.target, "the picker does not name the create form as its target")

	picked := c.picker.selected()
	presetPress(c, "enter")

	ck.Nil(c.picker, "enter did not close the picker")
	ck.Eq(picked, c.form.inputs[fieldModel].Value(), "the picked model did not land in the create form")
	ck.NotEq(fieldModel, c.form.focus, "the create form stayed on the model row; ⏎ would reopen the picker")
}

// ⏎ walks the form's rows rather than saving, and keys are ignored while a
// save is in flight: the answer belongs to the row already sent.
func TestPresetsPaneEnterDoesNotSaveAndASaveInFlightIgnoresKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")
	presetPress(c, "enter")
	ck.Require().NotNil(c.presets.form, "⏎ did not open the edit form")

	before := c.presets.form.focus
	presetPress(c, "enter")
	ck.Eq(0, len(f.puts), "⏎ saved the preset")
	ck.NotEq(before, c.presets.form.focus, "⏎ did not move to the next row")

	// Start a save and do not let its answer land yet.
	_, save := c.Update(ctrlKey('s'))
	ck.Require().NotNil(save, "ctrl+s issued no save")
	ck.True(c.presets.form.busy, "the form is not busy while its save runs")

	typed := c.presets.form.inputs[presetFieldDescription].Value()
	presetPress(c, "x")
	presetPress(c, "esc")
	ck.Require().NotNil(c.presets.form, "a key edited or closed the form while the save ran")
	ck.Eq(typed, c.presets.form.inputs[presetFieldDescription].Value(),
		"a key reached the form while its save ran")
	delivered(t, c, save)
	ck.True(c.presets.form == nil, "the save's answer did not close the form")
}

// A capital D is a character the operator is typing, not a verb, on every
// form but the gone refusal: a text row that cannot receive it loses text.
func TestPresetsPaneCapitalDIsTypableInATextRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)

	// A new form starts on the name row, which takes text.
	presetPress(c, "n")
	ck.Require().NotNil(c.presets.form, "n did not open the form")
	typeText(c, "Draft a roster")
	ck.Eq("Draft a roster", c.presets.form.inputs[presetFieldName].Value(),
		"a capital D did not reach the name row")

	// An ordinary edit form: the description row takes text, and D must not
	// turn the form into a duplicate.
	presetPress(c, "esc")
	presetPress(c, "y")
	ck.Require().True(c.presets.form == nil, "esc then y did not discard the new form")
	selectPreset(t, c, "alpha")
	presetPress(c, "e")
	ck.Require().NotNil(c.presets.form, "e did not open the edit form")
	form := c.presets.form
	ck.Eq(presetFieldDescription, form.focus, "the edit form does not open on the description row")
	before := form.inputs[presetFieldDescription].Value()
	typeText(c, "Draft")
	ck.Eq(before+"Draft", form.inputs[presetFieldDescription].Value(), "a capital D did not reach the description row")
	ck.True(c.presets.form == form && form.original != nil,
		"a capital D turned the edit form into a duplicate")
	ck.Eq("alpha", form.original.GetName(), "the edit form's original changed")

	// A duplicated form: the name is text again.
	presetPress(c, "esc")
	presetPress(c, "y")
	ck.Require().True(c.presets.form == nil, "esc then y did not discard the edit")
	selectPreset(t, c, "alpha")
	presetPress(c, "D")
	ck.Require().NotNil(c.presets.form, "D on the list did not duplicate")
	typeText(c, "D")
	ck.Eq("D", c.presets.form.inputs[presetFieldName].Value(), "a capital D did not reach the duplicate's name row")
	ck.True(c.presets.form.original == nil, "typing a capital D turned the duplicate back into an edit")
}

// A paste is a second way into the form's inputs, so it is dropped while a
// save runs exactly as the keys are.
func TestPresetsPanePasteIsIgnoredWhileASaveRuns(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakePresets{rows: presetRowFixture()}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	selectPreset(t, c, "alpha")
	presetPress(c, "e")
	ck.Require().NotNil(c.presets.form, "e did not open the edit form")
	form := c.presets.form
	before := form.inputs[form.focusRow()].Value()

	_, save := c.Update(ctrlKey('s'))
	ck.Require().NotNil(save, "ctrl+s issued no save")
	ck.True(c.presets.busy, "the pane is not busy while a save runs")

	c.Update(tea.PasteMsg{Content: "pasted-mid-save"})

	ck.Eq(before, form.inputs[form.focusRow()].Value(), "a paste edited the form while its save ran")
	ck.Eq("", c.ta.Value(), "the paste leaked into the prompt box behind the pane")
	delivered(t, c, save)
	ck.True(c.presets.form == nil, "the save's answer did not close the form")
}

// ── helpers ─────────────────────────────────────────────────────────────────

// presetPress sends one key through the cockpit's own Update path, so the modal
// precedence is what is exercised. The command it returns is only delivered
// where a test is waiting for an answer: a text input's blink is not one.
func presetPress(c *Cockpit, key string) tea.Cmd {
	_, cmd := c.Update(keyMsg(key))
	return cmd
}

// presetCtrl sends a ctrl chord the same way and hands back the command, for
// the ones that issue an RPC.
func presetCtrl(c *Cockpit, r rune) tea.Cmd {
	_, cmd := c.Update(ctrlKey(r))
	return cmd
}
