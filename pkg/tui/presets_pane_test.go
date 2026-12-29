// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"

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

	// The Claude-tools checklist's daemon side: a child listing, a planned
	// listing and the choice_only baseline answer (which can fail alone).
	listResp      *rafikiv1.ListClaudeToolsResponse
	planResp      *rafikiv1.ListClaudeToolsResponse
	planErr       error
	planChoiceErr error
	plans         []*rafikiv1.ListClaudeToolsRequest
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

func (f *fakePresets) ListClaudeTools(_ context.Context, req *connect.Request[rafikiv1.ListClaudeToolsRequest]) (*connect.Response[rafikiv1.ListClaudeToolsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Msg.GetSpawn() == nil {
		if f.listResp == nil {
			return nil, connect.NewError(connect.CodeUnimplemented, errors.New("no listing"))
		}
		return connect.NewResponse(proto.Clone(f.listResp).(*rafikiv1.ListClaudeToolsResponse)), nil
	}
	f.plans = append(f.plans, req.Msg)
	err := f.planErr
	if req.Msg.GetChoiceOnly() && f.planChoiceErr != nil {
		err = f.planChoiceErr
	}
	if err != nil {
		return nil, err
	}
	if f.planResp == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("no plan answer"))
	}
	return connect.NewResponse(proto.Clone(f.planResp).(*rafikiv1.ListClaudeToolsResponse)), nil
}

func (f *fakePresets) planRequests() []*rafikiv1.ListClaudeToolsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*rafikiv1.ListClaudeToolsRequest{}, f.plans...)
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
	pickerScreen := paneScreen(c)
	ck.StrContains(pickerScreen, "esc back", "the open picker is not drawn over the preset form")
	ck.NotStrContains(pickerScreen, "Edit preset alpha", "the preset form is drawn instead of the open picker")

	// The picker answers with its highlighted model.
	picked := c.picker.selected()
	ck.True(picked != "", "the picker highlighted nothing")
	presetPress(c, "enter")

	ck.Nil(c.picker, "enter did not close the picker")
	ck.True(c.presets.form == form, "closing the picker did not return to the preset form")
	ck.Eq(picked, form.inputs[presetFieldModel].Value(), "the picked model did not land in the preset form's model row")
	ck.Eq("", form.inputs[presetFieldProvider].Value(), "the picked model did not clear the provider")
	ck.StrContains(paneScreen(c), "Edit preset alpha", "the preset form did not come back after enter")
	ck.NotStrContains(paneScreen(c), "esc back", "the picker is still drawn after enter")

	// And the next key goes to the form, not to the cockpit behind it.
	before := form.inputs[form.focusRow()].Value()
	presetPress(c, "x")
	if form.choiceRow() {
		ck.Eq(before, form.inputs[form.focusRow()].Value(), "a key changed a text row")
	} else {
		ck.Eq(before+"x", form.inputs[form.focusRow()].Value(), "the key did not reach the preset form")
	}

	// Closing the picker with esc also draws the preset form again.
	presetCtrl(c, 'f')
	ck.Require().NotNil(c.picker, "ctrl+f did not reopen the picker")
	ck.StrContains(paneScreen(c), "esc back", "the reopened picker is not drawn over the preset form")
	presetPress(c, "esc")
	ck.Nil(c.picker, "esc did not close the picker")
	ck.StrContains(paneScreen(c), "Edit preset alpha", "the preset form did not come back after esc")
	ck.NotStrContains(paneScreen(c), "esc back", "the picker is still drawn after esc")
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
// save runs exactly as the keys are — and it must not kick off a planned-spawn
// ask for the executor or tools-directory row either.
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

// A paste during a save on the tools-directory row issues no planned-spawn
// ask: the paste itself is dropped, so nothing changed for the ask to follow.
func TestPresetsPanePasteDuringASaveIssuesNoPlannedSpawnAsk(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")
	focusPresetField(t, c, presetFieldClaudeToolsDir)
	form.inputs[presetFieldClaudeToolsDir].SetValue("/tmp/orig")
	asked := form.claudeTools.asked
	plansBefore := len(f.planRequests())

	_, save := c.Update(ctrlKey('s'))
	ck.Require().NotNil(save, "ctrl+s issued no save")
	ck.True(c.presets.busy, "the pane is not busy while a save runs")

	_, cmd := c.Update(tea.PasteMsg{Content: "/tmp/pasted"})
	ck.Eq("/tmp/orig", form.inputs[presetFieldClaudeToolsDir].Value(),
		"a paste edited the tools-directory row while its save ran")
	ck.Eq(asked, form.claudeTools.asked, "a paste during a save re-asked the planned spawn")
	delivered(t, c, cmd)
	ck.Eq(plansBefore, len(f.planRequests()), "a paste during a save issued a planned-spawn ask")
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

// ── Claude's own tools, prompts, labels and pins in the preset form ─────────
//
// The preset form edits a clone of the preset row, and these drive the real
// Update path against a fake Control server, so what PutPreset is handed is
// what the operator chose.

// claudePresetRow is a claude preset fixture with the fields the tool
// checklist and prompts read.
func claudePresetRow(name string) *rafikiv1.PresetRow {
	return &rafikiv1.PresetRow{
		Name: name, Kind: presets.KindClaude, Version: 1,
		Model: "anthropic/sonnet", Description: "a claude preset", Executor: "os=linux",
	}
}

// focusPresetField moves the form's focus onto row.
func focusPresetField(t *testing.T, c *Cockpit, row presetField) {
	t.Helper()
	f := c.presets.form
	ck := assert.NewAborting(t)
	ck.Require().NotNil(f, "no preset form is open")
	for range presetFieldCount {
		if f.focus == row {
			return
		}
		f.moveFocus(+1)
	}
	ck.Eq(row, f.focus, "could not focus the %s row", row.label())
}

// deliverPresetCmd folds a command into the cockpit, dropping cursor-blink
// messages: their Update reschedules another blink, so running them recursively
// never ends.
func deliverPresetCmd(t *testing.T, c *Cockpit, cmd tea.Cmd) {
	t.Helper()
	if cmd == nil {
		return
	}
	switch m := cmd().(type) {
	case tea.BatchMsg:
		for _, sub := range m {
			deliverPresetCmd(t, c, sub)
		}
	case nil:
	default:
		if typ := fmt.Sprintf("%T", m); strings.Contains(strings.ToLower(typ), "blink") {
			return
		}
		_, next := c.Update(m)
		deliverPresetCmd(t, c, next)
	}
}

// openPresetEdit opens the edit form for a named preset through the e key and
// lets its planned-spawn answer land.
func openPresetEdit(t *testing.T, c *Cockpit, name string) *presetForm {
	t.Helper()
	selectPreset(t, c, name)
	deliverPresetCmd(t, c, presetPress(c, "e"))
	ck := assert.NewAborting(t)
	ck.Require().NotNil(c.presets.form, "e did not open the edit form")
	return c.presets.form
}

// openPresetClaudeChecklist opens the tool checklist from the form's row and
// lets its listing land.
func openPresetClaudeChecklist(t *testing.T, c *Cockpit) *claudeToolsPane {
	t.Helper()
	focusPresetField(t, c, presetFieldClaudeTools)
	deliverPresetCmd(t, c, presetPress(c, "enter"))
	ck := assert.NewAborting(t)
	ck.Require().NotNil(c.claudeTools, "⏎ on the Claude's-own-tools row did not open the checklist")
	ck.Require().NotNil(c.claudeTools.resp, "the checklist's listing did not land")
	return c.claudeTools
}

// selectChecklistRow parks the checklist cursor on the first row match picks.
func selectChecklistRow(t *testing.T, c *Cockpit, match func(claudeToolsRow) bool) {
	t.Helper()
	p := c.claudeTools
	ck := assert.NewAborting(t)
	ck.Require().NotNil(p, "the checklist is not open")
	for i, r := range p.rows() {
		if match(r) {
			p.cur = i
			return
		}
	}
	ck.Require().True(false, "the checklist has no matching row")
}

func selectServerRow(t *testing.T, c *Cockpit, name string) {
	selectChecklistRow(t, c, func(r claudeToolsRow) bool {
		return r.kind == claudeRowServer && r.server.GetName() == name
	})
}

func selectBuiltinRow(t *testing.T, c *Cockpit, name string) {
	selectChecklistRow(t, c, func(r claudeToolsRow) bool {
		return r.kind == claudeRowBuiltin && r.builtin == name
	})
}

func presetToolAnswer(servers, tools []string) *rafikiv1.ListClaudeToolsResponse {
	return claudeToolsPlanAnswer(claudeChoiceSourceDefault, servers, tools)
}

// claudePresetFake answers both the planned listing and the choice_only ask
// with the same full listing, so a test can set the daemon's default lists.
func claudePresetFake(rows []*rafikiv1.PresetRow, defaults *rafikiv1.ListClaudeToolsResponse) *fakePresets {
	listing := planListingOf(defaults)
	return &fakePresets{rows: rows, planResp: listing, listResp: listing}
}

// Rule 1: the checklist starts from the preset's stored list, and for an unset
// list from the daemon's default, ticked.
func TestPresetClaudeToolsChecklistStartsFromStoredAndDefaultLists(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"linear"}}
	// Tools unset: starts from the daemon's default.
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill", "WebSearch"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	openPresetEdit(t, c, "solo")
	p := openPresetClaudeChecklist(t, c)

	linear := claudeListingServer(p.resp, "claude_ai_Linear")
	docs := claudeListingServer(p.resp, "claude_docs")
	ck.Require().True(linear != nil && docs != nil, "the listing has both servers")
	ck.Eq(boxOn, p.sel.serverState(linear), "the stored server is ticked")
	ck.Eq(boxOff, p.sel.serverState(docs), "the default server is not ticked when the preset states servers")
	ck.Eq(boxOn, p.sel.builtinState("Skill"), "the default built-in is ticked for an unset list")
	ck.Eq(boxOn, p.sel.builtinState("WebSearch"), "the default built-in is ticked for an unset list")
	ck.Eq(boxOff, p.sel.builtinState("TaskStop"), "an unchosen built-in is not ticked")
}

// Rule 2: an untouched stored list stays byte for byte (also a name the
// machine lacks), and an unset list stays unset; changing the other list
// leaves them alone.
func TestPresetClaudeToolsUntouchedListStaysAsStored(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_ai_Linear"}}
	row.ClaudeTools = &rafikiv1.StringList{Items: []string{"Skill"}}
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill", "WebSearch"})
	c := presetsCockpit(t, claudePresetFake([]*rafikiv1.PresetRow{row}, defaults))
	openPresets(t, c)
	f := openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)

	// An unchanged checklist keeps both stored lists byte for byte.
	presetCtrl(c, 's')
	ck.Nil(c.claudeTools, "ctrl+s returns to the form")
	got, problem := f.row()
	ck.Eq("", problem, "row() after an unchanged checklist")
	ck.EqDeep([]string{"claude_ai_Linear"}, got.GetClaudeMcpServers().GetItems(), "the stored servers keep their exact spelling")
	ck.EqDeep([]string{"Skill"}, got.GetClaudeTools().GetItems(), "the stored tools stay")
	ck.False(f.hasChanges(), "an untouched checklist reported a change")

	// Changing one list leaves the other stored byte for byte.
	openPresetClaudeChecklist(t, c)
	selectBuiltinRow(t, c, "WebSearch")
	presetPress(c, "space")
	presetCtrl(c, 's')
	got, problem = f.row()
	ck.Eq("", problem, "row() after changing only tools")
	ck.EqDeep([]string{"claude_ai_Linear"}, got.GetClaudeMcpServers().GetItems(), "the untouched servers stay byte for byte")
	ck.EqDeep([]string{"Skill", "WebSearch"}, got.GetClaudeTools().GetItems(), "the changed tools")
}

// A stored list with a name the machine lacks is kept byte for byte and drawn
// as a not-here row; an unset list stays unset on an untouched save.
func TestPresetClaudeToolsUnknownStoredNameAndUnsetListStay(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"ghost"}}
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	c := presetsCockpit(t, claudePresetFake([]*rafikiv1.PresetRow{row}, defaults))
	openPresets(t, c)
	f := openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)

	selectChecklistRow(t, c, func(r claudeToolsRow) bool {
		return r.kind == claudeRowNotHereServer && r.entry == "ghost"
	})
	presetCtrl(c, 's')
	got, problem := f.row()
	ck.Eq("", problem, "row() after an unchanged checklist with an unknown name")
	ck.EqDeep([]string{"ghost"}, got.GetClaudeMcpServers().GetItems(), "an unknown stored name is kept byte for byte")
	ck.True(got.GetClaudeTools() == nil, "an unset tools list stayed unset: %v", got.GetClaudeTools())

	// A stored list equal to the default stays present as it was.
	row2 := claudePresetRow("matches")
	row2.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_docs"}}
	c2 := presetsCockpit(t, claudePresetFake([]*rafikiv1.PresetRow{row2}, defaults))
	openPresets(t, c2)
	f2 := openPresetEdit(t, c2, "matches")
	openPresetClaudeChecklist(t, c2)
	presetCtrl(c2, 's')
	got2, problem := f2.row()
	ck.Eq("", problem, "row() after an unchanged checklist")
	ck.EqDeep([]string{"claude_docs"}, got2.GetClaudeMcpServers().GetItems(), "a stored list equal to the default stays stored")
	ck.True(got2.GetClaudeTools() == nil, "the unset tools list stayed unset: %v", got2.GetClaudeTools())
}

// Rule 2 (second half): a CHANGED list is kept also when it equals the default.
func TestPresetClaudeToolsChangedListEqualToTheDefaultIsKept(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_ai_Linear"}}
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	c := presetsCockpit(t, claudePresetFake([]*rafikiv1.PresetRow{row}, defaults))
	openPresets(t, c)
	f := openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)

	// Move the choice to the daemon's default: uncheck linear, check docs.
	selectServerRow(t, c, "claude_ai_Linear")
	presetPress(c, "space")
	selectServerRow(t, c, "claude_docs")
	presetPress(c, "space")
	presetCtrl(c, 's')

	got, problem := f.row()
	ck.Eq("", problem, "row() after keeping the default list")
	ck.EqDeep([]string{"claude_docs"}, got.GetClaudeMcpServers().GetItems(), "a changed list is kept even when it equals the default")
	ck.True(got.GetClaudeTools() == nil, "the untouched unset tools list stayed unset: %v", got.GetClaudeTools())
	ck.True(f.hasChanges(), "a kept change is a change")
}

// Rule 4: an explicit none is a present empty list, never unset.
func TestPresetClaudeToolsExplicitNoneIsAPresentEmptyList(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"linear"}}
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)

	selectServerRow(t, c, "claude_ai_Linear")
	presetPress(c, "space")
	presetCtrl(c, 's')

	got, problem := form.row()
	ck.Eq("", problem, "row() with an explicit none")
	ck.Require().True(got.GetClaudeMcpServers() != nil, "an explicit none is a present list, not unset")
	ck.Eq(0, len(got.GetClaudeMcpServers().GetItems()), "an explicit none has no entries")
	ck.True(got.GetClaudeTools() == nil, "the untouched tools list stayed unset")

	delivered(t, c, presetCtrl(c, 's'))
	ck.Require().Len(f.puts, 1, "the save did not reach PutPreset")
	ck.Require().True(f.puts[0].GetClaudeMcpServers() != nil, "PutPreset got an unset servers list for an explicit none")
	ck.Eq(0, len(f.puts[0].GetClaudeMcpServers().GetItems()), "PutPreset's explicit none is empty")
	ck.True(f.puts[0].GetClaudeTools() == nil, "PutPreset changed the untouched tools list")
}

// Rule 3: d makes both lists unset.
func TestPresetClaudeToolsDUnsetsBothLists(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"linear"}}
	row.ClaudeTools = &rafikiv1.StringList{Items: []string{"Skill"}}
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)

	// Change something first, then d must still make both unset.
	selectBuiltinRow(t, c, "WebSearch")
	presetPress(c, "space")
	_, cmd := c.Update(keyMsg("d"))
	ck.Nil(cmd, "d asks nothing new")
	ck.Nil(c.claudeTools, "d returns to the form")
	got, problem := form.row()
	ck.Eq("", problem, "row() after d")
	ck.True(got.GetClaudeMcpServers() == nil, "d did not make the servers unset: %v", got.GetClaudeMcpServers())
	ck.True(got.GetClaudeTools() == nil, "d did not make the tools unset: %v", got.GetClaudeTools())
	ck.True(form.hasChanges(), "d cleared stored lists: %v", form.hasChanges())

	delivered(t, c, presetCtrl(c, 's'))
	ck.Require().Len(f.puts, 1, "the save did not reach PutPreset")
	ck.True(f.puts[0].GetClaudeMcpServers() == nil, "PutPreset got servers after d")
	ck.True(f.puts[0].GetClaudeTools() == nil, "PutPreset got tools after d")
}

// The planned spawn the checklist asks about is the preset form's kind,
// directory, executor rule and workspace tools, never the preset's own name,
// and the baseline ask leaves both lists out.
func TestPresetClaudeToolsAskedSpawnUsesTheFormRowsNotThePresetName(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	row.Executor = "os=linux"
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")

	form.inputs[presetFieldClaudeToolsDir].SetValue("/tmp/preset-work")
	ck.False(form.hasChanges(), "the list tools in directory is not part of the preset")
	form.workspaceIx = indexOfString(presetWorkspaceOptions, protocol.WorkspaceToolsNative)
	delivered(t, c, c.presetClaudeToolsPlanAsk(form, true))
	plans := f.planRequests()
	ck.Require().True(len(plans) > 0, "no planned ask reached the daemon")
	ask := plans[len(plans)-1]
	ck.True(ask.GetChoiceOnly(), "the baseline ask is choice_only")
	spawn := ask.GetSpawn()
	ck.Require().NotNil(spawn, "the ask carries a planned spawn")
	ck.Eq(protocol.KindClaude, spawn.GetKind(), "planned kind")
	ck.Eq("/tmp/preset-work", spawn.GetCwd(), "the directory row is the cwd")
	ck.Eq("os=linux", spawn.GetExecutorSelector(), "the executor rule row is the selector")
	ck.Eq(protocol.WorkspaceToolsNative, spawn.GetWorkspaceTools(), "the workspace tools row rides verbatim")
	ck.Eq("", spawn.GetPreset(), "the planned spawn never names the preset")
	ck.True(spawn.GetClaudeMcpServers() == nil && spawn.GetClaudeTools() == nil, "the baseline ask leaves both lists out")

	// The listing itself names the same planned spawn.
	focusPresetField(t, c, presetFieldClaudeTools)
	presetPress(c, "enter")
	delivered(t, c, c.fetchClaudeToolsCmd(c.claudeTools, c.claudeTools.seq, false))
	plans = f.planRequests()
	listing := plans[len(plans)-1]
	ck.False(listing.GetChoiceOnly(), "the listing is not choice_only")
	ck.Eq("/tmp/preset-work", listing.GetSpawn().GetCwd(), "the listing is for the same directory")
	ck.Eq("", listing.GetSpawn().GetPreset(), "the listing never names the preset")
	ck.True(listing.GetSpawn().GetClaudeMcpServers() == nil && listing.GetSpawn().GetClaudeTools() == nil, "the listing leaves both lists out")
}

// The checklist title says "preset X" and names the machine from the answer;
// a save keeps the choice with no restart line and no confirmation.
func TestPresetClaudeToolsTitleAndNoRestartLineOrConfirmation(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	c := presetsCockpit(t, claudePresetFake([]*rafikiv1.PresetRow{row}, defaults))
	openPresets(t, c)
	openPresetEdit(t, c, "solo")
	openPresetClaudeChecklist(t, c)

	out := paneScreen(c)
	ck.StrContains(out, "Claude tools  preset solo", "the title names the preset")
	ck.StrContains(out, "greyshift", "the title names the machine from the answer")
	ck.NotStrContains(out, claudeToolsRestartLine, "a preset checklist shows no restart line")
	ck.StrContains(out, "ctrl+s keep", "the preset checklist footer says ctrl+s keeps")

	// An unchanged ctrl+s closes and asks for no confirmation.
	_, cmd := c.Update(ctrlKey('s'))
	ck.Nil(cmd, "keeping a preset choice asks nothing")
	ck.Nil(c.claudeTools, "ctrl+s returns to the form")
	ck.Eq("", c.presets.form.err, "no confirmation or refusal was raised")

	// Space on the row opens the checklist as ⏎ does.
	deliverPresetCmd(t, c, presetPress(c, "space"))
	ck.Require().NotNil(c.claudeTools, "space on the Claude's-own-tools row opens the checklist")
	presetPress(c, "esc")
	ck.Nil(c.claudeTools, "esc closes the checklist")
}

// An older daemon cannot plan the checklist: the row says so, neither ⏎ nor
// space opens it, and the stored lists stay what they were.
func TestPresetClaudeToolsOlderDaemonRowSaysSoAndKeepsStoredLists(t *testing.T) {
	for name, answer := range map[string]error{
		"without the verb":           connect.NewError(connect.CodeUnimplemented, errors.New("unknown method")),
		"for an existing agent only": connect.NewError(connect.CodeInvalidArgument, errors.New("child_id is required")),
	} {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := claudePresetRow("solo")
			row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"linear"}}
			row.ClaudeTools = &rafikiv1.StringList{Items: []string{"Skill"}}
			f := claudePresetFake([]*rafikiv1.PresetRow{row}, presetToolAnswer([]string{"claude_docs"}, nil))
			f.planErr = answer
			c := presetsCockpit(t, f)
			openPresets(t, c)
			form := openPresetEdit(t, c, "solo")

			ck.True(form.claudeTools.unimplemented, "the daemon cannot plan the checklist")
			ck.Eq("needs a newer daemon", form.claudeToolsSummary(), "the row's value")
			ck.StrContains(paneScreen(c), "needs a newer daemon", "the row says so")

			focusPresetField(t, c, presetFieldClaudeTools)
			ck.Nil(presetPress(c, "enter"), "⏎ opened nothing on an older daemon")
			ck.Nil(c.claudeTools, "no checklist on an older daemon")
			ck.Nil(presetPress(c, "space"), "space opened nothing on an older daemon")
			ck.Nil(c.claudeTools, "no checklist on an older daemon")

			got, problem := form.row()
			ck.Eq("", problem, "row() on an older daemon")
			ck.EqDeep([]string{"linear"}, got.GetClaudeMcpServers().GetItems(), "the stored servers were kept")
			ck.EqDeep([]string{"Skill"}, got.GetClaudeTools().GetItems(), "the stored tools were kept")
		})
	}
}

// A baseline answer for older values, or for a closed form, is dropped.
func TestPresetClaudeToolsStaleAnswersAreDropped(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")
	ck.True(form.claudeTools.answer() != nil, "the first answer landed")

	// A change starts a newer ask; an answer for the old seq is dropped.
	form.inputs[presetFieldClaudeToolsDir].SetValue("/tmp/other")
	ck.Require().NotNil(c.presetClaudeToolsPlanAsk(form, false), "the changed directory re-asks")
	oldSeq := form.claudeTools.seq - 1
	ck.Nil(form.claudeTools.answer(), "an answer for older values is no longer shown")
	late := presetToolAnswer([]string{"linear"}, []string{"all"})
	c.Update(presetClaudeToolsPlanMsg{origin: form, seq: oldSeq, resp: late})
	ck.Nil(form.claudeTools.answer(), "a late answer for older values was installed")

	// The answer for the current values lands.
	f.mu.Lock()
	f.planResp = planListingOf(late)
	f.mu.Unlock()
	_, cmd := c.Update(presetClaudeToolsPlanTickMsg{origin: form, seq: form.claudeTools.seq})
	delivered(t, c, cmd)
	ck.Require().NotNil(form.claudeTools.answer(), "the answer for the current values")
	ck.Require().NotNil(form.claudeTools.answer().GetChosenMcpServers(), "the current answer's chosen servers")
	ck.EqDeep([]string{"linear"}, form.claudeTools.answer().GetChosenMcpServers().GetItems(), "the current answer")

	// A closed form's answer is dropped.
	closed := form
	presetPress(c, "esc")
	presetPress(c, "y")
	ck.Nil(c.presets.form, "the form did not close")
	ck.NotPanics(func() {
		c.Update(presetClaudeToolsPlanMsg{origin: closed, seq: closed.claudeTools.seq, resp: late})
	})
	ck.Nil(c.presets.form, "an answer for a closed form reopened it")
}

// ── prompts, labels and pins through the operator's editor ──────────────────

// launchPresetEditor presses ⏎ on the focused action row and returns its
// editor launch.
func launchPresetEditor(t *testing.T, c *Cockpit) textEditorLaunch {
	t.Helper()
	_, cmd := c.Update(keyMsg("enter"))
	ck := assert.NewAborting(t)
	ck.Require().NotNil(cmd, "⏎ on the row did not open the editor")
	msg := cmd()
	launch, ok := msg.(textEditorLaunch)
	ck.Require().True(ok, "the command did not launch an editor: %T", msg)
	return launch
}

// completePresetEditor runs the editor command and its callback, checking the
// private .md file and its removed directory.
func completePresetEditor(t *testing.T, launch textEditorLaunch) presetEditorResult {
	t.Helper()
	ck := assert.NewAborting(t)
	cmd := launch.cmd
	file := cmd.Args[len(cmd.Args)-1]
	ck.True(strings.HasSuffix(file, ".md"), "the editor file has the .md suffix: %s", file)
	info, err := os.Stat(file)
	ck.NoError(err, "the editor file exists before editing")
	ck.Eq(os.FileMode(0600), info.Mode().Perm(), "the editor file is private")
	result, ok := launch.done(cmd.Run()).(presetEditorResult)
	ck.Require().True(ok, "the editor callback returned another message")
	_, err = os.Stat(filepath.Dir(file))
	ck.True(os.IsNotExist(err), "the editor's temporary directory was removed")
	return result
}

func fundiPresetRow(name string) *rafikiv1.PresetRow {
	return &rafikiv1.PresetRow{
		Name: name, Kind: presets.KindFundi, Version: 1,
		Model: "deepseek/chat", Description: "a fundi preset",
		SystemPrompt: "be brief", AppendSystemPrompt: "extra",
		Labels: map[string]string{"team": "value-1"},
		Pins:   presets.PinsToProto([]protocol.PinSpec{{Text: "always review", Why: "asked"}}),
	}
}

// Prompts open the operator's editor, show the first line and line count, and
// save the edited text.
func TestPresetFormEditsPromptsThroughTheEditor(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")
	ck.StrContains(paneScreen(c), "be brief · 1 line", "the system prompt row shows its first line and count")
	ck.StrContains(paneScreen(c), "extra · 1 line", "the extra instructions row shows its first line and count")

	writeTreeEditorScript(t, `printf 'be brief\nsecond line\n' > "$1"`)
	focusPresetField(t, c, presetFieldSystemPrompt)
	launch := launchPresetEditor(t, c)
	result := completePresetEditor(t, launch)
	c.Update(result)
	ck.Eq("be brief\nsecond line\n", form.systemPrompt, "the system prompt took the editor's text")
	ck.StrContains(paneScreen(c), "be brief · 2 lines", "the prompt row redrew after the edit")

	writeTreeEditorScript(t, `printf 'more instructions' > "$1"`)
	focusPresetField(t, c, presetFieldAppendPrompt)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("more instructions", form.appendPrompt, "extra instructions took the editor's text")

	got, problem := form.row()
	ck.Eq("", problem, "row() after the prompt edits")
	ck.Eq("be brief\nsecond line\n", got.GetSystemPrompt(), "the edited system prompt")
	ck.Eq("more instructions", got.GetAppendSystemPrompt(), "the edited extra instructions")

	delivered(t, c, presetCtrl(c, 's'))
	ck.Require().Len(f.puts, 1, "the save did not reach PutPreset")
	ck.Eq("be brief\nsecond line\n", f.puts[0].GetSystemPrompt(), "PutPreset got the edited system prompt")
	ck.Eq("more instructions", f.puts[0].GetAppendSystemPrompt(), "PutPreset got the edited extra instructions")
}

// Labels and pins open a plain text editor, parse on return, and save; a
// pinned text may begin with # and a memory pin keeps its path.
func TestPresetFormEditsLabelsAndPinsThroughTheEditor(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")
	ck.StrContains(paneScreen(c), "1 label", "the labels row shows its count")
	ck.StrContains(paneScreen(c), "1 pin", "the pins row shows its count")

	writeTreeEditorScript(t, `printf 'team=core\nenv=prod\n' > "$1"`)
	focusPresetField(t, c, presetFieldLabels)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.EqDeep(map[string]string{"team": "core", "env": "prod"}, form.labels, "parsed labels")
	ck.StrContains(paneScreen(c), "2 labels", "the labels row redrew its count")

	writeTreeEditorScript(t, `cat > "$1" <<'EOF'
# a leading comment explains the format
why: first
# a pinned text can start with a hash
body line
---
why: second
memory: user.rules
EOF`)
	focusPresetField(t, c, presetFieldPins)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.EqDeep([]protocol.PinSpec{
		{Text: "# a pinned text can start with a hash\nbody line", Why: "first"},
		{MemoryPath: "user.rules", Why: "second"},
	}, form.pins, "parsed pins")
	ck.StrContains(paneScreen(c), "2 pins", "the pins row redrew its count")

	// A text that begins with # inside the block is text only when it is not
	// on top of the file. Here the header comment was skipped and the block's
	// own # line stayed.
	writeTreeEditorScript(t, `printf 'why: w\n# kept\nbody\n' > "$1"`)
	focusPresetField(t, c, presetFieldPins)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.EqDeep([]protocol.PinSpec{{Text: "# kept\nbody", Why: "w"}}, form.pins, "a pinned text starting with #")

	got, problem := form.row()
	ck.Eq("", problem, "row() after editing labels and pins")
	ck.EqDeep(map[string]string{"team": "core", "env": "prod"}, got.GetLabels(), "the edited labels")
	ck.EqDeep(presets.PinsToProto([]protocol.PinSpec{{Text: "# kept\nbody", Why: "w"}}), got.GetPins(), "the edited pins")

	delivered(t, c, presetCtrl(c, 's'))
	ck.Require().Len(f.puts, 1, "the save did not reach PutPreset")
	ck.EqDeep(map[string]string{"team": "core", "env": "prod"}, f.puts[0].GetLabels(), "PutPreset got the edited labels")
	ck.EqDeep(presets.PinsToProto([]protocol.PinSpec{{Text: "# kept\nbody", Why: "w"}}), f.puts[0].GetPins(), "PutPreset got the edited pins")
}

// An editor closed without a change leaves the field byte for byte as it was,
// not re-parsed (also when the editor adds one final newline).
func TestPresetFormEditorUnchangedFileLeavesFieldsUntouched(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")

	// The pins text is offered in a canonical form; an unchanged file must not
	// rewrite the stored pins, and a labels file whose text differs from the
	// formatting is not re-parsed either.
	form.labelsRaw, form.labelsErr = "", ""
	writeTreeEditorScript(t, `exit 0`)
	focusPresetField(t, c, presetFieldLabels)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.EqDeep(map[string]string{"team": "value-1"}, form.labels, "an unchanged labels file left the map alone")
	focusPresetField(t, c, presetFieldPins)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.EqDeep([]protocol.PinSpec{{Text: "always review", Why: "asked"}}, form.pins, "an unchanged pins file left the pins alone")
	focusPresetField(t, c, presetFieldSystemPrompt)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("be brief", form.systemPrompt, "an unchanged system prompt file left the prompt alone")
	ck.False(form.hasChanges(), "an unchanged editor reported a change")

	// Exactly one added final newline is unchanged too.
	writeTreeEditorScript(t, `printf '\n' >> "$1"`)
	focusPresetField(t, c, presetFieldAppendPrompt)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("extra", form.appendPrompt, "one added newline is not a change")
	ck.False(form.hasChanges(), "a single added newline reported a change")
}

// An editor that ends with an error changes nothing and says so.
func TestPresetFormEditorFailureChangesNothingAndSaysSo(t *testing.T) {
	for name, script := range map[string]string{
		"nonzero exit after writing": `printf 'edited\n' > "$1"; exit 7`,
		"unchanged with an error":    `exit 1`,
	} {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := fundiPresetRow("alpha")
			f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
			c := presetsCockpit(t, f)
			openPresets(t, c)
			form := openPresetEdit(t, c, "alpha")
			writeTreeEditorScript(t, script)
			focusPresetField(t, c, presetFieldSystemPrompt)
			c.Update(completePresetEditor(t, launchPresetEditor(t, c)))

			ck.Eq("be brief", form.systemPrompt, "a failed editor changed the field")
			ck.StrContains(form.err, "editor:", "a failed editor did not say so")
			ck.False(form.hasChanges(), "a failed editor reported a change")
			ck.Len(f.puts, 0, "a failed editor wrote a preset")
		})
	}

	// A missing editor is the same failure shape.
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", filepath.Join(t.TempDir(), "missing-editor"))
	focusPresetField(t, c, presetFieldSystemPrompt)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("be brief", form.systemPrompt, "a missing editor changed the field")
	ck.StrContains(form.err, "editor:", "a missing editor did not say so")
}

// An answer for a closed form (and for a form closed then replaced) is
// dropped.
func TestPresetFormEditorAnswerForAClosedFormIsDropped(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")
	writeTreeEditorScript(t, `printf 'changed\n' > "$1"`)
	focusPresetField(t, c, presetFieldSystemPrompt)
	launch := launchPresetEditor(t, c)
	result := completePresetEditor(t, launch)

	// Close the form before the answer lands.
	presetPress(c, "ctrl+c")
	ck.Nil(c.presets.form, "ctrl+c did not close the form")
	c.Update(result)
	ck.Nil(c.presets.form, "an answer for a closed form reopened the form")
	ck.Eq("be brief", form.systemPrompt, "an answer for a closed form changed it")

	// A replaced form: open a duplicate under another name and deliver the
	// old form's answer.
	openPresetEdit(t, c, "alpha")
	other := c.presets.form
	ck.Require().True(other != nil && other != form, "the second form did not open")
	c.Update(result)
	ck.True(c.presets.form == other, "the old answer replaced the open form")
	ck.Eq("be brief", other.systemPrompt, "the old answer changed the open form")
}

// A refused labels or pins text is kept with its error, Enter opens it again,
// and a save is refused until it parses.
func TestPresetFormRefusedLabelsAndPinsTextIsKeptAndSaveRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")

	// Refused labels: a line without =.
	writeTreeEditorScript(t, `printf 'team\n' > "$1"`)
	focusPresetField(t, c, presetFieldLabels)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("team\n", form.labelsRaw, "the refused labels text is kept")
	ck.StrContains(form.labelsErr, "no =", "the labels row carries its error")
	ck.StrContains(paneScreen(c), "no =", "the refused error is drawn on the row")

	// A save is refused until it parses.
	delivered(t, c, presetCtrl(c, 's'))
	ck.Len(f.puts, 0, "a save was sent with refused labels text")
	ck.Require().NotNil(c.presets.form, "the refused save closed the form")
	ck.StrContains(form.err, "labels", "the refused save did not explain")
	ck.StrContains(paneScreen(c), "labels", "the refused save error is drawn")

	// Enter opens the editor again on the refused text, unchanged.
	writeTreeEditorScript(t, `exit 0`)
	focusPresetField(t, c, presetFieldLabels)
	launch := launchPresetEditor(t, c)
	file := launch.cmd.Args[len(launch.cmd.Args)-1]
	contents, err := os.ReadFile(file)
	ck.NoError(err, "read editor input")
	ck.Eq("team\n", string(contents), "the refused text is what the editor opens")
	result := completePresetEditor(t, launch)
	c.Update(result)
	ck.Eq("team\n", form.labelsRaw, "an unchanged editor left the refused text alone")

	// Refused pins: why without text or memory.
	writeTreeEditorScript(t, `printf 'why: w\n' > "$1"`)
	focusPresetField(t, c, presetFieldPins)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.StrContains(form.pinsErr, "set exactly one of text or memory_path", "the pins row carries its error")
	delivered(t, c, presetCtrl(c, 's'))
	ck.Len(f.puts, 0, "a save was sent with refused pins text")

	// Fixing the labels clears the error and saves.
	writeTreeEditorScript(t, `printf 'team=core\n' > "$1"`)
	focusPresetField(t, c, presetFieldLabels)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("", form.labelsErr, "valid labels did not clear the error")
	ck.Eq("", form.err, "valid labels did not clear the field's save error")
	ck.EqDeep(map[string]string{"team": "core"}, form.labels, "the fixed labels")
}

// A stored pin the plain text form cannot show faithfully (a text with a ---
// line, a one-line text starting with memory:, a why with a newline) refuses
// to open, names the CLI commands, and leaves the rest of the form editable
// with the pins as stored.
func TestPresetFormUnrepresentablePinsRefuseToOpenAndKeepTheRestEditable(t *testing.T) {
	for _, tc := range []struct {
		name string
		pin  protocol.PinSpec
	}{
		{"separator line", protocol.PinSpec{Text: "keep\n---\ndrop", Why: "w"}},
		{"one-line memory text", protocol.PinSpec{Text: "memory: user.rules", Why: "w"}},
		{"why with a newline", protocol.PinSpec{Text: "body", Why: "first\nsecond"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := fundiPresetRow("alpha")
			row.Pins = presets.PinsToProto([]protocol.PinSpec{tc.pin})
			f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
			c := presetsCockpit(t, f)
			openPresets(t, c)
			form := openPresetEdit(t, c, "alpha")

			focusPresetField(t, c, presetFieldPins)
			cmd := presetPress(c, "enter")
			ck.Nil(cmd, "the pins editor opened on a pin it cannot show")
			ck.StrContains(form.err, "rafiki preset get", "the refusal names rafiki preset get")
			ck.StrContains(form.err, "rafiki preset put", "the refusal names rafiki preset put")
			ck.StrContains(paneScreen(c), "rafiki preset get", "the refusal is on screen")

			// Another field is still editable and the pins stay as stored.
			focusPresetField(t, c, presetFieldDescription)
			typeText(c, "x")
			got, problem := form.row()
			ck.Eq("", problem, "row() after refusing the pins editor")
			ck.EqDeep(presets.PinsToProto([]protocol.PinSpec{tc.pin}), got.GetPins(), "the pins stayed as stored")
			ck.StrContains(got.GetDescription(), "x", "the description edit was kept")
		})
	}
}

// A stored label whose name or value contains a newline cannot round-trip
// through the plain text form, so the labels editor refuses to open, names the
// CLI commands, and leaves the rest of the form editable with the labels as
// stored.
func TestPresetFormUnrepresentableLabelsRefuseToOpenAndKeepTheRestEditable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		labels map[string]string
	}{
		{"newline in a value", map[string]string{"team": "core\nextra"}},
		{"newline in a name", map[string]string{"tea\nmteam": "core"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := fundiPresetRow("alpha")
			row.Labels = tc.labels
			f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
			c := presetsCockpit(t, f)
			openPresets(t, c)
			form := openPresetEdit(t, c, "alpha")

			focusPresetField(t, c, presetFieldLabels)
			cmd := presetPress(c, "enter")
			ck.Nil(cmd, "the labels editor opened on a label it cannot show")
			ck.StrContains(form.err, "rafiki preset get", "the refusal names rafiki preset get")
			ck.StrContains(form.err, "rafiki preset put", "the refusal names rafiki preset put")
			ck.StrContains(paneScreen(c), "rafiki preset get", "the refusal is on screen")

			// Another field is still editable and the labels stay as stored.
			focusPresetField(t, c, presetFieldDescription)
			typeText(c, "x")
			got, problem := form.row()
			ck.Eq("", problem, "row() after refusing the labels editor")
			ck.EqDeep(tc.labels, got.GetLabels(), "the labels stayed as stored")
			ck.StrContains(got.GetDescription(), "x", "the description edit was kept")
		})
	}

	// Normal labels still open the editor.
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")
	writeTreeEditorScript(t, `exit 0`)
	focusPresetField(t, c, presetFieldLabels)
	launch := launchPresetEditor(t, c)
	file := launch.cmd.Args[len(launch.cmd.Args)-1]
	contents, err := os.ReadFile(file)
	ck.NoError(err, "read editor input")
	ck.Eq("team=value-1\n", string(contents), "the labels opened with the normal label")
	c.Update(completePresetEditor(t, launch))
	ck.Eq("", form.err, "a normal label set carries no refusal")
}

// A failed baseline ask is retried when the checklist keeps or resets the
// choice, so a transient ListClaudeTools refusal does not leave the row stuck.
func TestPresetClaudeToolsKeepAndResetRetryAFailedBaselineAsk(t *testing.T) {
	for _, key := range []string{"ctrl+s", "d"} {
		t.Run(key, func(t *testing.T) {
			ck := assert.NewAborting(t)
			row := claudePresetRow("solo")
			row.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"linear"}}
			defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
			f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
			f.planChoiceErr = connect.NewError(connect.CodeInternal, errors.New("listing exploded"))
			c := presetsCockpit(t, f)
			openPresets(t, c)
			form := openPresetEdit(t, c, "solo")
			ck.Eq("listing exploded", form.claudeToolsSummary(), "the failed baseline ask is shown")
			ck.Eq("", form.claudeTools.asked, "the failed ask is cleared")

			openPresetClaudeChecklist(t, c)
			ck.Nil(form.claudeTools.answer(), "the baseline ask is still failing")
			ck.Eq("", form.claudeTools.asked, "the failed ask is cleared again")

			// The daemon recovers: keeping (ctrl+s) or resetting (d) asks again.
			f.mu.Lock()
			f.planChoiceErr = nil
			f.mu.Unlock()
			var cmd tea.Cmd
			if key == "ctrl+s" {
				_, cmd = c.Update(ctrlKey('s'))
			} else {
				_, cmd = c.Update(keyMsg("d"))
			}
			ck.Require().NotNil(cmd, "%s did not retry the failed baseline ask", key)
			delivered(t, c, cmd)
			ck.Nil(c.claudeTools, "%s returns to the form", key)
			ck.Require().NotNil(form.claudeTools.answer(), "%s did not recover the baseline answer", key)
			ck.Eq("", form.claudeTools.errText, "the retried ask cleared the refusal")
		})
	}
}

// An unrelated refusal (the pins --- refusal) survives a successful editor
// edit of another field, and is recomputed when the pins row is opened again.
func TestPresetFormUnrelatedRefusalSurvivesAnotherFieldsEditorEdit(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	row.Pins = presets.PinsToProto([]protocol.PinSpec{{Text: "keep\n---\ndrop", Why: "w"}})
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")

	focusPresetField(t, c, presetFieldPins)
	ck.Nil(presetPress(c, "enter"), "the pins editor opened on a pin it cannot show")
	ck.StrContains(form.err, "rafiki preset get", "the pins refusal is shown")

	writeTreeEditorScript(t, `printf 'new prompt' > "$1"`)
	focusPresetField(t, c, presetFieldSystemPrompt)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("new prompt", form.systemPrompt, "the system prompt edit applied")
	ck.StrContains(form.err, "rafiki preset get", "a system prompt edit wiped the pins refusal")

	writeTreeEditorScript(t, `printf 'team=core\n' > "$1"`)
	focusPresetField(t, c, presetFieldLabels)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.EqDeep(map[string]string{"team": "core"}, form.labels, "the labels edit applied")
	ck.StrContains(form.err, "rafiki preset get", "a labels edit wiped the pins refusal")

	// The refusal is recomputed when the pins row is re-triggered.
	focusPresetField(t, c, presetFieldPins)
	ck.Nil(presetPress(c, "enter"), "the pins editor opened again")
	ck.StrContains(form.err, "rafiki preset get", "the refusal is still reported")
}

// An editor failure is cleared by the next successful editor run.
func TestPresetFormEditorErrorClearedByASuccessfulEdit(t *testing.T) {
	ck := assert.NewAborting(t)
	row := fundiPresetRow("alpha")
	f := &fakePresets{rows: []*rafikiv1.PresetRow{row}}
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "alpha")

	writeTreeEditorScript(t, `exit 1`)
	focusPresetField(t, c, presetFieldSystemPrompt)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.StrContains(form.err, "editor:", "the editor failure is shown")

	writeTreeEditorScript(t, `printf 'team=core\n' > "$1"`)
	focusPresetField(t, c, presetFieldLabels)
	c.Update(completePresetEditor(t, launchPresetEditor(t, c)))
	ck.Eq("", form.err, "a successful edit did not clear the editor failure")
}

// Pasting into the "list tools in" directory row edits it and re-asks the
// planned-spawn answer, exactly as typing does.
func TestPresetFormPasteIntoTheToolsDirectoryAsksAgain(t *testing.T) {
	ck := assert.NewAborting(t)
	row := claudePresetRow("solo")
	defaults := presetToolAnswer([]string{"claude_docs"}, []string{"Skill"})
	f := claudePresetFake([]*rafikiv1.PresetRow{row}, defaults)
	c := presetsCockpit(t, f)
	openPresets(t, c)
	form := openPresetEdit(t, c, "solo")
	focusPresetField(t, c, presetFieldClaudeToolsDir)
	form.inputs[presetFieldClaudeToolsDir].SetValue("")
	before := form.claudeTools.asked

	c.Update(tea.PasteMsg{Content: "/tmp/pasted"})
	ck.Eq("/tmp/pasted", form.inputs[presetFieldClaudeToolsDir].Value(), "the paste did not reach the directory row")
	ck.NotEq(before, form.claudeTools.asked, "the paste did not re-ask the planned spawn")
	ck.Eq("", c.ta.Value(), "the paste leaked into the prompt box behind the pane")

	_, cmd := c.Update(presetClaudeToolsPlanTickMsg{origin: form, seq: form.claudeTools.seq})
	delivered(t, c, cmd)
	plans := f.planRequests()
	ck.Require().True(len(plans) > 0, "the paste's ask did not reach the daemon")
	ck.Eq("/tmp/pasted", plans[len(plans)-1].GetSpawn().GetCwd(), "the pasted directory is the planned cwd")
}
