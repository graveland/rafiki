// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"

	"go.graveland.dev/rafiki/pkg/clientstate"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func keyMsg(s string) tea.KeyPressMsg {
	switch s {
	case "tab":
		return tea.KeyPressMsg{Code: tea.KeyTab}
	case "up":
		return tea.KeyPressMsg{Code: tea.KeyUp}
	case "down":
		return tea.KeyPressMsg{Code: tea.KeyDown}
	case "shift+up":
		return tea.KeyPressMsg{Code: tea.KeyUp, Mod: tea.ModShift}
	case "shift+down":
		return tea.KeyPressMsg{Code: tea.KeyDown, Mod: tea.ModShift}
	case "shift+tab":
		return tea.KeyPressMsg{Code: tea.KeyTab, Mod: tea.ModShift}
	case "enter":
		return tea.KeyPressMsg{Code: tea.KeyEnter}
	case "esc":
		return tea.KeyPressMsg{Code: tea.KeyEscape}
	case "left":
		return tea.KeyPressMsg{Code: tea.KeyLeft}
	case "right":
		return tea.KeyPressMsg{Code: tea.KeyRight}
	case "space":
		return tea.KeyPressMsg{Code: tea.KeySpace, Text: " "}
	}
	return tea.KeyPressMsg{Code: rune(s[0]), Text: s}
}

func formCockpit(t *testing.T) *Cockpit {
	t.Helper()
	c := railWith(t, "c_1")
	c.handleKey(keyMsg("n"))
	assert.NewAborting(t).NotNil(c.form, "n on the agents pane did not open the create form")
	return c
}

// The model row moved to the END of the tab order: tabbing to set a cost cap
// must not require passing through the model row first, and the executor row
// (added with this test) sits beside kind because both decide where/how a
// child runs while the model only decides what it runs.
func TestModelIsTheLastFormField(t *testing.T) {
	assert.NewAborting(t).Eq(spawnFieldCount-1, fieldModel, "fieldModel must be the last field (index")
}

// The executor row feeds SpawnRequest.ExecutorRef: a machine name or id naming
// one specific executor, blank meaning the kind-aware auto-resolve.
func TestSpawnParamsCarriesExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	f := newSpawnForm()
	f.inputs[fieldExecutor].SetValue("greyshift")
	f.inputs[fieldCwd].SetValue("/tmp")
	p, problem := f.params(nil)
	c.Eq("", problem)
	c.Eq("greyshift", p.executor, "want executor=greyshift, got")
}

// A spawn's defaults carry an executor the same way they carry a model, so
// `rafiki create -i --executor greyshift` shows what it is about to target.
func TestOpenCreatePrefillsTheExecutor(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{
		BaseURL:    "http://127.0.0.1:1",
		OpenCreate: true,
		CreateDefaults: SpawnDefaults{
			Name: "reviewer", Kind: "claude", Executor: "greyshift", Cwd: "/tmp/x",
		},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	ck.Eq("greyshift", c.form.inputs[fieldExecutor].Value(), "executor")
}

// The workspace tools row exists only for a claude child — no other kind has
// built-in file and shell tools to replace — and its value rides the wire
// VERBATIM, the empty default included: "" is itself a declaration ("this
// daemon's default"), so folding the row into a native pin would spawn a child
// on the built-ins where executor-routed tools were available.
func TestSpawnFormWorkspaceToolsOnlyForClaude(t *testing.T) {
	ck := assert.NewCollecting(t)

	// fundi: no row, nothing on the wire, and tabbing never parks on it.
	c := formCockpit(t)
	ck.Require().Eq(protocol.KindFundi, c.form.kind(), "the form opens on fundi")
	out := ansi.Strip(c.form.view(80, 24, c.modelView, nil, nil))
	ck.NotStrContains(out, "workspace tools", "a fundi form offered a claude-only row")
	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.Eq("", p.workspaceTools, "a fundi spawn carries no workspace tools")
	ck.Eq("", c.buildSpawnRequest(p).GetWorkspaceTools(), "wire WorkspaceTools for fundi")
	c.form.moveFocus(int(fieldKind) - int(c.form.focus))
	ck.Require().Eq(fieldKind, c.form.focus, "focus on the kind row")
	c.form.moveFocus(+1)
	ck.Eq(fieldExecutor, c.form.focus, "tab stepped onto a row that is not on screen")

	// claude: the row is there, on the daemon's default, offering every mode.
	for i, k := range spawnKinds {
		if k == protocol.KindClaude {
			c.form.kindIx = i
		}
	}
	out = ansi.Strip(c.form.view(80, 24, c.modelView, nil, nil))
	ck.StrContains(out, "workspace tools", "a claude form is missing its workspace tools row")
	for _, mode := range workspaceModes {
		ck.StrContains(out, mode.label, "the row must offer every mode")
	}
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.Eq("", p.workspaceTools, "the row defaults to the daemon's choice")
	ck.Eq("", c.buildSpawnRequest(p).GetWorkspaceTools(), "wire WorkspaceTools, the daemon's default")

	// It is a choice, not a text field: ←/→/space cycle it, and a printable
	// key is swallowed rather than vanishing into an input nobody can see.
	c.form.moveFocus(int(fieldWorkspaceTools) - int(c.form.focus))
	ck.Require().Eq(fieldWorkspaceTools, c.form.focus, "focus on the workspace tools row")
	c.handleKey(keyMsg("right"))
	ck.Eq(protocol.WorkspaceToolsRafiki, c.form.workspaceTools(), "→ did not cycle the row")
	c.handleKey(keyMsg("space"))
	ck.Eq(protocol.WorkspaceToolsNative, c.form.workspaceTools(), "space did not cycle the row")
	c.handleKey(keyMsg("left"))
	ck.Eq(protocol.WorkspaceToolsRafiki, c.form.workspaceTools(), "← did not cycle the row")
	before := make([]string, spawnFieldCount)
	for f := spawnField(0); f < spawnFieldCount; f++ {
		before[f] = c.form.inputs[f].Value()
	}
	c.handleKey(tea.KeyPressMsg{Code: 'x', Text: "x"})
	for f := spawnField(0); f < spawnFieldCount; f++ {
		ck.Eq(before[f], c.form.inputs[f].Value(), "a keystroke on the choice row landed in the %s row", f.label())
	}

	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.Eq(protocol.WorkspaceToolsRafiki, p.workspaceTools, "params carries the row")
	ck.Eq(protocol.WorkspaceToolsRafiki, c.buildSpawnRequest(p).GetWorkspaceTools(), "wire WorkspaceTools, rafiki")

	// A declared mode prefills the row: `create -i --workspace-tools rafiki`
	// must show what it would spawn, or the form silently degrades it.
	d := NewCockpit(Options{
		BaseURL:    "http://127.0.0.1:1",
		OpenCreate: true,
		CreateDefaults: SpawnDefaults{
			Kind: protocol.KindClaude, Cwd: "/tmp/x", WorkspaceTools: protocol.WorkspaceToolsRafiki,
		},
	})
	ck.Require().NotNil(d.form, "OpenCreate did not open the form")
	ck.Eq(protocol.WorkspaceToolsRafiki, d.form.workspaceTools(), "a declared --workspace-tools must prefill the row")
}

// A preset named by the caller rides every spawn the form issues — it is not
// an editable field, so nothing is shown and nothing the user types can drop
// it; buildSpawnRequest is what puts it on the wire.
func TestPresetDefaultsRideTheFormWithoutBeingAField(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{
		BaseURL:    "http://127.0.0.1:1",
		OpenCreate: true,
		CreateDefaults: SpawnDefaults{
			Name: "reviewer", Kind: "claude", Preset: "reviewer", Cwd: "/tmp/x",
		},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	sp, errMsg := c.form.params(nil)
	ck.Require().Eq("", errMsg, "form params")
	req := c.buildSpawnRequest(sp)
	ck.Eq("reviewer", req.GetPreset(), "Preset")
	// The established contract: with a preset the model prefill stays empty —
	// the daemon resolves the preset's model.
	ck.Eq("", c.form.inputs[fieldModel].Value(), "model prefill")
}

func TestNOpensTheCreateForm(t *testing.T) {
	formCockpit(t)
}

// n must do nothing from the input pane: it is a letter, and typing "now" into
// a prompt must not spawn an agent.
func TestNInTheInputPaneIsJustALetter(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.focus = focusInput
	c.handleKey(keyMsg("n"))

	ck.Require().Nil(c.form, "n opened the create form while typing")
	ck.StrContains(c.ta.Value(), "n", "textarea")
}

// The modal is checked BEFORE the globals, so the field keys must not reach
// cyclePane.
func TestDownMovesFieldsRatherThanPanes(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	before := c.focus

	c.handleKey(keyMsg("down"))

	ck.Eq(fieldKind, c.form.focus, "form focus")
	ck.Eq(before, c.focus, "a field key reached the pane ring; a modal must own it")

	c.handleKey(keyMsg("tab"))
	ck.Eq(fieldKind, c.form.focus, "tab must complete, never move focus")
	ck.Eq(before, c.focus, "tab reached the pane ring; a modal must own that key")
}

func TestFieldFocusWrapsBothWays(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.handleKey(keyMsg("up"))
	ck.Eq(spawnFieldCount-1, c.form.focus, "focus")
	c.handleKey(keyMsg("down"))
	ck.Eq(fieldName, c.form.focus, "focus")
}

func TestKindCyclesAndIsNeverFreeText(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.focus = fieldKind

	first := c.form.kind()
	c.handleKey(keyMsg("right"))
	ck.Require().NotEq(first, c.form.kind(), "→ did not change the kind")
	c.handleKey(keyMsg("left"))
	ck.Eq(first, c.form.kind(), "← did not restore the kind; the cycle must be symmetric")

	// A letter on the kind row must be swallowed, not typed anywhere.
	c.handleKey(keyMsg("z"))
	for _, k := range spawnKinds {
		if c.form.kind() == k {
			return
		}
	}
	t.Errorf("kind = %q, which is not one of %v", c.form.kind(), spawnKinds)
}

// space cycles the kind row too. bubbletea spells the key "space", so a
// `case " "` matches nothing and the binding is dead with no error anywhere --
// which is exactly how it shipped the first time.
func TestSpaceCyclesTheKindRow(t *testing.T) {
	c := formCockpit(t)
	c.form.focus = fieldKind
	first := c.form.kind()

	c.handleKey(keyMsg("space"))

	assert.NewCollecting(t).NotEq(first, c.form.kind(), "space did not cycle the kind; still")
}

func TestEscapeCancelsTheForm(t *testing.T) {
	c := formCockpit(t)
	c.handleKey(keyMsg("esc"))
	assert.NewCollecting(t).Nil(c.form, "esc did not close the form")
}

// ^C in a modal cancels the modal. It must NOT arm the cockpit's quit.
func TestCtrlCCancelsTheFormWithoutArmingQuit(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.handleKey(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})

	ck.Nil(c.form, "^C did not close the form")
	ck.Nil(c.confirmAsk, "^C asked to quit from inside a modal")
}

// ^A/^E are line-start/line-end in EVERY text surface, and a modal's rows are
// bubbles/textinputs like any other. The executor browser used to sit on ^E,
// which silently took end-of-line away from the fields the form was editing;
// it is ^O now. Both keys are driven through the REAL key path so a future
// modal binding that claims one of them fails here.
func TestFormCtrlAAndCtrlEAreLineEnds(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	in := &c.form.inputs[fieldName]
	in.SetValue("hello world")
	in.CursorEnd()

	c.handleKey(tea.KeyPressMsg{Code: 'a', Mod: tea.ModCtrl})
	ck.Eq(0, in.Position(), "ctrl+a did not reach line-start; cursor position")

	c.handleKey(tea.KeyPressMsg{Code: 'e', Mod: tea.ModCtrl})
	ck.Eq(len("hello world"), in.Position(), "ctrl+e did not reach line-end; cursor position")
	ck.Nil(c.execPicker, "ctrl+e opened the executor picker instead of moving to end-of-line")
}

// cwd is required by the server. Catching it here keeps the values on screen
// instead of spending a round trip to be told.
func TestEmptyCwdIsRefusedLocally(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.inputs[fieldCwd].SetValue("")

	_, cmd := c.handleKey(keyMsg("enter"))

	ck.Nil(cmd, "submitted with no cwd; the server would refuse it")
	ck.Require().NotNil(c.form, "form closed on a validation failure")
	ck.StrContains(c.form.err, "cwd", "err")
}

func TestCwdIsPrefilled(t *testing.T) {
	c := formCockpit(t)
	assert.NewCollecting(t).NotEq("", c.form.inputs[fieldCwd].Value(), "cwd was not prefilled; every create would need it typed by hand")
}

// A refused spawn keeps the form and its values: the daemon's complaint is
// usually about one field, and dismissing throws away what needs correcting.
func TestSpawnFailureKeepsTheFormAndItsValues(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.inputs[fieldName].SetValue("scout")
	c.form.busy = true

	c.applySpawned(spawnedMsg{err: errors.New("internal: no such directory")})

	ck.Require().NotNil(c.form, "a failed spawn dismissed the form")
	ck.Eq("scout", c.form.inputs[fieldName].Value(), "the typed name was lost")
	ck.False(c.form.busy, "form still busy after a failure; a retry would be impossible")
	ck.StrContains(c.form.err, "no such directory", "err")
}

func TestSpawnSuccessClosesTheForm(t *testing.T) {
	c := formCockpit(t)
	c.form.busy = true

	c.applySpawned(spawnedMsg{childID: "c_new"})

	assert.NewCollecting(t).Nil(c.form, "form stayed open after a successful create")
}

// Creating an agent lands the rail cursor on it. applySpawned hops there, and
// hop moves the cursor with the commit -- otherwise the rail's next visit finds
// the cursor on whatever row it was left on, and `x`/`b`/`r` act on that row
// rather than the agent just created.
func TestSpawnMovesTheRailCursorToTheNewAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_old", "old", 0)})
	c.rail.SetFocus("c_old")
	c.selected = "c_old"
	c.form.busy = true

	c.applySpawned(spawnedMsg{childID: "c_new"})

	ck.Eq("c_new", c.selected, "rail cursor after create")
	ck.Eq("c_new", c.focused(), "focused child after create")
}

// A second Enter while the first is in flight must not create two agents.
func TestBusyFormRefusesASecondSubmit(t *testing.T) {
	c := formCockpit(t)
	c.form.busy = true

	_, cmd := c.handleKey(keyMsg("enter"))
	assert.NewCollecting(t).Nil(cmd, "a busy form submitted again")
}

// The modal must render instead of the transcript, and ahead of the help sheet.
func TestFormOwnsTheBodyPane(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.showHelp = true
	c.width, c.height, c.ready = 100, 30, true

	out := ansi.Strip(c.View().Content)
	ck.StrContains(out, "new agent", "the form did not render")
	ck.NotStrContains(out, "closes this", "the help sheet rendered over the modal")
}

func TestFormShowsEveryFieldAndBothKinds(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	out := c.form.view(80, 24, c.modelView, nil, nil)
	for _, want := range []string{"name", "kind", "model", "cwd"} {
		ck.StrContains(out, want, "form view is missing the")
	}
	// Both kinds are shown, not just the selected one: a single value gives no
	// hint that the row can change.
	for _, k := range spawnKinds {
		ck.StrContains(out, k, "form view does not offer kind")
	}
}

// A bubbles input is constructed BLURRED and its Update returns immediately
// while it is, swallowing every printable key with no error anywhere. The
// cockpit shipped exactly that bug once — the whole three-pane UI could not be
// typed into — so the form gets the same guard the textarea has: drive a rune
// through the real key path and assert it landed.
func TestTypingReachesTheFocusedFormField(t *testing.T) {
	c := formCockpit(t)

	for _, r := range "scout" {
		c.handleKey(tea.KeyPressMsg{Code: r, Text: string(r)})
	}

	assert.NewAborting(t).Eq("scout", c.form.inputs[fieldName].Value(), "name field")
}

// Focus must MOVE with the tab order, not stay on the first field. Blurring the
// old row and focusing the new one are two separate calls, and getting only the
// first right yields a form where every row after the first is dead.
func TestTypingFollowsTheFocusedField(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	// Walk by the named constant, not a tab count: the tab order changed when
	// the executor row joined (model moved last), and a count silently became
	// the wrong row.
	for c.form.focus != fieldModel {
		c.handleKey(keyMsg("down"))
	}

	for _, r := range "opus" {
		c.handleKey(tea.KeyPressMsg{Code: r, Text: string(r)})
	}

	ck.Eq("opus", c.form.inputs[fieldModel].Value(), "model field")
	ck.Eq("", c.form.inputs[fieldName].Value(), "name field")
}

// A modal takes the WHOLE panel: a rail behind the create form is a list you
// cannot act on, costing width from a table that needs it.
func TestModalsHideTheRail(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := railWith(t, "c_1", "c_2")
	c.width, c.height, c.ready = 100, 30, true
	ck.Require().NotEq(0, c.railCols(), "no rail to begin with")
	before := c.convWidth()

	c.handleKey(keyMsg("n"))

	ck.Eq(0, c.railCols(), "the rail is still drawn behind the create form")
	ck.Greater(before, c.convWidth(), "the form did not get the width the rail gave up")
	ck.NotStrContains(ansi.Strip(c.View().Content), "c_2", "a rail row rendered behind the modal")

	c.handleKey(keyMsg("esc"))
	ck.NotEq(0, c.railCols(), "the rail did not come back when the modal closed")
}

// `rafiki create` with nothing to go on opens straight into the form, prefilled
// with what a bare create would have spawned — so the default case costs one ⏎
// and shows what it is about to do.
func TestOpenCreatePrefillsTheForm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{
		BaseURL:    "http://127.0.0.1:1",
		OpenCreate: true,
		CreateDefaults: SpawnDefaults{
			Name: "reviewer", Kind: "claude", Model: "anthropic/claude-opus-5", Cwd: "/tmp/x",
		},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	ck.Eq("reviewer", c.form.inputs[fieldName].Value(), "name =")
	ck.Eq("claude", c.form.kind(), "kind")
	ck.Eq("anthropic/claude-opus-5", c.form.inputs[fieldModel].Value(), "model =")
	ck.Eq("/tmp/x", c.form.inputs[fieldCwd].Value(), "cwd =")
}

// ExecutorSelector is not a form field (spawnForm deliberately stays five
// fields), so the only way to check it survived construction is the private
// field it lands on.
func TestOpenCreateCarriesTheExecutorSelector(t *testing.T) {
	c := NewCockpit(Options{
		BaseURL:          "http://127.0.0.1:1",
		OpenCreate:       true,
		ExecutorSelector: "owner=brent",
	})
	assert.NewCollecting(t).Eq("owner=brent", c.executorSelector, "executorSelector")
}

// Empty defaults keep the form's own, rather than blanking the prefilled cwd.
func TestOpenCreateWithNoDefaultsKeepsTheFormsOwn(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{BaseURL: "http://127.0.0.1:1", OpenCreate: true})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	ck.NotEq("", c.form.inputs[fieldCwd].Value(), "cwd prefill was cleared by an empty default")
}

// A form opened at CONSTRUCTION never saw the `n` keypress that normally starts
// the catalog fetch, so Init has to start it or the typeahead sits empty.
func TestOpenCreateFetchesTheCatalog(t *testing.T) {
	c := NewCockpit(Options{BaseURL: "http://127.0.0.1:1", OpenCreate: true})
	_ = c.Init()
	assert.NewCollecting(t).False(!c.modelsBusy[c.form.kind()], "no catalog fetch was started for a form opened at construction")
}

// bubbles renders a ONE-character placeholder when Width is unset:
// placeholderView sizes its buffer to Width()+1, copies the placeholder in,
// and early-returns having emitted only p[:1]. "(auto)" came out as "(" and
// the picker's "filter…" as "f", in shipped output nobody read closely.
func TestPlaceholdersRenderInFull(t *testing.T) {
	c := formCockpit(t)
	out := ansi.Strip(c.form.view(90, 24, c.modelView, nil, nil))
	for _, want := range []string{"(auto)", "(daemon default)"} {
		assert.NewCollecting(t).StrContains(out, want, "placeholder")
	}
}

func TestPickerFilterPlaceholderRendersInFull(t *testing.T) {
	c, p := loadedPicker(t)
	p.filter.SetValue("")
	out := ansi.Strip(p.view(90, 20, c.modelView, nil))
	assert.NewCollecting(t).StrContains(out, "filter…", "the filter placeholder is truncated:\n")
}

// A field the user has typed into must show what they typed, not a placeholder
// and not a truncation of it.
func TestTypedValueSurvivesTheWidthChange(t *testing.T) {
	c := formCockpit(t)
	focusModelRow(c)
	for _, r := range "anthropic/claude-opus-5" {
		c.handleKey(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
	out := ansi.Strip(c.form.view(120, 24, c.modelView, nil, nil))
	assert.NewCollecting(t).StrContains(out, "anthropic/claude-opus-5", "the typed model id is not shown in full:\n")
}

func TestFormShowsEveryFieldAndBothKindsIncludingMaxCost(t *testing.T) {
	c := formCockpit(t)
	out := c.form.view(80, 24, c.modelView, nil, nil)
	for _, want := range []string{"name", "kind", "model", "cwd", "max-cost"} {
		assert.NewCollecting(t).StrContains(out, want, "form view is missing the")
	}
}

func TestMaxCostFieldEmptyMeansUnlimited(t *testing.T) {
	c := formCockpit(t)
	p, problem := c.form.params(nil)
	assert.NewAborting(t).Eq("", problem, "params")
	if p.maxCost != nil {
		t.Errorf("maxCost = %v, want nil (empty field = unlimited)", *p.maxCost)
	}
}

func TestMaxCostFieldConvertsThroughCurrency(t *testing.T) {
	ck := assert.NewAborting(t)
	c := formCockpit(t)
	c.form.inputs[fieldMaxCost].SetValue("13.80")
	cur := &clientstate.Currency{Code: "CAD", Rate: 1.38}

	p, problem := c.form.params(cur)
	ck.Eq("", problem, "params")
	ck.NotNil(p.maxCost, "maxCost is nil, want a converted USD value")
	if diff := *p.maxCost - 10.0; diff > 1e-9 || diff < -1e-9 {
		t.Errorf("maxCost = %v, want ~10.0", *p.maxCost)
	}
}

func TestMaxCostFieldRejectsGarbage(t *testing.T) {
	c := formCockpit(t)
	c.form.inputs[fieldMaxCost].SetValue("not-a-number")

	_, problem := c.form.params(nil)
	assert.NewCollecting(t).StrContains(problem, "max-cost", "problem")
}

// grantedCost (cmd/rafikid/limits.go) treats a zero MaxCost as UNLIMITED, so
// typing "0" into this field must be rejected rather than silently granting
// unlimited spend — the opposite of what someone typing a budget means.
func TestMaxCostFieldRejectsZero(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.inputs[fieldMaxCost].SetValue("0")

	p, problem := c.form.params(nil)
	ck.Require().NotEq("", problem, "params accepted 0 as a max-cost: %+v", p)
	ck.False(!strings.Contains(problem, "max-cost") || !strings.Contains(problem, "0"), "problem = %q, want it to name max-cost and explain 0 means unlimited", problem)
	if p.maxCost != nil {
		t.Errorf("maxCost = %v, want nil on a rejected value", *p.maxCost)
	}
}

// Submitting a launch-required kind with nothing chosen and several eligible
// executors must ASK, not let the daemon guess: the picker auto-opens with the
// cached eligible rows and the form stays open, un-busy, ready to submit after
// a pick.
func TestSubmitWithAmbiguousExecutorOpensThePicker(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.kindIx = 1 // claude — see spawnKinds
	c.executors = map[string][]*rafikiv1.ExecutorRow{
		"claude": {
			{Id: "exec-1", Machine: "greyshift", Eligible: true},
			{Id: "exec-2", Machine: "otherbox", Eligible: true},
		},
	}

	c.handleKey(keyMsg("enter"))

	ck.Require().NotNil(c.execPicker, "want the picker to auto-open on ambiguity")
	ck.Require().Len(c.execPicker.rows, 2, "want both eligible rows offered, got %d", len(c.execPicker.rows))
	ck.False(c.form.busy, "the form went busy on a submit it intercepted")
	ck.Eq("", c.form.err, "unexpected form error")
}

// One eligible executor is not ambiguous: no picker, straight through to the
// spawn.
func TestSubmitWithOneEligibleExecutorSubmitsDirectly(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.kindIx = 1
	c.executors = map[string][]*rafikiv1.ExecutorRow{
		"claude": {{Id: "exec-1", Machine: "greyshift", Eligible: true}},
	}

	_, cmd := c.handleKey(keyMsg("enter"))

	ck.Require().NotNil(cmd, "a unambiguous submit did not spawn")
	ck.Require().Nil(c.execPicker, "the picker opened for a single eligible executor")
	ck.True(c.form.busy, "the form is not busy on an in-flight spawn")
}

// An explicit executor choice is never second-guessed, even with several
// eligible rows cached.
func TestSubmitWithExplicitExecutorSkipsTheAmbiguityCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	c := formCockpit(t)
	c.form.kindIx = 1
	c.form.inputs[fieldExecutor].SetValue("greyshift")
	c.executors = map[string][]*rafikiv1.ExecutorRow{
		"claude": {
			{Id: "exec-1", Machine: "greyshift", Eligible: true},
			{Id: "exec-2", Machine: "otherbox", Eligible: true},
		},
	}

	_, cmd := c.handleKey(keyMsg("enter"))

	ck.NotNil(cmd, "an explicit executor did not spawn")
	ck.Nil(c.execPicker, "the picker opened over an explicit choice")
}

// fundi never gets the check: its historical default is the session executor,
// which the daemon-side narrowing handles.
func TestSubmitFundiSkipsTheAmbiguityCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	c := formCockpit(t)
	c.executors = map[string][]*rafikiv1.ExecutorRow{
		"fundi": {
			{Id: "exec-1", Machine: "a", Eligible: true},
			{Id: "exec-2", Machine: "b", Eligible: true},
		},
	}

	_, cmd := c.handleKey(keyMsg("enter"))

	ck.NotNil(cmd, "a fundi submit did not spawn")
	ck.Nil(c.execPicker, "the picker opened for fundi")
}

// A kind change swaps in that kind's remembered executor and warms both
// caches -- the ambiguity check reads only cached rows, so the kind change is
// its proactive fetch.
func TestKindChangeSwapsTheRememberedExecutor(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.profileName = "work"
	clientstate.RememberExecutor("work", "claude", "greyshift")
	c.form.kindIx = 1

	c.kindChanged()

	ck.Require().Eq("greyshift", c.form.inputs[fieldExecutor].Value(), "executor field")
	ck.False(!c.executorsBusy["claude"], "no executor fetch was issued for the new kind")
	ck.False(!c.modelsBusy["claude"], "no model fetch was issued for the new kind")
}

// A declared --executor-selector is already a decision; the daemon resolves it
// silently (documented first-match), and re-asking over it is noise.
func TestSubmitWithFlagSelectorSkipsTheAmbiguityCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	c := formCockpit(t)
	c.form.kindIx = 1
	c.executorSelector = "owner=brent,env=prod"
	c.executorSelectorFromFlag = true
	c.executors = map[string][]*rafikiv1.ExecutorRow{
		"claude": {
			{Id: "exec-1", Machine: "greyshift", Eligible: true},
			{Id: "exec-2", Machine: "otherbox", Eligible: true},
		},
	}

	_, cmd := c.handleKey(keyMsg("enter"))

	ck.NotNil(cmd, "a declared selector did not spawn")
	ck.Nil(c.execPicker, "the picker opened over a declared selector policy")
}

// ── remembered values on open ────────────────────────────────────────────────

func profiledCockpit(profile string, opts Options) *Cockpit {
	opts.BaseURL = "http://127.0.0.1:1"
	opts.ProfileName = profile
	return NewCockpit(opts)
}

// The form used to open with an empty model row and only fill it from the
// remembered value after a kind switch, so the default looked absent until you
// cycled away and back.
func TestSpawnFormOpensWithTheRememberedModelAndExecutor(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := profiledCockpit("open-remembered", Options{})
	kind := newSpawnForm().kind()
	clientstate.RememberModel("open-remembered", kind, "vendor/remembered")
	clientstate.RememberExecutor("open-remembered", kind, "exec-1")

	c.openSpawnForm()

	ck.Eq("vendor/remembered", c.form.inputs[fieldModel].Value(), "model row")
	ck.Eq("exec-1", c.form.inputs[fieldExecutor].Value(), "executor row")
}

func TestSpawnFormOpenedByTheConstructorIsSeededToo(t *testing.T) {
	kind := newSpawnForm().kind()
	clientstate.RememberModel("ctor-remembered", kind, "vendor/remembered")

	c := profiledCockpit("ctor-remembered", Options{OpenCreate: true})

	assert.NewCollecting(t).Eq("vendor/remembered", c.form.inputs[fieldModel].Value(), "model row")
}

// A remembered value is an inference; a declared default is a decision. The
// declared one must win.
func TestDeclaredModelOutranksTheRememberedOne(t *testing.T) {
	kind := newSpawnForm().kind()
	clientstate.RememberModel("declared-wins", kind, "vendor/remembered")

	c := profiledCockpit("declared-wins", Options{
		OpenCreate:     true,
		CreateDefaults: SpawnDefaults{Model: "vendor/declared"},
	})

	assert.NewCollecting(t).Eq("vendor/declared", c.form.inputs[fieldModel].Value(), "model row")
}

// A declared kind selects which kind's memory is read.
func TestRememberedModelFollowsTheDeclaredKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	other := spawnKinds[len(spawnKinds)-1]
	if other == newSpawnForm().kind() {
		t.Skip("only one spawn kind")
	}
	clientstate.RememberModel("declared-kind", other, "vendor/for-other")

	c := profiledCockpit("declared-kind", Options{
		OpenCreate:     true,
		CreateDefaults: SpawnDefaults{Kind: other},
	})

	ck.Eq(other, c.form.kind(), "kind")
	ck.Eq("vendor/for-other", c.form.inputs[fieldModel].Value(), "model row")
}

func TestSpawnFormWithNothingRememberedStaysEmpty(t *testing.T) {
	c := profiledCockpit("nothing-remembered", Options{})

	c.openSpawnForm()

	assert.NewCollecting(t).Eq("", c.form.inputs[fieldModel].Value(), "model row falls back to the daemon default")
}

func TestTabCompletesCwd(t *testing.T) {
	ck := assert.NewCollecting(t)
	root := t.TempDir()
	ck.Require().NoError(os.Mkdir(filepath.Join(root, "project"), 0o755), "mkdir")
	c := formCockpit(t)
	c.form.moveFocus(int(fieldCwd) - int(c.form.focus))
	c.form.inputs[fieldCwd].SetValue(root + "/pro")

	c.handleKey(keyMsg("tab"))

	ck.Eq(root+"/project/", c.form.inputs[fieldCwd].Value(), "cwd")
	ck.Eq(fieldCwd, c.form.focus, "tab moved focus")
}

func TestTabAcceptsTheFirstSuggestionOnTheModelRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	seedModels(c, c.form.kind(), modelRows())
	focusModelRow(c)
	ck.Require().True(c.form.showSuggestions(), "no suggestions to begin with")
	want := c.form.suggest[0].GetId()

	c.handleKey(keyMsg("tab"))

	ck.Eq(want, c.form.inputs[fieldModel].Value(), "model")
	ck.Eq(fieldModel, c.form.focus, "tab moved focus")
}

// The KIND is remembered like the model and executor are: somebody who always
// creates claude children must not reopen on fundi — where the remembered
// claude model is unreachable, because that memory is keyed by kind.
func TestSpawnFormOpensOnTheRememberedKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	const profile = "remembered-kind"
	clientstate.RememberKind(profile, "claude")
	clientstate.RememberModel(profile, "claude", "vendor/claude-model")
	c := profiledCockpit(profile, Options{})

	c.openSpawnForm()

	ck.Eq("claude", c.form.kind(), "kind row")
	ck.Eq("vendor/claude-model", c.form.inputs[fieldModel].Value(),
		"the model row must come from the remembered KIND's memory, got")
}

// A declared kind is a decision; the remembered one is an inference.
func TestDeclaredKindOutranksTheRememberedKind(t *testing.T) {
	const profile = "declared-kind-wins"
	clientstate.RememberKind(profile, "claude")

	c := profiledCockpit(profile, Options{
		OpenCreate:     true,
		CreateDefaults: SpawnDefaults{Kind: "fundi"},
	})

	assert.NewCollecting(t).Eq("fundi", c.form.kind(), "kind row")
}

// The budget is remembered per kind and prefilled in the profile's display
// currency: a person types the number they see on screen.
func TestRememberedMaxCostPrefillsInDisplayCurrency(t *testing.T) {
	ck := assert.NewCollecting(t)
	const profile = "remembered-cost"
	clientstate.RememberMaxCost(profile, "fundi", 2)
	c := profiledCockpit(profile, Options{})
	c.currency = &clientstate.Currency{Code: "CAD", Rate: 1.38}

	c.openSpawnForm()

	ck.Eq("2.76", c.form.inputs[fieldMaxCost].Value(), "max-cost row (2 USD at 1.38)")
}

// A remembered 0 is "the operator cleared the cap", not "never set": the field
// must stay blank rather than come back as a limit they removed.
func TestClearedMaxCostStaysCleared(t *testing.T) {
	ck := assert.NewCollecting(t)
	const profile = "cleared-cost"
	clientstate.RememberMaxCost(profile, "fundi", 0)
	c := profiledCockpit(profile, Options{})

	c.openSpawnForm()

	ck.Eq("", c.form.inputs[fieldMaxCost].Value(), "max-cost row")
}

// A declared --max-cost is a decision and outranks the remembered one — it is
// what `create -i --max-cost 5` puts in the form instead of silently dropping.
func TestDeclaredMaxCostOutranksTheRememberedOne(t *testing.T) {
	ck := assert.NewCollecting(t)
	const profile = "declared-cost"
	clientstate.RememberMaxCost(profile, "fundi", 2)
	five := 5.0
	c := profiledCockpit(profile, Options{
		OpenCreate:     true,
		CreateDefaults: SpawnDefaults{MaxCost: &five},
	})

	ck.Eq("5", c.form.inputs[fieldMaxCost].Value(), "max-cost row")
}

// A kind change swaps the budget with the model and executor: a cap is per
// kind, so a fundi budget left in place would become a limit nobody set on a
// claude child.
func TestKindChangeSwapsTheRememberedBudget(t *testing.T) {
	ck := assert.NewCollecting(t)
	const profile = "cost-kind-swap"
	c := profiledCockpit(profile, Options{})
	c.openSpawnForm()
	clientstate.RememberMaxCost(profile, "claude", 7)
	c.form.kindIx = 1

	c.kindChanged()

	ck.Eq("7", c.form.inputs[fieldMaxCost].Value(), "max-cost row")
}

// A successful spawn records exactly what it SENT — the kind, and the budget
// (blank included, as 0 = unlimited, so a cleared cap does not come back).
func TestApplySpawnedRecordsTheKindAndBudget(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.profileName = "records-on-spawn"
	c.form.inputs[fieldCwd].SetValue("/tmp")
	c.form.kindIx = 1
	c.form.inputs[fieldMaxCost].SetValue("3")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "the form did not spawn")
	c.applySpawned(spawnedMsg{childID: "c_new"})

	ck.Eq("claude", clientstate.LastKindFor("records-on-spawn"), "remembered kind")
	usd, ok := clientstate.LastMaxCostFor("records-on-spawn", "claude")
	ck.True(ok, "the budget was not remembered")
	ck.Eq(3.0, usd, "remembered budget (USD)")
}

// A blank budget is recorded as unlimited, which is what makes a deliberate
// clear stick across the next open.
func TestApplySpawnedRecordsAClearedBudget(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.profileName = "records-cleared-cost"
	kind := c.form.kind()
	clientstate.RememberMaxCost("records-cleared-cost", kind, 4)
	c.form.inputs[fieldCwd].SetValue("/tmp")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "the form did not spawn")
	c.applySpawned(spawnedMsg{childID: "c_new"})

	usd, ok := clientstate.LastMaxCostFor("records-cleared-cost", kind)
	ck.True(ok, "a cleared budget must still be recorded")
	ck.Eq(0.0, usd, "a blank field means unlimited")
}

// A fork (`f` on a rail row) opens the form pointed at that child's history:
// kind locks to fundi, the kind row becomes unvisitable, and the model row
// seeds from the source's own model — "this conversation, a second copy".
func TestSpawnFormForkLocksKindAndSeedsTheSourceModel(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := profiledCockpit("fork-form", Options{})
	sum := summaryFor("c_src", "source", 0)
	sum.Kind = protocol.KindFundi
	sum.Model = "fakeor/mini"
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.selected = "c_src"

	c.forkSelected()

	ck.Require().NotNil(c.form, "the form must be open")
	ck.Eq("c_src", c.form.forkFrom.ChildID, "fork source")
	ck.Eq(protocol.KindFundi, c.form.kind(), "a fork's kind is fundi")
	ck.Eq("fakeor/mini", c.form.inputs[fieldModel].Value(), "model row seeds from the source")
	ck.Eq("", c.form.inputs[fieldName].Value(), "the fork's name is not the source's (a switch will want it)")

	// Tabbing steps OVER the locked kind row in both directions: name →
	// executor, and back.
	ck.Eq(fieldName, c.form.focus, "the form starts on the name row")
	c.form.moveFocus(+1)
	ck.Eq(fieldExecutor, c.form.focus, "tab skips the locked kind row")
	c.form.moveFocus(-1)
	ck.Eq(fieldName, c.form.focus, "and back")

	// The lock rides params onto the wire shape the spawn consumes.
	p, problem := c.form.params(c.currency)
	ck.Eq("", problem, "params")
	ck.Require().NotNil(p.forkFrom, "params.forkFrom")
	ck.Eq("c_src", p.forkFrom.ChildID, "params.forkFrom.ChildID")
	ck.Eq("", p.switchSource, "a plain fork closes nothing")
}

// A switch (`M`) is the fork form with the heavier post-spawn: the source
// closes and the new child takes its name. Every row opens prefilled from the
// source, so the form shows what the result would be, and the title names the
// operation before it runs.
func TestSpawnFormSwitchPrefillsFromTheSource(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := profiledCockpit("switch-form", Options{})
	sum := summaryFor("c_src", "source", 0)
	sum.Kind = protocol.KindFundi
	sum.Model = "fakeor/mini"
	sum.Cwd = "/work/src"
	cap := 2.5
	sum.MaxCost = &cap
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.selected = "c_src"

	c.switchModelSelected()

	ck.Require().NotNil(c.form, "the form must be open")
	ck.Eq("c_src", c.form.forkFrom.ChildID, "the fork source is also the switch source")
	ck.Eq("c_src", c.form.switchSource, "switch source")
	ck.Eq("source", c.form.inputs[fieldName].Value(), "name")
	ck.Eq("fakeor/mini", c.form.inputs[fieldModel].Value(), "model")
	ck.Eq("/work/src", c.form.inputs[fieldCwd].Value(), "cwd")
	ck.Eq(costField(2.5, c.currency), c.form.inputs[fieldMaxCost].Value(), "cap")
	ck.StrContains(c.form.view(80, 24, c.modelView, nil, c.currency), "switch model of c_src",
		"the title names the heavier operation")

	// Submitted as it opened, a switch changes nothing: refuse it.
	_, problem := c.form.params(c.currency)
	ck.StrContains(problem, "nothing to change", "an unchanged switch must be refused")

	// The same model on another kind is a real change (claude -> fundi).
	c.form.sourceKind = protocol.KindClaude
	_, problem = c.form.params(c.currency)
	ck.Eq("", problem, "same model, different kind is not 'nothing to change'")
	c.form.sourceKind = protocol.KindFundi

	// A blank model row is not "the daemon's default" for a switch.
	c.form.inputs[fieldModel].SetValue("")
	_, problem = c.form.params(c.currency)
	ck.StrContains(problem, "model is required", "a blank switch model must be refused")

	c.form.inputs[fieldModel].SetValue("openrouter/z-ai/glm-5.3-flash")
	p, problem := c.form.params(c.currency)
	ck.Eq("", problem, "params with a model set")
	ck.Eq("c_src", p.switchSource, "params.switchSource")
	ck.False(p.keepSource, "an untouched name replaces the source")

	// A clone onto the same model is allowed: only the name differs.
	c.form.inputs[fieldModel].SetValue("fakeor/mini")
	c.form.inputs[fieldName].SetValue("source-2")
	p, problem = c.form.params(c.currency)
	ck.Eq("", problem, "a clone may keep the model")
	ck.True(p.keepSource, "renamed → clone")
}

// ── secrets ─────────────────────────────────────────────────────────────────

// The secrets row is TRI-STATE on the wire: a blank row is ABSENT (the daemon
// inherits the spawner's set, or leaves a top-level spawn with none), "none" is
// a PRESENT empty list, and anything else is exactly that set. Collapsing a
// blank row into an empty list would silently strip every secret from a child's
// descendants.
func TestSpawnFormSecretsAreTriStateOnTheWire(t *testing.T) {
	ck := assert.NewCollecting(t)
	for _, tc := range []struct {
		row    string
		absent bool
		want   []string
	}{
		{"", true, nil},
		{"none", false, []string{}},
		{"github", false, []string{"github"}},
		{"github, aws-*", false, []string{"github", "aws-*"}},
	} {
		f := newSpawnForm()
		f.inputs[fieldCwd].SetValue("/tmp")
		f.inputs[fieldSecrets].SetValue(tc.row)
		p, problem := f.params(nil)
		ck.Require().Eq("", problem, "params for row %q", tc.row)
		wire := (&Cockpit{}).buildSpawnRequest(p).GetSecrets()
		if tc.absent {
			ck.Nil(p.secrets, "row %q must not be a set at all", tc.row)
			ck.Nil(wire, "row %q must send NO StringList (absent, not empty)", tc.row)
			continue
		}
		ck.Require().NotNil(p.secrets, "row %q must be a present set", tc.row)
		ck.Require().NotNil(wire, "row %q must send a present StringList", tc.row)
		ck.EqDeep(tc.want, wire.GetItems(), "row %q", tc.row)
	}
}

// An explicit none is a DIFFERENT wire value from an absent field, and the form
// says which one it is about to send. "none" is a word; the wire carries an
// empty set.
func TestSpawnFormShowsTheSecretsItWillSend(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)

	c.form.inputs[fieldSecrets].SetValue("none")
	out := ansi.Strip(c.form.view(110, 30, c.modelView, nil, nil))
	ck.StrContains(out, "secrets", "the row is on screen")
	ck.StrContains(out, "sends: none", "the form must name the set it sends")

	c.form.inputs[fieldSecrets].SetValue("github, aws-*")
	out = ansi.Strip(c.form.view(110, 30, c.modelView, nil, nil))
	ck.StrContains(out, "sends: github, aws-*", "the form shows the set it sends")

	// A blank row sends nothing, so there is no translation to name.
	c.form.inputs[fieldSecrets].SetValue("")
	out = ansi.Strip(c.form.view(110, 30, c.modelView, nil, nil))
	ck.NotStrContains(out, "sends:", "an absent field has no set to describe")
}

// ⇥ completes the segment under the cursor against the owner's definitions
// plus the literals, and a repeated press walks the matches: a name typed from
// memory is the case that needs this.
func TestSpawnFormSecretsTabCompletesNamesAndLiterals(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.secretDefs = []*rafikiv1.SecretDefinition{
		{Name: "github"}, {Name: "slack"}, {Name: "staging-db"},
	}
	ck.EqDeep([]string{"all", "github", "slack", "staging-db", "none"}, c.secretCandidates(),
		"candidates: all first, none last")

	c.form.moveFocus(int(fieldSecrets) - int(c.form.focus))
	ck.Require().Eq(fieldSecrets, c.form.focus, "focus")

	c.handleKey(keyMsg("tab"))
	ck.Eq("all", c.form.inputs[fieldSecrets].Value(), "a blank row completes to the first literal")

	c.form.inputs[fieldSecrets].SetValue("git")
	c.handleKey(keyMsg("tab"))
	ck.Eq("github", c.form.inputs[fieldSecrets].Value(), "a prefix completes to its one match")

	// Only the segment being typed is replaced: earlier names survive.
	c.form.inputs[fieldSecrets].SetValue("all, st")
	c.handleKey(keyMsg("tab"))
	ck.Eq("all, staging-db", c.form.inputs[fieldSecrets].Value(), "earlier segments survive")

	// An ambiguous prefix takes its first match; more typing disambiguates.
	c.form.inputs[fieldSecrets].SetValue("s")
	c.handleKey(keyMsg("tab"))
	ck.Eq("slack", c.form.inputs[fieldSecrets].Value(), "first match wins")
	c.form.inputs[fieldSecrets].SetValue("staging")
	c.handleKey(keyMsg("tab"))
	ck.Eq("staging-db", c.form.inputs[fieldSecrets].Value(), "a longer prefix disambiguates")

	c.form.inputs[fieldSecrets].SetValue("n")
	c.handleKey(keyMsg("tab"))
	ck.Eq("none", c.form.inputs[fieldSecrets].Value(), "none completes like any other candidate")
}

// A remembered set seeds the row exactly as a remembered model seeds its own,
// and it is what the form will SEND, not just what it displays.
func TestSpawnFormSeedsTheRememberedSecrets(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		LastSecrets: func() ([]string, bool) { return []string{"github", "aws-*"}, true },
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	ck.Eq("github, aws-*", c.form.inputs[fieldSecrets].Value(), "secrets row")
	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.EqDeep([]string{"github", "aws-*"}, c.buildSpawnRequest(p).GetSecrets().GetItems(), "wire set")
}

// A remembered EMPTY set is a real answer: it seeds as "none", which sends a
// present empty list, and a repeated open keeps showing it.
func TestSpawnFormRememberedNoneSeedsAsNone(t *testing.T) {
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		LastSecrets: func() ([]string, bool) { return []string{}, true },
	})
	assert.NewCollecting(t).Eq("none", c.form.inputs[fieldSecrets].Value(), "secrets row")
}

// The form has no MCP server row, so the profile's or preset's set must ride
// the form's spawn unchanged: a profile `mcp_servers = "none"` must not spawn
// an agent with every server.
func TestSpawnFormCarriesTheDeclaredMCPServersSet(t *testing.T) {
	ck := assert.NewCollecting(t)
	none := []string{}
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Cwd: "/tmp", MCPServers: &none},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	wire := c.buildSpawnRequest(p).GetMcpServers()
	ck.Require().NotNil(wire, "a declared none must ride the form spawn as a present empty list")
	ck.Len(wire.GetItems(), 0, "an explicit none carries no items")

	named := []string{"github"}
	c = NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Cwd: "/tmp", MCPServers: &named},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	wire = c.buildSpawnRequest(p).GetMcpServers()
	ck.Require().NotNil(wire, "a declared set must ride the form spawn")
	ck.EqDeep([]string{"github"}, wire.GetItems(), "the declared set rides unchanged")

	c = NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Cwd: "/tmp"},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.Nil(c.buildSpawnRequest(p).GetMcpServers(), "an absent declaration stays absent")
}

// The form has no MCP server row, so the `n` key -- the one spawn form opened
// without a create prefill -- must carry the profile's declared set, or the
// daemon applies its own default (all servers). CreateDefaults is empty here,
// as it is for `rafiki attach` and a bare `rafiki`.
//
// A fork and a model switch instead OMIT it: the daemon carries the source's
// MCP selection onto the fork, and a profile-derived set would count as the
// caller stating that choice and drop what the source had.
func TestSpawnFormsCarryTheProfileMCPServersSetOnTheOrdinaryFormOnly(t *testing.T) {
	check := func(t *testing.T, c *Cockpit) {
		t.Helper()
		ck := assert.NewCollecting(t)
		ck.Require().NotNil(c.form, "the form must be open")
		p, problem := c.form.params(nil)
		ck.Require().Eq("", problem, "form params")
		wire := c.buildSpawnRequest(p).GetMcpServers()
		ck.Require().NotNil(wire, "a declared none must ride the form spawn as a present empty list")
		ck.Len(wire.GetItems(), 0, "an explicit none carries no items")
	}
	checkOmitted := func(t *testing.T, c *Cockpit) {
		t.Helper()
		ck := assert.NewCollecting(t)
		ck.Require().NotNil(c.form, "the form must be open")
		p, problem := c.form.params(nil)
		ck.Require().Eq("", problem, "form params")
		ck.Nil(c.buildSpawnRequest(p).GetMcpServers(), "a fork or switch omits the profile set so the daemon carries the source's")
	}
	none := []string{}

	t.Run("n", func(t *testing.T) {
		c := profiledCockpit("mcp-forms-n", Options{ProfileMCPServers: &none})
		c.openSpawnForm()
		check(t, c)
	})

	t.Run("fork", func(t *testing.T) {
		c := profiledCockpit("mcp-forms-fork", Options{ProfileMCPServers: &none})
		sum := summaryFor("c_src", "source", 0)
		sum.Kind = protocol.KindFundi
		sum.Model = "fakeor/mini"
		c.rail.Seed([]*rafikiv1.ChildSummary{sum})
		c.selected = "c_src"
		c.forkSelected()
		checkOmitted(t, c)
	})

	t.Run("switch", func(t *testing.T) {
		c := profiledCockpit("mcp-forms-switch", Options{ProfileMCPServers: &none})
		sum := summaryFor("c_src", "source", 0)
		sum.Kind = protocol.KindClaude
		sum.Model = "claude-sonnet-4-5"
		c.rail.Seed([]*rafikiv1.ChildSummary{sum})
		c.selected = "c_src"
		c.switchModelOf("c_src", "claude-opus-4-1")
		checkOmitted(t, c)
	})
}

// `create -i --preset X` leaves the initial form ABSENT when X states a server
// set (the daemon applies the preset, and sending the profile's set alongside
// would intersect the two), while the `n` form opened from that cockpit carries
// the profile's own set because it holds no preset. A fork and a switch omit
// it: the daemon carries the source's MCP selection.
func TestCreateFormPresetLeavesTheProfileSetToTheFormsOpenedLater(t *testing.T) {
	none := []string{}
	newCockpit := func(name string) *Cockpit {
		return profiledCockpit(name, Options{
			OpenCreate:        true,
			CreateDefaults:    SpawnDefaults{Cwd: "/tmp", Preset: "researcher"},
			ProfileMCPServers: &none,
		})
	}
	initial := func(t *testing.T, c *Cockpit) {
		t.Helper()
		ck := assert.NewCollecting(t)
		ck.Require().NotNil(c.form, "OpenCreate did not open the form")
		p, problem := c.form.params(nil)
		ck.Require().Eq("", problem, "form params")
		got := c.buildSpawnRequest(p)
		ck.Eq("researcher", got.GetPreset(), "the preset rides the first form")
		ck.Nil(got.GetMcpServers(), "the preset's set stays absent so the daemon applies it")
	}
	ck := assert.NewCollecting(t)

	c := newCockpit("mcp-create-preset-initial")
	initial(t, c)

	c = newCockpit("mcp-create-preset-n")
	c.openSpawnForm()
	ck.Require().NotNil(c.form, "the n form must be open")
	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "n form params")
	wire := c.buildSpawnRequest(p).GetMcpServers()
	ck.Require().NotNil(wire, "n after a preset create must carry the profile none")
	ck.Len(wire.GetItems(), 0, "an explicit none carries no items")

	c = newCockpit("mcp-create-preset-fork")
	sum := summaryFor("c_src", "source", 0)
	sum.Kind = protocol.KindFundi
	sum.Model = "fakeor/mini"
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.selected = "c_src"
	c.forkSelected()
	ck.Require().NotNil(c.form, "the fork form must be open")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "fork form params")
	ck.Nil(c.buildSpawnRequest(p).GetMcpServers(), "fork after a preset create omits the profile set so the daemon carries the source's")

	c = newCockpit("mcp-create-preset-switch")
	sum = summaryFor("c_src", "source", 0)
	sum.Kind = protocol.KindClaude
	sum.Model = "claude-sonnet-4-5"
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.selected = "c_src"
	c.switchModelOf("c_src", "claude-opus-4-1")
	ck.Require().NotNil(c.form, "the switch form must be open")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "switch form params")
	ck.Nil(c.buildSpawnRequest(p).GetMcpServers(), "switch after a preset create omits the profile set so the daemon carries the source's")
}

// A remembered choice never outranks a declared one: what the caller passed is
// a decision and the profile's memory is an inference.
func TestSpawnFormDeclaredSecretsOutrankTheRememberedOnes(t *testing.T) {
	ck := assert.NewCollecting(t)
	remembered := func() ([]string, bool) { return []string{"all"}, true }

	declared := []string{"github"}
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true, LastSecrets: remembered,
		CreateDefaults: SpawnDefaults{Secrets: &declared},
	})
	ck.Eq("github", c.form.inputs[fieldSecrets].Value(), "a declared set")

	// An explicit empty declaration is "none", not "unset": nil is unset.
	empty := []string{}
	c = NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true, LastSecrets: remembered,
		CreateDefaults: SpawnDefaults{Secrets: &empty},
	})
	ck.Eq("none", c.form.inputs[fieldSecrets].Value(), "a declared empty set")
}

// With no accessor and nothing declared the row stays blank, which is the
// rigs' only path to "send nothing": a remembered value that was never there
// must not invent one.
func TestSpawnFormWithoutRememberedSecretsStaysAbsent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{BaseURL: "http://127.0.0.1:1", OpenCreate: true})
	ck.Eq("", c.form.inputs[fieldSecrets].Value(), "secrets row")
	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.Nil(c.buildSpawnRequest(p).GetSecrets(), "an untouched form sends no secrets field at all")
}

// A successful spawn records exactly the secret set it SENT, so the next open
// replays it. An ABSENT row records nothing: the daemon applied a preset or its
// default, and that is not a choice to replay.
func TestApplySpawnedRecordsTheSecretSet(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.profileName = "records-secrets"
	c.form.inputs[fieldCwd].SetValue("/tmp")
	c.form.inputs[fieldSecrets].SetValue("github, aws-*")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "the form did not spawn")
	c.applySpawned(spawnedMsg{childID: "c_new"})

	set, ok := clientstate.LastSecretsFor("records-secrets")
	ck.True(ok, "the secret set was not remembered")
	ck.EqDeep([]string{"github", "aws-*"}, set, "remembered secret set")
}

// "none" is a decision: it is sent as a present EMPTY set and must be replayed
// as one, not forgotten into "the daemon decides".
func TestApplySpawnedRecordsAClearedSecretSet(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.profileName = "records-cleared-secrets"
	c.form.inputs[fieldCwd].SetValue("/tmp")
	c.form.inputs[fieldSecrets].SetValue("none")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "the form did not spawn")
	c.applySpawned(spawnedMsg{childID: "c_new"})

	set, ok := clientstate.LastSecretsFor("records-cleared-secrets")
	ck.True(ok, "an explicit none must still be recorded")
	ck.EqDeep([]string{}, set, "remembered secret set")
}

// A blank row leaves the field ABSENT on the wire, so nothing is recorded: the
// daemon inherited or applied a preset, and the next open must not turn that
// into a decision of the operator's.
func TestApplySpawnedDoesNotRecordAbsentSecrets(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.profileName = "records-absent-secrets"
	c.form.inputs[fieldCwd].SetValue("/tmp")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "the form did not spawn")
	c.applySpawned(spawnedMsg{childID: "c_new"})

	_, ok := clientstate.LastSecretsFor("records-absent-secrets")
	ck.False(ok, "an absent field must not be remembered")
}

// Under a preset the remembered set is NOT seeded: the preset is a declaration,
// and a remembered `all` seeded into a blank row would be sent and would
// override a preset's `[]`. The blank row stays ABSENT, so the daemon applies
// the preset's own set (or its default when the preset sets none).
func TestSpawnFormDoesNotSeedRememberedSecretsUnderAPreset(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		LastSecrets:    func() ([]string, bool) { return []string{"all"}, true },
		CreateDefaults: SpawnDefaults{Preset: "researcher"},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	ck.Eq("", c.form.inputs[fieldSecrets].Value(), "secrets row")
	ck.Eq("(preset decides)", c.form.inputs[fieldSecrets].Placeholder, "the row says who decides")
	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.Nil(c.buildSpawnRequest(p).GetSecrets(), "the field stays absent so the preset applies")
}

// A declared set still wins under a preset: it is the caller's decision, and the
// form shows and sends it.
func TestSpawnFormDeclaredSecretsStillRideUnderAPreset(t *testing.T) {
	ck := assert.NewCollecting(t)
	declared := []string{"github"}
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		LastSecrets:    func() ([]string, bool) { return []string{"all"}, true },
		CreateDefaults: SpawnDefaults{Preset: "researcher", Secrets: &declared},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	ck.Eq("github", c.form.inputs[fieldSecrets].Value(), "secrets row")
}

// The key row is for the model's provider: it opens blank with "(your
// default)", shows what it will send when filled, and sends ProviderKeys only
// for a non-blank row.
func TestSpawnFormKeyRowShowsWhatItWillSend(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.inputs[fieldCwd].SetValue("/tmp")
	c.form.inputs[fieldModel].SetValue("openrouter/anthropic/claude-sonnet-5")
	c.form.refreshSuggestions(nil, c.modelView)
	ck.True(c.form.showsKeyRow(), "key row shown for openrouter")
	ck.Eq("openrouter", c.form.currentKeyProvider(), "provider from the model prefix")
	view := ansi.Strip(c.form.view(120, 30, c.modelView, nil, nil))
	ck.StrContains(view, "key (openrouter)", "row label names the provider")
	ck.StrContains(view, "(your default)", "blank row shows the default placeholder")

	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "blank key params")
	ck.Nil(p.providerKeys, "blank row is absent")
	ck.Nil((&Cockpit{}).buildSpawnRequest(p).GetProviderKeys(), "blank row sends no ProviderKeys")

	c.form.inputs[fieldKey].SetValue("acme")
	view = ansi.Strip(c.form.view(120, 30, c.modelView, nil, nil))
	ck.StrContains(view, "sends: openrouter/acme", "the row names the selection it sends")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "named key params")
	ck.EqDiff(map[string]string{"openrouter": "acme"}, p.providerKeys, "provider keys")
	wire := (&Cockpit{}).buildSpawnRequest(p).GetProviderKeys()
	ck.Require().NotNil(wire, "wire ProviderKeys")
	ck.EqDiff(map[string]string{"openrouter": "acme"}, wire.GetKeys(), "wire keys")

	// A full ref naming the same provider is accepted, and one for another
	// provider is refused.
	c.form.inputs[fieldKey].SetValue("openrouter/personal")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "full ref")
	ck.EqDiff(map[string]string{"openrouter": "personal"}, p.providerKeys, "full ref keys")

	c.form.inputs[fieldKey].SetValue("anthropic/personal")
	_, problem = c.form.params(nil)
	ck.StrContains(problem, "this model uses \"openrouter\"", "wrong provider refused")

	c.form.inputs[fieldKey].SetValue("ACME")
	_, problem = c.form.params(nil)
	ck.StrContains(problem, "key:", "invalid name refused")

	c.form.inputs[fieldKey].SetValue("central")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "central accepted")
	ck.EqDiff(map[string]string{"openrouter": "central"}, p.providerKeys, "central selection")
}

// The key row is hidden only for a ChatGPT-login provider, which takes no key,
// and the tab ring skips it. A locally served provider takes one.
func TestSpawnFormKeyRowHiddenOnlyForLoginProvider(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := formCockpit(t)
	c.form.inputs[fieldModel].SetValue("ollama/llama3")
	c.form.refreshSuggestions([]*rafikiv1.ModelRow{
		{Id: "ollama/llama3", Provider: "ollama", Source: "local"},
	}, c.modelView)
	ck.True(c.form.showsKeyRow(), "local provider takes a key")

	c.form.inputs[fieldModel].SetValue("chatgpt/gpt-5")
	c.form.refreshSuggestions([]*rafikiv1.ModelRow{
		{Id: "chatgpt/gpt-5", Provider: "chatgpt", Source: "login"},
	}, c.modelView)
	ck.False(c.form.showsKeyRow(), "ChatGPT login provider takes no key")

	c.form.inputs[fieldModel].SetValue("openrouter/anthropic/claude-sonnet-5")
	c.form.refreshSuggestions([]*rafikiv1.ModelRow{
		{Id: "openrouter/anthropic/claude-sonnet-5", Provider: "openrouter", Source: "builtin"},
	}, c.modelView)
	ck.True(c.form.showsKeyRow(), "builtin provider takes a key")
	ck.Eq("openrouter", c.form.currentKeyProvider(), "provider from the model row")
}

// The create form seeds its key row from the request's resolved selection
// (explicit --key, else profile keys): the current model provider's entry is
// shown, the other providers still ride the spawn, and changing the model to
// another provider moves the row to that provider's entry.
func TestSpawnFormSeedsResolvedProviderKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Model: "openrouter/anthropic/claude-sonnet-5"},
	})
	ck.Require().NotNil(c.form, "OpenCreate did not open the form")
	c.form.inputs[fieldCwd].SetValue("/tmp")
	c.SeedCreateProviderKeys(map[string]string{"openrouter": "acme", "anthropic": "work"})
	ck.Eq("acme", c.form.inputs[fieldKey].Value(), "the model provider's entry is shown")

	p, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params")
	ck.EqDiff(map[string]string{"openrouter": "acme", "anthropic": "work"}, p.providerKeys,
		"all resolved providers ride the spawn")

	// Changing the model to another provider shows that provider's entry.
	c.form.inputs[fieldModel].SetValue("anthropic/claude-sonnet-5")
	c.form.refreshSuggestions(nil, c.modelView)
	ck.Eq("anthropic", c.form.currentKeyProvider(), "provider for anthropic model")
	ck.Eq("work", c.form.inputs[fieldKey].Value(), "row moved to anthropic's entry")

	// Editing the row changes only that provider.
	c.form.inputs[fieldKey].SetValue("personal")
	p, problem = c.form.params(nil)
	ck.Require().Eq("", problem, "params after edit")
	ck.EqDiff(map[string]string{"openrouter": "acme", "anthropic": "personal"}, p.providerKeys,
		"other providers keep their entries")

	// A fork request seeds only its explicit entries.
	fork := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Model: "openrouter/anthropic/claude-sonnet-5"},
	})
	fork.SeedCreateProviderKeys(nil)
	fork.form.inputs[fieldCwd].SetValue("/tmp")
	p, problem = fork.form.params(nil)
	ck.Require().Eq("", problem, "fork params")
	ck.Nil(p.providerKeys, "no profile keys seeded into a form with none")
}

// ── Claude's own tools in the new-agent form ────────────────────────────────

// claudeToolsPlanAnswer is a choice_only answer for a planned spawn: the
// chosen lists (nil is ABSENT, an empty slice is an explicit none) and where
// they came from.
func claudeToolsPlanAnswer(source string, servers, tools []string) *rafikiv1.ListClaudeToolsResponse {
	resp := &rafikiv1.ListClaudeToolsResponse{ChoiceSource: source}
	if servers != nil {
		resp.ChosenMcpServers = &rafikiv1.StringList{Items: servers}
	}
	if tools != nil {
		resp.ChosenTools = &rafikiv1.StringList{Items: tools}
	}
	return resp
}

// planListingOf is the full checklist listing for a planned spawn: the servers
// and built-in tools drawn, what the agent would get, and the machine it would
// run on.
func planListingOf(chosen *rafikiv1.ListClaudeToolsResponse) *rafikiv1.ListClaudeToolsResponse {
	resp := claudeToolsListing(time.Now())
	resp.ChosenMcpServers = chosen.GetChosenMcpServers()
	resp.ChosenTools = chosen.GetChosenTools()
	resp.ChoiceSource = chosen.GetChoiceSource()
	resp.Machine = "greyshift"
	return resp
}

// claudeSpawnCockpit opens the create form for a claude agent on the fake
// checklist client, with no ask delivered yet.
func claudeSpawnCockpit(t *testing.T, client *claudeToolsClient) *Cockpit {
	t.Helper()
	c := NewCockpit(Options{
		BaseURL:        "http://127.0.0.1:1",
		OpenCreate:     true,
		CreateDefaults: SpawnDefaults{Kind: protocol.KindClaude, Cwd: "/tmp/work"},
	})
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	c.client = client
	assert.NewAborting(t).NotNil(c.form, "the create form did not open")
	return c
}

// focusClaudeTools moves the form's focus onto the Claude's-own-tools row.
func focusClaudeTools(t *testing.T, c *Cockpit) {
	t.Helper()
	for i := 0; i < int(spawnFieldCount); i++ {
		if c.form.focus == fieldClaudeTools {
			return
		}
		c.form.moveFocus(+1)
	}
	assert.NewAborting(t).Eq(fieldClaudeTools, c.form.focus, "could not focus the Claude's-own-tools row")
}

// spawnRequestOf builds the form's wire request, failing when the form does
// not validate yet.
func spawnRequestOf(t *testing.T, c *Cockpit) *rafikiv1.SpawnRequest {
	t.Helper()
	p, problem := c.form.params(nil)
	assert.NewAborting(t).Eq("", problem, "params")
	return c.buildSpawnRequest(p)
}

// deliverPlanAsk runs a choice_only ask command and returns the planned-spawn
// request that reached the daemon.
func deliverPlanAsk(t *testing.T, c *Cockpit, client *claudeToolsClient, cmd tea.Cmd) *rafikiv1.ListClaudeToolsRequest {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Require().NotNil(cmd, "no choice_only ask was armed")
	delivered(t, c, cmd)
	plans := client.planRequests()
	ck.Require().True(len(plans) > 0, "no planned-spawn call reached the daemon")
	return plans[len(plans)-1]
}

// openPlannedChecklist opens the Claude's-own-tools checklist from the form
// and delivers its listing answer.
func openPlannedChecklist(t *testing.T, c *Cockpit) *claudeToolsPane {
	t.Helper()
	ck := assert.NewAborting(t)
	focusClaudeTools(t, c)
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter on the Claude's-own-tools row opens the checklist")
	delivered(t, c, cmd)
	ck.Require().NotNil(c.claudeTools, "the checklist is open")
	ck.NotNil(c.claudeTools.resp, "the listing landed")
	return c.claudeTools
}

// The row is claude-only, like the workspace tools row, and asks nothing while
// it is hidden.
func TestSpawnFormClaudeToolsRowPerKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &claudeToolsClient{}
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill", "WebSearch", "WebFetch", "TaskStop"}), nil)

	fundi := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Kind: protocol.KindFundi, Cwd: "/tmp/work"},
	})
	fundi.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	fundi.client = client
	ck.Require().NotNil(fundi.form, "the fundi form opened")
	ck.NotStrContains(ansi.Strip(fundi.form.view(120, 30, fundi.modelView, nil, nil)),
		"claude's own tools", "a fundi form has no Claude's-own-tools row")
	ck.Nil(fundi.claudeToolsPlanAsk(true), "a hidden row asks nothing")
	ck.Eq(0, len(client.planRequests()), "no planned-spawn call for fundi")

	c := claudeSpawnCockpit(t, client)
	out := ansi.Strip(c.form.view(120, 30, c.modelView, nil, nil))
	ck.StrContains(out, "claude's own tools", "a claude form shows the row")
	// The row's own text, not just "default" anywhere in the view: the
	// workspace tools row already draws an option labelled default.
	ck.Eq("default", ansi.Strip(c.form.claudeToolsView()), "the row reads default before an answer")
	ck.Eq("default", c.form.claudeTools.summary(), "the row's value before an answer")
}

// The row is the daemon's choice_only answer for the form's current values:
// Default and Preset name where the lists came from, and the operator's own
// choice carries no prefix.
func TestSpawnFormClaudeToolsShowsSourcePrefixes(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill", "WebSearch", "WebFetch", "TaskStop"}), nil)
	c := claudeSpawnCockpit(t, client)

	req := deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))
	ck.True(req.GetChoiceOnly(), "the ask answers without asking a machine")
	ck.Eq("", req.GetChildId(), "a planned spawn names no child")
	ck.Require().NotNil(req.GetSpawn(), "the ask carries the planned spawn")
	ck.Eq(protocol.KindClaude, req.GetSpawn().GetKind(), "planned kind")
	ck.Eq("/tmp/work", req.GetSpawn().GetCwd(), "planned cwd")
	ck.Eq("Default: claude_docs, 4 built-in", c.form.claudeTools.summary(), "default prefix and the chosen lists")

	// A preset's lists carry the Preset prefix, debounced after the change.
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourcePreset, []string{"linear"}, []string{"all"}), nil)
	c.form.preset = "solo"
	tick := c.claudeToolsPlanAsk(false)
	ck.Require().NotNil(tick, "a changed preset re-asks, debounced")
	ck.Eq(1, len(client.planRequests()), "the debounce holds the ask until the tick")
	_, cmd := c.Update(claudeToolsPlanTickMsg{origin: c.form, seq: c.form.claudeTools.seq})
	delivered(t, c, cmd)
	plans := client.planRequests()
	ck.Require().Eq(2, len(plans), "the tick sent the ask")
	ck.Eq("solo", plans[1].GetSpawn().GetPreset(), "the ask carries the preset")
	ck.Eq("Preset: linear, all built-in", c.form.claudeTools.summary(), "preset prefix and the chosen lists")

	// The operator's own choice carries no prefix, and the baseline answer
	// already describes the form's values: a kept choice does not re-ask it.
	kept := []string{"claude_docs"}
	c.form.claudeTools.servers = &kept
	ck.Nil(c.claudeToolsPlanAsk(true), "a kept choice re-asks nothing")
	ck.Eq(2, len(client.planRequests()), "no new baseline ask for a kept choice")
	ck.Eq("claude_docs, all built-in", c.form.claudeTools.summary(), "the operator's own choice has no prefix")
	spawned := spawnRequestOf(t, c)
	ck.EqDeep([]string{"claude_docs"}, spawned.GetClaudeMcpServers().GetItems(), "the kept servers ride the spawn")
	ck.Nil(spawned.GetClaudeTools(), "the unkept tools stay absent")
}

// An answer for values the form has since changed is dropped, and the row
// reads default until the answer for the current values lands.
func TestSpawnFormClaudeToolsDropsAnAnswerForOlderValues(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"}), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))
	ck.Eq("Default: claude_docs, 1 built-in", c.form.claudeTools.summary(), "first answer")

	// The cwd changes: the answer in hand no longer describes the form.
	c.form.inputs[fieldCwd].SetValue("/tmp/other")
	ck.Require().NotNil(c.claudeToolsPlanAsk(false), "the changed cwd re-asks")
	oldSeq := c.form.claudeTools.seq - 1
	ck.Eq("default", c.form.claudeTools.summary(), "an answer for older values is not shown")

	// A late answer for the values before the change is dropped.
	late := claudeToolsPlanAnswer(claudeChoiceSourcePreset, []string{"linear"}, []string{"all"})
	client.answerPlan(late, nil)
	c.Update(claudeToolsPlanMsg{origin: c.form, seq: oldSeq, resp: late})
	ck.Nil(c.form.claudeTools.answer(), "an answer for older values is dropped")
	ck.Eq("default", c.form.claudeTools.summary(), "still no answer for the current values")

	// The tick fires and the answer for the current values lands.
	_, cmd := c.Update(claudeToolsPlanTickMsg{origin: c.form, seq: c.form.claudeTools.seq})
	delivered(t, c, cmd)
	ck.Eq("Preset: linear, all built-in", c.form.claudeTools.summary(), "the answer for the current values")
}

// An unchanged checklist sends neither list and no RPC, and returns to the
// form.
func TestSpawnFormClaudeToolsUnchangedChecklistSendsNeitherList(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"})), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	p := openPlannedChecklist(t, c)
	out := ansi.Strip(p.view(140, 40))
	ck.StrContains(out, "Claude tools  new agent", "the title names the planned agent")
	ck.StrContains(out, "greyshift", "the title names the machine from the answer")

	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "keeping an unchanged choice asks nothing new")
	ck.Nil(c.claudeTools, "ctrl+s returns to the form")
	ck.Eq(0, len(client.settings()), "no RPC is sent for a planned spawn")
	req := spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "unchanged servers send nothing")
	ck.Nil(req.GetClaudeTools(), "unchanged tools send nothing")
}

// One changed list is sent, and only that one; the row then shows the kept
// choice with no prefix.
func TestSpawnFormClaudeToolsChangedListSendsThatOneOnly(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill", "WebSearch", "TaskStop"})), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	p := openPlannedChecklist(t, c)
	for i := 0; i < 12; i++ {
		if r, ok := p.currentRow(); ok && r.kind == claudeRowBuiltin {
			break
		}
		c.handleKey(keyMsg("down"))
	}
	r, ok := p.currentRow()
	ck.Require().True(ok && r.kind == claudeRowBuiltin, "the cursor reached the built-in section")
	c.handleKey(keyMsg("space"))

	// The baseline is unchanged, so keeping asks nothing new.
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(c.claudeTools, "ctrl+s returns to the form")
	ck.Nil(cmd, "keeping a changed list asks nothing new")

	req := spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "the unchanged server list sends nothing")
	ck.Require().NotNil(req.GetClaudeTools(), "the changed tool list is sent")
	ck.EqDeep([]string{"WebSearch", "TaskStop"}, req.GetClaudeTools().GetItems(), "the changed tools")
	ck.Eq("claude_docs, 2 built-in", c.form.claudeTools.summary(), "the row shows the kept choice without a prefix")
	ck.Eq(0, len(client.settings()), "no RPC is sent for a planned spawn")
}

// An explicit none is a PRESENT empty list on the wire, never absent.
func TestSpawnFormClaudeToolsExplicitNoneIsSentEmpty(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	p := openPlannedChecklist(t, c)
	r, ok := p.currentRow()
	ck.Require().True(ok && r.kind == claudeRowServer, "the cursor starts on a server")
	c.handleKey(keyMsg("space"))

	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "keeping a changed list asks nothing new")

	req := spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeMcpServers(), "an explicit none is a present list")
	ck.Eq(0, len(req.GetClaudeMcpServers().GetItems()), "an explicit none has no entries")
	ck.Nil(req.GetClaudeTools(), "the unchanged tools send nothing")
	ck.Eq("none, 1 built-in", c.form.claudeTools.summary(), "the row shows none")
}

// esc discards what was changed in the checklist.
func TestSpawnFormClaudeToolsChecklistEscDiscards(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	openPlannedChecklist(t, c)
	c.handleKey(keyMsg("space"))
	c.handleKey(keyMsg("esc"))
	ck.Nil(c.claudeTools, "esc closes the checklist")
	ck.Nil(c.form.claudeTools.servers, "esc discards the changed servers")
	ck.Nil(c.form.claudeTools.tools, "esc discards the changed tools")

	req := spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "neither list rides the spawn after esc")
	ck.Nil(req.GetClaudeTools(), "neither list rides the spawn after esc")
	ck.Eq("Default: claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row still shows the daemon's choice")
}

// d goes back to the daemon's choice: the form then sends neither list and the
// row shows Default or Preset again.
func TestSpawnFormClaudeToolsChecklistDGoesBackToTheDaemonChoice(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"}), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	// Keep a choice: uncheck the server.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"})), nil)
	openPlannedChecklist(t, c)
	c.handleKey(keyMsg("space"))
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "keeping a changed list asks nothing new")
	ck.Require().NotNil(c.form.claudeTools.servers, "a choice is kept")
	req := spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeMcpServers(), "the kept servers ride the spawn")

	// Reopen the checklist and press d: back to the baseline, already in hand.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"})), nil)
	openPlannedChecklist(t, c)
	_, cmd = c.handleKey(keyMsg("d"))
	ck.Nil(c.claudeTools, "d returns to the form")
	ck.Nil(cmd, "the cached baseline needs no re-ask")

	ck.Nil(c.form.claudeTools.servers, "d clears the kept servers")
	ck.Nil(c.form.claudeTools.tools, "d clears the kept tools")
	req = spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "the spawn sends neither list")
	ck.Nil(req.GetClaudeTools(), "the spawn sends neither list")
	ck.Eq("Default: claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row shows the daemon's choice again")
}

// An older daemon does not know the verb, or knows it for an existing agent only
// and asks for its id. The row says so either way and does not open.
func TestSpawnFormClaudeToolsOlderDaemon(t *testing.T) {
	for name, answer := range map[string]error{
		"without the verb":           connect.NewError(connect.CodeUnimplemented, errors.New("unknown method")),
		"for an existing agent only": connect.NewError(connect.CodeInvalidArgument, errors.New("child_id is required")),
	} {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			client := &claudeToolsClient{}
			client.answerPlan(nil, answer)
			c := claudeSpawnCockpit(t, client)
			deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

			ck.True(c.form.claudeTools.unimplemented, "the daemon cannot list Claude's tools")
			out := ansi.Strip(c.form.view(120, 30, c.modelView, nil, nil))
			ck.StrContains(out, "needs a newer daemon", "the row says so")
			ck.Nil(c.claudeToolsPlanAsk(true), "an older daemon is not asked again")

			focusClaudeTools(t, c)
			_, cmd := c.handleKey(keyMsg("enter"))
			ck.Nil(cmd, "the row does not open")
			ck.Nil(c.claudeTools, "no checklist on an older daemon")
			_, cmd = c.handleKey(keyMsg("space"))
			ck.Nil(cmd, "space does not open it either")
			ck.Nil(c.claudeTools, "no checklist on an older daemon")
		})
	}
}

// A changed executor or cwd keeps a choice, leaving claude and coming back
// keeps it, and a fundi spawn never carries it.
func TestSpawnFormClaudeToolsChoiceSurvivesValueChanges(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill", "WebSearch"}), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill", "WebSearch"})), nil)
	p := openPlannedChecklist(t, c)
	for i := 0; i < 12; i++ {
		if r, ok := p.currentRow(); ok && r.kind == claudeRowBuiltin {
			break
		}
		c.handleKey(keyMsg("down"))
	}
	c.handleKey(keyMsg("space"))
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "keeping a changed list asks nothing new")
	ck.Require().NotNil(c.form.claudeTools.tools, "the changed tools are kept")
	ck.Nil(c.form.claudeTools.servers, "the unchanged servers are not")

	// The executor changes: the choice stays and the row re-asks.
	c.form.inputs[fieldExecutor].SetValue("greyshift")
	ck.Require().NotNil(c.claudeToolsPlanAsk(false), "the executor change re-asks")
	ck.Nil(c.form.claudeTools.servers, "the kept choice survives the executor change")
	ck.Require().NotNil(c.form.claudeTools.tools, "the kept choice survives the executor change")

	// The cwd changes: still kept, the baseline ask leaves the kept lists off
	// (it asks for the daemon's own choice), and the kept choice still rides
	// the spawn.
	c.form.inputs[fieldCwd].SetValue("/tmp/elsewhere")
	ck.Require().NotNil(c.claudeToolsPlanAsk(false), "the cwd change re-asks")
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill", "WebSearch"}), nil)
	_, cmd = c.Update(claudeToolsPlanTickMsg{origin: c.form, seq: c.form.claudeTools.seq})
	delivered(t, c, cmd)
	plans := client.planRequests()
	last := plans[len(plans)-1].GetSpawn()
	ck.Eq("greyshift", last.GetExecutorRef(), "the ask carries the new executor")
	ck.Eq("/tmp/elsewhere", last.GetCwd(), "the ask carries the new cwd")
	ck.Nil(last.GetClaudeTools(), "the baseline ask leaves the kept tools off")
	ck.Nil(last.GetClaudeMcpServers(), "the unkept servers stayed absent")
	ck.Eq("claude_docs, 1 built-in", c.form.claudeTools.summary(), "the kept choice still shows with no prefix")
	req := spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeTools(), "the kept tools still ride the spawn")
	ck.EqDeep([]string{"WebSearch"}, req.GetClaudeTools().GetItems(), "the kept tools")
	ck.Nil(req.GetClaudeMcpServers(), "the unkept servers stay absent")

	// Leaving claude and coming back keeps the choice; a fundi spawn never
	// carries either list.
	c.form.setKind(protocol.KindFundi)
	ck.False(c.form.showsClaudeTools(), "the row is hidden for fundi")
	req = spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "a fundi spawn carries no claude servers")
	ck.Nil(req.GetClaudeTools(), "a fundi spawn carries no claude tools")
	c.form.setKind(protocol.KindClaude)
	ck.Require().NotNil(c.form.claudeTools.tools, "coming back to claude keeps the choice")
	req = spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeTools(), "the kept tools ride the spawn again")
	ck.EqDeep([]string{"WebSearch"}, req.GetClaudeTools().GetItems(), "the kept tools")
}

// A clone or switch of a claude agent carries the source's lists as before
// and shows them in the row; d goes back to those stored lists, which the
// form's carry keeps sending.
func TestSpawnFormCloneShowsTheSourceClaudeTools(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	c.client = client
	sum := summaryFor("c_src", "source", 0)
	sum.Kind = protocol.KindClaude
	sum.Cwd = "/tmp/src"
	sum.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_docs"}}
	sum.ClaudeTools = &rafikiv1.StringList{Items: []string{"Skill"}}
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.focus = focusRail
	c.selected = "c_src"

	c.switchModelOf("c_src", "")
	ck.Require().NotNil(c.form, "the switch form opened")
	ck.Require().Eq(protocol.KindClaude, c.form.kind(), "a claude source opens on claude")
	c.form.inputs[fieldModel].SetValue("anthropic/claude-sonnet-4-5")

	req := spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeMcpServers(), "the clone carries the source's servers")
	ck.EqDeep([]string{"claude_docs"}, req.GetClaudeMcpServers().GetItems(), "source servers")
	ck.Require().NotNil(req.GetClaudeTools(), "the clone carries the source's tools")
	ck.EqDeep([]string{"Skill"}, req.GetClaudeTools().GetItems(), "source tools")

	// The row shows them: opening the form armed the baseline ask, which for a
	// fork carries the source's lists.
	ck.NotEq("", c.form.claudeTools.asked, "opening the form armed the ask")
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceRequest,
		[]string{"claude_docs"}, []string{"Skill"}), nil)
	delivered(t, c, c.fetchClaudeToolsPlanCmd(c.form, c.form.claudeTools.seq, c.claudeToolsBaselineRequest()))
	ck.Eq("claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row shows the source's lists with no prefix")

	// Keep a change: uncheck the built-in Skill.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceRequest,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	p := openPlannedChecklist(t, c)
	for i := 0; i < 12; i++ {
		if r, ok := p.currentRow(); ok && r.kind == claudeRowBuiltin {
			break
		}
		c.handleKey(keyMsg("down"))
	}
	c.handleKey(keyMsg("space"))
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "keeping a changed list asks nothing new")
	ck.Require().NotNil(c.form.claudeTools.tools, "the changed tools are kept")
	req = spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeTools(), "the kept tools ride the spawn")
	ck.Eq(0, len(req.GetClaudeTools().GetItems()), "the kept tools are an explicit none")
	ck.EqDeep([]string{"claude_docs"}, req.GetClaudeMcpServers().GetItems(), "the source's servers still ride")

	// d goes back to the source's stored lists, which the carry keeps sending.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceRequest,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	openPlannedChecklist(t, c)
	_, cmd = c.handleKey(keyMsg("d"))
	ck.Nil(cmd, "the cached baseline needs no re-ask")
	req = spawnRequestOf(t, c)
	ck.EqDeep([]string{"claude_docs"}, req.GetClaudeMcpServers().GetItems(), "the clone still carries the source's servers")
	ck.EqDeep([]string{"Skill"}, req.GetClaudeTools().GetItems(), "the clone carries the source's tools again")
	ck.Eq("claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row shows the source's lists again")
}

// F1: a kept list equal to the daemon's baseline choice is dropped, so the row
// reads Default or Preset and the spawn sends nothing; a later baseline change
// that meets the kept list drops it too.
func TestSpawnFormClaudeToolsKeptEqualToBaselineIsDropped(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"}), nil)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))

	// A kept list that equals the baseline is dropped on arrival.
	kept := []string{"claude_docs"}
	c.form.claudeTools.servers = &kept
	c.form.claudeTools.normalize(c.form.claudeTools.answer())
	ck.Nil(c.form.claudeTools.servers, "a kept list equal to the baseline is dropped")
	ck.Eq("Default: claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row reads Default again")

	// A kept list that differs stays and rides the spawn.
	kept = []string{"linear"}
	c.form.claudeTools.servers = &kept
	c.form.claudeTools.normalize(c.form.claudeTools.answer())
	ck.NotNil(c.form.claudeTools.servers, "a kept list that differs stays")
	ck.Eq("linear, 1 built-in", c.form.claudeTools.summary(), "the kept choice has no prefix")

	// A preset change whose baseline equals the kept list drops it: going back
	// to the first choice sends nothing.
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourcePreset, []string{"linear"}, []string{"Skill"}), nil)
	c.form.preset = "solo"
	ck.Require().NotNil(c.claudeToolsPlanAsk(false), "the preset change re-asks the baseline")
	_, cmd := c.Update(claudeToolsPlanTickMsg{origin: c.form, seq: c.form.claudeTools.seq})
	delivered(t, c, cmd)
	ck.Nil(c.form.claudeTools.servers, "a baseline change to the kept list drops it")
	ck.Eq("Preset: linear, 1 built-in", c.form.claudeTools.summary(), "the row names the preset")
	req := spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "the spawn sends nothing again")
	ck.Nil(req.GetClaudeTools(), "the spawn sends nothing again")

	// A declared -i list equal to the baseline is dropped when the answer
	// lands.
	declared := []string{"claude_docs"}
	client2 := &claudeToolsClient{}
	client2.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"}), nil)
	pf := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{Kind: protocol.KindClaude, Cwd: "/tmp/work", ClaudeMCPServers: &declared},
	})
	pf.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	pf.client = client2
	deliverPlanAsk(t, pf, client2, pf.claudeToolsPlanAsk(true))
	ck.Nil(pf.form.claudeTools.servers, "a declared list equal to the baseline is dropped on arrival")
	ck.Eq("Default: claude_docs, 1 built-in", pf.form.claudeTools.summary(), "the row reads Default")
	ck.Nil(spawnRequestOf(t, pf).GetClaudeMcpServers(), "the spawn sends nothing for it")
}

// F4: a refusal other than Unimplemented clears the ask key, so the next
// trigger (a value change, ctrl+s with no change) asks again instead of
// leaving the row stuck on its error.
func TestSpawnFormClaudeToolsErrorRetriesOnTheNextTrigger(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	fail := connect.NewError(connect.CodeInternal, errors.New("listing exploded"))
	client.answerPlan(nil, fail)
	c := claudeSpawnCockpit(t, client)
	deliverPlanAsk(t, c, client, c.claudeToolsPlanAsk(true))
	ck.Eq("listing exploded", c.form.claudeTools.summary(), "the row shows the daemon's refusal")
	ck.Eq("", c.form.claudeTools.asked, "the failed ask is cleared so the next trigger retries")

	// A value change retries and the answer lands.
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceDefault, []string{"claude_docs"}, []string{"Skill"}), nil)
	c.form.inputs[fieldCwd].SetValue("/tmp/other")
	ck.Require().NotNil(c.claudeToolsPlanAsk(false), "the changed value retries the ask")
	_, cmd := c.Update(claudeToolsPlanTickMsg{origin: c.form, seq: c.form.claudeTools.seq})
	delivered(t, c, cmd)
	ck.Eq("Default: claude_docs, 1 built-in", c.form.claudeTools.summary(), "the retry answered the row")

	// The listing succeeds while the choice_only ask fails: opening the
	// checklist retries the failed ask, and so does ctrl+s with no change.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	client.answerChoiceErr(fail)
	c.form.preset = "solo"
	ck.Require().NotNil(c.claudeToolsPlanAsk(false), "the preset change asks again")
	_, cmd = c.Update(claudeToolsPlanTickMsg{origin: c.form, seq: c.form.claudeTools.seq})
	delivered(t, c, cmd)
	openPlannedChecklist(t, c)
	ck.Eq("listing exploded", c.form.claudeTools.summary(), "the opened checklist retried the ask and it failed again")

	client.answerChoiceErr(nil)
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourcePreset, []string{"linear"}, []string{"all"}), nil)
	_, cmd = c.handleKey(ctrlKey('s'))
	ck.Require().NotNil(cmd, "ctrl+s with no change retries the failed baseline ask")
	delivered(t, c, cmd)
	ck.Eq("Preset: linear, all built-in", c.form.claudeTools.summary(), "the retry answered the row")
	ck.Nil(c.claudeTools, "ctrl+s returned to the form")
}

// F5: on a claude switch form that would restart in place (no list rides
// /model), d goes back to the child's stored lists rather than to Default or
// Preset, and a kept change refuses the restart with the way out named.
func TestSpawnFormSwitchFormDShowsTheStoredLists(t *testing.T) {
	ck := assert.NewAborting(t)
	client := &claudeToolsClient{}
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	c.client = client
	sum := summaryFor("c_src", "scout", 0)
	sum.Kind = protocol.KindClaude
	sum.Model = "claude-opus-5"
	sum.Cwd = "/tmp/src"
	sum.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_docs"}}
	sum.ClaudeTools = &rafikiv1.StringList{Items: []string{"Skill"}}
	c.rail.Seed([]*rafikiv1.ChildSummary{sum})
	c.focus = focusRail
	c.selected = "c_src"

	c.switchModelOf("c_src", "anthropic/claude-sonnet-5")
	ck.Require().NotNil(c.form, "the switch form opened")
	ck.Require().Eq(protocol.KindClaude, c.form.kind(), "a claude source opens on claude")
	ck.NotEq("", c.form.claudeTools.asked, "opening the form armed the baseline ask")
	client.answerPlan(claudeToolsPlanAnswer(claudeChoiceSourceRequest,
		[]string{"claude_docs"}, []string{"Skill"}), nil)
	delivered(t, c, c.fetchClaudeToolsPlanCmd(c.form, c.form.claudeTools.seq, c.claudeToolsBaselineRequest()))
	ck.Eq("claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row shows the child's stored lists")

	// A change kept here cannot ride the in-place restart.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceRequest,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	p := openPlannedChecklist(t, c)
	for i := 0; i < 12; i++ {
		if r, ok := p.currentRow(); ok && r.kind == claudeRowBuiltin {
			break
		}
		c.handleKey(keyMsg("down"))
	}
	c.handleKey(keyMsg("space"))
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "keeping a changed list asks nothing new")
	ck.Require().NotNil(c.form.claudeTools.tools, "the changed tools are kept")
	ck.Eq("claude_docs, none built-in", c.form.claudeTools.summary(), "the kept choice has no prefix")

	// Enter submits the switch from the form's own row, not the checklist.
	for c.form.focus != fieldName {
		c.form.moveFocus(+1)
	}
	c.handleKey(keyMsg("enter"))
	ck.StrContains(c.form.err, "Claude's own tools change on the running agent", "the restart names the way out")

	// d goes back to the stored lists: the row never reads Default or Preset.
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceRequest,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	openPlannedChecklist(t, c)
	_, cmd = c.handleKey(keyMsg("d"))
	ck.Nil(cmd, "the cached baseline needs no re-ask")
	ck.Nil(c.form.claudeTools.tools, "d clears the kept choice")
	ck.Eq("claude_docs, 1 built-in", c.form.claudeTools.summary(), "the row shows the stored lists again")

	after, problem := c.form.params(nil)
	ck.Require().Eq("", problem, "params after d")
	_, why := c.restartPlan(after)
	ck.Eq("", why, "after d the restart is allowed again")
}

// N1: when the baseline answer is missing (still pending or failed) and a side
// has no kept list, the planned checklist adopts the listing's chosen lists for
// that side, so it ticks what the daemon would give rather than everything.
func TestSpawnFormClaudeToolsChecklistWithoutBaselineAdoptsListingChosen(t *testing.T) {
	ck := assert.NewAborting(t)

	// The baseline ask is still pending when the checklist opens.
	client := &claudeToolsClient{}
	client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourcePreset,
		[]string{"linear"}, []string{"Skill"})), nil)
	c := claudeSpawnCockpit(t, client)
	ck.Require().NotNil(c.claudeToolsPlanAsk(true), "the baseline ask is armed")
	p := openPlannedChecklist(t, c)
	ck.Nil(c.form.claudeTools.answer(), "the baseline answer has not landed")
	linear := claudeListingServer(p.resp, "claude_ai_Linear")
	docs := claudeListingServer(p.resp, "claude_docs")
	ck.Require().NotNil(linear, "the listing has linear")
	ck.Require().NotNil(docs, "the listing has claude_docs")
	ck.Eq(boxOn, p.sel.serverState(linear), "the listing's chosen server is ticked")
	ck.Eq(boxOff, p.sel.serverState(docs), "an unchosen server is not ticked")
	ck.Eq(boxOn, p.sel.builtinState("Skill"), "the listing's chosen built-in is ticked")
	ck.Eq(boxOff, p.sel.builtinState("WebSearch"), "an unchosen built-in is not ticked")

	// An unchanged checklist still sends nothing.
	_, cmd := c.handleKey(ctrlKey('s'))
	ck.Nil(cmd, "nothing to retry while the baseline ask is in flight")
	req := spawnRequestOf(t, c)
	ck.Nil(req.GetClaudeMcpServers(), "an unchanged checklist sends nothing")
	ck.Nil(req.GetClaudeTools(), "an unchanged checklist sends nothing")

	// Unchecking the chosen server keeps an explicit none, not all-but-one.
	openPlannedChecklist(t, c)
	c.handleKey(keyMsg("down"))
	c.handleKey(keyMsg("space"))
	_, _ = c.handleKey(ctrlKey('s'))
	req = spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeMcpServers(), "the changed servers are kept")
	ck.Eq(0, len(req.GetClaudeMcpServers().GetItems()), "unchecking the chosen server is an explicit none, not all-but-one")
	ck.Nil(req.GetClaudeTools(), "the unchanged tools send nothing")

	// A failed baseline ask behaves the same.
	failing := &claudeToolsClient{}
	failing.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourceDefault,
		[]string{"claude_docs"}, []string{"Skill"})), nil)
	failing.answerChoiceErr(connect.NewError(connect.CodeInternal, errors.New("listing exploded")))
	c2 := claudeSpawnCockpit(t, failing)
	deliverPlanAsk(t, c2, failing, c2.claudeToolsPlanAsk(true))
	ck.Nil(c2.form.claudeTools.answer(), "the baseline ask failed")
	p2 := openPlannedChecklist(t, c2)
	docs2 := claudeListingServer(p2.resp, "claude_docs")
	linear2 := claudeListingServer(p2.resp, "claude_ai_Linear")
	ck.Require().NotNil(docs2, "the listing has claude_docs")
	ck.Require().NotNil(linear2, "the listing has linear")
	ck.Eq(boxOn, p2.sel.serverState(docs2), "the listing's chosen server is ticked")
	ck.Eq(boxOff, p2.sel.serverState(linear2), "an unchosen server is not ticked")
	ck.Eq(boxOn, p2.sel.builtinState("Skill"), "the listing's chosen built-in is ticked")
	ck.Eq(boxOff, p2.sel.builtinState("WebSearch"), "an unchosen built-in is not ticked")

	// A kept list on one side stays while the other side adopts the listing's
	// chosen list.
	kept := []string{"claude_docs"}
	c3client := &claudeToolsClient{}
	c3client.answerPlan(planListingOf(claudeToolsPlanAnswer(claudeChoiceSourcePreset,
		[]string{"linear"}, []string{"Skill"})), nil)
	c3client.answerChoiceErr(connect.NewError(connect.CodeInternal, errors.New("listing exploded")))
	c3 := claudeSpawnCockpit(t, c3client)
	c3.form.claudeTools.servers = &kept
	p3 := openPlannedChecklist(t, c3)
	ck.Nil(c3.form.claudeTools.answer(), "no baseline answer")
	docs3 := claudeListingServer(p3.resp, "claude_docs")
	linear3 := claudeListingServer(p3.resp, "claude_ai_Linear")
	ck.Require().NotNil(docs3, "the listing has claude_docs")
	ck.Require().NotNil(linear3, "the listing has linear")
	ck.Eq(boxOn, p3.sel.serverState(docs3), "the kept server stays ticked")
	ck.Eq(boxOff, p3.sel.serverState(linear3), "the listing's unchosen server is not ticked")
	ck.Eq(boxOn, p3.sel.builtinState("Skill"), "the other side adopted the listing's chosen built-in")
	ck.Eq(boxOff, p3.sel.builtinState("WebSearch"), "an unchosen built-in is not ticked")
	_, _ = c3.handleKey(ctrlKey('s'))
	req3 := spawnRequestOf(t, c3)
	ck.Require().NotNil(req3.GetClaudeMcpServers(), "the kept list stays kept")
	ck.EqDeep([]string{"claude_docs"}, req3.GetClaudeMcpServers().GetItems(), "the kept server")
	ck.Nil(req3.GetClaudeTools(), "the adopted tools send nothing")
}

// Declared lists (create -i with --claude-mcp-servers / --claude-tools)
// prefill the row's choice and ride the spawn; without one, neither list is
// sent.
func TestSpawnFormClaudeToolsPrefilledFromDefaults(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"claude_docs"}
	tools := []string{}
	c := NewCockpit(Options{
		BaseURL: "http://127.0.0.1:1", OpenCreate: true,
		CreateDefaults: SpawnDefaults{
			Kind: protocol.KindClaude, Cwd: "/tmp/work",
			ClaudeMCPServers: &servers, ClaudeTools: &tools,
		},
	})
	c.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	req := spawnRequestOf(t, c)
	ck.Require().NotNil(req.GetClaudeMcpServers(), "the declared servers ride the spawn")
	ck.EqDeep([]string{"claude_docs"}, req.GetClaudeMcpServers().GetItems(), "declared servers")
	ck.Require().NotNil(req.GetClaudeTools(), "the declared none stays present")
	ck.Eq(0, len(req.GetClaudeTools().GetItems()), "a declared none is empty, not absent")

	bare := claudeSpawnCockpit(t, &claudeToolsClient{})
	req = spawnRequestOf(t, bare)
	ck.Nil(req.GetClaudeMcpServers(), "an undeclared form sends no servers")
	ck.Nil(req.GetClaudeTools(), "an undeclared form sends no tools")
}
