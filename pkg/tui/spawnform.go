// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/clientstate"
	"go.graveland.dev/rafiki/pkg/costfmt"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/modelquery"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/proxyenv"
)

// spawnKinds are the child kinds the cockpit can create, in cycle order.
//
// This is a CHOICE field rather than a text input because the set is closed and
// two characters wrong ("fundy") produces a spawn the daemon rejects after the
// form has already been dismissed. A free-text field for a two-value enum is a
// typo waiting to cost a round trip.
var spawnKinds = []string{protocol.KindFundi, protocol.KindClaude}

// workspaceMode is one option of the workspace tools row: the value that rides
// the wire and the word the row shows for it. They are distinct because the
// default IS the empty value, and a row rendering "( )" is not a choice anybody
// can read.
type workspaceMode struct{ value, label string }

// workspaceModes are the workspace tools row's options, in cycle order.
//
// Index 0 is the DEFAULT, and it sends "": the daemon decides — rafiki's
// executor-routed workspace tools wherever it can actually serve them, Claude
// Code's built-in file and shell tools otherwise. It is first because it is
// what a form nobody has touched must produce: the daemon knows which mode this
// machine can honour and the form does not.
//
// The other two are PINS and ride the wire verbatim, so a client that knows
// which tools it wants cannot have that decision re-made for it.
var workspaceModes = []workspaceMode{
	{value: "", label: "default"},
	{value: protocol.WorkspaceToolsRafiki, label: "rafiki"},
	{value: protocol.WorkspaceToolsNative, label: "native"},
}

// spawnField indexes the form's rows. The order is the tab order, and it runs
// most-edited to least: a name is what you always set and a cwd is what you
// almost never do. The model row is LAST deliberately: it is the field you
// most often leave alone, and tabbing to set a cost cap should not have to
// pass through it. Executor sits beside kind because both decide where/how a
// child runs; the model only decides what it runs.
type spawnField int

const (
	fieldName spawnField = iota
	fieldKind
	// fieldWorkspaceTools sits beside the kind row because it exists only for
	// one kind: a claude child's built-in file and shell tools are the thing
	// rafiki can replace, and no other kind has any.
	fieldWorkspaceTools
	// fieldClaudeTools follows it under the same condition: which of Claude
	// Code's own MCP servers and built-in tools a claude child loads is a
	// choice about the same runtime, so it sits beside the row that decides
	// how that runtime's tools are served.
	fieldClaudeTools
	fieldExecutor
	// fieldSecrets sits beside the executor row: both are per-spawn choices
	// about what the child can reach, and the secret set is the one that
	// decides which credentials it may use.
	fieldSecrets
	// fieldKey selects the provider key for the model's provider, when that
	// provider takes one.
	fieldKey
	fieldCwd
	fieldMaxCost
	fieldModel
	spawnFieldCount
)

func (f spawnField) label() string {
	switch f {
	case fieldName:
		return "name"
	case fieldKind:
		return "kind"
	case fieldWorkspaceTools:
		return "workspace tools"
	case fieldClaudeTools:
		return "claude's own tools"
	case fieldExecutor:
		return "executor"
	case fieldSecrets:
		return "secrets"
	case fieldKey:
		return "key"
	case fieldCwd:
		return "cwd"
	case fieldMaxCost:
		return "max-cost"
	case fieldModel:
		return "model"
	}
	return "?"
}

// choiceRow reports whether the row is a fixed-option cycle rather than a text
// input. A choice row has no cursor and takes no text, so a printable key
// pressed on it is SWALLOWED: routing one into an input nobody can see is how a
// keystroke disappears with no error anywhere.
func (f spawnField) choiceRow() bool {
	return f == fieldKind || f == fieldWorkspaceTools || f == fieldClaudeTools
}

// spawnParams is what the form produces. A separate type from the wire request
// so the form owes nothing to the generated package.
type spawnParams struct {
	name     string
	kind     string
	model    string
	executor string
	cwd      string
	maxCost  *float64
	// secrets is the secret set that rides SpawnRequest.Secrets. The pointer
	// carries the field's TRI-STATE: nil is ABSENT (the daemon inherits the
	// spawner's set, or leaves a top-level spawn with none), a non-nil empty
	// slice is an explicit NONE, and a non-nil non-empty set is exactly what
	// was typed. Collapsing absent and empty would turn "inherit" into "no
	// secrets" for every child spawned by a child.
	secrets *[]string
	// providerKeys is the explicit provider key selection from the key row:
	// provider name to key name, nil when the row is blank (absent, so the
	// daemon's parent, source, preset, default and central rules apply).
	providerKeys map[string]string
	// preset is not a form field: it arrives via SpawnDefaults and rides every
	// spawn this form issues, resolved daemon-side via Controller.Spawn.
	preset string
	// mcpServers is not a form field either: it is the server set the caller
	// already resolved (preset or profile) and it rides every spawn unchanged,
	// except a fundi fork, which leaves it off the wire so the daemon copies the
	// source's edited server set instead of reading it as a stated choice. Nil
	// stays ABSENT (the daemon's default, all); a non-nil empty slice is the
	// explicit none.
	mcpServers *[]string
	// claudeMCPServers and claudeTools are the lists the operator kept for
	// Claude Code's own tools in the checklist, nil when a list is not
	// declared: the daemon decides it, or a fork carries the source's list.
	// Each is a list that DIFFERS from the daemon's baseline choice. Only a
	// claude spawn carries them.
	claudeMCPServers *[]string
	claudeTools      *[]string
	// workspaceTools is the workspace tools row's value, sent VERBATIM for a
	// claude child ("native" and "rafiki" as well as the empty default) and
	// empty for every other kind. The row is a declaration like the kind row:
	// it outranks a preset's workspace_tools, so the empty value it sends has
	// to mean what the daemon means by empty — "the default for this daemon" —
	// rather than being folded into a native pin the form never showed.
	workspaceTools string
	// forkFrom, when set, starts the new child from a point in another child's
	// history (borrowed conversation, immutable fork edge). switchSource names
	// the child a model SWITCH replaces: spawn this fork, then close that one
	// and take its name. Empty on an ordinary spawn.
	forkFrom     *protocol.ForkFrom
	switchSource string
	// keepSource turns a switch into a CLONE: the same fork, carrying the
	// source's cwd, parent, labels and cap, but under the name the form holds
	// and with the source left running. Set when a switch form's name row no
	// longer holds the source's name.
	keepSource bool
	// home is the executor this spawn names as its home (where cwd applies and
	// CLAUDE.md is read from), "" leaving it to the daemon. It is resolved in
	// Update by Cockpit.sealHome, from the cached executor rows: those rows are
	// written by Update too, so resolving it inside a tea.Cmd closure (where
	// buildSpawnRequest runs) would be a concurrent map read and write.
	home string
}

// tailSource is the child the spawn's follow-up closes and renames over, or ""
// when there is no follow-up: a plain fork, or a clone that keeps its source.
func (p spawnParams) tailSource() string {
	if p.keepSource {
		return ""
	}
	return p.switchSource
}

// spawnForm is the modal shown by `n` on the agents pane.
//
// It is deliberately seven rows, one of which (workspace tools) exists only for
// a claude child. The Connect SpawnRequest carries labels, and
// two other budgets (depth, children) as well, and its own comment says not to
// grow it without a consumer for each field -- those stay `rafiki create`
// flags, set once in a script. Executor is the one addition: it decides where
// a child runs, which is a per-spawn choice exactly like kind. Cost is the
// other budget field common enough that a person sets it per-spawn rather
// than once in a preset, so it earns the keystroke the others don't.
// Workspace tools earns its row because it decides WHICH tools a claude child
// has, and the row is where a declared choice overrides the daemon's default:
// the row opens on that default, and moving it is how a spawn pins either mode.
type spawnForm struct {
	inputs [spawnFieldCount]textinput.Model
	kindIx int
	// workspaceIx is the workspace tools row's position in workspaceModes. It
	// is kept when the row is hidden (a non-claude kind), so switching back to
	// claude restores the choice instead of resetting it to the daemon default.
	workspaceIx int
	// claudeTools holds the Claude's-own-tools row's state: the choice the
	// checklist kept and the daemon's choice_only answer for the current
	// values. It is kept while the kind is not claude, so leaving claude and
	// coming back keeps the choice.
	claudeTools spawnClaudeTools
	focus       spawnField

	// kindPinned records that the KIND was DECLARED (a --kind flag, a preset's
	// kind, or a profile's `kind` field reaching the form as SpawnDefaults.Kind)
	// rather than defaulted. A declared kind must outrank the remembered one, and
	// it also decides which kind's remembered model/executor/budget is read.
	kindPinned bool
	// forkFrom, when set, is what this form spawns: a conversation fork of
	// that child. It locks the kind row (only fundi can be forked to), titles
	// the form, and rides params() onto the wire.
	forkFrom *protocol.ForkFrom
	// switchSource, when set alongside forkFrom, makes the submit a model
	// SWITCH: after the spawn lands, the source closes and the new child
	// takes its name. Reported in the title so the heavier operation is named
	// before it runs.
	switchSource string
	// sourceName is the name the switch form was opened with (the source's own).
	// The name row decides the operation: left as is, the fork REPLACES the
	// source; changed or cleared, it BRANCHES from it. See branches.
	sourceName string
	// sourceModel is the model the switch form was opened on. A switch that
	// keeps both the name and this model changes nothing and is refused.
	sourceModel string
	// sourceKind is the kind of the child a switch form was opened on. A
	// claude source keeps its kind row: claude restarts it in place on another
	// Anthropic model, fundi forks it onto anything.
	sourceKind string

	// submitted is the last request this form sent, kept so a SUCCESSFUL spawn
	// can record exactly what went on the wire (the resolved kind and budget)
	// rather than re-deriving it from fields the user may have since edited.
	submitted    spawnParams
	hasSubmitted bool

	// preset is the caller's SpawnDefaults.Preset, echoed into every spawn —
	// not an editable field.
	preset string
	// mcpServers is the caller's SpawnDefaults.MCPServers, echoed into every
	// spawn but a fundi fork and not an editable field.
	mcpServers *[]string
	// err is the daemon's refusal, kept so the form can stay open with the
	// values still in it. Dismissing a form on failure throws away exactly the
	// input the user needs to correct.
	err string
	// busy is set while a spawn is in flight, so a second Enter cannot submit
	// the same form twice.
	busy bool

	// suggest is the live typeahead under the model row, recomputed on every
	// keystroke from the cockpit's cached catalog. Filtering locally is what
	// makes it live: asking the daemon per character would put a round trip
	// between the key and the list.
	suggest []*rafikiv1.ModelRow
	// suggestCur is the highlighted suggestion, or -1 for none. The distinction
	// is load-bearing: with nothing highlighted ⏎ SUBMITS, exactly as it does
	// on every other row, so the key never means two things at once.
	suggestCur int
	// viewSummary names the active sort and vision filter, set by view from the
	// cockpit's shared modelView so the hint line and the list cannot disagree.
	viewSummary string
	// hidden is how many models matching the typed query the cockpit's view is
	// filtering out of suggest. A filtered-out model reads the same as a
	// missing one, so the hint line carries the count.
	hidden int
	// suggestOff is the first row drawn. The list holds every match and the
	// panel shows a window onto it, so a filter matching 200 models is
	// navigable rather than truncated at whatever happened to fit.
	suggestOff int
	// keyProvider is the model's provider, empty when the model names none or
	// the provider takes no key. It decides whether the key row is shown and
	// which provider the row's selection applies to. keyProviderResolved is set
	// once the model catalog answered, so a hidden row is not reopened by the
	// slash-prefix fallback.
	keyProvider         string
	keyProviderResolved bool
	// providerKeyBase is the resolved provider key selection the form opened
	// with: a declared --key, or the profile/preset-merged map. The key row
	// edits the entry for the model's current provider; the other entries ride
	// the spawn unchanged.
	providerKeyBase map[string]string
	// keyRowProvider names the provider the key row's text currently belongs
	// to, so changing the model to another provider moves the row's value with
	// it.
	keyRowProvider string
}

// fieldLabelWidth is the column the row labels occupy. Wide enough for
// "claude's own tools" (17 chars) plus three trailing spaces of headroom.
const fieldLabelWidth = 20

// formChrome is the rows the form spends on things that are not suggestions:
// title, blank, one row per VISIBLE field, blank, hints, and the detail block.
// The workspace tools row exists only for a claude child, so the count follows
// the row's visibility: a fixed count would shrink the fundi form's list by a
// row belonging to a field that is not on screen.
func (f *spawnForm) formChrome() int {
	fields := int(spawnFieldCount)
	if !f.showsWorkspaceTools() {
		fields--
	}
	if !f.showsClaudeTools() {
		fields--
	}
	if !f.showsKeyRow() {
		fields--
	}
	chrome := 4 + fields + detailHeight
	// The secrets and key rows name what they will send on a line of their own,
	// and a list window that ignored them would overflow by exactly those rows.
	if f.secretsWireNote() != "" {
		chrome++
	}
	if f.keyWireNote() != "" {
		chrome++
	}
	return chrome
}

// suggestWindow is how many suggestion rows fit in a body pane of this height.
//
// It accounts for the optional error and busy lines because they push the list
// down: a window computed as if they were absent scrolls one screenful past
// where the panel actually ends.
func (f *spawnForm) suggestWindow(height int, q *queryDialog) int {
	chrome := f.formChrome()
	if f.err != "" {
		chrome += 2
	}
	if f.busy {
		chrome += 2
	}
	return max(1, height-chrome-queryHeight(q, height))
}

// moveSuggest walks the highlight and drags the window with it.
func (f *spawnForm) moveSuggest(delta, window int) {
	if len(f.suggest) == 0 {
		return
	}
	f.suggestCur = min(max(f.suggestCur+delta, 0), len(f.suggest)-1)
	if f.suggestCur < f.suggestOff {
		f.suggestOff = f.suggestCur
	}
	if window > 0 && f.suggestCur >= f.suggestOff+window {
		f.suggestOff = f.suggestCur - window + 1
	}
}

// newSpawnForm builds the modal with sensible prefills.
//
// The cwd prefill is the CLIENT's working directory, which is right for a local
// daemon and a guess for a remote one -- the path may not exist on the daemon's
// machine at all. It is still the best default (the common case is local), and
// a wrong one surfaces as the daemon's own error in the form rather than as a
// silent misplacement, because Spawn refuses a cwd it cannot use.
func newSpawnForm() *spawnForm {
	f := &spawnForm{}
	for i := range f.inputs {
		in := textinput.New()
		in.Prompt = ""
		in.CharLimit = 0
		f.inputs[i] = in
	}
	f.inputs[fieldName].Placeholder = "(auto)"
	// Blank executor means the kind-aware auto-resolve: fundi gets the session
	// executor, a launch-required kind lets the daemon pick across its pool.
	f.inputs[fieldExecutor].Placeholder = "(auto)"
	f.inputs[fieldModel].Placeholder = "(daemon default)"
	f.inputs[fieldMaxCost].Placeholder = "(unlimited)"
	// A blank secrets row is ABSENT, which leaves the daemon's own default in
	// force: a top-level spawn gets no secrets and a child's spawn inherits its
	// spawner's set.
	f.inputs[fieldSecrets].Placeholder = "(daemon default)"
	// A blank key row sends no selection, so the daemon's parent, source,
	// preset, default and central rules stand: (your default).
	f.inputs[fieldKey].Placeholder = "(your default)"
	if wd, err := os.Getwd(); err == nil {
		f.inputs[fieldCwd].SetValue(wd)
	}
	f.inputs[fieldName].Focus()
	f.suggestCur = -1
	return f
}

// setForkFrom points the form at another child's history: kind locks to fundi
// (only fundi can be forked to; the daemon refuses the rest), the name field
// clears (the source's name is taken until a SWITCH closes it), and the title
// names the operation. Model seeding is the caller's job — a fork usually
// wants the source's model, a switch a different one.
func (f *spawnForm) setForkFrom(childID string) {
	for i, k := range spawnKinds {
		if k == protocol.KindFundi {
			f.kindIx = i
			f.kindPinned = true
		}
	}
	f.forkFrom = &protocol.ForkFrom{ChildID: childID}
	f.inputs[fieldName].SetValue("")
}

// kindLocked reports whether the kind row is a fixed fact rather than a
// choice: a fork can only be fundi, except a claude source's switch, where
// claude (restart in place) and fundi (fork) are both real answers.
func (f *spawnForm) kindLocked() bool {
	return f.forkFrom != nil && f.sourceKind != protocol.KindClaude
}

// branches reports whether a switch form has become a clone: the name row no
// longer holds the source's name. A live sibling's name is unique, so keeping
// the name is only possible by replacing the source, and any other name leaves
// the source running beside the new child.
func (f *spawnForm) branches() bool {
	return f.switchSource != "" && strings.TrimSpace(f.inputs[fieldName].Value()) != f.sourceName
}

// refreshSuggestions recomputes the typeahead from the catalog and whatever is
// typed in the model row.
//
// An empty query still lists: ↓ into an untouched field is a legitimate way to
// browse, and an empty box that answers nothing looks broken.
func (f *spawnForm) refreshSuggestions(all []*rafikiv1.ModelRow, v modelView) {
	f.suggest = selectModels(all, f.inputs[fieldModel].Value(), v)
	f.hidden = len(selectModels(all, f.inputs[fieldModel].Value(), modelView{})) - len(f.suggest)
	f.keyProvider = keyProviderForModel(all, strings.TrimSpace(f.inputs[fieldModel].Value()))
	f.keyProviderResolved = true
	f.syncKeyRow()
	if f.suggestCur >= len(f.suggest) {
		f.suggestCur = len(f.suggest) - 1
	}
	// A new filter restarts the window as well as the highlight: scrolled 40
	// rows into the OLD list, the new one would open somewhere arbitrary.
	f.suggestOff = 0
}

// showSuggestions reports whether the typeahead is on screen. It follows FOCUS,
// so moving off the model row hides the list rather than leaving it floating
// under a field nobody is editing.
func (f *spawnForm) showSuggestions() bool {
	return f.focus == fieldModel && len(f.suggest) > 0
}

// acceptSuggestion fills the field from the highlighted row. false means
// nothing was highlighted, which is the caller's cue that ⏎ meant submit.
func (f *spawnForm) acceptSuggestion() bool {
	if f.suggestCur < 0 || f.suggestCur >= len(f.suggest) {
		return false
	}
	f.inputs[fieldModel].SetValue(f.suggest[f.suggestCur].GetId())
	f.suggestCur = -1
	return true
}

func (f *spawnForm) kind() string { return spawnKinds[f.kindIx] }

// showsWorkspaceTools reports whether the workspace tools row is on screen:
// only a claude child has built-in file and shell tools for rafiki to replace.
func (f *spawnForm) showsWorkspaceTools() bool { return f.kind() == protocol.KindClaude }

// showsClaudeTools reports whether the Claude's-own-tools row is on screen:
// only a claude child loads Claude Code's own MCP servers and built-in tools.
func (f *spawnForm) showsClaudeTools() bool { return f.kind() == protocol.KindClaude }

// showsKeyRow reports whether the key row is on screen. A provider that takes
// no key has nothing to select, so the row is hidden for it, like the
// workspace-tools row is hidden for a kind that has no built-in tools.
func (f *spawnForm) showsKeyRow() bool { return f.currentKeyProvider() != "" }

// currentKeyProvider is the key row's provider: the catalog-resolved answer
// once one arrived, else the prefix before the first slash of the typed model.
func (f *spawnForm) currentKeyProvider() string {
	if f.keyProviderResolved {
		return f.keyProvider
	}
	return keyProviderForModel(nil, strings.TrimSpace(f.inputs[fieldModel].Value()))
}

// keyProviderForModel finds the provider a model row belongs to and the row's
// source. A ChatGPT-login provider takes no key, so its rows hide the key row. A typed model with no row still yields the
// provider prefix before the first slash.
func keyProviderForModel(rows []*rafikiv1.ModelRow, model string) string {
	if model == "" {
		return ""
	}
	for _, row := range rows {
		if row.GetId() != model {
			continue
		}
		if row.GetSource() == "login" {
			return ""
		}
		return row.GetProvider()
	}
	if i := strings.IndexByte(model, '/'); i > 0 {
		return model[:i]
	}
	return ""
}

// keyWireNote names the selection the row sends, or "" when the row is blank.
func (f *spawnForm) keyWireNote() string {
	if !f.showsKeyRow() {
		return ""
	}
	raw := strings.TrimSpace(f.inputs[fieldKey].Value())
	if raw == "" {
		return ""
	}
	name := raw
	if i := strings.IndexByte(raw, '/'); i >= 0 {
		name = raw[i+1:]
	}
	return "sends: " + f.currentKeyProvider() + "/" + name
}

// SeedCreateProviderKeys hands the open create form the provider key selection
// the caller's spawn request already resolved (--key, profile keys and the
// preset's exclusions). The key row shows the current model provider's entry
// and the rest of the selection rides the spawn unchanged. It does nothing
// when no create form is open.
func (c *Cockpit) SeedCreateProviderKeys(keys map[string]string) {
	if c == nil || c.form == nil || len(keys) == 0 {
		return
	}
	base := make(map[string]string, len(keys))
	for provider, name := range keys {
		base[provider] = name
	}
	c.form.providerKeyBase = base
	c.form.keyRowProvider = ""
	c.form.syncKeyRow()
}

// syncKeyRow moves the key row's text to the entry for the model's current
// provider, committing the previous provider's row first.
func (f *spawnForm) syncKeyRow() {
	provider := f.currentKeyProvider()
	if provider == f.keyRowProvider {
		return
	}
	f.commitKeyRow()
	f.keyRowProvider = provider
	if provider == "" {
		f.inputs[fieldKey].SetValue("")
		return
	}
	f.inputs[fieldKey].SetValue(f.providerKeyBase[provider])
}

// commitKeyRow writes the row's text back to the entry for the provider it
// belongs to. A blank row removes that provider's entry; a malformed ref is
// left to params, which reports it.
func (f *spawnForm) commitKeyRow() {
	if f.keyRowProvider == "" {
		return
	}
	raw := strings.TrimSpace(f.inputs[fieldKey].Value())
	if raw == "" {
		delete(f.providerKeyBase, f.keyRowProvider)
		return
	}
	_, name, err := parseKeyRowForProvider(f.keyRowProvider, raw)
	if err != nil {
		return
	}
	if f.providerKeyBase == nil {
		f.providerKeyBase = map[string]string{}
	}
	f.providerKeyBase[f.keyRowProvider] = name
}

// parseKeyRowForProvider reads a key row value as either a bare key name or a
// <provider>/<name> ref naming that provider.
func parseKeyRowForProvider(provider, raw string) (string, string, error) {
	if strings.Contains(raw, "/") {
		got, name, err := providerkeys.ParseRef(raw)
		if err != nil {
			return "", "", fmt.Errorf("key: %w", err)
		}
		if got != provider {
			return "", "", fmt.Errorf("key %q is for provider %q; this model uses %q", raw, got, provider)
		}
		return got, name, nil
	}
	if raw != providerkeys.Central {
		if err := providerkeys.ValidName(raw); err != nil {
			return "", "", fmt.Errorf("key: %w", err)
		}
	}
	return provider, raw, nil
}

// workspaceTools is the row's current value.
func (f *spawnForm) workspaceTools() string { return workspaceModes[f.workspaceIx].value }

func (f *spawnForm) cycleWorkspaceTools(delta int) {
	f.workspaceIx = (f.workspaceIx + delta + len(workspaceModes)) % len(workspaceModes)
}

// spawnClaudeTools is the create form's state for the Claude's-own-tools row:
// the lists the operator kept and the daemon's choice_only answer for the
// form's values WITHOUT them, which is the baseline a kept list is compared
// against.
type spawnClaudeTools struct {
	// servers and tools are the lists the operator kept in the checklist, nil
	// when the daemon decides that list (or a fork carries the source's). A
	// kept list equal to the daemon's baseline choice is dropped, so a kept
	// list is always one that differs and rides the spawn.
	servers *[]string
	tools   *[]string

	// seq fences answers: every re-ask bumps it and an answer for an older seq
	// is dropped.
	seq int
	// asked is the baseline key of the latest ask and answered the key of the
	// answer in resp. They differ while a re-ask is outstanding, which is why
	// the row reads "default" until the answer lands.
	asked    string
	answered string
	// hasAsked records that an ask went out: only the first one skips the
	// debounce.
	hasAsked bool
	// resp is the last choice_only answer, errText the daemon's refusal.
	resp    *rafikiv1.ListClaudeToolsResponse
	errText string
	// unimplemented is set when the daemon has no ListClaudeTools at all: the
	// row says so and stays shut, and nothing asks again.
	unimplemented bool
}

// answer is the daemon's baseline choice for the form's current values, nil
// before one arrives or while the one in hand is for older values.
func (c *spawnClaudeTools) answer() *rafikiv1.ListClaudeToolsResponse {
	if c.answered == "" || c.answered != c.asked {
		return nil
	}
	return c.resp
}

// hasKept reports whether the operator kept a list that differs from the
// daemon's baseline choice.
func (c *spawnClaudeTools) hasKept() bool {
	return c.servers != nil || c.tools != nil
}

// normalize drops a kept list that equals the daemon's baseline choice: the
// spawn then sends nothing for it, so the preset or the default decides, and
// the row reads Default: or Preset: again.
func (c *spawnClaudeTools) normalize(base *rafikiv1.ListClaudeToolsResponse) {
	if base == nil {
		return
	}
	if c.servers != nil && claudeEntriesSame(*c.servers, base.GetChosenMcpServers().GetItems(), base.GetChosenMcpServers() != nil) {
		c.servers = nil
	}
	if c.tools != nil && claudeEntriesSame(*c.tools, base.GetChosenTools().GetItems(), base.GetChosenTools() != nil) {
		c.tools = nil
	}
}

// keepClaudeTools stores the lists ctrl+s kept from the checklist and returns
// to the form. The kept lists ride the spawn; nothing is saved because no
// agent exists yet.
func (f *spawnForm) keepClaudeTools(c *Cockpit, servers, tools *[]string) tea.Cmd {
	c.claudeTools = nil
	if c.form != f {
		return nil
	}
	f.claudeTools.servers = servers
	f.claudeTools.tools = tools
	// A baseline that failed before is retried now.
	return c.claudeToolsPlanAsk(true)
}

// resetClaudeTools sends a planned-spawn checklist back to the daemon's
// choice (d): the form keeps neither list, so the spawn sends nothing and the
// row shows the baseline again (Default or Preset, or a fork's source lists).
func (f *spawnForm) resetClaudeTools(c *Cockpit) tea.Cmd {
	c.claudeTools = nil
	if c.form != f {
		return nil
	}
	f.claudeTools.servers = nil
	f.claudeTools.tools = nil
	return c.claudeToolsPlanAsk(true)
}

func (f *spawnForm) claudeToolsClosed(c *Cockpit) { c.claudeTools = nil }

// claudeEntriesSame reports whether two selection lists mean the same choice:
// an absent or ["all"] list is the everything sentinel, and otherwise the
// entries are compared as multisets of canonical entries, so a server named by
// its short name matches the daemon's spelling of it.
func claudeEntriesSame(a, b []string, bKnown bool) bool {
	have := claudeEntryKeys(a, true)
	want := claudeEntryKeys(b, bKnown)
	slices.Sort(have)
	slices.Sort(want)
	return slices.Equal(have, want)
}

// claudeEntryKeys canonicalizes selection entries for comparison: a whole
// server is its short name and a server/tool entry keeps its tool.
func claudeEntryKeys(entries []string, known bool) []string {
	if !known || claudeEntriesAll(entries) {
		return []string{claudetools.All}
	}
	keys := make([]string, 0, len(entries))
	for _, entry := range entries {
		server, tool, hasTool := strings.Cut(entry, "/")
		short := claudetools.ShortName(server)
		if hasTool {
			keys = append(keys, short+"/"+tool)
			continue
		}
		keys = append(keys, short)
	}
	return keys
}

// summary is the row's one line: "needs a newer daemon", the daemon's refusal,
// the operator's kept choice with no prefix when it differs from the baseline,
// the baseline's own answer with its Default or Preset prefix, or "default"
// before one arrives.
func (c *spawnClaudeTools) summary() string {
	if c.unimplemented {
		return "needs a newer daemon"
	}
	if c.errText != "" {
		return c.errText
	}
	base := c.answer()
	if base == nil {
		return "default"
	}
	if c.hasKept() {
		// The kept choice is the operator's own, so it carries no prefix; the
		// lists not kept are the daemon's baseline ones.
		servers := base.GetChosenMcpServers().GetItems()
		serversKnown := base.GetChosenMcpServers() != nil
		if c.servers != nil {
			servers, serversKnown = *c.servers, true
		}
		tools := base.GetChosenTools().GetItems()
		toolsKnown := base.GetChosenTools() != nil
		if c.tools != nil {
			tools, toolsKnown = *c.tools, true
		}
		return claudeToolsChoiceText(servers, serversKnown, tools, toolsKnown)
	}
	return claudeToolsRowSummary(base)
}

// claudeToolsPlanDebounce is how long the form's values rest before the
// choice_only ask runs again: the executor and cwd rows are typed into, so one
// answer per pause beats one per keystroke.
const claudeToolsPlanDebounce = 250 * time.Millisecond

// claudeToolsPlanTickMsg fires claudeToolsPlanDebounce after a value the
// choice_only answer depends on changed. A seq that no longer matches the
// form's means a newer change owns the ask.
type claudeToolsPlanTickMsg struct {
	origin *spawnForm
	seq    int
}

// claudeToolsPlanMsg is one choice_only answer for the form's planned spawn.
// origin and seq fence it: an answer for a closed form, another form or values
// the form has since changed is dropped.
type claudeToolsPlanMsg struct {
	origin *spawnForm
	seq    int
	resp   *rafikiv1.ListClaudeToolsResponse
	err    error
}

// plannedSpawnRequest is the SpawnRequest the create form would send right
// now, built by the function a submit builds, so a listing is always about
// the request a real spawn would send.
func (c *Cockpit) plannedSpawnRequest() *rafikiv1.SpawnRequest {
	return c.buildSpawnRequest(c.form.plannedParams())
}

// claudeToolsBaselineRequest is the planned spawn with the operator's kept
// lists left off: the daemon answers what its preset or defaults give for the
// form's values, which is the choice a kept list is compared against. A fork
// or switch keeps its source's lists in the request, because those are what
// the form sends when the operator chooses nothing.
func (c *Cockpit) claudeToolsBaselineRequest() *rafikiv1.SpawnRequest {
	p := c.form.plannedParams()
	p.claudeMCPServers, p.claudeTools = nil, nil
	return c.buildSpawnRequest(p)
}

// claudeToolsPlanKey names the form values a baseline answer depends on: the
// kind, preset, workspace tools, executor, cwd and the fork source. The
// operator's kept lists are not among them: the baseline answer is asked
// without them, and a model or name typed into the form changes none of these,
// so neither re-asks nor drops an answer.
func claudeToolsPlanKey(req *rafikiv1.SpawnRequest) string {
	var b strings.Builder
	add := func(tag, value string) {
		b.WriteString(tag)
		b.WriteByte('=')
		b.WriteString(value)
		b.WriteByte(0)
	}
	add("kind", req.GetKind())
	add("preset", req.GetPreset())
	add("ws", req.GetWorkspaceTools())
	add("exec", req.GetExecutorRef())
	add("sel", req.GetExecutorSelector())
	add("home", req.GetHomeExecutor())
	add("cwd", req.GetCwd())
	add("fork", req.GetForkFrom().GetChildId())
	return b.String()
}

// claudeToolsPlanAsk asks the daemon what a claude agent with the form's
// values would get, when those values changed since the last ask. Nothing is
// asked while the row is hidden or the daemon cannot answer.
func (c *Cockpit) claudeToolsPlanAsk(immediate bool) tea.Cmd {
	f := c.form
	if f == nil || !f.showsClaudeTools() || f.claudeTools.unimplemented {
		return nil
	}
	req := c.claudeToolsBaselineRequest()
	key := claudeToolsPlanKey(req)
	if key == f.claudeTools.asked {
		return nil
	}
	f.claudeTools.asked = key
	f.claudeTools.errText = ""
	f.claudeTools.seq++
	seq := f.claudeTools.seq
	first := !f.claudeTools.hasAsked
	f.claudeTools.hasAsked = true
	if immediate || first {
		return c.fetchClaudeToolsPlanCmd(f, seq, req)
	}
	return tea.Tick(claudeToolsPlanDebounce, func(time.Time) tea.Msg {
		return claudeToolsPlanTickMsg{origin: f, seq: seq}
	})
}

// claudeToolsPlanSettle is the debounce firing: the form still holds the values
// the tick was armed under, so the ask goes out now.
func (c *Cockpit) claudeToolsPlanSettle(m claudeToolsPlanTickMsg) tea.Cmd {
	f := c.form
	if f == nil || f != m.origin || f.claudeTools.seq != m.seq || !f.showsClaudeTools() {
		return nil
	}
	return c.fetchClaudeToolsPlanCmd(f, m.seq, c.claudeToolsBaselineRequest())
}

// fetchClaudeToolsPlanCmd asks the daemon what the planned spawn would get,
// without asking any machine: choice_only answers the chosen lists and where
// they came from.
func (c *Cockpit) fetchClaudeToolsPlanCmd(origin *spawnForm, seq int, req *rafikiv1.SpawnRequest) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), claudeToolsListTimeout)
		defer cancel()
		resp, err := c.client.ListClaudeTools(ctx, connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{
			Spawn:      req,
			ChoiceOnly: true,
		}))
		if err != nil {
			return claudeToolsPlanMsg{origin: origin, seq: seq, err: err}
		}
		return claudeToolsPlanMsg{origin: origin, seq: seq, resp: resp.Msg}
	}
}

// cannotPlanClaudeTools reports whether err is the answer of a daemon that does
// not list Claude's tools for a planned spawn. One without the verb answers
// Unimplemented; one that lists them for an existing agent only (v0.9.27)
// ignores the spawn field and asks for a child id.
func cannotPlanClaudeTools(err error) bool {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return false
	}
	return ce.Code() == connect.CodeUnimplemented ||
		ce.Code() == connect.CodeInvalidArgument && ce.Message() == "child_id is required"
}

// applyClaudeToolsPlan installs a choice_only answer for the form's planned
// spawn, dropping one for a closed form or for values the form has changed. A
// refusal other than cannotPlanClaudeTools clears the ask key, so the next trigger
// (a value change, ctrl+s or opening the checklist) asks again rather than
// leaving the row stuck on its error.
func (c *Cockpit) applyClaudeToolsPlan(m claudeToolsPlanMsg) {
	f := c.form
	if f == nil || f != m.origin || f.claudeTools.seq != m.seq {
		return
	}
	if m.err != nil {
		if cannotPlanClaudeTools(m.err) {
			f.claudeTools.unimplemented = true
			return
		}
		f.claudeTools.asked = ""
		f.claudeTools.answered = ""
		f.claudeTools.errText = claudeToolsListErrorText(m.err)
		return
	}
	f.claudeTools.resp = m.resp
	f.claudeTools.errText = ""
	f.claudeTools.answered = f.claudeTools.asked
	f.claudeTools.normalize(m.resp)
}

// newSpawnForm builds a fresh spawn form carrying the profile's declared MCP
// server set. The form has no row for that set, so every spawn form the
// cockpit opens (fork, switch, search fork and the create form the constructor
// then prefills) must carry it or the daemon applies its own default (all
// servers) instead of the declared "none". The initial create form's
// createFormDefaults value replaces it in prefill when the caller resolved one.
func (c *Cockpit) newSpawnForm() *spawnForm {
	f := newSpawnForm()
	if c.profileMCPServers != nil {
		set := append([]string{}, (*c.profileMCPServers)...)
		f.mcpServers = &set
	}
	return f
}

// prefill seeds the form from the caller's defaults, leaving anything empty at
// the form's own default. cur is the profile's display currency: a declared
// budget arrives in USD and the field shows what a person would type back in.
func (f *spawnForm) prefill(d SpawnDefaults, cur *clientstate.Currency) {
	f.preset = d.Preset
	// The create form takes the request's own resolved set, replacing the
	// profile default newSpawnForm seeded: under a preset that states a server
	// set the request is ABSENT (nil here) so the daemon applies the preset,
	// and sending the profile's set alongside would intersect the two.
	if d.MCPServers != nil {
		set := append([]string{}, (*d.MCPServers)...)
		f.mcpServers = &set
	} else {
		f.mcpServers = nil
	}
	if d.Name != "" {
		f.inputs[fieldName].SetValue(d.Name)
	}
	if d.Model != "" {
		f.inputs[fieldModel].SetValue(d.Model)
	}
	if d.Executor != "" {
		f.inputs[fieldExecutor].SetValue(d.Executor)
	}
	if d.Cwd != "" {
		f.inputs[fieldCwd].SetValue(d.Cwd)
	}
	if d.MaxCost != nil {
		f.inputs[fieldMaxCost].SetValue(costField(*d.MaxCost, cur))
	}
	if d.Secrets != nil {
		f.inputs[fieldSecrets].SetValue(secretFieldValue(*d.Secrets))
	} else if d.Preset != "" {
		f.inputs[fieldSecrets].Placeholder = "(preset decides)"
	}
	// A declared Claude's-own-tools list (`-i --claude-mcp-servers` or
	// `-i --claude-tools`) prefills the row's choice, so the spawn carries
	// what the caller declared rather than the daemon's default.
	if d.ClaudeMCPServers != nil {
		set := append([]string{}, (*d.ClaudeMCPServers)...)
		f.claudeTools.servers = &set
	}
	if d.ClaudeTools != nil {
		set := append([]string{}, (*d.ClaudeTools)...)
		f.claudeTools.tools = &set
	}
	// A declared workspace-tools mode (rafiki create -i --workspace-tools …)
	// prefills the row it now has. An absent value matches the DEFAULT option
	// (index 0), which is what an absent flag means: the daemon decides. An
	// unknown value matches nothing and leaves the row where it was.
	for i, m := range workspaceModes {
		if m.value == d.WorkspaceTools {
			f.workspaceIx = i
		}
	}
	for i, k := range spawnKinds {
		if k == d.Kind {
			f.kindIx = i
			f.kindPinned = true
		}
	}
}

// costField renders a USD amount as the number to show in the max-cost row:
// converted into the profile's display currency, and formatted so it parses
// back through strconv.ParseFloat unchanged ('f', -1 is the shortest exact
// spelling; %v would give scientific notation for small amounts).
func costField(usd float64, cur *clientstate.Currency) string {
	return strconv.FormatFloat(costfmt.ToDisplay(usd, cur), 'f', -1, 64)
}

// secretNone is the list-level word for the empty set. It is recognised only
// when it is the WHOLE list, and pkg/secrets reserves it (and "all") as a
// definition name, so no definition can ever be selected by this word.
const secretNone = "none"

// secretFieldValue renders a set as the text the row holds. An empty set is
// "none" rather than a blank row, because the row's blank state is a DIFFERENT
// wire value: absent means inherit (or, on a top-level spawn, the daemon's
// default) and an explicit none has to be sayable.
func secretFieldValue(set []string) string {
	if len(set) == 0 {
		return secretNone
	}
	return strings.Join(set, ", ")
}

// secretSet parses the row's comma-separated text into the wire set. ok is
// false for a blank row, which is the ABSENT state: no StringList is sent at
// all, because "inherit" and "none" are different answers.
func secretSet(raw string) (set []string, ok bool) {
	if strings.TrimSpace(raw) == "" {
		return nil, false
	}
	set = []string{}
	for _, part := range strings.Split(raw, ",") {
		if p := strings.TrimSpace(part); p != "" {
			set = append(set, p)
		}
	}
	if len(set) == 1 && set[0] == secretNone {
		return []string{}, true
	}
	return set, true
}

// secretList wraps a set for SpawnRequest.Secrets. nil stays ABSENT; a non-nil
// set rides as a present StringList including an empty one, which is the whole
// reason the request uses a wrapper: a bare repeated string has no presence.
func secretList(set *[]string) *rafikiv1.StringList {
	return stringList(set)
}

// stringList wraps a tri-state set for a SpawnRequest list field: nil stays
// ABSENT, and a non-nil set rides as a present StringList including an empty
// one.
func stringList(set *[]string) *rafikiv1.StringList {
	if set == nil {
		return nil
	}
	return &rafikiv1.StringList{Items: append([]string{}, (*set)...)}
}

// secretsWireNote names what the row will send, for the two non-blank states.
// The row's text is a comma list but "none" becomes an EMPTY set on the wire,
// and the form saying so is what keeps a typed word from hiding a translation.
func (f *spawnForm) secretsWireNote() string {
	set, ok := secretSet(f.inputs[fieldSecrets].Value())
	if !ok {
		return ""
	}
	if len(set) == 0 {
		return "sends: none"
	}
	return "sends: " + strings.Join(set, ", ")
}

// completeSecretList completes the LAST comma-separated segment against
// candidates, leaving every earlier segment alone: the row is a list, so
// completing the whole string would throw away names already typed. The first
// match wins; an ambiguous prefix is disambiguated by typing, because a
// completed name is a different prefix and a "cycle" that recomputed matches
// from it could only ever return itself.
func completeSecretList(current string, candidates []string) string {
	head, last := "", current
	if i := strings.LastIndex(current, ","); i >= 0 {
		head, last = current[:i+1], current[i+1:]
	}
	want := strings.ToLower(strings.TrimSpace(last))
	for _, c := range candidates {
		if !strings.HasPrefix(strings.ToLower(c), want) {
			continue
		}
		sep := ""
		if head != "" {
			sep = " "
		}
		return head + sep + c
	}
	return current
}

// baseParams reads the form's rows into spawnParams without validating them.
// The spawn itself and the planned-spawn answer both start here.
func (f *spawnForm) baseParams() spawnParams {
	return spawnParams{
		name:         strings.TrimSpace(f.inputs[fieldName].Value()),
		kind:         f.kind(),
		model:        strings.TrimSpace(f.inputs[fieldModel].Value()),
		executor:     strings.TrimSpace(f.inputs[fieldExecutor].Value()),
		cwd:          strings.TrimSpace(f.inputs[fieldCwd].Value()),
		preset:       f.preset,
		mcpServers:   f.mcpServers,
		forkFrom:     f.forkFrom,
		switchSource: f.switchSource,
		keepSource:   f.branches(),
	}
}

// plannedParams is the form's values without the checks a submit needs: what
// a listing asks the daemon about for an agent that does not exist yet. A cwd
// not typed yet, a budget mid-edit or a key row with a typo must not stop the
// row from showing what an agent would get.
func (f *spawnForm) plannedParams() spawnParams {
	p := f.baseParams()
	f.applyRows(&p)
	return p
}

// applyRows copies the claude-only rows onto p. The workspace tools value
// rides the wire even when it is the empty default (see
// spawnParams.workspaceTools), and the Claude's-own-tools choice rides only
// when the operator kept one.
func (f *spawnForm) applyRows(p *spawnParams) {
	if f.showsWorkspaceTools() {
		p.workspaceTools = f.workspaceTools()
	}
	if p.kind == protocol.KindClaude {
		p.claudeMCPServers = f.claudeTools.servers
		p.claudeTools = f.claudeTools.tools
	}
}

// params returns what to spawn, or an error message if the form is
// incomplete or the max-cost field does not parse.
func (f *spawnForm) params(cur *clientstate.Currency) (spawnParams, string) {
	cwd := strings.TrimSpace(f.inputs[fieldCwd].Value())
	if cwd == "" {
		return spawnParams{}, "cwd is required"
	}
	p := f.baseParams()
	f.applyRows(&p)
	// A switch to the same model on a different kind (claude -> fundi) is a real
	// change: the kind is what differs.
	if p.switchSource != "" && !p.keepSource && p.model == f.sourceModel && (f.sourceKind == "" || p.kind == f.sourceKind) {
		return spawnParams{}, "nothing to change: pick another model or kind, or rename to clone this one"
	}
	// A switch exists to CHANGE the model: an empty row would "switch" to the
	// daemon's default, which is not a decision anyone made. The fork-only
	// form may still leave it blank.
	if p.switchSource != "" && p.model == "" {
		return spawnParams{}, "model is required for a switch or clone — pick the model it runs on"
	}
	if raw := strings.TrimSpace(f.inputs[fieldMaxCost].Value()); raw != "" {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || v < 0 {
			return spawnParams{}, fmt.Sprintf("max-cost: %q is not a non-negative number", raw)
		}
		// 0 is not "spend nothing" — grantedCost (cmd/rafikid/limits.go)
		// treats a zero MaxCost as UNLIMITED, matching SpawnRequest.MaxCost's
		// documented zero-value convention. Typing "0" into a field labeled
		// "max-cost" is the opposite of what a person typing a budget means,
		// so reject it explicitly rather than silently granting no limit.
		if v == 0 {
			return spawnParams{}, "max-cost: 0 means unlimited — leave the field blank instead"
		}
		usd := costfmt.ToUSD(v, cur)
		p.maxCost = &usd
	}
	if set, ok := secretSet(f.inputs[fieldSecrets].Value()); ok {
		p.secrets = &set
	}
	if f.showsKeyRow() {
		raw := strings.TrimSpace(f.inputs[fieldKey].Value())
		if raw != "" {
			provider, name, err := f.parseKeyRow(raw)
			if err != nil {
				return spawnParams{}, err.Error()
			}
			if f.providerKeyBase == nil {
				f.providerKeyBase = map[string]string{}
			}
			f.providerKeyBase[provider] = name
		} else if f.keyRowProvider != "" {
			delete(f.providerKeyBase, f.keyRowProvider)
		}
	}
	if len(f.providerKeyBase) > 0 {
		keys := make(map[string]string, len(f.providerKeyBase))
		for provider, name := range f.providerKeyBase {
			keys[provider] = name
		}
		p.providerKeys = keys
	}
	return p, ""
}

// parseKeyRow reads the key row for the model's current provider.
func (f *spawnForm) parseKeyRow(raw string) (provider, name string, err error) {
	return parseKeyRowForProvider(f.currentKeyProvider(), raw)
}

// compactAskFor decides whether this submit is a fork whose borrowed history
// cannot fit the model it is forking to, and builds the question if so. nil
// means "spawn as asked".
//
// Two unknowns SKIP the question rather than guess, and neither is a refusal:
//
//   - a destination window no cached row answers for. Unknown is not "cannot"
//     — the same rule modelquery.FitsWindow applies, and the same reason the
//     picker keeps a locally-served model it has never priced.
//   - a source whose model the rail has not seeded. The intermediate can only
//     run on the source's model, so there is no composition to offer; spawning
//     as asked is today's behaviour and the daemon still decides.
func (c *Cockpit) compactAskFor(p spawnParams) *compactAsk {
	if p.forkFrom == nil || p.forkFrom.ChildID == "" {
		return nil
	}
	src, ok := c.rail.Get(p.forkFrom.ChildID)
	if !ok || src.Model == "" {
		return nil
	}
	window := c.modelWindow(p.kind, p.model)
	if modelquery.FitsWindow(src.CtxTokens, window) {
		return nil
	}
	name := src.Name
	if name == "" {
		name = src.ChildID
	}
	return &compactAsk{
		sourceChildID: src.ChildID,
		sourceName:    name,
		sourceModel:   src.Model,
		destModel:     p.model,
		tokens:        src.CtxTokens,
		window:        window,
		switchMode:    p.tailSource() != "",
		params:        p,
	}
}

// restartPlan decides a claude-kind switch: the child to restart in place, or
// the reason it cannot be (and what to change instead). Only a SWITCH of a
// LIVE claude child qualifies, and only when both its current and the
// requested model are ones Claude Code accepts as a plain --model
// (proxyenv.RestartModel / AnthropicModel). The daemon re-checks all of it, so
// a stale rail can only cost a refused command, never a wrong restart.
func (c *Cockpit) restartPlan(p spawnParams) (src, why string) {
	if p.keepSource {
		return "", "a clone is a fork, and a fork runs as fundi: set kind to fundi, or keep the name to switch in place"
	}
	if p.claudeMCPServers != nil || p.claudeTools != nil {
		// A /model restart keeps the child's stored selection: no list rides
		// it, so a choice made here would be dropped silently.
		return "", "Claude's own tools change on the running agent from its settings (e), not from this form: press d in the checklist to go back to its stored choice, or set kind to fundi to fork it"
	}
	n, ok := c.rail.Get(p.tailSource())
	if !ok || n.Exited {
		return "", "this child has exited, so there is nothing to restart: set kind to fundi to fork it onto " + p.model
	}
	if _, ok := proxyenv.RestartModel(p.model); !ok {
		return "", p.model + " is not a Claude model a running claude child can restart onto: pick a claude-* model, or set kind to fundi to fork onto it"
	}
	if !proxyenv.AnthropicModel(n.Model) {
		return "", "this child was launched on " + n.Model + ", which cannot be changed in place: set kind to fundi to fork it"
	}
	return n.ChildID, ""
}

// modelWindow is the context window the cockpit's cached catalog reports for a
// model id on a kind, or 0 (unknown) when that kind's rows have not arrived or
// no row's Id matches. Matching is by Id because that is exactly what the
// form's model row holds and what SpawnRequest.model carries — the same rule
// the CLI applies when it resolves a --compact destination, so the two surfaces
// cannot disagree about whether a fork fits.
func (c *Cockpit) modelWindow(kind, model string) int32 {
	if model == "" {
		return 0
	}
	for _, r := range c.models[kind] {
		if r.GetId() == model {
			return r.GetContextWindow()
		}
	}
	return 0
}

// moveFocus cycles the focused row, wrapping in both directions. Only text
// rows take the textinput focus flag; a choice row has no cursor.
func (f *spawnForm) moveFocus(delta int) {
	if !f.focus.choiceRow() {
		f.inputs[f.focus].Blur()
	}
	next := (int(f.focus) + delta + int(spawnFieldCount)) % int(spawnFieldCount)
	// A row that cannot be acted on is stepped OVER rather than parked on: a
	// fork's kind row is locked (only fundi can be forked to), and the
	// workspace tools row does not exist for a non-claude kind. The loop, not a
	// single retry, because the two can be adjacent.
	for f.skipped(spawnField(next)) {
		next = (next + delta + int(spawnFieldCount)) % int(spawnFieldCount)
	}
	f.focus = spawnField(next)
	if !f.focus.choiceRow() {
		f.inputs[f.focus].Focus()
	}
}

// skipped reports whether the tab ring must step over this row as it stands.
func (f *spawnForm) skipped(row spawnField) bool {
	if row == fieldKind {
		return f.kindLocked()
	}
	if row == fieldWorkspaceTools {
		return !f.showsWorkspaceTools()
	}
	if row == fieldClaudeTools {
		return !f.showsClaudeTools()
	}
	return row == fieldKey && !f.showsKeyRow()
}

func (f *spawnForm) setKind(kind string) {
	for i, k := range spawnKinds {
		if k == kind {
			f.kindIx = i
		}
	}
}

func (f *spawnForm) cycleKind(delta int) {
	f.kindIx = (f.kindIx + delta + len(spawnKinds)) % len(spawnKinds)
}

// paste inserts clipboard text into the focused row.
//
// The kind row has no text field, so a paste there is dropped rather than
// vanishing into an input nobody can see; the workspace tools row is a choice
// row for the same reason. The model row re-filters its
// typeahead exactly as a typed character does — pasting a model id is a common
// way to fill that row, and a list still filtered by the PREVIOUS value would
// hide the model just pasted.
//
// textinput's own sanitizer folds newlines and tabs to spaces, so a multi-line
// paste lands as one line, which is what every field here holds.
func (f *spawnForm) paste(content string, all []*rafikiv1.ModelRow, v modelView) tea.Cmd {
	if f.focus.choiceRow() {
		return nil
	}
	before := f.inputs[fieldModel].Value()
	var cmd tea.Cmd
	f.inputs[f.focus], cmd = f.inputs[f.focus].Update(tea.PasteMsg{Content: content})
	if f.focus == fieldModel && f.inputs[fieldModel].Value() != before {
		f.suggestCur = -1
		f.refreshSuggestions(all, v)
	}
	return cmd
}

// update routes a keystroke into the focused row. Returns the command the
// textinput asked for, if any.
func (f *spawnForm) update(msg tea.KeyPressMsg) tea.Cmd {
	if f.focus.choiceRow() {
		// A choice row consumes nothing else: a stray letter here must not
		// vanish into an input with no visible cursor.
		return nil
	}
	var cmd tea.Cmd
	f.inputs[f.focus], cmd = f.inputs[f.focus].Update(msg)
	return cmd
}

// view renders the modal. width is the body pane's width.
func (f *spawnForm) view(width, height int, v modelView, q *queryDialog, cur *clientstate.Currency) string {
	f.viewSummary = v.summary()
	var b strings.Builder
	switch {
	case f.branches():
		b.WriteString(styleRailFocused.Render("clone of " + f.switchSource +
			" · it keeps running; carries its labels and parent"))
	case f.switchSource != "" && f.sourceKind == protocol.KindClaude && f.kind() == protocol.KindClaude:
		b.WriteString(styleRailFocused.Render("switch model of " + f.switchSource +
			" · restarts it in place on another Anthropic model · kind fundi forks instead"))
	case f.switchSource != "":
		b.WriteString(styleRailFocused.Render("switch model of " + f.switchSource +
			" · forks it and replaces it, keeping its name · carries its labels and parent · rename to clone instead"))
	case f.forkFrom != nil:
		b.WriteString(styleRailFocused.Render("fork of " + f.forkFrom.ChildID))
	default:
		b.WriteString(styleRailFocused.Render("new agent"))
	}
	b.WriteString("\n\n")

	// bubbles renders a placeholder of exactly ONE character when Width is
	// unset: placeholderView sizes its buffer to Width()+1, copies the
	// placeholder into it, and then early-returns having emitted only p[:1].
	// "(auto)" came out as "(". Sizing the inputs to the panel fixes the
	// placeholder and lets long model ids scroll inside their own box.
	inputW := max(20, width-fieldLabelWidth-6)
	for i := spawnField(0); i < spawnFieldCount; i++ {
		if !i.choiceRow() {
			f.inputs[i].SetWidth(inputW)
		}
	}

	for i := spawnField(0); i < spawnFieldCount; i++ {
		// A claude-only row is absent for every other kind, not rendered
		// disabled: a row nobody can use is furniture, and the kind row already
		// says which child this is.
		if i == fieldWorkspaceTools && !f.showsWorkspaceTools() {
			continue
		}
		if i == fieldClaudeTools && !f.showsClaudeTools() {
			continue
		}
		if i == fieldKey && !f.showsKeyRow() {
			continue
		}
		marker := "  "
		if i == f.focus {
			marker = styleFocusEdge.Render("▌ ")
		}
		b.WriteString(marker)
		label := i.label()
		if i == fieldKey {
			label = "key (" + f.currentKeyProvider() + ")"
		}
		if i == fieldMaxCost {
			if cur != nil && cur.Rate > 0 && cur.Code != "" {
				label = "max-cost (" + cur.Code + ")"
			}
		}
		// padTo measures with ansi.StringWidth, so the style codes cost no columns.
		b.WriteString(padTo(styleMeta.Render(label), fieldLabelWidth))

		switch i {
		case fieldKind:
			if f.kindLocked() {
				// Locked: the fork decides the kind, so the row renders state
				// rather than offering a choice it will not honour.
				b.WriteString(styleMeta.Render("(fundi — fork)"))
			} else {
				b.WriteString(f.kindView())
			}
		case fieldWorkspaceTools:
			b.WriteString(f.workspaceView())
		case fieldClaudeTools:
			b.WriteString(f.claudeToolsView())
		case fieldSecrets:
			b.WriteString(f.inputs[i].View())
		default:
			b.WriteString(f.inputs[i].View())
		}
		b.WriteString("\n")

		if i == fieldModel && f.showSuggestions() {
			b.WriteString(f.suggestView(width, f.suggestWindow(height, q), v))
		}
		// The translation the secrets row performs is named on its OWN line
		// under it: "none" is a word and what rides the wire is an empty set,
		// and appending that beside the input put it past the panel's width.
		if i == fieldSecrets {
			if note := f.secretsWireNote(); note != "" {
				b.WriteString(strings.Repeat(" ", fieldLabelWidth+2))
				b.WriteString(styleMeta.Render(note))
				b.WriteString("\n")
			}
		}
		if i == fieldKey {
			if note := f.keyWireNote(); note != "" {
				b.WriteString(strings.Repeat(" ", fieldLabelWidth+2))
				b.WriteString(styleMeta.Render(note))
				b.WriteString("\n")
			}
		}
	}

	if f.err != "" {
		b.WriteString("\n")
		b.WriteString(styleError.Render("✗ " + f.err))
		b.WriteString("\n")
	}
	if f.busy {
		b.WriteString("\n")
		b.WriteString(stylePending.Render("⏳ creating…"))
		b.WriteString("\n")
	}

	b.WriteString("\n")
	// The ⏎ hint is contextual because ⏎ genuinely does two things, and a
	// static footer would be wrong on one row out of four. ←/→ is named for the
	// row under the cursor, since two rows are cycles rather than text.
	cycle := "kind"
	if f.focus == fieldWorkspaceTools {
		cycle = "workspace tools"
	}
	hints := "↑/↓ field   ⇥ complete   ←/→ " + cycle + "   ^O executor   ⏎ create   esc cancel"
	if f.focus == fieldClaudeTools {
		// ⏎ does not create from this row: it opens the checklist.
		hints = "↑/↓ field   ⏎ or space choose Claude's own tools   ^O executor   esc cancel"
	}
	if f.focus == fieldModel {
		// The model row has its own vocabulary and it is worth the line: ↑/↓
		// mean the list here rather than the field ring, and ^F is the only
		// route to the sort and vision filters.
		//
		// The count is not decoration now that the list scrolls: without it a
		// window showing 20 of 300 matches looks exactly like all 20 matches.
		pos := ""
		if n := len(f.suggest); n > 0 {
			shown := min(n, f.suggestOff+f.suggestWindow(height, q))
			if n > shown-f.suggestOff {
				pos = fmt.Sprintf("   %d-%d of %d", f.suggestOff+1, shown, n)
			}
		}
		hidden := ""
		if f.hidden > 0 {
			hidden = fmt.Sprintf("   (%d hidden)", f.hidden)
		}
		hints = "↑/↓ pick   ⏎ take   ^S/^V/^T " + f.viewSummary + hidden + "   ^F all   ⇥ take" + pos
	}
	b.WriteString(styleMeta.Render(hints))
	if q != nil {
		b.WriteString("\n")
		b.WriteString(q.view(width, height, v))
	}
	return lipgloss.NewStyle().MaxWidth(width).Render(b.String())
}

// suggestView renders the live typeahead under the model row.
//
// Each row carries the facts that decide a choice -- context, price, whether it
// sees images -- because "which of these three opus ids" is not answerable from
// the id alone. The columns are the picker's, narrowed.
func (f *spawnForm) suggestView(width, window int, v modelView) string {
	var b strings.Builder
	// The inline list has no header row, so the hint line is what names the
	// sort; the columns themselves just appear.
	extras := extraColumns(v.keys)
	extraW := 0
	for _, f := range extras {
		_, w := headerFor(f)
		extraW += w
	}
	idW := max(20, width-32-extraW)

	now := time.Now()
	end := min(len(f.suggest), f.suggestOff+window)
	for i := f.suggestOff; i < end; i++ {
		r := f.suggest[i]
		lead := "    "
		id := r.GetId()
		if i == f.suggestCur {
			lead = "  " + styleFocusEdge.Render("▌ ")
			id = styleRailFocused.Render(id)
		}
		b.WriteString(lead)
		b.WriteString(padTo(id, idW))
		b.WriteString("  ")
		b.WriteString(styleMeta.Render(padTo(ctxCell(r), 9)))
		b.WriteString(styleMeta.Render(padTo(priceCell(r.PromptUsd), 8)))
		for _, f := range extras {
			_, w := headerFor(f)
			b.WriteString(styleMeta.Render(padTo(cellFor(r, f, now), w)))
		}
		b.WriteString(styleMeta.Render(visionCellGlyph(r)))
		b.WriteString("\n")
	}
	var sel *rafikiv1.ModelRow
	if f.suggestCur >= 0 && f.suggestCur < len(f.suggest) {
		sel = f.suggest[f.suggestCur]
	}
	for _, line := range modelDetail(sel, now, width) {
		b.WriteString(line)
		b.WriteString("\n")
	}
	return b.String()
}

// kindView renders the choice row as its options, the selected one marked.
// Showing both is the point: a single value gives no hint that it can change.
func (f *spawnForm) kindView() string {
	return cycleView(spawnKinds, f.kindIx)
}

// claudeToolsView renders the Claude's-own-tools row: what the daemon says
// the agent would get for the form's current values.
func (f *spawnForm) claudeToolsView() string {
	text := sanitizeControlChars(f.claudeTools.summary())
	if f.focus == fieldClaudeTools {
		return styleRailFocused.Render(text)
	}
	return styleMeta.Render(text)
}

// workspaceView renders the workspace tools row the same way, for the same
// reason: the row has two values and only one is in force.
func (f *spawnForm) workspaceView() string {
	labels := make([]string, len(workspaceModes))
	for i, m := range workspaceModes {
		labels[i] = m.label
	}
	return cycleView(labels, f.workspaceIx)
}

// cycleView renders a closed option set with the selected value marked.
func cycleView(options []string, selected int) string {
	parts := make([]string, 0, len(options))
	for i, o := range options {
		if i == selected {
			parts = append(parts, styleRailFocused.Render("("+o+")"))
			continue
		}
		parts = append(parts, styleMeta.Render(" "+o+" "))
	}
	return strings.Join(parts, " ")
}

// handleFormKey routes a keystroke while the create modal is up.
//
// The modal is checked before the cockpit's globals, so everything it does not
// claim is swallowed rather than falling through -- a ⇥ that reached cyclePane
// would move focus to a pane hidden behind the modal.
func (c *Cockpit) handleFormKey(msg tea.KeyPressMsg, window int) (tea.Model, tea.Cmd) {
	f := c.form
	switch msg.String() {
	case "esc", "ctrl+c":
		// ^C cancels the modal rather than arming quit: in a modal that is
		// what it means everywhere, and esc is right beside it.
		c.form = nil
		return c, nil
	case "tab":
		// ⇥ completes; ↑/↓ move between fields. A key cannot both advance
		// the focus and complete the field it is on.
		switch f.focus {
		case fieldModel:
			if f.suggestCur < 0 && len(f.suggest) > 0 {
				f.suggestCur = 0
			}
			if f.acceptSuggestion() {
				f.inputs[fieldModel].CursorEnd()
				f.refreshSuggestions(c.models[f.kind()], c.modelView)
			}
		case fieldCwd:
			in := &f.inputs[fieldCwd]
			in.SetValue(completePath(in.Value()))
			in.CursorEnd()
			return c, c.claudeToolsPlanAsk(false)
		case fieldSecrets:
			// ⇥ completes the segment under the cursor against the owner's
			// definitions plus the two literals: a name is typed far more often
			// than remembered exactly, and a typo here is a refused spawn.
			f.inputs[fieldSecrets].SetValue(completeSecretList(
				f.inputs[fieldSecrets].Value(), c.secretCandidates()))
			f.inputs[fieldSecrets].CursorEnd()
		}
		return c, nil
	case "shift+tab":
		return c, nil
	case "down":
		// On the model row ↓ walks INTO the typeahead rather than to the next
		// field. Leaving the row is ↑ off the top; ↓ next to a visible list can only sensibly mean the list.
		if f.showSuggestions() && f.suggestCur < len(f.suggest)-1 {
			f.moveSuggest(+1, window)
			return c, nil
		}
		if f.showSuggestions() && f.suggestCur >= 0 {
			return c, nil // already at the bottom; do not fall out of the list
		}
		f.suggestCur = -1
		f.moveFocus(+1)
		return c, c.fetchModelsCmd(f.kind())
	case "up":
		// ↑ off the top returns to the text, not to the previous field: the
		// way out of a typeahead is back to what you were typing.
		if f.showSuggestions() && f.suggestCur == 0 {
			// Off the top row: back to the text, and the window with it.
			f.suggestCur, f.suggestOff = -1, 0
			return c, nil
		}
		if f.showSuggestions() && f.suggestCur > 0 {
			f.moveSuggest(-1, window)
			return c, nil
		}
		f.suggestCur = -1
		f.moveFocus(-1)
		return c, c.fetchModelsCmd(f.kind())
	case "left":
		switch f.focus {
		case fieldKind:
			f.cycleKind(-1)
			return c, c.kindChanged()
		case fieldWorkspaceTools:
			f.cycleWorkspaceTools(-1)
			return c, c.claudeToolsPlanAsk(false)
		}
	case "right":
		switch f.focus {
		case fieldKind:
			f.cycleKind(+1)
			return c, c.kindChanged()
		case fieldWorkspaceTools:
			f.cycleWorkspaceTools(+1)
			return c, c.claudeToolsPlanAsk(false)
		}
	case "space":
		// "space", not " ": bubbletea's KeyPressMsg.String() spells it out, so
		// a case of " " matches nothing and the binding is silently dead. This
		// shipped that way once.
		switch f.focus {
		case fieldKind:
			f.cycleKind(+1)
			return c, c.kindChanged()
		case fieldWorkspaceTools:
			f.cycleWorkspaceTools(+1)
			return c, c.claudeToolsPlanAsk(false)
		case fieldClaudeTools:
			// The row takes no text: space is the second way to open the
			// checklist, beside ⏎.
			return c, c.openClaudeToolsFromForm()
		}
	case "ctrl+s":
		// The band opens over the typeahead, so the suggestions re-order under
		// it as the query is composed.
		c.query = &queryDialog{}
		return c, nil
	case "ctrl+r":
		// The one-key cycle survives for the common case: one obvious
		// ordering should not need a panel.
		c.modelView.cycleSort()
		f.suggestCur = -1
		f.refreshSuggestions(c.models[f.kind()], c.modelView)
		return c, nil
	case "ctrl+v":
		c.modelView.toggleVision()
		f.suggestCur = -1
		f.refreshSuggestions(c.models[f.kind()], c.modelView)
		return c, nil
	case "ctrl+t":
		c.modelView.toggleTools()
		f.suggestCur = -1
		f.refreshSuggestions(c.models[f.kind()], c.modelView)
		return c, nil
	case "ctrl+f":
		// The full browser: sorting by price, the vision filter, and every row
		// rather than the top six. The typeahead answers "which one was it
		// called"; this answers "what is the cheapest one that sees images".
		rows, loaded := c.modelsFor(f.kind())
		c.picker = newModelPicker(f.kind(), strings.TrimSpace(f.inputs[fieldModel].Value()),
			rows, loaded, c.modelsErr[f.kind()], c.modelView, pickerSpawnForm)
		return c, tea.Batch(c.fetchModelsCmd(f.kind()), textinput.Blink)
	case "ctrl+o":
		// The executor browser, for the CURRENT kind regardless of which field
		// has focus, matching ctrl+f's own behavior for the model picker. Shows
		// every row the daemon reported, eligible or not -- the reason line is
		// what tells you why the one you want reads ✗.
		//
		// ^O, not ^E: every text row here is a bubbles/textinput, whose LineEnd
		// is ctrl+e (LineStart is ctrl+a). A modal claiming ^E takes end-of-line
		// away from the very fields it is editing, which is the one thing no
		// text surface may do. A modal owns every key before the global ^O
		// (detail level) is consulted, so reusing it here costs nothing.
		rows, loaded := c.executorsFor(f.kind())
		c.execPicker = newExecutorPicker(f.kind(), rows, loaded, c.executorsErr[f.kind()])
		return c, c.fetchExecutorsCmd(f.kind())
	case "enter":
		if f.focus == fieldClaudeTools {
			// On the Claude's-own-tools row ⏎ opens the checklist rather than
			// creating the agent.
			return c, c.openClaudeToolsFromForm()
		}
		if f.busy {
			return c, nil // a second ⏎ must not submit the same form twice
		}
		// A highlighted suggestion is what ⏎ takes. With nothing highlighted
		// it submits, exactly as on every other row -- so ⏎ never means two
		// things at the same moment, only at different ones.
		if f.acceptSuggestion() {
			f.refreshSuggestions(c.models[f.kind()], c.modelView)
			return c, nil
		}
		p, problem := f.params(c.currency)
		if problem != "" {
			f.err = problem
			return c, nil
		}
		// planAsk re-asks what a planned spawn would get when this submit's own
		// resolution changed a value the answer depends on. The form stays
		// open on a refusal, so the row must catch up with it.
		var planAsk tea.Cmd
		if p.executor == "" && p.kind != "fundi" && !c.executorSelectorFromFlag {
			// A launch-required kind with nothing chosen: ask rather than let
			// the daemon guess, exactly like the CLI's resolveLaunchExecutor.
			// Skipped when the caller declared a --executor-selector policy:
			// the daemon resolves that silently (documented first-match), and
			// re-asking over a choice already made is noise. Uses whatever
			// ListExecutors has already cached -- fetched proactively by
			// kindChanged/Init/^O, so this never costs an extra round trip
			// on the common (already-fetched) path. An answer that has not
			// arrived yet is NOT "no executors": the check skips and the
			// daemon's own spawn path decides.
			rows, loaded := c.executorsFor(p.kind)
			if loaded {
				var eligible []*rafikiv1.ExecutorRow
				for _, r := range rows {
					if r.GetEligible() {
						eligible = append(eligible, r)
					}
				}
				if len(eligible) == 1 {
					// Record the unambiguous resolution in the form before
					// building the request. This both pins the same answer the
					// CLI would remember and still leaves the daemon's admission
					// checks authoritative for a race after this cached snapshot.
					f.inputs[fieldExecutor].SetValue(executorRef(eligible[0]))
					// The executor is a value the planned-spawn answer depends
					// on, so keep a refused submit's form showing the right row.
					planAsk = c.claudeToolsPlanAsk(false)
				} else if len(eligible) > 1 {
					c.execPicker = newExecutorPicker(p.kind, eligible, true, "")
					return c, nil
				}
			}
		}
		if f.sourceKind == protocol.KindClaude && p.kind == protocol.KindClaude && p.switchSource != "" {
			// Kind claude on a claude source means "keep it claude": restart it
			// in place, or say why that cannot be done rather than quietly
			// forking it into a different runtime.
			src, why := c.restartPlan(p)
			if why != "" {
				f.err = why
				return c, planAsk
			}
			// The daemon relaunches the same process on the new model and
			// resumes its session, so the child keeps its id and history.
			c.form = nil
			c.setNotice("restarting " + src + " on " + p.model + "…")
			return c, c.sendTo(src, rafikiv1.SendMode_SEND_MODE_PROMPT, "/model "+p.model, nil)
		}
		// The home is sealed HERE, on the Update goroutine, before the spawn is
		// dispatched: see spawnParams.home. It must not be resolved inside the
		// tea.Cmd closure below, which runs off Update.
		p = c.sealHome(p)
		// A switch CLOSES the source, so any question it still has open would
		// be answered into a dead asker. Warn before anything is spent: this
		// runs ahead of the compact question for that reason, and its
		// affirmative re-enters the same tail, which may raise the compact
		// question afterwards.
		if n := c.openQuestionsFor(p.switchSource); n > 0 && !p.keepSource {
			name := p.switchSource
			if node, ok := c.rail.Get(p.switchSource); ok && node.Name != "" {
				name = node.Name
			}
			c.questionsAsk = &questionsSwitchAsk{source: p.switchSource, name: name, count: n, params: p}
			c.notice = ""
			return c, planAsk
		}
		return c, tea.Batch(c.submitSpawn(p), planAsk)
	}

	before := f.inputs[fieldModel].Value()
	cmd := f.update(msg)
	if f.focus == fieldModel && f.inputs[fieldModel].Value() != before {
		// Live: every keystroke re-filters. The highlight drops back to the
		// text, because a cursor left on row 3 of the OLD list selects
		// whatever now happens to sit there.
		f.suggestCur = -1
		f.refreshSuggestions(c.models[f.kind()], c.modelView)
	}
	if f.focus == fieldExecutor || f.focus == fieldCwd {
		// The daemon's answer for a planned spawn depends on both, so a
		// keystroke re-arms the debounced ask; an unchanged value keeps the
		// answer it already has.
		cmd = tea.Batch(cmd, c.claudeToolsPlanAsk(false))
	}
	return c, cmd
}

// seedRemembered fills the kind, model, executor and budget rows from what was
// last spawned, so a freshly opened form shows the same values a kind switch
// would. It only fills rows still empty (and the kind only when it was not
// DECLARED): a value the caller declared -- a flag, a preset, a profile default
// -- is a decision and outranks this inference, so it must run after prefill.
//
// The kind goes first because everything else is keyed by it: reading the
// remembered model for the form's default kind would prefill a claude child's
// id onto a fundi spawn.
func (c *Cockpit) seedRemembered() {
	if !c.form.kindPinned {
		if k := clientstate.LastKindFor(c.profileName); k != "" {
			for i, sk := range spawnKinds {
				if sk == k {
					c.form.kindIx = i
				}
			}
		}
	}
	kind := c.form.kind()
	if c.form.inputs[fieldModel].Value() == "" {
		c.form.inputs[fieldModel].SetValue(clientstate.LastModelFor(c.profileName, kind))
	}
	if c.form.inputs[fieldExecutor].Value() == "" {
		c.form.inputs[fieldExecutor].SetValue(clientstate.LastExecutorFor(c.profileName, kind))
	}
	if c.form.inputs[fieldMaxCost].Value() == "" {
		c.form.inputs[fieldMaxCost].SetValue(c.rememberedCostField(kind))
	}
	// The secrets row is deliberately NOT seeded from the remembered set when a
	// preset is in play: the preset is a declaration, and a remembered `all`
	// seeded into a blank row would be SENT, overriding a preset's `[]`. A
	// blank row stays absent, so the daemon applies the preset's set (or its
	// default when the preset sets none).
	if c.form.preset == "" && c.form.inputs[fieldSecrets].Value() == "" {
		if set, ok := c.rememberedSecrets(); ok {
			c.form.inputs[fieldSecrets].SetValue(secretFieldValue(set))
		}
	}
}

// rememberedSecrets reads the set the last spawn on this profile sent. The
// accessor is INJECTED (Options.LastSecrets) because client state belongs to
// the caller: the cockpit cannot import the remembered-value bookkeeping
// without teaching this package about profiles on disk, and a nil accessor
// simply means nothing is remembered.
func (c *Cockpit) rememberedSecrets() ([]string, bool) {
	if c.lastSecrets == nil {
		return nil, false
	}
	return c.lastSecrets()
}

// rememberedCostField renders the budget remembered for a profile and kind as
// the text the field should hold: BLANK when nothing was remembered or the
// remembered value is 0 (unlimited), because the field's blank state already
// means "no cap" and params() refuses a typed "0".
func (c *Cockpit) rememberedCostField(kind string) string {
	usd, ok := clientstate.LastMaxCostFor(c.profileName, kind)
	if !ok || usd <= 0 {
		return ""
	}
	return costField(usd, c.currency)
}

// kindChanged reacts to the kind row cycling: the two kinds have different
// model universes, so the typeahead must be rebuilt from the other catalog and
// that catalog may not be fetched yet. The executor field swaps too -- a
// remembered executor is remembered PER KIND for the same reason a model is:
// a claude child cannot run on whatever served the fundi one.
func (c *Cockpit) kindChanged() tea.Cmd {
	kind := c.form.kind()
	if c.form.switchSource != "" {
		// A switch keeps what the source supplied (executor, cap); only the
		// model belongs to the kind, and the source's own is only valid there.
		model := ""
		if kind == c.form.sourceKind {
			model = c.form.sourceModel
		}
		c.form.inputs[fieldModel].SetValue(model)
		c.form.suggestCur = -1
		c.form.refreshSuggestions(c.models[kind], c.modelView)
		return tea.Batch(c.fetchModelsCmd(kind), c.fetchExecutorsCmd(kind))
	}
	// The two kinds have different model universes, so a model carried across
	// a kind change is very likely one the new kind cannot resolve. Swap in
	// that kind's own remembered model instead of leaving a stale id behind.
	c.form.inputs[fieldModel].SetValue(clientstate.LastModelFor(c.profileName, kind))
	c.form.inputs[fieldExecutor].SetValue(clientstate.LastExecutorFor(c.profileName, kind))
	// The budget swaps for the same reason: it is remembered per kind, so a
	// fundi cap left in place would become a limit nobody set on a claude child.
	c.form.inputs[fieldMaxCost].SetValue(c.rememberedCostField(kind))
	c.form.suggestCur = -1
	c.form.refreshSuggestions(c.models[kind], c.modelView)
	// Both caches warm here: the typeahead needs the models, and the
	// pre-submit ambiguity check reads ONLY the already-cached executor rows,
	// so they must be fetched proactively rather than on demand. The kind is
	// one of the values the planned-spawn answer depends on, so the
	// Claude's-own-tools row asks the daemon again for it.
	return tea.Batch(c.fetchModelsCmd(kind), c.fetchExecutorsCmd(kind), c.claudeToolsPlanAsk(false))
}

// applySpawned handles the daemon's answer to a create.
//
// A failure keeps the modal OPEN with its values intact: the daemon's refusal
// is usually about one field (a cwd that does not exist on its machine is the
// common one for a remote daemon), and dismissing the form would throw away
// exactly the input needed to fix it.
func (c *Cockpit) applySpawned(m spawnedMsg) tea.Cmd {
	if c.form != nil {
		c.form.busy = false
	}
	if m.err != nil {
		if c.form != nil {
			c.form.err = trimRPCError(m.err)
		}
		return nil
	}
	// Remember what actually got spawned, keyed by kind, so the next bare
	// form opens on the same choices. The executor is remembered only when one
	// was actually chosen -- an empty field is not a choice worth replaying.
	//
	// The KIND is recorded too, which is what makes "always create a claude
	// child" survive a restart: without it the form reopened on fundi and the
	// remembered claude model was unreachable (it is keyed by kind). It is read
	// from the submitted params, not from the fields, so a value edited while
	// the spawn was in flight cannot be recorded as if it had been sent.
	if c.form != nil {
		kind := c.form.kind()
		if c.form.hasSubmitted {
			kind = c.form.submitted.kind
		}
		clientstate.RememberKind(c.profileName, kind)
		clientstate.RememberModel(c.profileName, kind, strings.TrimSpace(c.form.inputs[fieldModel].Value()))
		if ref := strings.TrimSpace(c.form.inputs[fieldExecutor].Value()); ref != "" {
			clientstate.RememberExecutor(c.profileName, kind, ref)
		}
		// A nil maxCost is recorded as 0 -- "unlimited" is a real answer here,
		// and the field starts prefilled from this, so a cap the operator
		// cleared must not come back on the next open.
		var cost float64
		if c.form.submitted.maxCost != nil {
			cost = *c.form.submitted.maxCost
		}
		clientstate.RememberMaxCost(c.profileName, kind, cost)
		// An ABSENT secrets field is not recorded: the daemon applied a preset
		// or the default, and "the daemon decided" is not a choice to replay.
		// A non-nil empty set IS recorded, so a cleared row stays cleared.
		if c.form.hasSubmitted && c.form.submitted.secrets != nil {
			clientstate.RememberSecrets(c.profileName, *c.form.submitted.secrets)
		}
	}
	c.form = nil
	// Land on the new agent. Its rail row arrives on the event stream's
	// child_spawned, but hopping now means the pane is already open when the
	// first token lands rather than after the user goes looking for it.
	cmd := c.hop(m.childID)
	if m.switchSource != "" {
		// The fork was the switch's FIRST half: land on it, and run the
		// second — close the source, rename this child into its name, replay
		// its routing. The source's history is borrowed, so nothing is lost
		// by the close; a failure midway is reported by applySwitched with
		// both ids, and finishing by hand is safe.
		//
		// The warnings ride BOTH notices: this one is replaced as soon as the
		// finish step lands, so applySwitched must write them too (they are
		// carried on switchedMsg) or the operator never gets to read them.
		c.setNotice(withWarnings(fmt.Sprintf("created %s; closing %s…", m.childID, m.switchSource), m.warnings))
		return tea.Batch(cmd, c.leaveRail(), c.switchTailCmd(m))
	}
	c.setNotice(withWarnings("created "+m.childID, m.warnings))
	return tea.Batch(cmd, c.leaveRail())
}

// switchTailCmd is a switch's finish step carrying the SPAWN's warnings into
// the result, so applySwitched can keep them on the status line it writes.
// Extracted so that pass-through is testable: applySpawned returns a batch, and
// taking a batch apart means running it.
func (c *Cockpit) switchTailCmd(m spawnedMsg) tea.Cmd {
	return c.switchFinishCmd(m.switchSource, m.childID, m.sourceName, m.sourceRouting, m.warnings)
}

// applySwitched reports a model switch's second step. The fork already landed
// and the cockpit is already looking at it, so every failure here leaves the
// user on the NEW conversation with both ids in the notice — the state to
// recover from by hand (close + rename) rather than one to untangle blind.
//
// The spawn's warnings are written here as well as by applySpawned: this is the
// notice that stays on screen, and a warning it overwrote is one nobody read.
func (c *Cockpit) applySwitched(m switchedMsg) {
	if m.err != nil {
		c.setAlert(withWarnings(fmt.Sprintf("switch incomplete: %v — source %s, continuation %s (open schedules carried to continuation)", m.err, m.source, m.newID), m.warnings))
		return
	}
	if m.name != "" {
		// The rename's own rail update rides the event stream; setting the
		// name here too keeps the row right when the event is slow.
		c.rail.SetName(m.newID, m.name)
		c.setNotice(withWarnings(fmt.Sprintf("switched %s to %s (fork of %s)", m.name, m.newID, m.source), m.warnings))
		return
	}
	c.setNotice(withWarnings(fmt.Sprintf("switched to %s (fork of %s)", m.newID, m.source), m.warnings))
}
