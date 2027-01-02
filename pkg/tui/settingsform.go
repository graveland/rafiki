// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"

	"go.graveland.dev/rafiki/pkg/claudetools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/tui/rail"
)

// settingsForm is the modal shown by `e` on the agents pane: the child's
// executor set, secret set, notify policy, context warning level, routing
// delta, provider key selection, the rafiki agent's tools (a fundi agent's
// Tools row and a claude agent's Rafiki MCP servers row) and, for a claude
// agent, its one row for Claude Code's own tools.
//
// Rows 1-4 ride the SetSettings RPC; the routing row rides the existing
// SetRouting RPC as a delta. The original rows are what params compares
// against, so a blank or untouched row is never sent.

// settingsChange is a partial settings update: a nil field was not changed and
// is omitted from the request. routing is a merge delta, empty when untouched.
type settingsChange struct {
	executors      *[]string
	secrets        *[]string
	notify         *string
	contextWarning *string
	providerKeys   *map[string]string
	// claudeMCPServers and claudeTools ride only from the checklist modal: the
	// settings form's own rows are a read-only summary that opens it.
	claudeMCPServers *[]string
	claudeTools      *[]string
	// agentTools, agentMCPServers and agentSkills ride only from the agent
	// tool checklist: SetSettings' tools, mcp_servers and skills lists.
	agentTools      *[]string
	agentMCPServers *[]string
	agentSkills     *[]string
	routing         string
}

const (
	settingsFieldExecutors = iota
	settingsFieldSecrets
	settingsFieldNotify
	settingsFieldContextWarning
	settingsFieldRouting
	settingsFieldProviderKeys
	// The checklist rows follow the order view draws them in, so the focus
	// ring walks down the screen: a claude form draws Rafiki MCP servers above
	// Claude's own tools, and a fundi form draws Tools.
	settingsFieldAgentMCPServers
	settingsFieldClaudeTools
	settingsFieldAgentTools
	settingsFieldCount
)

type settingsForm struct {
	childID   string
	childName string
	// executors is a comma list of executor names (or "all"); secrets is a
	// comma list of secret patterns (or "none"); notify is "all" or "result";
	// contextWarning is "default" or a fraction of the window from 0.3 to
	// 0.9; routing is a SetRouting delta.
	executors      textinput.Model
	secrets        textinput.Model
	notify         textinput.Model
	contextWarning textinput.Model
	routing        textinput.Model
	providerKeys   textinput.Model
	// origExecutors, origExecutorsKnown, origSecrets, origNotify,
	// origContextWarning and origProviderKeys are the stored values the form
	// opened with, so params sends only what changed.
	origExecutors      []string
	origExecutorsKnown bool
	origSecrets        []string
	origNotify         string
	origContextWarning string
	origProviderKeys   map[string]string
	// origClaudeMCPServers and origClaudeTools are the claude child's stored
	// tool selection. Their Known flags keep absent distinct from none: absent
	// is drawn as all, a known empty list as none. They are the originals the
	// checklist compares against and adopts a save into.
	origClaudeMCPServers      []string
	origClaudeMCPServersKnown bool
	origClaudeTools           []string
	origClaudeToolsKnown      bool
	// claude is true for a claude kind, which is the only kind that shows the
	// two Claude rows; fundi is true for a fundi kind (or a legacy row with an
	// empty kind), the only kind whose rafiki tools can be listed and edited.
	claude bool
	fundi  bool
	// machine names the executor the child runs on, for the checklist's asking
	// line. The caller may refine it from the home executor label.
	machine string
	// currentRouting is the stored routing spec shown as the read-only hint
	// above the routing delta row.
	currentRouting string
	// names maps executor ids to machine names and reverse maps those names
	// back for parsing. Unknown entries pass through verbatim.
	names   map[string]string
	reverse map[string]string
	// focus is the row that receives keys and pastes.
	focus int
	err   string
	busy  bool
}

// newSettingsForm opens the modal for one child, prefilling each row from the
// rail node's stored settings. names is the id-to-machine-name map from
// ListExecutors; a missing or empty name falls back to the id. providerKeys is
// the child's stored provider key selection, fetched separately because the
// rail row does not carry it.
func newSettingsForm(childID, childName string, node rail.Node, names map[string]string, providerKeys map[string]string) *settingsForm {
	initialContextWarning := node.ContextWarning
	if initialContextWarning == "" {
		initialContextWarning = protocol.ContextWarningDefault
	}
	f := &settingsForm{
		childID:                   childID,
		childName:                 childName,
		origExecutors:             append([]string(nil), node.ExecutorSet...),
		origExecutorsKnown:        node.ExecutorSetKnown,
		origSecrets:               append([]string(nil), node.SecretSet...),
		origNotify:                node.Notify,
		origContextWarning:        initialContextWarning,
		origProviderKeys:          copyProviderKeyMap(providerKeys),
		origClaudeMCPServers:      append([]string{}, node.ClaudeMCPServers...),
		origClaudeMCPServersKnown: node.ClaudeMCPServersKnown,
		origClaudeTools:           append([]string{}, node.ClaudeTools...),
		origClaudeToolsKnown:      node.ClaudeToolsKnown,
		claude:                    node.Kind == protocol.KindClaude,
		fundi:                     node.Kind == protocol.KindFundi || node.Kind == "",
		currentRouting:            node.Routing,
		names:                     names,
		reverse:                   map[string]string{},
	}
	f.machine = claudeToolsMachineName(node, names)
	ids := make([]string, 0, len(names))
	for id := range names {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if name := names[id]; name != "" {
			f.reverse[name] = id
		}
	}

	executors := newSettingsInput()
	if node.ExecutorSetKnown {
		executors.SetValue(f.executorDisplay())
	} else {
		executors.Placeholder = "(legacy selector set: type a list to replace it)"
	}

	secrets := newSettingsInput()
	secrets.SetValue(secretFieldValue(node.SecretSet))

	notify := newSettingsInput()
	if node.Notify == "" || node.Notify == protocol.NotifyAll {
		notify.SetValue(protocol.NotifyAll)
	} else {
		notify.SetValue(protocol.NotifyResult)
	}

	contextWarning := newSettingsInput()
	contextWarning.SetValue(initialContextWarning)

	routingInput := newSettingsInput()
	routingInput.Placeholder = "(adds or overrides: e.g. prefer=fireworks)"

	providerKeysInput := newSettingsInput()
	providerKeysInput.Placeholder = "(your default)"
	providerKeysInput.SetValue(providerKeyFieldValue(f.origProviderKeys))

	f.executors = executors
	f.secrets = secrets
	f.notify = notify
	f.contextWarning = contextWarning
	f.routing = routingInput
	f.providerKeys = providerKeysInput
	f.executors.Focus()
	return f
}

// newSettingsInput builds one textinput row with the modal's shared setup. The
// width is set in view, where the panel's width is known; an unwidthed bubbles
// textinput renders a ONE-CHARACTER placeholder.
func newSettingsInput() textinput.Model {
	in := textinput.New()
	in.Prompt = ""
	in.CharLimit = 0
	return in
}

// executorDisplay renders the stored executor set as the row's prefilled text:
// "all" alone, or each id through the id-to-name map, falling back to the id.
func (f *settingsForm) executorDisplay() string {
	if len(f.origExecutors) == 1 && f.origExecutors[0] == "all" {
		return "all"
	}
	parts := make([]string, 0, len(f.origExecutors))
	for _, id := range f.origExecutors {
		if name, ok := f.names[id]; ok && name != "" {
			parts = append(parts, name)
			continue
		}
		parts = append(parts, id)
	}
	return strings.Join(parts, ", ")
}

// executorCandidates returns the completion names for the executors row.
func (f *settingsForm) executorCandidates() []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(f.names))
	for _, name := range f.names {
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// focused is the row that receives keys and pastes. The checklist rows own no
// text, so they return nil: their keys are handled by the modal path.
func (f *settingsForm) focused() *textinput.Model {
	switch f.focus {
	case settingsFieldSecrets:
		return &f.secrets
	case settingsFieldNotify:
		return &f.notify
	case settingsFieldContextWarning:
		return &f.contextWarning
	case settingsFieldRouting:
		return &f.routing
	case settingsFieldProviderKeys:
		return &f.providerKeys
	case settingsFieldClaudeTools, settingsFieldAgentMCPServers, settingsFieldAgentTools:
		return nil
	}
	return &f.executors
}

// fieldVisible reports whether a row is on screen for this child's kind.
func (f *settingsForm) fieldVisible(field int) bool {
	switch field {
	case settingsFieldClaudeTools, settingsFieldAgentMCPServers:
		return f.claude
	case settingsFieldAgentTools:
		return f.fundi
	}
	return true
}

// moveFocus steps to the next visible row, wrapping in both directions.
func (f *settingsForm) moveFocus(delta int) {
	if in := f.focused(); in != nil {
		in.Blur()
	}
	next := f.focus
	for range settingsFieldCount {
		next = (next + delta + settingsFieldCount) % settingsFieldCount
		if f.fieldVisible(next) {
			break
		}
	}
	f.focus = next
	if in := f.focused(); in != nil {
		in.Focus()
	}
}

// paste delivers a bracketed paste to the focused row. A paste is not a
// keystroke, so it never reaches handleSettingsFormKey.
func (f *settingsForm) paste(content string) tea.Cmd {
	in := f.focused()
	if in == nil {
		return nil
	}
	var cmd tea.Cmd
	*in, cmd = in.Update(tea.PasteMsg{Content: content})
	return cmd
}

// splitSettingList splits a comma-separated row, trimming each entry and
// dropping blank ones.
func splitSettingList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// copyProviderKeyMap copies a provider key selection, preserving nil.
func copyProviderKeyMap(keys map[string]string) map[string]string {
	if keys == nil {
		return nil
	}
	out := make(map[string]string, len(keys))
	for provider, name := range keys {
		out[provider] = name
	}
	return out
}

// providerKeyFieldValue renders a selection as a sorted comma list of
// provider/name refs. An empty selection is the blank row.
func providerKeyFieldValue(keys map[string]string) string {
	if len(keys) == 0 {
		return ""
	}
	providers := make([]string, 0, len(keys))
	for provider := range keys {
		providers = append(providers, provider)
	}
	slices.Sort(providers)
	parts := make([]string, 0, len(providers))
	for _, provider := range providers {
		parts = append(parts, provider+"/"+keys[provider])
	}
	return strings.Join(parts, ", ")
}

// parseProviderKeyField reads the provider keys row into a selection. A
// duplicate provider is refused; the same parser rules as the --key flag.
func parseProviderKeyField(raw string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range splitSettingList(raw) {
		provider, name, err := providerkeys.ParseRef(part)
		if err != nil {
			return nil, fmt.Errorf("provider key %q: %w", part, err)
		}
		if provider == "" {
			return nil, fmt.Errorf("provider key %q: a provider name is required", part)
		}
		if _, dup := out[provider]; dup {
			return nil, fmt.Errorf("provider key: provider %q is listed twice", provider)
		}
		out[provider] = name
	}
	return out, nil
}

// params validates the form's rows and returns only the fields the operator
// changed, or an error message. A blank executors or secrets row is unchanged;
// secrets "none" is a present empty set; "all" must stand alone for executors.
func (f *settingsForm) params() (change settingsChange, problem string) {
	// Executors.
	if raw := strings.TrimSpace(f.executors.Value()); raw != "" {
		entries := splitSettingList(raw)
		if len(entries) > 0 {
			mapped := make([]string, 0, len(entries))
			for _, entry := range entries {
				if entry == "all" {
					mapped = append(mapped, entry)
					continue
				}
				if id, ok := f.reverse[entry]; ok {
					mapped = append(mapped, id)
				} else {
					mapped = append(mapped, entry)
				}
			}
			for _, entry := range mapped {
				if entry == "all" && len(mapped) > 1 {
					return settingsChange{}, `"all" cannot be combined with other names`
				}
			}
			if !f.origExecutorsKnown || !slices.Equal(mapped, f.origExecutors) {
				set := append([]string{}, mapped...)
				change.executors = &set
			}
		}
	}

	// Secrets.
	if raw := strings.TrimSpace(f.secrets.Value()); raw != "" {
		entries := splitSettingList(raw)
		if len(entries) > 0 {
			if len(entries) == 1 && entries[0] == secretNone {
				entries = []string{}
			}
			if !slices.Equal(entries, f.origSecrets) {
				set := append([]string{}, entries...)
				change.secrets = &set
			}
		}
	}

	// Notify.
	rawNotify := strings.TrimSpace(f.notify.Value())
	normalized, ok := protocol.NormalizeNotify(rawNotify)
	if !ok {
		return settingsChange{}, fmt.Sprintf("notify %q is not one of \"all\", \"result\"", rawNotify)
	}
	origNormalized, _ := protocol.NormalizeNotify(f.origNotify)
	if normalized != origNormalized {
		notify := normalized
		change.notify = &notify
	}

	// Context warning.
	rawContextWarning := strings.TrimSpace(f.contextWarning.Value())
	level, ok := protocol.NormalizeContextWarning(rawContextWarning)
	if !ok {
		return settingsChange{}, `context warning must be "default" or a number from 0.3 to 0.9`
	}
	origLevel, _ := protocol.NormalizeContextWarning(f.origContextWarning)
	if level != origLevel {
		contextWarning := protocol.FormatContextWarning(level)
		change.contextWarning = &contextWarning
	}

	// Provider keys. A blank row is unchanged; changing or adding a ref sends
	// only the providers whose selection differs from what the form opened
	// with, because SetSettings merges the listed providers and keeps the rest.
	if raw := strings.TrimSpace(f.providerKeys.Value()); raw != "" {
		parsed, err := parseProviderKeyField(raw)
		if err != nil {
			return settingsChange{}, err.Error()
		}
		changed := map[string]string{}
		for provider, name := range parsed {
			if f.origProviderKeys == nil || f.origProviderKeys[provider] != name {
				changed[provider] = name
			}
		}
		if len(changed) > 0 {
			set := changed
			change.providerKeys = &set
		}
	}

	// Routing.
	if raw := strings.TrimSpace(f.routing.Value()); raw != "" {
		if _, err := routing.ParseSpec(raw); err != nil {
			return settingsChange{}, "routing: " + err.Error()
		}
		change.routing = raw
	}
	return change, ""
}

// adoptSettingsResult rewrites the form's ORIGINAL values to the rows the
// daemon stored, so a retry after a partial failure does not resend them. A
// nil result field was not part of the write and leaves its original alone.
func (f *settingsForm) adoptSettingsResult(result protocol.SettingsResult) {
	if result.Executors != nil {
		f.origExecutors = append([]string{}, (*result.Executors)...)
		f.origExecutorsKnown = true
	}
	if result.Secrets != nil {
		f.origSecrets = append([]string{}, (*result.Secrets)...)
	}
	if result.Notify != nil {
		f.origNotify = *result.Notify
	}
	if result.ContextWarning != nil {
		f.origContextWarning = *result.ContextWarning
	}
	if result.ProviderKeys != nil {
		f.origProviderKeys = copyProviderKeyMap(*result.ProviderKeys)
	}
	if result.ClaudeMCPServers != nil {
		f.origClaudeMCPServers = append([]string{}, (*result.ClaudeMCPServers)...)
		f.origClaudeMCPServersKnown = true
	}
	if result.ClaudeTools != nil {
		f.origClaudeTools = append([]string{}, (*result.ClaudeTools)...)
		f.origClaudeToolsKnown = true
	}
}

func (f *settingsForm) view(width, height int) string {
	inputW := max(20, min(width-2, 60))
	f.executors.SetWidth(inputW)
	f.secrets.SetWidth(inputW)
	f.notify.SetWidth(inputW)
	f.contextWarning.SetWidth(inputW)
	f.routing.SetWidth(inputW)
	f.providerKeys.SetWidth(inputW)

	title := "Settings for " + f.childName
	body := styleMeta.Render("executors") + "\n" + f.executors.View()
	body += "\n" + styleMeta.Render("secrets") + "\n" + f.secrets.View()
	body += "\n" + styleMeta.Render("notify") + "\n" + f.notify.View()
	body += "\n" + styleMeta.Render("context warning") + "\n" + f.contextWarning.View()
	body += "\n" + styleMeta.Render("routing") + "\n"
	hint := f.currentRouting
	if hint == "" {
		hint = "(none)"
	}
	body += styleMeta.Render("current: "+hint) + "\n"
	body += f.routing.View()
	body += "\n" + styleMeta.Render("provider keys") + "\n" + f.providerKeys.View()
	if f.claude {
		body += "\n" + styleMeta.Render("Rafiki MCP servers") + "\n" + f.checklistRowHint(settingsFieldAgentMCPServers)
		summary := f.claudeToolsSummary()
		if f.focus == settingsFieldClaudeTools {
			summary = styleRailFocused.Render(summary)
		}
		body += "\n" + styleMeta.Render("Claude's own tools") + "\n" + summary
	}
	if f.fundi {
		body += "\n" + styleMeta.Render("Tools") + "\n" + f.checklistRowHint(settingsFieldAgentTools)
	}
	if f.err != "" {
		body += "\n" + styleMeta.Render(f.err)
	}
	body += "\n" + styleMeta.Render("↑/↓ field · ⇥ complete · ⏎ save · esc cancel · secrets: blank = unchanged, none = clear · provider keys: provider/name, blank = unchanged · context warning: default = adaptive")
	return title + "\n\n" + body
}

// handleSettingsFormKey routes a keystroke while the settings modal is up.
func (c *Cockpit) handleSettingsFormKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	f := c.settingsForm
	switch msg.String() {
	case "esc", "ctrl+c":
		c.settingsForm = nil
		return c, nil
	case "tab":
		switch f.focus {
		case settingsFieldExecutors:
			f.executors.SetValue(completeSecretList(f.executors.Value(), f.executorCandidates()))
			f.executors.CursorEnd()
		case settingsFieldSecrets:
			f.secrets.SetValue(completeSecretList(f.secrets.Value(), c.secretCandidates()))
			f.secrets.CursorEnd()
		}
		return c, nil
	case "shift+tab":
		return c, nil
	case "up":
		f.moveFocus(-1)
		return c, nil
	case "down":
		f.moveFocus(+1)
		return c, nil
	case "enter":
		if f.busy {
			return c, nil
		}
		switch f.focus {
		case settingsFieldClaudeTools:
			return c, c.openClaudeToolsFromSettings(f)
		case settingsFieldAgentMCPServers, settingsFieldAgentTools:
			return c, c.openAgentToolsFromSettings(f)
		}
		change, problem := f.params()
		if problem != "" {
			f.err = problem
			return c, nil
		}
		if change.executors == nil && change.secrets == nil && change.notify == nil && change.contextWarning == nil && change.providerKeys == nil && change.routing == "" {
			c.settingsForm = nil
			c.setNotice("no settings change for " + f.childName)
			return c, nil
		}
		f.busy = true
		return c, c.setSettingsCmd(f, f.childID, f.childName, change)
	}
	in := f.focused()
	if in == nil {
		return c, nil
	}
	var cmd tea.Cmd
	*in, cmd = in.Update(msg)
	return c, cmd
}

// checklistRowHint is the checklist rows' value line: the checklist itself
// shows the lists, so the form only names the key that opens it.
func (f *settingsForm) checklistRowHint(field int) string {
	hint := "(⏎ to choose)"
	if f.focus == field {
		return styleRailFocused.Render(hint)
	}
	return hint
}

// claudeToolsSummary draws the single "Claude's own tools" row's summary of
// both stored lists.
func (f *settingsForm) claudeToolsSummary() string {
	return claudeToolsSettingsSummary(f.origClaudeMCPServers, f.origClaudeMCPServersKnown,
		f.origClaudeTools, f.origClaudeToolsKnown)
}

// claudeServersSummary draws the stored server selection as one line: all when
// it is unset or all, none when it is empty, and otherwise each whole server
// followed by a partial one's tool count.
func claudeServersSummary(list []string, known bool) string {
	if !known || claudeEntriesAll(list) {
		return "all"
	}
	if len(list) == 0 {
		return "none"
	}
	type group struct {
		index int
		whole bool
		count int
	}
	var order []string
	groups := map[string]*group{}
	touch := func(short string) *group {
		if g, ok := groups[short]; ok {
			return g
		}
		g := &group{index: len(order)}
		groups[short] = g
		order = append(order, short)
		return g
	}
	for _, entry := range list {
		server, _, hasTool := strings.Cut(entry, "/")
		g := touch(claudetools.ShortName(server))
		if hasTool {
			g.count++
		} else {
			g.whole = true
		}
	}
	parts := make([]string, 0, len(order))
	for _, short := range order {
		g := groups[short]
		if g.whole || g.count == 0 {
			parts = append(parts, short)
			continue
		}
		parts = append(parts, fmt.Sprintf("%s (%d tools)", short, g.count))
	}
	return strings.Join(parts, ", ")
}

// claudeToolsSettingsSummary is the settings form's one summary of a claude
// agent's two stored lists: "all", "none", or both parts, such as
// "claude_docs, linear (4 tools); built-in: 4 tools". A part that is all is
// left out; an empty part next to a set one is spelled "no Claude servers" or
// "no built-in tools", so "none" alone always means both lists are empty.
func claudeToolsSettingsSummary(servers []string, serversKnown bool, tools []string, toolsKnown bool) string {
	serversText := claudeServersSummary(servers, serversKnown)
	toolsText := claudeBuiltinToolsCount(tools, toolsKnown)
	if serversText == "all" && toolsText == "all" {
		return "all"
	}
	if serversText == "none" && toolsText == "none" {
		return "none"
	}
	// Only both-none reads "none": an empty part next to a set one is spelled
	// out, or it would read as if the other part were empty too. A part that is
	// all is left out when the other one is set.
	parts := make([]string, 0, 2)
	switch serversText {
	case "all":
	case "none":
		parts = append(parts, "no Claude servers")
	default:
		parts = append(parts, serversText)
	}
	switch toolsText {
	case "all":
	case "none":
		parts = append(parts, "no built-in tools")
	default:
		parts = append(parts, "built-in: "+toolsText)
	}
	return strings.Join(parts, "; ")
}

// claudeBuiltinToolsCount is the settings summary's built-in tools part: all,
// none, or how many built-in tools the list names.
func claudeBuiltinToolsCount(tools []string, known bool) string {
	if !known || claudeEntriesAll(tools) {
		return "all"
	}
	if len(tools) == 0 {
		return "none"
	}
	if len(tools) == 1 {
		return "1 tool"
	}
	return fmt.Sprintf("%d tools", len(tools))
}

// claudeBuiltinRowPart is the new-agent row's built-in tools part: "all
// built-in", "none built-in", or "4 built-in".
func claudeBuiltinRowPart(tools []string, known bool) string {
	if !known || claudeEntriesAll(tools) {
		return "all built-in"
	}
	if len(tools) == 0 {
		return "none built-in"
	}
	return fmt.Sprintf("%d built-in", len(tools))
}

// claudeChoiceSourceDefault, claudeChoiceSourcePreset and
// claudeChoiceSourceRequest are the values ListClaudeToolsResponse's
// choice_source carries for a planned spawn.
const (
	claudeChoiceSourceDefault = "default"
	claudeChoiceSourcePreset  = "preset"
	claudeChoiceSourceRequest = "request"
)

// claudeToolsChoiceText is the new-agent row's text for a pair of lists: the
// servers, then the built-in tools.
func claudeToolsChoiceText(servers []string, serversKnown bool, tools []string, toolsKnown bool) string {
	return claudeServersSummary(servers, serversKnown) + ", " + claudeBuiltinRowPart(tools, toolsKnown)
}

// claudeToolsRowSummary is the new-agent row's one-line value for a
// choice_only answer: where the choice came from (Default or Preset, none for
// the operator's own), then the servers and the built-in tools.
func claudeToolsRowSummary(resp *rafikiv1.ListClaudeToolsResponse) string {
	prefix := ""
	switch resp.GetChoiceSource() {
	case claudeChoiceSourceDefault:
		prefix = "Default: "
	case claudeChoiceSourcePreset:
		prefix = "Preset: "
	}
	return prefix + claudeToolsChoiceText(resp.GetChosenMcpServers().GetItems(), resp.GetChosenMcpServers() != nil,
		resp.GetChosenTools().GetItems(), resp.GetChosenTools() != nil)
}
