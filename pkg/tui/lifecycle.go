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
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactfork"
	"go.graveland.dev/rafiki/pkg/executors"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/tui/rail"
)

// lifecycleTimeout bounds a spawn/kill/close RPC.
//
// Generous compared with the cockpit's other calls because a kill is not a
// query: Controller.Kill waits for the child to actually die, and the daemon's
// own shutdown timeout can be minutes. A deadline shorter than the daemon's
// would report a failure for a kill that then succeeds, which is the one
// outcome worse than a slow one.
const lifecycleTimeout = 3 * time.Minute

// compactForkTimeout bounds a compacting fork: several RPCs and one slow
// summary call on a conversation that is by definition near its model's
// window. It must EXCEED compactfork's own default wait (20m) so that wait's
// deadline is what fires, naming the step, rather than a bare context deadline
// here that names nothing.
const compactForkTimeout = 25 * time.Minute

// forceShutdown is the shutdown grace a FORCED kill allows before the daemon
// escalates to SIGKILL. One millisecond rather than zero: zero means "use the
// daemon's default" on this wire (KillRequest omits the field when unset), so
// it would ask for the polite kill the user just pressed a key to escape.
const forceShutdown = time.Millisecond

// statusShuttingDown is protocol.StatusShuttingDown's wire value. Spelled out
// rather than imported for the same reason rail.LiveStatuses spells its
// statuses out: this package renders status strings it receives over the wire
// and does not otherwise depend on the daemon's types.
const statusShuttingDown = "shutting_down"

// providerKeysMapFromProto maps a wire ProviderKeys message onto the tri-state
// map: an absent message is nil, a present one is non-nil even when empty.
func providerKeysMapFromProto(m *rafikiv1.ProviderKeys) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m.GetKeys()))
	for provider, name := range m.GetKeys() {
		out[provider] = name
	}
	return out
}

type spawnedMsg struct {
	childID string
	err     error
	// warnings are the daemon's non-fatal spawn diagnostics (an unbound
	// selector, no home executor resolved, a home not connected). They ride the
	// status line, never the form's error field: the child exists and is usable.
	warnings []string
	// switchSource, when set, marks this spawn as a model SWITCH's first step:
	// the follow-up closes that child and renames childID into its name.
	switchSource string
	// sourceName/sourceRouting carry what the switch follow-up needs, read
	// from the source BEFORE it closes (the rename target, and the routing
	// spec to replay onto the new child).
	sourceName    string
	sourceRouting string
}

// withWarnings appends the daemon's spawn warnings to a status line, as ONE
// line: the first warning, then a count of the rest so a long list cannot push
// the rail's notice out of the pane. No warnings leaves the notice untouched.
func withWarnings(notice string, warnings []string) string {
	if len(warnings) == 0 {
		return notice
	}
	if len(warnings) == 1 {
		return notice + "; warning: " + warnings[0]
	}
	return fmt.Sprintf("%s; warning: %s (+%d more)", notice, warnings[0], len(warnings)-1)
}

type killedMsg struct {
	childID     string
	name        string
	forced      bool
	descendants int
	unconfirmed []string
	// keptTarget is set when only the subagents were stopped and childID was
	// left running.
	keptTarget bool
	err        error
}

type resumedMsg struct {
	childID string
	name    string
	err     error
	// resend is the message that was refused while the child was exited, sent
	// once the resume lands. Nil for a plain `r` resume.
	resend *resumeAsk
}

type closedMsg struct {
	childID string
	name    string
	// descendants are the rows a cascading close took with childID, deepest
	// first.
	descendants []string
	unconfirmed []string
	// keptTarget is set when only subagents were closed and childID stays.
	keptTarget bool
	// exitedOnly marks a close that touched only already-exited descendants,
	// so an empty result can be worded as "no exited subagents to close".
	exitedOnly bool
	// kept are the subagents left alone because they are protected from close.
	kept []string
	err  error
}

// closedAllMsg is the outcome of `X`, the fleet-wide exited sweep.
type closedAllMsg struct {
	ids []string
	// kept are the exited agents left alone because they are protected.
	kept []string
	err  error
}

// endAsk is the question `x` poses when the agent it is about to end has
// subagents: take them along, end only this one, or end only them. It is modal
// to the rail: the next key answers it, and any key that is not an answer cancels.
type endAsk struct {
	id   string
	name string
	// verb is what the unanswered action would have been: stop, force kill or
	// close.
	verb string
	// kids counts every subagent beneath the target; liveKids and exitedKids
	// split that set. The exited count gates the close-only-the-exited answer,
	// and the live count decides whether the take-them-along answers are even
	// meaningful for a stop.
	kids       int
	liveKids   int
	exitedKids int
}

// closes reports whether the unanswered action is a close (as opposed to a
// stop or a force kill).
func (a *endAsk) closes() bool { return a.verb == "close" }

// resumeAsk is the question a refused send poses when its target has exited:
// resume it and deliver the message, or take the message back. It is modal like
// endAsk: the next key answers it, and any key but the affirmative declines.
type resumeAsk struct {
	childID string
	name    string
	// mode is the mode actually sent (the key's, or PROMPT when a slash
	// command overrode a steer), so the re-send is the same request against
	// the resumed child.
	mode   rafikiv1.SendMode
	text   string
	images []stagedAttachment
}

// compactAsk is the question a fork poses when the source's borrowed history
// no longer fits the model it is forking to. The answer is not a refusal: the
// history is compacted first, on the SOURCE's own model (the only one that can
// ingest it), in a visible intermediate child, and the real child forks from
// the compacted result.
//
// It is modal like endAsk — the next key answers it, any other key cancels —
// but unlike them it is raised BY the create form, which stays open behind the
// notice. That is why the params ride here: a cancel must leave every field
// exactly as the user left it, and the affirmative must spawn what the form
// would have spawned.
type compactAsk struct {
	// sourceChildID, sourceName and sourceModel describe the fork source.
	// sourceModel is what the INTERMEDIATE runs on: only the model that
	// already holds the history can compact it.
	sourceChildID string
	sourceName    string
	sourceModel   string
	// destModel is the model the fork will run on, and window its context
	// window; tokens is the source's prompt size, which did not fit it.
	destModel string
	tokens    int64
	window    int32
	// switchMode marks a model SWITCH: the fork's existing tail closes the
	// source and renames the new child into its place.
	switchMode bool
	// params is exactly what the form would have spawned.
	params spawnParams
}

type settingsOpenMsg struct {
	childID      string
	names        map[string]string
	providerKeys map[string]string
	homeExecutor string
	err          error
}

// openSettingsCmd fetches the executor id-to-machine-name map the settings
// form uses to prefill and complete executor ids. A listing failure still
// opens the form with raw ids; the handler reports the failure as a notice.
func (c *Cockpit) openSettingsCmd(childID string) tea.Cmd {
	kind := ""
	if node, ok := c.rail.Get(childID); ok {
		kind = node.Kind
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()
		var providerKeys map[string]string
		var homeExecutor string
		if got, gerr := c.client.GetChild(ctx,
			connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID})); gerr == nil {
			providerKeys = providerKeysMapFromProto(got.Msg.GetChild().GetProviderKeys())
			homeExecutor = got.Msg.GetChild().GetLabels()["rafiki/home-executor"]
		}
		resp, err := c.client.ListExecutors(ctx,
			connect.NewRequest(&rafikiv1.ListExecutorsRequest{Kind: kind}))
		if err != nil {
			return settingsOpenMsg{childID: childID, providerKeys: providerKeys, homeExecutor: homeExecutor, err: err}
		}
		names := make(map[string]string, len(resp.Msg.GetRows()))
		for _, r := range resp.Msg.GetRows() {
			name := r.GetMachine()
			if name == "" {
				name = r.GetId()
			}
			names[r.GetId()] = name
		}
		return settingsOpenMsg{childID: childID, names: names, providerKeys: providerKeys, homeExecutor: homeExecutor}
	}
}

// applySettingsOpen builds the settings form from the freshly listed executor
// names. A native subagent has no settings of its own and only notices.
func (c *Cockpit) applySettingsOpen(m settingsOpenMsg) tea.Cmd {
	node, ok := c.rail.Get(m.childID)
	if !ok {
		return nil
	}
	if node.Native {
		c.setNotice("settings belong to the parent agent")
		return nil
	}
	if m.err != nil {
		c.setNotice("could not list executors; showing ids")
	}
	name := node.Name
	if name == "" {
		name = m.childID
	}
	f := newSettingsForm(m.childID, name, node, m.names, m.providerKeys)
	// The home executor label is the exact machine the child's listing runs
	// on; the form's executor-set fallback stands in when it is absent.
	if m.homeExecutor != "" {
		if resolved := m.names[m.homeExecutor]; resolved != "" {
			f.machine = resolved
		} else {
			f.machine = m.homeExecutor
		}
	}
	c.settingsForm = f
	return textinput.Blink
}

type settingsSetMsg struct {
	origin *settingsForm
	// originPane, when set, is the claude tool checklist that issued the write.
	// Its error is shown there and its success closes it.
	originPane *claudeToolsPane
	// originAgentPane is the agent tool checklist that issued the write, with
	// the same error and close handling as originPane.
	originAgentPane *agentToolsPane
	childID         string
	name            string
	change          settingsChange
	result          protocol.SettingsResult
	settingsErr     error
	routingErr      error
}

// setSettingsCmd sends the changed rows: first SetSettings for executors,
// secrets, notify and/or context warning, then the existing SetRouting for a
// non-empty routing delta. A failed SetSettings skips routing, and the message
// says so.
func (c *Cockpit) setSettingsCmd(origin *settingsForm, childID, name string, change settingsChange) tea.Cmd {
	return c.setSettingsCmdFrom(origin, nil, nil, childID, name, change)
}

// setClaudeToolsCmd sends a claude tool checklist save: SetSettings with only
// the lists the checklist changed, then the same result handling the settings
// form uses.
func (c *Cockpit) setClaudeToolsCmd(pane *claudeToolsPane, change settingsChange) tea.Cmd {
	return c.setSettingsCmdFrom(nil, pane, nil, pane.childID, pane.childName, change)
}

// setAgentToolsCmd sends an agent tool checklist save: SetSettings with only
// the sections the checklist changed.
func (c *Cockpit) setAgentToolsCmd(pane *agentToolsPane, change settingsChange) tea.Cmd {
	return c.setSettingsCmdFrom(nil, nil, pane, pane.childID, pane.childName, change)
}

func (c *Cockpit) setSettingsCmdFrom(origin *settingsForm, originPane *claudeToolsPane, originAgentPane *agentToolsPane, childID, name string, change settingsChange) tea.Cmd {
	return func() tea.Msg {
		msg := settingsSetMsg{origin: origin, originPane: originPane, originAgentPane: originAgentPane,
			childID: childID, name: name, change: change}
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		if change.executors != nil || change.secrets != nil || change.notify != nil || change.contextWarning != nil || change.providerKeys != nil || change.claudeMCPServers != nil || change.claudeTools != nil || change.agentTools != nil || change.agentMCPServers != nil || change.agentSkills != nil {
			req := &rafikiv1.SetSettingsRequest{ChildId: childID}
			if change.executors != nil {
				req.Executors = &rafikiv1.StringList{Items: append([]string{}, (*change.executors)...)}
			}
			if change.secrets != nil {
				req.Secrets = &rafikiv1.StringList{Items: append([]string{}, (*change.secrets)...)}
			}
			if change.notify != nil {
				n := *change.notify
				req.Notify = &n
			}
			if change.contextWarning != nil {
				cw := *change.contextWarning
				req.ContextWarning = &cw
			}
			if change.providerKeys != nil {
				keys := make(map[string]string, len(*change.providerKeys))
				for provider, name := range *change.providerKeys {
					keys[provider] = name
				}
				req.ProviderKeys = &rafikiv1.ProviderKeys{Keys: keys}
			}
			if change.claudeMCPServers != nil {
				req.ClaudeMcpServers = &rafikiv1.StringList{Items: append([]string{}, (*change.claudeMCPServers)...)}
			}
			if change.claudeTools != nil {
				req.ClaudeTools = &rafikiv1.StringList{Items: append([]string{}, (*change.claudeTools)...)}
			}
			if change.agentTools != nil {
				req.Tools = &rafikiv1.StringList{Items: append([]string{}, (*change.agentTools)...)}
			}
			if change.agentMCPServers != nil {
				req.McpServers = &rafikiv1.StringList{Items: append([]string{}, (*change.agentMCPServers)...)}
			}
			if change.agentSkills != nil {
				req.Skills = &rafikiv1.StringList{Items: append([]string{}, (*change.agentSkills)...)}
			}
			resp, err := c.client.SetSettings(ctx, connect.NewRequest(req))
			if err != nil {
				msg.settingsErr = err
			} else {
				sr := resp.Msg
				if sr.Executors != nil {
					items := append([]string{}, sr.Executors.GetItems()...)
					msg.result.Executors = &items
				}
				if sr.Secrets != nil {
					items := append([]string{}, sr.Secrets.GetItems()...)
					msg.result.Secrets = &items
				}
				if sr.Notify != nil {
					n := sr.GetNotify()
					msg.result.Notify = &n
				}
				if sr.ContextWarning != nil {
					cw := sr.GetContextWarning()
					msg.result.ContextWarning = &cw
				}
				if sr.ProviderKeys != nil {
					keys := providerKeysMapFromProto(sr.GetProviderKeys())
					msg.result.ProviderKeys = &keys
				}
				if sr.ClaudeMcpServers != nil {
					items := append([]string{}, sr.ClaudeMcpServers.GetItems()...)
					msg.result.ClaudeMCPServers = &items
				}
				if sr.ClaudeTools != nil {
					items := append([]string{}, sr.ClaudeTools.GetItems()...)
					msg.result.ClaudeTools = &items
				}
				if sr.Tools != nil {
					items := append([]string{}, sr.Tools.GetItems()...)
					msg.result.ToolSet = &items
				}
				if sr.McpServers != nil {
					items := append([]string{}, sr.McpServers.GetItems()...)
					msg.result.MCPServerSet = &items
				}
				if sr.Skills != nil {
					items := append([]string{}, sr.Skills.GetItems()...)
					msg.result.SkillSet = &items
				}
				msg.result.Warnings = append([]string{}, sr.GetWarnings()...)
			}
		}

		if change.routing != "" && msg.settingsErr == nil {
			_, err := c.client.SetRouting(ctx, connect.NewRequest(&rafikiv1.SetRoutingRequest{
				ChildId: childID,
				Delta:   change.routing,
			}))
			if err != nil {
				msg.routingErr = err
			}
		}
		return msg
	}
}

// applySettingsSet patches the rail from the response's stored values, closes
// the form on full success, and on either failure keeps the form open with the
// landed rows adopted so a retry sends only what did not land.
func (c *Cockpit) applySettingsSet(m settingsSetMsg) {
	settingsSent := m.change.executors != nil || m.change.secrets != nil || m.change.notify != nil || m.change.contextWarning != nil || m.change.providerKeys != nil || m.change.claudeMCPServers != nil || m.change.claudeTools != nil || m.change.agentTools != nil || m.change.agentMCPServers != nil || m.change.agentSkills != nil
	routingSent := m.change.routing != ""

	if settingsSent && m.settingsErr == nil {
		c.rail.SetSettings(m.childID, m.result.Executors, m.result.Secrets, m.result.Notify, m.result.ContextWarning)
		c.rail.SetClaudeTools(m.childID, m.result.ClaudeMCPServers, m.result.ClaudeTools)
		if m.origin != nil {
			m.origin.adoptSettingsResult(m.result)
		}
		// A checklist save over an open settings form keeps that form's
		// summaries in step with what was stored.
		if (m.originPane != nil || m.originAgentPane != nil) && c.settingsForm != nil && c.settingsForm.childID == m.childID {
			c.settingsForm.adoptSettingsResult(m.result)
		}
	}

	if m.settingsErr == nil && m.routingErr == nil {
		if c.settingsForm == m.origin {
			c.settingsForm = nil
		}
		if m.originPane != nil && c.claudeTools == m.originPane {
			c.claudeTools = nil
		}
		if m.originAgentPane != nil && c.agentTools == m.originAgentPane {
			c.agentTools = nil
		}
		if len(m.result.Warnings) > 0 {
			// The stored change applies later (a running agent's tasks or turn,
			// or a frame that could not be sent); say so in the notice the form
			// and the checklist both show.
			c.setNotice("settings updated for " + m.name + "; " + strings.Join(m.result.Warnings, "; "))
		} else {
			c.setNotice("settings updated for " + m.name)
		}
		return
	}

	if m.origin != nil {
		m.origin.busy = false
		if m.settingsErr != nil {
			m.origin.err = trimRPCError(m.settingsErr)
		} else if m.routingErr != nil {
			m.origin.err = trimRPCError(m.routingErr)
		}
	}
	if m.originPane != nil {
		m.originPane.busy = false
		m.originPane.confirm = false
		if m.settingsErr != nil {
			m.originPane.err = trimRPCError(m.settingsErr)
		} else if m.routingErr != nil {
			m.originPane.err = trimRPCError(m.routingErr)
		}
	}
	if m.originAgentPane != nil {
		m.originAgentPane.busy = false
		m.originAgentPane.confirm = false
		if m.settingsErr != nil {
			m.originAgentPane.err = trimRPCError(m.settingsErr)
		} else if m.routingErr != nil {
			m.originAgentPane.err = trimRPCError(m.routingErr)
		}
	}

	var parts []string
	if settingsSent {
		failed := "executors/secrets/notify/context warning/provider keys failed: "
		applied := "executors/secrets/notify/context warning/provider keys applied"
		if m.originPane != nil {
			failed = "Claude tools failed: "
			applied = "Claude tools applied"
		}
		if m.originAgentPane != nil {
			failed = "tools failed: "
			applied = "tools applied"
		}
		if m.settingsErr != nil {
			parts = append(parts, failed+trimRPCError(m.settingsErr))
			if routingSent {
				parts = append(parts, "routing skipped")
			}
		} else {
			parts = append(parts, applied)
		}
	}
	if routingSent && m.settingsErr == nil && m.routingErr != nil {
		parts = append(parts, "routing failed: "+trimRPCError(m.routingErr))
	}
	c.setAlert("settings for " + m.name + ": " + strings.Join(parts, ", "))
}

type budgetSetMsg struct {
	origin  *budgetForm
	childID string
	name    string
	change  budgetChange
	err     error
}

// setBudgetCmd changes a child's budget with operator authority via the
// Connect SetBudget RPC. Only the fields the operator changed are sent; the
// daemon leaves an absent field as stored.
func (c *Cockpit) setBudgetCmd(origin *budgetForm, childID, name string, change budgetChange) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		req := &rafikiv1.SetBudgetRequest{ChildId: childID}
		if change.maxCost != nil {
			cost := *change.maxCost
			req.MaxCost = &cost
		}
		if change.maxChildren != nil {
			children := *change.maxChildren
			req.MaxChildren = &children
		}
		_, err := c.client.SetBudget(ctx, connect.NewRequest(req))
		return budgetSetMsg{origin: origin, childID: childID, name: name, change: change, err: err}
	}
}

// applyBudgetSet reports the outcome and, on success, updates the rail's
// displayed cap and dismisses the originating modal. Only the changed fields
// are applied: a children-only edit must not leave the rail showing a cost the
// daemon never rewrote.
func (c *Cockpit) applyBudgetSet(m budgetSetMsg) {
	if m.err != nil {
		c.setAlert("could not set budget for " + m.name + ": " + trimRPCError(m.err))
		if m.origin != nil {
			m.origin.busy = false
			m.origin.err = trimRPCError(m.err)
		}
		return
	}
	if m.change.maxCost != nil {
		c.rail.SetMaxCost(m.childID, *m.change.maxCost)
	}
	if m.change.maxChildren != nil {
		c.rail.SetMaxChildren(m.childID, int(*m.change.maxChildren))
	}
	if c.budgetForm == m.origin {
		c.budgetForm = nil
	}
	var notices []string
	if m.change.maxCost != nil {
		if *m.change.maxCost == 0 {
			notices = append(notices, "budget cleared for "+m.name)
		} else {
			notices = append(notices, "budget set for "+m.name)
		}
	}
	if m.change.maxChildren != nil {
		notices = append(notices, "live-agent cap set for "+m.name)
	}
	if len(notices) > 0 {
		c.setNotice(strings.Join(notices, "; "))
	}
}

// buildSpawnRequest turns the form's params into the wire request, applying
// the SAME kind-aware executor precedence the CLI's runCreate does (see
// docs/plans/2026-09-06-executor-selection-design.md §5): an explicit
// executor field always wins; otherwise the selector applies -- but WHICH
// selector applies depends on what c.executorSelector is. The session
// executor's selector (executorSelectorFromFlag false) is fundi-only by
// construction: it never advertises LaunchKinds, so pinning a
// launch-required kind to this machine would force a spawn the daemon must
// refuse. A declared --executor-selector (executorSelectorFromFlag true) is
// a policy that applies to every kind, exactly as the CLI's flag branch
// honors it. With neither, a launch-required kind gets NEITHER ExecutorRef
// nor ExecutorSelector -- letting the daemon's chooseLaunchExecutor
// auto-resolve is strictly better than forcing a wrong machine. fundi keeps
// its historical default: the session executor stood up for this cockpit,
// when there was one.
func (c *Cockpit) buildSpawnRequest(p spawnParams) *rafikiv1.SpawnRequest {
	// McpServers is the caller's declared server set (preset or profile),
	// carried through the form unchanged: the form has no row for it, so
	// leaving it off the wire would hand the spawn ALL servers instead of the
	// narrowed set the caller resolved. A fork leaves it off: the daemon
	// carries the source's server set onto the fork, and a profile-derived set
	// would count as the caller stating that choice and drop it (the same rule
	// the provider keys below follow).
	var mcpServers *rafikiv1.StringList
	if p.forkFrom == nil {
		mcpServers = stringList(p.mcpServers)
	}
	req := &rafikiv1.SpawnRequest{
		Cwd:     p.cwd,
		Name:    p.name,
		Kind:    p.kind,
		Model:   p.model,
		MaxCost: p.maxCost,
		Preset:  p.preset,
		// Home was resolved in Update and sealed into p (see spawnParams.home);
		// nothing here reads the executor cache, because this runs inside a
		// tea.Cmd closure and Update writes that cache concurrently.
		HomeExecutor: p.home,
		// WorkspaceTools rides for a claude child only, and carries the row's
		// value VERBATIM — "native" and "rafiki" as well as the row's default,
		// which sends "". On the wire "" is a DECLARATION ("the daemon's
		// default"), so folding the row into a native pin would spawn a child on
		// the built-ins where executor-routed tools were available, and a preset
		// could not have said otherwise. params() leaves it empty for every other
		// kind.
		WorkspaceTools: p.workspaceTools,
		// Secrets is TRI-STATE and the wrapper is what carries it: nil is
		// absent (inherit), a present empty list is none. See secretList.
		Secrets:    secretList(p.secrets),
		McpServers: mcpServers,
	}
	// ProviderKeys rides only when the form's key row named one: nil stays
	// absent, so the daemon's parent, source, preset, default and central
	// rules apply. A fork or switch carries the same explicit row entry and
	// never a profile or preset selection merged in from outside the form.
	if p.providerKeys != nil {
		keys := make(map[string]string, len(p.providerKeys))
		for provider, name := range p.providerKeys {
			keys[provider] = name
		}
		req.ProviderKeys = &rafikiv1.ProviderKeys{Keys: keys}
	}
	if p.forkFrom != nil {
		req.ForkFrom = &rafikiv1.SpawnRequest_ForkFrom{
			ChildId: p.forkFrom.ChildID,
			Cursor:  p.forkFrom.Cursor,
		}
		// A fork that targets claude carries the source rail row's own tool
		// selection, the same rule the switch path applies from the fresh
		// ChildSummary: the source's lists are this form's baseline, so a
		// choice the operator made outranks them and an untouched form keeps
		// them. A fork to any other kind leaves both fields out.
		if p.kind == protocol.KindClaude {
			if src, ok := c.rail.Get(p.forkFrom.ChildID); ok {
				fromClaude := src.Kind == protocol.KindClaude
				req.ClaudeMcpServers = claudeCarriedStringList(src.ClaudeMCPServers, src.ClaudeMCPServersKnown, fromClaude)
				req.ClaudeTools = claudeCarriedStringList(src.ClaudeTools, src.ClaudeToolsKnown, fromClaude)
			}
		}
	}
	applyClaudeToolsChoice(req, p)
	switch {
	case p.executor != "":
		req.ExecutorRef = p.executor
	case p.kind == protocol.KindFundi || c.executorSelectorFromFlag:
		req.ExecutorSelector = c.executorSelector
	}
	return req
}

// applyClaudeToolsChoice puts the form's own choice of Claude Code's own tools
// on a spawn request: each list the operator kept, which is one that differs
// from the daemon's baseline choice. A list the form did not keep stays
// whatever the request already held (a fork or switch carry, or nothing), and
// a non-claude spawn carries neither.
func applyClaudeToolsChoice(req *rafikiv1.SpawnRequest, p spawnParams) {
	if p.kind != protocol.KindClaude {
		req.ClaudeMcpServers = nil
		req.ClaudeTools = nil
		return
	}
	if p.claudeMCPServers != nil {
		req.ClaudeMcpServers = stringList(p.claudeMCPServers)
	}
	if p.claudeTools != nil {
		req.ClaudeTools = stringList(p.claudeTools)
	}
}

// sealHome resolves the home executor a spawn request will carry, and must be
// called from Update — p.home is what buildSpawnRequest puts on the wire.
//
// The rule is the CLI's: only a fundi child, only with the executor field
// blank, and only for a selector the CALLER declared. A session executor's
// selector already names exactly this machine, so the daemon resolves the same
// home from it and naming it here would add a value that could be wrong. A
// switch overrides this from the source's label (switchRequest), because a
// switch continues the same work on the same machine.
//
// This is where the cached rows are read, deliberately: resolvedHome consults
// c.executors, which applyExecutorsLoaded writes from the same goroutine.
func (c *Cockpit) sealHome(p spawnParams) spawnParams {
	if p.executor == "" && p.kind == protocol.KindFundi && c.executorSelectorFromFlag {
		p.home = c.resolvedHome(p.kind, c.executorSelector)
	}
	return p
}

// resolvedHome is this machine's executor name when the daemon's cached rows
// for kind list it eligible AND its labels satisfy selector; "" otherwise.
//
// Callers must be on the Update goroutine: it reads c.executors, which Update
// writes. It costs no round trip — only what fetchExecutorsCmd already
// fetched. The eligible flag alone is not enough: the daemon computes it for a
// SELECTORLESS spawn, so a machine can be eligible in general and still be
// outside this child's reachable set — and Spawn refuses an unreachable home
// outright.
func (c *Cockpit) resolvedHome(kind, selector string) string {
	if selector == "" {
		return ""
	}
	rows, loaded := c.executorsFor(kind)
	if !loaded {
		return ""
	}
	name, _, err := paths.MachineName()
	if err != nil || name == "" {
		return ""
	}
	sel, err := executors.ParseSelector(selector)
	if err != nil {
		return ""
	}
	for _, r := range rows {
		if r.GetMachine() == name && r.GetEligible() && sel.Matches(r.GetLabels()) {
			return name
		}
	}
	return ""
}

// spawnCmd creates a child and reports the id the daemon assigned.
//
// cwd is REQUIRED by the server (connectapi.Spawn answers InvalidArgument
// without it) and is not defaulted here: the form prefills it, so an empty one
// reaching this point is a bug worth surfacing rather than papering over.
func (c *Cockpit) spawnCmd(p spawnParams) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		resp, err := c.client.Spawn(ctx, connect.NewRequest(c.buildSpawnRequest(p)))
		if err != nil {
			return spawnedMsg{err: err}
		}
		return spawnedMsg{childID: resp.Msg.GetChildId(), warnings: resp.Msg.GetWarnings()}
	}
}

// switchRequest reads the child a model switch replaces and returns the spawn
// request its fork needs, plus the source itself for the finish step's rename
// target and routing replay.
//
// Everything read here must be read BEFORE the source closes, which is why it
// is one function rather than fields on the form: a switch and a COMPACTING
// switch issue the same read, and both must describe the source identically or
// the compacted continuation would land with a different cwd, parent or label
// set than a plain switch of the same child.
func (c *Cockpit) switchRequest(ctx context.Context, p spawnParams) (*rafikiv1.SpawnRequest, *rafikiv1.ChildSummary, error) {
	get, err := c.client.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: p.switchSource}))
	if err != nil {
		return nil, nil, err
	}
	src := get.Msg.GetChild()
	// A sandboxed source must not switch: the sandbox block cannot be
	// carried (ChildSummary does not expose it), so the continuation would
	// land unconfined on the default executor.
	if src.GetLabels()["rafiki/sandbox"] == "1" {
		return nil, nil, fmt.Errorf("%s runs in a sandbox and a switch cannot carry the sandbox; fork it by hand instead", p.switchSource)
	}

	req := c.buildSpawnRequest(p)
	// A claude-to-claude fork or switch is the same conversation, so it keeps
	// the source's own tool selection; a destination of another kind has no
	// such setting and leaves both fields out. The form's own choice goes back
	// on top: a kept list outranks the source's, and an untouched or d-cleared
	// form leaves the source's lists.
	carryClaudeToolSelection(req, p.kind, src)
	applyClaudeToolsChoice(req, p)
	// A switch's fork spawns UNNAMED: the source holds the name until its close
	// lands, and the finish step renames the fork into it. A clone keeps the
	// form's name, since the source stays.
	if !p.keepSource {
		req.CarrySchedulesFrom = p.switchSource
		req.AdoptChildrenFrom = p.switchSource
		req.Name = ""
	}
	// A switch is "same conversation, new model": the source's parent wins
	// over the form's. A parented source STAYS parented — dropping the parent
	// would move the switch out of the coordinator's lineage and rename it
	// against the wrong sibling set. The cwd and cap come from the form, which
	// opened prefilled with the source's.
	// ParentLabel reads the rafiki/parent label, the same one Rename and the
	// lineage reads use.
	if parent, ok := childstore.ParentLabel(src.GetLabels()); ok {
		req.ParentChildId = parent
	}
	// The source's preset re-resolves: its allowlists and prompt are part
	// of "the same conversation"; its model loses to the switch's model.
	// The preset's kind may differ from the fork's (a claude source switched to
	// a non-Anthropic model forks as fundi), so the override tells the daemon
	// the fork's kind wins and the preset contributes what that kind honours.
	if pname := src.GetLabels()["rafiki/preset"]; pname != "" {
		req.Preset = pname
		req.PresetKindOverride = true
	}
	// A switch continues the same work on the same machine, so the fork keeps
	// the source's home: cwd and CLAUDE.md only exist there. This is set
	// UNCONDITIONALLY, including to "" for an unlabelled source, so it also
	// clears any home the form's own rule inferred — the CLI switch leaves an
	// unlabelled source's home to the daemon, and the two faces must agree.
	//
	// It is sent verbatim even when this cockpit's own executor set cannot reach
	// it (a cross-machine switch): the daemon's refusal names the executor,
	// which is the loud, correct outcome. Silently dropping a carried home to
	// dodge that refusal would put the continuation on the wrong machine's cwd
	// without a word.
	req.HomeExecutor = src.GetLabels()["rafiki/home-executor"]
	labels := map[string]string{}
	for k, v := range src.GetLabels() {
		// Only USER labels carry over: rafiki/ and fundi/ are daemon
		// namespaces, and "owner" is reserved outright (it feeds executor
		// admission selectors) — spawning with any of them is refused.
		if strings.HasPrefix(k, "rafiki/") || strings.HasPrefix(k, "fundi/") || k == "owner" {
			continue
		}
		labels[k] = v
	}
	req.Labels = labels
	return req, src, nil
}

// claudeCarriedStringList maps a source's tri-state stored list onto the wire
// for a claude destination. A known empty list stays present empty and a list
// is copied. Unknown is absent, except on a claude source: NULL on a claude
// row means everything Claude Code loads, while an absent spawn field means
// the daemon's default, so carrying nothing would shrink a pre-0115 child to
// the defaults; it is carried as all instead.
func claudeCarriedStringList(list []string, known, fromClaude bool) *rafikiv1.StringList {
	if !known {
		if fromClaude {
			return &rafikiv1.StringList{Items: []string{"all"}}
		}
		return nil
	}
	return &rafikiv1.StringList{Items: append([]string{}, list...)}
}

// carryClaudeToolSelection copies a claude source's stored tool selection onto
// a spawn request for a claude destination. A present empty list stays empty
// and a list is copied; a list absent on a claude source is carried as all,
// because NULL on the row means everything. Another destination kind leaves
// both fields unset.
func carryClaudeToolSelection(req *rafikiv1.SpawnRequest, kind string, src *rafikiv1.ChildSummary) {
	req.ClaudeMcpServers = nil
	req.ClaudeTools = nil
	if kind != protocol.KindClaude || src == nil {
		return
	}
	fromClaude := src.GetKind() == protocol.KindClaude
	req.ClaudeMcpServers = claudeCarriedStringList(src.GetClaudeMcpServers().GetItems(), src.GetClaudeMcpServers() != nil, fromClaude)
	req.ClaudeTools = claudeCarriedStringList(src.GetClaudeTools().GetItems(), src.GetClaudeTools() != nil, fromClaude)
}

// switchSpawnCmd is a model switch's FIRST step: read the source child (its
// name, labels and routing spec — everything the follow-up needs that must be
// read BEFORE the source closes), then spawn the fork the form described with
// the source's user labels carried over.
//
// One goroutine, two RPCs, one message: the form's busy state spans both, and
// applySpawned takes the switch follow-up from here.
func (c *Cockpit) switchSpawnCmd(p spawnParams) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		req, src, err := c.switchRequest(ctx, p)
		if err != nil {
			return spawnedMsg{err: err, switchSource: p.switchSource}
		}
		resp, err := c.client.Spawn(ctx, connect.NewRequest(req))
		if err != nil {
			return spawnedMsg{err: err, switchSource: p.switchSource}
		}
		return spawnedMsg{
			childID:       resp.Msg.GetChildId(),
			warnings:      resp.Msg.GetWarnings(),
			switchSource:  p.tailSource(),
			sourceName:    src.GetName(),
			sourceRouting: src.GetRouting(),
		}
	}
}

// compactForkCmd runs a compacting fork and reports it as an ordinary spawn,
// so the SAME applySpawned path finishes it: nothing here closes or renames
// anything — for a switch that is switchFinishCmd's job, and for a plain fork
// there is no tail at all.
//
// compactfork.Run owns the composition (spawn the intermediate on the source's
// model, compact it, fork from the compacted result, close the intermediate).
// Its Progress lines are not shown: the helper child is an ordinary row in the
// rail, so the work is already visible where an operator looks for it, and a
// notice stream here would fight the cockpit's one-line status.
func (c *Cockpit) compactForkCmd(p spawnParams, sourceModel string, destWindow int32) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), compactForkTimeout)
		defer cancel()

		req := c.buildSpawnRequest(p)
		var sourceName, sourceRouting string
		if p.switchSource != "" {
			// The switch tail needs what only the source can say, read before
			// it closes — the same read, and the same refusal, as a plain
			// switch's first step.
			var src *rafikiv1.ChildSummary
			var err error
			req, src, err = c.switchRequest(ctx, p)
			if err != nil {
				return spawnedMsg{err: err, switchSource: p.switchSource}
			}
			sourceName, sourceRouting = src.GetName(), src.GetRouting()
		}
		var warnings []string
		fork, err := compactfork.Run(ctx, c.client, req, compactfork.Options{
			SourceModel: sourceModel,
			DestWindow:  destWindow,
			Warn:        func(s string) { warnings = append(warnings, s) },
		})
		if err != nil {
			return spawnedMsg{err: err, switchSource: p.switchSource, warnings: warnings}
		}
		return spawnedMsg{
			childID:       fork,
			warnings:      warnings,
			switchSource:  p.tailSource(),
			sourceName:    sourceName,
			sourceRouting: sourceRouting,
		}
	}
}

// switchFinishCmd is a model switch's SECOND step, run only after the fork
// spawned: stop the source (Close refuses a live child), close it, rename the
// new child into the source's name, and replay the source's routing spec so
// an operator's provider pins survive the switch. The order is forced by the
// live-sibling name rule: the name is held until the close lands, so rename
// comes last. The source's subagents are left running — switching one child
// must not close a tree (a deliberate --descendants choice exists on the CLI
// verb only).
//
// A failure stops the chain and names the step; both conversations exist.
// Nothing here is re-runnable by repeating the SWITCH — that would spawn a
// second fork — but each remaining step is a single RPC the notice names.
//
// warnings are the spawn's, passed through so the notice this step ends on
// still names them: the finish notice is the last one the operator sees.
func (c *Cockpit) switchFinishCmd(source, newID, name, routing string, warnings []string) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		if err := compactfork.Unprotect(ctx, c.client, source); err != nil {
			return switchedMsg{source: source, newID: newID, warnings: warnings, err: err}
		}
		// Close refuses a child that is not exited, so the source is stopped
		// first; "already exited" is the ordinary case for a switched child
		// and is tolerated, exactly as the cockpit's own end-agent path does.
		_, err := c.client.Kill(ctx, connect.NewRequest(&rafikiv1.KillRequest{
			ChildId: source,
			Scope:   rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_ONLY,
		}))
		if rpcreason.Reason(err) == protocol.ErrExitedStopUnconfirmed {
			warnings = append([]string{stopUnconfirmedWarning([]string{source})}, warnings...)
		} else if err != nil && rpcreason.Reason(err) != protocol.ErrChildExited {
			return switchedMsg{source: source, newID: newID, warnings: warnings, err: fmt.Errorf("stop %s: %w", source, err)}
		}
		if _, err := c.client.Close(ctx, connect.NewRequest(&rafikiv1.CloseRequest{
			ChildId: source,
			Scope:   rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_ONLY,
		})); err != nil {
			return switchedMsg{source: source, newID: newID, warnings: warnings, err: fmt.Errorf("close %s: %w", source, err)}
		}
		if name != "" {
			if _, err := c.client.Rename(ctx, connect.NewRequest(&rafikiv1.RenameRequest{
				ChildId: newID,
				Name:    name,
			})); err != nil {
				return switchedMsg{source: source, newID: newID, warnings: warnings, err: fmt.Errorf("rename %s: %w", newID, err)}
			}
		}
		if routing != "" {
			if _, err := c.client.SetRouting(ctx, connect.NewRequest(&rafikiv1.SetRoutingRequest{
				ChildId: newID,
				Delta:   routing,
			})); err != nil {
				return switchedMsg{source: source, newID: newID, name: name, warnings: warnings, err: fmt.Errorf("routing %s: %w", newID, err)}
			}
		}
		return switchedMsg{source: source, newID: newID, name: name, warnings: warnings}
	}
}

// switchedMsg reports a model switch's second step.
type switchedMsg struct {
	source string
	newID  string
	name   string
	err    error
	// warnings are the SPAWN's non-fatal diagnostics, carried through the
	// finish step so applySwitched can put them on the same line it writes.
	// Without them the finish notice overwrote the spawn notice milliseconds
	// after it appeared, which is not surfacing anything.
	warnings []string
}

// killCmd ends a child. force asks the daemon to escalate immediately instead
// of waiting out its shutdown grace.
func (c *Cockpit) killCmd(childID, name string, force bool, scope rafikiv1.DescendantScope) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		req := &rafikiv1.KillRequest{ChildId: childID, Scope: scope, IncludeDescendants: legacyInclude(scope)}
		if force {
			req.ShutdownTimeout = durationpb.New(forceShutdown)
		}
		resp, err := c.client.Kill(ctx, connect.NewRequest(req))
		if err != nil {
			return killedMsg{childID: childID, name: name, forced: force, err: err}
		}
		return killedMsg{
			childID: childID, name: name, forced: force,
			descendants: len(resp.Msg.GetDescendantIds()),
			unconfirmed: resp.Msg.GetStopUnconfirmedIds(),
			keptTarget:  scope == rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY,
		}
	}
}

// resumeCmd restarts an exited child.
func (c *Cockpit) resumeCmd(childID, name string) tea.Cmd {
	return c.resumeThenSend(childID, name, nil)
}

// resumeThenSend restarts an exited child and hands resend, when set, back on
// the outcome so applyResumed can deliver it or return it to the input.
func (c *Cockpit) resumeThenSend(childID, name string, resend *resumeAsk) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		_, err := c.client.Resume(ctx, connect.NewRequest(&rafikiv1.ResumeRequest{ChildId: childID}))
		return resumedMsg{childID: childID, name: name, err: err, resend: resend}
	}
}

// resumeAskKey is the answer that resumes; every other key declines.
const resumeAskKey = "y"

// askToResume opens the resume question when msg is a message refused because
// its target had exited, and reports whether it did. An abort has nothing to
// deliver, so it never asks.
func (c *Cockpit) askToResume(msg sendFailedMsg) bool {
	if msg.mode == rafikiv1.SendMode_SEND_MODE_ABORT ||
		rpcreason.Reason(msg.err) != protocol.ErrChildExited ||
		(strings.TrimSpace(msg.text) == "" && len(msg.images) == 0) {
		return false
	}
	name := msg.childID
	if n, ok := c.rail.Get(msg.childID); ok && n.Name != "" {
		name = n.Name
	}
	c.resumeAsk = &resumeAsk{
		childID: msg.childID, name: name,
		mode: msg.mode, text: msg.text, images: msg.images,
	}
	c.notice = ""
	return true
}

// answerResumeAsk consumes the key that answers the pending resumeAsk.
func (c *Cockpit) answerResumeAsk(key string) tea.Cmd {
	ask := c.resumeAsk
	c.resumeAsk = nil
	if key == resumeAskKey {
		c.setNotice("resuming " + ask.name + "…")
		return c.resumeThenSend(ask.childID, ask.name, ask)
	}
	c.restoreDraft(ask)
	c.setNotice("kept as a draft")
	return nil
}

// restoreDraft puts a refused message back in the input pane. Anything typed
// since the send stays, after the draft, so nothing is overwritten.
func (c *Cockpit) restoreDraft(ask *resumeAsk) {
	text := ask.text
	if cur := c.ta.Value(); cur != "" {
		text += "\n" + cur
	}
	c.ta.SetValue(text)
	c.attachments = append(ask.images, c.attachments...)
}

// resumeSelected implements `r` on the agents pane. Only an exited row can be
// resumed; anything else gets a notice rather than a daemon round trip.
func (c *Cockpit) resumeSelected() tea.Cmd {
	node, ok := c.rail.Get(c.selected)
	if !ok {
		return nil
	}
	name := node.Name
	if name == "" {
		name = node.ChildID
	}
	if !node.Exited {
		c.setNotice(name + " is not exited")
		return nil
	}
	c.setNotice("resuming " + name + "…")
	return c.resumeCmd(node.ChildID, name)
}

// applyResumed reports the outcome of a resume. The row flips back to live on
// the child's own agent_status event; the re-seed covers a missed one.
func (c *Cockpit) applyResumed(m resumedMsg) tea.Cmd {
	if m.err != nil {
		c.setAlert("could not resume " + m.name + ": " + trimRPCError(m.err))
		if m.resend != nil {
			c.restoreDraft(m.resend)
		}
		return nil
	}
	c.setNotice("resumed " + m.name)
	c.reseeding = true
	reseed := c.maybeReseed(nil)
	if m.resend == nil {
		return reseed
	}
	return tea.Batch(reseed, c.sendTo(m.resend.childID, m.resend.mode, m.resend.text, m.resend.images))
}

// closeCmd finalizes an exited child: it leaves the daemon's store and can
// never be resumed again. The transcript survives -- nothing references
// conversations.child -- so this ends resumption, not history.
//
// With a scope that covers descendants, still-running subagents are stopped
// first (a close refuses a live child), and the target is stopped too if it is
// itself still up; an already-exited target is the common case and not an
// error. EXITED_DESCENDANTS_ONLY stops nothing: it closes what is already
// exited and leaves the rest.
func (c *Cockpit) closeCmd(childID, name string, scope rafikiv1.DescendantScope) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()

		var unconfirmed []string
		switch scope {
		case rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS,
			rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY:
			stop, err := c.client.Kill(ctx, connect.NewRequest(&rafikiv1.KillRequest{
				ChildId: childID, Scope: scope, IncludeDescendants: legacyInclude(scope),
			}))
			if rpcreason.Reason(err) == protocol.ErrExitedStopUnconfirmed {
				unconfirmed = append(unconfirmed, childID)
			} else if err == nil {
				unconfirmed = stop.Msg.GetStopUnconfirmedIds()
			} else if rpcreason.Reason(err) != protocol.ErrChildExited {
				return closedMsg{childID: childID, name: name, err: err}
			}
		}
		resp, err := c.client.Close(ctx, connect.NewRequest(&rafikiv1.CloseRequest{
			ChildId: childID, Scope: scope, IncludeDescendants: legacyInclude(scope),
		}))
		if err != nil {
			return closedMsg{childID: childID, name: name, err: err}
		}
		return closedMsg{
			childID: childID, name: name, descendants: resp.Msg.GetDescendantIds(), unconfirmed: unconfirmed,
			keptTarget: scope == rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY ||
				scope == rafikiv1.DescendantScope_DESCENDANT_SCOPE_EXITED_DESCENDANTS_ONLY,
			exitedOnly: scope == rafikiv1.DescendantScope_DESCENDANT_SCOPE_EXITED_DESCENDANTS_ONLY,
			kept:       resp.Msg.GetKeptDescendantIds(),
		}
	}
}

// confirmCloseAllExited raises the standing question for `X`: close every
// exited child in the daemon, whichever subtree it hangs under. It is bulk and
// irreversible, so it is confirmed exactly like a single end.
func (c *Cockpit) confirmCloseAllExited() tea.Cmd {
	prompt := "close every exited agent? their transcripts are kept"
	if n := c.protectedExited(); n > 0 {
		prompt = "close every exited agent but the " + strconv.Itoa(n) + " protected? their transcripts are kept"
	}
	c.confirmAsk = &confirmAsk{
		prompt:  prompt,
		confirm: c.keys.CloseAllExited,
		run:     c.closeAllExitedCmd,
	}
	c.notice = ""
	return nil
}

// closeAllExitedCmd finalizes every exited child via the daemon's
// CloseAllExited RPC. It never stops a running child: the daemon's sweep only
// closes rows that have already exited.
func (c *Cockpit) closeAllExitedCmd() tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()
		resp, err := c.client.CloseAllExited(ctx, connect.NewRequest(&rafikiv1.CloseAllExitedRequest{}))
		if err != nil {
			return closedAllMsg{err: err}
		}
		return closedAllMsg{ids: resp.Msg.GetChildIds(), kept: resp.Msg.GetKeptChildIds()}
	}
}

// applyClosedAll drops every row the sweep closed. As with a single close,
// nothing will ever publish about them again, so the rail forgets them here.
func (c *Cockpit) applyClosedAll(m closedAllMsg) tea.Cmd {
	if m.err != nil {
		c.setAlert("could not close exited agents: " + trimRPCError(m.err))
		return nil
	}
	if len(m.ids) == 0 {
		c.setNotice(keptNotice("no exited agents to close", len(m.kept)))
		return nil
	}
	cmds := make([]tea.Cmd, 0, len(m.ids)+1)
	for _, id := range m.ids {
		cmds = append(cmds, c.forgetChild(id))
	}
	cmds = append(cmds, c.refocus())
	c.setNotice(keptNotice("closed "+pluralAgents(len(m.ids)), len(m.kept)))
	return tea.Batch(cmds...)
}

// endSelected implements `x` on the agents pane: one key, three outcomes,
// each confirmed by a standing question.
//
// The outcome is chosen from the row's own state rather than from a mode the
// user has to hold in their head:
//
//   - exited            -> close (finalize; the transcript survives)
//   - shutting_down     -> kill, forced (it was already asked politely)
//   - anything else     -> kill, graceful (the daemon escalates on its own)
//
// The question captures the row's id, so the agent that gets ended is always
// the one the question named.
func (c *Cockpit) endSelected() tea.Cmd {
	id := c.selected
	if id == "" {
		return nil
	}
	node, ok := c.rail.Get(id)
	if !ok {
		return nil
	}
	name := node.Name
	if name == "" {
		name = id
	}

	verb := "stop"
	switch {
	case node.Exited && node.CloseProtected:
		c.setNotice(name + " is protected from close; l clears that")
		return nil
	case node.Exited:
		verb = "close"
	case node.Status == statusShuttingDown:
		verb = "force kill"
	}
	return c.askEnd(id, name, verb)
}

// askEnd poses the question for ending id. An agent with subagents gets the
// scope question straight away (it is itself the confirmation); anything else
// gets a plain yes/no. Both stay on screen until answered.
func (c *Cockpit) askEnd(id, name, verb string) tea.Cmd {
	kids := c.subagentIDs(id, false)
	if len(kids) > 0 {
		ask := &endAsk{id: id, name: name, verb: verb, kids: len(kids)}
		for _, kid := range kids {
			n, ok := c.rail.Get(kid)
			if ok && n.Exited {
				ask.exitedKids++
			} else {
				ask.liveKids++
			}
		}
		c.endAsk = ask
		c.notice = ""
		return nil
	}
	c.confirmAsk = &confirmAsk{
		prompt:  verb + " " + name + "?",
		confirm: c.keys.EndAgent,
		run: func() tea.Cmd {
			return c.dispatchEnd(id, name, verb, rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_ONLY)
		},
	}
	c.notice = ""
	return nil
}

const (
	endAskInclude = "a"
	endAskOnly    = "o"
	// endAskAgain is the key that raised the question. Pressed again it ends
	// the agent alone, as it does for an agent without subagents.
	endAskAgain  = "x"
	endAskKids   = "k"
	endAskExited = "e"
)

// legacyInclude is the include_descendants value that agrees with scope. It is
// sent alongside scope so a daemon that predates DescendantScope still does the
// right thing for the two scopes it understands; it cannot honour the others.
func legacyInclude(scope rafikiv1.DescendantScope) bool {
	return scope == rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS
}

// endAskPrompt words the question for ask. Every answer names its VERB, so
// "o = only ebsstor" can never leave the user guessing whether that stops or
// closes it. The take-them-along answers are offered only when there is
// something a stop could take (a live subagent) or when the action is itself a
// close; the exited-only answer is offered whenever there is an exited
// subagent, whatever the target's own verb, because closing what has already
// exited is a decision independent of whether the target itself is stopped or
// closed.
func endAskPrompt(ask *endAsk) string {
	takeThem := ask.closes() || ask.liveKids > 0
	var answers []string
	if takeThem {
		answers = append(answers,
			endAskInclude+" = "+ask.verb+" them too",
			endAskAgain+" or "+endAskOnly+" = "+ask.verb+" only "+ask.name,
			endAskKids+" = "+ask.kidsAnswer())
	} else {
		answers = append(answers, endAskAgain+" or "+endAskOnly+" = "+ask.verb+" only "+ask.name)
	}
	if ask.exitedKids > 0 {
		answers = append(answers, endAskExited+" = close only its exited ones")
	}
	p := ask.name + " has " + pluralSubagents(ask.kids)
	if ask.exitedKids > 0 {
		if ask.exitedKids == ask.kids {
			p += " (all exited)"
		} else {
			p += " (" + strconv.Itoa(ask.exitedKids) + " exited)"
		}
	}
	return p + ": " + strings.Join(answers, ", ") + ", any other key cancels"
}

// kidsAnswer words the "only its subagents" answer. A close stops the live
// ones before closing every row beneath the target; a stop touches only the
// live ones, and says so when some of the subagents are already exited.
func (a *endAsk) kidsAnswer() string {
	if a.closes() {
		return "stop and close only its subagents"
	}
	if a.exitedKids > 0 {
		return a.verb + " only its live subagents"
	}
	return a.verb + " only its subagents"
}

func pluralSubagents(n int) string {
	if n == 1 {
		return "1 subagent"
	}
	return strconv.Itoa(n) + " subagents"
}

func pluralAgents(n int) string {
	if n == 1 {
		return "1 exited agent"
	}
	return strconv.Itoa(n) + " exited agents"
}

// answerEndAsk consumes the key that answers the pending endAsk.
func (c *Cockpit) answerEndAsk(key string) tea.Cmd {
	ask := c.endAsk
	c.endAsk = nil
	switch key {
	case endAskInclude:
		if ask.closes() || ask.liveKids > 0 {
			return c.dispatchEnd(ask.id, ask.name, ask.verb, rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS)
		}
	case endAskOnly, endAskAgain:
		return c.dispatchEnd(ask.id, ask.name, ask.verb, rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_ONLY)
	case endAskKids:
		if ask.closes() || ask.liveKids > 0 {
			return c.dispatchEnd(ask.id, ask.name, ask.verb, rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY)
		}
	case endAskExited:
		// Closing exited subagents is its own action, not a scope of the
		// target's verb: a live coordinator must survive an `e`, so this is
		// always a Close no matter what the unanswered key would have done.
		if ask.exitedKids > 0 {
			c.setNotice("closing the exited subagents of " + ask.name + "…")
			return c.closeCmd(ask.id, ask.name, rafikiv1.DescendantScope_DESCENDANT_SCOPE_EXITED_DESCENDANTS_ONLY)
		}
	}
	c.setNotice("cancelled")
	return nil
}

// compactAskKey is the answer that runs the composition; every other key
// cancels it.
const compactAskKey = "y"

// questionsSwitchAsk is the question a model SWITCH poses when the child it is
// about to close has open questions. A switch closes the source, which makes
// its open questions unanswerable-to-anybody: the record keeps the decision,
// but nothing is delivered to the asker. It is raised BY the form, like
// compactAsk, so the form stays open behind the notice and a cancel leaves
// every field as the operator set it.
type questionsSwitchAsk struct {
	source string
	name   string
	count  int
	params spawnParams
}

// questionsSwitchAskPrompt words the question. The count is named because the
// operator is deciding whether the questions still matter, and "some" is not
// a number they can weigh.
func questionsSwitchAskPrompt(ask *questionsSwitchAsk) string {
	noun := "questions"
	if ask.count == 1 {
		noun = "question"
	}
	return ask.name + " has " + strconv.Itoa(ask.count) + " open " + noun +
		"; a switch closes it and nothing you answer reaches the asker; " +
		compactAskKey + " = switch anyway, any other key cancels"
}

// answerQuestionsSwitchAsk consumes the key that answers the pending
// questionsSwitchAsk. A cancel drops the question and nothing else: the form is
// still open with every field the user set.
func (c *Cockpit) answerQuestionsSwitchAsk(keyPress string) tea.Cmd {
	ask := c.questionsAsk
	c.questionsAsk = nil
	if keyPress != compactAskKey {
		c.setNotice("cancelled: nothing was created")
		return nil
	}
	return c.submitSpawn(ask.params)
}

// openQuestionsFor counts the open questions a child asked. A switch closes
// that child, so anything still open would be answered into a dead asker.
func (c *Cockpit) openQuestionsFor(childID string) int {
	if childID == "" {
		return 0
	}
	n := 0
	for _, q := range c.questionView.open {
		if q.GetAskedBy() == childID {
			n++
		}
	}
	return n
}

// submitSpawn is the tail of the create form's submit: the questions that must
// be answered first, then the spawn itself. It is a function rather than
// inline so the switch warning's affirmative runs exactly what ⏎ would have.
func (c *Cockpit) submitSpawn(p spawnParams) tea.Cmd {
	f := c.form
	if f == nil {
		return nil
	}
	// An oversized fork is a question, not a refusal: the history can be
	// compacted first, on the source's own model, and the fork made from the
	// result. Asked AFTER the executor resolution because that step can open
	// the executor picker and return, and a compact question raised before it
	// would be answered into a form that still has no machine chosen.
	if ask := c.compactAskFor(p); ask != nil {
		c.compactAsk = ask
		c.notice = ""
		return nil
	}
	f.busy, f.err = true, ""
	// Keep exactly what went on the wire: applySpawned records the kind and
	// budget from this, not from fields the user could edit mid-flight.
	f.submitted, f.hasSubmitted = p, true
	if p.switchSource != "" {
		// A model SWITCH: spawn the fork, then the follow-up closes the source
		// and renames this child into its place.
		return c.switchSpawnCmd(p)
	}
	return c.spawnCmd(p)
}

// compactAskPrompt words the question for ask. Both numbers are named because
// the question is how much does not fit, and the source's model is named
// because that is where the compaction's spend lands — the intermediate child
// runs on it, not on the destination.
func compactAskPrompt(ask *compactAsk) string {
	action := "fork"
	if ask.switchMode {
		action = "switch"
	}
	return ask.sourceName + " is at " + fmtTok(ask.tokens) + " tokens and " + ask.destModel +
		" holds " + fmtTok(int64(ask.window)) + " — " + compactAskKey + " = compact on " +
		ask.sourceModel + " first, then " + action + ", any other key cancels"
}

// answerCompactAsk consumes the key that answers the pending compactAsk.
//
// A cancel drops the question and nothing else: the form is still open with
// every field the user set, so the answer to "it does not fit" can be a
// different model, a different fork point, or nothing at all.
func (c *Cockpit) answerCompactAsk(key string) tea.Cmd {
	ask := c.compactAsk
	c.compactAsk = nil
	if key != compactAskKey {
		c.setNotice("cancelled: nothing was created")
		return nil
	}
	// The form stays up until the outcome lands (applySpawned closes it), and
	// the composition takes minutes: without this a second ⏎ would start a
	// second compaction.
	if c.form != nil {
		c.form.busy = true
		c.form.submitted, c.form.hasSubmitted = ask.params, true
	}
	c.setNotice("compacting " + ask.sourceName + " on " + ask.sourceModel + "…")
	return c.compactForkCmd(ask.params, ask.sourceModel, ask.window)
}

// dispatchEnd runs the confirmed outcome for id.
func (c *Cockpit) dispatchEnd(id, name, verb string, scope rafikiv1.DescendantScope) tea.Cmd {
	switch verb {
	case "close":
		c.setNotice("closing " + name + "…")
		return c.closeCmd(id, name, scope)
	case "force kill":
		c.setNotice("force killing " + name + "…")
		return c.killCmd(id, name, true, scope)
	default:
		c.setNotice("stopping " + name + "…")
		return c.killCmd(id, name, false, scope)
	}
}

// subagentIDs lists the rows beneath id in the rail, deepest first. Task
// subagents the proxy synthesized are left out: they end and close with their
// parent without being asked, so they are not a decision. onlyLive drops the
// exited ones, which is what a stop cares about; a close cares about every
// row, since closing a parent strands the rows beneath it.
func (c *Cockpit) subagentIDs(id string, onlyLive bool) []string {
	nodes := c.rail.Nodes()
	byID := make(map[string]rail.Node, len(nodes))
	for _, n := range nodes {
		byID[n.ChildID] = n
	}
	var ids []string
	for i := len(nodes) - 1; i >= 0; i-- {
		n := nodes[i]
		if n.Native || (onlyLive && n.Exited) {
			continue
		}
		for cur, hops := n, 0; hops < len(nodes); hops++ {
			if cur.ParentID == id {
				ids = append(ids, n.ChildID)
				break
			}
			p, ok := byID[cur.ParentID]
			if !ok {
				break
			}
			cur = p
		}
	}
	return ids
}

// applyKilled reports the outcome of a kill.
//
// It does not remove the row: the child's own child_exited event does that,
// and reporting the exit from two places would race. What this owns is the
// notice, because a kill that FAILED is otherwise indistinguishable from one
// still in progress.
func (c *Cockpit) applyKilled(m killedMsg) {
	if m.err != nil {
		c.setAlert("could not stop " + m.name + ": " + trimRPCError(m.err))
		return
	}
	verb := "stopped "
	if m.forced {
		verb = "force killed "
	}
	if m.keptTarget {
		if m.descendants == 0 {
			if len(m.unconfirmed) > 0 {
				c.setNotice(stopUnconfirmedWarning(m.unconfirmed))
				return
			}
			c.setNotice(m.name + " has no live subagents")
			return
		}
		c.setNotice(withStopUnconfirmed(verb+pluralSubagents(m.descendants)+" of "+m.name, m.unconfirmed))
		return
	}
	if slices.Contains(m.unconfirmed, m.childID) {
		notice := stopUnconfirmedWarning(m.unconfirmed)
		if m.descendants > 0 {
			notice = withStopUnconfirmed(verb+pluralSubagents(m.descendants)+" of "+m.name, m.unconfirmed)
		}
		c.setNotice(notice)
		return
	}
	if m.descendants > 0 {
		c.setNotice(withStopUnconfirmed(verb+m.name+" and "+pluralSubagents(m.descendants), m.unconfirmed))
		return
	}
	c.setNotice(withStopUnconfirmed(verb+m.name, m.unconfirmed))
}

// applyClosed reports the outcome of a close and drops the row.
//
// Unlike a kill there is no event to wait for: closing removes the child from
// the daemon's store, so nothing will ever publish about it again. The rail row
// has to go here or it stays until the next reseed.
func (c *Cockpit) applyClosed(m closedMsg) tea.Cmd {
	if m.err != nil {
		c.setAlert("could not close " + m.name + ": " + trimRPCError(m.err))
		return nil
	}
	var cmds []tea.Cmd
	for _, id := range m.descendants {
		cmds = append(cmds, c.forgetChild(id))
	}
	if m.keptTarget {
		if len(m.descendants) == 0 {
			if m.exitedOnly {
				c.setNotice(keptNotice(m.name+" has no exited subagents to close", len(m.kept)))
			} else {
				c.setNotice(keptNotice(m.name+" has no subagents to close", len(m.kept)))
			}
		} else {
			c.setNotice(keptNotice(withStopUnconfirmed("closed "+pluralSubagents(len(m.descendants))+" of "+m.name, m.unconfirmed), len(m.kept)))
		}
		return tea.Batch(append(cmds, c.refocus())...)
	}
	cmds = append(cmds, c.forgetChild(m.childID))
	if len(m.descendants) > 0 {
		c.setNotice(keptNotice(withStopUnconfirmed("closed "+m.name+" and "+pluralSubagents(len(m.descendants)), m.unconfirmed), len(m.kept)))
	} else {
		c.setNotice(keptNotice(withStopUnconfirmed("closed "+m.name, m.unconfirmed), len(m.kept)))
	}
	return tea.Batch(append(cmds, c.refocus())...)
}

func stopUnconfirmedWarning(ids []string) string {
	return "stop unconfirmed: " + strings.Join(ids, ", ")
}

func withStopUnconfirmed(notice string, ids []string) string {
	if len(ids) == 0 {
		return notice
	}
	return notice + "; " + stopUnconfirmedWarning(ids)
}

// refocus points the focus subscription at the child now being viewed after
// rows were forgotten. forgetChild moves the cursor onto the successor row but
// the stream stays on (or was stopped for) the dead child, and previewSettle
// only fires from a cursor move, so without this the pane stays empty until
// the user arrows away and back. Callers run it once after their whole batch of
// forgets, so a row about to be forgotten is never opened.
func (c *Cockpit) refocus() tea.Cmd {
	v := c.viewing()
	if v == "" || v == c.focusChild {
		return nil
	}
	return tea.Batch(c.openFocus(v), c.fetchTasks(v))
}

// trimRPCError strips connect-go's transport prefix so the daemon's own
// sentence is what reaches a one-line notice. "internal: child is still
// running" reads as an error about the child; the untrimmed form reads as an
// error about the RPC.
func trimRPCError(err error) string {
	msg := err.Error()
	if i := strings.LastIndex(msg, ": "); i >= 0 && i+2 < len(msg) {
		return msg[i+2:]
	}
	return msg
}

// forgetChild drops every trace of a closed child from the cockpit.
//
// All four are needed and each for its own reason: the rail row is what the
// user sees, the session and pane are memory that would otherwise be held
// until eviction, and the lru entry would keep a dead id in the rotation. The
// selection is moved off it because a cursor parked on a row that no longer
// exists makes the next `x` a no-op with no explanation.
func (c *Cockpit) forgetChild(childID string) tea.Cmd {
	if c.selected == childID {
		c.selected = c.successor(childID)
	}
	wasFocused := c.focused() == childID

	c.forgetOptimistic(childID)
	c.rail.Remove(childID)
	delete(c.sessions, childID)
	c.evictPane(childID)
	for i, id := range c.lru {
		if id == childID {
			c.lru = append(c.lru[:i], c.lru[i+1:]...)
			break
		}
	}

	// Closing the agent you were reading leaves the body pane pointed at
	// nothing. Stop its stream and land on a neighbour rather than rendering
	// a transcript for a child the daemon has forgotten.
	if wasFocused {
		c.rail.SetFocus("")
	}
	if c.focusChild == childID {
		if c.stopFocus != nil {
			c.stopFocus()
			c.stopFocus = nil
		}
		c.focusChild = ""
	}

	// Closing the last row out of the rail leaves nothing to view, the same
	// state a bare attach with no children lands in, so it gets the same
	// answer: the create form. Focus still moves off the rail first (the form
	// is modal, and esc out of it must not land on a list nothing draws), and
	// the peek goes with the row: a peek that outlived it would resurrect the
	// rail for the NEXT single agent, one nobody asked to see.
	if c.rail.Len() == 0 {
		c.railPeek = false
		if c.focus == focusRail {
			_ = c.setFocus(focusInput)
		}
		if c.form == nil {
			return c.openSpawnForm()
		}
	}
	return nil
}
