// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/skills"
)

// toolEditMCPBudget bounds the connect an edit makes to the servers the
// operator added, the same budget the launch pass uses.
const toolEditMCPBudget = 6 * time.Second

// Selection is what an operator chose after the spawn. A nil list was never
// edited and leaves the spawn's own choice; an empty one is none; ["all"] is all.
type Selection struct{ Tools, MCPServers, Skills *[]string }

// WithSelection maps a selection onto the spawn options its choices replace:
// Tools becomes Tools/NoBuiltinTools, Skills becomes Skills/NoSkills, and
// MCPServers is left for MCPSource, which receives the selection itself.
func (opts RuntimeOptions) WithSelection(sel Selection) RuntimeOptions {
	if sel.Tools != nil {
		list := *sel.Tools
		switch {
		case isAllList(list):
			opts.Tools, opts.NoBuiltinTools = "", false
		case len(list) == 0:
			opts.Tools, opts.NoBuiltinTools = "", true
		default:
			opts.Tools, opts.NoBuiltinTools = strings.Join(list, ","), false
		}
	}
	if sel.Skills != nil {
		list := *sel.Skills
		switch {
		case isAllList(list):
			opts.Skills, opts.NoSkills = "*", false
		case len(list) == 0:
			opts.Skills, opts.NoSkills = "", true
		default:
			opts.Skills, opts.NoSkills = strings.Join(list, ","), false
		}
	}
	return opts
}

// isAllList reports the single entry the operator writes for everything.
func isAllList(list []string) bool {
	return len(list) == 1 && list[0] == "all"
}

// selectionsEqual reports whether two selections are the same choice. A nil
// pointer and a pointer to an empty list are different choices: never edited
// against none.
func selectionsEqual(a, b Selection) bool {
	return sameStringList(a.Tools, b.Tools) &&
		sameStringList(a.MCPServers, b.MCPServers) &&
		sameStringList(a.Skills, b.Skills)
}

// sameStringList compares two optional lists by state and content.
func sameStringList(a, b *[]string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return slices.Equal(*a, *b)
}

// toolEditor applies an operator's selection inside a running engine. Its
// apply and rebuild methods run on the turn worker alone, so an edit can never
// overlap a model call or a compaction.
type toolEditor struct {
	// full holds every materialized built-in tool. The active registry holds
	// only the ones the selection allows, but an edit can bring any of them
	// back from here without re-materializing.
	full *tools.Registry
	// registry is the active tool registry, shared with the MCP set and the
	// skill tool.
	registry *tools.Registry
	// toolbox is the engine's ToolSet: the listed snapshot over the active
	// registry.
	toolbox *tools.Toolbox
	// baseOpts is the spawn's options carrying the CACHED project tier an edit
	// resolves its skills from (ProjectContext and RemoteSkills). A rebuild that
	// installs replaces that tier with what it just read (adoptProjectTier); the
	// worker is the only writer of either field.
	baseOpts RuntimeOptions
	toolOpts tools.ToolOpts
	mcpSet   *tools.MCPSet
	// mcpServers resolves the servers for a selection.
	mcpServers func(ctx context.Context, env []string, sel Selection) ([]tools.MCPServer, []string)
	mergedEnv  []string
	// warn presents the warnings of an edit: an unreachable server, and a chosen
	// tool or skill this agent cannot have.
	warn func([]string)

	// applied is the selection last applied, with opts and discovered holding
	// what it produced. A rebuild reads these, never a newer stored selection.
	applied    Selection
	opts       RuntimeOptions
	discovered []skills.SkillMeta
}

// apply reads the current selection and, when it differs from the applied one,
// connects what it adds, appends one notice message and commits the new active
// tools. It never changes the request's tool list unless the agent had none.
func (ed *toolEditor) apply(ctx context.Context, conv *llm.Conversation, em *Emitter) error {
	sel := Selection{}
	if ed.baseOpts.Selection != nil {
		sel = ed.baseOpts.Selection()
	}
	if selectionsEqual(sel, ed.applied) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	newOpts := ed.baseOpts.WithSelection(sel)

	oldDefs := map[string]msg.ToolDef{}
	for _, d := range ed.registry.Definitions() {
		oldDefs[d.Name] = d
	}
	fullDefs := ed.full.Definitions()
	fullNames := make(map[string]bool, len(fullDefs))
	for _, d := range fullDefs {
		fullNames[d.Name] = true
	}
	skillName := (tools.SkillBlueprint{}).Name()
	oldSkills := ed.discovered

	var (
		reload   *tools.MCPReload
		warnings []string
	)
	discard := func() {
		if reload != nil {
			reload.Discard()
			reload = nil
		}
	}

	// Servers connect only when the operator changed the server list. An
	// unreachable one is left out with a warning: it never fails the edit.
	if ed.mcpSet != nil && ed.mcpServers != nil && !sameStringList(sel.MCPServers, ed.applied.MCPServers) {
		mcpCtx, cancel := context.WithTimeout(ctx, toolEditMCPBudget)
		servers, sourceWarnings := ed.mcpServers(mcpCtx, ed.mergedEnv, sel)
		var reloadWarnings []string
		reload, reloadWarnings = ed.mcpSet.Prepare(mcpCtx, servers)
		cancel()
		if err := ctx.Err(); err != nil {
			// The edit was aborted while the servers connected. Prepare reports
			// a cancelled connect as an unreachable server, so without this
			// check an empty notice would commit the new selection with the
			// servers missing and never retry. The 6 s mcpCtx expiring is an
			// unreachable server, not an abort, so only the parent ctx decides.
			discard()
			return err
		}
		warnings = append(warnings, sourceWarnings...)
		warnings = append(warnings, reloadWarnings...)
	}

	newDefs := map[string]msg.ToolDef{}
	for _, d := range fullDefs {
		// The skill tool follows the skill list, which is resolved below.
		if d.Name == skillName {
			continue
		}
		if newOpts.AllowsBuiltin(d.Name) {
			newDefs[d.Name] = d
		}
	}

	newSkills := oldSkills
	if !sameStringList(sel.Skills, ed.applied.Skills) {
		// The skills come from the CACHED project tier the editor holds: the
		// snapshot the engine was built with, or the one the last installed
		// rebuild read. An edit asks the executor nothing, so it neither bumps
		// the project generation (which can swallow a late bootstrap read of the
		// workspace's instruction files) nor fails on an unreachable executor,
		// and the whole edit, tool removals included, still applies.
		_, discovered, err := resolveContent(newOpts)
		if err != nil {
			discard()
			return err
		}
		newSkills = discovered
	}
	skillTool, err := ed.skillTool(newOpts, newSkills)
	if err != nil {
		discard()
		return err
	}
	if skillTool != nil {
		newDefs[skillName] = tools.BuildDef(skillTool)
	}

	if reload != nil {
		for _, t := range reload.Tools() {
			d := tools.BuildDef(t)
			newDefs[d.Name] = d
		}
	} else {
		// The servers did not change, so what the registry holds for them
		// stays: every active tool that is neither a built-in nor the skill
		// tool is an MCP one.
		for name, d := range oldDefs {
			if fullNames[name] || name == skillName {
				continue
			}
			newDefs[name] = d
		}
	}

	if sel.Tools != nil && !isAllList(*sel.Tools) {
		for _, name := range tools.CanonicalNames(*sel.Tools) {
			if _, ok := newDefs[name]; !ok {
				warnings = append(warnings, fmt.Sprintf("tool %q is not available to this agent", name))
			}
		}
	}
	if sel.Skills != nil && !isAllList(*sel.Skills) {
		// A chosen skill the engine cannot resolve is dropped silently from the
		// inventory, which is the one case where an operator's explicit choice
		// leaves no trace: the operator is told, as they are for a tool.
		have := make(map[string]bool, len(newSkills))
		for _, s := range newSkills {
			have[s.QualifiedName()] = true
		}
		for _, name := range *sel.Skills {
			if !have[name] {
				warnings = append(warnings, fmt.Sprintf("skill %q is not available to this agent", name))
			}
		}
	}

	notice := buildToolNotice(oldDefs, newDefs, defsByName(ed.toolbox.Definitions()), oldSkills, newSkills)
	if !notice.Empty() {
		body, err := inject.Render(inject.KindTools, notice.Render())
		if err != nil {
			discard()
			return err
		}
		content := []msg.Block{msg.Text{Text: body}}
		row, err := conv.AppendUser(ctx, content)
		if err != nil {
			discard()
			return err
		}
		em.publishUserRow(conv.ID, content, row, nil)
	}

	hadListed := len(ed.toolbox.Definitions()) > 0

	if reload != nil {
		reload.Commit()
		reload = nil
	}
	for _, d := range fullDefs {
		if d.Name == skillName {
			continue
		}
		if newOpts.AllowsBuiltin(d.Name) {
			ed.registry.CopyEntry(ed.full, d.Name)
		} else {
			ed.registry.Remove(d.Name)
		}
	}
	if skillTool != nil {
		ed.registry.Register(skillTool)
	} else {
		ed.registry.Remove(skillName)
	}
	ed.applied = sel
	ed.opts = newOpts
	ed.discovered = newSkills

	names := make([]string, 0, len(newDefs))
	for name := range newDefs {
		names = append(names, name)
	}
	sort.Strings(names)
	ed.toolbox.NoteActive(names...)
	if !hadListed {
		// An agent with no tools had no call_tool either, so its first edit
		// changes the request's tool list: the new tools are listed, and
		// called directly, from the next request on.
		ed.toolbox.Relist()
	}
	if len(warnings) > 0 {
		ed.warn(warnings)
	}
	return nil
}

// adoptProjectTier records the project tier an installed rebuild just read, so
// a later skills edit resolves what the agent last saw rather than the snapshot
// the engine was built with. It runs on the worker, as apply and the rebuild do.
func (ed *toolEditor) adoptProjectTier(projectTier *string, remote []skills.SkillMeta) {
	remote = slices.Clone(remote)
	ed.baseOpts.ProjectContext = projectTier
	ed.baseOpts.RemoteSkills = remote
	ed.opts.ProjectContext = projectTier
	ed.opts.RemoteSkills = remote
}

// installRebuild refreshes what the applied selection decides at a fresh root
// (/clear, compaction or an agent-written compaction): the skill tool from the
// freshly resolved skills, the MCP servers of the applied selection, and then
// the listed tools. It reads the applied selection, never a newer stored one.
func (ed *toolEditor) installRebuild(discovered []skills.SkillMeta) {
	ed.discovered = discovered
	refreshSkillTool(ed.registry, ed.toolOpts, ed.opts, discovered)
	if ed.mcpSet != nil && ed.mcpServers != nil {
		rctx, cancel := context.WithTimeout(context.Background(), toolEditMCPBudget)
		servers, sourceWarnings := ed.mcpServers(rctx, ed.mergedEnv, ed.applied)
		reloadWarnings := ed.mcpSet.Reload(rctx, servers)
		cancel()
		warnings := append(append([]string(nil), sourceWarnings...), reloadWarnings...)
		if len(warnings) > 0 {
			ed.warn(warnings)
		}
	}
	ed.toolbox.Relist()
}

// skillTool materializes the skill tool for a selection and skill list, by the
// same rule refreshSkillTool uses: the tool exists when the selection permits
// it and the list has at least one skill. nil means the tool must not be
// active.
func (ed *toolEditor) skillTool(opts RuntimeOptions, discovered []skills.SkillMeta) (tools.Tool, error) {
	name := (tools.SkillBlueprint{}).Name()
	if opts.NoSkills || !opts.AllowsBuiltin(name) {
		return nil, nil
	}
	to := ed.toolOpts
	to.Skills = discovered
	t, err := (tools.SkillBlueprint{}).Materialize(to)
	if err != nil {
		return nil, fmt.Errorf("skill tool: %w", err)
	}
	return t, nil
}

// buildToolNotice is the message of one applied edit, relative to the tools
// and skills before it. An added tool whose listed definition already matches
// is called directly; one the model was not given an identical definition for
// is announced with its definition and called through call_tool. An agent with
// nothing listed had no tools at all, so every added tool is called directly.
func buildToolNotice(oldDefs, newDefs, listed map[string]msg.ToolDef, oldSkills, newSkills []skills.SkillMeta) calltool.Notice {
	var notice calltool.Notice
	for name, def := range newDefs {
		if _, was := oldDefs[name]; was {
			continue
		}
		if len(listed) == 0 {
			notice.AddedDirect = append(notice.AddedDirect, name)
			continue
		}
		if listedDef, ok := listed[name]; ok && sameDef(listedDef, def) {
			notice.AddedDirect = append(notice.AddedDirect, name)
			continue
		}
		notice.Added = append(notice.Added, calltool.Def{
			Name:        def.Name,
			Description: def.Description,
			Parameters:  def.InputSchema,
		})
	}
	for name := range oldDefs {
		if _, still := newDefs[name]; !still {
			notice.Removed = append(notice.Removed, name)
		}
	}
	sort.Strings(notice.AddedDirect)
	sort.Strings(notice.Removed)
	sort.Slice(notice.Added, func(i, j int) bool { return notice.Added[i].Name < notice.Added[j].Name })

	oldSkillNames := make(map[string]bool, len(oldSkills))
	for _, s := range oldSkills {
		oldSkillNames[s.QualifiedName()] = true
	}
	newSkillNames := make(map[string]bool, len(newSkills))
	for _, s := range newSkills {
		qn := s.QualifiedName()
		newSkillNames[qn] = true
		if !oldSkillNames[qn] {
			notice.SkillsAdded = append(notice.SkillsAdded, calltool.Skill{Name: qn, Description: s.Description})
		}
	}
	for _, s := range oldSkills {
		if qn := s.QualifiedName(); !newSkillNames[qn] {
			notice.SkillsRemoved = append(notice.SkillsRemoved, qn)
		}
	}
	sort.Slice(notice.SkillsAdded, func(i, j int) bool { return notice.SkillsAdded[i].Name < notice.SkillsAdded[j].Name })
	sort.Strings(notice.SkillsRemoved)
	return notice
}

// defsByName indexes definitions for diffing.
func defsByName(defs []msg.ToolDef) map[string]msg.ToolDef {
	m := make(map[string]msg.ToolDef, len(defs))
	for _, d := range defs {
		m[d.Name] = d
	}
	return m
}

// sameDef reports two definitions byte-identical: what the model was offered
// is what the agent now has.
func sameDef(a, b msg.ToolDef) bool {
	return a.Name == b.Name && a.Description == b.Description && bytes.Equal(a.InputSchema, b.InputSchema)
}

// handleTools queues an operator's tool edit for the worker. The frontend
// dispatches a {"type":"tools"} frame here.
func (e *Engine) handleTools() { e.enqueue(queued{tools: true}) }

// runToolEditAttempt applies the current selection between turns. It installs
// the cancel while it runs so a steer arriving during a server connect is
// buffered and requeued, exactly as /clear does. A failure emits a maintenance
// error and no frame of a turn either way, and RE-ARMS the retry: the design's
// "the next turn's start tries again" means an unapplied edit is never
// stranded. Each later prompt then retries at most once, ahead of the prompt
// itself, until the edit applies: an already-applied selection returns early
// and costs nothing, and a failure that persists emits one maintenance error
// per prompt without looping inside one.
func (e *Engine) runToolEditAttempt() {
	if e.applyToolEdit == nil {
		e.toolRetry = false
		e.emitMaintenanceError(errors.New("tools: tool editing is not configured"))
		return
	}
	ctx, cancel := context.WithCancel(e.baseCtx)
	e.mu.Lock()
	e.cancel = cancel
	e.mu.Unlock()

	err := e.applyToolEdit(ctx, e.conv, e.em)

	e.mu.Lock()
	e.cancel = nil
	orphanedSteers := e.steerBuf
	e.steerBuf = nil
	e.mu.Unlock()
	cancel()

	if err != nil {
		e.toolRetry = true
		e.emitMaintenanceError(fmt.Errorf("tools: %w", err))
	} else {
		e.toolRetry = false
	}
	e.requeueSteers(orphanedSteers)
}
