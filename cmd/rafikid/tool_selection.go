// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/skills"
)

// selectionAll is the single entry that means every tool, MCP server or skill.
const selectionAll = "all"

// skillLookupTimeout bounds the skill-source reads a selection check makes.
const skillLookupTimeout = 5 * time.Second

// toolsChangedFrame tells a running fundi engine that the operator's tool
// selection is stored and should be applied. The engine writes its own
// message; the frame carries no text and starts no turn.
var toolsChangedFrame = json.RawMessage(`{"type":"tools"}`)

// toolsFrameFailedWarning answers an operator whose edit is stored but could
// not be handed to the running engine.
const toolsFrameFailedWarning = "the change is stored and applies when the agent is next resumed"

// copySetList copies an optional list, keeping nil (never edited) and empty
// (none) distinct.
func copySetList(xs []string) []string {
	if xs == nil {
		return nil
	}
	out := make([]string, len(xs))
	copy(out, xs)
	return out
}

// setPtr is copySetList's pointer form: nil stays nil, any non-nil slice
// (empty included) becomes a pointer to a copy.
func setPtr(xs []string) *[]string {
	if xs == nil {
		return nil
	}
	out := copySetList(xs)
	return &out
}

// currentSelection is a child's operator choice as the runtime reads it: the
// stored row when the child has one, else the spawn request, which is the only
// place a fresh spawn's choice exists (a person's fork copies its source's
// lists onto it). Every read is live, so an edit reaches the next check.
func (c *Controller) currentSelection(childID string, req *protocol.SpawnRequest) fundi.Selection {
	if c.st != nil {
		if snap, ok := c.st.Get(childID); ok {
			return fundi.Selection{
				Tools:      setPtr(snap.ToolSet),
				MCPServers: setPtr(snap.MCPServerSet),
				Skills:     setPtr(snap.SkillSet),
			}
		}
	}
	if req != nil {
		return fundi.Selection{
			Tools:      setPtr(req.ToolSet),
			MCPServers: setPtr(req.MCPServerSet),
			Skills:     setPtr(req.SkillSet),
		}
	}
	return fundi.Selection{}
}

// currentOptions applies the operator's CURRENT selection to launch options, so
// a check made after the launch follows an edit instead of the launch-time
// choice.
func currentOptions(ro fundi.RuntimeOptions) fundi.RuntimeOptions {
	if ro.Selection == nil {
		return ro
	}
	return ro.WithSelection(ro.Selection())
}

// childLive reports whether childID has a running child process registered on
// this daemon.
func (c *Controller) childLive(childID string) bool {
	if c.cm == nil {
		return false
	}
	_, live := c.cm.Get(childID)
	return live
}

// validatedToolSelection is an operator's validated edit of a fundi child's
// tools, MCP servers and skills. A nil field was absent from the request and
// is left as stored.
type validatedToolSelection struct {
	Tools      *[]string
	MCPServers *[]string
	Skills     *[]string
}

func toolSelectionRefusal(format string, args ...any) error {
	return &connectapi.ControllerError{
		Code:    protocol.ErrInvalidArgs,
		Message: fmt.Sprintf(format, args...),
	}
}

// validateToolSelection checks a change's tools, mcp_servers and skills for
// snap before anything is stored. Refusals name the field and what is wrong;
// every list is trimmed, deduplicated and refused when "all" shares it.
func (c *Controller) validateToolSelection(ctx context.Context, snap childstore.Snapshot, change protocol.SettingsChange) (validatedToolSelection, error) {
	var out validatedToolSelection
	kind := snap.Kind
	if kind == "" {
		kind = protocol.KindFundi
	}
	if change.ToolSet != nil && kind != protocol.KindFundi {
		return validatedToolSelection{}, toolSelectionRefusal("tools applies only to fundi agents")
	}
	if change.MCPServerSet != nil {
		switch kind {
		case protocol.KindClaude, protocol.KindFundi:
		default:
			return validatedToolSelection{}, toolSelectionRefusal("mcp_servers applies only to fundi and claude agents")
		}
	}
	if change.SkillSet != nil && kind != protocol.KindFundi {
		return validatedToolSelection{}, toolSelectionRefusal("skills applies only to fundi agents")
	}

	if change.ToolSet != nil {
		if flag := firstExtraArgFlag(snap.ExtraArgs, "tools", "no-builtin-tools"); flag != "" {
			return validatedToolSelection{}, toolSelectionRefusal("tools cannot be changed while extra_args carries %s", flag)
		}
		list, err := normalizeSelectionList("tools", *change.ToolSet)
		if err != nil {
			return validatedToolSelection{}, err
		}
		if !isSelectionAll(list) {
			list = dedupeStrings(tools.CanonicalNames(list))
			known := builtinToolNameSet()
			for _, name := range list {
				if !known[name] {
					return validatedToolSelection{}, toolSelectionRefusal("no tool is named %q", name)
				}
			}
		}
		out.Tools = &list
	}

	if change.MCPServerSet != nil {
		// A claude child reaches rafiki's servers through the gateway, so the
		// flags that fight an edit are Claude Code's own; --mcp-servers and
		// --no-mcp shape a fundi child's chain instead.
		flags := []string{"mcp-servers", "no-mcp", "mcp-config"}
		claude := kind == protocol.KindClaude
		if claude {
			flags = []string{"strict-mcp-config", "mcp-config"}
		}
		if flag := firstExtraArgFlag(snap.ExtraArgs, flags...); flag != "" {
			return validatedToolSelection{}, toolSelectionRefusal("mcp_servers cannot be changed while extra_args carries %s", flag)
		}
		list, err := normalizeSelectionList("mcp_servers", *change.MCPServerSet)
		if err != nil {
			return validatedToolSelection{}, err
		}
		for _, pattern := range list {
			if err := mcpdefs.ValidPattern(pattern); err != nil {
				return validatedToolSelection{}, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
			}
		}
		if err := c.checkMCPLiterals(ctx, snap.OwnerUserID, snap.Cwd, snapshotMCPConfigPath(snap), claude, list); err != nil {
			return validatedToolSelection{}, err
		}
		out.MCPServers = &list
	}

	if change.SkillSet != nil {
		if flag := firstExtraArgFlag(snap.ExtraArgs, "skills", "no-skills"); flag != "" {
			return validatedToolSelection{}, toolSelectionRefusal("skills cannot be changed while extra_args carries %s", flag)
		}
		list, err := normalizeSelectionList("skills", *change.SkillSet)
		if err != nil {
			return validatedToolSelection{}, err
		}
		if !isSelectionAll(list) {
			known, ok := c.availableSkillNames(ctx, snap)
			if ok {
				for _, name := range list {
					if !known[name] {
						return validatedToolSelection{}, toolSelectionRefusal("no skill is named %q", name)
					}
				}
			}
		}
		out.Skills = &list
	}
	return out, nil
}

// isSelectionAll reports the single entry that means everything.
func isSelectionAll(list []string) bool {
	return len(list) == 1 && list[0] == selectionAll
}

// isFundiKind reports whether kind is the fundi agent kind; an empty kind is
// a legacy row written before the default existed.
func isFundiKind(kind string) bool {
	return kind == protocol.KindFundi || kind == ""
}

// normalizeSelectionList trims each entry, drops the empty and repeated ones,
// and refuses "all" beside another name.
func normalizeSelectionList(field string, raw []string) ([]string, error) {
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		name := strings.TrimSpace(entry)
		if name == "" || slices.Contains(out, name) {
			continue
		}
		out = append(out, name)
	}
	if len(out) > 1 && slices.Contains(out, selectionAll) {
		return nil, toolSelectionRefusal(`%s: "all" cannot be combined with other names`, field)
	}
	return out, nil
}

// firstExtraArgFlag returns the flag from extra that a selection field would
// fight with, written as the flag parser spells it, or "" when extra carries
// none of them. Any spelling a parser accepts counts: one or two leading
// dashes and the --flag=value form. ExtraArgs is appended last, so the caller's
// flag would win at the next resume.
func firstExtraArgFlag(extra []string, flags ...string) string {
	for _, flag := range flags {
		if claudeFlagInExtraArgs(extra, flag) {
			return "--" + flag
		}
	}
	return ""
}

// builtinToolNameSet is the built-in tool names ListBuiltinTools serves, the
// only names a tools selection may hold.
func builtinToolNameSet() map[string]bool {
	names := make(map[string]bool)
	for _, tool := range builtinTools(tools.DefaultBlueprint.All()) {
		names[tool.GetName()] = true
	}
	return names
}

// availableSkillNames returns the qualified names of every skill snap could
// have, from the sources agentRuntimeOptionsFor fills InlineSkills, SkillsDirs
// and RemoteSkills from. ok is false when a source could not be read, and the
// caller then skips the name check rather than refusing a name the agent could
// have.
func (c *Controller) availableSkillNames(ctx context.Context, snap childstore.Snapshot) (map[string]bool, bool) {
	names := make(map[string]bool)
	if c.skillStore != nil {
		sctx, cancel := context.WithTimeout(ctx, skillLookupTimeout)
		rows, err := c.skillStore.List(sctx, false)
		cancel()
		if err != nil {
			slog.Warn("skill names unavailable to check a selection; skipping the skill check",
				"child", snap.ChildID, "error", err)
			return nil, false
		}
		for _, rec := range skills.Resolve(rows, snap.OwnerUserID) {
			names[rec.Meta().QualifiedName()] = true
		}
	}
	if c.pymoduleStore != nil {
		names[skills.DefaultNamespace+":python-modules"] = true
	}
	hasExecutor := c.execPool != nil
	discovered, err := skills.DiscoverSkills(assembleSkillDirs(snap.Cwd, c.skillDirsForRow(snap), hasExecutor), nil)
	if err != nil {
		slog.Warn("skill directories unreadable to check a selection; skipping the skill check",
			"child", snap.ChildID, "error", err)
		return nil, false
	}
	for _, s := range discovered {
		names[s.QualifiedName()] = true
	}
	if hasExecutor {
		be := c.boundExecutorFor(snap.ChildID)
		if be == nil || be.workspaceProject() == nil {
			// The project snapshot is not loaded on this daemon, so the
			// workspace's skills cannot be read without asking the executor,
			// which would publish project instructions as a side effect.
			return nil, false
		}
		remote, err := be.ProjectSkills(ctx)
		if err != nil {
			slog.Warn("workspace skills unreadable to check a selection; skipping the skill check",
				"child", snap.ChildID, "error", err)
			return nil, false
		}
		if len(remote) == 0 && be.hasRestoredProject() {
			// A resumed or restarted binding was rebuilt from the stored
			// WorkspaceProject snapshot, which carries no skill list, so the
			// workspace's skills are unknown here: skip the check rather than
			// refuse a name the agent could have.
			return nil, false
		}
		for _, s := range remote {
			names[s.QualifiedName()] = true
		}
	}
	return names, true
}

// skillDirsForRow is the explicit skill directories a row carries: its stored
// SkillsDirs plus any --skills-dir in extra_args, read the way the launch reads
// them.
func (c *Controller) skillDirsForRow(snap childstore.Snapshot) []string {
	argv := appendDaemonRef(buildAgentArgv(resumeRequestFromSnapshot(snap, ""), snap.ChildID, c.stateDir), snap.ChildID)
	flags, err := parseAgentFlags(argv[1:])
	if err != nil {
		return copySetList(snap.SkillsDirs)
	}
	return flags.skillsDir
}
