// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"
)

// settingsPersistTimeout bounds one targeted settings-column write, matching
// the child-row write timeout.
const settingsPersistTimeout = 5 * time.Second

// SetChildSettings applies an operator's partial update to childID's executor
// set, secret set, notify policy, context warning level, provider key
// selection, claude child tool selection, claude child gateway server list and
// fundi child tool selection.
// Operator authority only: the Connect handler's policy row is the gate; this
// method trusts its caller. Every field is validated before anything is
// written, so an invalid field stores nothing.
//
// Scope is the one child, except that a provider key selection change also
// updates the parent's live native Task subagent rows, which spend through the
// parent's session. Other descendants are untouched. The secret chain still
// narrows them at use time, while an executor set does not propagate. Removing
// an executor does not stop a job already running there. An exited child's edit
// takes effect on resume and sends no notice. A changed claude tool selection
// starts a relaunch check once this returns and the lock is released; a
// changed fundi tool selection is sent to a live engine as the tools frame once
// this returns and the lock is released, and an edit that changes nothing
// starts nothing.
func (c *Controller) SetChildSettings(ctx context.Context, childID string, change protocol.SettingsChange) (result protocol.SettingsResult, err error) {
	unlock := c.settingsMutationLock()
	var claudeSelectionChanged, fundiSelectionChanged bool
	defer func() {
		unlock()
		// The check only hands over to its goroutine, but it must not run while
		// settingsMu is held, and the store must already carry the new list.
		if claudeSelectionChanged {
			c.clearClaudeRelaunchHeldLog(childID)
			c.checkClaudeRelaunch(childID)
		}
		if fundiSelectionChanged {
			// The engine writes the tools message itself when it applies the
			// stored selection, so the frame carries no text and starts no turn.
			// It goes after the lock: the stored write must be visible first.
			if sendErr := c.sendChildFrame(childID, toolsChangedFrame); sendErr != nil {
				slog.Warn("settings: send tools frame", "childId", childID, "error", sendErr)
				result.Warnings = append(result.Warnings, toolsFrameFailedWarning)
			}
		}
	}()
	snap, ok := c.st.Get(childID)
	if !ok {
		return protocol.SettingsResult{}, notRegisteredErr(childID)
	}
	if snap.Native {
		return protocol.SettingsResult{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "native subagents have no settings of their own; change their parent",
		}
	}
	if change.Executors == nil && change.Secrets == nil && change.Notify == nil && change.ContextWarning == nil && change.ProviderKeys == nil && change.ClaudeMCPServers == nil && change.ClaudeTools == nil && change.ToolSet == nil && change.MCPServerSet == nil && change.SkillSet == nil {
		return protocol.SettingsResult{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "set at least one of executors, secrets, notify, context_warning, provider_keys, claude_mcp_servers, claude_tools, tools, mcp_servers, skills",
		}
	}
	// An owned child's provider keys may be changed only by that child's own
	// owner. Another user, an admin acting outside that owner, and a local
	// socket caller with no identity are refused before any field applies. An
	// ownerless child can only hold central and keeps its existing callers.
	if change.ProviderKeys != nil && snap.OwnerUserID != "" {
		id := server.IdentityFromContext(ctx)
		if id == nil || !id.IsUserCredential() || id.UserID != snap.OwnerUserID {
			return protocol.SettingsResult{}, &connectapi.ControllerError{
				Code:    protocol.ErrPermissionDenied,
				Message: "provider keys can only be changed by this agent's owner",
			}
		}
	}

	var (
		normNotify   string
		storedNotify string
		warningLevel float64
	)
	if change.Notify != nil {
		norm, ok := protocol.NormalizeNotify(*change.Notify)
		if !ok {
			return protocol.SettingsResult{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("notify %q is not one of %q, %q", *change.Notify, protocol.NotifyAll, protocol.NotifyResult),
			}
		}
		normNotify = norm
		if norm == protocol.NotifyResult {
			storedNotify = protocol.NotifyResult
		}
	}
	if change.ContextWarning != nil {
		level, ok := protocol.NormalizeContextWarning(*change.ContextWarning)
		if !ok {
			return protocol.SettingsResult{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("context_warning %q is not %q or a number from %g to %g", *change.ContextWarning, protocol.ContextWarningDefault, protocol.ContextWarningMin, protocol.ContextWarningMax),
			}
		}
		warningLevel = level
	}

	// The claude selection lists belong to claude children only, and are
	// validated before anything is stored. A nil list stays absent, an empty
	// one stays none.
	var (
		newClaudeServers []string
		newClaudeTools   []string
	)
	if change.ClaudeMCPServers != nil || change.ClaudeTools != nil {
		field := "claude_mcp_servers"
		if change.ClaudeMCPServers == nil {
			field = "claude_tools"
		}
		if snap.Kind != protocol.KindClaude {
			return protocol.SettingsResult{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: field + " applies only to claude children",
			}
		}
		// ExtraArgs is appended last, so a caller's --tools or
		// --strict-mcp-config wins over the selection flags a relaunch would
		// emit. Refuse the edit rather than store a selection the process does
		// not run with; --mcp-config does not override either flag.
		if flag := claudeToolSelectionOverrideFlag(snap.ExtraArgs); flag != "" {
			return protocol.SettingsResult{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("%s cannot be changed while extra_args carries %s", field, flag),
			}
		}
		if change.ClaudeMCPServers != nil {
			newClaudeServers = claudeOptionList(change.ClaudeMCPServers)
			if err := claudetools.ValidateServers(newClaudeServers); err != nil {
				return protocol.SettingsResult{}, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
			}
		}
		if change.ClaudeTools != nil {
			newClaudeTools = claudeOptionList(change.ClaudeTools)
			if err := claudetools.ValidateTools(newClaudeTools); err != nil {
				return protocol.SettingsResult{}, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
			}
		}
	}

	// A fundi child's own tools, MCP servers and skills: each list is validated
	// against the agent and what it can have before anything is stored.
	toolSel, err := c.validateToolSelection(ctx, snap, change)
	if err != nil {
		return protocol.SettingsResult{}, err
	}

	var ownSecrets []string
	if change.Secrets != nil {
		ownSecrets = append([]string{}, (*change.Secrets)...)
		for _, pattern := range ownSecrets {
			if err := secrets.ValidPattern(pattern); err != nil {
				return protocol.SettingsResult{}, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: err.Error(),
				}
			}
		}
		if len(ownSecrets) > 0 {
			if snap.OwnerUserID == "" {
				return protocol.SettingsResult{}, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: "secrets require an owned agent",
				}
			}
			if snap.Kind == protocol.KindClaude && snap.WorkspaceTools != protocol.WorkspaceToolsRafiki {
				return protocol.SettingsResult{}, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: secretSetNativeRefusal,
				}
			}
			parent, _ := childstore.ParentLabel(snap.Labels)
			if err := c.checkSecretLiterals(ctx, parent, ownSecrets, snap.OwnerUserID); err != nil {
				return protocol.SettingsResult{}, err
			}
		}
	}

	var newExecutors []string
	var newProviderKeys map[string]string
	if change.ProviderKeys != nil {
		if err := c.keys.validateSettings(ctx, snap, *change.ProviderKeys); err != nil {
			return protocol.SettingsResult{}, err
		}
	}
	var rows []executors.Executor
	if change.Executors != nil {
		var named []string
		for _, entry := range *change.Executors {
			if entry = strings.TrimSpace(entry); entry != "" {
				named = append(named, entry)
			}
		}
		if len(named) == 0 {
			return protocol.SettingsResult{}, setRefusal("an executor set cannot be empty; name at least one executor or all")
		}
		if c.execPool != nil {
			rows = c.spawnerCandidateRows(executorOwner{UserID: snap.OwnerUserID})
		} else {
			rows = c.offlineEnrolledRows(executorOwner{UserID: snap.OwnerUserID})
		}
		rows = dropChildOwnedSandboxes(rows)
		// Pool.Live() holds every owner's executors and every executor-disabled
		// or non-admitting row: narrow to the rows that admit THIS child of its
		// owner before resolving refs, so the refusal text names only the
		// operator's usable executors and no foreign row can enter a stored set.
		rows = admittedBySet(rows, snap.Labels, snap.OwnerUserID, true, nil, "")
		if slices.Contains(named, childstore.ExecutorSetAll) {
			if len(named) != 1 {
				return protocol.SettingsResult{}, setRefusal(`"all" cannot be combined with other names`)
			}
			newExecutors = []string{childstore.ExecutorSetAll}
		} else {
			newExecutors = make([]string, 0, len(named))
			for _, entry := range named {
				hit, ok := matchExecutorRef(entry, rows)
				if !ok {
					return protocol.SettingsResult{}, setRefusal("executor %q is not one of your executors; yours: %s", entry, executorDisplayNames(rows))
				}
				if !slices.Contains(newExecutors, hit.ID) {
					newExecutors = append(newExecutors, hit.ID)
				}
			}
		}
		if len(newExecutors) != 1 || newExecutors[0] != childstore.ExecutorSetAll {
			if home := c.persistedHome(childID); home != "" {
				if hit, ok := matchExecutorRef(home, rows); ok && !slices.Contains(newExecutors, hit.ID) {
					return protocol.SettingsResult{}, setRefusal("%s is this agent's home executor and must stay in its set; include it", c.binderDisplayName(hit.ID))
				}
			}
		}
	}

	var legacyIDs []string
	var legacyOK bool
	if change.Executors != nil && snap.ExecutorSet == nil && snap.ExecutorSelector != "" {
		legacyIDs, legacyOK = (&legacyMaterializer{c: c}).ids(snap)
	}

	var (
		beforeSet    []string
		beforeSecret []string
	)
	err = c.st.Update(childID, func(s *childstore.Session) {
		beforeSet = slices.Clone(s.ExecutorSet)
		if beforeSet == nil {
			switch {
			case snap.ExecutorSelector != "" && legacyOK:
				beforeSet = slices.Clone(legacyIDs)
			case snap.ExecutorSelector != "":
				beforeSet = []string{}
			default:
				beforeSet = []string{childstore.ExecutorSetAll}
			}
		}
		beforeSecret = slices.Clone(s.SecretSet)
		if change.Executors != nil {
			s.ExecutorSet = slices.Clone(newExecutors)
			s.ExecutorSelector = ""
		}
		if change.Secrets != nil {
			s.SecretSet = slices.Clone(ownSecrets)
		}
		if change.Notify != nil {
			s.NotifyPolicy = storedNotify
		}
		if change.ContextWarning != nil {
			s.ContextWarning = warningLevel
		}
		if change.ProviderKeys != nil {
			// Merge against the session's CURRENT map under its own lock, so
			// two concurrent partial merges both survive.
			newProviderKeys = c.keys.mergeSettings(s.ProviderKeys, *change.ProviderKeys)
			s.ProviderKeys = copyProviderKeysMap(newProviderKeys)
		}
		if change.ClaudeMCPServers != nil {
			claudeSelectionChanged = claudeSelectionChanged || !sameClaudeList(s.ClaudeMCPServers, newClaudeServers)
			s.ClaudeMCPServers = copyClaudeListValue(newClaudeServers)
		}
		if change.ClaudeTools != nil {
			claudeSelectionChanged = claudeSelectionChanged || !sameClaudeList(s.ClaudeTools, newClaudeTools)
			s.ClaudeTools = copyClaudeListValue(newClaudeTools)
		}
		if toolSel.Tools != nil {
			fundiSelectionChanged = fundiSelectionChanged || !sameClaudeList(s.ToolSet, *toolSel.Tools)
			s.ToolSet = copySetList(*toolSel.Tools)
		}
		if toolSel.MCPServers != nil {
			changed := !sameClaudeList(s.MCPServerSet, *toolSel.MCPServers)
			if snap.Kind == protocol.KindClaude {
				// A claude child's mcp_servers is its gateway list, so it rides
				// the claude selection and the relaunch check, not the fundi
				// engine's tools frame.
				claudeSelectionChanged = claudeSelectionChanged || changed
			} else {
				fundiSelectionChanged = fundiSelectionChanged || changed
			}
			s.MCPServerSet = copySetList(*toolSel.MCPServers)
		}
		if toolSel.Skills != nil {
			fundiSelectionChanged = fundiSelectionChanged || !sameClaudeList(s.SkillSet, *toolSel.Skills)
			s.SkillSet = copySetList(*toolSel.Skills)
		}
	})
	if errors.Is(err, childstore.ErrNotFound) {
		return protocol.SettingsResult{}, notRegisteredErr(childID)
	}
	if err != nil {
		return protocol.SettingsResult{}, fmt.Errorf("set settings: %w", err)
	}
	// A frame reaches only a live fundi engine: an exited child reads the
	// stored choice at its next resume, and another kind has none to tell.
	if fundiSelectionChanged {
		fundiSelectionChanged = isFundiKind(snap.Kind) && c.childLive(childID)
	}

	if change.Executors != nil {
		c.persistExecutorSets([]string{childID})
	}
	settings := childstore.SettingsWrite{ClearSelector: change.Executors != nil && snap.ExecutorSelector != ""}
	if change.Secrets != nil {
		settings.SecretSet = &ownSecrets
	}
	if change.Notify != nil {
		settings.NotifyPolicy = &storedNotify
	}
	if change.ContextWarning != nil {
		settings.ContextWarning = &warningLevel
	}
	var providerKeysWrite map[string]string
	if change.ProviderKeys != nil {
		providerKeysWrite = copyProviderKeysMap(newProviderKeys)
		settings.ProviderKeys = &providerKeysWrite
	}
	if change.ClaudeMCPServers != nil {
		settings.ClaudeMCPServers = &newClaudeServers
	}
	if change.ClaudeTools != nil {
		settings.ClaudeTools = &newClaudeTools
	}
	if toolSel.Tools != nil {
		settings.ToolSet = toolSel.Tools
	}
	if toolSel.MCPServers != nil {
		settings.MCPServerSet = toolSel.MCPServers
	}
	if toolSel.Skills != nil {
		settings.SkillSet = toolSel.Skills
	}
	var persistErr error
	if settings.ClearSelector || settings.SecretSet != nil || settings.NotifyPolicy != nil || settings.ContextWarning != nil || settings.ProviderKeys != nil || settings.ClaudeMCPServers != nil || settings.ClaudeTools != nil ||
		settings.ToolSet != nil || settings.MCPServerSet != nil || settings.SkillSet != nil {
		if c.settingsWriter != nil {
			ctx, cancel := context.WithTimeout(context.Background(), settingsPersistTimeout)
			persistErr = c.settingsWriter.SetChildSettings(ctx, childID, settings)
			cancel()
			if persistErr != nil {
				slog.Error("settings: persist", "childId", childID, "error", persistErr)
			}
		}
	}
	if change.ProviderKeys != nil {
		c.propagateProviderKeysToNative(childID, newProviderKeys, &persistErr)
	}

	if noticeRecipient(snap) {
		if change.Executors != nil && !sameStringSet(beforeSet, newExecutors) {
			added := c.displayNames(onlyIn(newExecutors, beforeSet))
			removed := c.displayNames(onlyIn(beforeSet, newExecutors))
			var now []string
			if len(newExecutors) == 1 && newExecutors[0] == childstore.ExecutorSetAll {
				now = []string{childstore.ExecutorSetAll}
			} else {
				now = c.displayNames(newExecutors)
			}
			c.sendSteer(childID, executorSetChangedNotice(added, removed, now))
		}
		if change.Secrets != nil && !sameStringSet(beforeSecret, ownSecrets) {
			c.sendSteer(childID, secretSetChangedNotice(ownSecrets))
		}
	}

	// The in-memory change is live and already announced, so a persist failure
	// is reported after the notices rather than skipping them.
	if persistErr != nil {
		return protocol.SettingsResult{}, &connectapi.ControllerError{
			Code:    protocol.ErrInternal,
			Message: "settings applied but could not be persisted; they will be lost on a daemon restart: " + persistErr.Error(),
		}
	}
	if tip := toolSel.Tools; tip != nil {
		cp := copySetList(*tip)
		result.ToolSet = &cp
	}
	if tip := toolSel.MCPServers; tip != nil {
		cp := copySetList(*tip)
		result.MCPServerSet = &cp
	}
	if tip := toolSel.Skills; tip != nil {
		cp := copySetList(*tip)
		result.SkillSet = &cp
	}
	if change.Executors != nil {
		cp := slices.Clone(newExecutors)
		result.Executors = &cp
	}
	if change.Secrets != nil {
		cp := append([]string{}, ownSecrets...)
		result.Secrets = &cp
	}
	if change.Notify != nil {
		n := normNotify
		result.Notify = &n
	}
	if change.ContextWarning != nil {
		w := protocol.FormatContextWarning(warningLevel)
		result.ContextWarning = &w
	}
	if change.ProviderKeys != nil {
		cp := copyProviderKeysMap(newProviderKeys)
		result.ProviderKeys = &cp
	}
	if change.ClaudeMCPServers != nil {
		cp := copyClaudeListValue(newClaudeServers)
		result.ClaudeMCPServers = &cp
	}
	if change.ClaudeTools != nil {
		cp := copyClaudeListValue(newClaudeTools)
		result.ClaudeTools = &cp
	}
	if claudeSelectionChanged {
		// A stored edit while claude's own tasks still run applies when they
		// end; say so in the response instead of only holding the relaunch.
		if notice := c.claudeRelaunchPendingNotice(childID); notice != "" {
			result.Warnings = append(result.Warnings, notice)
		}
	}
	return result, nil
}

// settingsMutationLock acquires the controller-wide settings mutation gate.
// The lock spans validation, the in-memory update, persistence and native-row
// propagation so concurrent partial changes land in one order everywhere.
func (c *Controller) settingsMutationLock() func() {
	if c.settingsLock != nil {
		return c.settingsLock()
	}
	c.settingsMu.Lock()
	return c.settingsMu.Unlock
}

// propagateProviderKeysToNative copies parentID's new provider key selection
// onto its live native Task subagent rows, because they spend through the
// parent's session. Other descendants keep their own selection.
func (c *Controller) propagateProviderKeysToNative(parentID string, keys map[string]string, persistErr *error) {
	for _, nativeID := range c.nativeChildrenOf(parentID) {
		if err := c.st.Update(nativeID, func(s *childstore.Session) {
			s.ProviderKeys = copyProviderKeysMap(keys)
		}); err != nil {
			slog.Warn("settings: update native child provider keys", "childId", nativeID, "parentId", parentID, "error", err)
			continue
		}
		if c.settingsWriter == nil {
			continue
		}
		writeKeys := copyProviderKeysMap(keys)
		ctx, cancel := context.WithTimeout(context.Background(), settingsPersistTimeout)
		err := c.settingsWriter.SetChildSettings(ctx, nativeID, childstore.SettingsWrite{ProviderKeys: &writeKeys})
		cancel()
		if err != nil {
			slog.Error("settings: persist native child provider keys", "childId", nativeID, "parentId", parentID, "error", err)
			if persistErr != nil && *persistErr == nil {
				*persistErr = err
			}
		}
	}
}

// executorSetChangedNotice tells an agent its executor set was replaced by an
// operator. now, added and removed are display names; an all set is named all.
func executorSetChangedNotice(added, removed, now []string) string {
	return fmt.Sprintf("EXECUTOR SET CHANGED: your executor set is now %s. Added: %s. Removed: %s. With more than one executor, every workspace tool call must pass executor: \"<name>\".",
		strings.Join(now, ", "), listOrNone(added), listOrNone(removed))
}

// secretSetChangedNotice tells an agent its secret patterns changed. It names
// patterns only, never a value.
func secretSetChangedNotice(patterns []string) string {
	return fmt.Sprintf("SECRET SET CHANGED: your secret patterns are now: %s. A secret already handed to a running background job stays in that job's environment.", listOrNone(patterns))
}

// listOrNone joins names with a comma, or answers "none" when there are none.
func listOrNone(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, ", ")
}

// onlyIn returns the entries of a missing from b, in a's order.
func onlyIn(a, b []string) []string {
	var out []string
	for _, item := range a {
		if !slices.Contains(b, item) {
			out = append(out, item)
		}
	}
	return out
}

// sameStringSet reports whether a and b hold the same entries, ignoring order
// but not multiplicity.
func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	sa, sb := slices.Clone(a), slices.Clone(b)
	slices.Sort(sa)
	slices.Sort(sb)
	return slices.Equal(sa, sb)
}
