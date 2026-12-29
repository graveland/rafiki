// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"

	tea "charm.land/bubbletea/v2"
	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/clientstate"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui"
)

// shapingFlags are the flags that DECIDE what child gets spawned. Passing any
// of them is a statement of intent, so create honours it rather than asking
// again in a form.
//
// Deliberately not every flag: --kill-on-exit says what happens when the TUI
// quits, not what to spawn, so it does not suppress the form. The NAME is not
// here either -- it is a positional, and len(args) covers it.
var shapingFlags = []string{
	"model", "kind", "cwd", "preset", "detached",
	"executor", "executor-selector", "executors", "home", "session", "fork", "fork-from", "from-tag", "append-system-prompt", "thinking",
	"prefill-files", "pymodule", "compact", "key", "parent",
	// A declared claude tool selection decides what to spawn like any other
	// shaping flag, so create goes straight to spawning rather than asking in
	// a form. `-i` still opens the form and prefills the Claude's-own-tools
	// row with what these flags named.
	"claude-mcp-servers", "claude-tools",
}

// wantsCreateForm decides whether `rafiki create` should ask.
//
// The rule is "nothing to go on", not "no arguments": bare create is the fast
// path to an agent and passing --model or a name already says what you want,
// so only a genuinely empty invocation opens the form. -i forces it either
// way, which is how you get the form WITH a prefill.
//
// A form cannot render into a pipe, so a non-TTY always spawns directly --
// otherwise `rafiki create` in a script would hang on a screen nobody sees.
// isTTY is a parameter rather than a call to isStdinTTY, so the rule itself is
// testable: `go test` has no terminal, so an internal check would make every
// case that expects a form SKIP -- and a suite that silently skips looks
// exactly like one that passes.
func wantsCreateForm(cmd *cobra.Command, args []string, isTTY bool) bool {
	if !isTTY {
		return false
	}
	if forced, _ := cmd.Flags().GetBool("interactive"); forced {
		return true
	}
	if len(args) > 0 {
		return false
	}
	for _, name := range shapingFlags {
		if f := cmd.Flags().Lookup(name); f != nil && f.Changed {
			return false
		}
	}
	return true
}

// wantsSessionExecutor reports whether the FORM path should stand up this
// machine as a workspace before opening the cockpit. Extracted so the rule is
// testable without a terminal or a real session executor.
//
// The kind gate is the point: a launch-required kind (anything but fundi) can
// never be served by the local session executor -- it never advertises any
// LaunchKinds -- so offering this box as a workspace for one is pure waste
// and, worse, pins nothing that could ever match. This is the same
// kind-aware gating runCreate's flag branch applies before ever touching
// --executor-selector's precedence (see docs/plans/2026-09-06-executor-selection-design.md
// §1 and §5). If the user cycles the kind row inside the form, the spawn's
// executor is decided per-spawn by the cockpit (buildSpawnRequest), not by
// what was stood up here.
func wantsSessionExecutor(reqSelector, executorRef, kind string, noLocalExecutor bool) bool {
	if reqSelector != "" || executorRef != "" || noLocalExecutor {
		return false
	}
	return kind == protocol.KindFundi
}

// runCreateForm opens the cockpit on its create form, prefilled from the
// request `create` had already assembled -- so the defaults, the preset and
// any environment fallbacks are all visible and editable rather than silently
// applied.
//
// The form spawns through the Connect plane and lands on the new child, which
// is exactly what create does after a flag-driven spawn. The session executor
// this may stand up is gated by wantsSessionExecutor: fundi-only, and never
// when the caller already named an executor or opted out. One session
// executor covers every spawn issued from this cockpit for its whole lifetime
// (below), matching runCreate's undetached case -- the TUI only returns when
// the user quits, so a deferred stop here never outlives the children it was
// serving.
func runCreateForm(cmd *cobra.Command, req protocol.SpawnRequest, noLocalExecutor bool) error {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	// Before installing TUI logging, so a bad value fails on a clean terminal.
	images, err := imagesFlag(cmd)
	if err != nil {
		return err
	}
	ring, restoreLogging, err := installTUILogging(500)
	if err != nil {
		return err
	}
	defer restoreLogging()

	p := mustProfile(cmd)
	executorSelector := req.ExecutorSelector
	if wantsSessionExecutor(req.ExecutorSelector, req.ExecutorRef, req.Kind, noLocalExecutor) {
		selector, stop, err := startSessionExecutor(cmdCtx(cmd), req.Cwd, p)
		if err != nil {
			return fmt.Errorf("this machine could not join as a workspace: %w", err)
		}
		executorSelector = selector
		defer stop()
	}

	opts, err := createFormCockpitOptions(p, req, ep, images, executorSelector)
	if err != nil {
		return err
	}
	m := tui.NewCockpit(opts)
	// The form's key row shows the provider key selection the request already
	// resolved (explicit --key, else profile keys), and a fork/switch request
	// carries only its explicit entries. The rest of the selection still rides
	// the spawn.
	m.SeedCreateProviderKeys(req.ProviderKeys)

	_, runErr := tea.NewProgram(m).Run()
	if runErr != nil {
		ring.Dump()
	}
	if err := finishCockpit(m, runErr); err != nil {
		return err
	}
	// The child set changed if anything was created, so a cached TAB answer is
	// stale either way.
	dropChildCompletionCache(cmd)
	return nil
}

// createFormCockpitOptions builds the cockpit options for the create form. The
// two MCP declarations are separate on purpose: CreateDefaults.MCPServers is
// the initial form's preset-aware set (absent when the preset states one, so
// the daemon applies it), while ProfileMCPServers is the profile's own set,
// which the forms opened afterwards (`n`, fork, switch, search fork) carry
// because they hold no preset.
func createFormCockpitOptions(p profile.Resolved, req protocol.SpawnRequest, ep connectEndpoint, images, executorSelector string) (tui.Options, error) {
	profileMCPServers, err := profileMCPServerSet(p)
	if err != nil {
		return tui.Options{}, err
	}
	return tui.Options{
		HTTPClient:  ep.httpClient,
		BaseURL:     ep.baseURL,
		OpenCreate:  true,
		ProfileName: p.Name,
		// ExecutorSelector is the caller's own --executor-selector when one was
		// given -- a declared policy that must keep applying to every kind,
		// exactly as the flag branch does -- and the session executor's
		// selector otherwise, which is fundi-only by construction now. The
		// distinction is what buildSpawnRequest switches on; without it the
		// session selector would either pin a launch-required kind to a machine
		// that cannot serve it or a declared selector would be silently
		// dropped on the same kind.
		ExecutorSelector:         executorSelector,
		ExecutorSelectorFromFlag: req.ExecutorSelector != "",
		ShowProfileBadge:         multipleProfilesConfigured(),
		CreateDefaults:           createFormDefaults(req),
		ProfileMCPServers:        profileMCPServers,
		Images:                   images,
		// The secrets row seeds from the set the last spawn on this profile
		// sent, exactly as the model and executor rows do. The accessor is
		// injected because client state belongs to the caller.
		LastSecrets: func() ([]string, bool) { return clientstate.LastSecretsFor(p.Name) },
	}, nil
}

// createFormDefaults prefills the form with exactly what a bare create would
// have spawned: the request `create` already assembled. req.Model already
// carries the whole precedence chain, including the remembered model -- see
// buildSpawnRequest. An explicit --executor (only reachable here with -i,
// since the flag suppresses the form on its own) is what the form shows and
// what it sends, not something the spawn quietly does differently. The preset
// resolves in the daemon (Controller.Spawn applies it first), so the form
// sends the NAME and the model prefill stays empty under one -- the daemon
// resolves the preset's model.
func createFormDefaults(req protocol.SpawnRequest) tui.SpawnDefaults {
	return tui.SpawnDefaults{
		Name:     req.Name,
		Kind:     req.Kind,
		Model:    req.Model,
		Executor: req.ExecutorRef,
		Cwd:      req.Cwd,
		// MaxCost travels too: without it `create -i --max-cost 5` opened a
		// form whose budget row was blank, so the declared cap was silently
		// dropped by the spawn the form then issued. Declared outranks the
		// remembered budget, which the form seeds underneath it.
		MaxCost: req.MaxCost,
		Preset:  req.Preset,
		// WorkspaceTools travels for the same reason MaxCost does: without it
		// `create -i --workspace-tools rafiki` opened a form whose workspace
		// tools row read native, so the declared mode was silently dropped by
		// the spawn the form then issued. Empty (the flag never passed) leaves
		// the row on its native default.
		WorkspaceTools: req.WorkspaceTools,
		// Secrets travels for the same reason: a value the caller declared
		// (flag, preset or profile) is a decision, so the form shows it rather
		// than seeding the remembered one underneath it. nil stays nil, which
		// is ABSENT: the row seeds from the remembered value and the daemon
		// still decides.
		Secrets: req.Secrets,
		// MCPServers travels for the same reason: the form has no row for it, so
		// dropping the profile's or preset's set here would spawn an agent with
		// ALL servers. nil stays ABSENT so the daemon's own rules apply.
		MCPServers: declaredMCPServers(req.MCPServers),
		// ClaudeMCPServers and ClaudeTools travel the same way: with -i the
		// form's Claude's-own-tools row opens holding what the flags declared
		// instead of dropping them on the form path. nil stays ABSENT, so the
		// daemon's choice stands; an explicit none stays present-empty.
		ClaudeMCPServers: declaredClaudeList(req.ClaudeMCPServers),
		ClaudeTools:      declaredClaudeList(req.ClaudeTools),
	}
}

// declaredClaudeList copies a request's tri-state claude tool list into the
// form's tri-state pointer: nil stays nil (absent), the empty set stays
// present-empty.
func declaredClaudeList(set *[]string) *[]string {
	if set == nil {
		return nil
	}
	out := append([]string{}, (*set)...)
	return &out
}

// declaredMCPServers turns the request's tri-state slice into the form's
// tri-state pointer: nil stays nil (absent), the empty set stays present-empty.
func declaredMCPServers(set []string) *[]string {
	if set == nil {
		return nil
	}
	out := append([]string{}, set...)
	return &out
}
