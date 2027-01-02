package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/clientstate"
	"go.graveland.dev/rafiki/pkg/compactfork"
	"go.graveland.dev/rafiki/pkg/costfmt"
	"go.graveland.dev/rafiki/pkg/executors"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/modelquery"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/prefill"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/pymodules"
	"go.graveland.dev/rafiki/pkg/secrets"
)

func newCreateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "create [name]",
		Aliases: []string{"cr"},
		Short:   "Spawn a new child and attach the rafiki TUI to it",
		Long: `Spawn a new child via the controller, then open the rafiki TUI driving it.

When the TUI quits (Ctrl+C, Ctrl+D), rafiki asks whether to terminate the
session or leave it running. Use --kill-on-exit or --keep-on-exit to skip the
prompt and choose explicitly.

With --detached, rafiki create spawns the child and exits without attaching.
The child runs in the background; reattach later with 'rafiki attach <name>'.

--cwd defaults to the current directory. Specify explicitly to override.

Run with no arguments, rafiki create opens a form: pick the kind, search models
by name, and filter or sort them by cost, context, capability and benchmark
score (^S). The form is prefilled with exactly what a bare create would have
spawned, so pressing enter is the same as not using it. Pass anything that
shapes the child -- a name, --model, --kind, --cwd, --preset, -d -- and create
spawns directly instead; -i opens the form anyway, prefilled.

Kind precedence, strongest first:
  --kind (refused if it conflicts with the preset's kind)
  the named preset's kind (the preset resolves in the daemon)
  the resolved profile's kind
  the kind last spawned from this profile (remembered per profile)
  fundi (default)

With --preset, the preset resolves IN THE DAEMON: it supplies the kind, model,
tools, prompt and budgets, and the client sends only the preset name and the
preset's kind. --model still overrides the preset's model; a profile or
remembered model is deliberately NOT sent -- a preset is a request, a profile
default is ambient, and sending one would make the preset's model permanently
unreachable.

Without a preset, model precedence, strongest first:
  --model
  the resolved profile's model
  the model last spawned for this kind (remembered per profile and kind)
  the daemon's default

Secret precedence, strongest first:
  --secrets (a comma list of names and globs, "all", or "none" for none)
  the named preset's secrets (the daemon applies it; the field stays absent)
  the resolved profile's "secrets" key
  the set last spawned from this profile (remembered per profile)
  unset: the daemon's default, which is a copy of the spawner's set (none for
  a top-level spawn)

A secret set is a filter on NAMES, not a value: it resolves nothing at spawn.
The child may use a definition only if it matches its own set AND every
ancestor's. Define secrets with 'rafiki secret put' and seal values with
'rafiki secret set' (see 'rafiki secret --help').

Provider key precedence, strongest first:
  --key <provider>/<name> (repeatable; <provider>/central names the daemon's key)
  the named preset's provider_keys
  the resolved profile's "keys" table
  the daemon's default key, then its central key

A fork or model switch (a spawn carrying --fork-from, --from-tag or a
source-carrying field) sends only explicit --key entries: the daemon ranks the
source's key above the preset, the default and central, and a profile's keys
must never be merged into that request.

The form also reopens on the kind, model, executor and max-cost last spawned
from this profile, each below anything the caller declared.

Labels: --label flags are merged over the resolved profile's labels, with the
flags winning on a key collision.

--kind script spawns a script child: a saved pymodule run as the child's
process, no model attached. Pass --pymodule <repo>:<script> (repo "local" or
a registered repo's name) and put the script's argv after --:

  rafiki create -d --kind script --pymodule local:driver -- --fast 5

The child's name defaults to the script's name; a positional argument before
-- still names it. Model, tools, prompts and session flags do not apply to a
script child and are refused by the daemon.

--claude-mcp-servers and --claude-tools choose what a claude child loads from
Claude Code itself: its own MCP servers (by server or server/tool) and its
built-in tools. Each takes a comma list, "all", or "none" for none; a flag
that is not given sends nothing, so a preset's value or the daemon's default
applies. Both are refused for any other kind. They are a different setting
from --mcp-servers, which selects the servers rafiki provides.

Set these defaults on a profile, not an environment variable: see
'rafiki profile show' and 'rafiki profile add --help'.`,

		Args: validateCreateArgs,
		RunE: runCreate,
	}
	addSpawnFlags(cmd)
	cmd.Flags().BoolP("detached", "d", false, "Spawn without attaching; the child runs in the background")
	cmd.Flags().BoolP("interactive", "i", false,
		"Choose the agent's settings in a form, with model search and filtering")
	cmd.Flags().Bool("kill-on-exit", false, "Terminate the session when the TUI quits (skips exit prompt)")
	cmd.Flags().Bool("keep-on-exit", false, "Always keep the session running on exit (skips exit prompt)")
	cmd.MarkFlagsMutuallyExclusive("kill-on-exit", "keep-on-exit")
	cmd.Flags().String("images", "auto", "Inline image thumbnails: auto (Kitty graphics on iTerm2 ≥ 3.7.0, ghostty, kitty), kitty (force), off")
	cmd.Flags().StringP("preset", "p", "", "Apply a named preset from `rafiki preset list` (also settable via a profile's `preset` field)")
	cmd.Flags().String("pymodule", "", "--kind script only: the pymodule to run as the child, as <repo>:<script> (e.g. local:driver); repo is \"local\" or a registered repo's name. Everything after -- is passed to the script as argv")
	// The form has no script-spec field, and -i with --pymodule would otherwise
	// refuse through the form branch with a "pass --pymodule" the caller had
	// already passed. Refuse at parse time instead, like --prefill-files above.
	cmd.MarkFlagsMutuallyExclusive("interactive", "pymodule")
	// The form has no home row and cannot show what a --home would send, so
	// accepting both would parse the flag and then silently drop it on the form
	// path. Refuse at parse time instead, like --prefill-files above.
	cmd.MarkFlagsMutuallyExclusive("interactive", "home")
	// The form has no executors row either, so --executors would be parsed and
	// then silently dropped on the form path.
	cmd.MarkFlagsMutuallyExclusive("interactive", "executors")
	cmd.Flags().String("prefill-files", "",
		"File listing files the child reads before its first turn (one per line; path[:N-M] or a glob; '-' for stdin, only with --detached). fundi: read before turn 1; claude: added to its system prompt as files to read first.")
	// The create form cannot carry a pre-fill (pkg/tui's SpawnRequest has no
	// such field), so accepting both would parse the list and then silently
	// drop it on the form path. Refuse at parse time instead.
	cmd.MarkFlagsMutuallyExclusive("interactive", "prefill-files")
	_ = cmd.RegisterFlagCompletionFunc("preset", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		// Best-effort over Connect: a completion handler must never exit or
		// print, so every failure — endpoint, network, daemon — degrades to
		// "no candidates" by design.
		ep, err := newConnectEndpoint(cmd)
		if err != nil {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		ctx, cancel := context.WithTimeout(cmdCtx(cmd), completionDeadline)
		defer cancel()
		resp, err := ep.control().ListPresets(ctx, connect.NewRequest(&rafikiv1.ListPresetsRequest{}))
		if err != nil {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		names := make([]string, 0, len(resp.Msg.GetRows()))
		for _, r := range resp.Msg.GetRows() {
			names = append(names, r.GetName())
		}
		return names, cobra.ShellCompDirectiveNoFileComp
	})
	return cmd
}

// addSpawnFlags registers the shared spawn-related flags on cmd.
func addSpawnFlags(cmd *cobra.Command) {
	addPinFlags(cmd)
	cmd.Flags().String("cwd", "", "Working directory, must be absolute (defaults to current directory)")
	cmd.Flags().String("kind", "", "Agent kind: fundi (default; native fundi runtime, needs a provider-qualified --model) or claude (Claude Code); also settable via a profile's `kind` field")
	cmd.Flags().String("config-dir", "", "CLAUDE_CONFIG_DIR for --kind claude ONLY; ignored by --kind fundi")
	cmd.Flags().String("append-system-prompt", "", "Append text to the agent's system prompt (any kind); the profile's append-system-prompt.md, if present, is prepended to this")
	cmd.Flags().StringP("model", "m", "", "Model (e.g. anthropic/claude-sonnet-4); also settable via a profile's `model` field")
	cmd.Flags().String("thinking", "", "Thinking level: off|low|medium|high|xhigh")
	cmd.Flags().Bool("no-session", false, "Run in ephemeral mode (no session file)")
	cmd.Flags().String("session", "", "Resume an existing session.jsonl by path")
	cmd.Flags().String("fork", "", "Fork from an existing session.jsonl by path")
	cmd.Flags().String("fork-from", "", "Start from a point in another child's conversation history: <child> or <child>@m:<ordinal>; an empty cursor means its last completed turn (kind is forced to fundi)")
	cmd.Flags().String("from-tag", "", "Start from the node a tag names (see `rafiki tag add`); kind is forced to fundi")
	cmd.Flags().Bool("compact", false,
		"when the borrowed history exceeds --model's context window, compact it on the source's model\n"+
			"first (spawns a temporary helper child); without it an over-window fork is refused. A window\n"+
			"the daemon cannot resolve — including a source with no completed turn — never refuses")
	cmd.Flags().Bool("no-extensions", false, "Disable extension discovery")
	cmd.Flags().StringSlice("extension", nil, "Load an extension (repeatable)")
	cmd.Flags().Bool("verbose", false, "Verbose startup")
	cmd.Flags().StringSlice("extra-arg", nil, "Extra pi arg (repeatable)")
	cmd.Flags().StringSlice("skills-dir", nil, "Additional skills directory for --kind fundi (repeatable)")
	cmd.Flags().String("mcp-config", "", "Path to .mcp.json for --kind fundi (default: <cwd>/.mcp.json, else $RAFIKI_MCP_CONFIG or <config dir>/mcp.json)")
	cmd.Flags().StringArray("label", nil, "Label as k=v (repeatable); also see a profile's `labels` field")
	cmd.Flags().Bool("forward-env", true, "Forward the caller's environment to the pi child (merged with daemon env; caller wins on duplicates)")
	cmd.Flags().Bool("record-requests", false, "Record raw LLM API requests and responses for debugging")
	cmd.Flags().String("passthrough-auth", envOr("RAFIKI_CLAUDE_PASSTHROUGH", ""),
		"--kind claude only: who gets billed for a daraja-routed child: auto (default) bills your own\n"+
			"Claude subscription when the model resolves to Anthropic, off always bills the daemon's key,\n"+
			"on always bills the subscription (also see RAFIKI_CLAUDE_PASSTHROUGH)")
	cmd.Flags().String("parent", "", "Child id of the spawning parent (records rafiki/parent and rafiki/root)")
	cmd.Flags().Int("max-depth", -1, "how many further levels of agents this child may spawn (0 = none; default 1). Bounded absolutely by the daemon's RAFIKI_MAX_DEPTH")
	maxCostHelp := "USD budget for this child's whole subtree (unset = unlimited)"
	if cur := clientstate.LoadScoped(clientstate.Scope{}).Currency; cur != nil && cur.Rate > 0 && cur.Code != "" {
		maxCostHelp = fmt.Sprintf(
			"budget for this child's whole subtree, in %s (unset = unlimited); see `rafiki config`",
			cur.Code)
	}
	cmd.Flags().Float64("max-cost", -1, maxCostHelp)
	cmd.Flags().Int("max-children", -1, "simultaneously live agents allowed beneath this child (default 10)")
	cmd.Flags().String("notify", "", "when this agent's progress wakes its spawner: all (default) or result")
	cmd.Flags().Bool("skip-derived-index", false, "Do not embed or summarise this agent's conversations (nor its descendants'); keyword search still works")
	cmd.Flags().String("executor-selector", paths.Get(paths.ExecutorSelector),
		"label selector choosing an executor from the daemon's pool to run this agent's filesystem and shell tools on (e.g. owner=brent,env=home); also see RAFIKI_EXECUTOR_SELECTOR")
	cmd.Flags().String("executor", paths.Get(paths.Executor),
		"target one specific executor by its machine name or id (e.g. greyshift); mutually exclusive with --executor-selector; also see RAFIKI_EXECUTOR")
	cmd.MarkFlagsMutuallyExclusive("executor", "executor-selector")
	cmd.Flags().StringSlice("executors", nil,
		"executors this agent may address, by machine name, id or \"all\" (comma-separated or repeated); mutually exclusive with --executor-selector")
	// A set plus a selector would let the request name executors outside the
	// set, so the daemon would have two competing answers to "which executors".
	cmd.MarkFlagsMutuallyExclusive("executors", "executor-selector")
	cmd.Flags().String("secrets", "",
		"named secrets this agent may use: comma-separated names and globs, \"all\", or \"none\" (default: the preset's set, else the profile's `secrets`, else the set last spawned from this profile)")
	cmd.Flags().String("mcp-servers", "",
		"MCP servers this agent may use: comma-separated definition and central entry names, server/tool for single tools, and globs, \"all\", or \"none\" (default: the preset's set, else the profile's `mcp_servers`, else all)")
	_ = cmd.RegisterFlagCompletionFunc("mcp-servers", completeMCPServersFlag)
	cmd.Flags().String("claude-mcp-servers", "",
		"Claude Code's own MCP servers this agent gets: names or server/tool, 'all' or 'none' (claude only)")
	cmd.Flags().String("claude-tools", "",
		"Claude Code's built-in tools this agent gets, 'all' or 'none' (claude only)")
	cmd.Flags().StringArray("key", nil,
		"provider key selection as <provider>/<name>, or <provider>/central (repeatable; default: the preset's provider_keys, else the profile's keys)")
	_ = cmd.RegisterFlagCompletionFunc("key", completeKeyFlag)
	_ = cmd.RegisterFlagCompletionFunc("secrets", func(c *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		// A comma list completes its last element and keeps the typed prefix,
		// the same shape --executors uses.
		head, last := "", toComplete
		if i := strings.LastIndex(toComplete, ","); i >= 0 {
			head, last = toComplete[:i+1], toComplete[i+1:]
		}
		cands := append(secretNameCompletions(c, last), secretSetLiterals...)
		out := make([]string, 0, len(cands))
		for _, cand := range filterByPrefix(cands, last) {
			out = append(out, head+cand)
		}
		return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveNoSpace
	})
	cmd.Flags().Bool("no-local-executor", false,
		"do not offer this machine as a workspace; nothing here joins the daemon's executor pool for this session")
	cmd.Flags().String("home", "",
		"executor where --cwd applies and CLAUDE.md is read from; defaults to this machine when it is eligible")
	cmd.Flags().String("workspace-tools", "",
		"claude only: rafiki replaces the built-in file and shell tools with rafiki's executor-routed ones; "+
			"omitted means the daemon's default (rafiki wherever it can serve that, the built-ins otherwise), "+
			"and native pins the built-ins")

	_ = cmd.RegisterFlagCompletionFunc("cwd", func(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
		return nil, cobra.ShellCompDirectiveFilterDirs
	})
	_ = cmd.RegisterFlagCompletionFunc("session", func(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
		return []string{"jsonl"}, cobra.ShellCompDirectiveFilterFileExt
	})
	_ = cmd.RegisterFlagCompletionFunc("fork", func(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
		return []string{"jsonl"}, cobra.ShellCompDirectiveFilterFileExt
	})
	_ = cmd.RegisterFlagCompletionFunc("fork-from", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		// Past the child id there is nothing to offer for cursors: they are
		// ordinals read off a transcript, not names.
		if strings.Contains(toComplete, "@") {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		return completeChildren(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
	})
	_ = cmd.RegisterFlagCompletionFunc("from-tag", completeTagNames)
	_ = cmd.RegisterFlagCompletionFunc("thinking", cobra.FixedCompletions([]string{"off", "low", "medium", "high", "xhigh"}, cobra.ShellCompDirectiveNoFileComp))
	// Scoped to --kind: a claude child cannot resolve an OpenRouter slash id, and
	// the fundi child cannot resolve one of claude's provider-local ids. Offering
	// the union produces a child that spawns and attaches and then never
	// answers. cobra has already parsed any --kind appearing earlier on the
	// line by the time this runs, but an UNSET --kind flag does NOT mean
	// "fundi": since Task 10, the effective default comes from the resolved
	// profile's `kind` field (see resolveKind/buildSpawnRequest). Resolving the
	// same way here keeps a profile with `kind = "claude"` from being offered
	// fundi-only OpenRouter ids when --kind was never passed on the line.
	_ = cmd.RegisterFlagCompletionFunc("model", func(c *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		flagKind, _ := c.Flags().GetString("kind")
		profileKind, profileName := "", ""
		// Best-effort, matching --preset's completion above: a completion
		// handler must never exit or print, so a misconfigured profile
		// degrades to resolveKind("", "", "") -- which falls back to
		// protocol.KindFundi -- rather than failing the completion.
		if p, err := resolveProfile(c); err == nil {
			profileKind, profileName = p.Kind, p.Name
		}
		kind := resolveKind(flagKind, profileKind, clientstate.LastKindFor(profileName))
		// A fork is the one statement that overrides a resolved kind (buildSpawnRequest
		// forces fundi), so the candidates follow it — a remembered claude
		// kind must not offer Anthropic-only ids for `create --fork-from`.
		if kind != protocol.KindFundi {
			if f, _ := c.Flags().GetString("fork-from"); f != "" {
				kind = protocol.KindFundi
			} else if t, _ := c.Flags().GetString("from-tag"); t != "" {
				kind = protocol.KindFundi
			}
		}
		return completeModel(c, kind, toComplete), cobra.ShellCompDirectiveNoFileComp
	})
	_ = cmd.RegisterFlagCompletionFunc("executors", func(c *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		flagKind, _ := c.Flags().GetString("kind")
		profileKind, profileName := "", ""
		if p, err := resolveProfile(c); err == nil {
			profileKind, profileName = p.Kind, p.Name
		}
		kind := resolveKind(flagKind, profileKind, clientstate.LastKindFor(profileName))
		// A comma list completes its last element and keeps the typed prefix.
		head, last := "", toComplete
		if i := strings.LastIndex(toComplete, ","); i >= 0 {
			head, last = toComplete[:i+1], toComplete[i+1:]
		}
		cands := append(completeExecutor(c, kind, last), childstore.ExecutorSetAll)
		out := make([]string, 0, len(cands))
		for _, cand := range filterByPrefix(cands, last) {
			out = append(out, head+cand)
		}
		return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveNoSpace
	})
	_ = cmd.RegisterFlagCompletionFunc("executor", func(c *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		flagKind, _ := c.Flags().GetString("kind")
		profileKind, profileName := "", ""
		if p, err := resolveProfile(c); err == nil {
			profileKind, profileName = p.Kind, p.Name
		}
		kind := resolveKind(flagKind, profileKind, clientstate.LastKindFor(profileName))
		return completeExecutor(c, kind, toComplete), cobra.ShellCompDirectiveNoFileComp
	})
}

// validateCreateArgs accepts the child's optional name positional plus —
// for a script spawn — the script's argv after `--`. The strictness the old
// MaximumNArgs(1) enforced (one positional at most) is kept for the name;
// the after-`--` tail is allowed only when it can be script argv, judged as
// far as flags allow here (a kind arriving from a PROFILE is re-checked in
// buildSpawnRequest, where the profile is resolved anyway).
func validateCreateArgs(cmd *cobra.Command, args []string) error {
	nameArgs, scriptArgs := splitCreatePositionals(cmd, args)
	if len(nameArgs) > 1 {
		return fmt.Errorf("accepts at most 1 arg for the child's name, received %d", len(nameArgs))
	}
	if len(scriptArgs) > 0 {
		flagKind, _ := cmd.Flags().GetString("kind")
		if flagKind != "" && flagKind != protocol.KindScript {
			return fmt.Errorf("arguments after -- are the script child's argv and require --kind script")
		}
	}
	return nil
}

// splitCreatePositionals splits create's positional args at `--`: anything
// before it names the child (at most one, enforced by validateCreateArgs),
// anything after it is the script child's argv. No `--` means every
// positional is a name candidate.
func splitCreatePositionals(cmd *cobra.Command, args []string) (nameArgs, scriptArgs []string) {
	if dash := cmd.ArgsLenAtDash(); dash >= 0 && dash <= len(args) {
		return args[:dash], args[dash:]
	}
	return args, nil
}

// Extracted so tests exercise this resolution rather than reimplementing it —
// an inlined copy in a test passes no matter what the real command reads.
// resolvePresetName returns the preset to apply: the --preset flag if given,
// else the resolved profile's `preset` field.
// Extracted so tests exercise this resolution rather than reimplementing it —
// an inlined copy in a test passes no matter what the real command reads.
func resolvePresetName(cmd *cobra.Command) string {
	if name, _ := cmd.Flags().GetString("preset"); name != "" {
		return name
	}
	return mustProfile(cmd).Preset
}

// resolveKind picks the agent kind. Extracted so the precedence is testable
// without building a whole cobra command — an inlined copy in a test passes no
// matter what the real command reads.
//
// The remembered kind is the WEAKEST input on purpose: --kind and a profile's
// `kind` field are declarations, this is an inference from what happened last
// time, and a preset's kind (applied later, in the daemon) outranks all three.
//
// `script` is never taken from the memory: a script child is spawnable only
// with a pymodule spec the memory does not carry, so replaying the kind would
// build a request the CLI has to refuse. RememberKind refuses to store it in
// the first place; this is the second guard, because a hand-edited state file
// must not be able to make every bare create fail.
func resolveKind(flagKind, profileKind, remembered string) string {
	if flagKind != "" {
		return flagKind
	}
	if profileKind != "" {
		return profileKind
	}
	if remembered != "" && remembered != protocol.KindScript {
		return remembered
	}
	return protocol.KindFundi
}

// resolveModel picks the model. See docs/plans/2026-09-04-client-profiles-plan.md
// Task 10 before reordering anything here. The named preset no longer takes
// part in this chain: it now resolves in the daemon, which applies the
// preset's model before any field the client sends.
//
// The profile default sits above the remembered model deliberately: a profile
// default is a declaration, the remembered model an inference from what
// happened last time and must never override a declaration.
func resolveModel(flagModel, profileModel, remembered string) string {
	for _, candidate := range []string{flagModel, profileModel, remembered} {
		if candidate != "" {
			return candidate
		}
	}
	return ""
}

// resolveSecrets picks the child's secret set. Extracted beside resolveKind so
// the precedence is testable without a whole cobra command.
//
// The chain is --secrets > the preset's set > the profile's `secrets` key >
// the set remembered for this profile > unset (the field stays absent, so the
// daemon's default applies: a copy of the spawner's set, none at top level).
//
// A preset that SETS the field wins over the profile and the memory, and the
// request then leaves the field ABSENT: the daemon applies the preset's own set
// (applyPreset fills it only when the request is absent), so sending the same
// value back would be a second copy of one answer. A nil flag, preset and
// profile value mean "not declared"; a non-nil empty set is an explicit "none"
// and is sent as such.
func resolveSecrets(flagSet *[]string, presetSet *[]string, profileSet []string, remembered []string, rememberedOK bool) *[]string {
	if flagSet != nil {
		return flagSet
	}
	if presetSet != nil {
		return nil
	}
	if profileSet != nil {
		return &profileSet
	}
	if rememberedOK {
		return &remembered
	}
	return nil
}

// spawnCarriesSource reports whether a spawn is a fork or model switch: the
// four fields whose daemon-side source rule outranks the preset, default and
// central keys. A client with a profile must not merge its keys into one.
func spawnCarriesSource(req protocol.SpawnRequest) bool {
	return req.ForkFrom != nil || req.FromTag != "" ||
		req.CarrySchedulesFrom != "" || req.AdoptChildrenFrom != ""
}

// resolveCreateProviderKeys merges a create's explicit --key entries, the
// preset's selection and the profile's keys. Explicit wins over the preset,
// and the preset wins over the profile; a preset's provider is never
// overwritten by a profile key. A fork or switch keeps only explicit entries.
// A spawn that names a parent (`--parent`) also keeps only explicit entries:
// a child inherits its parent's selection and the daemon refuses an explicit
// selection there, so merging the profile's keys would fail every `--parent`
// create from a profile with keys. An empty result is nil so the wire field
// stays absent.
func resolveCreateProviderKeys(req protocol.SpawnRequest, presetKeys, profileKeys map[string]string) map[string]string {
	explicit := req.ProviderKeys
	if spawnCarriesSource(req) || req.ParentChildID != "" {
		if len(explicit) == 0 {
			return nil
		}
		out := make(map[string]string, len(explicit))
		for provider, name := range explicit {
			out[provider] = name
		}
		return out
	}
	out := make(map[string]string, len(explicit)+len(profileKeys))
	for provider, name := range explicit {
		out[provider] = name
	}
	for provider, name := range profileKeys {
		if _, set := out[provider]; set {
			continue
		}
		if presetKeys != nil {
			if _, set := presetKeys[provider]; set {
				continue
			}
		}
		out[provider] = name
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// createFormParentRefusal refuses the interactive create form for a spawn that
// names a parent: the form builds its own request and has no parent field, so
// a form spawn would silently drop the parent (and, with it, the parent's
// inherited provider-key selection). A bare `create --parent` takes the direct
// path because "parent" is a shaping flag; only -i can reach this.
func createFormParentRefusal(req protocol.SpawnRequest) error {
	if req.ParentChildID != "" {
		return errors.New("--parent cannot be used with the create form; drop --interactive to spawn directly")
	}
	return nil
}

// createFormMCPRefusal decides what a declared --mcp-servers does to the
// create form: the form has no MCP server row, so the flag takes the direct
// path rather than opening a form that would silently drop it, and an explicit
// --interactive is refused. suppress is true only for a bare declaration.
func createFormMCPRefusal(cmd *cobra.Command) (suppress bool, err error) {
	if !cmd.Flags().Changed("mcp-servers") {
		return false, nil
	}
	if interactive, _ := cmd.Flags().GetBool("interactive"); interactive {
		return false, errors.New("--mcp-servers cannot be used with the create form; drop --interactive to spawn directly")
	}
	return true, nil
}

// Both repeatable flags share one accumulator so interleaved text and memory
// flags preserve order. Parsing is deferred to avoid pflag echoing pin bodies
// in flag-value errors.
func addPinFlags(cmd *cobra.Command) {
	var values []pinFlagValue
	cmd.Flags().Var(&pinFlag{values: &values}, "pin", "pinned instruction as WHY=TEXT (repeatable)")
	cmd.Flags().Var(&pinFlag{values: &values, memory: true}, "pin-memory", "pinned memory as WHY=PATH (repeatable)")
}

type pinFlagValue struct {
	raw    string
	memory bool
}

type pinFlag struct {
	values *[]pinFlagValue
	memory bool
}

func (*pinFlag) String() string { return "" }
func (*pinFlag) Type() string   { return "string" }
func (f *pinFlag) Set(raw string) error {
	*f.values = append(*f.values, pinFlagValue{raw: raw, memory: f.memory})
	return nil
}

func parsePinFlags(cmd *cobra.Command) ([]protocol.PinSpec, error) {
	var specs []protocol.PinSpec
	for i, value := range *cmd.Flags().Lookup("pin").Value.(*pinFlag).values {
		why, body, ok := strings.Cut(value.raw, "=")
		flag, form := "--pin", "WHY=TEXT"
		spec := protocol.PinSpec{Why: why, Text: body}
		if value.memory {
			flag, form = "--pin-memory", "WHY=PATH"
			spec.Text, spec.MemoryPath = "", body
		}
		if !ok || strings.TrimSpace(why) == "" || body == "" {
			return nil, fmt.Errorf("pins[%d]: %s requires %s with both parts nonempty", i, flag, form)
		}
		specs = append(specs, spec)
	}
	if err := presets.ValidatePinSpecs(specs); err != nil {
		return nil, err
	}
	return specs, nil
}

// parseSecretsFlag reads --secrets. A nil result means the flag was not given,
// so the chain moves on; a non-nil result is the set to send, and an explicit
// `none` is a non-nil empty set.
func parseSecretsFlag(cmd *cobra.Command) (*[]string, error) {
	if !cmd.Flags().Changed("secrets") {
		return nil, nil
	}
	raw, _ := cmd.Flags().GetString("secrets")
	set, err := profile.ParseSecretSet(raw)
	if err != nil {
		return nil, fmt.Errorf("--secrets: %w", err)
	}
	if set == nil {
		// The flag was given with nothing usable in it. `none` is how a caller
		// asks for the empty set, so an empty value is a mistake, not a
		// synonym.
		return nil, errors.New(`--secrets needs a value: pass a name, a glob, "all", or "none" for the empty set`)
	}
	return &set, nil
}

// parseClaudeListValue reads a --claude-mcp-servers or --claude-tools value
// into the tri-state set the wire and presets carry. A blank value is refused:
// an omitted flag already means "not stated". "none" is a non-nil empty set
// (no names), "all" is the sentinel entry, and a comma list is those entries.
// Entries are checked with the daemon's own rules so a typo fails before any
// dial.
func parseClaudeListValue(flagName, raw string, validate func([]string) error) (*[]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf(`%s needs a value: pass a name, "all", or "none" for the empty set`, flagName)
	}
	if trimmed == "none" {
		empty := []string{}
		return &empty, nil
	}
	entries := splitSettingsList(raw)
	if len(entries) == 0 {
		return nil, fmt.Errorf(`%s needs a value: pass a name, "all", or "none" for the empty set`, flagName)
	}
	if err := validate(entries); err != nil {
		return nil, fmt.Errorf("%s: %w", flagName, err)
	}
	return &entries, nil
}

// parseClaudeListFlag reads one of the two claude tool selection flags. A nil
// result means the flag was not given, so the request sends nothing and the
// daemon's own chain (preset, then default) decides.
func parseClaudeListFlag(cmd *cobra.Command, flagName string, validate func([]string) error) (*[]string, error) {
	if !cmd.Flags().Changed(flagName) {
		return nil, nil
	}
	raw, _ := cmd.Flags().GetString(flagName)
	return parseClaudeListValue("--"+flagName, raw, validate)
}

// claudeToolsRefusal reports why a declared --claude-mcp-servers or
// --claude-tools cannot ride this spawn, or nil when it can.
//
// Only a claude child loads Claude Code's own MCP servers and built-in tools,
// so a flag for another kind is refused rather than sent and quietly ignored:
// an inert flag reads as "it worked" to the caller. It takes the FINAL kind, so
// it must run after applyCreatePreset, for the same reason
// workspaceToolsRefusal does.
func claudeToolsRefusal(kind string, servers, tools *[]string) error {
	if kind == protocol.KindClaude {
		return nil
	}
	if servers != nil {
		return errors.New("--claude-mcp-servers applies only to claude agents")
	}
	if tools != nil {
		return errors.New("--claude-tools applies only to claude agents")
	}
	return nil
}

// parseCreateMCPServersFlag reads --mcp-servers for create. A nil result means
// the flag was not given. "none" is a non-nil empty set, and "all" travels as
// the literal all pattern: the flag is the first link of create's precedence,
// so it must outrank the preset and the profile rather than falling through
// to them.
func parseCreateMCPServersFlag(cmd *cobra.Command) (*[]string, error) {
	if !cmd.Flags().Changed("mcp-servers") {
		return nil, nil
	}
	raw, _ := cmd.Flags().GetString("mcp-servers")
	set, err := parseMCPServersValue("--mcp-servers", raw)
	if err != nil {
		return nil, err
	}
	if set == nil {
		all := []string{secrets.LiteralPattern}
		return &all, nil
	}
	return set, nil
}

// resolveCreateMCPServers picks the MCP server set a create sends. On a fundi
// fork or switch only an explicit --mcp-servers rides: the daemon copies the
// source's edited server set, and a profile- or preset-derived choice would
// count as the caller stating that choice and drop the operator's edit (the
// rule provider keys follow). A claude fork keeps the resolved chain, since the
// daemon does not copy a claude source's servers. A script child has no MCP
// tools, so no profile default rides it either. Every other spawn uses
// resolveMCPServers.
func resolveCreateMCPServers(req protocol.SpawnRequest, flagSet *[]string, presetSet []string, presetSetStated bool, profileSet *[]string) []string {
	if req.Kind == protocol.KindScript || (spawnCarriesSource(req) && req.Kind != protocol.KindClaude) {
		if flagSet != nil {
			return *flagSet
		}
		return nil
	}
	return resolveMCPServers(flagSet, presetSet, presetSetStated, profileSet)
}

// resolveMCPServers picks the MCP server set an ordinary create sends (see
// resolveCreateMCPServers for the fork, script and claude-fork rules):
// --mcp-servers, then the named preset's set, then the profile's
// `mcp_servers` key, then absent (the daemon's default, all). A preset that
// sets the field wins over the profile, and the request then leaves the field
// ABSENT: the daemon applies the preset's own set as a chain link, and sending
// the profile's set too would intersect the two instead. A nil result means
// absent; a non-nil empty slice is the explicit empty set (none).
func resolveMCPServers(flagSet *[]string, presetSet []string, presetSetStated bool, profileSet *[]string) []string {
	if flagSet != nil {
		return *flagSet
	}
	if presetSetStated {
		return nil
	}
	if profileSet != nil {
		return *profileSet
	}
	return nil
}

// rememberCreateSecrets records the set a successful create actually sent, so
// the next bare create replays it.
//
// An ABSENT field is not recorded: the daemon applied a preset, and "the preset
// decided" is not a choice to replay. A non-nil empty set IS recorded, because
// `--secrets none` is a decision, and forgetting it would hand the next create
// back to the daemon's default.
func rememberCreateSecrets(profileName string, sent *[]string) {
	if sent == nil {
		return
	}
	clientstate.RememberSecrets(profileName, *sent)
}

// resolveSpawnModel applies the no-preset model chain (--model already on
// req, then the profile's default, then the remembered per-kind model) —
// except for a script kind: a script child has no model, and the profile's
// default and the remembered model are inferences about LLM children that
// must not ride a script spawn (sending one would be refused as `field
// "model" does not apply to kind "script"` on every spawn for a profile
// that names a default model). An explicitly typed --model still travels:
// the daemon's refusal is the honest answer to a flag the caller chose.
func resolveSpawnModel(req *protocol.SpawnRequest, p profile.Resolved, profileName string) {
	if req.Kind == protocol.KindScript {
		return
	}
	req.Model = resolveModel(req.Model, p.Model, clientstate.LastModelFor(profileName, req.Kind))
}

// resolveExecutor picks the executor reference and/or selector to send with a
// spawn. Mirrors resolveModel's shape deliberately.
//
// --executor wins outright and is returned as a ref (ExecutorRef). Otherwise
// an explicit --executor-selector (or its RAFIKI_EXECUTOR_SELECTOR default)
// is returned as a selector, untouched — a label-selector policy and a
// remembered single executor answer different questions, so the selector is
// never compared against the remembered ref. Only when NEITHER was given does
// the remembered executor apply, and only when the caller says it is still
// eligible (a Task 6 concern — this function takes that as a plain bool so it
// stays a pure precedence rule with no network round trip of its own).
func resolveExecutor(flagExecutor, flagSelector, remembered string, rememberedEligible bool) (ref, selector string) {
	if flagExecutor != "" {
		return flagExecutor, ""
	}
	if flagSelector != "" {
		return "", flagSelector
	}
	if remembered != "" && rememberedEligible {
		return remembered, ""
	}
	return "", ""
}

// buildSpawnRequest constructs a SpawnRequest from the spawn flags, the
// resolved profile's defaults, and positional args. Returns an error if
// required flags are invalid.
//
// The profile is resolved lazily here (not at process start) for test
// isolation. It supplies the kind and labels directly; the model chain also
// needs the preset and the remembered model, both known only in runCreate, so
// req.Model here carries only the --model flag and is finished off there via
// resolveModel.
func buildSpawnRequest(cmd *cobra.Command, args []string) (protocol.SpawnRequest, error) {
	p := mustProfile(cmd)
	flagKind, _ := cmd.Flags().GetString("kind")
	kind := resolveKind(flagKind, p.Kind, clientstate.LastKindFor(p.Name))

	cwd, _ := cmd.Flags().GetString("cwd")
	if cwd == "" {
		// --kind claude used to fork a real subprocess ON THE DAEMON ITSELF
		// (cmd.Dir, pkg/child/runner.go), so defaulting to this process's cwd
		// only made sense against a local daemon — against a remote profile
		// that path exists on the wrong machine entirely. daraja changed
		// that: once the daemon has an executor pool, --kind claude routes
		// through whichever executor gets bound — by default the session
		// executor this same command starts below, rooted at exactly this
		// cwd on THIS machine — exactly like --kind fundi already works, and
		// for the same reason. The client's own os.Getwd() is now the right
		// default for both kinds, local daemon or remote. It only misses for
		// a remote daemon with NO executor pool at all, where claude still
		// falls back to a subprocess on the daemon's own machine — a real but
		// now-uncommon case, and the daemon's own spawn error names the
		// missing path clearly rather than failing silently.
		var err error
		cwd, err = os.Getwd()
		if err != nil {
			return protocol.SpawnRequest{}, fmt.Errorf("cwd: %w", err)
		}
	}
	if !filepath.IsAbs(cwd) {
		return protocol.SpawnRequest{}, fmt.Errorf("--cwd must be absolute (got %q)", cwd)
	}

	// The preset, the profile's default and the remembered model all come
	// later, in that order -- see runCreate and resolveModel.
	model, _ := cmd.Flags().GetString("model")

	configDir, _ := cmd.Flags().GetString("config-dir")
	flagAppendSysPrompt, _ := cmd.Flags().GetString("append-system-prompt")
	profileAppendSysPrompt, err := loadProfileAppendSystemPrompt(p.Name)
	if err != nil {
		return protocol.SpawnRequest{}, err
	}
	appendSysPrompt := mergeAppendSystemPrompt(profileAppendSysPrompt, flagAppendSysPrompt)

	thinking, _ := cmd.Flags().GetString("thinking")
	noSession, _ := cmd.Flags().GetBool("no-session")
	resume, _ := cmd.Flags().GetString("session")
	fork, _ := cmd.Flags().GetString("fork")
	forkFromFlag, _ := cmd.Flags().GetString("fork-from")
	fromTagFlag, _ := cmd.Flags().GetString("from-tag")
	forkFrom, err := parseForkFromFlag(forkFromFlag)
	if err != nil {
		return protocol.SpawnRequest{}, err
	}
	if forkFrom != nil && fromTagFlag != "" {
		return protocol.SpawnRequest{}, errors.New("--fork-from and --from-tag are mutually exclusive")
	}
	if (forkFrom != nil || fromTagFlag != "") && (resume != "" || fork != "") {
		return protocol.SpawnRequest{}, errors.New("--fork-from/--from-tag cannot combine with --session/--fork: a conversation fork starts fresh, a claude session file resumes elsewhere")
	}
	// A conversation fork runs on the native runtime: only kind=fundi can be
	// forked TO (the daemon refuses the rest). An explicitly typed --kind is a
	// decision, so it is refused rather than silently overridden; a kind that
	// merely RESOLVED to something else (profile or remembered) yields to the
	// fork the caller declared, the same precedence --kind itself has over
	// the remembered kind.
	if (forkFrom != nil || fromTagFlag != "") && kind != protocol.KindFundi {
		if flagKind != "" {
			return protocol.SpawnRequest{}, fmt.Errorf("--fork-from/--from-tag fork into a kind=fundi child; drop --kind %s", flagKind)
		}
		kind = protocol.KindFundi
	}
	noExt, _ := cmd.Flags().GetBool("no-extensions")
	exts, _ := cmd.Flags().GetStringSlice("extension")
	verbose, _ := cmd.Flags().GetBool("verbose")
	extraArgs, _ := cmd.Flags().GetStringSlice("extra-arg")
	skillsDirs, _ := cmd.Flags().GetStringSlice("skills-dir")
	mcpConfig, _ := cmd.Flags().GetString("mcp-config")

	// Profile labels are merged UNDER the --label flags, so a flag wins on a
	// key collision — the same precedence RAFIKI_DEFAULT_LABELS had.
	profileLabels := p.Labels

	flagLabelPairs, _ := cmd.Flags().GetStringArray("label")
	flagLabels, err := parseLabelPairs(flagLabelPairs)
	if err != nil {
		return protocol.SpawnRequest{}, fmt.Errorf("--label: %w", err)
	}

	// Merge order: profile defaults < explicit flags.
	labels := mergeLabels(profileLabels, flagLabels)

	nameArgs, scriptArgs := splitCreatePositionals(cmd, args)
	if len(nameArgs) > 1 {
		// Mirrors validateCreateArgs for direct callers (tests, or a code
		// path that skipped cobra's Args validation).
		return protocol.SpawnRequest{}, fmt.Errorf("accepts at most 1 arg for the child's name, received %d", len(nameArgs))
	}
	var name string
	if len(nameArgs) > 0 {
		name = nameArgs[0]
	}
	if kind != protocol.KindScript && len(scriptArgs) > 0 {
		// The profile's kind resolved non-script while the line carried a
		// `--` tail: the same refusal validateCreateArgs gives an explicit
		// --kind, now that the kind is fully resolved.
		return protocol.SpawnRequest{}, fmt.Errorf("arguments after -- are the script child's argv and require --kind script")
	}

	forwardEnv, _ := cmd.Flags().GetBool("forward-env")
	var env map[string]string
	if forwardEnv {
		env = collectCallerEnv()
	}

	recordRequests, _ := cmd.Flags().GetBool("record-requests")
	skipDerivedIndex, _ := cmd.Flags().GetBool("skip-derived-index")
	notify, _ := cmd.Flags().GetString("notify")
	// --workspace-tools is a DECLARED choice and rides the wire VERBATIM --
	// "native" as well as "rafiki" -- because on the wire "" means "unset,
	// let a preset decide" while "native" means "pin the built-ins". Folding
	// native into "" here would let a preset's rafiki silently outrank the
	// value the caller typed. The daemon stores "native" as the default ("").
	// Whether the resolved kind may carry it at all is workspaceToolsRefusal's
	// call, on the FINAL kind -- a preset supplies its own after this point.
	workspaceTools, _ := cmd.Flags().GetString("workspace-tools")
	if workspaceTools != "" {
		if _, ok := protocol.NormalizeWorkspaceTools(workspaceTools); !ok {
			return protocol.SpawnRequest{}, fmt.Errorf("--workspace-tools must be %q or %q (got %q)",
				protocol.WorkspaceToolsNative, protocol.WorkspaceToolsRafiki, workspaceTools)
		}
	}
	passthroughAuth, _ := cmd.Flags().GetString("passthrough-auth")
	if passthroughAuth != "" {
		if _, err := proxyenv.ParsePassthroughMode(passthroughAuth); err != nil {
			return protocol.SpawnRequest{}, err
		}
	}

	parent, _ := cmd.Flags().GetString("parent")

	pins, err := parsePinFlags(cmd)
	if err != nil {
		return protocol.SpawnRequest{}, err
	}
	claudeMCPServers, err := parseClaudeListFlag(cmd, "claude-mcp-servers", claudetools.ValidateServers)
	if err != nil {
		return protocol.SpawnRequest{}, err
	}
	claudeTools, err := parseClaudeListFlag(cmd, "claude-tools", claudetools.ValidateTools)
	if err != nil {
		return protocol.SpawnRequest{}, err
	}
	keyFlags, _ := cmd.Flags().GetStringArray("key")
	providerKeys, err := parseProviderKeyFlags(keyFlags)
	if err != nil {
		return protocol.SpawnRequest{}, err
	}
	req := protocol.SpawnRequest{
		Pins:               pins,
		Name:               name,
		Cwd:                cwd,
		Kind:               kind,
		ConfigDir:          configDir,
		AppendSystemPrompt: appendSysPrompt,
		Model:              model,
		Thinking:           thinking,
		NoSession:          noSession,
		ResumeSession:      resume,
		ForkSession:        fork,
		NoExtensions:       noExt,
		Extensions:         exts,
		Verbose:            verbose,
		ExtraArgs:          extraArgs,
		SkillsDirs:         skillsDirs,
		MCPConfig:          mcpConfig,
		Labels:             labels,
		ParentChildID:      parent,
		Env:                env,
		RecordRequests:     recordRequests,
		PassthroughAuth:    passthroughAuth,
		SkipDerivedIndex:   skipDerivedIndex,
		Notify:             notify,
		WorkspaceTools:     workspaceTools,
		ProviderKeys:       providerKeys,
		ForkFrom:           forkFrom,
		FromTag:            fromTagFlag,
		ClaudeMCPServers:   claudeMCPServers,
		ClaudeTools:        claudeTools,
		// EnvOverride=false: daemon's env (launchd-set HOME/PATH) is the base;
		// caller-forwarded vars win on duplicate keys.  This is what users
		// usually want — SSH_AUTH_SOCK, *_API_KEY, GOOGLE_APPLICATION_CREDENTIALS,
		// and the caller's PATH (often richer than launchd's) all override the
		// daemon's minimal defaults.
		EnvOverride: false,
	}

	if cmd.Flags().Changed("max-depth") {
		v, _ := cmd.Flags().GetInt("max-depth")
		req.MaxDepth = &v
	}
	if cmd.Flags().Changed("max-cost") {
		v, _ := cmd.Flags().GetFloat64("max-cost")
		usd := costfmt.ToUSD(v, clientstate.LoadScoped(clientstate.Scope{}).Currency)
		req.MaxCost = &usd
	}
	if cmd.Flags().Changed("max-children") {
		v, _ := cmd.Flags().GetInt("max-children")
		req.MaxChildren = &v
	}
	// Read unconditionally rather than behind Flags().Changed(): the flag
	// default already carries RAFIKI_EXECUTOR_SELECTOR, and Changed() reports
	// whether the user typed the flag, not whether the value is meaningful — so
	// gating on it makes a computed default unreachable.
	req.ExecutorSelector, _ = cmd.Flags().GetString("executor-selector")
	if execs, _ := cmd.Flags().GetStringSlice("executors"); len(execs) > 0 {
		for _, e := range execs {
			if e = strings.TrimSpace(e); e != "" {
				req.Executors = append(req.Executors, e)
			}
		}
	}
	// The selector flag's default carries RAFIKI_EXECUTOR_SELECTOR, which cobra's
	// exclusion cannot see (it only checks flags the user typed). An explicit set
	// wins, so the request never carries a selector outside it.
	if len(req.Executors) > 0 {
		req.ExecutorSelector = ""
	}

	// Read unconditionally, like the selector above: an explicit --home rides
	// the wire VERBATIM, even for an executor this client cannot see as
	// eligible. The daemon is the authority that refuses an unreachable home,
	// and a client that pre-validated it would hide that refusal.
	req.HomeExecutor, _ = cmd.Flags().GetString("home")

	// A script spawn carries its pymodule spec client-side: --pymodule is
	// REQUIRED here, because the daemon's own refusal for a script kind
	// without a spec describes a request this CLI should never have built,
	// and the after-`--` positionals are the script's argv.
	if kind == protocol.KindScript {
		spec, err := resolvePymoduleFlag(cmd)
		if err != nil {
			return protocol.SpawnRequest{}, err
		}
		spec.Args = append(spec.Args, scriptArgs...)
		req.Script = spec
		// Same default the pymodule_start tool applies: an unnamed script
		// child reads as its script in `rafiki list`, which is the honest
		// summary of what it is. Ids stay unique regardless.
		if req.Name == "" {
			req.Name = spec.Script
		}
	} else if cmd.Flags().Changed("pymodule") {
		// Fail CLOSED: --pymodule is --kind script's payload, and a caller who
		// typed it but let the kind resolve to something else (no --kind, or a
		// profile with a different kind) would otherwise get a silent FUNDI
		// child with the profile's default model attached — real spend where a
		// script was meant. Refuse and name the flag that fixes it.
		v, _ := cmd.Flags().GetString("pymodule")
		return protocol.SpawnRequest{}, fmt.Errorf("--pymodule %q requires --kind script; add --kind script to spawn the module as a script child", v)
	}

	return req, nil
}

// connectSpawnRequest converts the client-assembled request onto the Connect
// wire message. It carries every field buildSpawnRequest sets, which is the
// shape the daemon's plane mapping (cmd/rafikid's buildProtocolSpawnRequest,
// pkg/connectapi's connectapiSpawnParams) reads back; it does not mirror
// every SpawnRequest field, only the ones this client assembles. They ride,
// including the operator-only
// 15–29 (config_dir … passthrough_auth), which the daemon refuses to a caller
// with child provenance. The three budgets stay pointers end to end: unset
// and zero mean opposite things per field, so collapsing them would silently
// convert one meaning into the other.
func connectSpawnRequest(req protocol.SpawnRequest) *rafikiv1.SpawnRequest {
	out := &rafikiv1.SpawnRequest{
		Pins:               presets.PinsToProto(req.Pins),
		Cwd:                req.Cwd,
		Name:               req.Name,
		Model:              req.Model,
		Kind:               req.Kind,
		Labels:             req.Labels,
		ParentChildId:      req.ParentChildID,
		ExecutorSelector:   req.ExecutorSelector,
		Executors:          req.Executors,
		ExecutorRef:        req.ExecutorRef,
		HomeExecutor:       req.HomeExecutor,
		Preset:             req.Preset,
		ConfigDir:          req.ConfigDir,
		AppendSystemPrompt: req.AppendSystemPrompt,
		Thinking:           req.Thinking,
		NoSession:          req.NoSession,
		ResumeSession:      req.ResumeSession,
		ForkSession:        req.ForkSession,
		Extensions:         req.Extensions,
		NoExtensions:       req.NoExtensions,
		Verbose:            req.Verbose,
		ExtraArgs:          req.ExtraArgs,
		SkillsDirs:         req.SkillsDirs,
		McpConfig:          req.MCPConfig,
		Env:                req.Env,
		RecordRequests:     req.RecordRequests,
		PassthroughAuth:    req.PassthroughAuth,
		SkipDerivedIndex:   req.SkipDerivedIndex,
		Notify:             req.Notify,
		WorkspaceTools:     req.WorkspaceTools,
	}
	if req.ProviderKeys != nil {
		keys := make(map[string]string, len(req.ProviderKeys))
		for provider, name := range req.ProviderKeys {
			keys[provider] = name
		}
		out.ProviderKeys = &rafikiv1.ProviderKeys{Keys: keys}
	}
	if req.MaxDepth != nil {
		depth := int32(*req.MaxDepth)
		out.MaxDepth = &depth
	}
	if req.MaxCost != nil {
		cost := *req.MaxCost
		out.MaxCost = &cost
	}
	if req.MaxChildren != nil {
		kids := int32(*req.MaxChildren)
		out.MaxChildren = &kids
	}
	// TRI-STATE: a nil set leaves the field absent (the daemon inherits or
	// applies a preset), and a non-nil set becomes a non-nil StringList even
	// when empty, because "none" is a different request from "absent".
	if req.Secrets != nil {
		out.Secrets = &rafikiv1.StringList{Items: *req.Secrets}
	}
	if req.MCPServers != nil {
		out.McpServers = &rafikiv1.StringList{Items: req.MCPServers}
	}
	if req.ClaudeMCPServers != nil {
		out.ClaudeMcpServers = &rafikiv1.StringList{Items: *req.ClaudeMCPServers}
	}
	if req.ClaudeTools != nil {
		out.ClaudeTools = &rafikiv1.StringList{Items: *req.ClaudeTools}
	}
	if req.ForkFrom != nil {
		out.ForkFrom = &rafikiv1.SpawnRequest_ForkFrom{
			ChildId: req.ForkFrom.ChildID,
			Cursor:  req.ForkFrom.Cursor,
		}
	}
	out.FromTag = req.FromTag
	if req.Script != nil {
		out.Script = &rafikiv1.SpawnRequest_ScriptSpec{
			Repo:    req.Script.Repo,
			Script:  req.Script.Script,
			Modules: req.Script.Modules,
			Args:    req.Script.Args,
		}
	}
	for _, pf := range req.Prefill {
		out.Prefill = append(out.Prefill, &rafikiv1.PrefillRead{
			Path:  pf.Path,
			Start: int32(pf.Start),
			End:   int32(pf.End),
		})
	}
	return out
}

// parseForkFromFlag parses --fork-from's "<child>" or "<child>@m:<ordinal>"
// into a protocol.ForkFrom. The cursor shape matches what agent_view prints
// and what the daemon's parseForkCursor accepts (m:<ordinal>, or
// m:<ordinal>.<sub> where the sub names a message inside the row and is
// ignored): validated here so a typo fails before any dial, but the ordinal
// itself is the daemon's to judge — only it knows which nodes are completed
// turns.
func parseForkFromFlag(v string) (*protocol.ForkFrom, error) {
	if v == "" {
		return nil, nil
	}
	child, cursor, hasCursor := strings.Cut(v, "@")
	child = strings.TrimSpace(child)
	if child == "" {
		return nil, fmt.Errorf("--fork-from must be <child> or <child>@m:<ordinal> (got %q)", v)
	}
	if !hasCursor {
		return &protocol.ForkFrom{ChildID: child}, nil
	}
	cursor = strings.TrimSpace(cursor)
	rest, ok := strings.CutPrefix(cursor, "m:")
	if !ok || rest == "" {
		return nil, fmt.Errorf("--fork-from cursor must look like m:<ordinal> (got %q)", cursor)
	}
	if i := strings.IndexByte(rest, '.'); i >= 0 {
		if !allDigits(rest[i+1:]) {
			return nil, fmt.Errorf("--fork-from cursor must look like m:<ordinal> (got %q)", cursor)
		}
		rest = rest[:i]
	}
	if !allDigits(rest) {
		return nil, fmt.Errorf("--fork-from cursor must look like m:<ordinal> (got %q)", cursor)
	}
	return &protocol.ForkFrom{ChildID: child, Cursor: cursor}, nil
}

// allDigits reports whether s is non-empty and entirely ASCII digits, the
// same shape the daemon's cursor parser demands.
func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// resolvePymoduleFlag parses --pymodule <repo>:<script> into a ScriptSpec.
// repo "local" is the spawning owner's saved modules; any other repo names a
// registered repo. The script name is validated client-side (a bare
// Python identifier, the same rule every consumer applies) so a typo fails
// before any dial; the repo name is left to the daemon, whose registered
// sources are the authority on what exists.
func resolvePymoduleFlag(cmd *cobra.Command) (*protocol.ScriptSpec, error) {
	v, _ := cmd.Flags().GetString("pymodule")
	if v == "" {
		return nil, errors.New("--kind script requires --pymodule <repo>:<script> (e.g. --pymodule local:driver)")
	}
	repo, script, ok := strings.Cut(v, ":")
	if !ok || repo == "" || script == "" {
		return nil, fmt.Errorf("--pymodule must be <repo>:<script> (got %q); repo is \"local\" or a registered repo's name", v)
	}
	if err := pymodules.ValidName(script); err != nil {
		return nil, fmt.Errorf("--pymodule: script: %w", err)
	}
	return &protocol.ScriptSpec{Repo: repo, Script: script}, nil
}

// applyCreatePreset shapes a spawn request to carry a named preset. The
// daemon resolves the preset's model, tools, prompt and budgets itself, so
// this only pins what the client must decide: the preset's kind (the executor
// logic below branches on req.Kind, so it overrides a profile kind or the
// fundi default), the preset name, and a model of ONLY the --model flag —
// an explicit flag outranks the preset on the daemon, but a profile or
// remembered model must never travel with a preset, or the preset's model
// would be permanently unreachable. An explicit --kind that contradicts the
// preset is refused rather than silently resolved one way or the other.
// Extracted so the shaping is testable without a daemon.
func applyCreatePreset(req *protocol.SpawnRequest, name string, rec presets.Record, kindFlag string, kindChanged bool, modelFlag string) error {
	if kindChanged && kindFlag != "" && kindFlag != rec.Kind {
		return fmt.Errorf("--kind %q conflicts with preset %q (kind %q)", kindFlag, name, rec.Kind)
	}
	req.Preset = name
	req.Kind = rec.Kind
	req.Model = modelFlag
	return nil
}

// resolvePrefillFiles reads and parses the --prefill-files flag, if set, into
// SpawnRequest entries. Extracted so the flag's failure modes are testable
// without a daemon, and so runCreate can refuse a bad list BEFORE any
// connection — it dials nothing, and a parse error is a user-input error that
// must not open a connection first.
func resolvePrefillFiles(cmd *cobra.Command) ([]protocol.PrefillRead, error) {
	list, _ := cmd.Flags().GetString("prefill-files")
	if list == "" {
		return nil, nil
	}
	var (
		text []byte
		err  error
	)
	if list == "-" {
		detached, _ := cmd.Flags().GetBool("detached")
		if !detached {
			return nil, errors.New("--prefill-files -: stdin is only available with --detached")
		}
		text, err = io.ReadAll(os.Stdin)
	} else {
		text, err = os.ReadFile(list)
	}
	if err != nil {
		return nil, fmt.Errorf("--prefill-files %s: %w", list, err)
	}
	return prefill.Parse(string(text))
}

// collectCallerEnv snapshots the calling process's environment for inclusion
// in a SpawnRequest. Reserved keys are stripped so they can't override what the
// daemon injects per-child — notably the socket and child id, which the child
// trusts to identify itself and to call home.
//
// Which keys count as reserved is paths.IsReservedEnvKey — shared with the MCP
// host, which strips the same set from the daemon's own environment before
// exec'ing a third-party server. The reasons differ and the set does not, and a
// second copy of the list here is exactly the drift this repo keeps finding.
//
// For this caller the reasons are: a stale export under RAFIKI_*, FUNDI_* or
// PI_CONTROLLER_* has no business reaching a spawned child even though paths.Get
// no longer reads the retired spellings; and forwarding the caller's API keys
// would override the daemon's own and, for claude children, defeat the proxy's
// capture path.
func collectCallerEnv() map[string]string {
	environ := os.Environ()
	out := make(map[string]string, len(environ))
	for _, kv := range environ {
		eq := strings.IndexByte(kv, '=')
		if eq <= 0 {
			continue
		}
		if k := kv[:eq]; !paths.IsReservedEnvKey(k) {
			out[k] = kv[eq+1:]
		}
	}
	return out
}

// Seams for the missing-executor prompt in resolveCreateExecutor, so a test can
// drive it without a terminal, a live executor catalog, or a real
// `rafiki executor setup`. Declared here (the file that owns the prompt) rather
// than in executors_cli.go, which keeps no prompt state of its own.
var (
	// createRunExecutorSetup is the interactive executor wizard — exactly the
	// code `rafiki executor setup` runs.
	createRunExecutorSetup = runExecutorSetup
	// createIsInteractive reports whether this caller can answer a prompt: not
	// --non-interactive, and stdin is a terminal.
	createIsInteractive = func(cmd *cobra.Command) bool { return newWizard(cmd).interactive }
	// createResolveLaunchExecutor resolves a launch-required kind's executor
	// from the daemon's live catalog.
	createResolveLaunchExecutor = resolveLaunchExecutor
	// createStartSessionExecutor stands this machine up as a workspace — the
	// path a bare fundi create takes when the caller named no executor at all.
	// A seam because that path starts a real executor process: a test can drive
	// runCreate's session-executor branch (and the home argument it feeds) only
	// with it replaced.
	createStartSessionExecutor = startSessionExecutor
)

// resolveCreateExecutor resolves the executor reference for a kind that must be
// LAUNCHED (anything but fundi) when the caller named neither --executor nor
// --executor-selector, so the daemon never silently picks among several
// candidates. It is the client-side half of
// docs/plans/2026-09-06-executor-selection-design.md §1 and §5.
//
// A fundi child needs none of this (runCreate's session-executor fallback
// covers it), and a caller who named an executor or a selector has already
// answered the question — both pass flagExecutor straight through.
//
// A script child does not NEED an executor: the daemon hosts it locally when
// none can launch it, and a daemon with no pool at all hosts locally by design
// — so a lister that cannot answer is not a reason to refuse the spawn. Leave
// the field blank and let Spawn's own routing decide, exactly like the
// zero-eligible case below. AMBIGUITY is not tolerated: several eligible
// executors with no --executor would let the daemon silently pick one, the
// exact thing this pre-flight exists to prevent.
//
// For a claude child, auto == "" means zero executors support the kind; leave
// it blank so Spawn's own clear refusal explains why, rather than duplicating
// that message here. A claude child is the one kind the caller can usually fix
// on the spot, so an interactive caller is offered `rafiki executor setup`
// first and the resolution retried.
func resolveCreateExecutor(ctx context.Context, cmd *cobra.Command, profileName, kind, flagExecutor, selector string, out io.Writer) (string, error) {
	if kind == protocol.KindFundi || flagExecutor != "" || selector != "" {
		return flagExecutor, nil
	}
	if kind == protocol.KindScript {
		auto, ambiguous, lerr := resolveLaunchExecutorDetailed(ctx, cmd, profileName, kind)
		if ambiguous != "" {
			return "", errors.New(ambiguous)
		}
		_ = lerr // tolerated: see above
		return auto, nil
	}
	auto, err := createResolveLaunchExecutor(ctx, cmd, profileName, kind)
	if err != nil {
		return "", err
	}
	if auto == "" && kind == protocol.KindClaude {
		auto, err = promptForExecutorSetup(ctx, cmd, profileName, kind, out)
		if err != nil {
			return "", err
		}
	}
	return auto, nil
}

// promptForExecutorSetup offers to run `rafiki executor setup` on this machine
// when nothing in the daemon's pool can launch a claude child, then re-resolves
// and returns the ref. A caller who declines falls through to Spawn's own
// refusal (""); a non-interactive caller — no one to ask — gets an error naming
// the command to run instead. Extracted from resolveCreateExecutor so the
// prompt and its retry are testable without a terminal or a real setup run.
func promptForExecutorSetup(ctx context.Context, cmd *cobra.Command, profileName, kind string, out io.Writer) (string, error) {
	if !createIsInteractive(cmd) {
		return "", errors.New("no executor on this daemon can launch claude agents; run `rafiki executor setup` on the machine that should host them")
	}
	fmt.Fprintln(out, "No executor on this daemon can launch claude agents.")
	yes, err := newWizard(cmd).askConfirm("Set one up on this machine now?", "", nil, true)
	if err != nil {
		return "", err
	}
	if !yes {
		return "", nil
	}
	if err := createRunExecutorSetup(ctx, newWizard(cmd), os.Stdout); err != nil {
		return "", err
	}
	return createResolveLaunchExecutor(ctx, cmd, profileName, kind)
}

// listExecutorsFunc is the one Control RPC home resolution needs, so the rule
// is testable with a fake client and no socket. rafikiv1connect.ControlClient's
// ListExecutors method value satisfies it exactly.
type listExecutorsFunc func(context.Context, *connect.Request[rafikiv1.ListExecutorsRequest]) (*connect.Response[rafikiv1.ListExecutorsResponse], error)

// fillHomeExecutor sets req.HomeExecutor to this machine's executor name when
// the daemon lists that machine as eligible under the request's selector.
//
// Home is where --cwd applies and CLAUDE.md is read from, and the daemon
// REFUSES a home outside the child's reachable set — so the client only fills
// it when the daemon itself just said this machine is in that set, under the
// same selector the spawn carries. Every path that cannot answer leaves the
// field EMPTY, which means "the daemon resolves a home": an explicit --home is
// never overwritten (it is the caller's decision, sent verbatim), a named
// executor needs no help (the daemon resolves home from the ref), a claude
// child's home is its launch executor's, and the session executor's selector
// already names exactly this machine.
//
// Best effort by construction: a spawn must never fail because this pre-flight
// could not answer.
func fillHomeExecutor(ctx context.Context, list listExecutorsFunc, req *protocol.SpawnRequest, sessionExecutor bool) {
	if req.HomeExecutor != "" {
		return
	}
	if req.Kind != protocol.KindFundi || req.ExecutorRef != "" || req.ExecutorSelector == "" || sessionExecutor {
		return
	}
	name, _, err := paths.MachineName()
	if err != nil || name == "" {
		return
	}
	resp, err := list(ctx, connect.NewRequest(&rafikiv1.ListExecutorsRequest{
		Selector: req.ExecutorSelector,
		Kind:     req.Kind,
	}))
	if err != nil {
		return
	}
	for _, row := range resp.Msg.GetRows() {
		if row.GetMachine() == name && row.GetEligible() && homeMatchesSelector(req.ExecutorSelector, row.GetLabels()) {
			req.HomeExecutor = name
			return
		}
	}
}

// homeMatchesSelector reports whether a row's labels satisfy selector.
//
// The row's own eligible flag is not enough: the daemon computes it for a
// SELECTORLESS spawn (ListExecutorRows builds an empty SpawnRequest), so a
// machine can be eligible in general and still be outside this child's
// reachable set. Sending such a home would be refused outright after the
// request was built. An unparseable selector excludes too — the daemon refuses
// that request anyway, and it must not gain a home on the way there.
//
// Staying narrow is deliberate even if the daemon later computes eligibility per
// selector: this clause can only narrow the fill, never widen it, and the
// client's job here is to never send a home the daemon will refuse.
func homeMatchesSelector(selector string, labels map[string]string) bool {
	if selector == "" {
		return true
	}
	sel, err := executors.ParseSelector(selector)
	if err != nil {
		return false
	}
	return sel.Matches(labels)
}

// forkOverflow reports the source's borrowed size against the destination's
// window. known is false when either side is unknown — no completed turn yet,
// or a model the daemon cannot price — and unknown never refuses: a fork whose
// size or window nobody can state is spawned as asked.
//
// tokens is the LAST turn_end's usage, summed the way the cockpit rail sums it
// (input + cache read + cache write). That is the prompt size the fork's next
// call carries, not a turn total: an agentic turn makes one call per tool round
// and every call re-reads the cached prefix, so a summed cache_read would read
// many times larger than the real context.
//
// It is read from the DURABLE EVENT LOG, not from GetHistory: turn_end is an
// event, not a conversation row, so the transcript GetHistory serves never
// carries one. The replay is bounded by the child's own latest ordinal
// (ChildSummary.latest_ordinal), which is what the watermark parameter of the
// shared durable replay means — fetchEventLog is that replay (the only
// bounded StreamEvents read in the CLI).
//
// window comes from the daemon, in two steps, because neither step alone
// answers it. The listing carries a window only for a model the OpenRouter
// catalog knows (and for an alias whose target is in the same listing), so a
// providers.toml DECLARED model — the offline test daemon's only kind — has no
// window there; ModelInfo resolves the same string through the provider
// registry first and is what the child will actually run against. A bare id
// (no slash) matches a listing row whose id ends in "/"+model, which is how the
// CLI accepts both spellings; ModelInfo resolves a bare id through the default
// provider.
func forkOverflow(ctx context.Context, ep connectEndpoint, ctrl rafikiv1connect.ControlClient, sourceChildID, model string) (tokens int64, window int32, known bool, err error) {
	get, err := ctrl.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: sourceChildID}))
	if err != nil {
		return 0, 0, false, diagnoseConnectError(err, ep.describe)
	}
	// An UNSET latest ordinal means the child has logged nothing yet, so there
	// is no completed turn to measure — the same "unknown" a missing turn_end
	// reports. A SET 0 is a real log (ordinals start at 0).
	if watermark, ok := latestOrdinal(get.Msg.GetChild()); ok {
		events, err := fetchEventLog(ctx, ep, ctrl, sourceChildID, watermark)
		if err != nil {
			return 0, 0, false, err
		}
		for _, ev := range events {
			if u := ev.GetTurnEnd().GetUsage(); u != nil {
				tokens = u.GetInputTokens() + u.GetCacheReadTokens() + u.GetCacheWriteTokens()
			}
		}
	}
	if model != "" {
		rows, lerr := ctrl.ListModels(ctx, connect.NewRequest(&rafikiv1.ListModelsRequest{Kind: protocol.KindFundi}))
		if lerr != nil {
			return 0, 0, false, diagnoseConnectError(lerr, ep.describe)
		}
		if row := matchModelRow(rows.Msg.GetModels(), model); row != nil {
			window = row.GetContextWindow()
		}
		if window <= 0 {
			info, ierr := ctrl.ModelInfo(ctx, connect.NewRequest(&rafikiv1.ModelInfoRequest{Model: model}))
			if ierr != nil {
				return 0, 0, false, diagnoseConnectError(ierr, ep.describe)
			}
			if info.Msg.GetKnown() {
				window = info.Msg.GetContextWindow()
			}
		}
	}
	return tokens, window, tokens > 0 && window > 0, nil
}

// workspaceToolsRefusal reports why a declared --workspace-tools cannot ride
// this spawn, or nil when it can.
//
// Only a claude child has built-in file and shell tools to replace, so the flag
// is refused for every other kind rather than sent and quietly ignored — an
// inert flag reads as "it worked" to the caller. The wording is the daemon's
// own refusal verbatim: the client and the daemon must not be able to disagree
// about the rule.
//
// It takes the FINAL kind, so it must run after applyCreatePreset: a preset's
// kind outranks the profile and remembered kinds buildSpawnRequest resolved on
// its own, and judging the pre-preset kind would refuse
// `--preset <claude preset> --workspace-tools rafiki` (a valid spawn) while
// allowing the mirror case the daemon then rejects.
func workspaceToolsRefusal(kind, workspaceTools string) error {
	if workspaceTools == "" || kind == protocol.KindClaude {
		return nil
	}
	return errors.New("workspace_tools applies to claude children; fundi always uses rafiki's workspace tools")
}

// compactRefusal reports why --compact cannot apply to this spawn, or nil when
// it can. It refuses BOTH ways the flag would otherwise be inert — a spawn that
// borrows nothing, and a TAG fork — because an inert flag is the failure this
// feature exists to prevent: the operator believes a compaction happened, none
// does, and the fork falls through to the reactive overflow net.
//
// A tag fork is the one that cannot be made to work here: it names no source
// child id (the daemon resolves the tag at spawn time), so the client cannot
// read the source's model or measure the history it would borrow, and
// compactfork needs both. Forking from the child id instead is the fix, and the
// error says so.
func compactRefusal(compact bool, req protocol.SpawnRequest) error {
	if !compact {
		return nil
	}
	if req.FromTag != "" {
		return errors.New("--compact needs a fork source child id: a --from-tag fork's history cannot be measured; fork from the child id instead")
	}
	if req.ForkFrom == nil || req.ForkFrom.ChildID == "" {
		return errors.New("--compact applies to --fork-from: it compacts the history a fork borrows, and this spawn borrows none")
	}
	return nil
}

// matchModelRow finds model's row in a listing: the row whose id IS model, else
// the first row whose id ends in "/"+model. The listing is sorted by id, so the
// suffix match is deterministic.
func matchModelRow(rows []*rafikiv1.ModelRow, model string) *rafikiv1.ModelRow {
	var suffix *rafikiv1.ModelRow
	for _, r := range rows {
		if r.GetId() == model {
			return r
		}
		if suffix == nil && strings.HasSuffix(r.GetId(), "/"+model) {
			suffix = r
		}
	}
	return suffix
}

// printSpawnWarnings reports a Spawn response's non-fatal diagnostics, one
// `warning: <text>` line each, in the daemon's order: an unbound selector, an
// unresolved or disconnected home. The child exists and is usable, so these are
// advisories rather than a refusal — and stderr keeps them out of a --detached
// record's stdout.
func printSpawnWarnings(w io.Writer, warnings []string) {
	for _, warn := range warnings {
		fmt.Fprintf(w, "warning: %s\n", warn)
	}
}

// spawner is the one Control method spawnWithWarnings needs. The generated
// ControlClient's Spawn method satisfies it exactly, so no adapter is needed,
// and a test can fake it without a socket.
type spawner interface {
	Spawn(context.Context, *connect.Request[rafikiv1.SpawnRequest]) (*connect.Response[rafikiv1.SpawnResponse], error)
}

// spawnWithWarnings issues the spawn and prints the daemon's warnings to w.
// One place, so a verb that spawns cannot forget to surface them: `rafiki
// create` and `rafiki models switch` both go through it, and a third spawner
// gets it for free.
//
// The spawn's own error is returned untouched and prints nothing — the caller's
// diagnoseConnectError owns that wording. A create spawned through compactfork
// reports none: that helper returns an id only, so it has no response to read.
func spawnWithWarnings(
	ctx context.Context, s spawner, req *rafikiv1.SpawnRequest, w io.Writer,
) (*rafikiv1.SpawnResponse, error) {
	resp, err := s.Spawn(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	printSpawnWarnings(w, resp.Msg.GetWarnings())
	return resp.Msg, nil
}

func runCreate(cmd *cobra.Command, args []string) error {
	// FIRST: this command reads this machine's EXECUTOR NAME (to fill a child's
	// home, and to join as a session executor) and can hand off to
	// `executor setup`, which installs a system service. Both must describe ONE
	// instance — the DECLARED one (-P/--profile, else $RAFIKI_PROFILE, else
	// default), never the current-profile pointer that resolveProfile follows —
	// or create would name this machine out of the pointer's instance and
	// install the declared instance's unit.
	applyExecutorInstance(cmd)

	// Resolve the mode before doing anything: -j and -J together is a
	// user-input error and must not spawn a child first.
	mode, _, err := outputOpts(cmd)
	if err != nil {
		return err
	}

	// Read and parse --prefill-files BEFORE any connection: a bad list is a
	// user-input error and must not open a connection first.
	prefillEntries, err := resolvePrefillFiles(cmd)
	if err != nil {
		return err
	}

	// --secrets is parsed here for the same reason, but its chain resolves
	// later: a preset's set outranks the profile's and the memory, and only
	// the daemon's GetPreset knows what the preset sets.
	flagSecrets, err := parseSecretsFlag(cmd)
	if err != nil {
		return err
	}
	// --mcp-servers is parsed here for the same reason: its chain also needs
	// the named preset, which only the daemon's GetPreset knows.
	flagMCPServers, err := parseCreateMCPServersFlag(cmd)
	if err != nil {
		return err
	}

	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	ctrl := ep.control()

	req, err := buildSpawnRequest(cmd, args)
	if err != nil {
		return err
	}
	req.Prefill = prefillEntries

	p := mustProfile(cmd)

	// --fork-from accepts a child NAME for symmetry with every other
	// child-target flag, but the daemon's fork authority is keyed by CHILD ID
	// (forkSource reads the child store) — a name that reaches it answers the
	// one "not visible" refusal. Resolve it here, where the endpoint already
	// exists; the id form passes through untouched (resolveTargetConnect
	// answers an id it cannot find rather than a second lookup, and a failed
	// resolution refuses the spawn before anything is built).
	if req.ForkFrom != nil && req.ForkFrom.ChildID != "" {
		childID, err := resolveTargetConnect(cmdCtx(cmd), ctrl, p.Name, req.ForkFrom.ChildID, ep.describe)
		if err != nil {
			return fmt.Errorf("--fork-from: %w", err)
		}
		req.ForkFrom.ChildID = childID
	}

	// Resolve the named preset, if any, against the daemon: the daemon applies
	// the preset's model, tools, prompt and budgets itself, so the request only
	// carries the name, the preset's kind, and the --model flag value — a
	// profile or remembered model must NOT be sent, or it would outrank the
	// preset's model on the daemon side. This happens before the form branch so
	// the form is prefilled with the request that will actually spawn.
	presetName := resolvePresetName(cmd)
	// presetSecrets is the preset's own set, or nil when it does not set one.
	// It takes part in the chain here rather than in the daemon because a
	// remembered `all` would otherwise outrank a preset's `[]`.
	// presetProviderKeys is the preset's provider key selection, or nil when it
	// does not choose any; it decides which profile keys may ride the spawn.
	var presetSecrets *[]string
	var presetProviderKeys map[string]string
	var presetMCPServers []string
	presetMCPServersStated := false
	if presetName != "" {
		resp, err := ctrl.GetPreset(cmdCtx(cmd),
			connect.NewRequest(&rafikiv1.GetPresetRequest{Name: presetName}))
		if err != nil {
			if connect.CodeOf(err) == connect.CodeNotFound {
				return fmt.Errorf("--preset: no preset %q (see `rafiki preset list`)", presetName)
			}
			return err
		}
		rows := resp.Msg.GetRows()
		if len(rows) == 0 {
			return fmt.Errorf("--preset: no preset %q (see `rafiki preset list`)", presetName)
		}
		rec := presets.FromProto(rows[0])
		// A nil slice means the preset does not set the field; a non-nil one
		// (even empty) means it does, and the request must leave the field
		// absent so the daemon applies it.
		if rec.Secrets != nil {
			set := rec.Secrets
			presetSecrets = &set
		}
		if rec.MCPServers != nil {
			presetMCPServersStated = true
			presetMCPServers = append([]string{}, rec.MCPServers...)
		}
		if rec.ProviderKeys != nil {
			keys := make(map[string]string, len(rec.ProviderKeys))
			for provider, name := range rec.ProviderKeys {
				keys[provider] = name
			}
			presetProviderKeys = keys
		}
		modelFlag, _ := cmd.Flags().GetString("model")
		kindFlag, _ := cmd.Flags().GetString("kind")
		if err := applyCreatePreset(&req, presetName, rec, kindFlag, cmd.Flags().Changed("kind"), modelFlag); err != nil {
			return err
		}
	} else {
		resolveSpawnModel(&req, p, p.Name)
	}

	// The secret set: --secrets > the preset's > the profile's `secrets` >
	// the set remembered for this profile > absent (the daemon's default).
	profileSecrets, err := profileSecretSet(p)
	if err != nil {
		return err
	}
	rememberedSecrets, rememberedOK := clientstate.LastSecretsFor(p.Name)
	req.Secrets = resolveSecrets(flagSecrets, presetSecrets, profileSecrets, rememberedSecrets, rememberedOK)

	// Provider keys: --key beats the preset, which beats the profile. A fork
	// or switch sends ONLY the explicit --key entries: the daemon ranks the
	// source's selection above preset, default and central, and a profile's
	// keys must never be merged into that spawn.
	req.ProviderKeys = resolveCreateProviderKeys(req, presetProviderKeys, p.Keys)

	// The MCP server set: --mcp-servers > the preset's > the profile's
	// `mcp_servers` > absent (the daemon's default, all). A preset that sets
	// the field leaves the request absent so the daemon applies the preset's
	// own set. A script child has no MCP tools, so an ambient profile default
	// must not ride it; an explicit flag still travels to the daemon's refusal.
	// A fundi fork or switch sends ONLY an explicit --mcp-servers: the daemon
	// copies the source's edited server set, and a profile- or preset-derived
	// choice would count as the caller stating that choice and drop that edit.
	if req.Kind == protocol.KindScript {
		if flagMCPServers != nil {
			req.MCPServers = *flagMCPServers
		}
	} else {
		profileMCPServers, err := profileMCPServerSet(p)
		if err != nil {
			return err
		}
		req.MCPServers = resolveCreateMCPServers(req, flagMCPServers, presetMCPServers, presetMCPServersStated, profileMCPServers)
	}

	// The declared workspace-tools mode is judged against the FINAL kind, which
	// the preset branch above may just have supplied — see workspaceToolsRefusal.
	// It runs before the form branch so a refused spawn never opens a modal.
	if err := workspaceToolsRefusal(req.Kind, req.WorkspaceTools); err != nil {
		return err
	}

	// The claude tool selection is likewise judged on the final kind, and runs
	// before the form branch so a refused spawn never opens a modal.
	if err := claudeToolsRefusal(req.Kind, req.ClaudeMCPServers, req.ClaudeTools); err != nil {
		return err
	}

	// The fork gate. It runs HERE, after the model resolution above, because
	// the destination window is the resolved model's: a preset or a profile may
	// have supplied it, and checking --model's raw flag would measure the wrong
	// one. Detection never mutates the source; only `models switch` closes it.
	compactFlag, _ := cmd.Flags().GetBool("compact")
	compacting := false
	var forkWindow int32
	var sourceModel string
	if err := compactRefusal(compactFlag, req); err != nil {
		return err
	}
	if req.ForkFrom != nil && req.ForkFrom.ChildID != "" {
		tokens, window, known, err := forkOverflow(cmdCtx(cmd), ep, ctrl, req.ForkFrom.ChildID, req.Model)
		if err != nil {
			return err
		}
		if known && !modelquery.FitsWindow(tokens, window) {
			// The source's model is read only on this path: it is what the
			// compaction runs on, and what the refusal names. The common fork
			// pays for neither.
			src, err := ctrl.GetChild(cmdCtx(cmd), connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: req.ForkFrom.ChildID}))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			sourceModel = src.Msg.GetChild().GetModel()
			if !compactFlag {
				return fmt.Errorf("borrowed history is ~%d tokens but %s's window is %d; pass --compact to compact it on %s first, or pick a larger model",
					tokens, req.Model, window, sourceModel)
			}
			fmt.Fprintf(os.Stderr, "compacting ~%d tokens on %s (one summary call)\n", tokens, sourceModel)
			compacting, forkWindow = true, window
		} else if compactFlag {
			// The flag is a permission, not an instruction: a fork that fits is
			// spawned as asked, and the operator is told why nothing happened.
			if known {
				fmt.Fprintf(os.Stderr, "borrowed history is ~%d tokens, within %s's %d-token window; not compacting\n", tokens, req.Model, window)
			} else {
				fmt.Fprintln(os.Stderr, "borrowed history size or the destination's window is unknown; not compacting")
			}
		}
	}

	noLocalExecutor, _ := cmd.Flags().GetBool("no-local-executor")
	detached, _ := cmd.Flags().GetBool("detached")
	flagExecutor, _ := cmd.Flags().GetString("executor")

	wantsForm := wantsCreateForm(cmd, args, isStdinTTY())
	if wantsForm {
		suppress, err := createFormMCPRefusal(cmd)
		if err != nil {
			return err
		}
		wantsForm = !suppress
	}
	if wantsForm {
		if err := createFormParentRefusal(req); err != nil {
			return err
		}
		if req.Kind == protocol.KindScript {
			// Reachable only for a profile with `kind = "script"` and a bare
			// create: --pymodule and --kind are shaping flags, so a spelled
			// one takes the direct path above the form. The form has no
			// script-spec field, so letting it open would spawn a request
			// the daemon refuses for the least legible reason.
			return errors.New("the create form cannot spawn a script child; pass --pymodule <repo>:<script> (e.g. --pymodule local:driver)")
		}
		// The form resolves the executor interactively (its own field, the
		// picker, and the daemon's auto-resolve), so the flag -- only reachable
		// here with -i, since it suppresses the form on its own -- is what the
		// form is PREFILLED with, not what the spawn quietly does differently.
		req.ExecutorRef = flagExecutor
		return runCreateForm(cmd, req, noLocalExecutor)
	}

	// A kind that must be LAUNCHED (anything but fundi) can never be served by
	// the local session executor below -- it never advertises any LaunchKinds,
	// which is the bug this whole plan exists to fix. resolveCreateExecutor
	// carries the whole rule, its rationale, and the missing-executor prompt.
	flagExecutor, err = resolveCreateExecutor(cmdCtx(cmd), cmd, p.Name, req.Kind, flagExecutor, req.ExecutorSelector, os.Stdout)
	if err != nil {
		return err
	}

	// By this point flagExecutor is already fully resolved for a
	// launch-required kind (resolveLaunchExecutor above vetted a remembered
	// ref's live eligibility itself before returning it); passing "" here for
	// `remembered` is deliberate, not an omission -- resolveExecutor's own
	// remembered-fallback branch exists for a plain fundi spawn, where
	// blindly trusting a remembered ref with no live check would silently
	// skip the session-executor fallback this task must not change.
	ref, selector := resolveExecutor(flagExecutor, req.ExecutorSelector, "", false)
	req.ExecutorRef, req.ExecutorSelector = ref, selector
	sessionExecutorRan := false

	if req.ExecutorRef == "" && req.ExecutorSelector == "" && len(req.Executors) == 0 && req.Kind == protocol.KindFundi && !noLocalExecutor {
		selector, stop, err := createStartSessionExecutor(cmdCtx(cmd), req.Cwd, p)
		if err != nil {
			return fmt.Errorf("this machine could not join as a workspace: %w", err)
		}
		sessionExecutorRan = true
		req.ExecutorSelector = selector
		// A detached spawn returns right after this, ending the process; a
		// deferred stop would kill the executor before the child has used it.
		// The executor dies with the process — a headless child has no client
		// to serve it, and attach is the way that child acquires one later.
		if !detached {
			defer stop()
		}
	}

	// Home is filled only from what the daemon just listed as eligible for this
	// SELECTOR, so the request can never name a home the daemon would refuse. A
	// session executor is excluded by construction: its selector already names
	// exactly this machine, so the daemon resolves the same home from it.
	fillHomeExecutor(cmdCtx(cmd), ctrl.ListExecutors, &req, sessionExecutorRan)

	var childID string
	if compacting {
		childID, err = compactfork.Run(cmdCtx(cmd), ctrl, connectSpawnRequest(req), compactfork.Options{
			SourceModel: sourceModel,
			DestWindow:  forkWindow,
			Progress:    func(s string) { fmt.Fprintln(os.Stderr, s) },
			Warn:        func(s string) { fmt.Fprintln(os.Stderr, "warning: "+s) },
		})
		if err != nil {
			return err
		}
	} else {
		// spawnWithWarnings surfaces the daemon's non-fatal diagnostics — an
		// unbound selector, an unresolved or disconnected home — so no spawn
		// path can forget them.
		resp, err := spawnWithWarnings(cmdCtx(cmd), ctrl, connectSpawnRequest(req), os.Stderr)
		if err != nil {
			return diagnoseConnectError(err, ep.describe)
		}
		childID = resp.GetChildId()
	}

	// The child set changed, so whatever a TAB answered a moment ago is stale.
	dropChildCompletionCache(cmd)

	// Remember what actually got spawned, not what was asked for: a preset or
	// a declared model may have supplied it, and replaying the resolved choice
	// is what makes the next bare create land on the same model.
	//
	// The kind is remembered for the same reason one level up: it is the key
	// the other two memories hang off, so a profile that always creates claude
	// children must not reopen on fundi and make its remembered claude model
	// unreachable. RememberKind refuses a script kind itself (it needs a
	// pymodule spec this memory cannot carry). The max-cost is deliberately NOT
	// recorded here: --max-cost is an explicit, per-invocation guardrail, and a
	// cap set once in a script must not silently follow the operator into the
	// form. The form records its own.
	clientstate.RememberKind(p.Name, req.Kind)
	clientstate.RememberModel(p.Name, req.Kind, req.Model)
	if ref := req.ExecutorRef; ref != "" {
		clientstate.RememberExecutor(p.Name, req.Kind, ref)
	}
	// The secret set is recorded for the same reason: the next bare create
	// replays what this one sent, including an explicit "none". An absent field
	// is not recorded (the daemon applied a preset).
	rememberCreateSecrets(p.Name, req.Secrets)
	if err := setActive(p.Name, childID); err != nil {
		// Best effort — log to stderr but don't fail.
		fmt.Fprintln(os.Stderr, "warning: could not update active marker:", err)
	}

	if detached {
		return renderCreateSummary(os.Stdout, &rafikiv1.SpawnResponse{ChildId: childID}, mode)
	}

	killOnExit, _ := cmd.Flags().GetBool("kill-on-exit")
	keepOnExit, _ := cmd.Flags().GetBool("keep-on-exit")
	return attachAndDecide(cmd, ep, childID, killOnExit, keepOnExit)
}

// renderCreateSummary writes the detached spawn record in the requested mode:
// pretty JSON and one compact JSONL line are the Spawn response's canonical
// protojson, and the text view is one `key: value` line per field the record
// actually carries. A non-detached create attaches instead of printing and is
// unaffected by the mode.
func renderCreateSummary(w io.Writer, resp *rafikiv1.SpawnResponse, mode outputMode) error {
	switch mode {
	case outputJSON, outputJSONL:
		return emitProto(w, resp, mode)
	default:
		for _, line := range spawnRecordLines(resp) {
			if _, err := fmt.Fprintln(w, line); err != nil {
				return err
			}
		}
		return nil
	}
}

// spawnRecordLines renders the record's fields as `key: value` text lines in
// struct order. A field the record does not carry or carries empty is
// skipped — the text view reports what got spawned, nothing else. The Connect
// SpawnResponse carries the child id only: the framed payload's session and
// model fields were dropped on the wire (the same lean-response call resume
// made), and `rafiki get` is the way to read them back.
func spawnRecordLines(resp *rafikiv1.SpawnResponse) []string {
	var lines []string
	add := func(key, value string) {
		if value != "" {
			lines = append(lines, key+": "+value)
		}
	}
	add("childId", resp.GetChildId())
	return lines
}
