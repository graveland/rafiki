// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/table"
)

// The profile verbs deliberately never call resolveProfile. They must work on
// a machine with no manifest at all, or the feature could not bootstrap
// itself: `rafiki profile list` on a bare machine prints nothing and exits 0.
func newProfileCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "profile",
		Short: "Manage client profiles: a daemon and the credential it needs",
		Long: `A profile names one daemon and the credential that daemon needs, so the
two travel together. The selected profile is recorded in the ` + "`current-profile`" + `
file; -P overrides it for one command and $RAFIKI_PROFILE for one shell.`,
		RunE: func(cmd *cobra.Command, args []string) error { return cmd.Help() },
	}
	cmd.AddCommand(
		newProfileListCmd(),
		newProfileShowCmd(),
		newProfileCurrentCmd(),
		newProfileUseCmd(),
		newProfileAddCmd(),
		newProfileSetCmd(),
		newProfileRemoveCmd(),
	)
	return cmd
}

// loadForEdit reads the manifest, treating "no manifest" as an empty set so
// `profile add` works as the very first command on a machine.
func loadForEdit() (profile.Set, error) {
	set, err := profile.Load()
	if errors.Is(err, profile.ErrNoManifest) {
		return profile.Set{Profiles: map[string]profile.Profile{}}, nil
	}
	if err != nil {
		return profile.Set{}, err
	}
	if set.Profiles == nil {
		set.Profiles = map[string]profile.Profile{}
	}
	return set, nil
}

func endpointOf(p profile.Profile) string {
	if p.URL != "" {
		return p.URL
	}
	return p.Socket
}

func newProfileListCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List configured profiles",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			set, err := loadForEdit()
			if err != nil {
				return err
			}
			current := profile.LoadPointer()

			tb := table.New(cmd.OutOrStdout(), table.Options{})
			tb.Header("", "NAME", "ENDPOINT", "TOKEN", "KIND", "MODEL")
			for _, name := range set.Names() {
				p, _ := set.Get(name)
				marker := ""
				if name == current {
					marker = "*"
				}
				tok := "-"
				if profile.ReadToken(name) != "" {
					tok = "yes"
				}
				tb.Row(
					marker, name, endpointOf(p), tok,
					defaultDash(p.Kind), defaultDash(p.Model),
				)
			}
			return tb.Render()
		},
	}
}

func newProfileShowCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "show [name]",
		Short: "Print one profile in full",
		Long: `Print one profile in full: its endpoint, credential state and spawn
defaults. The default rendering is human text; -o json (or -j) prints a
single machine-readable record instead, whose token field carries the
RESOLVED token value (the human rendering deliberately shows only whether a
token exists — machines that need the value, like rafiki's Python SDK's
Client.from_profile, ask for it here). The record's connect_socket duplicates
socket — the daemon serves its Connect control plane on the one socket a
profile names — and is kept so rafiki-py, which reads that key, keeps working
against either spelling; url names the remote endpoint of a remote profile,
and exactly one of socket/connect_socket and url is set.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			set, err := loadForEdit()
			if err != nil {
				return err
			}
			name := profile.LoadPointer()
			if len(args) == 1 {
				name = args[0]
			}
			if name == "" {
				return errors.New("no profile selected and none named; try `rafiki profile list`")
			}
			p, ok := set.Get(name)
			if !ok {
				return fmt.Errorf("unknown profile %q (known: %s)", name, strings.Join(set.Names(), ", "))
			}
			w := cmd.OutOrStdout()
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			if mode == outputJSON || mode == outputJSONL {
				// A nil map encodes as null; an absent label set is an empty
				// object, so the record's shape never depends on the profile.
				labels := p.Labels
				if labels == nil {
					labels = map[string]string{}
				}
				keys := p.Keys
				if keys == nil {
					keys = map[string]string{}
				}
				rec := map[string]any{
					"name":   p.Name,
					"socket": p.Socket,
					"url":    p.URL,
					// connect_socket duplicates socket (the daemon serves its
					// Connect plane on the one socket a profile names) and is
					// kept so rafiki-py's Client.from_profile keeps working.
					"connect_socket": p.Socket,
					"token":          profile.ReadToken(name),
					"kind":           p.Kind,
					"model":          p.Model,
					"preset":         p.Preset,
					"secrets":        p.Secrets,
					"mcp_servers":    p.MCPServers,
					"labels":         labels,
					"keys":           keys,
				}
				if mode == outputJSONL {
					return writeJSONL(w, []any{rec})
				}
				return writeJSON(w, rec)
			}
			fmt.Fprintf(w, "name:     %s\n", p.Name)
			fmt.Fprintf(w, "endpoint: %s\n", endpointOf(p))
			// The derived value (profile.EffectiveProxy), not the bare field: for
			// a url profile with no explicit --proxy, `rafiki claude` will use the
			// url itself, and showing "-" here would claim no proxy is configured
			// when one will in fact be used.
			if proxy := profile.EffectiveProxy(p); proxy != p.Proxy {
				fmt.Fprintf(w, "proxy:    %s (derived from url)\n", proxy)
			} else {
				fmt.Fprintf(w, "proxy:    %s\n", defaultDash(p.Proxy))
			}
			if profile.ReadToken(name) == "" {
				// Legal, and it degrades in ways worth naming rather than
				// leaving to be discovered: the control socket admits without
				// one, but the proxy face requires it and per-user reads
				// resolve to nobody.
				fmt.Fprintf(w, "token:    none (%s) — no `rafiki claude`, no quota status\n", profile.TokenFile(name))
			} else {
				fmt.Fprintf(w, "token:    present (%s)\n", profile.TokenFile(name))
			}
			fmt.Fprintf(w, "kind:     %s\n", defaultDash(p.Kind))
			fmt.Fprintf(w, "model:    %s\n", defaultDash(p.Model))
			fmt.Fprintf(w, "preset:   %s\n", defaultDash(p.Preset))
			fmt.Fprintf(w, "secrets:  %s\n", defaultDash(p.Secrets))
			fmt.Fprintf(w, "mcp_servers: %s\n", defaultDash(p.MCPServers))
			fmt.Fprintf(w, "labels:   %s\n", defaultDash(formatProfileLabels(p.Labels)))
			keysText := "-"
			if len(p.Keys) > 0 {
				keysText = formatProviderKeySelection(p.Keys)
			}
			fmt.Fprintf(w, "keys:     %s\n", keysText)
			return nil
		},
	}
	cmd.ValidArgsFunction = func(_ *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeProfileNames(toComplete), cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

func newProfileCurrentCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "current",
		Short: "Print the selected profile's name",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			name := profile.LoadPointer()
			if name == "" {
				return errors.New("no profile selected; run `rafiki profile use <name>`")
			}
			fmt.Fprintln(cmd.OutOrStdout(), name)
			return nil
		},
	}
}

func newProfileUseCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "use <name>",
		Short: "Select a profile for every terminal",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			set, err := loadForEdit()
			if err != nil {
				return err
			}
			p, ok := set.Get(args[0])
			if !ok {
				return fmt.Errorf("unknown profile %q (known: %s)", args[0], strings.Join(set.Names(), ", "))
			}
			if err := profile.SavePointer(p.Name); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "now using profile %q (%s)\n", p.Name, endpointOf(p))
			return nil
		},
	}
	cmd.ValidArgsFunction = func(_ *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeProfileNames(toComplete), cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

func newProfileAddCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "add <name>",
		Short: "Create a profile",
		Args:  cobra.ExactArgs(1),
		RunE:  runProfileAdd,
	}
	cmd.Flags().String("url", "", "remote daemon control plane, https://host[:port]")
	cmd.Flags().String("socket", "", "local daemon control socket path")
	cmd.Flags().String("proxy", "", "LLM proxy base URL for `rafiki claude`")
	cmd.Flags().String("token", "", "control-plane token; required with --url")
	cmd.Flags().String("kind", "", "default agent kind for `rafiki create`")
	cmd.Flags().String("model", "", "default model for `rafiki create`")
	cmd.Flags().String("preset", "", "default preset for `rafiki create` (a name from `rafiki preset list`)")
	cmd.Flags().String("secrets", "", "default secret set for `rafiki create`: a comma list of names and globs, \"all\", or \"none\" (see `rafiki secret --help`)")
	cmd.Flags().String("mcp-servers", "", "default MCP server set for `rafiki create`: a comma list of definition and central entry names, server/tool for single tools, and globs, \"all\", or \"none\"")
	_ = cmd.RegisterFlagCompletionFunc("mcp-servers", completeMCPServersFlag)
	cmd.Flags().StringArray("key", nil, "default provider key selection as <provider>/<name>, or <provider>/central (repeatable)")
	cmd.Flags().StringArray("label", nil, "default label k=v (repeatable)")
	_ = cmd.RegisterFlagCompletionFunc("key", completeKeyFlag)
	cmd.ValidArgsFunction = func(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

func runProfileAdd(cmd *cobra.Command, args []string) error {
	name := args[0]
	if err := profile.ValidName(name); err != nil {
		return fmt.Errorf("profile add: %w", err)
	}
	url, _ := cmd.Flags().GetString("url")
	socket, _ := cmd.Flags().GetString("socket")
	proxy, _ := cmd.Flags().GetString("proxy")
	token, _ := cmd.Flags().GetString("token")
	kind, _ := cmd.Flags().GetString("kind")
	model, _ := cmd.Flags().GetString("model")
	preset, _ := cmd.Flags().GetString("preset")
	secrets, _ := cmd.Flags().GetString("secrets")
	mcpServersRaw, _ := cmd.Flags().GetString("mcp-servers")
	keyFlags, _ := cmd.Flags().GetStringArray("key")
	labelPairs, _ := cmd.Flags().GetStringArray("label")

	switch {
	case url != "" && socket != "":
		return errors.New("--url and --socket are mutually exclusive; a profile names exactly one endpoint")
	case url == "" && socket == "":
		return errors.New("one of --url or --socket is required")
	}
	// This plane has no bootstrap mode — a daemon with no users refuses every
	// connection — so a remote with no credential can only ever produce an
	// Unauthenticated. Refuse now rather than after a round trip.
	if url != "" && token == "" {
		return errors.New("--token is required with --url: a remote profile with no token can only ever be rejected")
	}

	labels, err := parseLabelPairs(labelPairs)
	if err != nil {
		return fmt.Errorf("--label: %w", err)
	}
	profileKeys, err := parseProviderKeyFlags(keyFlags)
	if err != nil {
		return err
	}
	mcpServers := ""
	if cmd.Flags().Changed("mcp-servers") {
		set, err := parseMCPServersValue("--mcp-servers", mcpServersRaw)
		if err != nil {
			return err
		}
		mcpServers = mcpServersProfileValue(set)
	}

	set, err := loadForEdit()
	if err != nil {
		return err
	}
	if _, exists := set.Get(name); exists {
		return fmt.Errorf("profile %q already exists; edit %s or remove it first", name, profile.ProfilesFile())
	}
	newProfile := profile.Profile{
		Name: name, URL: url, Socket: socket, Proxy: proxy,
		Kind: kind, Model: model, Preset: preset, Secrets: secrets,
		MCPServers: mcpServers, Labels: labels, Keys: profileKeys,
	}
	// Validate BEFORE writing anything: a bad profile written to disk corrupts
	// the manifest for every subsequent `rafiki profile *` command until it is
	// hand-edited back to something that parses.
	if err := profile.Validate(newProfile); err != nil {
		return err
	}
	set.Profiles[name] = newProfile
	if err := profile.Save(set); err != nil {
		return err
	}
	if token != "" {
		if err := profile.WriteToken(name, token); err != nil {
			return err
		}
	}
	// First profile on the machine selects itself; otherwise leave the
	// current selection alone, because adding a profile is not choosing it.
	if profile.LoadPointer() == "" {
		if err := profile.SavePointer(name); err != nil {
			return err
		}
	}
	fmt.Fprintf(cmd.OutOrStdout(), "added profile %q\n", name)
	return nil
}

// newProfileSetCmd changes an existing profile's provider key selection or
// MCP server set. The profile is named or defaults to the selected one;
// --key is repeatable and replaces the profile's keys selection with the
// entries given, and --mcp-servers replaces its mcp_servers value.
func newProfileSetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "set [name]",
		Short: "Change a profile's default provider key selection or MCP server set",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			keyChanged := cmd.Flags().Changed("key")
			mcpChanged := cmd.Flags().Changed("mcp-servers")
			if !keyChanged && !mcpChanged {
				return errors.New("pass --key <provider>/<name> (repeatable) or --mcp-servers <set>")
			}
			name := profile.LoadPointer()
			if len(args) == 1 {
				name = args[0]
			}
			if name == "" {
				return errors.New("no profile selected and none named; try `rafiki profile list`")
			}
			var keys map[string]string
			if keyChanged {
				raw, _ := cmd.Flags().GetStringArray("key")
				var err error
				keys, err = parseProviderKeyFlags(raw)
				if err != nil {
					return err
				}
			}
			var mcpSet *[]string
			if mcpChanged {
				raw, _ := cmd.Flags().GetString("mcp-servers")
				var err error
				mcpSet, err = parseMCPServersValue("--mcp-servers", raw)
				if err != nil {
					return err
				}
			}
			set, err := loadForEdit()
			if err != nil {
				return err
			}
			p, ok := set.Get(name)
			if !ok {
				return fmt.Errorf("unknown profile %q (known: %s)", name, strings.Join(set.Names(), ", "))
			}
			if keyChanged {
				p.Keys = keys
			}
			if mcpChanged {
				p.MCPServers = mcpServersProfileValue(mcpSet)
			}
			if err := profile.Validate(p); err != nil {
				return err
			}
			set.Profiles[name] = p
			if err := profile.Save(set); err != nil {
				return err
			}
			if keyChanged {
				fmt.Fprintf(cmd.OutOrStdout(), "updated profile %q keys: %s\n", name, formatProviderKeySelection(keys))
			}
			if mcpChanged {
				fmt.Fprintf(cmd.OutOrStdout(), "updated profile %q mcp_servers: %s\n", name, formatMCPServersSet(mcpSet))
			}
			return nil
		},
	}
	cmd.Flags().StringArray("key", nil, "default provider key selection as <provider>/<name>, or <provider>/central (repeatable)")
	_ = cmd.RegisterFlagCompletionFunc("key", completeKeyFlag)
	cmd.Flags().String("mcp-servers", "", "default MCP server set for `rafiki create`: a comma list of definition and central entry names, server/tool for single tools, and globs, \"all\", or \"none\"")
	_ = cmd.RegisterFlagCompletionFunc("mcp-servers", completeMCPServersFlag)
	cmd.ValidArgsFunction = func(_ *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeProfileNames(toComplete), cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

func newProfileRemoveCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "remove <name>",
		Short: "Delete a profile and its token",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			force, _ := cmd.Flags().GetBool("force")

			set, err := loadForEdit()
			if err != nil {
				return err
			}
			if _, ok := set.Get(name); !ok {
				return fmt.Errorf("unknown profile %q (known: %s)", name, strings.Join(set.Names(), ", "))
			}
			// Removing the selected profile leaves every other command
			// unresolvable until someone runs `profile use`. Legal, but only
			// on purpose.
			if profile.LoadPointer() == name && !force {
				return fmt.Errorf("%q is the selected profile; run `rafiki profile use <other>` first, or pass --force", name)
			}
			delete(set.Profiles, name)
			if err := profile.Save(set); err != nil {
				return err
			}
			if profile.LoadPointer() == name {
				if err := profile.SavePointer(""); err != nil {
					return err
				}
			}
			if err := os.RemoveAll(profile.Dir(name)); err != nil {
				return fmt.Errorf("remove %s: %w", profile.Dir(name), err)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "removed profile %q\n", name)
			return nil
		},
	}
	cmd.Flags().Bool("force", false, "remove even if it is the selected profile")
	cmd.ValidArgsFunction = func(_ *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeProfileNames(toComplete), cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

// formatProfileLabels renders a label map as a stable "k=v,k2=v2" string.
//
// Named distinctly from labels.go's formatLabels (which has a different
// signature: maxLen/includeAutoLabels for the list-table column) to avoid a
// redeclaration in this package.
func formatProfileLabels(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, ",")
}
