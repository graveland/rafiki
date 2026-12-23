// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"golang.org/x/term"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/table"
)

// The provider-key verbs are the client for the daemon's write-only provider
// key surface: a key can be stored, listed, made default, deleted, and
// background spending turned on or off, but no verb here reads a value back,
// because no RPC returns one. The value is read from stdin or prompted without
// echo; it is never a flag or an argument, so it does not land in shell
// history or in `ps` output.
//
// Every verb resolves its endpoint through newConnectEndpoint, like every other
// Connect-backed command, so a profile decides which daemon a key lands on.

// providerKeysClient is the slice of the Connect client these verbs use.
// Narrow on purpose: it is what makes the flag handling and the stdin path
// testable against a fake, with no daemon and no dial.
type providerKeysClient interface {
	PutProviderKey(context.Context, *connect.Request[rafikiv1.PutProviderKeyRequest]) (*connect.Response[rafikiv1.PutProviderKeyResponse], error)
	ListProviderKeys(context.Context, *connect.Request[rafikiv1.ListProviderKeysRequest]) (*connect.Response[rafikiv1.ListProviderKeysResponse], error)
	SetDefaultProviderKey(context.Context, *connect.Request[rafikiv1.SetDefaultProviderKeyRequest]) (*connect.Response[rafikiv1.SetDefaultProviderKeyResponse], error)
	DeleteProviderKey(context.Context, *connect.Request[rafikiv1.DeleteProviderKeyRequest]) (*connect.Response[rafikiv1.DeleteProviderKeyResponse], error)
	SetBackgroundSpend(context.Context, *connect.Request[rafikiv1.SetBackgroundSpendRequest]) (*connect.Response[rafikiv1.SetBackgroundSpendResponse], error)
}

func newKeyCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "key",
		Short: "Manage your provider API keys",
		Long: `Manage your own provider API keys. A key is named <provider>/<name>, and an
agent chooses one by that name; no rafiki verb ever reads a key value back.
Listing shows only the last four characters of a value (or "set" when it is too
short for a hint to be safe).

  printf %s "$KEY" | rafiki key add openrouter/acme --default
  rafiki key ls
  rafiki key default openrouter/acme
  rafiki key rm openrouter/acme
  rafiki key background off

A selected key never falls back to the daemon's central key. If the named key
is deleted, revoked or out of credit, the turn fails and names the key.

These verbs need a USER credential: a child's own credential cannot read or
write its owner's keys, and a local profile with no token cannot either.`,
		RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	cmd.AddCommand(newKeyAddCmd(), newKeyListCmd(), newKeyDefaultCmd(), newKeyRmCmd(), newKeyBackgroundCmd())
	return cmd
}

// parseStoredKeyRef parses a <provider>/<name> reference for a stored key.
// "central" names the daemon's own key and is a valid selection but not a
// stored key, so it is refused here.
func parseStoredKeyRef(raw string) (provider, name string, err error) {
	provider, name, err = providerkeys.ParseRef(raw)
	if err != nil {
		return "", "", err
	}
	if name == providerkeys.Central {
		return "", "", fmt.Errorf("%w: reference %q: name %q is reserved for the daemon's own key",
			providerkeys.ErrProviderKeyInvalid, raw, providerkeys.Central)
	}
	return provider, name, nil
}

// parseProviderKeyFlags parses repeatable --key <provider>/<name> values into
// the selection map. A blank list is nil (absent), and the same provider twice
// is refused rather than silently picking one.
func parseProviderKeyFlags(values []string) (map[string]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(values))
	for _, raw := range values {
		provider, name, err := providerkeys.ParseRef(raw)
		if err != nil {
			return nil, fmt.Errorf("--key: %w", err)
		}
		if provider == "" {
			return nil, fmt.Errorf("--key %q: a provider name is required", raw)
		}
		if _, dup := out[provider]; dup {
			return nil, fmt.Errorf("--key: provider %q is listed twice", provider)
		}
		out[provider] = name
	}
	return out, nil
}

// formatProviderKeySelection renders a selection as sorted provider/name
// entries for messages.
func formatProviderKeySelection(keys map[string]string) string {
	if len(keys) == 0 {
		return "none"
	}
	providers := make([]string, 0, len(keys))
	for provider := range keys {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	parts := make([]string, 0, len(providers))
	for _, provider := range providers {
		parts = append(parts, provider+"/"+keys[provider])
	}
	return strings.Join(parts, ", ")
}

func newKeyAddCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "add <provider>/<name>",
		Short: "Store a provider API key, read from stdin (never from a flag)",
		Long: `Store a provider API key under a name. The value is read from STDIN and is
deliberately not accepted as a flag or argument, so it never lands in shell
history or in the process list. On a terminal you are prompted without echo.

  printf %s "$KEY" | rafiki key add openrouter/acme --default

One trailing newline is stripped (an echo or heredoc adds one); use printf %s
to pass a value with none. --default makes this the default key for its
provider.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			provider, name, err := parseStoredKeyRef(args[0])
			if err != nil {
				return err
			}
			makeDefault, _ := cmd.Flags().GetBool("default")
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			line, err := keyAdd(cmd, ep.control(), provider, name, makeDefault)
			if err != nil {
				return err
			}
			fmt.Fprintln(cmd.OutOrStdout(), line)
			return nil
		},
	}
	cmd.Flags().Bool("default", false, "make this the default key for its provider")
	return cmd
}

// keyAdd reads the value and stores it. Split from the cobra wiring so a test
// can drive the real read path against a fake client: the value must come from
// the reader, and nothing about it may reach the argv or the output.
func keyAdd(cmd *cobra.Command, c providerKeysClient, provider, name string, makeDefault bool) (string, error) {
	value, err := readProviderKeyValue(cmd.InOrStdin(), isStdinTTY(), cmd.ErrOrStderr())
	if err != nil {
		return "", err
	}
	resp, err := c.PutProviderKey(cmdCtx(cmd), connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider:    provider,
		Name:        name,
		Value:       value,
		MakeDefault: makeDefault,
	}))
	if err != nil {
		return "", err
	}
	line := "saved " + provider + "/" + name
	if resp.Msg.GetRow().GetIsDefault() {
		line += " (default)"
	}
	return line, nil
}

// readProviderKeyValue reads one key value from stdin: all of it on a pipe,
// one line with no echo on a terminal.
//
// The value is read rather than taken as a flag because an argument is visible
// in the shell history and in `ps` to every user on the machine. One trailing
// newline is stripped on the pipe path, because `echo` and heredocs add one and
// a trailing newline in an environment variable is almost always an accident.
func readProviderKeyValue(r io.Reader, tty bool, prompt io.Writer) (string, error) {
	var value []byte
	if tty {
		if f, ok := r.(*os.File); ok {
			fmt.Fprint(prompt, "provider key (not echoed): ")
			read, err := term.ReadPassword(int(f.Fd()))
			fmt.Fprintln(prompt)
			if err != nil {
				return "", err
			}
			value = read
		}
	}
	if value == nil {
		read, err := io.ReadAll(r)
		if err != nil {
			return "", err
		}
		value = bytes.TrimSuffix(read, []byte("\n"))
		value = bytes.TrimSuffix(value, []byte("\r"))
	}
	if len(value) == 0 {
		return "", errors.New("no key value on stdin: pipe one in, e.g. printf %s \"$KEY\" | rafiki key add <provider>/<name>")
	}
	return string(value), nil
}

func newKeyListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List your provider keys (names and hints; never values)",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().ListProviderKeys(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
			if err != nil {
				return err
			}
			mode, useColor, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			return emitProviderKeyList(cmd.OutOrStdout(), resp.Msg, mode, useColor)
		},
	}
	return cmd
}

// emitProviderKeyList writes list's output in the resolved mode: the canonical
// protojson of the response for -j/-J, and otherwise a PROVIDER/NAME/KEY/
// DEFAULT/UPDATED table followed by one line naming the central-key providers
// and the background-spend setting.
func emitProviderKeyList(w io.Writer, res *rafikiv1.ListProviderKeysResponse, mode outputMode, useColor bool) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(w, res, mode)
	}
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "PROVIDER", "NAME", "KEY", "DEFAULT", "UPDATED")...)
	for _, row := range res.GetRows() {
		tb.Row(row.GetProvider(), row.GetName(), providerKeyHintCell(row.GetHint()),
			providerKeyDefaultCell(row.GetIsDefault()), formatSavedAt(row.GetUpdatedAt()))
	}
	if err := tb.Render(); err != nil {
		return err
	}
	central := append([]string{}, res.GetCentralProviders()...)
	sort.Strings(central)
	centralText := "none"
	if len(central) > 0 {
		centralText = strings.Join(central, ", ")
	}
	background := "off"
	if res.GetBackgroundSpend() {
		background = "on"
	}
	_, err := fmt.Fprintf(w, "central keys: %s; background spend: %s\n", centralText, background)
	return err
}

// providerKeyHintCell shows a key's last four characters, or "set" when the
// value is too short for a hint to be safe. It never shows the value.
func providerKeyHintCell(hint string) string {
	if hint == "" {
		return "set"
	}
	return "…" + hint
}

func providerKeyDefaultCell(isDefault bool) string {
	if isDefault {
		return "yes"
	}
	return "-"
}

func newKeyDefaultCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "default <provider>/<name>",
		Short: "Make a provider key the default for its provider",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			provider, name, err := parseStoredKeyRef(args[0])
			if err != nil {
				return err
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			if _, err := ep.control().SetDefaultProviderKey(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.SetDefaultProviderKeyRequest{Provider: provider, Name: name})); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "default %s/%s\n", provider, name)
			return nil
		},
	}
	cmd.ValidArgsFunction = completeStoredProviderKeyRefs
	return cmd
}

func newKeyRmCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "rm <provider>/<name>",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete a provider key",
		Long: `Delete one of your provider keys. If live agents use it, their names are
listed and you are asked before anything is deleted; without a terminal the
command refuses unless --force is passed. Deleting a key an agent uses makes
that agent's next turn fail and name the key.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			provider, name, err := parseStoredKeyRef(args[0])
			if err != nil {
				return err
			}
			force, _ := cmd.Flags().GetBool("force")
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			return keyRm(cmd, ep.control(), provider, name, force, isStdinTTY(), cmd.InOrStdin(), cmd.OutOrStdout())
		},
	}
	cmd.Flags().Bool("force", false, "delete even if agents are using the key")
	cmd.ValidArgsFunction = completeStoredProviderKeyRefs
	return cmd
}

// keyRm deletes a key, listing the agents that use it and asking before a
// forced delete. Split from the cobra wiring so the prompt and the refusal are
// testable against a fake client.
func keyRm(cmd *cobra.Command, c providerKeysClient, provider, name string, force, tty bool, in io.Reader, out io.Writer) error {
	ref := provider + "/" + name
	resp, err := c.DeleteProviderKey(cmdCtx(cmd), connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
		Provider: provider,
		Name:     name,
		Force:    force,
	}))
	if err != nil {
		return err
	}
	if resp.Msg.GetDeleted() {
		fmt.Fprintf(out, "deleted %s\n", ref)
		return nil
	}
	users := resp.Msg.GetInUseBy()
	if len(users) == 0 {
		fmt.Fprintf(out, "not deleted %s\n", ref)
		return nil
	}
	sorted := append([]string{}, users...)
	sort.Strings(sorted)
	fmt.Fprintf(out, "%s is in use by: %s\n", ref, strings.Join(sorted, ", "))
	if force {
		return fmt.Errorf("key %s was not deleted", ref)
	}
	if !tty {
		return fmt.Errorf("key %s is in use by %s; pass --force to delete it", ref, strings.Join(sorted, ", "))
	}
	fmt.Fprint(out, "delete anyway? [y/N]: ")
	reader := bufio.NewReader(in)
	line, readErr := reader.ReadString('\n')
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return readErr
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		fmt.Fprintf(out, "not deleted %s\n", ref)
		return nil
	}
	resp, err = c.DeleteProviderKey(cmdCtx(cmd), connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
		Provider: provider,
		Name:     name,
		Force:    true,
	}))
	if err != nil {
		return err
	}
	if !resp.Msg.GetDeleted() {
		return fmt.Errorf("key %s was not deleted", ref)
	}
	fmt.Fprintf(out, "deleted %s\n", ref)
	return nil
}

func newKeyBackgroundCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "background on|off",
		Short: "Turn background LLM spending on or off for your account",
		Long: `Turn the daemon's background LLM work (conversation summaries, reviews and
embeddings) on or off for your account. Turning it off stops every background
job for your conversations; agent turns are unaffected.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var enabled bool
			switch strings.ToLower(args[0]) {
			case "on":
				enabled = true
			case "off":
				enabled = false
			default:
				return fmt.Errorf("background must be \"on\" or \"off\" (got %q)", args[0])
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			if _, err := ep.control().SetBackgroundSpend(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.SetBackgroundSpendRequest{Enabled: enabled})); err != nil {
				return err
			}
			word := "off"
			if enabled {
				word = "on"
			}
			fmt.Fprintf(cmd.OutOrStdout(), "background spend %s\n", word)
			return nil
		},
	}
	cmd.ValidArgsFunction = cobra.FixedCompletions([]string{"on", "off"}, cobra.ShellCompDirectiveNoFileComp)
	return cmd
}
