// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const settingsExecutorSetAll = "all"

func newSettingsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "settings <id|name>",
		Short: "Change a child's executor set, secret set, provider keys, notify policy and context warning level",
		Long: "Change a child's executor set, secret set, provider keys, notify policy and\n" +
			"context warning level with OPERATOR authority: unlike the agent-facing tools,\n" +
			"this may target any child at any depth. Every field you omit is left\n" +
			"unchanged; the write is atomic across the fields you pass.\n\n" +
			"--executors is a comma-separated list of machine names or ids, or\n" +
			"the single entry \"all\". --secrets is a comma-separated list of\n" +
			"secret patterns, or the literal \"none\" for the empty set.\n" +
			"--key <provider>/<name> sets the provider's key selection (repeatable;\n" +
			"<provider>/central is accepted); providers not named keep their\n" +
			"current selection. --notify is \"all\" or \"result\".\n" +
			"--context-warning is \"default\" for the adaptive default, or a\n" +
			"fraction of the model window from 0.3 to 0.9 at which the agent is\n" +
			"warned that its context is nearly full.",
		Args: cobra.ExactArgs(1),
		RunE: runSettings,
	}
	cmd.Flags().String("executors", "", "executors this child may address: machine names, ids, or \"all\" (comma-separated)")
	cmd.Flags().String("secrets", "", "secret patterns this child may use (comma-separated), or \"none\" for none")
	cmd.Flags().StringArray("key", nil, "provider key selection as <provider>/<name>, or <provider>/central (repeatable)")
	cmd.Flags().String("notify", "", "when this child's progress wakes its spawner: all or result")
	cmd.Flags().String("context-warning", "", "warning level for the context-full notice: \"default\", or a fraction of the window from 0.3 to 0.9")

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return completeChildren(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
		}
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	_ = cmd.RegisterFlagCompletionFunc("key", completeKeyFlag)
	_ = cmd.RegisterFlagCompletionFunc("notify", cobra.FixedCompletions(
		[]string{protocol.NotifyAll, protocol.NotifyResult}, cobra.ShellCompDirectiveNoFileComp))
	_ = cmd.RegisterFlagCompletionFunc("context-warning", cobra.FixedCompletions(
		[]string{protocol.ContextWarningDefault, "0.5", "0.6", "0.7", "0.8"}, cobra.ShellCompDirectiveNoFileComp))
	_ = cmd.RegisterFlagCompletionFunc("executors", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		head, last := completionCommaHead(toComplete)
		cands := append(completeExecutor(cmd, "", last), settingsExecutorSetAll)
		return completionCommaList(head, last, cands), cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveNoSpace
	})
	_ = cmd.RegisterFlagCompletionFunc("secrets", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		head, last := completionCommaHead(toComplete)
		cands := append(settingsSecretNameCompletions(cmd, last), secretSetLiterals...)
		return completionCommaList(head, last, cands), cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveNoSpace
	})
	return cmd
}

// completionCommaHead splits a comma list at its last comma so a completion
// keeps the already-typed elements and replaces only the element in flight.
func completionCommaHead(toComplete string) (head, last string) {
	if i := strings.LastIndex(toComplete, ","); i >= 0 {
		return toComplete[:i+1], toComplete[i+1:]
	}
	return "", toComplete
}

func completionCommaList(head, last string, cands []string) []string {
	filtered := filterByPrefix(cands, last)
	out := make([]string, 0, len(filtered))
	for _, cand := range filtered {
		out = append(out, head+cand)
	}
	return out
}

// settingsSecretNameCompletions lists the caller's secret definition names
// with the given prefix, degrading to no candidates on any failure.
func settingsSecretNameCompletions(cmd *cobra.Command, toComplete string) []string {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(cmdCtx(cmd), completionDeadline)
	defer cancel()
	resp, err := ep.control().ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(resp.Msg.GetRows()))
	for _, row := range resp.Msg.GetRows() {
		out = append(out, row.GetName())
	}
	return out
}

func runSettings(cmd *cobra.Command, args []string) error {
	executorsChanged := cmd.Flags().Changed("executors")
	secretsChanged := cmd.Flags().Changed("secrets")
	keyChanged := cmd.Flags().Changed("key")
	notifyChanged := cmd.Flags().Changed("notify")
	contextWarningChanged := cmd.Flags().Changed("context-warning")

	if !executorsChanged && !secretsChanged && !keyChanged && !notifyChanged && !contextWarningChanged {
		return fmt.Errorf("pass at least one of --executors, --secrets, --key, --notify, --context-warning")
	}

	req := &rafikiv1.SetSettingsRequest{}
	if executorsChanged {
		raw, _ := cmd.Flags().GetString("executors")
		entries := splitSettingsList(raw)
		if len(entries) == 0 {
			return fmt.Errorf("--executors needs at least one executor or all")
		}
		req.Executors = &rafikiv1.StringList{Items: entries}
	}
	if secretsChanged {
		raw, _ := cmd.Flags().GetString("secrets")
		entries, err := parseSettingsSecrets(raw)
		if err != nil {
			return err
		}
		req.Secrets = &rafikiv1.StringList{Items: entries}
	}
	if keyChanged {
		raw, _ := cmd.Flags().GetStringArray("key")
		keys, err := parseProviderKeyFlags(raw)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return fmt.Errorf("--key needs a <provider>/<name> value")
		}
		req.ProviderKeys = &rafikiv1.ProviderKeys{Keys: keys}
	}
	if notifyChanged {
		raw, _ := cmd.Flags().GetString("notify")
		normalized, ok := protocol.NormalizeNotify(raw)
		if !ok {
			return fmt.Errorf("notify %q is not one of \"all\", \"result\"", raw)
		}
		req.Notify = &normalized
	}
	if contextWarningChanged {
		raw, _ := cmd.Flags().GetString("context-warning")
		level, ok := protocol.NormalizeContextWarning(raw)
		if !ok {
			return fmt.Errorf("context-warning %q is not \"default\" or a number from 0.3 to 0.9", raw)
		}
		formatted := protocol.FormatContextWarning(level)
		req.ContextWarning = &formatted
	}

	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	client := ep.control()
	ctx := cmdCtx(cmd)

	childID, err := resolveChildConnect(ctx, ep, client, args[0])
	if err != nil {
		return err
	}
	req.ChildId = childID

	resp, err := client.SetSettings(ctx, connect.NewRequest(req))
	if err != nil {
		return diagnoseConnectError(err, ep.describe)
	}

	mode, _, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(cmd.OutOrStdout(), resp.Msg, mode)
	}

	w := cmd.OutOrStdout()
	if resp.Msg.Executors != nil {
		fmt.Fprintf(w, "%s: executors set to %s\n", childID, strings.Join(resp.Msg.GetExecutors().GetItems(), ", "))
	}
	if resp.Msg.Secrets != nil {
		items := resp.Msg.GetSecrets().GetItems()
		rendered := "none"
		if len(items) > 0 {
			rendered = strings.Join(items, ", ")
		}
		fmt.Fprintf(w, "%s: secrets set to %s\n", childID, rendered)
	}
	if resp.Msg.ProviderKeys != nil {
		fmt.Fprintf(w, "%s: provider keys set to %s\n", childID, formatProviderKeySelection(resp.Msg.GetProviderKeys().GetKeys()))
	}
	if resp.Msg.Notify != nil {
		fmt.Fprintf(w, "%s: notify set to %s\n", childID, resp.Msg.GetNotify())
	}
	if resp.Msg.ContextWarning != nil {
		fmt.Fprintf(w, "%s: context warning set to %s\n", childID, resp.Msg.GetContextWarning())
	}
	return nil
}

func splitSettingsList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseSettingsSecrets(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("--secrets needs patterns or none")
	}
	if trimmed == "none" {
		return []string{}, nil
	}
	entries := splitSettingsList(raw)
	if len(entries) == 0 {
		return nil, fmt.Errorf("--secrets needs patterns or none")
	}
	return entries, nil
}
