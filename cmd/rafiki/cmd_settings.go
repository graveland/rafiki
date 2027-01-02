// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/claudetools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/table"
)

const settingsExecutorSetAll = "all"

// settingsNotAppliedMessage is the error a change returns when a requested
// list came back absent: the daemon does not know the field and ignored it.
// The per-field explanation is printed on stderr before it, so this line names
// the failure without repeating it.
const settingsNotAppliedMessage = "the daemon did not apply all requested settings"

func newSettingsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "settings <id|name>",
		Short: "Change a child's executor set, secret set, provider keys, notify policy, context warning level and tool selections",
		Long: "Change a child's executor set, secret set, provider keys, notify policy,\n" +
			"context warning level and tool selections with OPERATOR authority:\n" +
			"unlike the agent-facing tools, this may target any child at any depth.\n" +
			"Every field you omit is left unchanged; the write is atomic across the\n" +
			"fields you pass.\n\n" +
			"--executors is a comma-separated list of machine names or ids, or\n" +
			"the single entry \"all\". --secrets is a comma-separated list of\n" +
			"secret patterns, or the literal \"none\" for the empty set.\n" +
			"--key <provider>/<name> sets the provider's key selection (repeatable;\n" +
			"<provider>/central is accepted); providers not named keep their\n" +
			"current selection. --notify is \"all\" or \"result\".\n" +
			"--context-warning is \"default\" for the adaptive default, or a\n" +
			"fraction of the model window from 0.3 to 0.9 at which the agent is\n" +
			"warned that its context is nearly full.\n" +
			"--tools, --mcp-servers and --skills are a comma list, \"all\" or \"none\";\n" +
			"tools and skills are for fundi agents, and mcp servers also reach claude\n" +
			"agents, which restart on the same session to apply the change. When\n" +
			"every entry starts with + or -, the value edits the current list\n" +
			"instead of replacing it: +x adds x, -x removes it, and -linear removes\n" +
			"linear/... entries too. Pass --list-tools to see what an agent could\n" +
			"have, with its size.\n" +
			"--claude-mcp-servers and --claude-tools choose which of Claude Code's\n" +
			"own MCP servers and built-in tools a claude child gets: a comma list,\n" +
			"\"all\", or \"none\" for none.",
		Args: cobra.ExactArgs(1),
		RunE: runSettings,
	}
	cmd.Flags().String("executors", "", "executors this child may address: machine names, ids, or \"all\" (comma-separated)")
	cmd.Flags().String("secrets", "", "secret patterns this child may use (comma-separated), or \"none\" for none")
	cmd.Flags().StringArray("key", nil, "provider key selection as <provider>/<name>, or <provider>/central (repeatable)")
	cmd.Flags().String("notify", "", "when this child's progress wakes its spawner: all or result")
	cmd.Flags().String("context-warning", "", "warning level for the context-full notice: \"default\", or a fraction of the window from 0.3 to 0.9")
	cmd.Flags().String("claude-mcp-servers", "",
		"Claude Code's own MCP servers this agent gets: names or server/tool, 'all' or 'none' (claude only)")
	cmd.Flags().String("claude-tools", "",
		"Claude Code's built-in tools this agent gets, 'all' or 'none' (claude only)")
	cmd.Flags().String("tools", "",
		"built-in tools this agent gets: names, 'all' or 'none', or +name/-name to change the current list (fundi only)")
	cmd.Flags().String("mcp-servers", "",
		"rafiki MCP servers this agent reaches: names or server/tool, 'all' or 'none', or +name/-name to change the current list (fundi; a claude agent restarts)")
	cmd.Flags().String("skills", "",
		"skills this agent gets: names, 'all' or 'none', or +name/-name to change the current list (fundi only)")
	cmd.Flags().Bool("list-tools", false, "list the tools, MCP servers and skills this agent could have, and its current choice")
	cmd.Flags().Bool("refresh", false, "with --list-tools: connect to each MCP server instead of using its saved tool list")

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
	claudeMCPServersChanged := cmd.Flags().Changed("claude-mcp-servers")
	claudeToolsChanged := cmd.Flags().Changed("claude-tools")
	toolsChanged := cmd.Flags().Changed("tools")
	mcpServersChanged := cmd.Flags().Changed("mcp-servers")
	skillsChanged := cmd.Flags().Changed("skills")
	listTools, _ := cmd.Flags().GetBool("list-tools")
	refresh, _ := cmd.Flags().GetBool("refresh")

	anyChange := executorsChanged || secretsChanged || keyChanged || notifyChanged || contextWarningChanged ||
		claudeMCPServersChanged || claudeToolsChanged || toolsChanged || mcpServersChanged || skillsChanged
	if listTools {
		if anyChange {
			return errors.New("--list-tools cannot be combined with a change")
		}
		return runSettingsListTools(cmd, args[0], refresh)
	}
	if refresh {
		return errors.New("--refresh needs --list-tools")
	}
	if !anyChange {
		return fmt.Errorf("pass at least one of --executors, --secrets, --key, --notify, --context-warning, --claude-mcp-servers, --claude-tools, --tools, --mcp-servers, --skills, --list-tools")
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
	if claudeMCPServersChanged {
		raw, _ := cmd.Flags().GetString("claude-mcp-servers")
		items, err := parseClaudeListValue("--claude-mcp-servers", raw, claudetools.ValidateServers)
		if err != nil {
			return err
		}
		req.ClaudeMcpServers = &rafikiv1.StringList{Items: *items}
	}
	if claudeToolsChanged {
		raw, _ := cmd.Flags().GetString("claude-tools")
		items, err := parseClaudeListValue("--claude-tools", raw, claudetools.ValidateTools)
		if err != nil {
			return err
		}
		req.ClaudeTools = &rafikiv1.StringList{Items: *items}
	}

	// Parse the three tool selection flags before any dial, so a malformed
	// value is refused locally. Additive values are resolved against the
	// listing once the child is known.
	listFlags := make([]settingsListFlag, 0, 3)
	for _, spec := range []struct {
		changed bool
		kind    settingsListKind
		flag    string
	}{
		{toolsChanged, settingsToolsKind, "tools"},
		{mcpServersChanged, settingsMCPKind, "mcp-servers"},
		{skillsChanged, settingsSkillsKind, "skills"},
	} {
		if !spec.changed {
			continue
		}
		raw, _ := cmd.Flags().GetString(spec.flag)
		change, err := parseSettingsListValue(spec.kind, raw)
		if err != nil {
			return err
		}
		listFlags = append(listFlags, settingsListFlag{change: change})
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

	// A tool selection the agent's kind does not accept is refused locally in
	// the daemon's own words, before any listing is consulted: a claude
	// listing has no chosen tools or skills, so the list arithmetic would
	// otherwise answer that a removal names nothing in the list. The same
	// summary tells the turn-ends note whether the child is a live fundi
	// agent.
	var childSummary *rafikiv1.ChildSummary
	if toolsChanged || mcpServersChanged || skillsChanged {
		childSummary, _ = settingsChildSummary(ctx, client, childID)
		if err := settingsKindRefusal(childSummary, toolsChanged, mcpServersChanged, skillsChanged); err != nil {
			return err
		}
	}

	var listResp *rafikiv1.ListAgentToolsResponse
	for i := range listFlags {
		if listFlags[i].change.replace != nil {
			setSettingsListField(req, listFlags[i].change.kind, *listFlags[i].change.replace)
			continue
		}
		if listResp == nil {
			listResp, err = settingsListing(ctx, client, childID, false, ep.describe)
			if err != nil {
				return err
			}
		}
		universe, current := settingsUniverseFor(listResp, listFlags[i].change.kind)
		next, err := editSettingsList(listFlags[i].change.kind, current, listFlags[i].change.ops, universe, args[0])
		if err != nil {
			return err
		}
		if slices.Equal(current, next) {
			listFlags[i].unchanged = true
			continue
		}
		setSettingsListField(req, listFlags[i].change.kind, next)
	}

	sent := req.Executors != nil || req.Secrets != nil || req.ProviderKeys != nil || req.Notify != nil ||
		req.ContextWarning != nil || req.ClaudeMcpServers != nil || req.ClaudeTools != nil ||
		req.Tools != nil || req.McpServers != nil || req.Skills != nil

	var resp *connect.Response[rafikiv1.SetSettingsResponse]
	if sent {
		resp, err = client.SetSettings(ctx, connect.NewRequest(req))
		if err != nil {
			return diagnoseConnectError(err, ep.describe)
		}
	}

	mode, _, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	var msg *rafikiv1.SetSettingsResponse
	if sent {
		msg = resp.Msg
	}
	if mode == outputJSON || mode == outputJSONL {
		unapplied := settingsReportUnapplied(cmd.ErrOrStderr(), childID, msg, listFlags)
		if !sent {
			// Every requested list was unchanged, so there is no response to
			// render; the JSON contract still owes one record on stdout.
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), "{}"); err != nil {
				return err
			}
		} else if err := emitProto(cmd.OutOrStdout(), resp.Msg, mode); err != nil {
			return err
		}
		if unapplied > 0 {
			return errors.New(settingsNotAppliedMessage)
		}
		return nil
	}

	w := cmd.OutOrStdout()
	if msg.GetExecutors() != nil {
		fmt.Fprintf(w, "%s: executors set to %s\n", childID, strings.Join(msg.GetExecutors().GetItems(), ", "))
	}
	if msg.GetSecrets() != nil {
		items := msg.GetSecrets().GetItems()
		rendered := "none"
		if len(items) > 0 {
			rendered = strings.Join(items, ", ")
		}
		fmt.Fprintf(w, "%s: secrets set to %s\n", childID, rendered)
	}
	if msg.GetProviderKeys() != nil {
		fmt.Fprintf(w, "%s: provider keys set to %s\n", childID, formatProviderKeySelection(msg.GetProviderKeys().GetKeys()))
	}
	if msg != nil && msg.Notify != nil {
		fmt.Fprintf(w, "%s: notify set to %s\n", childID, msg.GetNotify())
	}
	if msg != nil && msg.ContextWarning != nil {
		fmt.Fprintf(w, "%s: context warning set to %s\n", childID, msg.GetContextWarning())
	}
	if msg.GetClaudeMcpServers() != nil {
		fmt.Fprintf(w, "%s: claude mcp servers set to %s\n", childID, renderClaudeToolList(msg.GetClaudeMcpServers().GetItems()))
	}
	if msg.GetClaudeTools() != nil {
		fmt.Fprintf(w, "%s: claude tools set to %s\n", childID, renderClaudeToolList(msg.GetClaudeTools().GetItems()))
	}
	toolListsSent := false
	for _, lf := range listFlags {
		kind := lf.change.kind
		if lf.unchanged {
			fmt.Fprintf(w, "%s: %s unchanged\n", childID, kind.plural)
			continue
		}
		if !settingsListPresent(msg, kind) {
			// An older daemon ignores fields it does not know; rendering the
			// absent field would claim it cleared the agent's list, so the
			// change is reported as not applied on stderr instead.
			fmt.Fprintf(cmd.ErrOrStderr(), "%s: %s not applied: this daemon cannot change an agent's %s; upgrade it\n", childID, kind.plural, kind.plural)
			continue
		}
		fmt.Fprintf(w, "%s: %s set to %s\n", childID, kind.plural, renderClaudeToolList(settingsListFromResponse(msg, kind)))
		toolListsSent = true
	}
	// Warnings are notices about the stored change, not the value: stderr, so
	// the table on stdout stays the change itself.
	for _, warning := range msg.GetWarnings() {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", warning)
	}
	if toolListsSent && settingsSummaryIsLiveFundi(childSummary) {
		fmt.Fprintf(w, "%s: applies when its turn ends\n", childID)
	}
	if settingsCountUnapplied(msg, listFlags) > 0 {
		return errors.New(settingsNotAppliedMessage)
	}
	return nil
}

// settingsReportUnapplied writes one stderr line per requested list the
// response does not carry and returns how many there were. A daemon older than
// the fields ignores them, so the change did not happen.
func settingsReportUnapplied(errOut io.Writer, childID string, msg *rafikiv1.SetSettingsResponse, flags []settingsListFlag) int {
	n := 0
	for _, lf := range flags {
		if lf.unchanged || settingsListPresent(msg, lf.change.kind) {
			continue
		}
		kind := lf.change.kind
		fmt.Fprintf(errOut, "%s: %s not applied: this daemon cannot change an agent's %s; upgrade it\n", childID, kind.plural, kind.plural)
		n++
	}
	return n
}

// settingsCountUnapplied is how many requested lists the response does not
// carry.
func settingsCountUnapplied(msg *rafikiv1.SetSettingsResponse, flags []settingsListFlag) int {
	n := 0
	for _, lf := range flags {
		if !lf.unchanged && !settingsListPresent(msg, lf.change.kind) {
			n++
		}
	}
	return n
}

// renderClaudeToolList prints a claude_mcp_servers or claude_tools selection:
// empty is none, the sole entry "all" is all, and anything else is joined.
func renderClaudeToolList(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, ", ")
}

// settingsListFlag is one tool selection flag as given on the command line,
// with the outcome the output reports.
type settingsListFlag struct {
	change    settingsFlagChange
	unchanged bool
}

// runSettingsListTools answers `rafiki settings <agent> --list-tools
// [--refresh]`: what the agent's tools could be and what it chose.
func runSettingsListTools(cmd *cobra.Command, input string, refresh bool) error {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	ctx := cmdCtx(cmd)
	childID, err := resolveChildConnect(ctx, ep, ep.control(), input)
	if err != nil {
		return err
	}
	resp, err := settingsListing(ctx, ep.control(), childID, refresh, ep.describe)
	if err != nil {
		return err
	}
	mode, useColor, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(cmd.OutOrStdout(), resp, mode)
	}
	return emitAgentToolList(cmd.OutOrStdout(), resp, useColor)
}

// settingsListing calls ListAgentTools. An older daemon answers Unimplemented,
// which needs the upgrade hint this verb gives; anything else renders through
// the shared diagnosis so a daemon's own reason survives.
func settingsListing(ctx context.Context, client rafikiv1connect.ControlClient, childID string, refresh bool, endpoint string) (*rafikiv1.ListAgentToolsResponse, error) {
	resp, err := client.ListAgentTools(ctx, connect.NewRequest(&rafikiv1.ListAgentToolsRequest{
		ChildId: childID,
		Refresh: refresh,
	}))
	if err != nil {
		if connect.CodeOf(err) == connect.CodeUnimplemented {
			return nil, errors.New("this daemon cannot list an agent's tools; upgrade it")
		}
		return nil, diagnoseConnectError(err, endpoint)
	}
	return resp.Msg, nil
}

// emitAgentToolList writes the listing as a table: one row per built-in tool,
// per MCP server and each of its tools, and per skill, with what is active and
// the estimated token size of its definition.
func emitAgentToolList(w io.Writer, res *rafikiv1.ListAgentToolsResponse, useColor bool) error {
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "KIND", "NAME", "ON", "TOKENS")...)
	for _, t := range res.GetTools() {
		tb.Row("tool", t.GetName(), settingsOnOff(t.GetActive()), settingsTokenEstimate(t.GetBytes()))
	}
	for _, srv := range res.GetServers() {
		tb.Row("mcp", srv.GetName(), settingsOnOff(srv.GetActive()), settingsServerTokens(srv))
		for _, t := range srv.GetTools() {
			tb.Row("mcp", srv.GetName()+"/"+t.GetName(), settingsOnOff(t.GetActive()), settingsTokenEstimate(t.GetBytes()))
		}
	}
	for _, s := range res.GetSkills() {
		tb.Row("skill", s.GetName(), settingsOnOff(s.GetActive()), "?")
	}
	return tb.Render()
}

func settingsOnOff(on bool) string {
	if on {
		return "yes"
	}
	return "no"
}

// settingsTokenEstimate renders a definition's size in estimated tokens: four
// bytes per token, marked approximate. A server whose tools are unknown and a
// skill, which the listing reports no size for, print "?".
func settingsTokenEstimate(bytes int64) string {
	return "~" + strconv.FormatInt(bytes/4, 10)
}

func settingsServerTokens(srv *rafikiv1.AgentMcpServer) string {
	if !srv.GetListed() {
		return "?"
	}
	var total int64
	for _, t := range srv.GetTools() {
		total += t.GetBytes()
	}
	return settingsTokenEstimate(total)
}

// settingsChildSummary reads the child's summary. A failure is the caller's
// to treat as missing: the kind refusal and the turn-ends note are best-effort
// reads that never fail the change.
func settingsChildSummary(ctx context.Context, client rafikiv1connect.ControlClient, childID string) (*rafikiv1.ChildSummary, error) {
	resp, err := client.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetChild(), nil
}

// settingsKindRefusal refuses a tool selection flag for an agent kind the
// daemon refuses it for, using the daemon's own wording
// (`validateToolSelection`, cmd/rafikid/tool_selection.go), before any listing
// or list arithmetic runs.
func settingsKindRefusal(summary *rafikiv1.ChildSummary, toolsChanged, mcpServersChanged, skillsChanged bool) error {
	if summary == nil {
		return nil
	}
	kind := summary.GetKind()
	if kind == "" {
		kind = protocol.KindFundi
	}
	if toolsChanged && kind != protocol.KindFundi {
		return errors.New("tools applies only to fundi agents")
	}
	if skillsChanged && kind != protocol.KindFundi {
		return errors.New("skills applies only to fundi agents")
	}
	if mcpServersChanged && kind != protocol.KindFundi && kind != protocol.KindClaude {
		return errors.New("mcp_servers applies only to fundi and claude agents")
	}
	return nil
}

// settingsSummaryIsLiveFundi reports whether a child summary is a live fundi
// agent, the one kind an operator's tool edit reaches when its current turn
// ends.
func settingsSummaryIsLiveFundi(summary *rafikiv1.ChildSummary) bool {
	if summary == nil || summary.GetStatus() == string(protocol.StatusExited) {
		return false
	}
	return summary.GetKind() == "" || summary.GetKind() == protocol.KindFundi
}

// --- The three tool selection lists and their arithmetic ---

type settingsListSection int

const (
	settingsToolsSection settingsListSection = iota
	settingsMCPSection
	settingsSkillsSection
)

// settingsListKind names one of the three operator tool selections.
type settingsListKind struct {
	section settingsListSection
	plural  string // what the flag and the output call the list
	flag    string
}

var (
	settingsToolsKind  = settingsListKind{section: settingsToolsSection, plural: "tools", flag: "--tools"}
	settingsMCPKind    = settingsListKind{section: settingsMCPSection, plural: "mcp servers", flag: "--mcp-servers"}
	settingsSkillsKind = settingsListKind{section: settingsSkillsSection, plural: "skills", flag: "--skills"}
)

// settingsListOp is one +name or -name edit of the current list.
type settingsListOp struct {
	add   bool
	entry string
}

// settingsFlagChange is a parsed --tools, --mcp-servers or --skills value: a
// replacement list, or additive edits over the current one.
type settingsFlagChange struct {
	kind    settingsListKind
	replace *[]string
	ops     []settingsListOp
}

// parseSettingsListValue reads one of the three flags as --claude-tools does:
// "none" is the empty set, "all" is the sentinel entry, a comma list is those
// entries, and a value whose every entry starts with + or - is an additive
// edit of the current list. Mixing prefixed and bare entries is an error.
func parseSettingsListValue(kind settingsListKind, raw string) (settingsFlagChange, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return settingsFlagChange{}, fmt.Errorf(`%s needs a value: pass a name, "all", or "none" for the empty set`, kind.flag)
	}
	if trimmed == "none" {
		empty := []string{}
		return settingsFlagChange{kind: kind, replace: &empty}, nil
	}
	entries := splitSettingsList(raw)
	if len(entries) == 0 {
		return settingsFlagChange{}, fmt.Errorf(`%s needs a value: pass a name, "all", or "none" for the empty set`, kind.flag)
	}
	prefixed := 0
	for _, e := range entries {
		if strings.HasPrefix(e, "+") || strings.HasPrefix(e, "-") {
			prefixed++
		}
	}
	if prefixed > 0 && prefixed < len(entries) {
		return settingsFlagChange{}, fmt.Errorf("%s: start every entry with + or -, or none of them", kind.flag)
	}
	if prefixed == len(entries) {
		ops := make([]settingsListOp, 0, len(entries))
		for _, e := range entries {
			name := strings.TrimSpace(e[1:])
			if name == "" {
				return settingsFlagChange{}, fmt.Errorf("%s: %q names nothing", kind.flag, e)
			}
			ops = append(ops, settingsListOp{add: e[0] == '+', entry: name})
		}
		return settingsFlagChange{kind: kind, ops: ops}, nil
	}
	if len(entries) > 1 && slices.Contains(entries, settingsExecutorSetAll) {
		return settingsFlagChange{}, fmt.Errorf(`%s: "all" cannot be combined with other names`, kind.flag)
	}
	list := append([]string(nil), entries...)
	return settingsFlagChange{kind: kind, replace: &list}, nil
}

func setSettingsListField(req *rafikiv1.SetSettingsRequest, kind settingsListKind, items []string) {
	sl := &rafikiv1.StringList{Items: append([]string{}, items...)}
	switch kind.section {
	case settingsToolsSection:
		req.Tools = sl
	case settingsMCPSection:
		req.McpServers = sl
	case settingsSkillsSection:
		req.Skills = sl
	}
}

// settingsListPresent reports whether the response carries kind's field.
// Absent means a daemon that does not know the field ignored it, distinct from
// a present empty list (none).
func settingsListPresent(resp *rafikiv1.SetSettingsResponse, kind settingsListKind) bool {
	if resp == nil {
		return false
	}
	switch kind.section {
	case settingsToolsSection:
		return resp.Tools != nil
	case settingsMCPSection:
		return resp.McpServers != nil
	case settingsSkillsSection:
		return resp.Skills != nil
	}
	return false
}

func settingsListFromResponse(resp *rafikiv1.SetSettingsResponse, kind settingsListKind) []string {
	if resp == nil {
		return nil
	}
	switch kind.section {
	case settingsToolsSection:
		return resp.GetTools().GetItems()
	case settingsMCPSection:
		return resp.GetMcpServers().GetItems()
	case settingsSkillsSection:
		return resp.GetSkills().GetItems()
	}
	return nil
}

// settingsChosenList reads the current choice from a listing.
func settingsChosenList(resp *rafikiv1.ListAgentToolsResponse, kind settingsListKind) []string {
	switch kind.section {
	case settingsToolsSection:
		return resp.GetChosenTools().GetItems()
	case settingsMCPSection:
		return resp.GetChosenMcpServers().GetItems()
	case settingsSkillsSection:
		return resp.GetChosenSkills().GetItems()
	}
	return nil
}

// settingsToolUniverse is what the listing says an agent could have, in the
// shape the list arithmetic needs: every available name of a tool or skill
// list, and every MCP server with the tool names whose lists are known.
type settingsToolUniverse struct {
	names        []string
	serverTools  map[string][]string
	serverListed map[string]bool
}

func (u settingsToolUniverse) tools(server string) []string { return u.serverTools[server] }
func (u settingsToolUniverse) listed(server string) bool    { return u.serverListed[server] }

// settingsUniverseFor builds the universe and the current choice for one list
// from one listing.
func settingsUniverseFor(resp *rafikiv1.ListAgentToolsResponse, kind settingsListKind) (settingsToolUniverse, []string) {
	current := append([]string(nil), settingsChosenList(resp, kind)...)
	switch kind.section {
	case settingsToolsSection:
		out := settingsToolUniverse{}
		for _, t := range resp.GetTools() {
			out.names = append(out.names, t.GetName())
		}
		return out, current
	case settingsSkillsSection:
		out := settingsToolUniverse{}
		for _, s := range resp.GetSkills() {
			out.names = append(out.names, s.GetName())
		}
		return out, current
	default:
		out := settingsToolUniverse{serverTools: map[string][]string{}, serverListed: map[string]bool{}}
		for _, srv := range resp.GetServers() {
			name := srv.GetName()
			out.names = append(out.names, name)
			out.serverListed[name] = srv.GetListed()
			for _, t := range srv.GetTools() {
				out.serverTools[name] = append(out.serverTools[name], t.GetName())
			}
		}
		return out, current
	}
}

// editSettingsList applies a flag's additive edits to the current list. A
// current "all" is left alone by an addition and expanded to every available
// name before a removal. The result is the list to store, changed or not.
func editSettingsList(kind settingsListKind, current []string, ops []settingsListOp, avail settingsToolUniverse, agent string) ([]string, error) {
	list := make([]string, len(current))
	copy(list, current)
	for _, op := range ops {
		if op.add {
			if isSettingsAllList(list) {
				// With all, an addition changes nothing.
				continue
			}
			if kind.section == settingsMCPSection {
				list = addMCPSettingsEntry(list, op.entry, avail)
			} else {
				list = addSimpleSettingsEntry(list, op.entry, avail)
			}
			continue
		}
		if isSettingsAllList(list) {
			list = append([]string(nil), avail.names...)
		}
		var err error
		if kind.section == settingsMCPSection {
			list, err = removeMCPSettingsEntry(kind, list, op.entry, avail, agent)
		} else {
			list, err = removeSimpleSettingsEntry(kind, list, op.entry, avail)
		}
		if err != nil {
			return nil, err
		}
	}
	return dedupeSettingsList(list), nil
}

// dedupeSettingsList removes repeated entries, keeping the first one's place.
func dedupeSettingsList(list []string) []string {
	out := make([]string, 0, len(list))
	for _, e := range list {
		if !slices.Contains(out, e) {
			out = append(out, e)
		}
	}
	return out
}

func isSettingsAllList(list []string) bool {
	return len(list) == 1 && list[0] == settingsExecutorSetAll
}

func hasSettingsGlob(s string) bool {
	return strings.ContainsAny(s, "*?")
}

// --- Simple lists: built-in tools and skills ---

// simpleSettingsListAllows reports whether any entry allows name.
func simpleSettingsListAllows(list []string, name string) bool {
	for _, e := range list {
		if secrets.Match(e, name) {
			return true
		}
	}
	return false
}

// simpleSettingsEntryCovered reports whether the list already allows every
// name entry allows. A glob that matches no available name is covered only by
// an identical entry or by a list that allows everything.
func simpleSettingsEntryCovered(list []string, entry string, avail settingsToolUniverse) bool {
	if slices.Contains(list, entry) {
		return true
	}
	if slices.Contains(list, "*") {
		return true
	}
	if !hasSettingsGlob(entry) {
		return simpleSettingsListAllows(list, entry)
	}
	matched := false
	for _, n := range avail.names {
		if !secrets.Match(entry, n) {
			continue
		}
		matched = true
		if !simpleSettingsListAllows(list, n) {
			return false
		}
	}
	return matched
}

// simpleSettingsEntrySubsumed reports whether entry allows every available
// name e allows, and e allows at least one, so adding entry makes e redundant.
func simpleSettingsEntrySubsumed(entry, e string, avail settingsToolUniverse) bool {
	matched := false
	for _, n := range avail.names {
		if !secrets.Match(e, n) {
			continue
		}
		matched = true
		if !secrets.Match(entry, n) {
			return false
		}
	}
	return matched
}

func addSimpleSettingsEntry(list []string, entry string, avail settingsToolUniverse) []string {
	if simpleSettingsEntryCovered(list, entry, avail) {
		return list
	}
	out := make([]string, 0, len(list)+1)
	for _, e := range list {
		if e != entry && simpleSettingsEntrySubsumed(entry, e, avail) {
			continue
		}
		out = append(out, e)
	}
	return append(out, entry)
}

func removeSimpleSettingsEntry(kind settingsListKind, list []string, entry string, avail settingsToolUniverse) ([]string, error) {
	entryGlob := hasSettingsGlob(entry)
	out := make([]string, 0, len(list))
	removed := false
	for _, e := range list {
		switch {
		case e == entry:
			removed = true
		case entryGlob:
			if hasSettingsGlob(e) {
				// Two globs: entry drops e when it covers every available
				// name e matches.
				if simpleSettingsEntrySubsumed(entry, e, avail) {
					removed = true
					continue
				}
				out = append(out, e)
				continue
			}
			if secrets.Match(entry, e) {
				removed = true
				continue
			}
			out = append(out, e)
		default:
			// A literal removal: a glob in the current list that covers the
			// removed name is replaced by the available names it matches.
			if hasSettingsGlob(e) && secrets.Match(e, entry) {
				removed = true
				for _, n := range avail.names {
					if !secrets.Match(e, n) || secrets.Match(entry, n) {
						continue
					}
					if !slices.Contains(out, n) {
						out = append(out, n)
					}
				}
				continue
			}
			out = append(out, e)
		}
	}
	if !removed {
		return nil, fmt.Errorf("%s: %s is not in the list", kind.flag, entry)
	}
	return out, nil
}

// --- MCP server lists ---

// mcpSettingsEntryAllowsWhole reports whether entry allows a whole server.
func mcpSettingsEntryAllowsWhole(entry, server string) bool {
	return secrets.Match(entry, server)
}

// mcpSettingsEntryAllowsTool reports whether entry allows one tool of server:
// a whole-server entry allows every tool of it.
func mcpSettingsEntryAllowsTool(entry, server, tool string) bool {
	if secrets.Match(entry, server) {
		return true
	}
	serverPattern, toolPattern := mcpdefs.SplitPattern(entry)
	if toolPattern == "" {
		return false
	}
	return secrets.Match(serverPattern, server) && secrets.Match(toolPattern, tool)
}

func mcpSettingsListAllowsWhole(list []string, server string) bool {
	for _, e := range list {
		if mcpSettingsEntryAllowsWhole(e, server) {
			return true
		}
	}
	return false
}

func mcpSettingsListAllowsTool(list []string, server, tool string) bool {
	for _, e := range list {
		if mcpSettingsEntryAllowsTool(e, server, tool) {
			return true
		}
	}
	return false
}

// mcpSettingsEntryCovered reports whether the list already allows everything
// entry allows.
func mcpSettingsEntryCovered(list []string, entry string, avail settingsToolUniverse) bool {
	if slices.Contains(list, entry) {
		return true
	}
	if !hasSettingsGlob(entry) {
		server, tool := mcpdefs.SplitPattern(entry)
		if tool == "" {
			return mcpSettingsListAllowsWhole(list, server)
		}
		return mcpSettingsListAllowsTool(list, server, tool)
	}
	matched := false
	for _, s := range avail.names {
		if mcpSettingsEntryAllowsWhole(entry, s) {
			matched = true
			if !mcpSettingsListAllowsWhole(list, s) {
				return false
			}
		}
		for _, t := range avail.tools(s) {
			if mcpSettingsEntryAllowsTool(entry, s, t) {
				matched = true
				if !mcpSettingsListAllowsTool(list, s, t) {
					return false
				}
			}
		}
	}
	return matched
}

// mcpSettingsEntrySubsumed reports whether entry allows everything e allows,
// so adding entry makes e redundant. An entry that names what e names outright
// subsume it whether or not the server's tools are known ("+linear" replaces
// "linear/..."); otherwise the comparison is over the available targets, and
// an entry that allows none is kept rather than silently dropped.
func mcpSettingsEntrySubsumed(entry, e string, avail settingsToolUniverse) bool {
	eServer, eTool := mcpdefs.SplitPattern(e)
	if mcpSettingsEntryAllowsWhole(entry, eServer) {
		return true
	}
	if eTool != "" && !hasSettingsGlob(eTool) && mcpSettingsEntryAllowsTool(entry, eServer, eTool) {
		return true
	}
	matched := false
	for _, s := range avail.names {
		if mcpSettingsEntryAllowsWhole(e, s) {
			matched = true
			if !mcpSettingsEntryAllowsWhole(entry, s) {
				return false
			}
		}
		for _, t := range avail.tools(s) {
			if mcpSettingsEntryAllowsTool(e, s, t) {
				matched = true
				if !mcpSettingsEntryAllowsTool(entry, s, t) {
					return false
				}
			}
		}
	}
	return matched
}

func addMCPSettingsEntry(list []string, entry string, avail settingsToolUniverse) []string {
	if mcpSettingsEntryCovered(list, entry, avail) {
		return list
	}
	out := make([]string, 0, len(list)+1)
	for _, e := range list {
		if e != entry && mcpSettingsEntrySubsumed(entry, e, avail) {
			continue
		}
		out = append(out, e)
	}
	return append(out, entry)
}

// mcpToolsUnknownError is the refusal when a removal needs a server's tool
// names and the listing has none.
func mcpToolsUnknownError(server, agent string) error {
	return fmt.Errorf("%s's tools are not known yet; run: rafiki settings %s --list-tools --refresh", server, agent)
}

// mcpWholeGlobSubsumed reports whether x (a whole-server glob) covers every
// available server e (another whole-server glob) matches, and e matches one.
func mcpWholeGlobSubsumed(x, e string, avail settingsToolUniverse) bool {
	matched := false
	for _, s := range avail.names {
		if !secrets.Match(e, s) {
			continue
		}
		matched = true
		if !secrets.Match(x, s) {
			return false
		}
	}
	return matched
}

// removeMCPSettingsEntry removes one server, server pattern, or server/tool
// entry from an MCP server list. A whole server removed by server/tool becomes
// one entry per other tool, requiring that server's tools to be known; a glob
// entry covering a removed name becomes the available names it matches.
func removeMCPSettingsEntry(kind settingsListKind, list []string, entry string, avail settingsToolUniverse, agent string) ([]string, error) {
	xServer, xTool := mcpdefs.SplitPattern(entry)
	out := make([]string, 0, len(list))
	removed := false
	for _, e := range list {
		eServer, eTool := mcpdefs.SplitPattern(e)
		if e == entry {
			removed = true
			continue
		}
		if xTool == "" {
			// Removing a whole server, or a pattern of whole servers.
			if eTool == "" {
				if !hasSettingsGlob(e) {
					if hasSettingsGlob(xServer) && secrets.Match(xServer, e) {
						removed = true
						continue
					}
					out = append(out, e)
					continue
				}
				if !hasSettingsGlob(xServer) {
					if !secrets.Match(e, xServer) {
						out = append(out, e)
						continue
					}
					removed = true
					for _, s := range avail.names {
						if secrets.Match(e, s) && s != xServer {
							out = append(out, s)
						}
					}
					continue
				}
				if mcpWholeGlobSubsumed(xServer, e, avail) {
					removed = true
					continue
				}
				out = append(out, e)
				continue
			}
			// Current entry is a server/tool entry.
			if !hasSettingsGlob(e) {
				if secrets.Match(xServer, eServer) {
					removed = true
					continue
				}
				out = append(out, e)
				continue
			}
			// A glob server/tool entry: every tool of a removed server is
			// gone, so those servers need no tool list; the others do, to
			// materialize the entry.
			next, cut, err := removeMCPWholeFromToolGlob(eServer, eTool, xServer, avail, agent)
			if err != nil {
				return nil, err
			}
			if cut {
				removed = true
			}
			out = append(out, next...)
			continue
		}
		// Removing a server/tool entry, or a pattern of one.
		if eTool == "" {
			if !hasSettingsGlob(e) {
				if !secrets.Match(xServer, e) {
					out = append(out, e)
					continue
				}
				tools := avail.tools(e)
				if !avail.listed(e) {
					return nil, mcpToolsUnknownError(e, agent)
				}
				others, matched := excludeMCPTools(e, tools, xServer, xTool)
				if !matched {
					out = append(out, e)
					continue
				}
				removed = true
				out = append(out, others...)
				continue
			}
			next, cut, err := removeMCPToolFromWholeGlob(e, xServer, xTool, avail, agent)
			if err != nil {
				return nil, err
			}
			if cut {
				removed = true
			}
			out = append(out, next...)
			continue
		}
		if !hasSettingsGlob(e) {
			if secrets.Match(xServer, eServer) && secrets.Match(xTool, eTool) {
				removed = true
				continue
			}
			out = append(out, e)
			continue
		}
		next, cut, err := removeMCPToolFromToolGlob(eServer, eTool, xServer, xTool, avail, agent)
		if err != nil {
			return nil, err
		}
		if cut {
			removed = true
		}
		out = append(out, next...)
	}
	if !removed {
		return nil, fmt.Errorf("%s: %s is not in the list", kind.flag, entry)
	}
	return out, nil
}

// excludeMCPTools builds the per-tool entries for one whole server after a
// server/tool removal, and whether any tool matched the removal.
func excludeMCPTools(server string, tools []string, xServer, xTool string) ([]string, bool) {
	if !secrets.Match(xServer, server) {
		return nil, false
	}
	matched := false
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		if secrets.Match(xTool, t) {
			matched = true
			continue
		}
		out = append(out, server+"/"+t)
	}
	return out, matched
}

// removeMCPWholeFromToolGlob narrows a glob server/tool entry when whole
// servers are removed: removed servers are dropped, the others are
// materialized into their tools.
func removeMCPWholeFromToolGlob(eServer, eTool, xServer string, avail settingsToolUniverse, agent string) ([]string, bool, error) {
	// A literal server entry is dropped whole when x names it, so its tools
	// need not be known.
	if !hasSettingsGlob(eServer) {
		if !secrets.Match(xServer, eServer) {
			return []string{eServer + "/" + eTool}, false, nil
		}
		return nil, true, nil
	}
	touched := false
	var servers []string
	for _, s := range avail.names {
		if !secrets.Match(eServer, s) {
			continue
		}
		if secrets.Match(xServer, s) {
			touched = true
			continue
		}
		servers = append(servers, s)
	}
	if !touched {
		return []string{eServer + "/" + eTool}, false, nil
	}
	out := make([]string, 0, len(servers))
	for _, s := range servers {
		if !avail.listed(s) {
			return nil, false, mcpToolsUnknownError(s, agent)
		}
		for _, t := range avail.tools(s) {
			if secrets.Match(eTool, t) {
				out = append(out, s+"/"+t)
			}
		}
	}
	return out, true, nil
}

// removeMCPToolFromWholeGlob narrows a whole-server glob entry when one tool
// of a matching server is removed: the affected server becomes one entry per
// other tool, the others stay whole.
func removeMCPToolFromWholeGlob(e, xServer, xTool string, avail settingsToolUniverse, agent string) ([]string, bool, error) {
	touched := false
	for _, s := range avail.names {
		if secrets.Match(e, s) && secrets.Match(xServer, s) {
			touched = true
		}
	}
	if !touched {
		return []string{e}, false, nil
	}
	out := make([]string, 0, len(avail.names))
	removed := false
	for _, s := range avail.names {
		if !secrets.Match(e, s) {
			continue
		}
		if !secrets.Match(xServer, s) {
			out = append(out, s)
			continue
		}
		if !avail.listed(s) {
			return nil, false, mcpToolsUnknownError(s, agent)
		}
		others, matched := excludeMCPTools(s, avail.tools(s), xServer, xTool)
		if !matched {
			out = append(out, s)
			continue
		}
		removed = true
		out = append(out, others...)
	}
	return out, removed, nil
}

// removeMCPToolFromToolGlob narrows a glob server/tool entry when a server/tool
// is removed: it is replaced by the available server/tool names it matches and
// the removal does not take.
func removeMCPToolFromToolGlob(eServer, eTool, xServer, xTool string, avail settingsToolUniverse, agent string) ([]string, bool, error) {
	touched := false
	for _, s := range avail.names {
		if !secrets.Match(eServer, s) {
			continue
		}
		if !secrets.Match(xServer, s) {
			continue
		}
		if !avail.listed(s) {
			touched = true
			continue
		}
		for _, t := range avail.tools(s) {
			if secrets.Match(eTool, t) && secrets.Match(xTool, t) {
				touched = true
			}
		}
	}
	if !touched {
		return []string{eServer + "/" + eTool}, false, nil
	}
	out := make([]string, 0, len(avail.names))
	removed := false
	for _, s := range avail.names {
		if !secrets.Match(eServer, s) {
			continue
		}
		if !avail.listed(s) {
			return nil, false, mcpToolsUnknownError(s, agent)
		}
		for _, t := range avail.tools(s) {
			if !secrets.Match(eTool, t) {
				continue
			}
			if secrets.Match(xServer, s) && secrets.Match(xTool, t) {
				removed = true
				continue
			}
			out = append(out, s+"/"+t)
		}
	}
	return out, removed, nil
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
