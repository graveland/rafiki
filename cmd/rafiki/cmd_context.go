// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"
	"github.com/spf13/cobra"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/table"
)

// contextEstimateNote is the footer every breakdown view ends with: token
// counts are shared out from the provider's reported prompt size, so they are
// estimates of the last completed request, not exact per-block counts.
const contextEstimateNote = "Sizes are estimates, as of the last request."

func newContextCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "context <id|name>",
		Short: "Show what fills an agent's context",
		Args:  cobra.ExactArgs(1),
		RunE:  runContext,
	}
	cmd.Flags().Bool("items", false, "Show each group's items as indented rows")
	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeChildren(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
	}
	return cmd
}

// runContext is a separate verb rather than a `get` flag because `get`'s JSON
// output is a fixed contract.
func runContext(cmd *cobra.Command, args []string) error {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	mode, useColor, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	ctrl := ep.control()
	ctx := cmdCtx(cmd)
	childID, err := resolveTargetConnect(ctx, ctrl, mustProfile(cmd).Name, args[0], ep.describe)
	if err != nil {
		return fmt.Errorf("resolve %q: %w", args[0], err)
	}
	resp, err := ctrl.GetContextBreakdown(ctx, connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: childID}))
	if err != nil {
		return contextError(err)
	}
	showItems, _ := cmd.Flags().GetBool("items")
	return emitContext(cmd.OutOrStdout(), resp.Msg, mode, useColor, showItems)
}

// contextError turns the two failure shapes this verb meets into text: an old
// daemon answers Unimplemented, which needs an upgrade hint; everything else
// renders through the shared formatter so a daemon reason survives.
func contextError(err error) error {
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return errors.New("this daemon does not report context details; upgrade it")
	}
	return errors.New(formatConnectErr(err))
}

// emitContext writes the breakdown in the resolved output mode. JSON and JSONL
// are the response's canonical protojson, so a script reads the same fields
// the cockpit does; the table is the human view.
func emitContext(w io.Writer, resp *rafikiv1.GetContextBreakdownResponse, mode outputMode, useColor, showItems bool) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(w, resp, mode)
	}
	for _, line := range contextSummaryLines(resp) {
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
	}
	if err := renderContextTable(w, resp, useColor, showItems); err != nil {
		return err
	}
	if err := renderContextLargest(w, resp.GetLargest(), useColor); err != nil {
		return err
	}
	if warning := resp.GetWarning(); warning != "" {
		if _, err := fmt.Fprintln(w, warning); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, contextEstimateNote)
	return err
}

// contextSummaryLines are the lines above the table. Besides the headline they
// report the free space left when the window and prompt are both known, and
// the prompt size at which the daemon's context-filling warning fires when the
// daemon reported a threshold and a window. Free space is computed here from
// the two reported numbers so the view needs no extra wire field.
func contextSummaryLines(resp *rafikiv1.GetContextBreakdownResponse) []string {
	prompt := resp.GetPromptTokens()
	window := int64(resp.GetContextWindow())
	lines := []string{contextHeadline(resp)}
	if prompt > 0 && window > 0 {
		free := window - prompt
		if free < 0 {
			free = 0
		}
		lines = append(lines, "Free  "+tokenEstimateCell(free))
	}
	if warningTokens := resp.GetContextWarningTokens(); warningTokens > 0 && window > 0 {
		lines = append(lines, fmt.Sprintf("Warning at %s (%d%%)",
			formatTokenK(warningTokens), contextShare(warningTokens, window)))
	}
	return lines
}

// contextHeadline is the line above the table: the prompt's report size and,
// when the model's window is known, the share of it the request filled.
func contextHeadline(resp *rafikiv1.GetContextBreakdownResponse) string {
	prompt := formatTokenK(resp.GetPromptTokens())
	if window := int64(resp.GetContextWindow()); window > 0 {
		return fmt.Sprintf("Context: %s of %s tokens (%d%%)",
			prompt, formatTokenK(window), contextShare(resp.GetPromptTokens(), window))
	}
	return fmt.Sprintf("Context: %s tokens", prompt)
}

func renderContextTable(w io.Writer, resp *rafikiv1.GetContextBreakdownResponse, useColor, showItems bool) error {
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "SECTION", "GROUP", "COUNT", "TOKENS", "SHARE")...)
	prompt := resp.GetPromptTokens()
	for _, g := range resp.GetGroups() {
		title := g.GetName()
		if title == "" {
			title = g.GetKind()
		}
		tb.Row(g.GetSection(), title,
			strconv.Itoa(int(g.GetCount())),
			tokenEstimateCell(g.GetTokens()),
			contextShareCell(g.GetTokens(), prompt))
		if !showItems {
			continue
		}
		for _, it := range g.GetItems() {
			// An item sits under its group: an empty section and an indented
			// name keep the nesting legible without a second table.
			tb.Row("", "  "+it.GetName(),
				strconv.Itoa(int(it.GetCount())),
				tokenEstimateCell(it.GetTokens()),
				contextShareCell(it.GetTokens(), prompt))
		}
	}
	return tb.Render()
}

// renderContextLargest is the "Largest items" section below the group table:
// the largest single blocks of the conversation, each keyed by the ordinal
// GetHistory numbers its message by so the reader can find it in the
// transcript. The section is omitted when the daemon reported none.
func renderContextLargest(w io.Writer, largest []*rafikiv1.ContextLargest, useColor bool) error {
	if len(largest) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(w, "\nLargest items\n"); err != nil {
		return err
	}
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "ORDINAL", "ITEM", "BYTES", "TOKENS")...)
	for _, l := range largest {
		tb.Row("#"+strconv.Itoa(int(l.GetOrdinal())),
			contextLargestLabel(l.GetLabel()),
			strconv.FormatInt(l.GetBytes(), 10),
			tokenEstimateCell(l.GetTokens()))
	}
	return tb.Render()
}

// contextLargestLabel keeps a label to one table cell: escape sequences
// stripped, line breaks and tabs flattened to spaces, and other control
// characters dropped, the same guard the cockpit's context pane puts on the
// text it prints from the same field. An empty label reads "(unnamed)".
func contextLargestLabel(label string) string {
	label = ansi.Strip(label)
	label = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return -1
		}
		return r
	}, label)
	label = strings.TrimSpace(label)
	if label == "" {
		return "(unnamed)"
	}
	return label
}

func tokenEstimateCell(tokens int64) string {
	return "~" + formatTokenK(tokens)
}

func contextShareCell(part, total int64) string {
	return fmt.Sprintf("%d%%", contextShare(part, total))
}

// formatTokenK abbreviates a token count the way the context views write it
// (310k, 1000k, ~145k); a count below one thousand stays exact. Thousands are
// truncated, not rounded, so the CLI prints the same number as the cockpit's
// fmtTok and the daemon's warning text.
func formatTokenK(tokens int64) string {
	if tokens < 1000 {
		return strconv.FormatInt(tokens, 10)
	}
	return strconv.FormatInt(tokens/1000, 10) + "k"
}

// contextShare is part as a whole-number percentage of total, and 0 when the
// total is unknown. The counts are estimates themselves, so a decimal share
// would claim precision they do not have.
func contextShare(part, total int64) int64 {
	if total <= 0 || part <= 0 {
		return 0
	}
	return int64(math.Round(float64(part) * 100 / float64(total)))
}
