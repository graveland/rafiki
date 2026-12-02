// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

type memoryProjectLookup func(context.Context, string) (*rafikiv1.MemoryProjectFacts, error)

var (
	errMemoryProjectFactsLimit     = errors.New("workspace project facts exceed render limits")
	errMemoryPreviewUnacknowledged = errors.New("upgrade the daemon for advanced memory preview; it did not acknowledge advanced rendering")
)

func newMemoryRenderCmd() *cobra.Command {
	return newMemoryRenderCmdWithLookup(gatherMemoryProjectFacts)
}

func newMemoryRenderCmdWithLookup(lookup memoryProjectLookup) *cobra.Command {
	var cwd, section, format string
	var stats, includePending, previewChild bool
	var previewTools []string
	cmd := &cobra.Command{
		Use:   "render",
		Short: "Preview the memory block for this working directory",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			prompt := format == "prompt"
			if !prompt && format != "text" {
				return fmt.Errorf("--format must be text or prompt")
			}
			if prompt && cmd.Flags().Changed("stats") {
				return fmt.Errorf("--stats cannot be used with --format prompt")
			}
			for _, flag := range []string{"include-pending", "preview-child", "preview-tool"} {
				if prompt && cmd.Flags().Changed(flag) {
					return fmt.Errorf("--%s cannot be used with --format prompt", flag)
				}
			}
			if section != "all" && section != "index" && section != "auto-load" {
				return fmt.Errorf("--section must be all, index, or auto-load")
			}
			req := &rafikiv1.RenderMemoryRequest{Section: section, IncludePending: includePending}
			if previewChild || cmd.Flags().Changed("preview-tool") {
				profile := &rafikiv1.MemoryPreviewProfile{Kind: rafikiv1.MemoryPreviewKind_MEMORY_PREVIEW_KIND_INTERACTIVE}
				if previewChild {
					profile.Kind = rafikiv1.MemoryPreviewKind_MEMORY_PREVIEW_KIND_CHILD
				}
				if cmd.Flags().Changed("preview-tool") {
					subset := &rafikiv1.MemoryPreviewToolSubset{}
					if len(previewTools) != 1 || previewTools[0] != "" {
						for _, name := range previewTools {
							if strings.TrimSpace(name) == "" {
								return fmt.Errorf("empty --preview-tool must be used alone to simulate no tools")
							}
						}
						subset.Names = previewTools
					}
					profile.ToolSubset = subset
				}
				req.PreviewProfile = profile
			}
			if _, managed := os.LookupEnv("RAFIKI_CHILD_ID"); prompt && managed {
				return nil
			}
			result, err := runMemoryRender(cmd, cwd, req, lookup)
			if err != nil {
				if !prompt {
					return err
				}
				// SessionStart should never fail because the daemon is unavailable.
				fmt.Fprintf(cmd.ErrOrStderr(), "memory render: %s\n", strings.Join(strings.Fields(err.Error()), " "))
				return nil
			}
			out := cmd.OutOrStdout()
			if prompt || (!stats && !includePending) {
				_, err = io.WriteString(out, result.GetText())
				return err
			}
			return printMemoryRenderDiagnostics(out, result, stats, includePending)
		},
	}
	cmd.Flags().StringVar(&cwd, "cwd", "", "Directory to gather project facts from (default: current directory)")
	cmd.Flags().StringVar(&section, "section", "all", "Section to print: all, index, or auto-load")
	cmd.Flags().StringVar(&format, "format", "text", "Output format: text or prompt")
	cmd.Flags().BoolVar(&stats, "stats", false, "Show project matching and size statistics")
	cmd.Flags().BoolVar(&includePending, "include-pending", false, "preview hypothetical approval and list proposals (named human only)")
	cmd.Flags().BoolVar(&previewChild, "preview-child", false, "simulate a daemon child instead of an interactive session")
	cmd.Flags().StringArrayVar(&previewTools, "preview-tool", nil, "replace simulated tool allowlist (repeatable; --preview-tool= for no tools)")
	return cmd
}

func runMemoryRender(cmd *cobra.Command, cwd string, req *rafikiv1.RenderMemoryRequest, lookup memoryProjectLookup) (*rafikiv1.RenderMemoryResponse, error) {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return nil, err
	}
	ctx := cmdCtx(cmd)
	factsCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	req.Facts, err = waitMemoryProjectFacts(factsCtx, cwd, lookup)
	cancel()
	if err != nil {
		// Never send a filesystem, subprocess, or other lookup diagnostic
		// verbatim; the server can echo this field in the rendered block.
		req.Facts = nil
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			req.FactsError = context.DeadlineExceeded.Error()
		case errors.Is(err, context.Canceled):
			req.FactsError = context.Canceled.Error()
		case errors.Is(err, projectctx.ErrFactsGitOutputLimit):
			req.FactsError = projectctx.ErrFactsGitOutputLimit.Error()
		case errors.Is(err, projectctx.ErrRenderFactsUTF8):
			req.FactsError = "workspace project facts contain invalid UTF-8"
		case errors.Is(err, errMemoryProjectFactsLimit):
			req.FactsError = errMemoryProjectFactsLimit.Error()
		default:
			req.FactsError = "could not gather workspace project facts"
		}
	}
	// Leave room for the daemon's snapshot deadline without hanging the hook
	// on a daemon that accepts the connection but never answers.
	rpcCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	client := ep.control()
	needsProbe := req.GetIncludePending() || req.GetPreviewProfile() != nil || req.GetFacts().GetMachineName() != ""
	if needsProbe {
		// A Wave 0 daemon can return the budget even though it lacks the
		// advanced renderer, and older daemons ignore additive request fields.
		// They refuse this selector. Probe the same endpoint without pending,
		// profiles or facts; actual rendering still checks the caller's authority.
		probe, err := client.RenderMemory(rpcCtx, connect.NewRequest(&rafikiv1.RenderMemoryRequest{Section: "auto-load"}))
		if err != nil {
			return nil, fmt.Errorf("could not verify advanced memory preview support: %w", diagnoseConnectError(err, ep.describe))
		}
		if probe.Msg.GetStats().GetAutoLoadBudgetBytes() <= 0 {
			return nil, errMemoryPreviewUnacknowledged
		}
	}
	resp, err := client.RenderMemory(rpcCtx, connect.NewRequest(req))
	if err != nil {
		return nil, diagnoseConnectError(err, ep.describe)
	}
	if (needsProbe || req.GetSection() == "auto-load") && resp.Msg.GetStats().GetAutoLoadBudgetBytes() <= 0 {
		return nil, errMemoryPreviewUnacknowledged
	}
	return resp.Msg, nil
}

// A filesystem syscall may not observe cancellation. Keep the slot until the
// lookup actually returns, so repeated in-process commands cannot accumulate
// stuck workers. A short-lived hook can exit without joining a stuck syscall.
var memoryProjectLookupSlot = make(chan struct{}, 1)

func waitMemoryProjectFacts(ctx context.Context, cwd string, lookup memoryProjectLookup) (*rafikiv1.MemoryProjectFacts, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case memoryProjectLookupSlot <- struct{}{}:
	default:
		return nil, errors.New("local project facts lookup is busy")
	}

	type result struct {
		facts *rafikiv1.MemoryProjectFacts
		err   error
	}
	done := make(chan result, 1)
	go func() {
		r := result{err: ctx.Err()}
		if r.err == nil {
			r.facts, r.err = lookup(ctx, cwd)
		}
		<-memoryProjectLookupSlot
		done <- r
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return r.facts, r.err
	}
}

func gatherMemoryProjectFacts(ctx context.Context, cwd string) (*rafikiv1.MemoryProjectFacts, error) {
	abs, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	f, err := projectctx.LoadFacts(ctx, abs)
	if err != nil {
		return nil, err
	}
	f.MachineName, _, _ = paths.MachineName()
	if err := projectctx.ValidateRenderFacts(f); err != nil {
		if errors.Is(err, projectctx.ErrRenderFactsUTF8) {
			return nil, err
		}
		return nil, errMemoryProjectFactsLimit
	}
	facts := &rafikiv1.MemoryProjectFacts{
		MachineName: f.MachineName, Cwd: f.Cwd, InGit: f.InGit, GitToplevel: f.GitToplevel,
		MainCheckout: f.MainCheckout, GitConfigProject: f.GitConfigProject,
	}
	for _, remote := range f.Remotes {
		facts.Remotes = append(facts.Remotes, &rafikiv1.MemoryProjectRemote{Name: remote.Name, Url: remote.URL})
	}
	for _, marker := range f.Markers {
		facts.Markers = append(facts.Markers, &rafikiv1.MemoryProjectMarker{Dir: marker.Dir, File: marker.File, Slug: marker.Slug})
	}
	return facts, nil
}

// memoryDisplayText retains readable Unicode but exposes controls and default
// ignorables. Escape literal backslashes so injected text cannot masquerade
// as the display's escape notation. Only blocks preserve line feeds.
func memoryDisplayText(text string, block bool) string {
	var b strings.Builder
	var scratch [16]byte
	for len(text) > 0 {
		r, n := utf8.DecodeRuneInString(text)
		if r == utf8.RuneError && n == 1 {
			q := strconv.AppendQuote(scratch[:0], text[:1])
			b.Write(q[1 : len(q)-1])
		} else if block && r == '\n' {
			b.WriteByte('\n')
		} else if r == '\\' || (!block && r == '"') || !unicode.IsPrint(r) || unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector) {
			q := strconv.AppendQuoteToASCII(scratch[:0], text[:n])
			b.Write(q[1 : len(q)-1])
		} else {
			b.WriteString(text[:n])
		}
		text = text[n:]
	}
	return b.String()
}

func quoteMemoryDisplay(text string) string {
	return `"` + memoryDisplayText(text, false) + `"`
}

func printMemoryRenderDiagnostics(out io.Writer, result *rafikiv1.RenderMemoryResponse, stats, includePending bool) error {
	var b strings.Builder
	if includePending {
		fmt.Fprintln(&b, "Hypothetical approval preview; no changes saved. Use memory pending to review exact proposals and proof.")
	}
	fmt.Fprintln(&b, "Escaped display; rendered lines start with |. Byte counts and review proofs refer to the original bytes.")
	if text := result.GetText(); text != "" {
		// Frame every line, including empty lines, so rendered text cannot
		// impersonate the unprefixed diagnostics that follow it.
		for line := range strings.SplitSeq(memoryDisplayText(text, true), "\n") {
			b.WriteString("| ")
			b.WriteString(line)
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	if stats {
		project := result.GetProject()
		if project == "" {
			project = "none"
		}
		fmt.Fprintf(&b, "Project: %s\nRule: %s\n", quoteMemoryDisplay(project), quoteMemoryDisplay(result.GetRule()))
		for _, problem := range result.GetProblems() {
			fmt.Fprintf(&b, "Problem: %s\n", quoteMemoryDisplay(problem))
		}
		s := result.GetStats()
		fmt.Fprintf(&b, "Total bytes: %d / %d\nIndex bytes: %d / %d\nDirectory bytes: %d\nIndex entries: %d\nIndex omissions counted: %d\nTokens (estimate): %d\n",
			s.GetTotalBytes(), s.GetBudgetBytes(), s.GetIndexBytes(), s.GetIndexBudgetBytes(),
			s.GetDirectoryBytes(), s.GetIndexEntries(), s.GetIndexOmitted(), s.GetEstimatedTokens())
		if s.GetAutoLoadBudgetBytes() > 0 {
			fmt.Fprintf(&b, "Auto-load bytes: %d / %d\nAuto-load omissions counted: %d\nTotal omissions counted: %d (more may exist)\n", s.GetAutoLoadBytes(), s.GetAutoLoadBudgetBytes(), s.GetAutoLoadOmitted(), s.GetOmittedCount())
		}
		for _, c := range result.GetCandidates() {
			fmt.Fprintf(&b, "Candidate: %s %s (%s)\n", quoteMemoryDisplay(c.GetRule()), quoteMemoryDisplay(c.GetSlug()), quoteMemoryDisplay(c.GetDetail()))
		}
		for _, e := range result.GetEntries() {
			status := "included"
			if e.GetOmitted() {
				status = "omitted"
			}
			fmt.Fprintf(&b, "Entry: %s %s: %d bytes (%s)\n", quoteMemoryDisplay(e.GetSection()), quoteMemoryDisplay(e.GetPath()+"/"+e.GetName()), e.GetBytes(), status)
		}
	}
	if includePending {
		for _, p := range result.GetPending() {
			fmt.Fprintf(&b, "Pending: %s (%s, %s)\n", quoteMemoryDisplay(p.GetPath()+"/"+p.GetName()), quoteMemoryDisplay(p.GetId()), memoryProposalKind(p))
		}
	}
	_, err := io.WriteString(out, b.String())
	return err
}
