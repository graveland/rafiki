// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/table"
)

func newMemoryCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "memory",
		Short: "Manage your saved memories and the recall index",
		Long: `Saved memories are private to you - an admin's memories are the admin's
own, never the daemon's. tree/get/put/delete are your memory store; backfill
(admin credential) arms the summarizer over historical conversations; status
reads the index.`,
	}
	cmd.AddCommand(newMemoryRenderCmd(), newMemoryTreeCmd(), newMemoryGetCmd(), newMemoryPutCmd(),
		newMemoryDeleteCmd(), newMemoryBackfillCmd(), newMemoryStatusCmd(),
		newMemoryPathsCmd(), newMemoryEditCmd(), newMemoryAppendCmd(), newMemoryVerifyCmd(),
		newMemoryMoveCmd(), newMemoryCopyCmd(), newMemoryRemoveCmd())
	return cmd
}

func newMemoryTreeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tree <path>",
		Short: "List your memories under a dot-separated path",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			depth, _ := cmd.Flags().GetInt32("depth")
			omitBody, _ := cmd.Flags().GetBool("omit-body")
			limit, _ := cmd.Flags().GetInt32("page-size")
			if limit == 0 {
				limit = recall.TreePageLimit
			}
			expired, _ := cmd.Flags().GetBool("expired-only")
			unverified, err := memoryTimeFlag(cmd, "unverified-since")
			if err != nil {
				return err
			}
			unread, err := memoryTimeFlag(cmd, "unread-since")
			if err != nil {
				return err
			}
			mode, useColor, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			req := &rafikiv1.MemoryTreeRequest{Path: args[0], Depth: depth, OmitBody: omitBody,
				Limit: limit, ExpiredOnly: expired, UnverifiedSince: unverified, UnreadSince: unread}
			client := ep.control()
			var rows []*rafikiv1.MemoryRow
			for {
				resp, err := client.MemoryTree(cmdCtx(cmd), connect.NewRequest(req))
				if err != nil {
					return diagnoseConnectError(err, ep.describe)
				}
				rows = append(rows, resp.Msg.GetMemories()...)
				next := resp.Msg.GetNextPageToken()
				if next == "" {
					break
				}
				if next == req.PageToken {
					return fmt.Errorf("memory tree: daemon repeated a page token")
				}
				req.PageToken = next
			}
			return emitMemoryRows(cmd.OutOrStdout(), rows, mode, useColor)
		},
	}
	cmd.Flags().Int32("depth", 0, "levels below <path> (0 = the whole subtree)")
	cmd.Flags().Bool("omit-body", false, "show only a first-line preview of each body")
	cmd.Flags().Int32("page-size", 0, "rows per request, not a total cap (0 = default 200; maximum 200)")
	cmd.Flags().Bool("expired-only", false, "only memories whose expiry has passed")
	cmd.Flags().String("unverified-since", "", "only memories verified before this RFC3339 timestamp")
	cmd.Flags().String("unread-since", "", "only memories never read or last read before this RFC3339 timestamp")
	return cmd
}

func memoryTimeFlag(cmd *cobra.Command, flag string) (*timestamppb.Timestamp, error) {
	if !cmd.Flags().Changed(flag) {
		return nil, nil
	}
	value, _ := cmd.Flags().GetString(flag)
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, fmt.Errorf("--%s must be an RFC3339 timestamp: %w", flag, err)
	}
	ts := timestamppb.New(t)
	if err := ts.CheckValid(); err != nil {
		return nil, fmt.Errorf("--%s: %w", flag, err)
	}
	return ts, nil
}

func newMemoryGetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get <path> <name>",
		Short: "Print one memory's body",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().GetMemory(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: args[0], Name: args[1]}))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			switch mode {
			case outputJSON, outputJSONL:
				return emitProto(cmd.OutOrStdout(), resp.Msg, mode)
			default:
				fmt.Println(resp.Msg.GetMemory().GetBody())
				return nil
			}
		},
	}
	return cmd
}

func newMemoryPutCmd() *cobra.Command {
	var body, file, meta string
	cmd := &cobra.Command{
		Use:   "put <path> <name> [--body TEXT | --file PATH | stdin]",
		Short: "Save a memory; the body comes from --body, --file, or stdin",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, _, err := outputOpts(cmd); err != nil {
				return err
			}
			req, err := memoryPutRequest(cmd, args[0], args[1], body, file, meta)
			if err != nil {
				return err
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			client := ep.control()
			put := client.PutMemory
			guarded := req.ExpectMemoryId != nil || req.ExpectVersion != nil
			if guarded {
				put = client.PutMemoryGuarded
			}
			resp, err := put(cmdCtx(cmd), connect.NewRequest(req))
			if guarded && connect.CodeOf(err) == connect.CodeUnimplemented {
				return fmt.Errorf("upgrade the daemon for guarded memory writes: %w", err)
			}
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			return emitMemoryMutation(cmd, resp.Msg, "saved")
		},
	}
	cmd.Flags().StringVar(&body, "body", "", "memory body text")
	cmd.Flags().StringVar(&file, "file", "", "read the body from a file (- reads stdin)")
	cmd.Flags().StringVar(&meta, "meta", "", "metadata as a JSON object")
	cmd.Flags().Int64("expect-version", 0, "require this version (0 = must not exist)")
	cmd.Flags().String("expect-memory-id", "", "require this live memory UUID and a matching positive --expect-version")
	cmd.Flags().String("valid-until", "", "expiration in RFC3339 (omit to clear)")
	return cmd
}

// memoryPutRequest builds the put request, resolving the body the way preset
// put resolves its spec file: --body wins, then --file ("-" = stdin), else
// stdin. Extracted so body resolution is testable without a daemon.
func memoryPutRequest(cmd *cobra.Command, path, name, body, file, meta string) (*rafikiv1.PutMemoryRequest, error) {
	if body != "" && file != "" {
		return nil, fmt.Errorf("--body and --file are mutually exclusive")
	}
	switch {
	case body != "": // already resolved
	case file == "-":
		data, err := io.ReadAll(cmd.InOrStdin())
		if err != nil {
			return nil, err
		}
		body = string(data)
	case file != "":
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		body = string(data)
	default:
		data, err := io.ReadAll(cmd.InOrStdin())
		if err != nil {
			return nil, err
		}
		body = string(data)
	}
	if body == "" {
		return nil, fmt.Errorf("empty body: pass --body, --file (- for stdin) or pipe text on stdin")
	}
	if meta != "" && !json.Valid([]byte(meta)) {
		return nil, fmt.Errorf("--meta is not valid JSON")
	}
	req := &rafikiv1.PutMemoryRequest{Path: path, Name: name, Body: body, MetaJson: meta}
	if cmd.Flags().Changed("expect-version") {
		version, err := cmd.Flags().GetInt64("expect-version")
		if err != nil {
			return nil, err
		}
		req.ExpectVersion = &version
	}
	if cmd.Flags().Changed("expect-memory-id") {
		id, _ := cmd.Flags().GetString("expect-memory-id")
		req.ExpectMemoryId = &id
	}
	if cmd.Flags().Changed("valid-until") {
		raw, _ := cmd.Flags().GetString("valid-until")
		expiry, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return nil, fmt.Errorf("--valid-until: %w", err)
		}
		req.ValidUntil = timestamppb.New(expiry)
		if err := req.ValidUntil.CheckValid(); err != nil {
			return nil, fmt.Errorf("--valid-until: %w", err)
		}
	}
	return req, nil
}

func newMemoryDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <path> <name>",
		Short: "Remove one of your memories from recall results (tombstoned, not destroyed)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			_, err = ep.control().DeleteMemory(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.DeleteMemoryRequest{Path: args[0], Name: args[1]}))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			fmt.Printf("deleted %s/%s\n", args[0], args[1])
			return nil
		},
	}
}

// newMemoryBackfillCmd returns `rafiki memory backfill`, the admin verb that
// arms the summarizer over historical conversations. Both flags are REQUIRED
// on the CLI: --since becomes the wire timestamp (so "all history" is an
// explicit operator choice, never a zero default), and --max-cost is refused
// at zero by the daemon - a budgetless backfill cannot be armed at all.
func newMemoryBackfillCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "backfill --since DURATION|RFC3339 --max-cost USD",
		Short: "Summarize historical conversations, under a USD budget (admin credential)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			sinceFlag, _ := cmd.Flags().GetString("since")
			since, err := parseSinceArg(sinceFlag)
			if err != nil {
				return err
			}
			if since == nil {
				return fmt.Errorf("--since is required (e.g. --since 90d or --since 2025-01-01T00:00:00Z)")
			}
			maxCost, _ := cmd.Flags().GetFloat64("max-cost")
			if maxCost <= 0 {
				return fmt.Errorf("--max-cost must be a positive USD budget (the daemon refuses a budgetless backfill)")
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			_, err = ep.control().RecallBackfill(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.RecallBackfillRequest{
					Since:      timeTS(since),
					MaxCostUsd: maxCost,
				}))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			fmt.Printf("backfill armed from %s, budget %.2f USD\n", since.Format("2006-01-02 15:04"), maxCost)
			return nil
		},
	}
	cmd.Flags().String("since", "", "summarize conversations active since then (required): RFC3339 or duration like 90d")
	cmd.Flags().Float64("max-cost", 0, "total USD budget for the backfill (required, > 0)")
	return cmd
}

func newMemoryStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Read the recall index: counts, backfill progress, models",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().RecallStatus(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.RecallStatusRequest{}))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			mode, useColor, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			switch mode {
			case outputJSON:
				return writeJSON(os.Stdout, resp.Msg)
			case outputJSONL:
				return writeJSONL(os.Stdout, []any{resp.Msg})
			default:
				tb := table.New(os.Stdout, table.Options{Color: useColor})
				tb.Header(dimHeader(useColor, "FIELD", "VALUE")...)
				for _, cell := range memoryStatusCells(resp.Msg) {
					tb.Row(cell[0], cell[1])
				}
				return tb.Render()
			}
		},
	}
}

// memoryStatusCells renders the status table: every field, as a FIELD/VALUE
// list - zeros are news here (0 conversations = an empty index, spent 0 with
// a budget armed = the backfill has not run yet).
func memoryStatusCells(m *rafikiv1.RecallStatusResponse) [][2]string {
	return [][2]string{
		{"conversations", strconv.FormatInt(m.GetConversations(), 10)},
		{"windows", strconv.FormatInt(m.GetWindows(), 10)},
		{"windows_unembedded", strconv.FormatInt(m.GetWindowsUnembedded(), 10)},
		{"summaries", strconv.FormatInt(m.GetSummaries(), 10)},
		{"summaries_pending", strconv.FormatInt(m.GetSummariesPending(), 10)},
		{"memories", strconv.FormatInt(m.GetMemories(), 10)},
		{"summary_cost_usd", fmt.Sprintf("$%.4f", m.GetSummaryCostUsd())},
		{"backfill_since", formatTimestamp(m.GetBackfillSince())},
		{"backfill_budget_usd", fmt.Sprintf("$%.2f", m.GetBackfillBudgetUsd())},
		{"backfill_spent_usd", fmt.Sprintf("$%.4f", m.GetBackfillSpentUsd())},
		{"embedding_model", defaultDash(m.GetEmbeddingModel())},
		{"summary_model", defaultDash(m.GetSummaryModel())},
	}
}

// emitMemoryRows writes tree's output in the resolved mode: a table of PATH,
// NAME, UPDATED and the body's first line, or the wire rows as JSON.
func emitMemoryRows(w io.Writer, rows []*rafikiv1.MemoryRow, mode outputMode, useColor bool) error {
	switch mode {
	case outputJSON, outputJSONL:
		return emitProtoRows(w, rows, mode)
	default:
		tb := table.New(w, table.Options{Color: useColor})
		tb.Header(dimHeader(useColor, "PATH", "NAME", "UPDATED", "BODY")...)
		for _, r := range rows {
			preview := firstLineOf(r.GetBody(), 80)
			if r.GetTruncated() {
				preview = fmt.Sprintf("%s [truncated, %d bytes; use rafiki memory get]", preview, r.GetSize())
			}
			tb.Row(r.GetPath(), r.GetName(), formatSavedAt(r.GetUpdatedAt()), preview)
		}
		return tb.Render()
	}
}

// firstLineOf returns s's first line, truncated to max runes.
func firstLineOf(s string, max int) string {
	for i, r := range s {
		if r == '\n' {
			s = s[:i]
			break
		}
	}
	runes := []rune(s)
	if len(runes) > max {
		return string(runes[:max]) + "…"
	}
	return s
}

type memoryMutationResponse interface {
	proto.Message
	GetMemory() *rafikiv1.MemoryRow
}

func emitMemoryMutation(cmd *cobra.Command, resp memoryMutationResponse, verb string) error {
	mode, _, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(cmd.OutOrStdout(), resp, mode)
	}
	row := resp.GetMemory()
	_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s %s/%s\n", verb, row.GetPath(), row.GetName())
	return err
}

func newMemoryPathsCmd() *cobra.Command {
	var depth, limit int32
	var children bool
	var token string
	cmd := &cobra.Command{
		Use: "paths [prefix]", Short: "List memory paths and live counts", Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mode, color, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			req := &rafikiv1.MemoryPathsRequest{Depth: depth, Children: children, Limit: limit, PageToken: token}
			paged := children || limit != 0 || token != ""
			if len(args) != 0 {
				req.Prefix = args[0]
			}
			resp, err := ep.control().MemoryPaths(cmdCtx(cmd), connect.NewRequest(req))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			w := cmd.OutOrStdout()
			if mode == outputJSON || mode == outputJSONL {
				if paged {
					return emitProto(w, resp.Msg, mode)
				}
				return emitProtoRows(w, resp.Msg.GetPaths(), mode)
			}
			tb := table.New(w, table.Options{Color: color})
			tb.Header(dimHeader(color, "PATH", "MEMORIES", "TASKS", "UPDATED")...)
			for _, p := range resp.Msg.GetPaths() {
				tb.Row(p.GetPath(), strconv.Itoa(int(p.GetMemories())), strconv.Itoa(int(p.GetTasks())), formatSavedAt(p.GetUpdatedAt()))
			}
			if err := tb.Render(); err != nil {
				return err
			}
			if next := resp.Msg.GetNextPageToken(); next != "" {
				_, err := fmt.Fprintf(w, "Next page: repeat with --page-token %s\n", next)
				return err
			}
			return nil
		},
	}
	cmd.Flags().Int32Var(&depth, "depth", 0, "levels below the prefix (0 = unlimited)")
	cmd.Flags().BoolVar(&children, "children", false, "show immediate child paths with whole-subtree counts")
	cmd.Flags().Int32Var(&limit, "page-size", 0, "return one page of up to this many paths (default 200 in children mode)")
	cmd.Flags().StringVar(&token, "page-token", "", "return the next page for the same query")
	return cmd
}

func memoryMutationCmd[Request, Response any, Result interface {
	*Response
	memoryMutationResponse
}](
	use, short, verb string, argc int,
	build func([]string) *Request,
	call func(rafikiv1connect.ControlClient, context.Context, *connect.Request[Request]) (*connect.Response[Response], error),
) *cobra.Command {
	return &cobra.Command{Use: use, Short: short, Args: cobra.ExactArgs(argc), RunE: func(cmd *cobra.Command, args []string) error {
		if _, _, err := outputOpts(cmd); err != nil {
			return err
		}
		ep, err := newConnectEndpoint(cmd)
		if err != nil {
			return err
		}
		resp, err := call(ep.control(), cmdCtx(cmd), connect.NewRequest(build(args)))
		if err != nil {
			return diagnoseConnectError(err, ep.describe)
		}
		return emitMemoryMutation(cmd, Result(resp.Msg), verb)
	}}
}

func newMemoryEditCmd() *cobra.Command {
	var oldString, newString string
	cmd := memoryMutationCmd("edit <path> <name> --old TEXT --new TEXT", "Replace one exact, unique substring", "edited", 2,
		func(args []string) *rafikiv1.EditMemoryRequest {
			return &rafikiv1.EditMemoryRequest{Path: args[0], Name: args[1], OldString: oldString, NewString: newString}
		},
		rafikiv1connect.ControlClient.EditMemory)
	cmd.Flags().StringVar(&oldString, "old", "", "text to replace (must occur exactly once)")
	cmd.Flags().StringVar(&newString, "new", "", "replacement text (may be empty)")
	_ = cmd.MarkFlagRequired("old")
	_ = cmd.MarkFlagRequired("new")
	return cmd
}

func newMemoryAppendCmd() *cobra.Command {
	return memoryMutationCmd("append <path> <name> <text>", "Append text to a memory", "appended", 3,
		func(args []string) *rafikiv1.AppendMemoryRequest {
			return &rafikiv1.AppendMemoryRequest{Path: args[0], Name: args[1], Text: args[2]}
		},
		rafikiv1connect.ControlClient.AppendMemory)
}

func newMemoryVerifyCmd() *cobra.Command {
	return memoryMutationCmd("verify <path> <name>", "Confirm a memory is still accurate", "verified", 2,
		func(args []string) *rafikiv1.VerifyMemoryRequest {
			return &rafikiv1.VerifyMemoryRequest{Path: args[0], Name: args[1]}
		},
		rafikiv1connect.ControlClient.VerifyMemory)
}

func newMemoryMoveCmd() *cobra.Command {
	var sourceID string
	cmd := memoryMutationCmd("mv <from-path> <from-name> <to-path> <to-name>", "Move a memory to an unused key", "moved to", 4,
		func(args []string) *rafikiv1.MoveMemoryRequest {
			req := &rafikiv1.MoveMemoryRequest{FromPath: args[0], FromName: args[1], ToPath: args[2], ToName: args[3]}
			if sourceID != "" {
				req.ExpectSourceId = &sourceID
			}
			return req
		},
		rafikiv1connect.ControlClient.MoveMemory)
	cmd.Flags().StringVar(&sourceID, "expect-source-id", "", "only move the displayed source memory UUID")
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		if cmd.Flags().Changed("expect-source-id") && sourceID == "" {
			return fmt.Errorf("--expect-source-id must not be empty when supplied")
		}
		return nil
	}
	return cmd
}

func newMemoryCopyCmd() *cobra.Command {
	return memoryMutationCmd("cp <from-path> <from-name> <to-path> <to-name>", "Copy a memory to an unused key", "copied to", 4,
		func(args []string) *rafikiv1.CopyMemoryRequest {
			return &rafikiv1.CopyMemoryRequest{FromPath: args[0], FromName: args[1], ToPath: args[2], ToName: args[3]}
		},
		rafikiv1connect.ControlClient.CopyMemory)
}

func newMemoryRemoveCmd() *cobra.Command {
	var recursive bool
	var expectCount int32
	cmd := &cobra.Command{Use: "rm -r <path> --expect-count N", Short: "Tombstone a memory subtree", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().DeleteMemoryTree(cmdCtx(cmd), connect.NewRequest(&rafikiv1.DeleteMemoryTreeRequest{Path: args[0], ExpectCount: &expectCount}))
			if err != nil {
				return diagnoseConnectError(err, ep.describe)
			}
			w := cmd.OutOrStdout()
			jsonOutput := mode == outputJSON || mode == outputJSONL
			if jsonOutput {
				if err := emitProto(w, resp.Msg, mode); err != nil {
					return err
				}
			}
			if resp.Msg.ActualCount != nil {
				return fmt.Errorf("count mismatch: expected %d, actual %d live memories; nothing deleted", expectCount, *resp.Msg.ActualCount)
			}
			if jsonOutput {
				return nil
			}
			_, err = fmt.Fprintf(w, "deleted %d memories\n", resp.Msg.GetDeleted())
			return err
		},
	}
	cmd.Flags().BoolVarP(&recursive, "recursive", "r", false, "remove all memories at or below the path")
	cmd.Flags().Int32Var(&expectCount, "expect-count", 0, "required live memory count; list first with memory paths or memory tree")
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		if !recursive {
			return fmt.Errorf("rm requires -r to remove a subtree; use delete for one memory")
		}
		if !cmd.Flags().Changed("expect-count") || expectCount < 0 {
			return fmt.Errorf("--expect-count is required and must be nonnegative")
		}
		return nil
	}
	return cmd
}

type memoryProjectLookup func(context.Context, string) (*rafikiv1.MemoryProjectFacts, error)

var errMemoryProjectFactsLimit = errors.New("workspace project facts exceed render limits")

func newMemoryRenderCmd() *cobra.Command {
	return newMemoryRenderCmdWithLookup(gatherMemoryProjectFacts)
}

func newMemoryRenderCmdWithLookup(lookup memoryProjectLookup) *cobra.Command {
	var cwd, section, format string
	var stats bool
	cmd := &cobra.Command{
		Use:   "render",
		Short: "Preview the memory block for this working directory",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			prompt := format == "prompt"
			if !prompt && format != "text" {
				return fmt.Errorf("--format must be text or prompt")
			}
			if prompt && stats {
				return fmt.Errorf("--stats cannot be used with --format prompt")
			}
			if section != "all" && section != "index" {
				return fmt.Errorf("--section must be all or index")
			}
			if _, managed := os.LookupEnv("RAFIKI_CHILD_ID"); prompt && managed {
				return nil
			}
			result, err := runMemoryRender(cmd, cwd, section, lookup)
			if err != nil {
				if !prompt {
					return err
				}
				// SessionStart should never fail because the daemon is unavailable.
				fmt.Fprintf(cmd.ErrOrStderr(), "memory render: %s\n", strings.Join(strings.Fields(err.Error()), " "))
				return nil
			}
			out := cmd.OutOrStdout()
			if prompt || !stats {
				_, err = io.WriteString(out, result.GetText())
				return err
			}
			return printMemoryRenderStats(out, result)
		},
	}
	cmd.Flags().StringVar(&cwd, "cwd", "", "Directory to gather project facts from (default: current directory)")
	cmd.Flags().StringVar(&section, "section", "all", "Section to print: all or index")
	cmd.Flags().StringVar(&format, "format", "text", "Output format: text or prompt")
	cmd.Flags().BoolVar(&stats, "stats", false, "Show project matching and size statistics")
	return cmd
}

func runMemoryRender(cmd *cobra.Command, cwd, section string, lookup memoryProjectLookup) (*rafikiv1.RenderMemoryResponse, error) {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return nil, err
	}
	ctx := cmdCtx(cmd)
	req := &rafikiv1.RenderMemoryRequest{Section: section}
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
	resp, err := ep.control().RenderMemory(rpcCtx, connect.NewRequest(req))
	if err != nil {
		return nil, diagnoseConnectError(err, ep.describe)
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
	if err := projectctx.ValidateRenderFacts(f); err != nil {
		if errors.Is(err, projectctx.ErrRenderFactsUTF8) {
			return nil, err
		}
		return nil, errMemoryProjectFactsLimit
	}
	facts := &rafikiv1.MemoryProjectFacts{
		Cwd: f.Cwd, InGit: f.InGit, GitToplevel: f.GitToplevel,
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

func printMemoryRenderStats(out io.Writer, result *rafikiv1.RenderMemoryResponse) error {
	var b strings.Builder
	if text := result.GetText(); text != "" {
		b.WriteString(text)
		b.WriteString("\n\n")
	}
	project := result.GetProject()
	if project == "" {
		project = "none"
	}
	fmt.Fprintf(&b, "Project: %s\nRule: %s\n", project, result.GetRule())
	for _, problem := range result.GetProblems() {
		fmt.Fprintf(&b, "Problem: %s\n", problem)
	}
	s := result.GetStats()
	fmt.Fprintf(&b, "Total bytes: %d / %d\nIndex bytes: %d / %d\nDirectory bytes: %d\nIndex entries: %d\nIndex omitted: %d\nTokens (estimate): %d\n",
		s.GetTotalBytes(), s.GetBudgetBytes(), s.GetIndexBytes(), s.GetIndexBudgetBytes(),
		s.GetDirectoryBytes(), s.GetIndexEntries(), s.GetIndexOmitted(), s.GetEstimatedTokens())
	_, err := io.WriteString(out, b.String())
	return err
}
