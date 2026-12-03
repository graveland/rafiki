// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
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
		newMemoryMoveCmd(), newMemoryCopyCmd(), newMemoryRemoveCmd(),
		newMemoryPendingCmd(), newMemoryReviewCmd(true), newMemoryReviewCmd(false),
		newMemoryIdentityCmd(), newMemoryTrashCmd(), newMemoryRestoreCmd(), newMemoryMoveTreeCmd())
	return cmd
}

func newMemoryTreeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tree <prefix>",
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
		Use:   "get <path>",
		Short: "Print one memory's body",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().GetMemory(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: args[0]}))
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
		Use:   "put <path> [--body TEXT | --file PATH | stdin]",
		Short: "Save a memory; the body comes from --body, --file, or stdin",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, _, err := outputOpts(cmd); err != nil {
				return err
			}
			req, err := memoryPutRequest(cmd, args[0], body, file, meta)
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
				return singleMemoryMutationRPCError(err, ep.describe, inspectMemoryKey)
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
func memoryPutRequest(cmd *cobra.Command, path, body, file, meta string) (*rafikiv1.PutMemoryRequest, error) {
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
	req := &rafikiv1.PutMemoryRequest{Path: path, Body: body, MetaJson: meta}
	if cmd.Flags().Changed("expect-version") {
		version, err := cmd.Flags().GetInt64("expect-version")
		if err != nil {
			return nil, err
		}
		if version == 0 {
			if err := recall.ValidWritePath(path); err != nil {
				return nil, err
			}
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
		Use:   "delete <path>",
		Short: "Remove one of your memories from recall results (tombstoned, not destroyed)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			resp, err := ep.control().DeleteMemory(cmdCtx(cmd),
				connect.NewRequest(&rafikiv1.DeleteMemoryRequest{Path: args[0]}))
			if err != nil {
				return singleMemoryMutationRPCError(err, ep.describe, inspectMemoryKey)
			}
			if resp.Msg.GetReviewDisposition() == rafikiv1.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING {
				return printMemoryStaged(cmd.OutOrStdout())
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "deleted %s\n", args[0])
			return err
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
// UPDATED and the body's first line, or the wire rows as JSON.
func emitMemoryRows(w io.Writer, rows []*rafikiv1.MemoryRow, mode outputMode, useColor bool) error {
	switch mode {
	case outputJSON, outputJSONL:
		return emitProtoRows(w, rows, mode)
	default:
		tb := table.New(w, table.Options{Color: useColor})
		tb.Header(dimHeader(useColor, "PATH", "UPDATED", "BODY")...)
		for _, r := range rows {
			preview := firstLineOf(r.GetBody(), 80)
			if r.GetTruncated() {
				preview = fmt.Sprintf("%s [truncated, %d bytes; use rafiki memory get]", preview, r.GetSize())
			}
			tb.Row(r.GetPath(), formatSavedAt(r.GetUpdatedAt()), preview)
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
	if receipt, ok := resp.(interface {
		GetReviewDisposition() rafikiv1.MemoryReviewDisposition
	}); ok && receipt.GetReviewDisposition() == rafikiv1.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING {
		return printMemoryStaged(cmd.OutOrStdout())
	}
	row := resp.GetMemory()
	_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", verb, row.GetPath())
	return err
}

func printMemoryStaged(w io.Writer) error {
	_, err := fmt.Fprintln(w, recall.PendingReviewReminder)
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
			if !paged {
				req.Limit = recall.TreePageLimit
			}
			ctx, client := cmdCtx(cmd), ep.control()
			result := &rafikiv1.MemoryPathsResponse{}
			for {
				resp, err := client.MemoryPaths(ctx, connect.NewRequest(req))
				if err != nil {
					return diagnoseConnectError(err, ep.describe)
				}
				result.Paths = append(result.Paths, resp.Msg.GetPaths()...)
				result.NextPageToken = resp.Msg.GetNextPageToken()
				if paged || result.NextPageToken == "" {
					break
				}
				req.PageToken = result.NextPageToken
			}
			w := cmd.OutOrStdout()
			if mode == outputJSON || mode == outputJSONL {
				if paged {
					return emitProto(w, result, mode)
				}
				return emitProtoRows(w, result.GetPaths(), mode)
			}
			tb := table.New(w, table.Options{Color: color})
			tb.Header(dimHeader(color, "PATH", "MEMORY", "MEMORIES", "TASKS", "UPDATED")...)
			for _, p := range result.GetPaths() {
				marker := "-"
				if p.GetMemory() {
					marker = "yes"
				}
				tb.Row(p.GetPath(), marker, strconv.Itoa(int(p.GetMemories())), strconv.Itoa(int(p.GetTasks())), formatSavedAt(p.GetUpdatedAt()))
			}
			if err := tb.Render(); err != nil {
				return err
			}
			if next := result.GetNextPageToken(); next != "" {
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
	use, short, verb string, argc int, inspection string,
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
			return singleMemoryMutationRPCError(err, ep.describe, inspection)
		}
		return emitMemoryMutation(cmd, Result(resp.Msg), verb)
	}}
}

func newMemoryEditCmd() *cobra.Command {
	var oldString, newString string
	cmd := memoryMutationCmd("edit <path> --old TEXT --new TEXT", "Replace one exact, unique substring", "edited", 1, inspectMemoryKey,
		func(args []string) *rafikiv1.EditMemoryRequest {
			return &rafikiv1.EditMemoryRequest{Path: args[0], OldString: oldString, NewString: newString}
		},
		rafikiv1connect.ControlClient.EditMemory)
	cmd.Flags().StringVar(&oldString, "old", "", "text to replace (must occur exactly once)")
	cmd.Flags().StringVar(&newString, "new", "", "replacement text (may be empty)")
	_ = cmd.MarkFlagRequired("old")
	_ = cmd.MarkFlagRequired("new")
	return cmd
}

func newMemoryAppendCmd() *cobra.Command {
	return memoryMutationCmd("append <path> <text>", "Append text to a memory", "appended", 2, inspectMemoryKey,
		func(args []string) *rafikiv1.AppendMemoryRequest {
			return &rafikiv1.AppendMemoryRequest{Path: args[0], Text: args[1]}
		},
		rafikiv1connect.ControlClient.AppendMemory)
}

func newMemoryVerifyCmd() *cobra.Command {
	return memoryMutationCmd("verify <path>", "Confirm a memory is still accurate", "verified", 1, inspectMemoryKey,
		func(args []string) *rafikiv1.VerifyMemoryRequest {
			return &rafikiv1.VerifyMemoryRequest{Path: args[0]}
		},
		rafikiv1connect.ControlClient.VerifyMemory)
}

func newMemoryMoveCmd() *cobra.Command {
	var sourceID string
	cmd := memoryMutationCmd("mv <from-path> <to-path>", "Move a memory to an unused key", "moved to", 2, inspectTransferKeys,
		func(args []string) *rafikiv1.MoveMemoryRequest {
			req := &rafikiv1.MoveMemoryRequest{FromPath: args[0], ToPath: args[1]}
			if sourceID != "" {
				req.ExpectSourceId = &sourceID
			}
			return req
		},
		rafikiv1connect.ControlClient.MoveMemory)
	cmd.Flags().StringVar(&sourceID, "expect-source-id", "", "only move the displayed source memory UUID")
	cmd.PreRunE = func(cmd *cobra.Command, args []string) error {
		if cmd.Flags().Changed("expect-source-id") && sourceID == "" {
			return fmt.Errorf("--expect-source-id must not be empty when supplied")
		}
		return recall.ValidWritePath(args[1])
	}
	return cmd
}

func newMemoryCopyCmd() *cobra.Command {
	cmd := memoryMutationCmd("cp <from-path> <to-path>", "Copy a memory to an unused key", "copied to", 2, inspectTransferKeys,
		func(args []string) *rafikiv1.CopyMemoryRequest {
			return &rafikiv1.CopyMemoryRequest{FromPath: args[0], ToPath: args[1]}
		},
		rafikiv1connect.ControlClient.CopyMemory)
	cmd.PreRunE = func(_ *cobra.Command, args []string) error { return recall.ValidWritePath(args[1]) }
	return cmd
}

func newMemoryRemoveCmd() *cobra.Command {
	var recursive, liftCaps bool
	var expectCount int32
	cmd := &cobra.Command{Use: "rm -r <path> --expect-count N [--lift-caps]", Short: "Tombstone a memory subtree", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			client := ep.control()
			req := &rafikiv1.DeleteMemoryTreeRequest{Path: args[0], ExpectCount: &expectCount}
			if liftCaps {
				// Older daemons can silently ignore this additive field on the
				// existing write route. Require lifecycle support before sending it.
				if _, err := client.ListMemoryTrash(cmdCtx(cmd), connect.NewRequest(&rafikiv1.ListMemoryTrashRequest{Limit: 1})); err != nil {
					return memoryLifecycleRPCError(err, ep.describe)
				}
				req.LiftCaps = &liftCaps
			}
			resp, err := client.DeleteMemoryTree(cmdCtx(cmd), connect.NewRequest(req))
			if err != nil {
				return memoryMutationRPCError(err, ep.describe)
			}
			if err := memoryConflicts("nothing deleted", resp.Msg.GetConflicts()); err != nil {
				return memoryLifecycleRefusal(cmd, mode, resp.Msg, err)
			}
			if resp.Msg.ActualCount != nil {
				err := fmt.Errorf("count mismatch: expected %d, actual %d live memories; nothing deleted; list the subtree again and confirm a fresh count before retrying", expectCount, *resp.Msg.ActualCount)
				return memoryLifecycleRefusal(cmd, mode, resp.Msg, err)
			}
			return memoryLifecycleReceipt(cmd, mode, resp.Msg, fmt.Sprintf("deleted %d memories", resp.Msg.GetDeleted()), resp.Msg.GetBatchId())
		},
	}
	cmd.Flags().BoolVar(&liftCaps, "lift-caps", false, "request a named-human cap override")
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
