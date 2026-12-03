// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/table"
)

func memoryLifecycleRPCError(err error, endpoint string) error {
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return fmt.Errorf("upgrade the daemon for this memory operation: %w", err)
	}
	if rpcreason.Reason(err) == protocol.ErrMemoryStaleReview {
		return fmt.Errorf("review proof is stale; run 'rafiki memory pending' and review again before deciding: %w", err)
	}
	return diagnoseConnectError(err, endpoint)
}

func memoryMutationRPCError(err error, endpoint string) error {
	return adviseOnUncertainMemoryWrite(err, memoryLifecycleRPCError(err, endpoint),
		"with 'rafiki memory pending', 'rafiki memory trash', or 'rafiki memory tree'")
}

const (
	inspectMemoryKey    = "with 'rafiki memory get' for the key"
	inspectTransferKeys = "with 'rafiki memory get' for both source and destination keys"
)

func singleMemoryMutationRPCError(err error, endpoint, inspection string) error {
	return adviseOnUncertainMemoryWrite(err, diagnoseConnectError(err, endpoint),
		inspection+", and check 'rafiki memory pending' or 'rafiki memory trash' as applicable")
}

// Keep each command's existing diagnostics for known refusals.
func adviseOnUncertainMemoryWrite(err, diagnosed error, inspection string) error {
	code := connect.CodeOf(err)
	if code == connect.CodeUnimplemented {
		// Connect maps the old mux's plain HTTP 404 to non-wire Unimplemented.
		return diagnosed
	}
	wire := connect.IsWireError(err)
	if !wire && (code == connect.CodeUnauthenticated || code == connect.CodePermissionDenied) {
		// Plain HTTP 401/403 from ingress refuse the request before the
		// mutation handler. Other HTTP or transport failures (including
		// non-wire Internal and Unavailable) do not establish that.
		return diagnosed
	}
	if wire && code == connect.CodeUnavailable {
		// The generic connection diagnostic can discard the underlying Connect error.
		// Keep the daemon's code and details alongside the mutation-specific advice.
		diagnosed = err
	}
	if wire {
		switch code {
		case connect.CodeCanceled, connect.CodeDeadlineExceeded, connect.CodeInternal, connect.CodeUnknown, connect.CodeUnavailable:
			// The status alone does not establish that the write rolled back.
		default:
			return diagnosed
		}
	}
	return fmt.Errorf("memory mutation outcome is unknown; inspect current state %s before retrying: %w", inspection, diagnosed)
}

// All new verbs validate their arguments before resolving a profile or dialing.
// One call only: never retry an ambiguous mutation or fall back to an older RPC.
func callMemoryLifecycle[Req, Resp any](cmd *cobra.Command, req *Req, write bool, call func(rafikiv1connect.ControlClient, context.Context, *connect.Request[Req]) (*connect.Response[Resp], error)) (*Resp, error) {
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return nil, err
	}
	resp, err := call(ep.control(), cmdCtx(cmd), connect.NewRequest(req))
	if err != nil {
		if write {
			return nil, memoryMutationRPCError(err, ep.describe)
		}
		return nil, memoryLifecycleRPCError(err, ep.describe)
	}
	return resp.Msg, nil
}

func memoryLifecycleReceipt(cmd *cobra.Command, mode outputMode, msg proto.Message, receipt, batch string) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(cmd.OutOrStdout(), msg, mode)
	}
	return printMemoryReceipt(cmd.OutOrStdout(), receipt, batch)
}

// A normal RPC refusal can carry structured conflict/count data. Keep the
// canonical response on stdout in JSON modes and still return the error for
// stderr and nonzero exit. RPC/transport errors have no such response.
func memoryLifecycleRefusal(cmd *cobra.Command, mode outputMode, msg proto.Message, refusal error) error {
	if mode == outputJSON || mode == outputJSONL {
		if err := emitProto(cmd.OutOrStdout(), msg, mode); err != nil {
			return errors.Join(refusal, err)
		}
	}
	return refusal
}

func printMemoryReceipt(w io.Writer, receipt, batch string) error {
	if batch != "" {
		receipt += fmt.Sprintf(" (batch %s)", batch)
	}
	_, err := fmt.Fprintln(w, receipt)
	return err
}

func memoryConflicts(outcome string, conflicts []*pb.MemoryConflict) error {
	if len(conflicts) == 0 {
		return nil
	}
	var b strings.Builder
	b.WriteString(outcome)
	for _, c := range conflicts {
		kind := strings.ToLower(strings.TrimPrefix(c.GetKind().String(), "MEMORY_CONFLICT_KIND_"))
		fmt.Fprintf(&b, "\n  %s", kind)
		if c.GetPath() != "" || c.GetName() != "" {
			fmt.Fprintf(&b, " %s", quoteMemoryDisplay(c.GetPath()+"/"+c.GetName()))
		}
		if c.GetId() != "" {
			fmt.Fprintf(&b, " (%s)", quoteMemoryDisplay(c.GetId()))
		}
	}
	return errors.New(b.String())
}

func memoryPageFlags(cmd *cobra.Command, limit *int32, token *string) {
	cmd.Flags().Int32Var(limit, "page-size", 0, "rows per page (default and maximum 50)")
	cmd.Flags().StringVar(token, "page-token", "", "return the next page for the same query")
}

func printMemoryContinuation(w io.Writer, next string) error {
	if next == "" {
		return nil
	}
	_, err := fmt.Fprintf(w, "Next page: repeat with --page-token %s\n", next)
	return err
}

func memoryProposalKind(p *pb.PendingMemory) string {
	if p.GetPendingDelete() {
		return "delete"
	}
	if p.GetLiveBody() == p.GetPendingBody() {
		return "no text change"
	}
	return "save"
}

func newMemoryPendingCmd() *cobra.Command {
	var limit int32
	var token string
	cmd := &cobra.Command{Use: "pending", Short: "Review pending instructions and their exact approval proof", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, color, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			resp, err := callMemoryLifecycle(cmd, &pb.ListPendingMemoriesRequest{Limit: limit, PageToken: token}, false, rafikiv1connect.ControlClient.ListPendingMemories)
			if err != nil {
				return err
			}
			w := cmd.OutOrStdout()
			if mode == outputJSON || mode == outputJSONL {
				return emitProto(w, resp, mode)
			}
			tb := table.New(w, table.Options{Color: color})
			tb.Header(dimHeader(color, "ID", "KEY", "CHANGE", "GENERATION", "PENDING SHA256", "LIVE SHA256")...)
			for _, p := range resp.GetPending() {
				tb.Row(p.GetId(), quoteMemoryDisplay(p.GetPath()+"/"+p.GetName()), memoryProposalKind(p), strconv.FormatInt(p.GetReviewGeneration(), 10), p.GetPendingSha256(), p.GetLiveSha256())
			}
			if err := tb.Render(); err != nil {
				return err
			}
			for _, p := range resp.GetPending() {
				// Quote exact bytes visibly, including whitespace and terminal escapes.
				body := quoteMemoryDisplay(p.GetPendingBody())
				if p.GetPendingDelete() {
					body = "(delete)"
				}
				if _, err := fmt.Fprintf(w, "\n%s\n  Live:    %s\n  Pending: %s\n", p.GetId(), quoteMemoryDisplay(p.GetLiveBody()), body); err != nil {
					return err
				}
			}
			return printMemoryContinuation(w, resp.GetNextPageToken())
		}}
	memoryPageFlags(cmd, &limit, &token)
	return cmd
}

func newMemoryReviewCmd(approve bool) *cobra.Command {
	verb, done := "reject", "rejected"
	if approve {
		verb, done = "approve", "approved"
	}
	var generation int64
	var pendingSHA, liveSHA string
	var yes bool
	cmd := &cobra.Command{
		Use:   verb + " ID [--generation N --pending-sha256 SHA --live-sha256 SHA] [--yes]",
		Short: "Decide a reviewed proposal, by ID or with its exact proof",
		Long: verb + ` a pending instruction proposal.

With no proof flags the pending list is read for that ID, its two digests are
verified against its text, and the proposal is shown for a y/N confirmation.
--yes skips the confirmation for non-interactive use; without a terminal and
without --yes the command refuses rather than deciding silently.

Supplying all three proof flags from 'rafiki memory pending' binds the decision
to the exact generation and bodies that were reviewed, and never prompts.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id := args[0]
			if id == "" {
				return fmt.Errorf("ID must not be empty")
			}
			proofFlags := 0
			for _, name := range []string{"generation", "pending-sha256", "live-sha256"} {
				if cmd.Flags().Changed(name) {
					proofFlags++
				}
			}
			if proofFlags != 0 && proofFlags != 3 {
				return fmt.Errorf("supply all of --generation, --pending-sha256 and --live-sha256, or none of them to read the proof from 'rafiki memory pending'")
			}
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			expectGeneration, expectPending, expectLive := generation, pendingSHA, liveSHA
			if proofFlags == 3 {
				if generation <= 0 {
					return fmt.Errorf("--generation must be positive")
				}
				if !memorySHA256(pendingSHA) || !memorySHA256(liveSHA) {
					return fmt.Errorf("--pending-sha256 and --live-sha256 must each be 64 lowercase hex characters from memory pending")
				}
			} else {
				// A non-interactive caller must opt in with --yes; never decide
				// silently, and never spend an RPC on a decision we will refuse.
				if !yes && !isStdinTTY() {
					return fmt.Errorf("refusing to %s proposal %s without --yes (no interactive terminal)", verb, id)
				}
				// The proof a decision sends is read from what the daemon says is
				// pending NOW, never reused from an earlier review.
				pending, err := fetchPendingProposal(cmd, id)
				if err != nil {
					return err
				}
				if pending.GetReviewGeneration() <= 0 || pending.GetLiveSha256() != recall.MemorySHA256(pending.GetLiveBody()) || pending.GetPendingSha256() != recall.MemorySHA256(pending.GetPendingBody()) {
					return fmt.Errorf("proposal %s proof does not match its text; run 'rafiki memory pending' and review again", id)
				}
				confirmed, err := confirmMemoryDecision(cmd.ErrOrStderr(), cmd.InOrStdin(), isStdinTTY(), yes, verb, pending)
				if err != nil {
					return err
				}
				if !confirmed {
					fmt.Fprintln(cmd.ErrOrStderr(), "Aborted.")
					return nil
				}
				expectGeneration, expectPending, expectLive = pending.GetReviewGeneration(), pending.GetPendingSha256(), pending.GetLiveSha256()
			}
			receipt := done + " proposal " + id
			if approve {
				resp, err := callMemoryLifecycle(cmd, &pb.ApproveMemoryRequest{Id: id, ExpectReviewGeneration: expectGeneration, ExpectPendingSha256: expectPending, ExpectLiveSha256: expectLive}, true, rafikiv1connect.ControlClient.ApproveMemory)
				if err != nil {
					return err
				}
				return memoryLifecycleReceipt(cmd, mode, resp, receipt, resp.GetBatchId())
			}
			resp, err := callMemoryLifecycle(cmd, &pb.RejectMemoryRequest{Id: id, ExpectReviewGeneration: expectGeneration, ExpectPendingSha256: expectPending, ExpectLiveSha256: expectLive}, true, rafikiv1connect.ControlClient.RejectMemory)
			if err != nil {
				return err
			}
			return memoryLifecycleReceipt(cmd, mode, resp, receipt, "")
		}}
	cmd.Flags().Int64Var(&generation, "generation", 0, "review generation from memory pending")
	cmd.Flags().StringVar(&pendingSHA, "pending-sha256", "", "pending digest from memory pending")
	cmd.Flags().StringVar(&liveSHA, "live-sha256", "", "live digest from memory pending")
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "skip the confirmation prompt (ID-only decisions)")
	return cmd
}

// memoryPendingFetchPages bounds the paging search for one ID. Reaching it is
// reported as a truncated search, never as "no such proposal" — the list may
// simply be longer than one CLI invocation should walk.
const memoryPendingFetchPages = 100

// fetchPendingProposal pages the authorized pending list until id is found.
// It never consults a cache: a decision's proof has to describe the proposal
// the daemon is serving now.
func fetchPendingProposal(cmd *cobra.Command, id string) (*pb.PendingMemory, error) {
	token := ""
	for page := 0; page < memoryPendingFetchPages; page++ {
		resp, err := callMemoryLifecycle(cmd, &pb.ListPendingMemoriesRequest{PageToken: token}, false, rafikiv1connect.ControlClient.ListPendingMemories)
		if err != nil {
			return nil, err
		}
		for _, pending := range resp.GetPending() {
			if pending.GetId() == id {
				return pending, nil
			}
		}
		next := resp.GetNextPageToken()
		if next == "" || next == token {
			return nil, fmt.Errorf("no pending proposal with id %q; run 'rafiki memory pending'", id)
		}
		token = next
	}
	return nil, fmt.Errorf("proposal %q is not in the first %d pages of pending changes; run 'rafiki memory pending'", id, memoryPendingFetchPages)
}

// confirmMemoryDecision shows the proposal and asks y/N. A terminal and an
// input reader are parameters rather than calls to isStdinTTY and os.Stdin so
// the rule is testable: `go test` has no terminal, so an internal check would
// make every prompting case SKIP — and a suite that silently skips looks
// exactly like one that passes. A non-terminal without --yes REFUSES; EOF is
// never read as a silent no for a decision an operator meant to make.
func confirmMemoryDecision(out io.Writer, in io.Reader, tty, yes bool, verb string, pending *pb.PendingMemory) (bool, error) {
	if yes {
		return true, nil
	}
	if !tty {
		return false, fmt.Errorf("refusing to %s proposal %s without --yes (no interactive terminal)", verb, pending.GetId())
	}
	if _, err := fmt.Fprintln(out, memoryDecisionPreview(pending)); err != nil {
		return false, err
	}
	if _, err := fmt.Fprintf(out, "%s proposal %s? [y/N]: ", strings.ToUpper(verb[:1])+verb[1:], pending.GetId()); err != nil {
		return false, err
	}
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	confirmed, warned := parseKillAnswer(strings.TrimSpace(strings.ToLower(line)))
	if warned {
		fmt.Fprintln(out, "(treating as no)")
	}
	return confirmed, nil
}

// memoryDecisionPreview quotes exact bytes, including whitespace and terminal
// escapes, so the confirmation shows what the digests cover.
func memoryDecisionPreview(pending *pb.PendingMemory) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Proposal %s: %s (generation %d)\n", pending.GetId(), quoteMemoryDisplay(pending.GetPath()+"/"+pending.GetName()), pending.GetReviewGeneration())
	fmt.Fprintf(&b, "  Live:    %s\n", quoteMemoryDisplay(pending.GetLiveBody()))
	body := quoteMemoryDisplay(pending.GetPendingBody())
	if pending.GetPendingDelete() {
		body = "(delete)"
	}
	fmt.Fprintf(&b, "  Pending: %s", body)
	return b.String()
}

func memorySHA256(s string) bool {
	if len(s) != 64 || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func newMemoryIdentityCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "identity", Short: "Manage project identity associations"}
	var dirs, remotes []string
	put := &cobra.Command{Use: "put SLUG [--dir ENTRY]... [--remote REMOTE]...", Short: "Replace all identity associations (no options clears them)", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			resp, err := callMemoryLifecycle(cmd, &pb.PutProjectIdentityRequest{Slug: args[0], Dirs: dirs, Remotes: remotes}, true, rafikiv1connect.ControlClient.PutProjectIdentity)
			if err != nil {
				return err
			}
			return memoryLifecycleReceipt(cmd, mode, resp, "replaced identity associations for "+args[0], "")
		}}
	put.Flags().StringArrayVar(&dirs, "dir", nil, "machine:/absolute/path or *:/absolute/path (repeatable)")
	put.Flags().StringArrayVar(&remotes, "remote", nil, "remote URL, SCP-style remote, or canonical key (repeatable)")
	cmd.AddCommand(put)
	return cmd
}

func newMemoryTrashCmd() *cobra.Command {
	var batch, token string
	var limit int32
	cmd := &cobra.Command{Use: "trash [--batch ID]", Short: "List recorded memory tombstones", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, color, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			req := &pb.ListMemoryTrashRequest{Limit: limit, PageToken: token}
			if cmd.Flags().Changed("batch") {
				if batch == "" {
					return fmt.Errorf("--batch must not be empty")
				}
				req.BatchId = &batch
			}
			resp, err := callMemoryLifecycle(cmd, req, false, rafikiv1connect.ControlClient.ListMemoryTrash)
			if err != nil {
				return err
			}
			w := cmd.OutOrStdout()
			if mode == outputJSON || mode == outputJSONL {
				return emitProto(w, resp, mode)
			}
			tb := table.New(w, table.Options{Color: color})
			tb.Header(dimHeader(color, "ID", "PATH", "NAME", "BATCH", "DELETED AT", "MOVE SOURCE")...)
			for _, row := range resp.GetEntries() {
				tb.Row(row.GetId(), quoteMemoryDisplay(row.GetPath()), quoteMemoryDisplay(row.GetName()), row.GetBatchId(), formatSavedAt(row.GetDeletedAt()), strconv.FormatBool(row.GetMoveTombstone()))
			}
			if err := tb.Render(); err != nil {
				return err
			}
			return printMemoryContinuation(w, resp.GetNextPageToken())
		}}
	cmd.Flags().StringVar(&batch, "batch", "", "show only this delete batch")
	memoryPageFlags(cmd, &limit, &token)
	return cmd
}

func newMemoryRestoreCmd() *cobra.Command {
	var batch, as string
	var selected []string
	cmd := &cobra.Command{Use: "restore ID [--as PATH/NAME] | restore --batch ID [--select ID]...", Short: "Restore a recorded tombstone or a batch atomically", Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			req := &pb.RestoreMemoryRequest{}
			if cmd.Flags().Changed("batch") {
				if batch == "" || len(args) != 0 || cmd.Flags().Changed("as") {
					return fmt.Errorf("--batch requires a nonempty batch ID and forbids a positional ID and --as")
				}
				for _, id := range selected {
					if id == "" {
						return fmt.Errorf("--select must not be empty")
					}
				}
				req.Target = &pb.RestoreMemoryRequest_BatchId{BatchId: batch}
				req.SelectedIds = selected
			} else {
				if len(args) != 1 || args[0] == "" || cmd.Flags().Changed("select") {
					return fmt.Errorf("restore requires one nonempty ID, or --batch ID; --select requires --batch")
				}
				req.Target = &pb.RestoreMemoryRequest_Id{Id: args[0]}
				if cmd.Flags().Changed("as") {
					path, name, ok := strings.Cut(as, "/")
					if !ok || path == "" || name == "" {
						return fmt.Errorf("--as must be PATH/NAME")
					}
					req.RestoreAsPath, req.RestoreAsName = &path, &name
				}
			}
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			resp, err := callMemoryLifecycle(cmd, req, true, rafikiv1connect.ControlClient.RestoreMemory)
			if err != nil {
				return err
			}
			if err := memoryConflicts("nothing restored", resp.GetConflicts()); err != nil {
				return memoryLifecycleRefusal(cmd, mode, resp, err)
			}
			return memoryLifecycleReceipt(cmd, mode, resp, fmt.Sprintf("restored %d memories", resp.GetRestored()), resp.GetBatchId())
		}}
	cmd.Flags().StringVar(&batch, "batch", "", "restore a recorded delete batch")
	cmd.Flags().StringVar(&as, "as", "", "restore one memory under a different PATH/NAME")
	cmd.Flags().StringArrayVar(&selected, "select", nil, "restore only this ID from the batch (repeatable)")
	return cmd
}

func newMemoryMoveTreeCmd() *cobra.Command {
	var undo string
	var count int64
	var lift bool
	cmd := &cobra.Command{Use: "move-tree FROM TO [--expect-count N] [--lift-caps] | move-tree --undo BATCH [--lift-caps]", Short: "Atomically rename a subtree or undo an unchanged rename", Args: cobra.MaximumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			req := &pb.MoveMemoryTreeRequest{}
			if cmd.Flags().Changed("undo") {
				if undo == "" || len(args) != 0 || cmd.Flags().Changed("expect-count") {
					return fmt.Errorf("--undo requires a nonempty batch ID without paths or --expect-count")
				}
				req.InverseBatchId = undo
			} else {
				if len(args) != 2 || args[0] == "" || args[1] == "" {
					return fmt.Errorf("move-tree requires FROM TO or --undo BATCH")
				}
				req.Source, req.Destination = args[0], args[1]
				if cmd.Flags().Changed("expect-count") {
					if count < 0 {
						return fmt.Errorf("--expect-count must be nonnegative")
					}
					req.ExpectCount = &count
				}
			}
			if lift {
				req.LiftCaps = &lift
			}
			mode, _, err := outputOpts(cmd)
			if err != nil {
				return err
			}
			resp, err := callMemoryLifecycle(cmd, req, true, rafikiv1connect.ControlClient.MoveMemoryTree)
			if err != nil {
				return err
			}
			if resp.ActualCount != nil {
				var refusal error
				if req.ExpectCount == nil {
					refusal = fmt.Errorf("daemon reported a count mismatch without an expected count: actual %d live memories and tasks; nothing moved", resp.GetActualCount())
				} else {
					refusal = fmt.Errorf("count mismatch: expected %d, actual %d live memories and tasks; nothing moved", req.GetExpectCount(), resp.GetActualCount())
				}
				return memoryLifecycleRefusal(cmd, mode, resp, refusal)
			}
			if err := memoryConflicts("nothing moved", resp.GetConflicts()); err != nil {
				return memoryLifecycleRefusal(cmd, mode, resp, err)
			}
			if mode != outputJSON && mode != outputJSONL {
				for _, warning := range resp.GetWarnings() {
					fmt.Fprintln(cmd.ErrOrStderr(), "warning:", memoryDisplayText(warning, false))
				}
			}
			return memoryLifecycleReceipt(cmd, mode, resp, fmt.Sprintf("moved %d memories and %d tasks", resp.GetMovedMemories(), resp.GetMovedTasks()), resp.GetBatchId())
		}}
	cmd.Flags().StringVar(&undo, "undo", "", "undo an unchanged rename batch (named human only)")
	cmd.Flags().Int64Var(&count, "expect-count", 0, "confirm the combined live memory and task count, including zero")
	cmd.Flags().BoolVar(&lift, "lift-caps", false, "request a named-human cap override")
	return cmd
}
