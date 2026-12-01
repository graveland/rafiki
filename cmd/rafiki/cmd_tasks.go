package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/table"
)

func newTasksCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "tasks",
		Aliases: []string{"task"},
		Short:   "Manage task ledgers",
		Args:    cobra.NoArgs,
		RunE:    runTasks,
	}
	cmd.PersistentFlags().String("ledger", "", "Task ledger scope")
	cmd.Flags().String("scope-under", "", "List tasks under this scope in your own ledgers")
	cmd.Flags().String("child", "", "Show tasks assigned to this child")
	cmd.Flags().String("status", "", "Filter by status (pending, in_progress, blocked, completed, failed, orphaned, dropped)")
	cmd.Flags().Int32P("limit", "l", 0, "Maximum rows to return (0 = server default, max 2000)")
	cmd.Flags().Bool("all", false, "Include dropped tasks")
	_ = cmd.RegisterFlagCompletionFunc("child", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeChildren(cmd, toComplete), cobra.ShellCompDirectiveNoFileComp
	})
	// The statuses tasks.Task can carry (protocol.Status plus the dropped/
	// orphaned ledger states); the flag's help text names the same set.
	_ = cmd.RegisterFlagCompletionFunc("status", cobra.FixedCompletions(
		[]string{"pending", "in_progress", "blocked", "completed", "failed", "orphaned", "dropped"},
		cobra.ShellCompDirectiveNoFileComp,
	))
	cmd.AddCommand(taskCommands()...)
	return cmd
}

func runTasks(cmd *cobra.Command, _ []string) error {
	return runTaskRPC(cmd, func(ctx context.Context, c rafikiv1connect.ControlClient) (proto.Message, error) {
		child, _ := cmd.Flags().GetString("child")
		status, _ := cmd.Flags().GetString("status")
		all, _ := cmd.Flags().GetBool("all")
		limit, _ := cmd.Flags().GetInt32("limit")
		ledger, _ := cmd.Flags().GetString("ledger")
		under, _ := cmd.Flags().GetString("scope-under")
		return taskCall(ctx, c.ListTasks, &rafikiv1.ListTasksRequest{
			ChildId: child, Status: status, All: all, Limit: limit, Ledger: ledger, ScopeUnder: under,
		})
	})
}

func taskCall[Q, R any, P interface {
	*R
	proto.Message
}](ctx context.Context, call func(context.Context, *connect.Request[Q]) (*connect.Response[R], error), req *Q) (proto.Message, error) {
	resp, err := call(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return P(resp.Msg), nil
}

func runTaskRPC(cmd *cobra.Command, call func(context.Context, rafikiv1connect.ControlClient) (proto.Message, error)) error {
	mode, color, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	ep, err := newConnectEndpoint(cmd)
	if err != nil {
		return err
	}
	resp, err := call(cmdCtx(cmd), ep.control())
	if err != nil {
		return diagnoseConnectError(err, ep.describe)
	}
	return emitTasks(cmd.OutOrStdout(), resp, mode, color)
}

func taskCommand[Q, R any, P interface {
	*R
	proto.Message
}](use, short string, args cobra.PositionalArgs,
	method func(rafikiv1connect.ControlClient, context.Context, *connect.Request[Q]) (*connect.Response[R], error),
	request func(*cobra.Command, string, []string) (*Q, error),
) *cobra.Command {
	return &cobra.Command{Use: use, Short: short, Args: args, RunE: func(cmd *cobra.Command, args []string) error {
		ledger, _ := cmd.Flags().GetString("ledger")
		if ledger == "" && cmd.Name() != "ledgers" {
			return errors.New("--ledger is required")
		}
		req, err := request(cmd, ledger, args)
		if err != nil {
			return err
		}
		return runTaskRPC(cmd, func(ctx context.Context, c rafikiv1connect.ControlClient) (proto.Message, error) {
			return taskCall[Q, R, P](ctx, func(ctx context.Context, r *connect.Request[Q]) (*connect.Response[R], error) {
				return method(c, ctx, r)
			}, req)
		})
	}}
}

func taskCommands() []*cobra.Command {
	add := taskCommand("add CONTENT", "Add a task", cobra.ExactArgs(1), rafikiv1connect.ControlClient.AddTasks,
		func(cmd *cobra.Command, ledger string, args []string) (*rafikiv1.AddTasksRequest, error) {
			parent, _ := cmd.Flags().GetString("parent")
			name, _ := cmd.Flags().GetString("name")
			active, _ := cmd.Flags().GetString("active-form")
			metadata, _ := cmd.Flags().GetStringToString("metadata")
			return &rafikiv1.AddTasksRequest{Ledger: ledger, Parent: parent, Items: []*rafikiv1.NewTaskItem{
				{Content: args[0], Name: name, ActiveForm: active, Metadata: metadata},
			}}, nil
		})
	add.Flags().String("parent", "", "Parent task handle or name")
	add.Flags().String("name", "", "Task name")
	add.Flags().String("active-form", "", "Present continuous description")
	add.Flags().StringToString("metadata", nil, "Task metadata (key=value)")

	frontier := taskCommand("frontier", "List pending, unclaimed tasks with no outstanding blockers", cobra.NoArgs, rafikiv1connect.ControlClient.TaskFrontier,
		func(cmd *cobra.Command, ledger string, _ []string) (*rafikiv1.TaskFrontierRequest, error) {
			limit, _ := cmd.Flags().GetInt32("limit")
			metadata, _ := cmd.Flags().GetStringToString("metadata")
			return &rafikiv1.TaskFrontierRequest{Ledger: ledger, Limit: limit, Metadata: metadata}, nil
		})
	frontier.Flags().Int32P("limit", "l", 0, "Maximum rows to return (0 = server default, max 2000)")
	frontier.Flags().StringToString("metadata", nil, "Filter by metadata (key=value)")

	return []*cobra.Command{
		add, frontier,
		taskCommand("status REF STATUS", "Change a task's status", cobra.ExactArgs(2), rafikiv1connect.ControlClient.UpdateTasks,
			func(_ *cobra.Command, ledger string, args []string) (*rafikiv1.UpdateTasksRequest, error) {
				return &rafikiv1.UpdateTasksRequest{Ledger: ledger, Changes: []*rafikiv1.TaskStatusChange{{Ref: args[0], Status: args[1]}}}, nil
			}),
		taskCommand("drop REF REASON", "Drop a task and its unfinished descendants", cobra.ExactArgs(2), rafikiv1connect.ControlClient.DropTask,
			func(_ *cobra.Command, ledger string, args []string) (*rafikiv1.DropTaskRequest, error) {
				return &rafikiv1.DropTaskRequest{Ledger: ledger, Ref: args[0], Reason: args[1]}, nil
			}),
		taskCommand("claim REF", "Claim a pending task", cobra.ExactArgs(1), rafikiv1connect.ControlClient.ClaimTask,
			func(_ *cobra.Command, ledger string, args []string) (*rafikiv1.ClaimTaskRequest, error) {
				return &rafikiv1.ClaimTaskRequest{Ledger: ledger, Ref: args[0]}, nil
			}),
		taskCommand("release REF", "Release a task back to pending", cobra.ExactArgs(1), rafikiv1connect.ControlClient.ReleaseTask,
			func(_ *cobra.Command, ledger string, args []string) (*rafikiv1.ReleaseTaskRequest, error) {
				return &rafikiv1.ReleaseTaskRequest{Ledger: ledger, Ref: args[0]}, nil
			}),
		taskCommand("block REF [BLOCKER...]", "Replace a task's blockers (omit blockers to clear)", cobra.MinimumNArgs(1), rafikiv1connect.ControlClient.SetTaskBlockedBy,
			func(_ *cobra.Command, ledger string, args []string) (*rafikiv1.SetTaskBlockedByRequest, error) {
				return &rafikiv1.SetTaskBlockedByRequest{Ledger: ledger, Ref: args[0], Blockers: args[1:]}, nil
			}),
		taskCommand("name REF NAME", "Rename a task", cobra.ExactArgs(2), rafikiv1connect.ControlClient.SetTaskName,
			func(_ *cobra.Command, ledger string, args []string) (*rafikiv1.SetTaskNameRequest, error) {
				return &rafikiv1.SetTaskNameRequest{Ledger: ledger, Ref: args[0], Name: args[1]}, nil
			}),
		taskCommand("ledgers [under]", "List ledgers and task counts by status", cobra.MaximumNArgs(1), rafikiv1connect.ControlClient.ListLedgers,
			func(_ *cobra.Command, under string, args []string) (*rafikiv1.ListLedgersRequest, error) {
				if len(args) == 1 {
					if under != "" {
						return nil, errors.New("set under or --ledger, not both")
					}
					under = args[0]
				}
				return &rafikiv1.ListLedgersRequest{Under: under}, nil
			}),
	}
}

func emitTasks(w io.Writer, resp proto.Message, mode outputMode, color bool) error {
	if mode == outputJSON {
		return emitProto(w, resp, mode)
	}
	var rows []*rafikiv1.TaskRow
	switch r := resp.(type) {
	case interface{ GetTasks() []*rafikiv1.TaskRow }:
		rows = r.GetTasks()
	case interface{ GetTask() *rafikiv1.TaskRow }:
		if row := r.GetTask(); row != nil {
			rows = []*rafikiv1.TaskRow{row}
		}
	case *rafikiv1.ListLedgersResponse:
		if mode == outputJSONL {
			return emitProtoRows(w, r.GetLedgers(), mode)
		}
		tb := table.New(w, table.Options{Color: color})
		tb.Header(dimHeader(color, "SCOPE", "COUNTS")...)
		for _, l := range r.GetLedgers() {
			var counts []string
			for status, count := range l.GetCounts() {
				counts = append(counts, fmt.Sprintf("%s=%d", status, count))
			}
			slices.Sort(counts)
			tb.Row(l.GetScope(), strings.Join(counts, ", "))
		}
		return tb.Render()
	}
	if mode == outputJSONL {
		return emitProtoRows(w, rows, mode)
	}
	return renderTasksTable(w, rows, color)
}

// renderTasksTable displays ledger identity separately from task provenance.
func renderTasksTable(w io.Writer, rows []*rafikiv1.TaskRow, useColor bool) error {
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "ID", "SCOPE", "NAME", "CONVERSATION", "STATUS", "SUBJECT", "ASSIGNEE", "BLOCKED BY")...)

	for _, r := range rows {
		status := r.GetStatus()
		if r.GetDropReason() != "" {
			status = defaultDash(status) + " (" + r.GetDropReason() + ")"
		}
		tb.Row(
			defaultDash(r.GetHandle()),
			defaultDash(r.GetScope()),
			defaultDash(r.GetName()),
			defaultDash(r.GetConversationId()),
			defaultDash(status),
			defaultDash(r.GetContent()),
			defaultDash(r.GetAssignee()),
			defaultDash(strings.Join(r.GetBlockedBy(), ", ")),
		)
	}
	return tb.Render()
}
