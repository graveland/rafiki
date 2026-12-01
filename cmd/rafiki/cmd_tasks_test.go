// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

func TestTaskCLIFlags(t *testing.T) {
	ck := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "rafiki-tasks")
	ck.NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")
	stub := taskCLIStub{}
	requests := make(chan proto.Message, 1)
	var got proto.Message
	route, handler := rafikiv1connect.NewControlHandler(stub, connect.WithInterceptors(connect.UnaryInterceptorFunc(
		func(next connect.UnaryFunc) connect.UnaryFunc {
			return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
				requests <- req.Any().(proto.Message)
				return next(ctx, req)
			}
		},
	)))
	serveConnectOnUnixSocket(t, sock, route, handler)
	writeTokenedProfile(t, sock, "rfk_tok")
	run := func(args ...string) string {
		root := newRootCmd()
		root.SetArgs(append([]string{"tasks"}, args...))
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		ck.NoError(root.Execute(), "%s", out.String())
		got = <-requests
		return out.String()
	}
	const scope = "project.release"
	cases := []struct {
		args []string
		want proto.Message
	}{
		{[]string{"--ledger", scope, "--child", "c_example", "--status", "pending", "--all", "-l", "7"}, &pb.ListTasksRequest{Ledger: scope, ChildId: "c_example", Status: "pending", All: true, Limit: 7}},
		{[]string{"--scope-under", "project"}, &pb.ListTasksRequest{ScopeUnder: "project"}},
		{[]string{"--ledger", scope, "add", "Release", "--parent", "epic", "--name", "ship", "--active-form", "Releasing", "--metadata", "kind=release"}, &pb.AddTasksRequest{Ledger: scope, Parent: "epic", Items: []*pb.NewTaskItem{{Content: "Release", Name: "ship", ActiveForm: "Releasing", Metadata: map[string]string{"kind": "release"}}}}},
		{[]string{"status", "ship", "completed", "--ledger", scope}, &pb.UpdateTasksRequest{Ledger: scope, Changes: []*pb.TaskStatusChange{{Ref: "ship", Status: "completed"}}}},
		{[]string{"drop", "ship", "obsolete", "--ledger", scope}, &pb.DropTaskRequest{Ledger: scope, Ref: "ship", Reason: "obsolete"}},
		{[]string{"claim", "ship", "--ledger", scope}, &pb.ClaimTaskRequest{Ledger: scope, Ref: "ship"}},
		{[]string{"release", "ship", "--ledger", scope}, &pb.ReleaseTaskRequest{Ledger: scope, Ref: "ship"}},
		{[]string{"block", "ship", "docs", "2", "--ledger", scope}, &pb.SetTaskBlockedByRequest{Ledger: scope, Ref: "ship", Blockers: []string{"docs", "2"}}},
		{[]string{"block", "ship", "--ledger", scope}, &pb.SetTaskBlockedByRequest{Ledger: scope, Ref: "ship"}},
		{[]string{"name", "ship", "publish", "--ledger", scope}, &pb.SetTaskNameRequest{Ledger: scope, Ref: "ship", Name: "publish"}},
		{[]string{"frontier", "--ledger", scope, "-l", "5", "--metadata", "kind=release"}, &pb.TaskFrontierRequest{Ledger: scope, Limit: 5, Metadata: map[string]string{"kind": "release"}}},
		{[]string{"ledgers", "project"}, &pb.ListLedgersRequest{Under: "project"}},
		{[]string{"ledgers", "--ledger", "project"}, &pb.ListLedgersRequest{Under: "project"}},
	}
	for _, tc := range cases {
		run(tc.args...)
		ck.True(proto.Equal(tc.want, got), "%v: want %v, got %v", tc.args, tc.want, got)
	}
	var envelope pb.ClaimTaskResponse
	ck.NoError(protojson.Unmarshal([]byte(run("claim", "ship", "--ledger", scope, "-j")), &envelope))
	ck.Eq(scope, envelope.GetTask().GetScope())
	var line pb.TaskRow
	ck.NoError(protojson.Unmarshal([]byte(run("claim", "ship", "--ledger", scope, "-J")), &line))
	ck.Eq(scope, line.GetScope())
	var summary pb.LedgerRow
	ck.NoError(protojson.Unmarshal([]byte(run("ledgers", "-J")), &summary))
	ck.Eq(int32(1), summary.GetCounts()["pending"])
	ck.StrContains(run("ledgers"), "pending=1")
}

type taskCLIStub struct {
	rafikiv1connect.UnimplementedControlHandler
}

func cliTaskRow() *pb.TaskRow {
	return &pb.TaskRow{Handle: "1", Scope: "project.release", Name: "ship", Status: "pending"}
}

func (taskCLIStub) ListTasks(context.Context, *connect.Request[pb.ListTasksRequest]) (*connect.Response[pb.ListTasksResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.ListTasksResponse{Tasks: []*pb.TaskRow{row}}), nil
}

func (taskCLIStub) AddTasks(context.Context, *connect.Request[pb.AddTasksRequest]) (*connect.Response[pb.AddTasksResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.AddTasksResponse{Tasks: []*pb.TaskRow{row}}), nil
}

func (taskCLIStub) UpdateTasks(context.Context, *connect.Request[pb.UpdateTasksRequest]) (*connect.Response[pb.UpdateTasksResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.UpdateTasksResponse{Tasks: []*pb.TaskRow{row}}), nil
}

func (taskCLIStub) DropTask(context.Context, *connect.Request[pb.DropTaskRequest]) (*connect.Response[pb.DropTaskResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.DropTaskResponse{Tasks: []*pb.TaskRow{row}}), nil
}

func (taskCLIStub) ClaimTask(context.Context, *connect.Request[pb.ClaimTaskRequest]) (*connect.Response[pb.ClaimTaskResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.ClaimTaskResponse{Task: row}), nil
}

func (taskCLIStub) ReleaseTask(context.Context, *connect.Request[pb.ReleaseTaskRequest]) (*connect.Response[pb.ReleaseTaskResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.ReleaseTaskResponse{Task: row}), nil
}

func (taskCLIStub) SetTaskBlockedBy(context.Context, *connect.Request[pb.SetTaskBlockedByRequest]) (*connect.Response[pb.SetTaskBlockedByResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.SetTaskBlockedByResponse{Task: row}), nil
}

func (taskCLIStub) SetTaskName(context.Context, *connect.Request[pb.SetTaskNameRequest]) (*connect.Response[pb.SetTaskNameResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.SetTaskNameResponse{Task: row}), nil
}

func (taskCLIStub) TaskFrontier(context.Context, *connect.Request[pb.TaskFrontierRequest]) (*connect.Response[pb.TaskFrontierResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.TaskFrontierResponse{Tasks: []*pb.TaskRow{row}}), nil
}

func (taskCLIStub) ListLedgers(context.Context, *connect.Request[pb.ListLedgersRequest]) (*connect.Response[pb.ListLedgersResponse], error) {
	row := cliTaskRow()
	return connect.NewResponse(&pb.ListLedgersResponse{Ledgers: []*pb.LedgerRow{{Scope: row.Scope, Counts: map[string]int32{"pending": 1}}}}), nil
}
