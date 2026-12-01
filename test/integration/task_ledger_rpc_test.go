// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestTaskLedgerRPCAdmission(t *testing.T) {
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	scope := taskLedgerTestScope(t, pool)
	_, token := createRecallUser(t, pool, "task-admin-"+uniqueSuffix(), true)
	otherID, otherToken := createRecallUser(t, pool, "task-other-"+uniqueSuffix(), false)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, token), "task-ledger-admission")
	env := waitClaudeDump(t, d, dumps, child)
	childToken := env.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", childToken)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := d.connectClient()
	add := func(tok, content string) error {
		_, err := c.AddTasks(ctx, authorize(tok, connect.NewRequest(&pb.AddTasksRequest{
			Ledger: scope, Items: []*pb.NewTaskItem{{Name: "root", Content: content}},
		})))
		return err
	}
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(add(childToken, "child write")))
	assertTaskChildDenied(t, ctx, childToken, c.UpdateTasks, &pb.UpdateTasksRequest{Ledger: scope})
	assertTaskChildDenied(t, ctx, childToken, c.DropTask, &pb.DropTaskRequest{Ledger: scope, Ref: "root", Reason: "skip"})
	assertTaskChildDenied(t, ctx, childToken, c.ClaimTask, &pb.ClaimTaskRequest{Ledger: scope, Ref: "root"})
	assertTaskChildDenied(t, ctx, childToken, c.ReleaseTask, &pb.ReleaseTaskRequest{Ledger: scope, Ref: "root"})
	assertTaskChildDenied(t, ctx, childToken, c.SetTaskBlockedBy, &pb.SetTaskBlockedByRequest{Ledger: scope, Ref: "root"})
	assertTaskChildDenied(t, ctx, childToken, c.SetTaskName, &pb.SetTaskNameRequest{Ledger: scope, Ref: "root", Name: "new-name"})
	assertTaskChildDenied(t, ctx, childToken, c.TaskFrontier, &pb.TaskFrontierRequest{Ledger: scope})
	assertTaskChildDenied(t, ctx, childToken, c.ListLedgers, &pb.ListLedgersRequest{Under: scope})
	assertTaskChildDenied(t, ctx, env.envValue("ANTHROPIC_AUTH_TOKEN"), c.ListTasks, &pb.ListTasksRequest{ScopeUnder: scope})
	ck.NoError(add(token, "mine"))
	ck.NoError(add(otherToken, "theirs"))
	assertTaskChildDenied(t, ctx, childToken, c.SetTaskContent, &pb.SetTaskContentRequest{Ledger: scope, Ref: "root", Content: "child edit"})
	edit := func(tok, ref, content string) (*connect.Response[pb.SetTaskContentResponse], error) {
		return c.SetTaskContent(ctx, authorize(tok, connect.NewRequest(&pb.SetTaskContentRequest{Ledger: scope, Ref: ref, Content: content})))
	}
	foreign, err := tasksdb.NewPostgresStore(pool).List(ctx, tasks.ListFilter{Ledger: &tasks.Ledger{OwnerUserID: otherID, Scope: scope}})
	ck.NoError(err)
	_, err = edit(token, foreign[0].ID, "foreign edit")
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "admin cannot edit another owner's row")
	edited, err := edit(token, "root", "mine edited\nsecond line")
	ck.NoError(err)
	ck.Eq("mine edited\nsecond line", edited.Msg.GetTask().GetContent())
	ck.Eq("root", edited.Msg.GetTask().GetName())

	local := d.control(t)
	_, err = local.AddTasks(ctx, connect.NewRequest(&pb.AddTasksRequest{
		Ledger: scope, Items: []*pb.NewTaskItem{{Name: "root", Content: "unowned"}},
	}))
	ck.NoError(err)
	for _, tc := range []struct{ label, token, content string }{
		{"admin", token, "mine edited\nsecond line"}, {"child-of-admin", childToken, "mine edited\nsecond line"}, {"non-admin", otherToken, "theirs"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			ck := assert.NewAborting(t)
			for _, req := range []*pb.ListTasksRequest{{Ledger: scope}, {ScopeUnder: scope}} {
				rows, err := c.ListTasks(ctx, authorize(tc.token, connect.NewRequest(req)))
				ck.NoError(err)
				ck.Len(rows.Msg.GetTasks(), 1)
				ck.Eq(tc.content, rows.Msg.GetTasks()[0].GetContent())
			}
		})
	}
	rows, err := local.ListTasks(ctx, connect.NewRequest(&pb.ListTasksRequest{ScopeUnder: scope}))
	ck.NoError(err)
	ck.Len(rows.Msg.GetTasks(), 1)
	ck.Eq("unowned", rows.Msg.GetTasks()[0].GetContent())
	claim, err := local.ClaimTask(ctx, connect.NewRequest(&pb.ClaimTaskRequest{Ledger: scope, Ref: "root"}))
	ck.NoError(err)
	ck.Eq("user:local", claim.Msg.GetTask().GetAssignee())

	block := func(id string) *connect.Error {
		_, err := c.SetTaskBlockedBy(ctx, authorize(token, connect.NewRequest(&pb.SetTaskBlockedByRequest{
			Ledger: scope, Ref: "root", Blockers: []string{id},
		})))
		var ce *connect.Error
		ck.True(errors.As(err, &ce), "blocker lookup must refuse with a Connect error: %v", err)
		return ce
	}
	missing := block(uuid.NewString())
	inaccessible := block(foreign[0].ID)
	ck.Eq(connect.CodeNotFound, missing.Code())
	ck.Eq(missing.Code(), inaccessible.Code())
	ck.Eq(missing.Message(), inaccessible.Message())
}

func assertTaskChildDenied[Q, R any](t *testing.T, ctx context.Context, token string, call func(context.Context, *connect.Request[Q]) (*connect.Response[R], error), req *Q) {
	t.Helper()
	_, err := call(ctx, authorize(token, connect.NewRequest(req)))
	assert.NewAborting(t).Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%T", req)
}

func TestTaskLedgerRPCRoundTrip(t *testing.T) {
	ck := assert.NewAborting(t)
	d := bootMCPDaemon(t)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	ledger := taskLedgerTestScope(t, pool)
	username := "task-rpc-" + uniqueSuffix()
	_, token := createRecallUser(t, pool, username, false)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := d.connectClient()
	added, err := c.AddTasks(ctx, authorize(token, connect.NewRequest(&pb.AddTasksRequest{
		Ledger: ledger, Items: []*pb.NewTaskItem{
			{Name: "build", Content: "Build", ActiveForm: "Building", Metadata: map[string]string{"kind": "release"}},
			{Name: "ship", Content: "Ship"},
		},
	})))
	ck.NoError(err)
	ck.Len(added.Msg.GetTasks(), 2)
	build := added.Msg.GetTasks()[0]
	ck.Eq("build", build.GetName())
	ck.Eq(ledger, build.GetScope())
	ck.Eq("Building", build.GetActiveForm())
	ck.Eq("release", build.GetMetadata()["kind"])
	blocked, err := c.SetTaskBlockedBy(ctx, authorize(token, connect.NewRequest(&pb.SetTaskBlockedByRequest{
		Ledger: ledger, Ref: "ship", Blockers: []string{"build"},
	})))
	ck.NoError(err)
	ck.EqDeep([]string{build.GetHandle()}, blocked.Msg.GetTask().GetBlockedBy())
	frontier, err := c.TaskFrontier(ctx, authorize(token, connect.NewRequest(&pb.TaskFrontierRequest{Ledger: ledger})))
	ck.NoError(err)
	ck.Len(frontier.Msg.GetTasks(), 1)
	ck.Eq("build", frontier.Msg.GetTasks()[0].GetName())
	claim, err := c.ClaimTask(ctx, authorize(token, connect.NewRequest(&pb.ClaimTaskRequest{Ledger: ledger, Ref: "build"})))
	ck.NoError(err)
	ck.Eq("user:"+username, claim.Msg.GetTask().GetAssignee())
	ck.Eq("in_progress", claim.Msg.GetTask().GetStatus())
	release, err := c.ReleaseTask(ctx, authorize(token, connect.NewRequest(&pb.ReleaseTaskRequest{Ledger: ledger, Ref: "build"})))
	ck.NoError(err)
	ck.Eq("", release.Msg.GetTask().GetAssignee())
	ck.Eq("pending", release.Msg.GetTask().GetStatus())
	sess := mcpConnect(t, d.proxyURL, token)
	ck.StrContains(mcpOK(t, sess, "task_claim", map[string]any{
		"ledger": ledger, "ref": "build", "assignee": "user:spoofed",
	}), "[@user:"+username+"]")
	claimed, err := c.ListTasks(ctx, authorize(token, connect.NewRequest(&pb.ListTasksRequest{Ledger: ledger, ChildId: "user:" + username})))
	ck.NoError(err)
	ck.Len(claimed.Msg.GetTasks(), 1)
	ck.Eq("build", claimed.Msg.GetTasks()[0].GetName())
	renamed, err := c.SetTaskName(ctx, authorize(token, connect.NewRequest(&pb.SetTaskNameRequest{Ledger: ledger, Ref: "ship", Name: "publish"})))
	ck.NoError(err)
	ck.Eq("publish", renamed.Msg.GetTask().GetName())
	updated, err := c.UpdateTasks(ctx, authorize(token, connect.NewRequest(&pb.UpdateTasksRequest{Ledger: ledger, Changes: []*pb.TaskStatusChange{{Ref: "build", Status: "completed"}}})))
	ck.NoError(err)
	ck.Len(updated.Msg.GetTasks(), 1)
	ck.Eq("completed", updated.Msg.GetTasks()[0].GetStatus())
	dropped, err := c.DropTask(ctx, authorize(token, connect.NewRequest(&pb.DropTaskRequest{Ledger: ledger, Ref: "publish", Reason: "not needed"})))
	ck.NoError(err)
	ck.Len(dropped.Msg.GetTasks(), 1)
	ck.Eq("not needed", dropped.Msg.GetTasks()[0].GetDropReason())
	ledgers, err := c.ListLedgers(ctx, authorize(token, connect.NewRequest(&pb.ListLedgersRequest{Under: ledger})))
	ck.NoError(err)
	ck.Len(ledgers.Msg.GetLedgers(), 1)
	ck.Eq(ledger, ledgers.Msg.GetLedgers()[0].GetScope())
	ck.EqDeep(map[string]int32{"completed": 1, "dropped": 1}, ledgers.Msg.GetLedgers()[0].GetCounts())
}

func taskLedgerTestScope(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	scope := "project.task-" + uuid.NewString()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DELETE FROM conversations.tasks WHERE scope=$1::text::ltree`, scope)
		assert.NewAborting(t).NoError(err)
	})
	return scope
}

func TestTaskOwnerlessChildTokenRemainsUnauthenticated(t *testing.T) {
	a := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	local := d.control(t)
	spawned, err := local.Spawn(ctx, connect.NewRequest(&pb.SpawnRequest{
		Cwd: t.TempDir(), Kind: "claude", NoSession: true, Model: "anthropic/sonnet-latest",
	}))
	a.NoError(err)
	child := spawned.Msg.GetChildId()
	token := waitClaudeDump(t, d, dumps, child).envValue("RAFIKI_MCP_TOKEN")
	a.NotEq("", token, "exercise the actual per-child secret, not a missing token")

	init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mcp-it","version":"0"}}}`
	resp, body := mcpRawBody(t, d.proxyURL, token, "", init)
	a.Eq(http.StatusUnauthorized, resp.StatusCode)
	a.NotStrContains(body, `"result"`)

	request := func() *connect.Request[pb.ListTasksRequest] {
		return connect.NewRequest(&pb.ListTasksRequest{Ledger: "child." + child})
	}
	remote := rafikiv1connect.NewControlClient(&http.Client{Transport: epochTransport{base: http.DefaultTransport}}, d.proxyURL)
	_, err = remote.ListTasks(ctx, authorize(token, request()))
	a.Eq(connect.CodeUnauthenticated, connect.CodeOf(err))
	_, err = local.ListTasks(ctx, authorize(token, request()))
	a.Eq(connect.CodeUnauthenticated, connect.CodeOf(err), "a refused secret must not fall back to local operator trust")
	_, err = local.ListTasks(ctx, request())
	a.NoError(err, "the socket without a presented secret remains the local operator")
}

func TestTaskLedgerRPCPagesByNumericHandle(t *testing.T) {
	ck := assert.NewAborting(t)
	d := bootMCPDaemon(t)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	scope := taskLedgerTestScope(t, pool)
	_, token := createRecallUser(t, pool, "task-page-"+uniqueSuffix(), false)
	_, other := createRecallUser(t, pool, "task-page-other-"+uniqueSuffix(), false)
	c := d.connectClient()
	ctx := t.Context()
	add := func(tok, ledger, parent string, count int) {
		items := make([]*pb.NewTaskItem, count)
		for i := range items {
			items[i] = &pb.NewTaskItem{Content: "page task"}
		}
		_, err := c.AddTasks(ctx, authorize(tok, connect.NewRequest(&pb.AddTasksRequest{Ledger: ledger, Parent: parent, Items: items})))
		ck.NoError(err)
	}
	add(token, scope, "", 11)
	add(token, scope, "2", 1)
	add(token, scope+".deep", "", 1)
	add(other, scope, "", 2)
	read := func(tok string, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
		resp, err := c.ListTasks(ctx, authorize(tok, connect.NewRequest(req)))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	page, err := read(token, &pb.ListTasksRequest{ScopeUnder: scope, Limit: 10})
	ck.NoError(err)
	ck.Len(page.GetTasks(), 10)
	ck.Eq("2.1", page.Tasks[2].GetHandle())
	ck.Eq("9", page.Tasks[9].GetHandle())
	cursor := page.GetNextPageToken()
	ck.NotEq("", cursor, "a capped owner-scoped list must expose a continuation")
	request := &pb.ListTasksRequest{ScopeUnder: scope, Limit: 2, PageToken: cursor}
	page, err = read(token, request)
	ck.NoError(err)
	ck.Len(page.Tasks, 2)
	ck.Eq("10", page.Tasks[0].GetHandle())
	ck.Eq("11", page.Tasks[1].GetHandle())
	_, err = read(other, request)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	request.IncludeDropped = true
	_, err = read(token, request)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	request.IncludeDropped = false
	request.PageToken = page.GetNextPageToken()
	last, err := read(token, request)
	ck.NoError(err)
	ck.Len(last.Tasks, 1)
	ck.Eq(scope+".deep", last.Tasks[0].GetScope())
	ck.Eq("", last.GetNextPageToken())
}
