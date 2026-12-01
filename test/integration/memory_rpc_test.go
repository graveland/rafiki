// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func TestMemoryRPCAdmission(t *testing.T) {
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	other := d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, token), "memory-rpc-admission")
	env := waitClaudeDump(t, d, dumps, child)
	childToken, bootToken := env.envValue("RAFIKI_MCP_TOKEN"), env.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.NotEq("", childToken)
	ck.NotEq("", bootToken)
	ck.NotEq(childToken, bootToken)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := d.connectClient()
	putRecallMemory(t, c, ctx, token, "rpc", "note", "mine")
	putRecallMemory(t, c, ctx, other, "rpc", "note", "theirs")
	edit := func(tok string) (*connect.Response[pb.EditMemoryResponse], error) {
		return c.EditMemory(ctx, authorize(tok, connect.NewRequest(&pb.EditMemoryRequest{Path: "rpc", Name: "note", OldString: "mine guarded", NewString: "edited"})))
	}
	_, err := c.ListModels(ctx, authorize(bootToken, connect.NewRequest(&pb.ListModelsRequest{})))
	ck.NoError(err, "per-boot token resolves on an anyCaller RPC")
	mine, err := c.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: "rpc", Name: "note"})))
	ck.NoError(err)
	theirs, err := c.GetMemory(ctx, authorize(other, connect.NewRequest(&pb.GetMemoryRequest{Path: "rpc", Name: "note"})))
	ck.NoError(err)
	update := func(tok string, id *string, version *int64, body string) (*connect.Response[pb.PutMemoryResponse], error) {
		return c.PutMemoryGuarded(ctx, authorize(tok, connect.NewRequest(&pb.PutMemoryRequest{Path: "rpc", Name: "note", Body: body, ExpectMemoryId: id, ExpectVersion: version})))
	}
	create := func(tok string, version *int64, id *string) error {
		_, err := c.PutMemoryGuarded(ctx, authorize(tok, connect.NewRequest(&pb.PutMemoryRequest{Path: "rpc", Name: "create-guard", Body: "first", ExpectVersion: version, ExpectMemoryId: id})))
		return err
	}
	t.Run("PutMemoryGuarded", func(t *testing.T) {
		a := assert.NewAborting(t)
		base, foreign := mine.Msg.GetMemory(), theirs.Msg.GetMemory()
		_, err := update(bootToken, &base.Id, &base.Version, "forbidden")
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		for _, invalid := range []struct {
			id      *string
			version *int64
		}{
			{new("not-a-uuid"), &base.Version}, {new(string), &base.Version}, {&base.Id, nil}, {&base.Id, new(int64)},
		} {
			_, err = update(childToken, invalid.id, invalid.version, "forbidden")
			a.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
		}
		_, err = update(childToken, &foreign.Id, &foreign.Version, "forbidden")
		a.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "another owner's row ID cannot authorize this key")
		_, err = update(childToken, &base.Id, new(base.Version+1), "forbidden")
		a.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "a matching ID still requires a matching version")
		saved, err := update(childToken, &base.Id, &base.Version, "mine guarded")
		a.NoError(err)
		a.Eq(base.GetId(), saved.Msg.GetMemory().GetId())
		a.Eq("mine guarded", saved.Msg.GetMemory().GetBody())
		a.Eq(child, saved.Msg.GetMemory().GetUpdatedByChildId())
		version := saved.Msg.GetMemory().GetVersion()
		_, err = update(childToken, nil, new(version+1), "forbidden")
		a.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "version-only CAS rejects a stale version")
		_, err = update(childToken, nil, &version, "mine guarded")
		a.NoError(err, "version-only CAS remains available through the guarded route")
	})
	t.Run("PutMemoryGuardedCreate", func(t *testing.T) {
		a := assert.NewAborting(t)
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(create(bootToken, new(int64), nil)))
		a.Eq(connect.CodeInvalidArgument, connect.CodeOf(create(childToken, nil, nil)))
		a.Eq(connect.CodeInvalidArgument, connect.CodeOf(create(childToken, new(int64), &mine.Msg.GetMemory().Id)))
		a.NoError(create(childToken, new(int64), nil))
		a.Eq(connect.CodeAlreadyExists, connect.CodeOf(create(childToken, new(int64), nil)))
	})
	var childEdit *pb.MemoryRow
	calls := []struct {
		name string
		call func(string) error
	}{
		{"EditMemory", func(tok string) error {
			result, err := edit(tok)
			if err == nil {
				childEdit = result.Msg.GetMemory()
			}
			return err
		}},
		{"AppendMemory", func(tok string) error {
			_, err := c.AppendMemory(ctx, authorize(tok, connect.NewRequest(&pb.AppendMemoryRequest{Path: "rpc", Name: "note", Text: "tail"})))
			return err
		}},
		{"VerifyMemory", func(tok string) error {
			_, err := c.VerifyMemory(ctx, authorize(tok, connect.NewRequest(&pb.VerifyMemoryRequest{Path: "rpc", Name: "note"})))
			return err
		}},
		{"MemoryPaths", func(tok string) error {
			_, err := c.MemoryPaths(ctx, authorize(tok, connect.NewRequest(&pb.MemoryPathsRequest{Prefix: "rpc"})))
			return err
		}},
		{"CopyMemory", func(tok string) error {
			_, err := c.CopyMemory(ctx, authorize(tok, connect.NewRequest(&pb.CopyMemoryRequest{FromPath: "rpc", FromName: "note", ToPath: "rpc", ToName: "copy"})))
			return err
		}},
		{"MoveMemory", func(tok string) error {
			_, err := c.MoveMemory(ctx, authorize(tok, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: "rpc", FromName: "copy", ToPath: "rpc", ToName: "moved"})))
			return err
		}},
		{"DeleteMemoryTree", func(tok string) error {
			_, err := c.DeleteMemoryTree(ctx, authorize(tok, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "rpc", ExpectCount: new(int32(2))})))
			return err
		}},
		{"DeleteMemories", func(tok string) error {
			_, err := c.DeleteMemories(ctx, authorize(tok, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{"ignored"}})))
			return err
		}},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(tc.call(bootToken)), "per-boot refused before handler")
			ck.NoError(tc.call(childToken), "per-child secret admitted")
		})
	}
	ck.Eq("edited", childEdit.GetBody())
	ck.Eq(child, childEdit.GetUpdatedByChildId())
	got, err := c.GetMemory(ctx, authorize(other, connect.NewRequest(&pb.GetMemoryRequest{Path: "rpc", Name: "note"})))
	ck.NoError(err)
	ck.Eq("theirs", got.Msg.GetMemory().GetBody())
}

func TestMemoryRPCRoundTrip(t *testing.T) {
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := d.connectClient()
	const path, name = "rpc.notes", "note"
	zero := int64(0)
	expiry := timestamppb.New(time.Unix(0, 0))
	put := func(expect *int64, expiration *timestamppb.Timestamp) (*connect.Response[pb.PutMemoryResponse], error) {
		return c.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: path, Name: name, Body: "first\nsecond", ValidUntil: expiration, ExpectVersion: expect})))
	}
	first, err := put(&zero, expiry)
	ck.NoError(err)
	ck.Eq(int64(1), first.Msg.GetMemory().GetVersion())
	ck.NotNil(first.Msg.GetMemory().GetVerifiedAt())
	ck.NotNil(first.Msg.GetMemory().GetValidUntil(), "epoch is an expiration, not omission")
	_, err = put(&zero, expiry)
	ck.Eq(connect.CodeAlreadyExists, connect.CodeOf(err))
	stale := int64(99)
	_, err = put(&stale, expiry)
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	replaced, err := put(nil, nil)
	ck.NoError(err)
	ck.Eq((*timestamppb.Timestamp)(nil), replaced.Msg.GetMemory().GetValidUntil())
	base := replaced.Msg.GetMemory().GetVersion()
	identical, err := put(nil, nil)
	ck.NoError(err)
	ck.Eq(base, identical.Msg.GetMemory().GetVersion())
	edited, err := c.EditMemory(ctx, authorize(token, connect.NewRequest(&pb.EditMemoryRequest{Path: path, Name: name, OldString: "first", NewString: "edited"})))
	ck.NoError(err)
	ck.Eq(base+1, edited.Msg.GetMemory().GetVersion())
	ck.Eq("", edited.Msg.GetMemory().GetUpdatedByChildId())
	appended, err := c.AppendMemory(ctx, authorize(token, connect.NewRequest(&pb.AppendMemoryRequest{Path: path, Name: name, Text: "tail"})))
	ck.NoError(err)
	ck.Eq("edited\nsecond\ntail", appended.Msg.GetMemory().GetBody())
	ck.Eq(base+2, appended.Msg.GetMemory().GetVersion())
	verified, err := c.VerifyMemory(ctx, authorize(token, connect.NewRequest(&pb.VerifyMemoryRequest{Path: path, Name: name})))
	ck.NoError(err)
	ck.Eq(base+2, verified.Msg.GetMemory().GetVersion())
	ck.Eq(appended.Msg.GetMemory().GetUpdatedAt().AsTime(), verified.Msg.GetMemory().GetUpdatedAt().AsTime())
	ck.NotNil(verified.Msg.GetMemory().GetVerifiedAt())
	paths, err := c.MemoryPaths(ctx, authorize(token, connect.NewRequest(&pb.MemoryPathsRequest{Prefix: "rpc", Depth: 1})))
	ck.NoError(err)
	ck.Len(paths.Msg.GetPaths(), 1)
	ck.Eq(path, paths.Msg.GetPaths()[0].GetPath())
	ck.Eq(int32(1), paths.Msg.GetPaths()[0].GetMemories())
	tree, err := c.MemoryTree(ctx, authorize(token, connect.NewRequest(&pb.MemoryTreeRequest{Path: "rpc", OmitBody: true})))
	ck.NoError(err)
	ck.Len(tree.Msg.GetMemories(), 1)
	ck.Eq("edited", tree.Msg.GetMemories()[0].GetBody())
	ck.Eq(int32(len("edited\nsecond\ntail")), tree.Msg.GetMemories()[0].GetSize())
	copied, err := c.CopyMemory(ctx, authorize(token, connect.NewRequest(&pb.CopyMemoryRequest{FromPath: path, FromName: name, ToPath: "rpc.copy", ToName: name})))
	ck.NoError(err)
	ck.NotEq(first.Msg.GetMemory().GetId(), copied.Msg.GetMemory().GetId())
	_, err = c.MoveMemory(ctx, authorize(token, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: path, FromName: name, ToPath: "rpc.copy", ToName: name})))
	ck.Eq(connect.CodeAlreadyExists, connect.CodeOf(err))
	moved, err := c.MoveMemory(ctx, authorize(token, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: path, FromName: name, ToPath: "rpc.moved", ToName: name})))
	ck.NoError(err)
	ck.Eq(appended.Msg.GetMemory().GetBody(), moved.Msg.GetMemory().GetBody())
	_, err = c.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: path, Name: name})))
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err))
	deleted, err := c.DeleteMemories(ctx, authorize(token, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{copied.Msg.GetMemory().GetId()}})))
	ck.NoError(err)
	ck.Eq(int32(1), deleted.Msg.GetDeleted())
	deleteTree := func(expect *int32) (*connect.Response[pb.DeleteMemoryTreeResponse], error) {
		return c.DeleteMemoryTree(ctx, authorize(token, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "rpc", ExpectCount: expect})))
	}
	for _, bad := range []*int32{nil, new(int32(-1))} {
		_, err = deleteTree(bad)
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	}
	mismatch, err := deleteTree(new(int32(0)))
	ck.NoError(err)
	ck.Eq(int32(0), mismatch.Msg.GetDeleted())
	ck.NotNil(mismatch.Msg.ActualCount)
	ck.Eq(int64(1), mismatch.Msg.GetActualCount())
	deletedTree, err := deleteTree(new(int32(1)))
	ck.NoError(err)
	ck.Eq(int32(1), deletedTree.Msg.GetDeleted())
	ck.Nil(deletedTree.Msg.ActualCount)
	mismatch, err = deleteTree(new(int32(1)))
	ck.NoError(err)
	ck.NotNil(mismatch.Msg.ActualCount)
	ck.Eq(int64(0), mismatch.Msg.GetActualCount())
	confirmed, err := deleteTree(new(int32(0)))
	ck.NoError(err)
	ck.Eq(int32(0), confirmed.Msg.GetDeleted())
	ck.Nil(confirmed.Msg.ActualCount)

}

func TestMemoryRPCLegacyPaths(t *testing.T) {
	d, _ := bootMCPChildDaemon(t)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := d.connectClient()
	for _, path := range []string{"child", "child.legacy"} {
		t.Run(path, func(t *testing.T) {
			ck := assert.NewAborting(t)
			token := d.createMCPUser(t)
			// Seed rows representing keys written before child namespace validation.
			for _, name := range []string{"note", "move", "delete"} {
				put, err := c.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: "fixture", Name: name, Body: "old"})))
				ck.NoError(err)
				_, err = pool.Exec(ctx, `UPDATE conversations.memory SET path = $1::ltree WHERE id = $2::uuid`, path, put.Msg.GetMemory().GetId())
				ck.NoError(err)
			}
			paths, err := c.MemoryPaths(ctx, authorize(token, connect.NewRequest(&pb.MemoryPathsRequest{Prefix: path})))
			ck.NoError(err)
			ck.Len(paths.Msg.GetPaths(), 1)
			ck.Eq(path, paths.Msg.GetPaths()[0].GetPath())
			ck.Eq(int32(3), paths.Msg.GetPaths()[0].GetMemories())
			tree, err := c.MemoryTree(ctx, authorize(token, connect.NewRequest(&pb.MemoryTreeRequest{Path: path})))
			ck.NoError(err)
			ck.Len(tree.Msg.GetMemories(), 3)
			_, err = c.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: path, Name: "note", Body: "forbidden"})))
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "put rejects legacy destination even when it exists")
			_, err = c.AppendMemory(ctx, authorize(token, connect.NewRequest(&pb.AppendMemoryRequest{Path: path, Name: "absent", Text: "forbidden"})))
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "append creation rejects legacy destination")
			_, err = c.EditMemory(ctx, authorize(token, connect.NewRequest(&pb.EditMemoryRequest{Path: path, Name: "note", OldString: "", NewString: "invalid"})))
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "empty edit match")
			edited, err := c.EditMemory(ctx, authorize(token, connect.NewRequest(&pb.EditMemoryRequest{Path: path, Name: "note", OldString: "old", NewString: "edited"})))
			ck.NoError(err)
			ck.Eq("edited", edited.Msg.GetMemory().GetBody())
			appended, err := c.AppendMemory(ctx, authorize(token, connect.NewRequest(&pb.AppendMemoryRequest{Path: path, Name: "note", Text: "tail"})))
			ck.NoError(err)
			ck.Eq("edited\ntail", appended.Msg.GetMemory().GetBody())
			_, err = c.VerifyMemory(ctx, authorize(token, connect.NewRequest(&pb.VerifyMemoryRequest{Path: path, Name: "note"})))
			ck.NoError(err)
			_, err = c.CopyMemory(ctx, authorize(token, connect.NewRequest(&pb.CopyMemoryRequest{FromPath: path, FromName: "note", ToPath: path, ToName: "invalid"})))
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "copy rejects legacy destination")
			_, err = c.MoveMemory(ctx, authorize(token, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: path, FromName: "move", ToPath: path, ToName: "invalid"})))
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "move rejects legacy destination")
			copied, err := c.CopyMemory(ctx, authorize(token, connect.NewRequest(&pb.CopyMemoryRequest{FromPath: path, FromName: "note", ToPath: "fixture", ToName: "copied"})))
			ck.NoError(err)
			ck.Eq("edited\ntail", copied.Msg.GetMemory().GetBody())
			moved, err := c.MoveMemory(ctx, authorize(token, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: path, FromName: "move", ToPath: "fixture", ToName: "moved"})))
			ck.NoError(err)
			ck.Eq("old", moved.Msg.GetMemory().GetBody())
			deleted, err := c.DeleteMemoryTree(ctx, authorize(token, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: path, ExpectCount: new(int32(2))})))
			ck.NoError(err)
			ck.Eq(int32(2), deleted.Msg.GetDeleted())
		})
	}
}

func TestMemoryRPCMetaObjects(t *testing.T) {
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t)
	tok := d.createMCPUser(t)
	c := d.connectClient()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	term := "fixture" + uuid.NewString()[:8]
	for _, meta := range []string{`[]`, `42`, `"text"`, `false`, `{bad`} {
		_, err := c.PutMemory(ctx, authorize(tok, connect.NewRequest(&pb.PutMemoryRequest{Path: "rpc", Name: "note", Body: term, MetaJson: meta})))
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "put meta %s", meta)
		_, err = c.Recall(ctx, authorize(tok, connect.NewRequest(&pb.RecallRequest{Query: term, MetaJson: meta})))
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "recall meta %s", meta)
	}
	for _, tc := range []struct{ meta, stored string }{{"", `{}`}, {" null ", `{}`}, {`{"key":true}`, `{"key": true}`}} {
		got, err := c.PutMemory(ctx, authorize(tok, connect.NewRequest(&pb.PutMemoryRequest{Path: "rpc", Name: "note", Body: term, MetaJson: tc.meta})))
		ck.NoError(err)
		ck.Eq(tc.stored, got.Msg.GetMemory().GetMetaJson())
		res, err := c.Recall(ctx, authorize(tok, connect.NewRequest(&pb.RecallRequest{Query: term, MetaJson: tc.meta, Sources: []string{"memory"}})))
		ck.NoError(err)
		ck.Len(res.Msg.GetHits(), 1, "matches with meta %s", tc.meta)
	}
}

func TestMemoryMCPTools(t *testing.T) {
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	tok, other := d.createMCPUser(t), d.createMCPUser(t)
	user := mcpConnect(t, d.proxyURL, tok)
	child := mcpSpawnClaudeChild(t, user, "memory-mcp")
	sess := mcpConnect(t, d.proxyURL, waitClaudeDump(t, d, dumps, child).envValue("RAFIKI_MCP_TOKEN"))
	term := "fixture" + uuid.NewString()[:8]
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	c := d.connectClient()
	// Foreign rows share keys and would change the path count/deletion if any
	// tool lost owner scoping. The owner creates the first row without a writer.
	_, err := c.PutMemory(ctx, authorize(tok, connect.NewRequest(&pb.PutMemoryRequest{Path: "empty", Name: "note", Body: ""})))
	ck.NoError(err, "Control accepts an empty body")
	ck.Eq("(empty memory)", mcpOK(t, sess, "memory_read", map[string]any{"path": "empty", "name": "note"}))
	putRecallMemory(t, c, ctx, other, "mcp", "note", "foreign")
	putRecallMemory(t, c, ctx, other, "mcp", "copy", "foreign copy")
	checkRow := func(token, name string) *pb.MemoryRow {
		row, err := c.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: "mcp", Name: name})))
		ck.NoError(err)
		return row.Msg.GetMemory()
	}
	for _, bad := range []any{[]string{"bad"}, 42, "text", false} {
		res, text := mcpCallTool(t, sess, "memory_put", map[string]any{"path": "mcp", "name": "note", "body": "first", "meta": bad})
		ck.True(res.IsError, "put accepted meta %v: %s", bad, text)
		res, text = mcpCallTool(t, sess, "recall", map[string]any{"query": term, "meta": bad})
		ck.True(res.IsError, "recall accepted meta %v: %s", bad, text)
	}
	ck.Eq("saved memory mcp/note (version 1)", mcpOK(t, user, "memory_put", map[string]any{"path": "mcp", "name": "note", "body": term + "\nsecond", "meta": nil}))
	ck.Eq("{}", checkRow(tok, "note").GetMetaJson())
	ck.Eq("", checkRow(tok, "note").GetUpdatedByChildId())
	ck.StrContains(mcpOK(t, sess, "recall", map[string]any{"query": term, "sources": []string{"memory"}, "meta": nil}), term)
	ck.Eq("     2\tsecond\n(lines 2-2 of 2)", mcpOK(t, sess, "memory_read", map[string]any{"path": "mcp", "name": "note", "offset": 2}))
	ck.Eq("edited memory mcp/note (version 2)", mcpOK(t, sess, "memory_edit", map[string]any{"path": "mcp", "name": "note", "old_string": "second", "new_string": "edited"}))
	ck.Eq(child, checkRow(tok, "note").GetUpdatedByChildId())
	// A user write clears the previous writer, so append and verify cannot pass
	// just because the preceding edit already stamped this child.
	putRecallMemory(t, c, ctx, tok, "mcp", "note", term+"\nedited as user")
	ck.Eq("verified memory mcp/note (version 3)", mcpOK(t, sess, "memory_verify", map[string]any{"path": "mcp", "name": "note"}))
	ck.Eq("", checkRow(tok, "note").GetUpdatedByChildId())
	ck.Eq("appended to memory mcp/note (version 4)", mcpOK(t, sess, "memory_append", map[string]any{"path": "mcp", "name": "note", "text": "tail"}))
	ck.Eq(child, checkRow(tok, "note").GetUpdatedByChildId())
	ck.Eq("copied memory mcp/copy (version 1)", mcpOK(t, sess, "memory_copy", map[string]any{"from_path": "mcp", "from_name": "note", "to_path": "mcp", "to_name": "copy"}))
	ck.Eq(child, checkRow(tok, "copy").GetUpdatedByChildId())
	putRecallMemory(t, c, ctx, tok, "mcp", "copy", term+"\nedited as user\ntail\ncopy update")
	ck.Eq("", checkRow(tok, "copy").GetUpdatedByChildId())
	ck.Eq("moved memory mcp/moved (version 3)", mcpOK(t, sess, "memory_move", map[string]any{"from_path": "mcp", "from_name": "copy", "to_path": "mcp", "to_name": "moved"}))
	moved := checkRow(tok, "moved")
	ck.Eq(child, moved.GetUpdatedByChildId())
	ck.Eq(term+"\nedited as user\ntail\ncopy update", moved.GetBody())
	ck.Eq(fmt.Sprintf("mcp  2 memories  0 tasks  updated %s", moved.GetUpdatedAt().AsTime().UTC().Format(time.RFC3339)), mcpOK(t, sess, "memory_paths", map[string]any{"prefix": "mcp"}))
	ck.Eq("(no paths under missing)", mcpOK(t, sess, "memory_paths", map[string]any{"prefix": "missing"}))
	for _, bad := range []map[string]any{{"path": "mcp"}, {"path": "mcp", "expect_count": nil}, {"path": "mcp", "expect_count": -1}} {
		res, text := mcpCallTool(t, sess, "memory_delete_tree", bad)
		ck.True(res.IsError, "invalid confirmation accepted: %s", text)
	}
	deleteTree := func(n int) string {
		return mcpOK(t, sess, "memory_delete_tree", map[string]any{"path": "mcp", "expect_count": n})
	}
	ck.Eq("count mismatch under mcp: expected 0, actual 2 live memories; nothing deleted", deleteTree(0))
	ck.Eq("deleted 2 memories under mcp", deleteTree(2))
	ck.Eq("count mismatch under mcp: expected 1, actual 0 live memories; nothing deleted", deleteTree(1))
	ck.Eq("deleted 0 memories under mcp", deleteTree(0))
	ck.Eq("no memories under mcp", mcpOK(t, sess, "memory_tree", map[string]any{"path": "mcp"}))
	ck.Eq("foreign", checkRow(other, "note").GetBody())
	ck.Eq("foreign copy", checkRow(other, "copy").GetBody())
}

func TestMemoryCLIMismatchExit(t *testing.T) {
	d, _ := bootMCPChildDaemon(t)
	dir := t.TempDir()
	writeProfileToken(t, dir, d.createMCPUser(t))
	for _, flag := range []string{"-j", "-J"} {
		t.Run(flag, func(t *testing.T) {
			ck := assert.NewAborting(t)
			cmd := cliCmdIn(t, d, dir, "memory", "rm", "-r", "empty", "--expect-count=1", flag)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, err := cmd.Output()
			var exit *exec.ExitError
			ck.True(errors.As(err, &exit), "want exit status, got %v (stderr: %s)", err, stderr.String())
			ck.Eq(1, exit.ExitCode())
			ck.StrContains(stderr.String(), "actual 0 live memories; nothing deleted")
			var reply pb.DeleteMemoryTreeResponse
			ck.NoError(protojson.Unmarshal(stdout, &reply))
			ck.NotNil(reply.ActualCount)
			ck.Eq(int64(0), reply.GetActualCount())
			ck.Eq(int32(0), reply.GetDeleted())
		})
	}
}
