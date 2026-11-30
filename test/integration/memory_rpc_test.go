// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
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
		return c.EditMemory(ctx, authorize(tok, connect.NewRequest(&pb.EditMemoryRequest{Path: "rpc", Name: "note", OldString: "mine", NewString: "edited"})))
	}
	_, err := c.ListModels(ctx, authorize(bootToken, connect.NewRequest(&pb.ListModelsRequest{})))
	ck.NoError(err, "per-boot token resolves on an anyCaller RPC")
	_, err = edit(bootToken)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	result, err := edit(childToken)
	ck.NoError(err)
	ck.Eq("edited", result.Msg.GetMemory().GetBody())
	ck.Eq(child, result.Msg.GetMemory().GetUpdatedByChildId())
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
	deletedTree, err := c.DeleteMemoryTree(ctx, authorize(token, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "rpc"})))
	ck.NoError(err)
	ck.Eq(int32(1), deletedTree.Msg.GetDeleted())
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
			deleted, err := c.DeleteMemoryTree(ctx, authorize(token, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: path})))
			ck.NoError(err)
			ck.Eq(int32(2), deleted.Msg.GetDeleted())
		})
	}
}
