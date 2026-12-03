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
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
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
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(tc.call(bootToken)), "per-boot refused before handler")
			ck.NoError(tc.call(childToken), "per-child secret admitted")
		})
	}
	seed := func(t *testing.T, owner, path, name string) string {
		t.Helper()
		res, err := c.PutMemory(ctx, authorize(owner, connect.NewRequest(&pb.PutMemoryRequest{Path: path, Name: name, Body: "ordinary fixture"})))
		assert.NewAborting(t).NoError(err)
		return res.Msg.GetMemory().GetId()
	}
	get := func(owner, path, name string) (*connect.Response[pb.GetMemoryResponse], error) {
		return c.GetMemory(ctx, authorize(owner, connect.NewRequest(&pb.GetMemoryRequest{Path: path, Name: name})))
	}
	t.Run("DeleteMemoryTree", func(t *testing.T) {
		a := assert.NewAborting(t)
		const path = "rpc.delete.tree"
		ids := []string{seed(t, token, path, "first"), seed(t, token, path+".nested", "second")}
		foreign := seed(t, other, path, "first")
		stream, err := c.WatchTree(ctx, authorize(token, connect.NewRequest(&pb.WatchTreeRequest{Prefix: path})))
		a.NoError(err)
		defer stream.Close()
		a.Eq("1", stream.ResponseHeader().Get(protocol.WatchTreeReadyHeader))
		remove := func(caller string) (*connect.Response[pb.DeleteMemoryTreeResponse], error) {
			return c.DeleteMemoryTree(ctx, authorize(caller, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: path, ExpectCount: new(int32(2))})))
		}
		for _, caller := range []string{bootToken, childToken} {
			res, err := remove(caller)
			a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
			a.Nil(res)
			for _, key := range [][2]string{{path, "first"}, {path + ".nested", "second"}} {
				_, err := get(token, key[0], key[1])
				a.NoError(err)
			}
		}
		// A committed update must be the first event, not a denied delete notification.
		putRecallMemory(t, c, ctx, token, path, "first", "watch barrier")
		a.True(stream.Receive(), "watch stream ended: %v", stream.Err())
		a.Eq("first", stream.Msg().GetName())
		a.Eq("watch barrier", stream.Msg().GetFirstLine())
		res, err := remove(token)
		a.NoError(err)
		a.Nil(res.Msg.ActualCount)
		a.Eq(int32(2), res.Msg.GetDeleted())
		batch := res.Msg.GetBatchId()
		a.NotEq("", batch)
		trash, err := c.ListMemoryTrash(ctx, authorize(token, connect.NewRequest(&pb.ListMemoryTrashRequest{BatchId: &batch})))
		a.NoError(err)
		a.Len(trash.Msg.GetEntries(), 2)
		seen := make(map[string]bool)
		for _, entry := range trash.Msg.GetEntries() {
			seen[entry.GetId()] = true
		}
		for _, id := range ids {
			a.True(seen[id], "row %s was not in the resulting batch", id)
		}
		untouched, err := get(other, path, "first")
		a.NoError(err)
		a.Eq(foreign, untouched.Msg.GetMemory().GetId())
	})
	t.Run("DeleteMemories", func(t *testing.T) {
		a := assert.NewAborting(t)
		const path = "rpc.bulk"
		id := seed(t, token, path, "note")
		foreign := seed(t, other, path, "note")
		sibling := seed(t, token, path, "sibling")
		remove := func(caller string, ids []string, lift bool) (*connect.Response[pb.DeleteMemoriesResponse], error) {
			return c.DeleteMemories(ctx, authorize(caller, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: ids, LiftCaps: &lift})))
		}
		same := []string{id, id}
		_, err := remove(bootToken, same, false)
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		res, err := remove(childToken, same, false)
		a.NoError(err)
		a.Eq(int32(1), res.Msg.GetDeleted(), "duplicate IDs count once")
		batch := res.Msg.GetBatchId()
		a.NotEq("", batch)
		pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
		defer pool.Close()
		var actor, ownerID, deletedBy, storedBatch string
		a.NoError(pool.QueryRow(ctx, `SELECT deleted_by_kind, owner_user_id::text, deleted_by_user::text, delete_batch_id::text
			FROM conversations.memory WHERE id=$1::uuid AND deleted_at IS NOT NULL`, id).Scan(&actor, &ownerID, &deletedBy, &storedBatch))
		a.Eq(string(recall.ActorChildAgent), actor)
		a.NotEq("", ownerID)
		a.Eq(ownerID, deletedBy)
		a.Eq(batch, storedBatch)
		anchor := putPagingIdentity(t, d, token, "bulk")
		for _, bad := range []string{"ignored", uuid.NewString(), foreign, id, anchor.GetId()} {
			res, err := remove(childToken, []string{sibling, bad}, false)
			a.Nil(res)
			var ce *connect.Error
			a.True(errors.As(err, &ce), "expected denial, got %v", err)
			a.Eq(connect.CodePermissionDenied, ce.Code())
			a.Eq(recall.ErrProtectedMemory.Error(), ce.Message())
			untouched, err := get(token, path, "sibling")
			a.NoError(err)
			a.Eq(sibling, untouched.Msg.GetMemory().GetId())
		}
		untouched, err := get(other, path, "note")
		a.NoError(err)
		a.Eq(foreign, untouched.Msg.GetMemory().GetId())
		makeIDs := func(prefix string, n int) []string {
			ids := make([]string, n)
			for i := range ids {
				ids[i] = seed(t, token, path, fmt.Sprintf("%s-%02d", prefix, i))
			}
			return ids
		}
		res, err = remove(childToken, makeIDs("bounded", 25), false)
		a.NoError(err)
		a.Eq(int32(25), res.Msg.GetDeleted())
		over := makeIDs("over", 26)
		_, err = remove(childToken, over, false)
		a.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
		_, err = remove(childToken, over, true)
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		// Strict membership makes this exact success prove all 26 survived both refusals.
		res, err = remove(token, over, true)
		a.NoError(err)
		a.Eq(int32(26), res.Msg.GetDeleted())
		a.NotEq("", res.Msg.GetBatchId())
	})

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
	const deletionPath = "mcp.delete.case"
	for _, name := range []string{"first", "second"} {
		putRecallMemory(t, c, ctx, tok, deletionPath, name, "live")
		putRecallMemory(t, c, ctx, other, deletionPath, name, "foreign")
	}
	assertLive := func(token, path, name, body string) {
		t.Helper()
		res, err := c.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: path, Name: name})))
		ck.NoError(err)
		ck.Eq(body, res.Msg.GetMemory().GetBody())
	}
	for _, bad := range []map[string]any{{"path": deletionPath}, {"path": deletionPath, "expect_count": nil}, {"path": deletionPath, "expect_count": -1}} {
		res, text := mcpCallTool(t, user, "memory_delete_tree", bad)
		ck.True(res.IsError, "invalid confirmation accepted: %s", text)
		ck.StrContains(text, recall.ErrExpectedCount.Error())
	}
	res, text := mcpCallTool(t, sess, "memory_delete_tree", map[string]any{"path": deletionPath, "expect_count": 2})
	ck.True(res.IsError, "child accepted: %s", text)
	ck.StrContains(text, recall.ErrInvalidScope.Error())
	deleteTree := func(n int) string {
		return mcpOK(t, user, "memory_delete_tree", map[string]any{"path": deletionPath, "expect_count": n})
	}
	ck.Eq("count mismatch under mcp.delete.case: expected 0, actual 2 live memories; nothing deleted", deleteTree(0))
	assertLive(tok, deletionPath, "first", "live")
	assertLive(tok, deletionPath, "second", "live")
	ck.Eq("deleted 2 memories under mcp.delete.case", deleteTree(2))
	ck.Eq("count mismatch under mcp.delete.case: expected 1, actual 0 live memories; nothing deleted", deleteTree(1))
	ck.Eq("deleted 0 memories under mcp.delete.case", deleteTree(0))
	ck.Eq("no memories under mcp.delete.case", mcpOK(t, sess, "memory_tree", map[string]any{"path": deletionPath}))
	assertLive(other, deletionPath, "first", "foreign")
	assertLive(other, deletionPath, "second", "foreign")

	res, text = mcpCallTool(t, user, "memory_delete_tree", map[string]any{"path": "empty", "expect_count": 1})
	ck.True(res.IsError, "shallow delete accepted: %s", text)
	ck.StrContains(text, recall.ErrProtectedMemory.Error())
	assertLive(tok, "empty", "note", "")
	shallow, err := c.DeleteMemoryTree(ctx, authorize(tok, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "empty", ExpectCount: new(int32(1))})))
	ck.NoError(err)
	ck.Eq(int32(1), shallow.Msg.GetDeleted(), "Control user is a named human, unlike MCP")

	const capPath = "mcp.delete.cap"
	for i := range 26 {
		putRecallMemory(t, c, ctx, tok, capPath, fmt.Sprintf("row-%02d", i), "over cap")
	}
	for _, count := range []int{0, 26} {
		res, text = mcpCallTool(t, user, "memory_delete_tree", map[string]any{"path": capPath, "expect_count": count})
		ck.True(res.IsError, "over-cap deletion accepted or leaked mismatch: %s", text)
		ck.StrContains(text, recall.ErrLifecycleConflict.Error())
		ck.NotStrContains(text, "actual")
		ck.NotStrContains(text, "26")
	}
	for i := range 26 {
		assertLive(tok, capPath, fmt.Sprintf("row-%02d", i), "over cap")
	}

	const protectedPath = "projects.demo.auto-load"
	putRecallMemory(t, c, ctx, tok, protectedPath, "instruction", "live protected")
	// auto-load roots themselves are protected; confirm a refusal against a
	// real row as well as against the shallow ordinary fixture above.
	res, text = mcpCallTool(t, user, "memory_delete_tree", map[string]any{"path": protectedPath, "expect_count": 1})
	ck.True(res.IsError, "protected deletion accepted: %s", text)
	ck.StrContains(text, recall.ErrProtectedMemory.Error())
	assertLive(tok, protectedPath, "instruction", "live protected")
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
